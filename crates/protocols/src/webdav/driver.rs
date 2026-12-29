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

use crate::common::client::s3::{MultipartRequest, SessionCapacityView, StorageBackend as S3StorageBackend};
use crate::common::gateway::{AuthorizationError, S3Action};
use crate::common::session::SessionContext;
use bytes::Bytes;
use dav_server::davpath::DavPath;
use dav_server::fs::{
    DavDirEntry, DavFile, DavFileSystem, DavMetaData, FsError, FsFuture, FsResult, FsStream, OpenOptions, ReadDirMeta,
};
use futures_util::{FutureExt, StreamExt, TryStreamExt, stream};
use percent_encoding::percent_decode_str;
use rustfs_credentials::Credentials;
use rustfs_gateway_stream::ByteStream;
use rustfs_gateway_stream::{PayloadRead, PayloadStream};
use rustfs_gateway_types::dto::*;
use rustfs_gateway_types::{BucketName, ETag, ObjectKey, OpaqueString, Timestamp};
use rustfs_s3_types::S3ErrorCode;
use rustfs_utils::MaskedAccessKey;
use rustfs_utils::path;
use std::collections::{BTreeMap, HashSet};
use std::fmt::Debug;
use std::io::SeekFrom;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime};
use tokio::sync::{Mutex, RwLock, Semaphore};
use tracing::{debug, error, warn};

const LOG_COMPONENT_PROTOCOLS: &str = "protocols";
const LOG_SUBSYSTEM_WEBDAV_DRIVER: &str = "webdav_driver";
const EVENT_WEBDAV_OBJECT_METADATA_FAILED: &str = "webdav_object_metadata_failed";
const EVENT_WEBDAV_STREAM_READ_FAILED: &str = "webdav_stream_read_failed";
const EVENT_WEBDAV_OBJECT_READ_FAILED: &str = "webdav_object_read_failed";
const EVENT_WEBDAV_OBJECT_WRITE_STATE: &str = "webdav_object_write_state";
const EVENT_WEBDAV_LIST_FAILED: &str = "webdav_list_failed";
const EVENT_WEBDAV_COPY_FAILED: &str = "webdav_copy_failed";
const EVENT_WEBDAV_DELETE_FAILED: &str = "webdav_delete_failed";
const EVENT_WEBDAV_PROBE_FAILED: &str = "webdav_probe_failed";
const EVENT_WEBDAV_BUCKET_LIST_FAILED: &str = "webdav_bucket_list_failed";
const EVENT_WEBDAV_BUCKET_METADATA_STATE: &str = "webdav_bucket_metadata_state";
const EVENT_WEBDAV_DIRECTORY_STATE: &str = "webdav_directory_state";
const EVENT_WEBDAV_OBJECT_DELETE_STATE: &str = "webdav_object_delete_state";
const EVENT_WEBDAV_RENAME_STATE: &str = "webdav_rename_state";
const EVENT_WEBDAV_QUOTA_VIEW_FAILED: &str = "webdav_quota_view_failed";
const EVENT_WEBDAV_MULTIPART_STATE: &str = "webdav_multipart_state";
const EVENT_WEBDAV_MULTIPART_CLEANUP: &str = "webdav_multipart_cleanup";

const WEBDAV_MULTIPART_PART_SIZE: usize = 8 * 1024 * 1024;
const WEBDAV_MAX_MULTIPART_PARTS: usize = 10_000;
const WEBDAV_ABORT_TIMEOUT: Duration = Duration::from_secs(30);
static WEBDAV_ABORT_PERMITS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(32)));

fn copy_content_length(content_length: Option<i64>, remaining_length: Option<u64>) -> i64 {
    content_length
        .or_else(|| remaining_length.and_then(|length| i64::try_from(length).ok()))
        .unwrap_or(-1)
}

/// Convert a gateway ETag to string
fn etag_to_string(etag: &ETag) -> String {
    etag.opaque_tag().to_owned()
}

fn timestamp_to_system_time(timestamp: Timestamp) -> SystemTime {
    time::OffsetDateTime::from_unix_timestamp(timestamp.secs())
        .and_then(|value| value.replace_nanosecond(timestamp.subsec_nanos()))
        .map(SystemTime::from)
        .unwrap_or_else(|_| SystemTime::UNIX_EPOCH)
}

/// WebDAV metadata implementation
#[derive(Debug, Clone)]
pub struct WebDavMetaData {
    /// File size in bytes
    pub size: u64,
    /// Modification time
    pub modified: SystemTime,
    /// Creation time
    pub created: SystemTime,
    /// Whether this is a directory
    pub is_dir: bool,
    /// ETag (optional)
    pub etag: Option<String>,
    /// Content type (optional)
    pub content_type: Option<String>,
}

impl DavMetaData for WebDavMetaData {
    fn len(&self) -> u64 {
        self.size
    }

    fn modified(&self) -> FsResult<SystemTime> {
        Ok(self.modified)
    }

    fn is_dir(&self) -> bool {
        self.is_dir
    }

    fn is_symlink(&self) -> bool {
        // S3 represents these entries as regular objects or directory prefixes.
        false
    }

    fn created(&self) -> FsResult<SystemTime> {
        Ok(self.created)
    }

    fn etag(&self) -> Option<String> {
        self.etag.clone()
    }
}

/// WebDAV directory entry implementation
#[derive(Debug, Clone)]
pub struct WebDavDirEntry {
    /// Entry name
    pub name: String,
    /// Entry metadata
    pub metadata: WebDavMetaData,
}

impl DavDirEntry for WebDavDirEntry {
    fn name(&self) -> Vec<u8> {
        self.name.as_bytes().to_vec()
    }

    fn metadata(&self) -> FsFuture<'_, Box<dyn DavMetaData>> {
        let meta = self.metadata.clone();
        async move { Ok(Box::new(meta) as Box<dyn DavMetaData>) }.boxed()
    }
}

struct DirectoryListing {
    input: ListObjectsV2Input,
    seen_tokens: HashSet<OpaqueString>,
    pending_empty_files: BTreeMap<String, WebDavDirEntry>,
}

fn direct_child_name<'a>(key: &'a str, prefix: &str) -> Option<&'a str> {
    key.strip_prefix(prefix)
        .filter(|name| !matches!(*name, "" | "." | "..") && !name.contains('/'))
}

impl DirectoryListing {
    fn finish_page(
        &mut self,
        is_truncated: bool,
        next_token: Option<OpaqueString>,
        last_key: Option<&str>,
        mut entries: Vec<WebDavDirEntry>,
    ) -> FsResult<Vec<WebDavDirEntry>> {
        self.input.continuation_token = if is_truncated {
            let token = next_token.ok_or(FsError::GeneralFailure)?;
            if token.as_str().is_empty() || !self.seen_tokens.insert(token.clone()) {
                return Err(FsError::GeneralFailure);
            }
            Some(token)
        } else {
            None
        };

        // "foo-bar" can fall between "foo" and "foo/" across S3 pages.
        while let Some(file) = self.pending_empty_files.first_entry() {
            if is_truncated && Some(file.key().as_str()) > last_key {
                break;
            }
            entries.push(file.remove());
        }
        Ok(entries)
    }
}

/// Buffered/multipart write state shared by a WebDAV file handle.
#[derive(Default)]
struct WebDavWriteState {
    buffer: Vec<u8>,
    upload_id: Option<String>,
    parts: Vec<CompletedPart>,
    total_size: u64,
    failed: bool,
    completed: bool,
}

async fn authorize_webdav_op<S>(
    storage: &S,
    session_context: &SessionContext,
    action: S3Action,
    bucket: &str,
    key: &str,
) -> FsResult<()>
where
    S: S3StorageBackend + Debug + Clone + Send + Sync + 'static,
{
    storage
        .authorize_operation(session_context, &action, bucket, Some(key))
        .await
        .map_err(|_| FsError::Forbidden)
}

async fn abort_webdav_multipart<S>(
    storage: &S,
    session_context: &SessionContext,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> bool
where
    S: S3StorageBackend + Debug + Clone + Send + Sync + 'static,
{
    let cleanup = async {
        authorize_webdav_op(storage, session_context, S3Action::AbortMultipartUpload, bucket, key).await?;
        let input = AbortMultipartUploadInput::builder()
            .bucket(BucketName::new(bucket.to_owned()).map_err(|_| FsError::GeneralFailure)?)
            .key(ObjectKey::new(key.to_owned()).map_err(|_| FsError::GeneralFailure)?)
            .build();
        storage
            .abort_multipart_upload(MultipartRequest::abort(input, upload_id.to_owned()), session_context.credentials())
            .await
            .map_err(|_| FsError::GeneralFailure)?;
        Ok::<(), FsError>(())
    };
    if matches!(tokio::time::timeout(WEBDAV_ABORT_TIMEOUT, cleanup).await, Ok(Ok(()))) {
        return true;
    }
    warn!(
        event = EVENT_WEBDAV_MULTIPART_CLEANUP,
        component = LOG_COMPONENT_PROTOCOLS,
        subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
        result = "abort_failed",
        bucket = %bucket,
        object = %key,
        "WebDAV incomplete multipart upload requires lifecycle cleanup"
    );
    false
}

async fn fail_webdav_multipart<S>(
    storage: &S,
    session_context: &SessionContext,
    bucket: &str,
    key: &str,
    state: &mut WebDavWriteState,
) where
    S: S3StorageBackend + Debug + Clone + Send + Sync + 'static,
{
    state.failed = true;
    state.buffer.clear();
    // Keep upload_id in the shared state until the abort completes: if this
    // future is cancelled mid-abort, WebDavFile::drop must still see the
    // pending upload and retry cleanup instead of leaking an orphan upload.
    if let Some(upload_id) = state.upload_id.clone()
        && abort_webdav_multipart(storage, session_context, bucket, key, &upload_id).await
        && state.upload_id.as_deref() == Some(upload_id.as_str())
    {
        state.upload_id = None;
    }
}

async fn upload_webdav_part<S>(
    storage: &S,
    session_context: &SessionContext,
    bucket: &str,
    key: &str,
    state: &mut WebDavWriteState,
) -> FsResult<()>
where
    S: S3StorageBackend + Debug + Clone + Send + Sync + 'static,
{
    if state.failed || state.completed {
        return Err(FsError::GeneralFailure);
    }
    if state.buffer.is_empty() {
        return Ok(());
    }
    if state.parts.len() >= WEBDAV_MAX_MULTIPART_PARTS {
        fail_webdav_multipart(storage, session_context, bucket, key, state).await;
        return Err(FsError::TooLarge);
    }
    // Poison before taking the buffered bytes or awaiting storage: a
    // cancelled upload_part must leave the handle visibly failed so Drop
    // aborts the retained upload instead of flushing partial data.
    state.failed = true;
    let part_data = std::mem::take(&mut state.buffer);

    if state.upload_id.is_none() {
        if authorize_webdav_op(storage, session_context, S3Action::CreateMultipartUpload, bucket, key)
            .await
            .is_err()
        {
            state.failed = true;
            return Err(FsError::Forbidden);
        }
        let input = CreateMultipartUploadInput::builder()
            .bucket(BucketName::new(bucket.to_owned()).map_err(|_| FsError::GeneralFailure)?)
            .key(ObjectKey::new(key.to_owned()).map_err(|_| FsError::GeneralFailure)?)
            .build();
        match storage.create_multipart_upload(input, session_context.credentials()).await {
            Ok(output) if !output.upload_id.is_empty() => state.upload_id = Some(output.upload_id),
            Ok(_) => {
                error!(
                    event = EVENT_WEBDAV_MULTIPART_STATE,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                    result = "upload_id_missing",
                    bucket = %bucket,
                    object = %key,
                    "WebDAV multipart create returned no upload id"
                );
                state.failed = true;
                return Err(FsError::GeneralFailure);
            }
            Err(err) => {
                error!(
                    event = EVENT_WEBDAV_MULTIPART_STATE,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                    state = "create_failed",
                    bucket = %bucket,
                    object = %key,
                    error = %err,
                    "WebDAV multipart create failed"
                );
                state.failed = true;
                return Err(FsError::GeneralFailure);
            }
        }
    }

    let upload_id = state.upload_id.clone().expect("upload id was just established");
    let part_number = match i32::try_from(state.parts.len() + 1) {
        Ok(number) if (1..=WEBDAV_MAX_MULTIPART_PARTS as i32).contains(&number) => number,
        _ => {
            fail_webdav_multipart(storage, session_context, bucket, key, state).await;
            return Err(FsError::TooLarge);
        }
    };
    if authorize_webdav_op(storage, session_context, S3Action::UploadPart, bucket, key)
        .await
        .is_err()
    {
        fail_webdav_multipart(storage, session_context, bucket, key, state).await;
        return Err(FsError::Forbidden);
    }
    let part_len = i64::try_from(part_data.len()).map_err(|_| FsError::TooLarge)?;
    let input = UploadPartInput::builder()
        .bucket(BucketName::new(bucket.to_owned()).map_err(|_| FsError::GeneralFailure)?)
        .key(ObjectKey::new(key.to_owned()).map_err(|_| FsError::GeneralFailure)?)
        .part_number(part_number)
        .content_length(part_len)
        .body(ByteStream::from_bytes(Bytes::from(part_data)))
        .build();
    match storage
        .upload_part(MultipartRequest::upload_part(input, upload_id), session_context.credentials())
        .await
    {
        Ok(output) if output.e_tag != ETag::default() => {
            state.parts.push(CompletedPart {
                e_tag: Some(output.e_tag),
                part_number,
                ..Default::default()
            });
            state.failed = false;
            Ok(())
        }
        Ok(_) => {
            error!(
                event = EVENT_WEBDAV_MULTIPART_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                state = "upload_part_missing_etag",
                bucket = %bucket,
                object = %key,
                part_number,
                "WebDAV multipart upload part returned no ETag"
            );
            fail_webdav_multipart(storage, session_context, bucket, key, state).await;
            Err(FsError::GeneralFailure)
        }
        Err(err) => {
            error!(
                event = EVENT_WEBDAV_MULTIPART_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                state = "upload_part_failed",
                bucket = %bucket,
                object = %key,
                part_number,
                error = %err,
                "WebDAV multipart upload part failed"
            );
            fail_webdav_multipart(storage, session_context, bucket, key, state).await;
            Err(FsError::GeneralFailure)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn append_webdav_data<S>(
    storage: &S,
    session_context: &SessionContext,
    bucket: &str,
    key: &str,
    state: &Arc<Mutex<WebDavWriteState>>,
    position: &Arc<RwLock<u64>>,
    max_body_size: u64,
    part_size: usize,
    data: &[u8],
) -> FsResult<()>
where
    S: S3StorageBackend + Debug + Clone + Send + Sync + 'static,
{
    if data.is_empty() {
        return Ok(());
    }
    let part_size = part_size.max(1);
    let mut state = state.lock().await;
    if state.failed || state.completed {
        return Err(FsError::GeneralFailure);
    }
    let current_position = *position.read().await;
    if current_position != state.total_size {
        return Err(FsError::GeneralFailure);
    }
    let new_total = match state.total_size.checked_add(data.len() as u64) {
        Some(total) if total <= max_body_size => total,
        _ => {
            if state.upload_id.is_some() {
                fail_webdav_multipart(storage, session_context, bucket, key, &mut state).await;
            } else {
                state.failed = true;
                state.buffer.clear();
            }
            return Err(FsError::TooLarge);
        }
    };
    state.total_size = new_total;

    let mut offset = 0;
    while offset < data.len() {
        if state.buffer.len() >= part_size {
            upload_webdav_part(storage, session_context, bucket, key, &mut state).await?;
        }
        let capacity = part_size - state.buffer.len();
        let take = capacity.min(data.len() - offset);
        state.buffer.extend_from_slice(&data[offset..offset + take]);
        offset += take;
    }
    *position.write().await = state.total_size;
    Ok(())
}

/// WebDAV file implementation for reading/writing
pub struct WebDavFile<S>
where
    S: S3StorageBackend + Debug + Clone + Send + Sync + 'static,
{
    /// Storage backend
    storage: S,
    /// Session context for authorization
    session_context: Arc<SessionContext>,
    /// Bucket name
    bucket: String,
    /// Object key
    key: String,
    /// Current position in file (using RwLock for interior mutability in async)
    position: Arc<RwLock<u64>>,
    /// File size (known after metadata or head fetch)
    size: Arc<RwLock<Option<u64>>>,
    /// Buffered/multipart write state. Lock order: `write_state` may be held
    /// while acquiring `position`, never the reverse.
    write_state: Arc<Mutex<WebDavWriteState>>,
    /// Whether we're in write mode
    is_write: bool,
    /// Whether this handle must reject partial/append writes (Content-Range
    /// or PATCH), which S3 whole-object PUT cannot implement safely by
    /// buffering only the patch bytes.
    reject_partial_writes: bool,
    /// Maximum body size for chunked transfers
    max_body_size: u64,
    /// Multipart part threshold for streaming writes
    part_size: usize,
}

impl<S> WebDavFile<S>
where
    S: S3StorageBackend + Debug + Clone + Send + Sync + 'static,
{
    /// Default maximum body size (5GB)
    pub const DEFAULT_MAX_BODY_SIZE: u64 = 5 * 1024 * 1024 * 1024;

    pub fn new(storage: S, session_context: Arc<SessionContext>, bucket: String, key: String, is_write: bool) -> Self {
        Self::with_max_body_size(storage, session_context, bucket, key, is_write, Self::DEFAULT_MAX_BODY_SIZE)
    }

    pub fn with_max_body_size(
        storage: S,
        session_context: Arc<SessionContext>,
        bucket: String,
        key: String,
        is_write: bool,
        max_body_size: u64,
    ) -> Self {
        Self {
            storage,
            session_context,
            bucket,
            key,
            position: Arc::new(RwLock::new(0)),
            size: Arc::new(RwLock::new(None)),
            write_state: Arc::new(Mutex::new(WebDavWriteState::default())),
            is_write,
            reject_partial_writes: false,
            max_body_size,
            part_size: WEBDAV_MULTIPART_PART_SIZE,
        }
    }

    pub(crate) fn with_rejected_partial_writes(mut self, reject: bool) -> Self {
        self.reject_partial_writes = reject;
        self
    }

    #[cfg(test)]
    fn with_part_size(mut self, part_size: usize) -> Self {
        self.part_size = part_size;
        self
    }
}

impl<S> Drop for WebDavFile<S>
where
    S: S3StorageBackend + Debug + Clone + Send + Sync + 'static,
{
    fn drop(&mut self) {
        let (pending_upload_id, contended) = match self.write_state.try_lock() {
            Ok(mut state) => {
                if state.completed {
                    return;
                }
                match state.upload_id.take() {
                    Some(upload_id) => (Some(upload_id), false),
                    None => return,
                }
            }
            Err(_) => (None, true),
        };

        let state = Arc::clone(&self.write_state);
        let storage = self.storage.clone();
        let session_context = Arc::clone(&self.session_context);
        let bucket = self.bucket.clone();
        let key = self.key.clone();
        let (Ok(runtime), Ok(permit)) = (
            tokio::runtime::Handle::try_current(),
            Arc::clone(&WEBDAV_ABORT_PERMITS).try_acquire_owned(),
        ) else {
            warn!(
                event = EVENT_WEBDAV_MULTIPART_CLEANUP,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                result = "abort_unavailable",
                "WebDAV incomplete multipart upload requires lifecycle cleanup"
            );
            return;
        };
        runtime.spawn(async move {
            let _permit = permit;
            let upload_id = if let Some(upload_id) = pending_upload_id {
                Some(upload_id)
            } else if contended {
                let mut state = state.lock().await;
                if state.completed { None } else { state.upload_id.take() }
            } else {
                None
            };
            if let Some(upload_id) = upload_id {
                abort_webdav_multipart(&storage, &session_context, &bucket, &key, &upload_id).await;
            }
        });
    }
}

impl<S> Debug for WebDavFile<S>
where
    S: S3StorageBackend + Debug + Clone + Send + Sync + 'static,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebDavFile")
            .field("bucket", &self.bucket)
            .field("key", &self.key)
            .field("position", &"<locked>")
            .finish()
    }
}

impl<S> DavFile for WebDavFile<S>
where
    S: S3StorageBackend + Debug + Clone + Send + Sync + 'static,
{
    fn metadata(&mut self) -> FsFuture<'_, Box<dyn DavMetaData>> {
        let storage = self.storage.clone();
        let session_context = self.session_context.clone();
        let bucket = self.bucket.clone();
        let key = self.key.clone();
        let size_state = self.size.clone();

        async move {
            match storage.head_object(&bucket, &key, session_context.credentials()).await {
                Ok(output) => {
                    let size = output.content_length.unwrap_or(0).max(0) as u64;
                    *size_state.write().await = Some(size);
                    let modified = output
                        .last_modified
                        .map(timestamp_to_system_time)
                        .unwrap_or_else(SystemTime::now);

                    Ok(Box::new(WebDavMetaData {
                        size,
                        modified,
                        created: modified,
                        is_dir: false,
                        etag: output.e_tag.as_ref().map(etag_to_string),
                        content_type: output.content_type,
                    }) as Box<dyn DavMetaData>)
                }
                Err(e) => {
                    error!(
                        event = EVENT_WEBDAV_OBJECT_METADATA_FAILED,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                        bucket = %bucket,
                        object = %key,
                        error = %e,
                        "webdav object metadata failed"
                    );
                    Err(FsError::NotFound)
                }
            }
        }
        .boxed()
    }

    fn write_buf(&mut self, mut buf: Box<dyn bytes::Buf + Send>) -> FsFuture<'_, ()> {
        let storage = self.storage.clone();
        let session_context = self.session_context.clone();
        let bucket = self.bucket.clone();
        let key = self.key.clone();
        let write_state = self.write_state.clone();
        let position = self.position.clone();
        let is_write = self.is_write;
        let max_body_size = self.max_body_size;
        let part_size = self.part_size;
        let reject_partial_writes = self.reject_partial_writes;
        async move {
            if !is_write {
                return Err(FsError::Forbidden);
            }
            if reject_partial_writes {
                return Err(FsError::NotImplemented);
            }
            while buf.has_remaining() {
                let chunk = buf.chunk();
                let len = chunk.len();
                append_webdav_data(
                    &storage,
                    &session_context,
                    &bucket,
                    &key,
                    &write_state,
                    &position,
                    max_body_size,
                    part_size,
                    chunk,
                )
                .await?;
                buf.advance(len);
            }
            Ok(())
        }
        .boxed()
    }

    fn write_bytes(&mut self, buf: Bytes) -> FsFuture<'_, ()> {
        let storage = self.storage.clone();
        let session_context = self.session_context.clone();
        let bucket = self.bucket.clone();
        let key = self.key.clone();
        let write_state = self.write_state.clone();
        let position = self.position.clone();
        let is_write = self.is_write;
        let max_body_size = self.max_body_size;
        let part_size = self.part_size;
        let reject_partial_writes = self.reject_partial_writes;
        async move {
            if !is_write {
                return Err(FsError::Forbidden);
            }
            if reject_partial_writes {
                return Err(FsError::NotImplemented);
            }
            append_webdav_data(
                &storage,
                &session_context,
                &bucket,
                &key,
                &write_state,
                &position,
                max_body_size,
                part_size,
                &buf,
            )
            .await
        }
        .boxed()
    }

    fn read_bytes(&mut self, count: usize) -> FsFuture<'_, Bytes> {
        let storage = self.storage.clone();
        let session_context = self.session_context.clone();
        let bucket = self.bucket.clone();
        let key = self.key.clone();
        let position = self.position.clone();

        async move {
            let start_pos = *position.read().await;
            match storage
                .get_object_range(&bucket, &key, session_context.credentials(), start_pos, count as u64)
                .await
            {
                Ok(output) => {
                    if let Some(body) = output.body {
                        let mut data = Vec::new();
                        let mut stream = body;
                        loop {
                            match futures_util::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_read(cx)).await {
                                Ok(PayloadRead::Chunk(bytes)) => data.extend_from_slice(&bytes),
                                Ok(PayloadRead::Eof { .. }) => break,
                                Err(e) => {
                                    error!(
                                        event = EVENT_WEBDAV_STREAM_READ_FAILED,
                                        component = LOG_COMPONENT_PROTOCOLS,
                                        subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                                        bucket = %bucket,
                                        object = %key,
                                        error = %e,
                                        "webdav stream read failed"
                                    );
                                    return Err(FsError::GeneralFailure);
                                }
                            }
                        }
                        // Update position after successful read
                        let bytes_read = data.len() as u64;
                        *position.write().await = start_pos + bytes_read;
                        Ok(Bytes::from(data))
                    } else {
                        Ok(Bytes::new())
                    }
                }
                Err(e) => {
                    error!(
                        event = EVENT_WEBDAV_OBJECT_READ_FAILED,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                        bucket = %bucket,
                        object = %key,
                        start_pos,
                        read_len = count,
                        error = %e,
                        "webdav object read failed"
                    );
                    Err(FsError::GeneralFailure)
                }
            }
        }
        .boxed()
    }

    fn seek(&mut self, pos: SeekFrom) -> FsFuture<'_, u64> {
        let storage = self.storage.clone();
        let session_context = self.session_context.clone();
        let bucket = self.bucket.clone();
        let key = self.key.clone();
        let position = self.position.clone();
        let size_state = self.size.clone();
        let write_state = self.write_state.clone();
        let is_write = self.is_write;

        async move {
            let current_pos = *position.read().await;
            if is_write {
                let end_pos = if matches!(pos, SeekFrom::End(_)) {
                    write_state.lock().await.total_size
                } else {
                    0
                };
                let new_pos = match pos {
                    SeekFrom::Start(offset) => offset,
                    SeekFrom::End(offset) => {
                        if offset < 0 {
                            end_pos.saturating_sub(offset.unsigned_abs())
                        } else {
                            end_pos.saturating_add(offset as u64)
                        }
                    }
                    SeekFrom::Current(offset) => {
                        if offset < 0 {
                            current_pos.saturating_sub(offset.unsigned_abs())
                        } else {
                            current_pos.saturating_add(offset as u64)
                        }
                    }
                };
                *position.write().await = new_pos;
                return Ok(new_pos);
            }
            let file_size = if matches!(pos, SeekFrom::End(_)) {
                let cached = *size_state.read().await;
                match cached {
                    Some(size) => size,
                    None => {
                        authorize_webdav_op(&storage, &session_context, S3Action::HeadObject, &bucket, &key).await?;
                        let output = storage
                            .head_object(&bucket, &key, session_context.credentials())
                            .await
                            .map_err(|_| FsError::NotFound)?;
                        let size = output.content_length.unwrap_or(0).max(0) as u64;
                        *size_state.write().await = Some(size);
                        size
                    }
                }
            } else {
                0
            };
            let new_pos = match pos {
                SeekFrom::Start(offset) => offset,
                SeekFrom::End(offset) => {
                    if offset < 0 {
                        file_size.saturating_sub(offset.unsigned_abs())
                    } else {
                        file_size.saturating_add(offset as u64)
                    }
                }
                SeekFrom::Current(offset) => {
                    if offset < 0 {
                        current_pos.saturating_sub(offset.unsigned_abs())
                    } else {
                        current_pos.saturating_add(offset as u64)
                    }
                }
            };
            // Persist the new position
            *position.write().await = new_pos;
            Ok(new_pos)
        }
        .boxed()
    }

    fn flush(&mut self) -> FsFuture<'_, ()> {
        let storage = self.storage.clone();
        let session_context = self.session_context.clone();
        let bucket = self.bucket.clone();
        let key = self.key.clone();
        let write_state = self.write_state.clone();
        let is_write = self.is_write;
        let reject_partial_writes = self.reject_partial_writes;
        let size_state = self.size.clone();

        async move {
            if !is_write {
                return Ok(());
            }
            if reject_partial_writes {
                return Err(FsError::NotImplemented);
            }

            let mut state = write_state.lock().await;
            if state.completed {
                return Ok(());
            }
            if state.failed {
                return Err(FsError::GeneralFailure);
            }

            if state.upload_id.is_some() {
                if !state.buffer.is_empty() {
                    upload_webdav_part(&storage, &session_context, &bucket, &key, &mut state).await?;
                }
                let upload_id = state.upload_id.clone().ok_or(FsError::GeneralFailure)?;
                if state.parts.is_empty() {
                    fail_webdav_multipart(&storage, &session_context, &bucket, &key, &mut state).await;
                    return Err(FsError::GeneralFailure);
                }
                if authorize_webdav_op(&storage, &session_context, S3Action::CompleteMultipartUpload, &bucket, &key)
                    .await
                    .is_err()
                {
                    fail_webdav_multipart(&storage, &session_context, &bucket, &key, &mut state).await;
                    return Err(FsError::Forbidden);
                }
                // Poison before moving completed parts into the completion
                // request; cancellation during complete leaves failed=true
                // so Drop aborts the retained upload.
                state.failed = true;
                let parts = std::mem::take(&mut state.parts);
                let part_count = parts.len();
                let input = CompleteMultipartUploadInput::builder()
                    .bucket(BucketName::new(bucket.clone()).map_err(|_| FsError::GeneralFailure)?)
                    .key(ObjectKey::new(key.clone()).map_err(|_| FsError::GeneralFailure)?)
                    .multipart_upload(CompletedMultipartUpload { parts })
                    .build();
                match storage
                    .complete_multipart_upload(MultipartRequest::complete(input, upload_id), session_context.credentials())
                    .await
                {
                    Ok(_) => {
                        let file_size = state.total_size;
                        state.upload_id = None;
                        state.failed = false;
                        state.completed = true;
                        drop(state);
                        debug!(
                            event = EVENT_WEBDAV_OBJECT_WRITE_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                            state = "flushed_multipart",
                            bucket = %bucket,
                            object = %key,
                            file_size,
                            part_count,
                            "WebDAV multipart flush completed"
                        );
                        *size_state.write().await = Some(file_size);
                        Ok(())
                    }
                    Err(err) => {
                        error!(
                            event = EVENT_WEBDAV_OBJECT_WRITE_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                            state = "complete_multipart_failed",
                            bucket = %bucket,
                            object = %key,
                            part_count,
                            error = %err,
                            "WebDAV multipart complete failed"
                        );
                        fail_webdav_multipart(&storage, &session_context, &bucket, &key, &mut state).await;
                        Err(FsError::GeneralFailure)
                    }
                }
            } else {
                // Small object: preserve the single PutObject path. Poison before
                // moving the buffer into the request so cancellation cannot leave
                // a partially consumed handle looking healthy.
                let file_size = state.buffer.len();
                state.failed = true;
                let data_bytes = Bytes::from(std::mem::take(&mut state.buffer));

                let streaming_blob = ByteStream::from_bytes(data_bytes);
                let put_input = PutObjectInput::builder()
                    .bucket(BucketName::new(bucket.clone()).map_err(|_| FsError::GeneralFailure)?)
                    .key(ObjectKey::new(key.clone()).map_err(|_| FsError::GeneralFailure)?)
                    .content_length(file_size as i64)
                    .body(streaming_blob)
                    .build();

                match storage.put_object(put_input, session_context.credentials()).await {
                    Ok(_) => {
                        state.failed = false;
                        state.completed = true;
                        drop(state);
                        debug!(
                            event = EVENT_WEBDAV_OBJECT_WRITE_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                            state = "flushed",
                            bucket = %bucket,
                            object = %key,
                            file_size,
                            "WebDAV object flush completed"
                        );
                        *size_state.write().await = Some(file_size as u64);
                        Ok(())
                    }
                    Err(e) => {
                        state.failed = true;
                        drop(state);
                        error!(
                            event = EVENT_WEBDAV_OBJECT_WRITE_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                            state = "flush_failed",
                            bucket = %bucket,
                            object = %key,
                            file_size,
                            error = %e,
                            "WebDAV object flush failed"
                        );
                        Err(FsError::GeneralFailure)
                    }
                }
            }
        }
        .boxed()
    }
}

/// WebDAV filesystem driver implementation
pub struct WebDavDriver<S>
where
    S: S3StorageBackend + Debug + Clone + Send + Sync + 'static,
{
    /// Storage backend for S3 operations
    storage: S,
    /// Session context for authorization
    session_context: Arc<SessionContext>,
    /// Policy-safe WebDAV request headers used by IAM conditions.
    request_headers: Option<http::HeaderMap>,
    /// Whether the WebDAV connection uses TLS.
    secure_transport: bool,
    /// Maximum body size applied to opened write handles.
    max_body_size: u64,
}

enum ResolvedPath {
    File(Box<HeadObjectOutput>),
    Directory {
        prefix: String,
        metadata: Option<Box<HeadObjectOutput>>,
    },
}

enum HeadObjectProbe {
    Forbidden,
    Missing,
    Found(Box<HeadObjectOutput>),
}

impl<S> Debug for WebDavDriver<S>
where
    S: S3StorageBackend + Debug + Clone + Send + Sync + 'static,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebDavDriver").field("storage", &"StorageBackend").finish()
    }
}

impl<S> Clone for WebDavDriver<S>
where
    S: S3StorageBackend + Debug + Clone + Send + Sync + 'static,
{
    fn clone(&self) -> Self {
        Self {
            storage: self.storage.clone(),
            session_context: self.session_context.clone(),
            request_headers: self.request_headers.clone(),
            secure_transport: self.secure_transport,
            max_body_size: self.max_body_size,
        }
    }
}

fn mkcol_write_error(error: &(dyn std::error::Error + 'static)) -> FsError {
    let s3_exists = error
        .downcast_ref::<rustfs_s3_types::S3Error>()
        .is_some_and(|err| matches!(err.code(), S3ErrorCode::PreconditionFailed | S3ErrorCode::BucketAlreadyExists));
    #[cfg(test)]
    let exists = s3_exists
        || matches!(
            error.downcast_ref::<crate::common::dummy_storage::DummyError>(),
            Some(crate::common::dummy_storage::DummyError::BucketAlreadyExists(_))
        );
    #[cfg(not(test))]
    let exists = s3_exists;
    if exists { FsError::Exists } else { FsError::GeneralFailure }
}

impl<S> WebDavDriver<S>
where
    S: S3StorageBackend + Debug + Clone + Send + Sync + 'static,
{
    /// Create a new WebDAV driver with the given storage backend and session context
    pub fn new(storage: S, session_context: Arc<SessionContext>) -> Self {
        Self {
            storage,
            session_context,
            request_headers: None,
            secure_transport: false,
            max_body_size: WebDavFile::<S>::DEFAULT_MAX_BODY_SIZE,
        }
    }

    /// Attach the request context used by IAM policy conditions.
    pub fn with_request_context(mut self, request_headers: http::HeaderMap, secure_transport: bool) -> Self {
        let session = Arc::make_mut(&mut self.session_context);
        session.request_headers = request_headers.clone();
        session.secure_transport = secure_transport;
        self.request_headers = Some(request_headers);
        self.secure_transport = secure_transport;
        self
    }

    /// Apply the listener's configured maximum body size to opened files.
    pub fn with_max_body_size(mut self, max_body_size: u64) -> Self {
        self.max_body_size = max_body_size;
        self
    }

    fn credentials(&self) -> &Credentials {
        self.session_context.credentials()
    }

    fn is_missing_head_object_error<E: std::fmt::Display + 'static>(error: &E) -> bool {
        let any = error as &dyn std::any::Any;
        if let Some(err) = any.downcast_ref::<rustfs_s3_types::S3Error>() {
            return matches!(err.code(), S3ErrorCode::NoSuchKey | S3ErrorCode::NoSuchBucket);
        }
        #[cfg(test)]
        if let Some(err) = any.downcast_ref::<crate::common::dummy_storage::DummyError>() {
            return matches!(
                err,
                crate::common::dummy_storage::DummyError::NoSuchKey(_)
                    | crate::common::dummy_storage::DummyError::NoSuchBucket(_)
            );
        }
        false
    }

    async fn prefix_has_entries(&self, bucket: &str, prefix: &str) -> FsResult<bool> {
        let list_input = ListObjectsV2Input::builder()
            .bucket(BucketName::new(bucket.to_string()).map_err(|_| FsError::GeneralFailure)?)
            .prefix(prefix.to_string())
            .max_keys(1)
            .build();

        self.storage
            .authorize_list_objects(&self.session_context, &list_input)
            .await
            .map_err(|error| match error {
                AuthorizationError::AccessDenied => FsError::Forbidden,
                AuthorizationError::IamUnavailable => FsError::GeneralFailure,
            })?;

        let output = self
            .storage
            .list_objects_v2(&self.session_context, list_input)
            .await
            .map_err(|e| {
                error!(
                    event = EVENT_WEBDAV_LIST_FAILED,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                    bucket = %bucket,
                    prefix = %prefix,
                    error = %e,
                    "webdav list failed"
                );
                FsError::GeneralFailure
            })?;

        Ok(!output.contents.is_empty() || !output.common_prefixes.is_empty())
    }

    async fn copy_object_streaming(&self, src_bucket: &str, src_key: &str, dst_bucket: &str, dst_key: &str) -> FsResult<()> {
        let credentials = self.credentials();
        let get_output = self
            .storage
            .get_object(src_bucket, src_key, credentials, None)
            .await
            .map_err(|e| {
                error!(
                    event = EVENT_WEBDAV_COPY_FAILED,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                    state = "source_read_failed",
                    src_bucket = %src_bucket,
                    src_object = %src_key,
                    dst_bucket = %dst_bucket,
                    dst_object = %dst_key,
                    error = %e,
                    "webdav copy failed"
                );
                FsError::GeneralFailure
            })?;

        let GetObjectOutput {
            body,
            content_length,
            content_type,
            content_encoding,
            content_language,
            content_disposition,
            cache_control,
            expires,
            metadata,
            ..
        } = get_output;
        let body = body.ok_or_else(|| {
            error!(
                event = EVENT_WEBDAV_COPY_FAILED,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                state = "source_body_missing",
                src_bucket = %src_bucket,
                src_object = %src_key,
                dst_bucket = %dst_bucket,
                dst_object = %dst_key,
                "webdav copy failed"
            );
            FsError::GeneralFailure
        })?;

        // PutObject's gateway DTO requires an i64, so use -1 as the unknown
        // length sentinel. The storage adapter turns it back into an absent
        // Content-Length instead of advertising a zero-byte body.
        let content_length = copy_content_length(content_length, body.remaining_length().get());
        let put_input = PutObjectInput {
            bucket: BucketName::new(dst_bucket.to_string()).map_err(|_| FsError::GeneralFailure)?,
            key: ObjectKey::new(dst_key.to_string()).map_err(|_| FsError::GeneralFailure)?,
            content_length,
            body: Some(body),
            content_type,
            content_encoding,
            content_language,
            content_disposition,
            cache_control,
            expires,
            metadata,
            ..Default::default()
        };

        self.storage.put_object(put_input, credentials).await.map_err(|e| {
            error!(
                event = EVENT_WEBDAV_COPY_FAILED,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                state = "destination_write_failed",
                src_bucket = %src_bucket,
                src_object = %src_key,
                dst_bucket = %dst_bucket,
                dst_object = %dst_key,
                error = %e,
                "webdav copy failed"
            );
            FsError::GeneralFailure
        })?;

        Ok(())
    }

    async fn execute_directory_rename_pairs(
        &self,
        src_bucket: &str,
        dst_bucket: &str,
        rename_pairs: &[(String, String)],
    ) -> FsResult<()> {
        let credentials = self.credentials();

        for (src_obj_key, dst_obj_key) in rename_pairs {
            self.copy_object_streaming(src_bucket, src_obj_key, dst_bucket, dst_obj_key)
                .await?;
        }

        for (src_obj_key, _) in rename_pairs {
            self.storage
                .delete_object(src_bucket, src_obj_key, credentials)
                .await
                .map_err(|e| {
                    error!(
                        event = EVENT_WEBDAV_DELETE_FAILED,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                        state = "rename_cleanup_failed",
                        bucket = %src_bucket,
                        object = %src_obj_key,
                        error = %e,
                        "webdav delete failed"
                    );
                    FsError::GeneralFailure
                })?;
        }

        Ok(())
    }

    async fn probe_head_object(&self, bucket: &str, key: &str) -> FsResult<HeadObjectProbe> {
        let credentials = self.credentials();

        match self
            .storage
            .authorize_operation(&self.session_context, &S3Action::HeadObject, bucket, Some(key))
            .await
        {
            Ok(()) => {}
            Err(AuthorizationError::AccessDenied) => return Ok(HeadObjectProbe::Forbidden),
            Err(AuthorizationError::IamUnavailable) => return Err(FsError::GeneralFailure),
        }

        match self.storage.head_object(bucket, key, credentials).await {
            Ok(output) => Ok(HeadObjectProbe::Found(Box::new(output))),
            Err(e) => {
                let err_msg = e.to_string();
                if Self::is_missing_head_object_error(&e) {
                    Ok(HeadObjectProbe::Missing)
                } else {
                    error!(
                        event = EVENT_WEBDAV_PROBE_FAILED,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                        bucket = %bucket,
                        object = %key,
                        error = %err_msg,
                        "webdav probe failed"
                    );
                    Err(FsError::GeneralFailure)
                }
            }
        }
    }

    async fn resolve_path(&self, bucket: &str, key: &str) -> FsResult<ResolvedPath> {
        let prefix = format!("{}/", key);
        let mut had_visibility = false;

        match self.probe_head_object(bucket, key).await? {
            HeadObjectProbe::Found(output) => {
                let size = output.content_length.unwrap_or(0) as u64;
                let is_dir_marker = output.content_type.as_deref() == Some("application/x-directory");

                if is_dir_marker {
                    return Ok(ResolvedPath::Directory {
                        prefix,
                        metadata: Some(output),
                    });
                }

                let has_entries = if size == 0 {
                    match self.prefix_has_entries(bucket, &prefix).await {
                        Ok(has_entries) => has_entries,
                        Err(FsError::Forbidden) => false,
                        Err(error) => return Err(error),
                    }
                } else {
                    false
                };
                if has_entries {
                    return Ok(ResolvedPath::Directory {
                        prefix,
                        metadata: Some(output),
                    });
                }

                return Ok(ResolvedPath::File(output));
            }
            HeadObjectProbe::Missing => {
                had_visibility = true;
            }
            HeadObjectProbe::Forbidden => {}
        }

        match self.probe_head_object(bucket, &prefix).await? {
            HeadObjectProbe::Found(output) => {
                return Ok(ResolvedPath::Directory {
                    prefix,
                    metadata: Some(output),
                });
            }
            HeadObjectProbe::Missing => {
                had_visibility = true;
            }
            HeadObjectProbe::Forbidden => {}
        }

        match self.prefix_has_entries(bucket, &prefix).await {
            Ok(true) => return Ok(ResolvedPath::Directory { prefix, metadata: None }),
            Ok(false) => had_visibility = true,
            Err(FsError::Forbidden) => {}
            Err(error) => return Err(error),
        }

        if had_visibility {
            Err(FsError::NotFound)
        } else {
            Err(FsError::Forbidden)
        }
    }

    /// Parse WebDAV path to bucket and object key
    fn parse_path(&self, path: &DavPath) -> Result<(String, Option<String>), FsError> {
        let path_str = path.as_url_string();
        let decoded_path = percent_decode_str(&path_str)
            .decode_utf8()
            .map_err(|_| FsError::GeneralFailure)?;

        if decoded_path.chars().any(char::is_control) {
            return Err(FsError::GeneralFailure);
        }

        let cleaned_path = path::clean(&decoded_path);
        let (bucket, object) = path::path_to_bucket_object(&cleaned_path);

        if bucket.is_empty() {
            return Ok((String::new(), None));
        }

        if path::contains_dir_marker(&object) {
            return Err(FsError::GeneralFailure);
        }

        let key = if object.is_empty() { None } else { Some(object) };
        Ok((bucket, key))
    }

    fn parse_rename_paths(&self, from: &DavPath, to: &DavPath) -> FsResult<(String, String, String, String)> {
        let (src_bucket, src_key) = self.parse_path(from)?;
        let (dst_bucket, dst_key) = self.parse_path(to)?;

        let src_key = src_key.ok_or(FsError::Forbidden)?;
        let dst_key = dst_key.ok_or(FsError::Forbidden)?;
        if rename_paths_overlap(&src_bucket, &src_key, &dst_bucket, &dst_key) {
            return Err(FsError::Forbidden);
        }
        Ok((src_bucket, src_key, dst_bucket, dst_key))
    }

    /// Check if path is root
    fn is_root(&self, path: &DavPath) -> bool {
        let path_str = path.as_url_string();
        path_str == "/" || path_str.is_empty()
    }

    /// List all buckets (for root path)
    async fn list_buckets(&self) -> FsResult<Vec<WebDavDirEntry>> {
        match self
            .storage
            .authorize_operation(&self.session_context, &S3Action::ListBuckets, "", None)
            .await
        {
            Ok(()) => {
                let credentials = self.credentials();
                return match self.storage.list_buckets(credentials).await {
                    Ok(output) => Ok(Self::bucket_entries(output)),
                    Err(error) => {
                        error!(
                            event = EVENT_WEBDAV_BUCKET_LIST_FAILED,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                            error = %error,
                            access_key = %MaskedAccessKey(credentials.access_key.as_str()),
                            "webdav bucket list failed"
                        );
                        Err(FsError::GeneralFailure)
                    }
                };
            }
            Err(AuthorizationError::AccessDenied) => {}
            Err(AuthorizationError::IamUnavailable) => return Err(FsError::GeneralFailure),
        }

        let Some(request_headers) = self.request_headers.as_ref() else {
            return Err(FsError::Forbidden);
        };
        let result = self
            .storage
            .list_buckets_for_session(&self.session_context, request_headers, self.secure_transport)
            .await;

        match result {
            Ok(output) => Ok(Self::bucket_entries(output)),
            Err(e) => {
                if matches!(e.code(), S3ErrorCode::AccessDenied) {
                    return Err(FsError::Forbidden);
                }
                error!(
                    event = EVENT_WEBDAV_BUCKET_LIST_FAILED,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                    error = %e,
                    access_key = %MaskedAccessKey(&self.session_context.principal.user_identity.credentials.access_key),
                    "webdav bucket list failed"
                );
                Err(FsError::GeneralFailure)
            }
        }
    }

    fn bucket_entries(output: ListBucketsOutput) -> Vec<WebDavDirEntry> {
        output
            .buckets
            .into_iter()
            .map(|bucket| {
                let name = bucket.name.as_str().to_owned();
                let modified = timestamp_to_system_time(bucket.creation_date);
                WebDavDirEntry {
                    name,
                    metadata: WebDavMetaData {
                        size: 0,
                        modified,
                        created: modified,
                        is_dir: true,
                        etag: None,
                        content_type: None,
                    },
                }
            })
            .collect()
    }

    async fn list_objects(&self, bucket: &str, prefix: Option<&str>) -> FsResult<FsStream<Box<dyn DavDirEntry>>> {
        let input = ListObjectsV2Input::builder()
            .bucket(BucketName::new(bucket.to_string()).map_err(|_| FsError::GeneralFailure)?)
            .prefix(path::retain_slash(prefix.unwrap_or_default()))
            .delimiter("/".to_string())
            .build();
        let mut listing = DirectoryListing {
            input,
            seen_tokens: HashSet::new(),
            pending_empty_files: BTreeMap::new(),
        };

        // Preserve read_dir's immediate authorization and first-page errors.
        let first = self.list_page(&mut listing).await?;
        let rest = stream::try_unfold((self.clone(), listing), |(driver, mut listing)| async move {
            if listing.input.continuation_token.is_none() {
                return Ok::<_, FsError>(None);
            }
            let entries = driver.list_page(&mut listing).await?;
            Ok(Some((stream::iter(entries.into_iter().map(Ok)), (driver, listing))))
        });
        let entries = stream::iter(first.into_iter().map(Ok)).chain(rest.try_flatten());
        Ok(Box::pin(entries.map_ok(|entry| Box::new(entry) as Box<dyn DavDirEntry>)))
    }

    async fn list_page(&self, listing: &mut DirectoryListing) -> FsResult<Vec<WebDavDirEntry>> {
        let input = &listing.input;
        self.storage
            .authorize_list_objects(&self.session_context, input)
            .await
            .map_err(|_| FsError::Forbidden)?;

        let prefix = input.prefix.as_deref().unwrap_or_default();
        match self.storage.list_objects_v2(&self.session_context, input.clone()).await {
            Ok(page) => {
                let mut entries = Vec::new();
                let mut last_key = None;
                for obj in &page.contents {
                    let key = obj.key.as_str();
                    let Some(name) = direct_child_name(key, prefix) else { continue };

                    last_key = Some(key);
                    let modified = timestamp_to_system_time(obj.last_modified);
                    let entry = WebDavDirEntry {
                        name: name.to_owned(),
                        metadata: WebDavMetaData {
                            size: obj.size.max(0) as u64,
                            modified,
                            created: modified,
                            is_dir: false,
                            etag: obj.e_tag.as_ref().map(etag_to_string),
                            content_type: None,
                        },
                    };
                    if entry.metadata.size == 0 {
                        listing.pending_empty_files.insert(format!("{key}/"), entry);
                    } else {
                        entries.push(entry);
                    }
                }

                // Add directories (common prefixes)
                for dir in &page.common_prefixes {
                    let Some(dir_name) = dir.prefix.strip_suffix('/').and_then(|key| direct_child_name(key, prefix)) else {
                        continue;
                    };
                    last_key = last_key.max(Some(dir.prefix.as_str()));
                    listing.pending_empty_files.remove(&dir.prefix);
                    entries.push(WebDavDirEntry {
                        name: dir_name.to_owned(),
                        metadata: WebDavMetaData {
                            size: 0,
                            modified: SystemTime::now(),
                            created: SystemTime::now(),
                            is_dir: true,
                            etag: None,
                            content_type: None,
                        },
                    });
                }

                listing.finish_page(page.is_truncated, page.next_continuation_token, last_key, entries)
            }
            Err(e) => {
                error!(
                    event = EVENT_WEBDAV_LIST_FAILED,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                    result = "failed",
                    bucket = %input.bucket.as_str(),
                    prefix = %prefix,
                    error = %e,
                    "webdav list failed"
                );
                Err(FsError::GeneralFailure)
            }
        }
    }

    /// Recursively delete all objects in a bucket, then delete the bucket itself
    async fn delete_bucket_recursively(&self, bucket: &str) -> FsResult<()> {
        // SECURITY: s3:DeleteBucket does not imply the right to destroy the
        // bucket contents. Enumerating and deleting each object are separate
        // authorization boundaries and must be cleared on their own.
        // First, delete all objects in the bucket (with pagination)
        let mut continuation_token = None;
        loop {
            let mut list_input =
                ListObjectsV2Input::builder().bucket(BucketName::new(bucket.to_string()).map_err(|_| FsError::GeneralFailure)?);

            if let Some(token) = continuation_token {
                list_input = list_input.continuation_token(token);
            }

            let list_input = list_input.build();

            self.storage
                .authorize_list_objects(&self.session_context, &list_input)
                .await
                .map_err(|_| FsError::Forbidden)?;

            let output = self
                .storage
                .list_objects_v2(&self.session_context, list_input)
                .await
                .map_err(|e| {
                    error!(
                        event = EVENT_WEBDAV_LIST_FAILED,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                        bucket = %bucket,
                        prefix = "",
                        error = %e,
                        "webdav list failed"
                    );
                    FsError::GeneralFailure
                })?;

            // Delete all objects in this page
            for obj in output.contents {
                let obj_key = obj.key.as_str();
                self.storage
                    .authorize_operation(&self.session_context, &S3Action::DeleteObject, bucket, Some(obj_key))
                    .await
                    .map_err(|_| FsError::Forbidden)?;

                self.storage
                    .delete_object(bucket, obj_key, self.credentials())
                    .await
                    .map_err(|e| {
                        error!(
                            event = EVENT_WEBDAV_DELETE_FAILED,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                            state = "bucket_child_delete_failed",
                            bucket = %bucket,
                            object = %obj_key,
                            error = %e,
                            "webdav delete failed"
                        );
                        FsError::GeneralFailure
                    })?;
            }

            // Check if there are more objects
            if !output.is_truncated {
                break;
            }
            continuation_token = output.next_continuation_token;
        }

        // Then delete the bucket
        match self.storage.delete_bucket(bucket, self.credentials()).await {
            Ok(_) => Ok(()),
            Err(e) if e.to_string().contains("NoSuchBucket") => Ok(()),
            Err(e) => {
                error!(
                    event = EVENT_WEBDAV_DELETE_FAILED,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                    state = "bucket_delete_failed",
                    bucket = %bucket,
                    error = %e,
                    "webdav delete failed"
                );
                Err(FsError::GeneralFailure)
            }
        }
    }
}

/// Resolve the single (used, total) quota pair dav-server can report.
///
/// dav-server queries quota once per request without a path argument, so
/// per-bucket reporting is impossible and the answer is session-scoped. When
/// every visible bucket has a hard quota the pair is the summed cached usage
/// against the summed limits; a bucket whose usage cache has no scanner
/// snapshot yet counts as zero until the first complete cycle lands.
/// Otherwise the pair falls back to the cluster's usable capacity (the
/// console dashboard numbers, already erasure-aware). `None` makes dav-server
/// omit quota properties from the PROPFIND response entirely.
fn aggregate_session_capacity(view: &SessionCapacityView) -> Option<(u64, Option<u64>)> {
    if !view.buckets.is_empty() && view.buckets.iter().all(|bucket| bucket.quota_limit.is_some()) {
        let used = view
            .buckets
            .iter()
            .fold(0_u64, |acc, bucket| acc.saturating_add(bucket.usage.unwrap_or(0)));
        let total = view
            .buckets
            .iter()
            .fold(0_u64, |acc, bucket| acc.saturating_add(bucket.quota_limit.unwrap_or(0)));
        return Some((used, Some(total)));
    }
    view.cluster_usable.map(|(used, total)| (used, Some(total)))
}

/// Moving into a descendant can re-list newly written keys. Overwriting an
/// ancestor would delete the source along with the destination tree.
fn rename_paths_overlap(src_bucket: &str, src_key: &str, dst_bucket: &str, dst_key: &str) -> bool {
    if src_bucket != dst_bucket {
        return false;
    }
    let src = src_key.trim_end_matches('/');
    let dst = dst_key.trim_end_matches('/');
    let nested = |key: &str, parent: &str| key.strip_prefix(parent).is_some_and(|rest| rest.starts_with('/'));
    src == dst || nested(dst, src) || nested(src, dst)
}

impl<S> DavFileSystem for WebDavDriver<S>
where
    S: S3StorageBackend + Debug + Clone + Send + Sync + 'static,
{
    fn open<'a>(&'a self, path: &'a DavPath, options: OpenOptions) -> FsFuture<'a, Box<dyn DavFile>> {
        let storage = self.storage.clone();
        let session_context = self.session_context.clone();
        let max_body_size = self.max_body_size;

        async move {
            let (bucket, key) = self.parse_path(path)?;

            if bucket.is_empty() {
                return Err(FsError::Forbidden);
            }

            let key = key.ok_or(FsError::Forbidden)?; // Cannot open a bucket as a file

            // Check authorization based on operation type
            if options.write || options.create || options.create_new || options.append {
                self.storage
                    .authorize_operation(&session_context, &S3Action::PutObject, &bucket, Some(&key))
                    .await
                    .map_err(|_| FsError::Forbidden)?;
            } else {
                self.storage
                    .authorize_operation(&session_context, &S3Action::GetObject, &bucket, Some(&key))
                    .await
                    .map_err(|_| FsError::Forbidden)?;
            }

            let is_write = options.write || options.create || options.create_new || options.append;
            // A WebDAV partial PUT (Content-Range) or PATCH opens with
            // truncate=false and expects a seek/overwrite; S3 stores whole
            // objects, so reject the write path explicitly rather than
            // uploading only the patch slice as the complete object.
            let reject_partial_writes = is_write && (!options.truncate || options.append);
            let file = WebDavFile::with_max_body_size(storage, session_context, bucket, key, is_write, max_body_size)
                .with_rejected_partial_writes(reject_partial_writes);

            Ok(Box::new(file) as Box<dyn DavFile>)
        }
        .boxed()
    }

    fn read_dir<'a>(&'a self, path: &'a DavPath, _meta: ReadDirMeta) -> FsFuture<'a, FsStream<Box<dyn DavDirEntry>>> {
        async move {
            if !self.is_root(path) {
                let (bucket, prefix) = self.parse_path(path)?;
                if !bucket.is_empty() {
                    return self.list_objects(&bucket, prefix.as_deref()).await;
                }
            }

            let entries = self.list_buckets().await?;
            let stream = stream::iter(entries.into_iter().map(|e| Ok(Box::new(e) as Box<dyn DavDirEntry>)));
            Ok(Box::pin(stream) as FsStream<Box<dyn DavDirEntry>>)
        }
        .boxed()
    }

    fn metadata<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, Box<dyn DavMetaData>> {
        async move {
            if self.is_root(path) {
                return Ok(Box::new(WebDavMetaData {
                    size: 0,
                    modified: SystemTime::now(),
                    created: SystemTime::now(),
                    is_dir: true,
                    etag: None,
                    content_type: None,
                }) as Box<dyn DavMetaData>);
            }

            let (bucket, key) = self.parse_path(path)?;

            if bucket.is_empty() {
                return Ok(Box::new(WebDavMetaData {
                    size: 0,
                    modified: SystemTime::now(),
                    created: SystemTime::now(),
                    is_dir: true,
                    etag: None,
                    content_type: None,
                }) as Box<dyn DavMetaData>);
            }

            if let Some(key) = key {
                return match self.resolve_path(&bucket, &key).await? {
                    ResolvedPath::File(output) => {
                        let size = output.content_length.unwrap_or(0) as u64;
                        let modified = output
                            .last_modified
                            .map(timestamp_to_system_time)
                            .unwrap_or_else(SystemTime::now);

                        Ok(Box::new(WebDavMetaData {
                            size,
                            modified,
                            created: modified,
                            is_dir: false,
                            etag: output.e_tag.as_ref().map(etag_to_string),
                            content_type: output.content_type,
                        }) as Box<dyn DavMetaData>)
                    }
                    ResolvedPath::Directory { metadata, .. } => {
                        let modified = metadata
                            .as_ref()
                            .and_then(|output| output.last_modified.as_ref())
                            .map(|dt| timestamp_to_system_time(*dt))
                            .unwrap_or_else(SystemTime::now);

                        Ok(Box::new(WebDavMetaData {
                            size: 0,
                            modified,
                            created: modified,
                            is_dir: true,
                            etag: metadata.as_ref().and_then(|output| output.e_tag.as_ref().map(etag_to_string)),
                            content_type: metadata.and_then(|output| output.content_type),
                        }) as Box<dyn DavMetaData>)
                    }
                };
            } else {
                // Get bucket metadata
                self.storage
                    .authorize_operation(&self.session_context, &S3Action::HeadBucket, &bucket, None)
                    .await
                    .map_err(|_| FsError::Forbidden)?;

                match self.storage.head_bucket(&bucket, self.credentials()).await {
                    Ok(_) => Ok(Box::new(WebDavMetaData {
                        size: 0,
                        modified: SystemTime::now(),
                        created: SystemTime::now(),
                        is_dir: true,
                        etag: None,
                        content_type: None,
                    }) as Box<dyn DavMetaData>),
                    Err(e) => {
                        debug!(
                            event = EVENT_WEBDAV_BUCKET_METADATA_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                            result = "not_found",
                            bucket = %bucket,
                            error = %e,
                            "WebDAV bucket metadata listed"
                        );
                        Err(FsError::NotFound)
                    }
                }
            }
        }
        .boxed()
    }

    fn symlink_metadata<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, Box<dyn DavMetaData>> {
        self.metadata(path)
    }

    fn create_dir<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, ()> {
        async move {
            let (bucket, key) = self.parse_path(path)?;

            if bucket.is_empty() {
                return Err(FsError::Forbidden);
            }

            if let Some(key_str) = key {
                // Creating a "directory" in S3 by creating a zero-byte object with trailing slash
                let dir_key = if key_str.ends_with('/') {
                    key_str.to_string()
                } else {
                    format!("{}/", key_str)
                };

                self.storage
                    .authorize_operation(&self.session_context, &S3Action::PutObject, &bucket, Some(&dir_key))
                    .await
                    .map_err(|_| FsError::Forbidden)?;

                // MKCOL on an existing file or collection must fail with 405
                // instead of overwriting the directory marker. Unauthorized
                // callers fail the write check above before any existence probe.
                let lookup_key = key_str.trim_end_matches('/');
                match self.resolve_path(&bucket, lookup_key).await {
                    Ok(_) => return Err(FsError::Exists),
                    Err(FsError::NotFound | FsError::Forbidden) => {}
                    Err(error) => return Err(error),
                }

                // Create empty streaming blob for directory marker
                let streaming_blob = ByteStream::from_bytes(Bytes::new());

                let put_input = PutObjectInput::builder()
                    .bucket(BucketName::new(bucket.clone()).map_err(|_| FsError::GeneralFailure)?)
                    .key(ObjectKey::new(dir_key.clone()).map_err(|_| FsError::GeneralFailure)?)
                    .content_length(0)
                    .if_none_match("*".to_owned())
                    .content_type("application/x-directory".to_string())
                    .body(streaming_blob)
                    .build();

                match self.storage.put_object(put_input, self.credentials()).await {
                    Ok(_) => {
                        debug!(
                            event = EVENT_WEBDAV_DIRECTORY_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                            state = "created",
                            bucket = %bucket,
                            object = %dir_key,
                            "WebDAV directory marker created"
                        );
                        return Ok(());
                    }
                    Err(e) => {
                        let failure = mkcol_write_error(&e);
                        if matches!(failure, FsError::Exists) {
                            return Err(failure);
                        }
                        error!(
                            event = EVENT_WEBDAV_DIRECTORY_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                            state = "create_failed",
                            bucket = %bucket,
                            object = %dir_key,
                            error = %e,
                            "WebDAV directory marker create failed"
                        );
                        return Err(failure);
                    }
                }
            }

            // Authorize bucket creation before probing so read-only callers
            // receive Forbidden instead of Exists or backend probe failures.
            self.storage
                .authorize_operation(&self.session_context, &S3Action::CreateBucket, &bucket, None)
                .await
                .map_err(|_| FsError::Forbidden)?;

            // MKCOL on an existing bucket must report Exists rather than
            // silently succeeding through the idempotent CreateBucket path.
            match self
                .storage
                .authorize_operation(&self.session_context, &S3Action::HeadBucket, &bucket, None)
                .await
            {
                Ok(()) => match self.storage.head_bucket(&bucket, self.credentials()).await {
                    Ok(_) => return Err(FsError::Exists),
                    Err(error) => {
                        let error = &error as &dyn std::any::Any;
                        let missing = error
                            .downcast_ref::<rustfs_s3_types::S3Error>()
                            .is_some_and(|err| matches!(err.code(), S3ErrorCode::NoSuchBucket));
                        #[cfg(test)]
                        let missing = missing
                            || matches!(
                                error.downcast_ref::<crate::common::dummy_storage::DummyError>(),
                                Some(crate::common::dummy_storage::DummyError::NoSuchBucket(_))
                            );
                        if !missing {
                            return Err(FsError::GeneralFailure);
                        }
                    }
                },
                Err(AuthorizationError::AccessDenied) => {}
                Err(AuthorizationError::IamUnavailable) => return Err(FsError::GeneralFailure),
            }

            match self.storage.create_bucket_if_absent(&bucket, self.credentials()).await {
                Ok(_) => {
                    debug!(
                        event = EVENT_WEBDAV_DIRECTORY_STATE,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                        state = "bucket_created",
                        bucket = %bucket,
                        "WebDAV bucket created"
                    );
                    Ok(())
                }
                Err(e) => {
                    let failure = mkcol_write_error(&e);
                    if matches!(failure, FsError::Exists) {
                        return Err(failure);
                    }
                    error!(
                        event = EVENT_WEBDAV_DIRECTORY_STATE,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                        state = "bucket_create_failed",
                        bucket = %bucket,
                        error = %e,
                        "WebDAV bucket create failed"
                    );
                    Err(failure)
                }
            }
        }
        .boxed()
    }

    fn remove_dir<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, ()> {
        async move {
            let (bucket, key) = self.parse_path(path)?;

            if bucket.is_empty() {
                return Err(FsError::Forbidden);
            }

            if let Some(prefix) = key {
                // Delete all objects with this prefix (subdirectory)
                let prefix_with_slash = if prefix.ends_with('/') {
                    prefix.to_string()
                } else {
                    format!("{}/", prefix)
                };

                self.storage
                    .authorize_operation(&self.session_context, &S3Action::DeleteObject, &bucket, Some(&prefix_with_slash))
                    .await
                    .map_err(|_| FsError::Forbidden)?;

                // SECURITY: clearing s3:DeleteObject on the directory marker key
                // says nothing about the children stored under it. Enumerating the
                // prefix and deleting each child are separate authorization
                // boundaries and must be cleared on their own.
                // List and delete all objects with this prefix
                let mut continuation_token = None;
                loop {
                    let mut list_input = ListObjectsV2Input::builder()
                        .bucket(BucketName::new(bucket.clone()).map_err(|_| FsError::GeneralFailure)?)
                        .prefix(prefix_with_slash.clone());

                    if let Some(token) = continuation_token {
                        list_input = list_input.continuation_token(token);
                    }

                    let list_input = list_input.build();

                    self.storage
                        .authorize_list_objects(&self.session_context, &list_input)
                        .await
                        .map_err(|_| FsError::Forbidden)?;

                    let output = self
                        .storage
                        .list_objects_v2(&self.session_context, list_input)
                        .await
                        .map_err(|e| {
                            error!(
                                event = EVENT_WEBDAV_LIST_FAILED,
                                component = LOG_COMPONENT_PROTOCOLS,
                                subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                                bucket = %bucket,
                                prefix = %prefix_with_slash,
                                error = %e,
                                "webdav list failed"
                            );
                            FsError::GeneralFailure
                        })?;

                    for obj in output.contents {
                        let obj_key = obj.key.as_str();
                        self.storage
                            .authorize_operation(&self.session_context, &S3Action::DeleteObject, &bucket, Some(obj_key))
                            .await
                            .map_err(|_| FsError::Forbidden)?;

                        self.storage
                            .delete_object(&bucket, obj_key, self.credentials())
                            .await
                            .map_err(|e| {
                                error!(
                                    event = EVENT_WEBDAV_DELETE_FAILED,
                                    component = LOG_COMPONENT_PROTOCOLS,
                                    subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                                    state = "directory_child_delete_failed",
                                    bucket = %bucket,
                                    object = %obj_key,
                                    error = %e,
                                    "webdav delete failed"
                                );
                                FsError::GeneralFailure
                            })?;
                    }

                    if !output.is_truncated {
                        break;
                    }
                    continuation_token = output.next_continuation_token;
                }

                // Also delete the directory marker itself
                self.storage
                    .delete_object(&bucket, &prefix_with_slash, self.credentials())
                    .await
                    .map_err(|e| {
                        error!(
                            event = EVENT_WEBDAV_DELETE_FAILED,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                            state = "directory_marker_delete_failed",
                            bucket = %bucket,
                            object = %prefix_with_slash,
                            error = %e,
                            "webdav delete failed"
                        );
                        FsError::GeneralFailure
                    })?;

                return Ok(());
            }

            // Delete bucket
            self.storage
                .authorize_operation(&self.session_context, &S3Action::DeleteBucket, &bucket, None)
                .await
                .map_err(|_| FsError::Forbidden)?;

            self.delete_bucket_recursively(&bucket).await
        }
        .boxed()
    }

    fn remove_file<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, ()> {
        async move {
            let (bucket, key) = self.parse_path(path)?;

            if bucket.is_empty() {
                return Err(FsError::Forbidden);
            }

            let key = key.ok_or(FsError::Forbidden)?;

            // Authorize delete object
            self.storage
                .authorize_operation(&self.session_context, &S3Action::DeleteObject, &bucket, Some(&key))
                .await
                .map_err(|_| FsError::Forbidden)?;

            match self.probe_head_object(&bucket, &key).await? {
                HeadObjectProbe::Missing => return Err(FsError::NotFound),
                HeadObjectProbe::Found(_) | HeadObjectProbe::Forbidden => {}
            }

            match self.storage.delete_object(&bucket, &key, self.credentials()).await {
                Ok(_) => {
                    debug!(
                        event = EVENT_WEBDAV_OBJECT_DELETE_STATE,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                        state = "deleted",
                        bucket = %bucket,
                        object = %key,
                        "WebDAV object deleted"
                    );
                    Ok(())
                }
                Err(e) => {
                    error!(
                        event = EVENT_WEBDAV_OBJECT_DELETE_STATE,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                        state = "delete_failed",
                        bucket = %bucket,
                        object = %key,
                        error = %e,
                        "WebDAV object delete failed"
                    );
                    Err(FsError::GeneralFailure)
                }
            }
        }
        .boxed()
    }

    fn rename_replace<'a>(&'a self, from: &'a DavPath, to: &'a DavPath) -> FsFuture<'a, ()> {
        async move {
            // dav-server deletes the existing destination before falling back to rename.
            self.parse_rename_paths(from, to)?;
            Err(FsError::NotImplemented)
        }
        .boxed()
    }

    fn rename<'a>(&'a self, from: &'a DavPath, to: &'a DavPath) -> FsFuture<'a, ()> {
        async move {
            let (src_bucket, src_key, dst_bucket, dst_key) = self.parse_rename_paths(from, to)?;
            let credentials = self.credentials();
            let resolved_src = self.resolve_path(&src_bucket, &src_key).await?;
            let (src_prefix, include_src_marker) = match resolved_src {
                ResolvedPath::File(_) => {
                    self.storage
                        .authorize_operation(&self.session_context, &S3Action::GetObject, &src_bucket, Some(&src_key))
                        .await
                        .map_err(|_| FsError::Forbidden)?;
                    self.storage
                        .authorize_operation(&self.session_context, &S3Action::PutObject, &dst_bucket, Some(&dst_key))
                        .await
                        .map_err(|_| FsError::Forbidden)?;
                    self.storage
                        .authorize_operation(&self.session_context, &S3Action::DeleteObject, &src_bucket, Some(&src_key))
                        .await
                        .map_err(|_| FsError::Forbidden)?;

                    self.copy_object_streaming(&src_bucket, &src_key, &dst_bucket, &dst_key)
                        .await?;

                    self.storage
                        .delete_object(&src_bucket, &src_key, credentials)
                        .await
                        .map_err(|e| {
                            error!(
                                event = EVENT_WEBDAV_RENAME_STATE,
                                component = LOG_COMPONENT_PROTOCOLS,
                                subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                                state = "source_delete_failed",
                                src_bucket = %src_bucket,
                                src_object = %src_key,
                                dst_bucket = %dst_bucket,
                                dst_object = %dst_key,
                                error = %e,
                                "WebDAV rename source delete failed"
                            );
                            FsError::GeneralFailure
                        })?;

                    debug!(
                        event = EVENT_WEBDAV_RENAME_STATE,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                        state = "file_renamed",
                        src_bucket = %src_bucket,
                        src_object = %src_key,
                        dst_bucket = %dst_bucket,
                        dst_object = %dst_key,
                        "WebDAV file renamed"
                    );
                    return Ok(());
                }
                ResolvedPath::Directory { prefix, .. } => {
                    let include_src_marker =
                        matches!(self.probe_head_object(&src_bucket, &src_key).await?, HeadObjectProbe::Found(_));
                    (prefix, include_src_marker)
                }
            };
            let dst_prefix = format!("{}/", dst_key);

            let mut list_input = ListObjectsV2Input::builder()
                .bucket(BucketName::new(src_bucket.clone()).map_err(|_| FsError::GeneralFailure)?)
                .prefix(src_prefix.clone())
                .build();
            self.storage
                .authorize_list_objects(&self.session_context, &list_input)
                .await
                .map_err(|_| FsError::Forbidden)?;
            let mut renamed_any = false;

            if include_src_marker {
                self.storage
                    .authorize_operation(&self.session_context, &S3Action::GetObject, &src_bucket, Some(&src_key))
                    .await
                    .map_err(|_| FsError::Forbidden)?;
                self.storage
                    .authorize_operation(&self.session_context, &S3Action::PutObject, &dst_bucket, Some(&dst_key))
                    .await
                    .map_err(|_| FsError::Forbidden)?;
                self.storage
                    .authorize_operation(&self.session_context, &S3Action::DeleteObject, &src_bucket, Some(&src_key))
                    .await
                    .map_err(|_| FsError::Forbidden)?;

                self.execute_directory_rename_pairs(&src_bucket, &dst_bucket, &[(src_key.clone(), dst_key.clone())])
                    .await?;
                renamed_any = true;
            }

            loop {
                self.storage
                    .authorize_list_objects(&self.session_context, &list_input)
                    .await
                    .map_err(|_| FsError::Forbidden)?;

                let output = self
                    .storage
                    .list_objects_v2(&self.session_context, list_input.clone())
                    .await
                    .map_err(|e| {
                        error!(
                            event = EVENT_WEBDAV_RENAME_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                            state = "directory_list_failed",
                            src_bucket = %src_bucket,
                            src_prefix = %src_prefix,
                            dst_bucket = %dst_bucket,
                            dst_prefix = %dst_prefix,
                            error = %e,
                            "WebDAV rename directory listing failed"
                        );
                        FsError::GeneralFailure
                    })?;

                let mut page_pairs: Vec<(String, String)> = Vec::new();
                for obj in output.contents {
                    let obj_key = obj.key.as_str().to_owned();
                    let new_key = obj_key.replacen(&src_prefix, &dst_prefix, 1);
                    page_pairs.push((obj_key, new_key));
                }

                if !page_pairs.is_empty() {
                    for (src_obj_key, dst_obj_key) in &page_pairs {
                        self.storage
                            .authorize_operation(&self.session_context, &S3Action::GetObject, &src_bucket, Some(src_obj_key))
                            .await
                            .map_err(|_| FsError::Forbidden)?;
                        self.storage
                            .authorize_operation(&self.session_context, &S3Action::PutObject, &dst_bucket, Some(dst_obj_key))
                            .await
                            .map_err(|_| FsError::Forbidden)?;
                        self.storage
                            .authorize_operation(&self.session_context, &S3Action::DeleteObject, &src_bucket, Some(src_obj_key))
                            .await
                            .map_err(|_| FsError::Forbidden)?;
                    }

                    self.execute_directory_rename_pairs(&src_bucket, &dst_bucket, &page_pairs)
                        .await?;
                    renamed_any = true;
                }

                if !output.is_truncated {
                    break;
                }
                list_input.continuation_token = output.next_continuation_token;
            }

            if !renamed_any {
                debug!(
                    event = EVENT_WEBDAV_RENAME_STATE,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                    result = "source_not_found",
                    src_bucket = %src_bucket,
                    src_object = %src_key,
                    dst_bucket = %dst_bucket,
                    dst_object = %dst_key,
                    "WebDAV rename source not found"
                );
                return Err(FsError::NotFound);
            }

            debug!(
                event = EVENT_WEBDAV_RENAME_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                state = "directory_renamed",
                src_bucket = %src_bucket,
                src_object = %src_key,
                dst_bucket = %dst_bucket,
                dst_object = %dst_key,
                "WebDAV directory renamed"
            );
            Ok(())
        }
        .boxed()
    }

    fn copy<'a>(&'a self, _from: &'a DavPath, _to: &'a DavPath) -> FsFuture<'a, ()> {
        // Could implement using S3 CopyObject, but not required for basic WebDAV
        async move { Err(FsError::NotImplemented) }.boxed()
    }

    fn get_quota(&'_ self) -> FsFuture<'_, (u64, Option<u64>)> {
        async move {
            let request_headers = self.request_headers.clone().unwrap_or_default();
            let view = self
                .storage
                .session_capacity_view(self.session_context.as_ref(), &request_headers, self.secure_transport)
                .await
                .map_err(|e| {
                    warn!(
                        event = EVENT_WEBDAV_QUOTA_VIEW_FAILED,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_WEBDAV_DRIVER,
                        error = %e,
                        "webdav quota view failed"
                    );
                    FsError::GeneralFailure
                })?;
            // A backend without capacity support reports None; dav-server then
            // omits quota properties from the response, as before this feature.
            let Some(view) = view else {
                return Err(FsError::NotImplemented);
            };
            aggregate_session_capacity(&view).ok_or(FsError::NotImplemented)
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::{WebDavDriver, WebDavFile, aggregate_session_capacity, copy_content_length, rename_paths_overlap};
    use crate::common::client::s3::{BucketCapacity, MultipartRequest, SessionCapacityView, StorageBackend as S3StorageBackend};
    use crate::common::dummy_storage::{DummyBackend, DummyError};
    use crate::common::gateway::{S3Action, with_test_auth_override, with_test_iam_unavailable};
    use crate::common::session::{Protocol, ProtocolPrincipal, SessionContext, test_session};
    use async_trait::async_trait;
    use bytes::Bytes;
    use dav_server::davpath::DavPath;
    use dav_server::fs::{DavFile, DavFileSystem, FsError, OpenOptions, ReadDirMeta};
    use futures_util::{StreamExt, future::poll_fn};
    use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
    use rustfs_credentials::Credentials;
    use rustfs_gateway_stream::{ByteStream, PayloadRead, PayloadStream};
    use rustfs_gateway_types::dto::*;
    use rustfs_gateway_types::{BucketName, ObjectKey};
    use rustfs_policy::auth::UserIdentity;
    use std::collections::{HashMap, HashSet};
    use std::fmt::{Debug, Formatter};
    use std::io::SeekFrom;
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    #[test]
    fn copy_content_length_preserves_unknown_length() {
        assert_eq!(copy_content_length(None, None), -1);
        assert_eq!(copy_content_length(None, Some(12)), 12);
        assert_eq!(copy_content_length(Some(8), Some(12)), 8);
    }

    #[tokio::test]
    async fn partial_put_handle_rejects_writes_and_flush() {
        let path = DavPath::new("/bucket/file.txt").expect("object path");
        let driver = driver();
        let options = OpenOptions {
            read: false,
            write: true,
            append: false,
            truncate: false,
            create: true,
            create_new: false,
            size: Some(5),
            checksum: None,
        };
        let mut file = with_test_auth_override(|_, _, _| true, driver.open(&path, options))
            .await
            .expect("partial open should hand back a rejecting handle");

        assert_eq!(file.seek(SeekFrom::Start(10)).await.expect("seek position"), 10);
        assert!(matches!(
            file.write_bytes(Bytes::from_static(b"patch")).await,
            Err(FsError::NotImplemented)
        ));
        assert!(matches!(file.flush().await, Err(FsError::NotImplemented)));
    }

    #[tokio::test]
    async fn configured_max_body_size_applies_to_opened_file() {
        let path = DavPath::new("/bucket/file.txt").expect("object path");
        let driver = driver().with_max_body_size(4);
        let options = OpenOptions {
            read: false,
            write: true,
            append: false,
            truncate: true,
            create: true,
            create_new: false,
            size: None,
            checksum: None,
        };
        let mut file = with_test_auth_override(|_, _, _| true, driver.open(&path, options))
            .await
            .expect("open full-write handle");
        let result = file.write_bytes(Bytes::from_static(b"12345")).await;
        assert!(matches!(result, Err(FsError::TooLarge)));
    }

    #[tokio::test]
    async fn small_put_uses_single_object_upload() {
        let backend = DummyBackend::new();
        backend.queue_put_object_ok();
        let mut file = WebDavFile::with_max_body_size(
            backend.clone(),
            Arc::new(test_session(Protocol::WebDav)),
            "bucket".to_string(),
            "small.bin".to_string(),
            true,
            1024,
        )
        .with_part_size(4);

        with_test_auth_override(|_, _, _| true, async {
            file.write_bytes(Bytes::from_static(b"tiny"))
                .await
                .expect("buffer small object");
            file.flush().await.expect("flush small object");
        })
        .await;

        assert_eq!(backend.put_object_calls().len(), 1);
        assert!(backend.create_multipart_calls().is_empty());
        assert!(backend.upload_part_calls().is_empty());
    }

    #[tokio::test]
    async fn large_put_streams_to_multipart_and_completes() {
        let backend = DummyBackend::new();
        backend.queue_create_multipart_upload_ok("UP-1");
        backend.queue_upload_part_ok("etag-1");
        backend.queue_upload_part_ok("etag-2");
        backend.queue_complete_multipart_upload_ok();
        let mut file = WebDavFile::with_max_body_size(
            backend.clone(),
            Arc::new(test_session(Protocol::WebDav)),
            "bucket".to_string(),
            "large.bin".to_string(),
            true,
            1024,
        )
        .with_part_size(4);

        with_test_auth_override(|_, _, _| true, async {
            file.write_bytes(Bytes::from_static(b"hello")).await.expect("streaming write");
            file.flush().await.expect("complete multipart upload");
        })
        .await;

        assert_eq!(backend.create_multipart_calls().len(), 1);
        let uploads = backend.upload_part_calls();
        assert_eq!(
            uploads
                .iter()
                .map(|call| (call.part_number, call.content_length))
                .collect::<Vec<_>>(),
            vec![(1, Some(4)), (2, Some(1))]
        );
        let completes = backend.complete_multipart_calls();
        assert_eq!(completes.len(), 1);
        assert_eq!(completes[0].part_count, 2);
        assert!(backend.put_object_calls().is_empty());
    }

    #[tokio::test]
    async fn multipart_upload_part_failure_aborts_upload() {
        let backend = DummyBackend::new();
        backend.queue_create_multipart_upload_ok("UP-ABORT");
        backend.queue_upload_part_err(DummyError::Injected("upload part failed".to_string()));
        let mut file = WebDavFile::with_max_body_size(
            backend.clone(),
            Arc::new(test_session(Protocol::WebDav)),
            "bucket".to_string(),
            "failed.bin".to_string(),
            true,
            1024,
        )
        .with_part_size(4);

        let result =
            with_test_auth_override(|_, _, _| true, async { file.write_bytes(Bytes::from_static(b"hello")).await }).await;

        assert!(matches!(result, Err(FsError::GeneralFailure)));
        let aborts = backend.abort_multipart_calls();
        assert_eq!(aborts.len(), 1);
        assert!(backend.complete_multipart_calls().is_empty());
    }

    fn write_handle(backend: &DummyBackend, key: &str, max_body_size: u64, part_size: usize) -> WebDavFile<DummyBackend> {
        WebDavFile::with_max_body_size(
            backend.clone(),
            Arc::new(test_session(Protocol::WebDav)),
            "bucket".to_string(),
            key.to_string(),
            true,
            max_body_size,
        )
        .with_part_size(part_size)
    }

    #[tokio::test]
    async fn read_only_handle_rejects_writes_without_storage_calls() {
        let backend = DummyBackend::new();
        let mut file = WebDavFile::with_max_body_size(
            backend.clone(),
            Arc::new(test_session(Protocol::WebDav)),
            "bucket".to_string(),
            "read-only.bin".to_string(),
            false,
            1024,
        )
        .with_part_size(4);

        with_test_auth_override(|_, _, _| true, async {
            assert!(matches!(file.write_bytes(Bytes::from_static(b"write")).await, Err(FsError::Forbidden)));
            assert!(matches!(
                file.write_buf(Box::new(Bytes::from_static(b"buffered"))).await,
                Err(FsError::Forbidden)
            ));
        })
        .await;

        assert!(backend.put_object_calls().is_empty());
        assert!(backend.create_multipart_calls().is_empty());
        assert!(backend.upload_part_calls().is_empty());
    }

    #[tokio::test]
    async fn append_only_open_rejects_writes() {
        let path = DavPath::new("/bucket/append.txt").expect("object path");
        let driver = driver();
        let options = OpenOptions {
            read: false,
            write: false,
            append: true,
            truncate: false,
            create: true,
            create_new: false,
            size: None,
            checksum: None,
        };
        let mut file = with_test_auth_override(|_, _, _| true, driver.open(&path, options))
            .await
            .expect("append open should hand back a rejecting handle");

        assert!(matches!(
            file.write_bytes(Bytes::from_static(b"append")).await,
            Err(FsError::NotImplemented)
        ));
        assert!(matches!(file.flush().await, Err(FsError::NotImplemented)));
    }

    #[tokio::test]
    async fn write_handle_enforces_sequential_position_against_buffered_size() {
        let backend = DummyBackend::new();
        backend.queue_put_object_ok();
        backend.capture_upload_bodies();
        let mut file = write_handle(&backend, "sequential.bin", 1024, 4);

        with_test_auth_override(|_, _, _| true, async {
            file.write_bytes(Bytes::from_static(b"hi"))
                .await
                .expect("initial sequential write");
            assert_eq!(file.seek(SeekFrom::End(0)).await.expect("seek to buffered end"), 2);
            assert_eq!(file.seek(SeekFrom::End(-2)).await.expect("seek behind buffered end"), 0);
            assert!(
                matches!(file.write_bytes(Bytes::from_static(b"x")).await, Err(FsError::GeneralFailure)),
                "writing at a stale position must be rejected"
            );
            assert_eq!(file.seek(SeekFrom::End(0)).await.expect("seek back to buffered end"), 2);
            file.write_bytes(Bytes::from_static(b"!"))
                .await
                .expect("write at buffered end");
            file.flush().await.expect("flush small write");
        })
        .await;

        assert!(backend.head_object_calls().is_empty(), "write-handle seek must not consult storage");
        assert_eq!(backend.put_object_calls().len(), 1);
        assert_eq!(backend.upload_bodies(), vec![b"hi!".to_vec()]);
    }

    #[tokio::test]
    async fn read_seek_from_end_requires_head_object_authorization() {
        let backend = DummyBackend::new();
        backend.queue_head_object_ok(100, None);
        let mut file = WebDavFile::new(
            backend.clone(),
            Arc::new(test_session(Protocol::WebDav)),
            "bucket".to_string(),
            "denied-seek.bin".to_string(),
            false,
        );

        let result = with_test_auth_override(|action, _, _| action != &S3Action::HeadObject, file.seek(SeekFrom::End(-1))).await;

        assert!(matches!(result, Err(FsError::Forbidden)));
        assert!(
            backend.head_object_calls().is_empty(),
            "denied seek-from-end must stop before head_object"
        );
    }

    #[tokio::test]
    async fn drop_aborts_incomplete_multipart_upload() {
        let backend = DummyBackend::new();
        backend.queue_create_multipart_upload_ok("UP-DROP");
        backend.queue_upload_part_ok("etag-1");

        with_test_auth_override(|_, _, _| true, async {
            {
                let mut file = write_handle(&backend, "drop.bin", 1024, 4);
                file.write_bytes(Bytes::from_static(b"hello"))
                    .await
                    .expect("start multipart upload");
                assert_eq!(backend.create_multipart_calls().len(), 1);
                assert_eq!(backend.upload_part_calls().len(), 1);
            }
            let aborts = tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    let calls = backend.abort_multipart_calls();
                    if !calls.is_empty() {
                        break calls;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("Drop should schedule multipart abort");
            assert_eq!(aborts.len(), 1);
        })
        .await;

        assert!(backend.complete_multipart_calls().is_empty());
        assert!(backend.put_object_calls().is_empty());
    }

    #[tokio::test]
    async fn mid_multipart_max_body_size_aborts_and_poisons_handle() {
        let backend = DummyBackend::new();
        backend.queue_create_multipart_upload_ok("UP-MAX");
        backend.queue_upload_part_ok("etag-1");
        let mut file = write_handle(&backend, "max.bin", 5, 4);

        with_test_auth_override(|_, _, _| true, async {
            file.write_bytes(Bytes::from_static(b"hello")).await.expect("write at limit");
            assert!(matches!(file.write_bytes(Bytes::from_static(b"!")).await, Err(FsError::TooLarge)));
            assert!(
                matches!(file.flush().await, Err(FsError::GeneralFailure)),
                "poisoned handle must not complete after max size failure"
            );
        })
        .await;

        assert_eq!(backend.abort_multipart_calls().len(), 1);
        assert!(backend.complete_multipart_calls().is_empty());
        assert!(backend.put_object_calls().is_empty());
    }

    #[tokio::test]
    async fn failed_inline_abort_keeps_upload_id_for_drop_retry() {
        let backend = DummyBackend::new();
        backend.queue_create_multipart_upload_ok("UP-RETRY");
        backend.queue_upload_part_ok("etag-1");
        backend.queue_abort_multipart_err(DummyError::Injected("transient abort failure".to_string()));

        let (result, aborts) = with_test_auth_override(|_, _, _| true, async {
            let mut file = write_handle(&backend, "retry-abort.bin", 5, 4);
            file.write_bytes(Bytes::from_static(b"hello"))
                .await
                .expect("stream first part");
            let result = file.write_bytes(Bytes::from_static(b"!")).await;
            drop(file);
            let aborts = tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    let calls = backend.abort_multipart_calls();
                    if calls.len() >= 2 {
                        break calls;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("Drop should retry the failed inline abort");
            (result, aborts)
        })
        .await;

        assert!(matches!(result, Err(FsError::TooLarge)));
        assert_eq!(aborts.len(), 2, "failed inline abort must be retried by Drop");
        assert_eq!(aborts[0].upload_id, aborts[1].upload_id);
        assert!(backend.complete_multipart_calls().is_empty());
        assert!(backend.put_object_calls().is_empty());
    }

    #[tokio::test]
    async fn create_multipart_authorization_denial_blocks_storage() {
        let backend = DummyBackend::new();
        let mut file = write_handle(&backend, "create-denied.bin", 1024, 4);

        let result = with_test_auth_override(
            |action, _, _| action != &S3Action::CreateMultipartUpload,
            file.write_bytes(Bytes::from_static(b"hello")),
        )
        .await;

        assert!(matches!(result, Err(FsError::Forbidden)));
        assert!(backend.create_multipart_calls().is_empty());
        assert!(backend.upload_part_calls().is_empty());
        assert!(backend.abort_multipart_calls().is_empty());
    }

    #[tokio::test]
    async fn upload_part_authorization_denial_aborts_created_upload() {
        let backend = DummyBackend::new();
        backend.queue_create_multipart_upload_ok("UP-1");
        let mut file = write_handle(&backend, "part-denied.bin", 1024, 4);

        let result = with_test_auth_override(
            |action, _, _| action != &S3Action::UploadPart,
            file.write_bytes(Bytes::from_static(b"hello")),
        )
        .await;

        assert!(matches!(result, Err(FsError::Forbidden)));
        assert_eq!(backend.create_multipart_calls().len(), 1);
        assert!(backend.upload_part_calls().is_empty());
        assert_eq!(backend.abort_multipart_calls().len(), 1);
        assert!(backend.complete_multipart_calls().is_empty());
    }

    #[tokio::test]
    async fn complete_multipart_authorization_denial_aborts_upload() {
        let backend = DummyBackend::new();
        backend.queue_create_multipart_upload_ok("UP-1");
        backend.queue_upload_part_ok("etag-1");
        backend.queue_upload_part_ok("etag-2");
        let mut file = write_handle(&backend, "complete-denied.bin", 1024, 4);

        let result = with_test_auth_override(|action, _, _| action != &S3Action::CompleteMultipartUpload, async {
            file.write_bytes(Bytes::from_static(b"hello"))
                .await
                .expect("stream first part");
            file.flush().await
        })
        .await;

        assert!(matches!(result, Err(FsError::Forbidden)));
        assert_eq!(backend.create_multipart_calls().len(), 1);
        assert_eq!(backend.upload_part_calls().len(), 2);
        assert!(backend.complete_multipart_calls().is_empty());
        assert_eq!(backend.abort_multipart_calls().len(), 1);
    }

    #[tokio::test]
    async fn abort_multipart_authorization_denial_skips_storage_abort() {
        let backend = DummyBackend::new();
        backend.queue_create_multipart_upload_ok("UP-1");

        let result = with_test_auth_override(
            |action, _, _| action != &S3Action::UploadPart && action != &S3Action::AbortMultipartUpload,
            async {
                let mut file = write_handle(&backend, "abort-denied.bin", 1024, 4);
                let result = file.write_bytes(Bytes::from_static(b"hello")).await;
                drop(file);
                tokio::task::yield_now().await;
                result
            },
        )
        .await;

        assert!(matches!(result, Err(FsError::Forbidden)));
        assert_eq!(backend.create_multipart_calls().len(), 1);
        assert!(backend.upload_part_calls().is_empty());
        assert!(
            backend.abort_multipart_calls().is_empty(),
            "denied AbortMultipartUpload must not reach storage"
        );
    }

    #[tokio::test]
    async fn seek_from_end_uses_and_caches_object_size() {
        let backend = DummyBackend::new();
        backend.queue_head_object_ok(100, None);
        let mut file = WebDavFile::new(
            backend.clone(),
            Arc::new(test_session(Protocol::WebDav)),
            "bucket".to_string(),
            "file.bin".to_string(),
            false,
        );

        with_test_auth_override(|_, _, _| true, async {
            assert_eq!(file.seek(SeekFrom::End(-4)).await.expect("seek from end"), 96);
            assert_eq!(backend.head_object_calls().len(), 1, "seek from end fetches object metadata");
            assert_eq!(file.seek(SeekFrom::End(-1)).await.expect("cached seek from end"), 99);
            assert_eq!(backend.head_object_calls().len(), 1, "cached size avoids another head_object call");
            assert_eq!(file.seek(SeekFrom::Current(-9)).await.expect("seek current"), 90);
        })
        .await;
    }

    #[tokio::test]
    async fn symlink_metadata_reports_object_and_directory_types() {
        let backend = DummyBackend::new();
        backend.queue_head_object_ok(42, None);
        let driver = WebDavDriver::new(backend, Arc::new(test_session(Protocol::WebDav)));
        let path = DavPath::new("/bucket/file.txt").expect("object path");
        let metadata = with_test_auth_override(|_, _, _| true, driver.symlink_metadata(&path))
            .await
            .expect("object metadata");
        assert_eq!(metadata.len(), 42);
        assert!(!metadata.is_dir());
        assert!(!metadata.is_symlink());

        let root = DavPath::new("/").expect("root path");
        let metadata = driver.symlink_metadata(&root).await.expect("root directory metadata");
        assert!(metadata.is_dir());
        assert!(!metadata.is_symlink());
    }

    #[tokio::test]
    async fn symlink_metadata_enforces_backend_authorization() {
        let backend = DummyBackend::new().deny_authorization();
        let driver = WebDavDriver::new(backend.clone(), Arc::new(test_session(Protocol::WebDav)));
        let path = DavPath::new("/bucket/secret.txt").expect("object path");
        let result = with_test_auth_override(|_, _, _| true, driver.symlink_metadata(&path)).await;
        assert!(matches!(result, Err(FsError::Forbidden)));
        assert!(backend.head_object_calls().is_empty(), "denied metadata lookup must stop before storage");
    }

    #[tokio::test]
    async fn read_dir_pages_on_demand_and_filters_split_directory_markers() {
        let backend = DummyBackend::new();
        let driver = WebDavDriver::new(backend.clone(), Arc::new(test_session(Protocol::WebDav)));
        let object = |key: &str, size| Object {
            key: ObjectKey::new(key.to_owned()).expect("test key"),
            size,
            ..Default::default()
        };
        backend.queue_list_objects_v2_ok(ListObjectsV2Output {
            common_prefixes: vec![CommonPrefix { prefix: "other/".into() }],
            contents: vec![object("logs/", 0), object("logs/a", 1), object("logs/sub", 0)],
            is_truncated: true,
            next_continuation_token: Some("opaque+/=".into()),
            ..Default::default()
        });
        backend.queue_list_objects_v2_ok(ListObjectsV2Output {
            common_prefixes: ["logs/", "logs/../", "logs/sub/", "logs/sub/nested/"]
                .map(|prefix| CommonPrefix { prefix: prefix.into() })
                .into(),
            contents: vec![object("logs/.", 1), object("logs/z", 0)],
            ..Default::default()
        });

        let path = DavPath::new("/bucket/logs/").expect("directory path");
        with_test_auth_override(|_, _, prefix| prefix == Some("logs/"), async {
            let mut entries = driver.read_dir(&path, ReadDirMeta::Data).await.expect("read directory");
            let first = entries.next().await.expect("first entry").expect("first page");
            assert_eq!(first.name(), b"a");
            assert_eq!(backend.list_objects_calls().len(), 1);
            let mut rest = Vec::new();
            while let Some(entry) = entries.next().await {
                let entry = entry.expect("continued listing");
                rest.push((entry.name(), entry.is_dir().await.expect("entry type")));
            }
            rest.sort();
            assert_eq!(rest, [(b"sub".to_vec(), true), (b"z".to_vec(), false)]);
        })
        .await;
        let calls = backend.list_objects_calls();
        let auth = backend.list_authorizations();
        assert_eq!(calls.len(), 2);
        assert_eq!(auth.len(), 2);
        assert_eq!(calls[1].continuation_token.as_ref().map(|t| t.as_str()), Some("opaque+/="));
        assert_eq!(auth[1].continuation_token, calls[1].continuation_token);
        assert_eq!(auth[1].delimiter.as_deref(), Some("/"));
        assert_eq!(calls[1].delimiter, auth[1].delimiter);
    }

    #[tokio::test]
    async fn read_dir_stops_after_page_or_cursor_error() {
        let page = |token: Option<&'static str>| ListObjectsV2Output {
            is_truncated: true,
            next_continuation_token: token.map(Into::into),
            ..Default::default()
        };
        for second in [Some(page(None)), Some(page(Some(""))), Some(page(Some("cursor"))), None] {
            let backend = DummyBackend::new();
            let driver = WebDavDriver::new(backend.clone(), Arc::new(test_session(Protocol::WebDav)));
            backend.queue_list_objects_v2_ok(page(Some("cursor")));
            if let Some(output) = second {
                backend.queue_list_objects_v2_ok(output);
            } else {
                backend.queue_list_objects_v2_err(DummyError::Injected("listing failed".into()));
            }
            let path = DavPath::new("/bucket/").expect("bucket path");
            with_test_auth_override(|_, _, _| true, async {
                let mut entries = driver.read_dir(&path, ReadDirMeta::Data).await.expect("first page");
                assert!(matches!(entries.next().await, Some(Err(FsError::GeneralFailure))));
                assert!(entries.next().await.is_none());
            })
            .await;
            assert_eq!(backend.list_objects_calls().len(), 2);
        }
    }

    #[tokio::test]
    async fn listing_authorizes_normalized_prefix_and_delimiter() {
        let backend = DummyBackend::new();
        let driver = WebDavDriver::new(backend.clone(), Arc::new(test_session(Protocol::WebDav)));
        let mut entries = with_test_auth_override(
            |_, bucket, prefix| bucket == "bucket" && prefix == Some("private/"),
            driver.list_objects("bucket", Some("private")),
        )
        .await
        .expect("normalized prefix satisfies conditional allow");
        assert!(entries.next().await.is_none());
        let authorized = backend.list_authorizations();
        let executed = backend.list_objects_calls();
        assert_eq!(authorized.len(), 1);
        assert_eq!(executed.len(), 1);
        assert_eq!(authorized[0].prefix.as_deref(), Some("private/"));
        assert_eq!(authorized[0].delimiter.as_deref(), Some("/"));
        assert_eq!(authorized[0].prefix, executed[0].prefix);
        assert_eq!(authorized[0].delimiter, executed[0].delimiter);
        assert_eq!(authorized[0].max_keys, executed[0].max_keys);
        let denied =
            with_test_auth_override(|_, _, prefix| prefix != Some("private/"), driver.list_objects("bucket", Some("private")))
                .await;
        assert!(matches!(denied, Err(FsError::Forbidden)));
        assert_eq!(backend.list_objects_calls().len(), 1, "denied listing cannot reach storage");
    }

    #[tokio::test]
    async fn backend_policy_denial_blocks_webdav_delete() {
        let backend = DummyBackend::new().deny_authorization();
        backend.queue_delete_object_ok();
        let driver = WebDavDriver::new(backend, Arc::new(test_session(Protocol::WebDav)));
        let path = DavPath::new("/bucket/secret.txt").expect("path");
        let result = with_test_auth_override(|_, _, _| true, driver.remove_file(&path)).await;
        assert!(
            matches!(result, Err(FsError::Forbidden)),
            "backend policy deny must override identity allow"
        );
    }

    #[tokio::test]
    async fn mkcol_on_existing_file_returns_exists() {
        let backend = DummyBackend::new();
        backend.queue_head_object_ok(0, None);
        let driver = WebDavDriver::new(backend.clone(), Arc::new(test_session(Protocol::WebDav)));
        let path = DavPath::new("/bucket/file.txt").expect("path");

        let result = with_test_auth_override(|_, _, _| true, driver.create_dir(&path)).await;

        assert!(matches!(result, Err(FsError::Exists)), "MKCOL on a file must fail with 405");
        assert!(backend.put_object_calls().is_empty());
    }

    #[tokio::test]
    async fn mkcol_on_existing_directory_returns_exists() {
        let backend = DummyBackend::new();
        backend.queue_head_object_not_found();
        backend.queue_head_object_ok(0, None);
        let driver = WebDavDriver::new(backend.clone(), Arc::new(test_session(Protocol::WebDav)));
        let path = DavPath::new("/bucket/existing-dir/").expect("path");

        let result = with_test_auth_override(|_, _, _| true, driver.create_dir(&path)).await;

        assert!(matches!(result, Err(FsError::Exists)), "MKCOL on a directory must fail with 405");
        assert!(backend.put_object_calls().is_empty());
    }

    #[tokio::test]
    async fn mkcol_on_existing_bucket_returns_exists() {
        let backend = DummyBackend::new();
        backend.queue_head_bucket_ok();
        let driver = WebDavDriver::new(backend.clone(), Arc::new(test_session(Protocol::WebDav)));
        let path = DavPath::new("/bucket/").expect("path");

        let result = with_test_auth_override(|_, _, _| true, driver.create_dir(&path)).await;

        assert!(matches!(result, Err(FsError::Exists)), "MKCOL on a bucket must fail with 405");
        assert!(backend.create_bucket_calls().is_empty());
    }

    #[tokio::test]
    async fn mkcol_creates_a_bucket_only_after_confirmed_absence() {
        let backend = DummyBackend::new();
        backend.queue_head_bucket_err(DummyError::Injected("NoSuchBucket lookup timed out".to_string()));
        backend.queue_create_bucket_ok();
        let driver = WebDavDriver::new(backend.clone(), Arc::new(test_session(Protocol::WebDav)));
        let path = DavPath::new("/bucket/").expect("path");
        let result = with_test_auth_override(|_, _, _| true, driver.create_dir(&path)).await;
        assert!(matches!(result, Err(FsError::GeneralFailure)));
        assert!(backend.create_bucket_calls().is_empty());

        with_test_auth_override(|_, _, _| true, driver.create_dir(&path))
            .await
            .expect("missing bucket may be created");
        assert_eq!(backend.create_bucket_if_absent_calls(), ["bucket"]);
        assert!(backend.create_bucket_calls().is_empty());
    }

    #[tokio::test]
    async fn mkcol_bucket_write_only_create_only_conflict_returns_exists() {
        let backend = DummyBackend::new();
        // A write-only caller must not probe HeadBucket: if it did, this queued
        // Ok would turn the first create into Exists before create_bucket_if_absent.
        backend.queue_head_bucket_ok();
        backend.queue_create_bucket_err(DummyError::BucketAlreadyExists("bucket".to_string()));
        let driver = WebDavDriver::new(backend.clone(), Arc::new(test_session(Protocol::WebDav)));
        let path = DavPath::new("/bucket/").expect("path");

        let result =
            with_test_auth_override(|action, _, _| matches!(action, S3Action::CreateBucket), driver.create_dir(&path)).await;

        assert!(
            matches!(result, Err(FsError::Exists)),
            "write-only MKCOL on an existing bucket must fail with 405"
        );
        assert_eq!(backend.create_bucket_if_absent_calls(), ["bucket"]);
        assert!(backend.create_bucket_calls().is_empty());
    }

    #[tokio::test]
    async fn mkcol_creates_missing_directory_marker() {
        let backend = DummyBackend::new();
        backend.queue_head_object_not_found();
        backend.queue_head_object_not_found();
        backend.queue_put_object_ok();
        let driver = WebDavDriver::new(backend.clone(), Arc::new(test_session(Protocol::WebDav)));
        let path = DavPath::new("/bucket/new-dir").expect("path");

        with_test_auth_override(|_, _, _| true, driver.create_dir(&path))
            .await
            .expect("MKCOL on a missing path creates the marker");

        let puts = backend.put_object_calls();
        assert_eq!(puts.len(), 1);
        assert_eq!(puts[0].key, "new-dir/");
        assert_eq!(puts[0].if_none_match.as_deref(), Some("*"));
    }

    #[test]
    fn mkcol_maps_create_conflicts_to_exists() {
        let conflict = rustfs_s3_types::S3Error::new(rustfs_s3_types::S3ErrorCode::PreconditionFailed);
        assert!(matches!(super::mkcol_write_error(&conflict), FsError::Exists));
        let bucket_conflict = rustfs_s3_types::S3Error::new(rustfs_s3_types::S3ErrorCode::BucketAlreadyExists);
        assert!(matches!(super::mkcol_write_error(&bucket_conflict), FsError::Exists));
        let other = DummyError::Injected("PreconditionFailed".to_owned());
        assert!(matches!(super::mkcol_write_error(&other), FsError::GeneralFailure));
    }

    #[tokio::test]
    async fn mkcol_write_only_creates_conditionally_without_reading() {
        let backend = DummyBackend::new();
        backend.queue_put_object_ok();
        let driver = WebDavDriver::new(backend.clone(), Arc::new(test_session(Protocol::WebDav)));
        let path = DavPath::new("/bucket/private").expect("path");
        with_test_auth_override(|action, _, _| matches!(action, S3Action::PutObject), driver.create_dir(&path))
            .await
            .expect("write-only caller can create a missing marker");
        assert!(backend.head_object_calls().is_empty());
        assert!(backend.list_objects_calls().is_empty());
        let puts = backend.put_object_calls();
        assert_eq!(puts.len(), 1);
        assert_eq!(puts[0].key, "private/");
        assert_eq!(puts[0].if_none_match.as_deref(), Some("*"));
    }

    #[tokio::test]
    async fn mkcol_on_implicit_directory_returns_exists() {
        let backend = DummyBackend::new();
        backend.queue_head_object_not_found();
        backend.queue_head_object_not_found();
        backend.queue_list_objects_v2_ok_with_keys(&["dir/file"]);
        let driver = WebDavDriver::new(backend.clone(), Arc::new(test_session(Protocol::WebDav)));
        let path = DavPath::new("/bucket/dir").expect("path");

        let result = with_test_auth_override(|_, _, _| true, driver.create_dir(&path)).await;

        assert!(matches!(result, Err(FsError::Exists)), "implicit directory must report Exists");
        assert!(backend.put_object_calls().is_empty());
    }

    #[tokio::test]
    async fn mkcol_head_object_text_not_found_is_not_treated_as_missing() {
        let backend = DummyBackend::new();
        backend.queue_head_object_err(DummyError::Injected("backend node not found".to_owned()));
        let driver = WebDavDriver::new(backend.clone(), Arc::new(test_session(Protocol::WebDav)));
        let path = DavPath::new("/bucket/dir").expect("path");

        let result = with_test_auth_override(|_, _, _| true, driver.create_dir(&path)).await;

        assert!(matches!(result, Err(FsError::GeneralFailure)));
        assert!(backend.put_object_calls().is_empty());
    }

    #[tokio::test]
    async fn mkcol_probe_iam_outage_is_general_failure() {
        let backend = DummyBackend::new();
        let driver = WebDavDriver::new(backend.clone(), Arc::new(test_session(Protocol::WebDav)));

        let probe = with_test_iam_unavailable(driver.probe_head_object("bucket", "dir")).await;
        assert!(matches!(probe, Err(FsError::GeneralFailure)));
        assert!(backend.head_object_calls().is_empty());

        let list = with_test_iam_unavailable(driver.prefix_has_entries("bucket", "dir/")).await;
        assert!(matches!(list, Err(FsError::GeneralFailure)));
        assert!(backend.list_objects_calls().is_empty());
    }

    #[tokio::test]
    async fn mkcol_read_only_caller_is_forbidden_before_probe() {
        let backend = DummyBackend::new();
        backend.queue_head_object_ok(0, None);
        backend.queue_head_bucket_ok();
        let driver = WebDavDriver::new(backend.clone(), Arc::new(test_session(Protocol::WebDav)));

        let file_path = DavPath::new("/bucket/file.txt").expect("path");
        let file_result = with_test_auth_override(
            |action, _, _| !matches!(action, S3Action::PutObject | S3Action::CreateBucket),
            driver.create_dir(&file_path),
        )
        .await;
        assert!(
            matches!(file_result, Err(FsError::Forbidden)),
            "MKCOL must authorize PutObject before existence probing"
        );
        assert!(backend.head_object_calls().is_empty());
        assert!(backend.put_object_calls().is_empty());

        let bucket_path = DavPath::new("/bucket/").expect("path");
        let bucket_result = with_test_auth_override(
            |action, _, _| !matches!(action, S3Action::PutObject | S3Action::CreateBucket),
            driver.create_dir(&bucket_path),
        )
        .await;
        assert!(
            matches!(bucket_result, Err(FsError::Forbidden)),
            "MKCOL must authorize CreateBucket before existence probing"
        );
        assert!(backend.create_bucket_calls().is_empty());
    }

    #[tokio::test]
    async fn delete_missing_object_returns_not_found() {
        let backend = DummyBackend::new();
        let driver = WebDavDriver::new(backend, Arc::new(test_session(Protocol::WebDav)));
        let path = DavPath::new("/bucket/missing.txt").expect("path");

        let result = with_test_auth_override(|_, _, _| true, driver.remove_file(&path)).await;

        assert!(matches!(result, Err(FsError::NotFound)), "missing object DELETE must be 404");
    }

    #[tokio::test]
    async fn delete_without_read_visibility_remains_idempotent() {
        let backend = DummyBackend::new();
        backend.queue_delete_object_ok();
        let driver = WebDavDriver::new(backend, Arc::new(test_session(Protocol::WebDav)));
        let path = DavPath::new("/bucket/delete-only.txt").expect("path");

        let result =
            with_test_auth_override(|action, _, _| !matches!(action, S3Action::HeadObject), driver.remove_file(&path)).await;

        assert!(result.is_ok(), "delete-only callers must not lose idempotent DELETE");
    }

    #[derive(Clone)]
    struct DummyStorage;

    impl Debug for DummyStorage {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            f.write_str("DummyStorage")
        }
    }

    #[async_trait]
    impl S3StorageBackend for DummyStorage {
        type Error = std::io::Error;

        async fn get_object(
            &self,
            _bucket: &str,
            _key: &str,
            _credentials: &Credentials,
            _start_pos: Option<u64>,
        ) -> Result<GetObjectOutput, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }

        async fn get_object_range(
            &self,
            _bucket: &str,
            _key: &str,
            _credentials: &Credentials,
            _start_pos: u64,
            _length: u64,
        ) -> Result<GetObjectOutput, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }

        async fn put_object(&self, _input: PutObjectInput, _credentials: &Credentials) -> Result<PutObjectOutput, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }

        async fn delete_object(
            &self,
            _bucket: &str,
            _key: &str,
            _credentials: &Credentials,
        ) -> Result<DeleteObjectOutput, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }

        async fn head_object(
            &self,
            _bucket: &str,
            _key: &str,
            _credentials: &Credentials,
        ) -> Result<HeadObjectOutput, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }

        async fn head_bucket(&self, _bucket: &str, _credentials: &Credentials) -> Result<HeadBucketOutput, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }

        async fn list_objects_v2(
            &self,
            _session: &SessionContext,
            _input: ListObjectsV2Input,
        ) -> Result<ListObjectsV2Output, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }

        async fn list_buckets(&self, _credentials: &Credentials) -> Result<ListBucketsOutput, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }

        async fn create_bucket(&self, _bucket: &str, _credentials: &Credentials) -> Result<CreateBucketOutput, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }

        async fn create_bucket_if_absent(
            &self,
            bucket: &str,
            credentials: &Credentials,
        ) -> Result<CreateBucketOutput, Self::Error> {
            self.create_bucket(bucket, credentials).await
        }

        async fn delete_bucket(&self, _bucket: &str, _credentials: &Credentials) -> Result<DeleteBucketOutput, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }

        async fn copy_object(
            &self,
            _input: CopyObjectInput,
            _credentials: &Credentials,
        ) -> Result<CopyObjectOutput, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }

        async fn create_multipart_upload(
            &self,
            _input: CreateMultipartUploadInput,
            _credentials: &Credentials,
        ) -> Result<CreateMultipartUploadOutput, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }

        async fn upload_part(
            &self,
            _input: MultipartRequest<UploadPartInput>,
            _credentials: &Credentials,
        ) -> Result<UploadPartOutput, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }

        async fn complete_multipart_upload(
            &self,
            _input: MultipartRequest<CompleteMultipartUploadInput>,
            _credentials: &Credentials,
        ) -> Result<CompleteMultipartUploadOutput, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }

        async fn abort_multipart_upload(
            &self,
            _input: MultipartRequest<AbortMultipartUploadInput>,
            _credentials: &Credentials,
        ) -> Result<AbortMultipartUploadOutput, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }

        async fn upload_part_copy(
            &self,
            _input: MultipartRequest<UploadPartCopyInput>,
            _credentials: &Credentials,
        ) -> Result<UploadPartCopyOutput, Self::Error> {
            unreachable!("parse_path tests should not hit storage")
        }
    }

    fn driver() -> WebDavDriver<DummyStorage> {
        let identity = UserIdentity::new(Credentials {
            access_key: "ak".to_string(),
            secret_key: "sk".to_string(),
            ..Default::default()
        });
        let session_context = SessionContext::new(
            ProtocolPrincipal::new(Arc::new(identity)),
            Protocol::WebDav,
            IpAddr::V4(Ipv4Addr::LOCALHOST),
        );

        WebDavDriver::new(DummyStorage, Arc::new(session_context))
    }

    #[tokio::test]
    async fn session_bucket_listing_does_not_require_global_list_permission() {
        let storage = DummyBackend::new();
        storage.queue_session_list_buckets_ok(ListBucketsOutput {
            buckets: vec![Bucket {
                name: BucketName::new("allowed-bucket").expect("bucket"),
                ..Default::default()
            }],
            ..Default::default()
        });
        let driver = WebDavDriver::new(storage.clone(), Arc::new(test_session(Protocol::WebDav))).with_request_context(
            http::HeaderMap::from_iter([(http::header::USER_AGENT, http::HeaderValue::from_static("webdav-test"))]),
            false,
        );

        let entries = with_test_auth_override(|_, _, _| false, driver.list_buckets())
            .await
            .expect("session-aware backend should own bucket filtering");

        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "allowed-bucket");
        let (headers, secure_transport) = storage
            .last_session_list_context()
            .expect("request context should be forwarded");
        assert_eq!(headers.get("user-agent").expect("user agent"), "webdav-test");
        assert!(!secure_transport);
    }

    #[tokio::test]
    async fn list_buckets_maps_typed_access_denied_to_forbidden() {
        let storage = DummyBackend::new();
        storage.queue_session_list_buckets_err(rustfs_s3_types::S3Error::with_message(
            rustfs_s3_types::S3ErrorCode::AccessDenied,
            "policy denied",
        ));
        let driver = WebDavDriver::new(storage, Arc::new(test_session(Protocol::WebDav)))
            .with_request_context(http::HeaderMap::new(), false);

        let error = with_test_auth_override(|_, _, _| false, driver.list_buckets())
            .await
            .expect_err("bucket listing should be denied");

        assert!(matches!(error, FsError::Forbidden));
    }

    #[tokio::test]
    async fn list_buckets_does_not_classify_error_text_as_access_denied() {
        let storage = DummyBackend::new();
        storage.queue_session_list_buckets_err(rustfs_s3_types::S3Error::with_message(
            rustfs_s3_types::S3ErrorCode::InternalError,
            "AccessDenied appears only in the message",
        ));
        let driver = WebDavDriver::new(storage, Arc::new(test_session(Protocol::WebDav)))
            .with_request_context(http::HeaderMap::new(), false);

        let error = with_test_auth_override(|_, _, _| false, driver.list_buckets())
            .await
            .expect_err("bucket listing should fail");

        assert!(matches!(error, FsError::GeneralFailure));
    }

    #[tokio::test]
    async fn global_list_permission_keeps_the_legacy_backend_path() {
        let storage = DummyBackend::new();
        storage.queue_list_buckets_ok(ListBucketsOutput {
            buckets: vec![Bucket {
                name: BucketName::new("legacy-bucket").expect("bucket"),
                ..Default::default()
            }],
            ..Default::default()
        });
        let driver = WebDavDriver::new(storage.clone(), Arc::new(test_session(Protocol::WebDav)));

        let entries = with_test_auth_override(|_, _, _| true, driver.list_buckets())
            .await
            .expect("globally authorized legacy backend should keep working");

        assert_eq!(entries[0].name, "legacy-bucket");
        assert!(storage.last_session_list_context().is_none());
    }

    #[tokio::test]
    async fn legacy_bucket_list_error_is_a_general_failure() {
        let storage = DummyBackend::new();
        storage.queue_list_buckets_err(crate::common::dummy_storage::DummyError::Injected("backend failed".to_string()));
        let driver = WebDavDriver::new(storage.clone(), Arc::new(test_session(Protocol::WebDav)));

        let error = with_test_auth_override(|_, _, _| true, driver.list_buckets())
            .await
            .expect_err("legacy backend error should fail the listing");

        assert!(matches!(error, FsError::GeneralFailure));
        assert!(storage.last_session_list_context().is_none());
    }

    #[tokio::test]
    async fn iam_unavailable_does_not_enter_the_session_fallback() {
        let storage = DummyBackend::new();
        storage.queue_session_list_buckets_ok(ListBucketsOutput::default());
        let driver = WebDavDriver::new(storage.clone(), Arc::new(test_session(Protocol::WebDav)))
            .with_request_context(http::HeaderMap::new(), false);

        let error = with_test_iam_unavailable(driver.list_buckets())
            .await
            .expect_err("IAM outage must fail closed");

        assert!(matches!(error, FsError::GeneralFailure));
        assert!(storage.last_session_list_context().is_none());
    }

    #[tokio::test]
    async fn missing_request_context_fails_closed() {
        let error = with_test_auth_override(|_, _, _| false, driver().list_buckets())
            .await
            .expect_err("bucket listing should require the original request context");

        assert!(matches!(error, FsError::Forbidden));
    }

    #[tokio::test]
    async fn backend_without_session_listing_fails_closed() {
        let driver = driver().with_request_context(http::HeaderMap::new(), false);

        let error = with_test_auth_override(|_, _, _| false, driver.list_buckets())
            .await
            .expect_err("default session listing must deny the request");

        assert!(matches!(error, FsError::Forbidden));
    }

    #[derive(Default)]
    struct RecordingStorageState {
        objects: HashMap<(String, String), Vec<u8>>,
        put_keys: Vec<String>,
        delete_keys: Vec<String>,
        deleted_buckets: Vec<String>,
        fail_delete_keys: HashSet<String>,
        fail_put: bool,
        fail_list: bool,
    }

    #[derive(Clone, Default)]
    struct RecordingStorage {
        state: Arc<Mutex<RecordingStorageState>>,
    }

    impl Debug for RecordingStorage {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            f.write_str("RecordingStorage")
        }
    }

    #[async_trait]
    impl S3StorageBackend for RecordingStorage {
        type Error = std::io::Error;

        async fn get_object(
            &self,
            bucket: &str,
            key: &str,
            _credentials: &Credentials,
            _start_pos: Option<u64>,
        ) -> Result<GetObjectOutput, Self::Error> {
            let data = self
                .state
                .lock()
                .expect("recording storage lock poisoned")
                .objects
                .get(&(bucket.to_string(), key.to_string()))
                .cloned()
                .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, "missing object"))?;

            let content_length = data.len() as i64;
            let body = ByteStream::from_bytes(Bytes::from(data));

            Ok(GetObjectOutput {
                body: Some(body),
                content_length: Some(content_length),
                ..Default::default()
            })
        }

        async fn get_object_range(
            &self,
            _bucket: &str,
            _key: &str,
            _credentials: &Credentials,
            _start_pos: u64,
            _length: u64,
        ) -> Result<GetObjectOutput, Self::Error> {
            unreachable!("range reads are not used in rename regression tests")
        }

        async fn put_object(
            &self,
            mut input: PutObjectInput,
            _credentials: &Credentials,
        ) -> Result<PutObjectOutput, Self::Error> {
            let bucket = input.bucket.as_str().to_owned();
            let key = input.key.as_str().to_owned();
            let mut bytes = Vec::new();

            if let Some(mut body) = input.body.take() {
                while let PayloadRead::Chunk(chunk) = poll_fn(|cx| std::pin::Pin::new(&mut body).poll_read(cx))
                    .await
                    .map_err(|e| std::io::Error::other(e.to_string()))?
                {
                    bytes.extend_from_slice(&chunk);
                }
            }

            let mut state = self.state.lock().expect("recording storage lock poisoned");
            state.put_keys.push(key.clone());
            if state.fail_put {
                return Err(std::io::Error::other("injected put failure"));
            }
            state.objects.insert((bucket, key), bytes);

            Ok(PutObjectOutput::default())
        }

        async fn delete_object(
            &self,
            bucket: &str,
            key: &str,
            _credentials: &Credentials,
        ) -> Result<DeleteObjectOutput, Self::Error> {
            let mut state = self.state.lock().expect("recording storage lock poisoned");
            state.delete_keys.push(key.to_string());
            if state.fail_delete_keys.contains(key) {
                return Err(std::io::Error::other("injected delete failure"));
            }
            state.objects.remove(&(bucket.to_string(), key.to_string()));
            Ok(DeleteObjectOutput::default())
        }

        async fn head_object(
            &self,
            bucket: &str,
            key: &str,
            _credentials: &Credentials,
        ) -> Result<HeadObjectOutput, Self::Error> {
            let state = self.state.lock().expect("recording storage lock poisoned");
            let data = state
                .objects
                .get(&(bucket.to_string(), key.to_string()))
                .ok_or_else(|| std::io::Error::other("missing object"))?;
            Ok(HeadObjectOutput {
                content_length: Some(data.len().try_into().expect("test object length fits i64")),
                ..Default::default()
            })
        }

        async fn head_bucket(&self, _bucket: &str, _credentials: &Credentials) -> Result<HeadBucketOutput, Self::Error> {
            unreachable!("head_bucket is not used in rename regression tests")
        }

        async fn list_objects_v2(
            &self,
            _session: &SessionContext,
            input: ListObjectsV2Input,
        ) -> Result<ListObjectsV2Output, Self::Error> {
            let fail_list = self.state.lock().expect("recording storage lock poisoned").fail_list;
            if fail_list {
                return Err(std::io::Error::other("injected list failure"));
            }
            let prefix = input.prefix.unwrap_or_default();
            let mut keys: Vec<String> = self
                .state
                .lock()
                .expect("recording storage lock poisoned")
                .objects
                .keys()
                .filter(|(bucket, key)| bucket.as_str() == input.bucket.as_str() && key.starts_with(&prefix))
                .map(|(_, key)| key.clone())
                .collect();
            keys.sort();

            Ok(ListObjectsV2Output {
                contents: keys
                    .into_iter()
                    .map(|key| Object {
                        key: ObjectKey::new(key).expect("object key"),
                        ..Default::default()
                    })
                    .collect(),
                is_truncated: false,
                ..Default::default()
            })
        }

        async fn list_buckets(&self, _credentials: &Credentials) -> Result<ListBucketsOutput, Self::Error> {
            unreachable!("list_buckets is not used in rename regression tests")
        }

        async fn create_bucket(&self, _bucket: &str, _credentials: &Credentials) -> Result<CreateBucketOutput, Self::Error> {
            unreachable!("create_bucket is not used in rename regression tests")
        }

        async fn create_bucket_if_absent(
            &self,
            bucket: &str,
            credentials: &Credentials,
        ) -> Result<CreateBucketOutput, Self::Error> {
            self.create_bucket(bucket, credentials).await
        }

        async fn delete_bucket(&self, bucket: &str, _credentials: &Credentials) -> Result<DeleteBucketOutput, Self::Error> {
            self.state
                .lock()
                .expect("recording storage lock poisoned")
                .deleted_buckets
                .push(bucket.to_string());
            Ok(DeleteBucketOutput::default())
        }

        async fn copy_object(
            &self,
            _input: CopyObjectInput,
            _credentials: &Credentials,
        ) -> Result<CopyObjectOutput, Self::Error> {
            unreachable!("copy_object is not used in rename regression tests")
        }

        async fn create_multipart_upload(
            &self,
            _input: CreateMultipartUploadInput,
            _credentials: &Credentials,
        ) -> Result<CreateMultipartUploadOutput, Self::Error> {
            unreachable!("create_multipart_upload is not used in rename regression tests")
        }

        async fn upload_part(
            &self,
            _input: MultipartRequest<UploadPartInput>,
            _credentials: &Credentials,
        ) -> Result<UploadPartOutput, Self::Error> {
            unreachable!("upload_part is not used in rename regression tests")
        }

        async fn complete_multipart_upload(
            &self,
            _input: MultipartRequest<CompleteMultipartUploadInput>,
            _credentials: &Credentials,
        ) -> Result<CompleteMultipartUploadOutput, Self::Error> {
            unreachable!("complete_multipart_upload is not used in rename regression tests")
        }

        async fn abort_multipart_upload(
            &self,
            _input: MultipartRequest<AbortMultipartUploadInput>,
            _credentials: &Credentials,
        ) -> Result<AbortMultipartUploadOutput, Self::Error> {
            unreachable!("abort_multipart_upload is not used in rename regression tests")
        }

        async fn upload_part_copy(
            &self,
            _input: MultipartRequest<UploadPartCopyInput>,
            _credentials: &Credentials,
        ) -> Result<UploadPartCopyOutput, Self::Error> {
            unreachable!("upload_part_copy is not used in rename regression tests")
        }
    }

    fn recording_driver(
        initial_objects: &[(&str, &str, &[u8])],
        fail_delete_keys: &[&str],
    ) -> (WebDavDriver<RecordingStorage>, RecordingStorage) {
        let storage = RecordingStorage::default();
        let identity = UserIdentity::new(Credentials {
            access_key: "ak".to_string(),
            secret_key: "sk".to_string(),
            ..Default::default()
        });
        let session_context = SessionContext::new(
            ProtocolPrincipal::new(Arc::new(identity)),
            Protocol::WebDav,
            IpAddr::V4(Ipv4Addr::LOCALHOST),
        );

        let state = RecordingStorageState {
            objects: initial_objects
                .iter()
                .map(|(bucket, key, body)| (((*bucket).to_string(), (*key).to_string()), body.to_vec()))
                .collect(),
            fail_delete_keys: fail_delete_keys.iter().map(|key| (*key).to_string()).collect(),
            ..Default::default()
        };

        *storage.state.lock().expect("recording storage lock poisoned") = state;

        (WebDavDriver::new(storage.clone(), Arc::new(session_context)), storage)
    }

    #[test]
    fn parse_path_decodes_url_encoded_object_names() {
        let driver = driver();
        let path = DavPath::new("/bucket/%E6%96%87%E4%BB%B6%20name.txt").expect("path should parse");

        let (bucket, key) = driver.parse_path(&path).expect("path should decode");

        assert_eq!(bucket, "bucket");
        assert_eq!(key.as_deref(), Some("文件 name.txt"));
    }

    #[test]
    fn parse_path_rejects_invalid_utf8_percent_encoding() {
        let driver = driver();
        let path = DavPath::new("/bucket/%FFreport.txt").expect("path should parse");

        let err = driver.parse_path(&path).expect_err("invalid utf8 should be rejected");

        assert_eq!(err, FsError::GeneralFailure);
    }

    #[test]
    fn parse_path_handles_directory_paths_with_trailing_slash() {
        let driver = driver();
        let path = DavPath::new("/bucket/folder/").expect("path should parse");

        let (bucket, key) = driver.parse_path(&path).expect("path should decode");

        assert_eq!(bucket, "bucket");
        assert_eq!(key.as_deref(), Some("folder"));
    }

    #[test]
    fn parse_path_handles_chinese_directory_names() {
        let driver = driver();
        let path = DavPath::new("/bucket/%E6%96%B0%E5%BB%BA%E6%96%87%E4%BB%B6%E5%A4%B9%20(4)").expect("path should parse");

        let (bucket, key) = driver.parse_path(&path).expect("path should decode");

        assert_eq!(bucket, "bucket");
        assert_eq!(key.as_deref(), Some("新建文件夹 (4)"));
    }

    #[test]
    fn parse_path_handles_nested_paths() {
        let driver = driver();
        let path = DavPath::new("/bucket/dir/subdir/file.txt").expect("path should parse");

        let (bucket, key) = driver.parse_path(&path).expect("path should decode");

        assert_eq!(bucket, "bucket");
        assert_eq!(key.as_deref(), Some("dir/subdir/file.txt"));
    }

    #[test]
    fn parse_path_returns_none_key_for_bucket_root() {
        let driver = driver();
        let path = DavPath::new("/bucket/").expect("path should parse");

        let (bucket, key) = driver.parse_path(&path).expect("path should decode");

        assert_eq!(bucket, "bucket");
        assert!(key.is_none());
    }

    #[test]
    fn parse_path_handles_url_encoded_spaces_in_object_name() {
        let driver = driver();
        let path = DavPath::new("/bucket/file%20with%20spaces.txt").expect("path should parse");

        let (bucket, key) = driver.parse_path(&path).expect("path should decode");

        assert_eq!(bucket, "bucket");
        assert_eq!(key.as_deref(), Some("file with spaces.txt"));
    }

    #[test]
    fn parse_path_rejects_control_bytes_after_decode() {
        let driver = driver();
        let path = DavPath::new("/bucket/report%0Aname.txt").expect("path should parse");

        let err = driver.parse_path(&path).expect_err("control bytes should be rejected");

        assert_eq!(err, FsError::GeneralFailure);
    }

    #[test]
    fn parse_path_rejects_internal_directory_marker() {
        let driver = driver();
        for marker_path in [
            "/bucket/__XLDIR__",
            "/bucket/__XLDIR__/",
            "/bucket/prefix__XLDIR__/file",
            "/bucket/dir/__XLDIR__/child",
        ] {
            let path = DavPath::new(marker_path).expect("path should parse");
            let err = driver
                .parse_path(&path)
                .expect_err("internal directory marker should be rejected");
            assert_eq!(err, FsError::GeneralFailure);
        }
        #[cfg(target_os = "windows")]
        {
            let path = DavPath::new("/bucket/__xldir__").expect("path should parse");
            assert_eq!(driver.parse_path(&path).expect_err("case variant"), FsError::GeneralFailure);
        }
    }

    proptest::proptest! {
        #[test]
        fn parse_path_never_leaks_control_bytes_or_traversal_in_ok_output(
            input in proptest::prelude::any::<String>(),
        ) {
            let driver = driver();
            let encoded = utf8_percent_encode(&input, NON_ALPHANUMERIC).to_string();
            let Ok(path) = DavPath::new(&format!("/{encoded}")) else {
                return Ok(());
            };

            match driver.parse_path(&path) {
                Err(err) => {
                    proptest::prop_assert_eq!(err, FsError::GeneralFailure);
                }
                Ok((bucket, key)) => {
                    proptest::prop_assert!(!bucket.contains('/'));
                    proptest::prop_assert!(!bucket.chars().any(char::is_control));

                    if let Some(k) = key.as_deref() {
                        proptest::prop_assert!(!k.chars().any(char::is_control));
                        proptest::prop_assert!(!k.starts_with('/'));
                        proptest::prop_assert!(!k.split('/').any(|segment| segment == ".."));
                        proptest::prop_assert!(!rustfs_utils::path::contains_dir_marker(k));
                    }
                }
            }
        }
    }

    /// A bucket DELETE wipes every object in the bucket, so `s3:DeleteBucket`
    /// alone must not be enough: each object needs its own `s3:DeleteObject`
    /// boundary. The backend would happily complete the whole recursive delete
    /// if the per-object check were removed again.
    #[tokio::test]
    async fn bucket_delete_denied_per_object_leaves_contents_and_bucket_intact() {
        let (driver, storage) = recording_driver(&[("bucket", "secret.txt", b"secret")], &[]);
        let path = DavPath::new("/bucket/").expect("path should parse");

        let err = with_test_auth_override(
            |action, _bucket, _object| !matches!(action, S3Action::DeleteObject),
            driver.remove_dir(&path),
        )
        .await
        .expect_err("bucket DELETE must fail closed when s3:DeleteObject is denied for a bucket member");

        assert_eq!(err, FsError::Forbidden);

        let state = storage.state.lock().expect("recording storage lock poisoned");
        assert!(state.delete_keys.is_empty(), "no object may be deleted once the deny lands");
        assert!(
            state.deleted_buckets.is_empty(),
            "the bucket must survive when its contents could not be authorized for deletion"
        );
        assert!(state.objects.contains_key(&("bucket".to_string(), "secret.txt".to_string())));
    }

    /// A directory DELETE authorizes the `dir/` marker key, but the children
    /// stored under that prefix are separate resources and each needs its own
    /// `s3:DeleteObject` boundary.
    #[tokio::test]
    async fn directory_delete_denied_for_child_leaves_child_intact() {
        let (driver, storage) = recording_driver(&[("bucket", "dir/child.txt", b"child")], &[]);
        let path = DavPath::new("/bucket/dir/").expect("path should parse");

        let err = with_test_auth_override(
            |action, _bucket, object| !matches!((action, object), (S3Action::DeleteObject, Some("dir/child.txt"))),
            driver.remove_dir(&path),
        )
        .await
        .expect_err("directory DELETE must fail closed when a child object denies s3:DeleteObject");

        assert_eq!(err, FsError::Forbidden);

        let state = storage.state.lock().expect("recording storage lock poisoned");
        assert!(
            state.delete_keys.is_empty(),
            "the denied child must not be deleted, got {:?}",
            state.delete_keys
        );
        assert!(
            state
                .objects
                .contains_key(&("bucket".to_string(), "dir/child.txt".to_string()))
        );
    }

    #[tokio::test]
    async fn directory_delete_propagates_list_failure() {
        let (driver, storage) = recording_driver(&[("bucket", "dir/child.txt", b"child")], &[]);
        storage.state.lock().expect("recording storage lock poisoned").fail_list = true;
        let path = DavPath::new("/bucket/dir/").expect("path should parse");

        let err = with_test_auth_override(|_, _, _| true, driver.remove_dir(&path))
            .await
            .expect_err("list failure must fail the directory delete");

        assert_eq!(err, FsError::GeneralFailure);
        let state = storage.state.lock().expect("recording storage lock poisoned");
        assert!(state.delete_keys.is_empty(), "no child or marker delete after a list failure");
        assert!(
            state
                .objects
                .contains_key(&("bucket".to_string(), "dir/child.txt".to_string()))
        );
    }

    #[tokio::test]
    async fn directory_delete_propagates_child_delete_failure() {
        let (driver, storage) = recording_driver(&[("bucket", "dir/child.txt", b"child")], &["dir/child.txt"]);
        let path = DavPath::new("/bucket/dir/").expect("path should parse");

        let err = with_test_auth_override(|_, _, _| true, driver.remove_dir(&path))
            .await
            .expect_err("child delete failure must not report success");

        assert_eq!(err, FsError::GeneralFailure);
        let state = storage.state.lock().expect("recording storage lock poisoned");
        assert!(
            state
                .objects
                .contains_key(&("bucket".to_string(), "dir/child.txt".to_string()))
        );
        assert!(
            !state.delete_keys.iter().any(|key| key == "dir/"),
            "marker delete must not run after a failed child delete"
        );
    }

    #[tokio::test]
    async fn bucket_delete_propagates_list_and_child_delete_failures() {
        let (driver, storage) = recording_driver(&[("bucket", "secret.txt", b"secret")], &[]);
        storage.state.lock().expect("recording storage lock poisoned").fail_list = true;
        let path = DavPath::new("/bucket/").expect("path should parse");

        let err = with_test_auth_override(|_, _, _| true, driver.remove_dir(&path))
            .await
            .expect_err("list failure must fail the bucket delete");
        assert_eq!(err, FsError::GeneralFailure);
        {
            let state = storage.state.lock().expect("recording storage lock poisoned");
            assert!(state.delete_keys.is_empty());
            assert!(state.deleted_buckets.is_empty());
        }

        let (driver, storage) = recording_driver(&[("bucket", "secret.txt", b"secret")], &["secret.txt"]);
        let err = with_test_auth_override(|_, _, _| true, driver.remove_dir(&path))
            .await
            .expect_err("child delete failure must fail the bucket delete");
        assert_eq!(err, FsError::GeneralFailure);
        let state = storage.state.lock().expect("recording storage lock poisoned");
        assert!(state.objects.contains_key(&("bucket".to_string(), "secret.txt".to_string())));
        assert!(state.deleted_buckets.is_empty(), "bucket must survive a failed child delete");
    }

    #[test]
    fn rename_overlap_covers_same_key_nested_and_sibling_paths() {
        assert!(rename_paths_overlap("bucket", "dir", "bucket", "dir"));
        assert!(rename_paths_overlap("bucket", "dir", "bucket", "dir/sub"));
        assert!(rename_paths_overlap("bucket", "dir/", "bucket", "dir/sub/"));
        assert!(rename_paths_overlap("bucket", "dir/sub/", "bucket", "dir/"));
        assert!(rename_paths_overlap("bucket", "dir/file.txt", "bucket", "dir/file.txt/nested"));
        assert!(!rename_paths_overlap("bucket", "dir", "bucket", "dir2"));
        assert!(!rename_paths_overlap("bucket", "dir", "bucket", "other/dir/sub"));
        assert!(!rename_paths_overlap("bucket", "dir", "other-bucket", "dir/sub"));
    }

    #[tokio::test]
    async fn move_into_own_descendant_is_rejected_without_mutation() {
        let (driver, storage) = recording_driver(&[("bucket", "dir/file.txt", b"content")], &[]);
        for (from, to) in [
            ("/bucket/dir", "/bucket/dir/sub"),
            ("/bucket/dir", "/bucket/dir"),
            ("/bucket/dir/file.txt", "/bucket/dir/file.txt/nested"),
        ] {
            let from = DavPath::new(from).expect("source path should parse");
            let to = DavPath::new(to).expect("destination path should parse");
            let err = with_test_auth_override(|_, _, _| true, driver.rename(&from, &to))
                .await
                .expect_err("moving into own descendant must be forbidden");
            assert_eq!(err, FsError::Forbidden);
        }
        let state = storage.state.lock().expect("recording storage lock poisoned");
        assert!(state.put_keys.is_empty());
        assert!(state.delete_keys.is_empty());
        assert_eq!(state.objects.len(), 1);
    }

    #[tokio::test]
    async fn file_rename_preserves_source_when_destination_put_fails() {
        let (driver, storage) = recording_driver(&[("bucket", "source.txt", b"content")], &[]);
        storage.state.lock().expect("recording storage lock poisoned").fail_put = true;
        let from = DavPath::new("/bucket/source.txt").expect("source path should parse");
        let to = DavPath::new("/bucket/destination.txt").expect("destination path should parse");

        let err = with_test_auth_override(|_, _, _| true, driver.rename(&from, &to))
            .await
            .expect_err("destination PUT failure must fail the rename");

        assert_eq!(err, FsError::GeneralFailure);
        let state = storage.state.lock().expect("recording storage lock poisoned");
        assert_eq!(state.put_keys, ["destination.txt"]);
        assert!(state.delete_keys.is_empty());
        assert_eq!(
            state
                .objects
                .get(&("bucket".to_string(), "source.txt".to_string()))
                .map(Vec::as_slice),
            Some(b"content".as_slice())
        );
        assert_eq!(state.objects.len(), 1);
    }

    #[tokio::test]
    async fn directory_rename_returns_error_when_delete_fails_after_successful_copy() {
        let (driver, storage) = recording_driver(
            &[
                ("bucket", "src/file-a.txt", b"file-a"),
                ("bucket", "src/file-b.txt", b"file-b"),
            ],
            &["src/file-a.txt"],
        );

        let err = driver
            .execute_directory_rename_pairs(
                "bucket",
                "bucket",
                &[
                    ("src/file-a.txt".to_string(), "dst/file-a.txt".to_string()),
                    ("src/file-b.txt".to_string(), "dst/file-b.txt".to_string()),
                ],
            )
            .await
            .expect_err("delete failure should be surfaced");

        assert_eq!(err, FsError::GeneralFailure);

        let state = storage.state.lock().expect("recording storage lock poisoned");
        assert_eq!(state.put_keys, vec!["dst/file-a.txt".to_string(), "dst/file-b.txt".to_string()]);
        assert_eq!(state.delete_keys, vec!["src/file-a.txt".to_string()]);
        assert!(
            state
                .objects
                .contains_key(&("bucket".to_string(), "dst/file-a.txt".to_string()))
        );
        assert!(
            state
                .objects
                .contains_key(&("bucket".to_string(), "dst/file-b.txt".to_string()))
        );
    }

    fn quota_driver(storage: DummyBackend) -> WebDavDriver<DummyBackend> {
        WebDavDriver::new(storage, Arc::new(test_session(Protocol::WebDav))).with_request_context(http::HeaderMap::new(), false)
    }

    #[test]
    fn aggregate_reports_summed_quotas_when_all_buckets_quotaed() {
        let view = SessionCapacityView {
            buckets: vec![
                BucketCapacity {
                    quota_limit: Some(100),
                    usage: Some(40),
                },
                BucketCapacity {
                    quota_limit: Some(50),
                    usage: Some(10),
                },
            ],
            cluster_usable: Some((999, 9999)),
        };

        assert_eq!(aggregate_session_capacity(&view), Some((50, Some(150))));
    }

    #[test]
    fn aggregate_counts_missing_usage_cache_as_zero() {
        let view = SessionCapacityView {
            buckets: vec![
                BucketCapacity {
                    quota_limit: Some(100),
                    usage: Some(40),
                },
                BucketCapacity {
                    quota_limit: Some(50),
                    usage: None,
                },
            ],
            cluster_usable: None,
        };

        assert_eq!(aggregate_session_capacity(&view), Some((40, Some(150))));
    }

    #[test]
    fn aggregate_falls_back_to_cluster_capacity_when_a_bucket_has_no_quota() {
        let view = SessionCapacityView {
            buckets: vec![
                BucketCapacity {
                    quota_limit: Some(100),
                    usage: Some(40),
                },
                BucketCapacity {
                    quota_limit: None,
                    usage: Some(10),
                },
            ],
            cluster_usable: Some((300, 1000)),
        };

        assert_eq!(aggregate_session_capacity(&view), Some((300, Some(1000))));
    }

    #[test]
    fn aggregate_uses_cluster_capacity_when_no_buckets_are_visible() {
        let view = SessionCapacityView {
            buckets: vec![],
            cluster_usable: Some((300, 1000)),
        };

        assert_eq!(aggregate_session_capacity(&view), Some((300, Some(1000))));
    }

    #[test]
    fn aggregate_omits_quota_when_no_source_is_available() {
        let view = SessionCapacityView {
            buckets: vec![BucketCapacity {
                quota_limit: None,
                usage: Some(10),
            }],
            cluster_usable: None,
        };

        assert_eq!(aggregate_session_capacity(&view), None);
    }

    #[test]
    fn aggregate_saturates_instead_of_overflowing() {
        let view = SessionCapacityView {
            buckets: vec![
                BucketCapacity {
                    quota_limit: Some(u64::MAX),
                    usage: Some(u64::MAX),
                },
                BucketCapacity {
                    quota_limit: Some(1),
                    usage: Some(1),
                },
            ],
            cluster_usable: None,
        };

        assert_eq!(aggregate_session_capacity(&view), Some((u64::MAX, Some(u64::MAX))));
    }

    #[tokio::test]
    async fn get_quota_reports_aggregated_session_view() {
        let storage = DummyBackend::new();
        storage.queue_session_capacity_view_ok(Some(SessionCapacityView {
            buckets: vec![BucketCapacity {
                quota_limit: Some(100),
                usage: Some(40),
            }],
            cluster_usable: Some((300, 1000)),
        }));
        let driver = quota_driver(storage);

        let quota = driver.get_quota().await.expect("quota should be reported");

        assert_eq!(quota, (40, Some(100)));
    }

    #[tokio::test]
    async fn get_quota_is_omitted_when_backend_has_no_capacity_support() {
        // Empty queue: the dummy reports Ok(None), like the default trait method.
        let driver = quota_driver(DummyBackend::new());

        let err = driver.get_quota().await.expect_err("quota should be omitted");

        assert!(matches!(err, FsError::NotImplemented));
    }

    #[tokio::test]
    async fn get_quota_maps_backend_failure_to_general_failure() {
        let storage = DummyBackend::new();
        storage.queue_session_capacity_view_err(rustfs_s3_types::S3Error::with_message(
            rustfs_s3_types::S3ErrorCode::InternalError,
            "quota config unreadable",
        ));
        let driver = quota_driver(storage);

        let err = driver.get_quota().await.expect_err("backend failure should surface");

        assert!(matches!(err, FsError::GeneralFailure));
    }
}
