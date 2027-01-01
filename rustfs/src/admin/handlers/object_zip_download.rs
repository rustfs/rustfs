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

use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{ADMIN_OBJECT_ZIP_DOWNLOADS_PATH, AdminOperation, S3Router};
use crate::admin::runtime_sources::{
    ServerContextSlot, current_action_credentials, current_object_store_handle, current_region, object_store_from_envelope,
};
use crate::admin::storage_api::access::{ReqInfo, authorize_owned_request};
use crate::admin::storage_api::bucket::{metadata_sys::read_scoped_listing_snapshot, utils::check_valid_bucket_name_strict};
use crate::admin::storage_api::contract::bucket::{BucketOperations, BucketOptions};
use crate::admin::storage_api::contract::list::ListOperations as _;
use crate::admin::storage_api::contract::object::{ObjectIO as _, ObjectOperations as _};
use crate::admin::storage_api::object::StorageObjectOptions as ObjectOptions;
use crate::admin::storage_api::sse::{SseKmsPrincipal, SseKmsPrincipalExt as _, authorize_sse_kms_object_read};
use crate::app::{RequestEnvelope, RequestHead};
use crate::auth::{check_key_valid, get_session_token};
use crate::error::ApiError;
use crate::license::license_check;
use crate::server::{ADMIN_PREFIX, RemoteAddr};
use aes_gcm::{
    Aes256Gcm, Key, Nonce,
    aead::{Aead, KeyInit},
};
use async_zip::{Compression, ZipEntryBuilder, base::write::ZipFileWriter};
use futures::future::BoxFuture;
use futures_lite::io::AsyncWriteExt;
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue, StatusCode, header};
use hyper::{Method, Uri};
use matchit::Params;
use rand::RngExt;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_credentials::Credentials;
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{Body, S3Error, S3Result, s3_error};
use rustfs_trusted_proxies::{ClientInfo, ValidationMode};
use rustfs_utils::{base64_decode_url_safe_no_pad, base64_encode_url_safe_no_pad};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::fs::File;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWrite, ReadBuf};
use tokio::time::Instant;
use tokio_util::io::ReaderStream;
use url::form_urlencoded;
use uuid::Uuid;

#[path = "object_zip_download_v5.rs"]
mod v5;
pub(super) use v5::{CreateObjectZipDownloadV5Handler, read_private};

// A v1 ticket cannot identify a recreated bucket. During a rolling upgrade
// each version must reject tickets issued by the other version.
const ZIP_TOKEN_PREFIX: &str = "v2.";
const OBJECT_ZIP_DOWNLOAD_TOKEN_TTL: Duration = Duration::minutes(5);
/// Maximum number of staged ZIP archives held on local temp storage per node.
pub(crate) const OBJECT_ZIP_DOWNLOAD_MAX_CONCURRENCY: usize = 4;
/// Maximum number of concurrent staged ZIP archives per authenticated principal,
/// preventing one slow client or replayed link from starving all global slots.
pub(crate) const OBJECT_ZIP_DOWNLOAD_MAX_CONCURRENCY_PER_PRINCIPAL: usize = 2;
/// Hard cap on the staged ZIP archive byte size on disk.
pub(crate) const OBJECT_ZIP_DOWNLOAD_MAX_ARCHIVE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
/// Idle duration after which an unread staged ZIP response stream releases its
/// unlinked temp file and concurrency permit.
pub(crate) const OBJECT_ZIP_DOWNLOAD_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);
static OBJECT_ZIP_DOWNLOAD_ADMISSION: ZipDownloadAdmission =
    ZipDownloadAdmission::const_new(OBJECT_ZIP_DOWNLOAD_MAX_CONCURRENCY, OBJECT_ZIP_DOWNLOAD_MAX_CONCURRENCY_PER_PRINCIPAL);
const ZIP_STREAM_BUFFER_SIZE: usize = 1024 * 1024;
const ZIP_OBJECT_BUFFER_SIZE: usize = 128 * 1024;
const ZIP_LIST_MAX_KEYS: i32 = 1000;

pub fn register_object_zip_download_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::GET,
        "/rustfs/admin/media/v5/objectZipDownloads/{id}.zip",
        AdminOperation(&DownloadObjectZipHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}{ADMIN_OBJECT_ZIP_DOWNLOADS_PATH}").as_str(),
        AdminOperation(&CreateObjectZipDownloadHandler {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}{ADMIN_OBJECT_ZIP_DOWNLOADS_PATH}/{{id}}.zip").as_str(),
        AdminOperation(&DownloadObjectZipHandler {}),
    )?;

    Ok(())
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CreateObjectZipDownloadRequest {
    pub bucket: String,
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub objects: Vec<String>,
    #[serde(default)]
    pub prefixes: Vec<String>,
    #[serde(default)]
    pub filename: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CreateObjectZipDownloadResponse {
    pub download_url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
}

impl CreateObjectZipDownloadRequest {
    fn validate(&self) -> S3Result<()> {
        if self.bucket.trim().is_empty() {
            return Err(s3_error!(InvalidRequest, "bucket must not be empty"));
        }

        // Reject reserved system buckets (`.rustfs.sys`, `.minio.sys`) and any
        // invalid bucket name before authorization or token minting.
        check_valid_bucket_name_strict(&self.bucket)
            .map_err(|_| s3_error!(InvalidBucketName, "The specified bucket is not valid."))?;

        if self.objects.iter().any(|object| object.is_empty()) {
            return Err(s3_error!(InvalidRequest, "objects must not contain empty strings"));
        }

        if self.prefixes.iter().any(|prefix| prefix.is_empty()) {
            return Err(s3_error!(InvalidRequest, "prefixes must not contain empty strings"));
        }

        let has_prefix = self.prefix.as_deref().is_some_and(|prefix| !prefix.is_empty());
        if !has_prefix && self.objects.is_empty() && self.prefixes.is_empty() {
            return Err(s3_error!(InvalidRequest, "at least one of prefix, objects, or prefixes is required"));
        }

        Ok(())
    }
}

#[derive(Clone, Debug)]
struct ObjectZipDownloadToken {
    id: String,
    principal: String,
    identity_generation: Option<[u8; 16]>,
    req_info: ReqInfo,
    auth_context: ObjectZipDownloadAuthContext,
    bucket_incarnation: Uuid,
    request: CreateObjectZipDownloadRequest,
    selection: Option<v5::Selection>,
}

#[derive(Clone, Debug, Default)]
struct ObjectZipDownloadAuthContext {
    headers: HeaderMap,
    remote_addr: Option<RemoteAddr>,
    client_info: Option<ClientInfo>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ObjectZipDownloadTokenPayload {
    id: String,
    principal: String,
    req_info: ObjectZipDownloadReqInfoSnapshot,
    auth_context: ObjectZipDownloadAuthContextSnapshot,
    bucket_incarnation: Uuid,
    request: TicketRequest,
    expires_at_unix: i64,
}

// The distinct download field makes earlier readers reject an identity-bound
// ticket instead of silently discarding its generation on a mixed cluster.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged)]
enum TicketRequest {
    IdentityBound {
        generation: [u8; 16],
        download: CreateObjectZipDownloadRequest,
        selection: Option<v5::Selection>,
    },
    Legacy(CreateObjectZipDownloadRequest),
    Bound {
        request: CreateObjectZipDownloadRequest,
        selection: v5::Selection,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ObjectZipDownloadReqInfoSnapshot {
    session_present: bool,
    cred: Option<rustfs_credentials::Credentials>,
    is_owner: bool,
    bucket: Option<String>,
    object: Option<String>,
    version_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ObjectZipDownloadAuthContextSnapshot {
    headers: Vec<(String, String)>,
    remote_addr: Option<SocketAddr>,
    client_info: Option<ClientInfoSnapshot>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ClientInfoSnapshot {
    real_ip: IpAddr,
    forwarded_host: Option<String>,
    forwarded_proto: Option<String>,
    is_from_trusted_proxy: bool,
    proxy_ip: Option<IpAddr>,
    proxy_hops: usize,
    validation_mode: ValidationMode,
    warnings: Vec<String>,
}

#[derive(Debug)]
struct CreatedObjectZipDownloadToken {
    id: String,
    token: String,
    expires_at: OffsetDateTime,
}

#[derive(Debug)]
struct ZipDownloadAdmissionState {
    active_total: usize,
    active_by_principal: BTreeMap<String, usize>,
}

#[derive(Debug)]
struct ZipDownloadAdmission {
    max_global: usize,
    max_per_principal: usize,
    state: Mutex<ZipDownloadAdmissionState>,
}

#[derive(Debug)]
struct ZipDownloadPermit {
    admission: &'static ZipDownloadAdmission,
    principal: String,
}

impl ZipDownloadAdmission {
    const fn const_new(max_global: usize, max_per_principal: usize) -> Self {
        Self {
            max_global,
            max_per_principal,
            state: Mutex::new(ZipDownloadAdmissionState {
                active_total: 0,
                active_by_principal: BTreeMap::new(),
            }),
        }
    }

    fn try_acquire(&'static self, principal: &str) -> S3Result<ZipDownloadPermit> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        let principal_active = state.active_by_principal.get(principal).copied().unwrap_or(0);
        if principal_active >= self.max_per_principal {
            return Err(s3_error!(
                SlowDown,
                "object ZIP download per-principal concurrency limit of {} is exhausted",
                self.max_per_principal
            ));
        }
        if state.active_total >= self.max_global {
            return Err(s3_error!(
                SlowDown,
                "object ZIP download concurrency limit of {} is exhausted",
                self.max_global
            ));
        }
        state.active_total += 1;
        *state.active_by_principal.entry(principal.to_owned()).or_insert(0) += 1;
        Ok(ZipDownloadPermit {
            admission: self,
            principal: principal.to_owned(),
        })
    }

    #[cfg(test)]
    fn active_total(&self) -> usize {
        self.state.lock().unwrap_or_else(|err| err.into_inner()).active_total
    }

    #[cfg(test)]
    fn active_for_principal(&self, principal: &str) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .active_by_principal
            .get(principal)
            .copied()
            .unwrap_or(0)
    }
}

impl Drop for ZipDownloadPermit {
    fn drop(&mut self) {
        let mut state = self.admission.state.lock().unwrap_or_else(|err| err.into_inner());
        state.active_total = state.active_total.saturating_sub(1);
        if let Some(count) = state.active_by_principal.get_mut(&self.principal) {
            if *count <= 1 {
                state.active_by_principal.remove(&self.principal);
            } else {
                *count -= 1;
            }
        }
    }
}

/// A fully staged archive. The admission permit travels with the temp file so
/// both global and per-principal slots are released together with the file.
struct PreparedZipArchive {
    file: File,
    _permit: ZipDownloadPermit,
}

impl AsyncRead for PreparedZipArchive {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().file).poll_read(cx, buf)
    }
}

struct StagedZipArchiveState {
    archive: Option<PreparedZipArchive>,
    last_polled: Instant,
    finished: bool,
}

/// Streams a staged archive to the HTTP response body while bounding how long an
/// unread response can pin its unlinked temp file and concurrency slot.
struct StagedZipArchiveStream {
    state: Arc<Mutex<StagedZipArchiveState>>,
}

impl StagedZipArchiveStream {
    fn new(prepared: PreparedZipArchive) -> Self {
        Self {
            state: Arc::new(Mutex::new(StagedZipArchiveState {
                archive: Some(prepared),
                last_polled: Instant::now(),
                finished: false,
            })),
        }
    }

    fn spawn_idle_release(&self, idle_timeout: std::time::Duration) {
        let state = Arc::downgrade(&self.state);
        tokio::spawn(async move {
            loop {
                let sleep_for = {
                    let Some(state) = state.upgrade() else {
                        return;
                    };
                    let mut released = None;
                    let next_sleep = {
                        let mut guard = state.lock().unwrap_or_else(|err| err.into_inner());
                        if guard.archive.is_none() {
                            return;
                        }
                        let idle = guard.last_polled.elapsed();
                        if idle >= idle_timeout {
                            released = guard.archive.take();
                            None
                        } else {
                            Some(idle_timeout.saturating_sub(idle))
                        }
                    };
                    drop(released);
                    match next_sleep {
                        Some(duration) => duration,
                        None => return,
                    }
                };
                tokio::time::sleep(sleep_for).await;
            }
        });
    }

    #[cfg(test)]
    fn released(&self) -> bool {
        self.state.lock().unwrap_or_else(|err| err.into_inner()).archive.is_none()
    }
}

impl AsyncRead for StagedZipArchiveStream {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let had_capacity = buf.remaining() > 0;
        let mut released = None;
        let result = {
            let mut guard = this.state.lock().unwrap_or_else(|err| err.into_inner());
            guard.last_polled = Instant::now();
            if guard.finished {
                Poll::Ready(Ok(()))
            } else if let Some(prepared) = guard.archive.as_mut() {
                let before = buf.filled().len();
                let poll = Pin::new(prepared).poll_read(cx, buf);
                if let Poll::Ready(Ok(())) = &poll
                    && had_capacity
                    && buf.filled().len() == before
                {
                    guard.finished = true;
                    released = guard.archive.take();
                }
                poll
            } else {
                Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "ZIP download was released after the client stopped reading it",
                )))
            }
        };
        drop(released);
        result
    }
}

/// Bounds total bytes written to a staged ZIP temp file; any write that would
/// cross the remaining budget is rejected before touching the underlying writer.
struct BoundedZipWriter<W> {
    inner: W,
    remaining: u64,
    exceeded: bool,
}

impl<W: AsyncWrite + Unpin> BoundedZipWriter<W> {
    fn new(inner: W, limit: u64) -> Self {
        Self {
            inner,
            remaining: limit,
            exceeded: false,
        }
    }

    fn exceeded(&self) -> bool {
        self.exceeded
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for BoundedZipWriter<W> {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let len = u64::try_from(buf.len()).unwrap_or(u64::MAX);
        if len > this.remaining {
            this.exceeded = true;
            return Poll::Ready(Err(io::Error::other("ZIP archive exceeds the maximum staged size")));
        }
        let written = ready!(Pin::new(&mut this.inner).poll_write(cx, buf))?;
        this.remaining = this.remaining.saturating_sub(written as u64);
        Poll::Ready(Ok(written))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

impl From<&ReqInfo> for ObjectZipDownloadReqInfoSnapshot {
    fn from(req_info: &ReqInfo) -> Self {
        let mut cred = req_info.cred.clone();
        let session_present = req_info
            .keystone_session_present
            .unwrap_or_else(|| cred.as_ref().is_some_and(|cred| !cred.session_token.is_empty()));
        if let Some(cred) = cred.as_mut() {
            cred.secret_key.clear();
            cred.session_token.clear();
        }

        Self {
            session_present,
            cred,
            is_owner: req_info.is_owner,
            bucket: req_info.bucket.clone(),
            object: req_info.object.clone(),
            version_id: req_info.version_id.clone(),
        }
    }
}

impl From<ObjectZipDownloadReqInfoSnapshot> for ReqInfo {
    fn from(snapshot: ObjectZipDownloadReqInfoSnapshot) -> Self {
        Self {
            cred: snapshot.cred,
            is_owner: snapshot.is_owner,
            keystone_session_present: Some(snapshot.session_present),
            bucket: snapshot.bucket,
            object: snapshot.object,
            version_id: snapshot.version_id,
            replication_request_authorized: false,
            region: current_region(),
            request_context: None,
            suppress_denial_log: false,
            suppress_denial_audit: false,
        }
    }
}

impl From<&ObjectZipDownloadAuthContext> for ObjectZipDownloadAuthContextSnapshot {
    fn from(context: &ObjectZipDownloadAuthContext) -> Self {
        Self {
            headers: context
                .headers
                .iter()
                .filter_map(|(name, value)| {
                    value
                        .to_str()
                        .ok()
                        .map(|value| (name.as_str().to_string(), value.to_string()))
                })
                .collect(),
            remote_addr: context.remote_addr.map(|addr| addr.0),
            client_info: context.client_info.as_ref().map(ClientInfoSnapshot::from),
        }
    }
}

impl TryFrom<ObjectZipDownloadAuthContextSnapshot> for ObjectZipDownloadAuthContext {
    type Error = rustfs_s3_types::S3Error;

    fn try_from(snapshot: ObjectZipDownloadAuthContextSnapshot) -> S3Result<Self> {
        let mut headers = HeaderMap::new();
        for (name, value) in snapshot.headers {
            let name = http::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| s3_error!(AccessDenied, "invalid or expired download token"))?;
            let value =
                HeaderValue::from_str(&value).map_err(|_| s3_error!(AccessDenied, "invalid or expired download token"))?;
            headers.append(name, value);
        }

        Ok(Self {
            headers,
            remote_addr: snapshot.remote_addr.map(RemoteAddr),
            client_info: snapshot.client_info.map(ClientInfo::from),
        })
    }
}

impl From<&ClientInfo> for ClientInfoSnapshot {
    fn from(client_info: &ClientInfo) -> Self {
        Self {
            real_ip: client_info.real_ip,
            forwarded_host: client_info.forwarded_host.clone(),
            forwarded_proto: client_info.forwarded_proto.clone(),
            is_from_trusted_proxy: client_info.is_from_trusted_proxy,
            proxy_ip: client_info.proxy_ip,
            proxy_hops: client_info.proxy_hops,
            validation_mode: client_info.validation_mode,
            warnings: client_info.warnings.clone(),
        }
    }
}

impl From<ClientInfoSnapshot> for ClientInfo {
    fn from(snapshot: ClientInfoSnapshot) -> Self {
        Self {
            real_ip: snapshot.real_ip,
            forwarded_host: snapshot.forwarded_host,
            forwarded_proto: snapshot.forwarded_proto,
            is_from_trusted_proxy: snapshot.is_from_trusted_proxy,
            proxy_ip: snapshot.proxy_ip,
            proxy_hops: snapshot.proxy_hops,
            validation_mode: snapshot.validation_mode,
            warnings: snapshot.warnings,
        }
    }
}

fn current_download_token_credentials() -> S3Result<Credentials> {
    current_action_credentials().ok_or_else(|| s3_error!(InternalError, "global action credentials are not initialized"))
}

fn download_token_encryption_key(credentials: &Credentials) -> S3Result<[u8; 32]> {
    if credentials.secret_key.is_empty() {
        return Err(s3_error!(InternalError, "global action credentials are not initialized"));
    }
    let mut hasher = Sha256::new();
    hasher.update(b"rustfs-object-zip-download-token-v2");
    hasher.update(credentials.secret_key.as_bytes());
    Ok(hasher.finalize().into())
}

fn encode_download_token(payload: &ObjectZipDownloadTokenPayload, credentials: &Credentials) -> S3Result<String> {
    let payload_json =
        serde_json::to_vec(payload).map_err(|e| s3_error!(InternalError, "failed to serialize download token: {}", e))?;
    let key = download_token_encryption_key(credentials)?;
    let cipher = Aes256Gcm::new(&Key::<Aes256Gcm>::from(key));
    let mut nonce_bytes = [0_u8; 12];
    rand::rng().fill(&mut nonce_bytes);
    let nonce = Nonce::from(nonce_bytes);
    let ciphertext = cipher
        .encrypt(&nonce, payload_json.as_slice())
        .map_err(|_| s3_error!(InternalError, "failed to encrypt download token"))?;
    Ok(format!(
        "{ZIP_TOKEN_PREFIX}{}.{}",
        base64_encode_url_safe_no_pad(&nonce_bytes),
        base64_encode_url_safe_no_pad(&ciphertext)
    ))
}

fn decode_download_token(token: &str, credentials: &Credentials) -> S3Result<ObjectZipDownloadTokenPayload> {
    let Some((nonce_part, ciphertext_part)) = token.strip_prefix(ZIP_TOKEN_PREFIX).and_then(|value| value.split_once('.')) else {
        return Err(s3_error!(AccessDenied, "invalid or expired download token"));
    };
    if ciphertext_part.contains('.') {
        return Err(s3_error!(AccessDenied, "invalid or expired download token"));
    }

    let nonce = base64_decode_url_safe_no_pad(nonce_part.as_bytes())
        .map_err(|_| s3_error!(AccessDenied, "invalid or expired download token"))?;
    let ciphertext = base64_decode_url_safe_no_pad(ciphertext_part.as_bytes())
        .map_err(|_| s3_error!(AccessDenied, "invalid or expired download token"))?;
    let nonce: [u8; 12] = nonce
        .as_slice()
        .try_into()
        .map_err(|_| s3_error!(AccessDenied, "invalid or expired download token"))?;
    let key = download_token_encryption_key(credentials)?;
    let cipher = Aes256Gcm::new(&Key::<Aes256Gcm>::from(key));
    let payload = cipher
        .decrypt(&Nonce::from(nonce), ciphertext.as_slice())
        .map_err(|_| s3_error!(AccessDenied, "invalid or expired download token"))?;

    serde_json::from_slice(&payload).map_err(|_| s3_error!(AccessDenied, "invalid or expired download token"))
}

fn create_download_token(
    record: ObjectZipDownloadToken,
    now: OffsetDateTime,
    credentials: &Credentials,
) -> S3Result<CreatedObjectZipDownloadToken> {
    let id = record.id;
    let expires_at = now + OBJECT_ZIP_DOWNLOAD_TOKEN_TTL;
    let payload = ObjectZipDownloadTokenPayload {
        id: id.clone(),
        principal: record.principal,
        req_info: ObjectZipDownloadReqInfoSnapshot::from(&record.req_info),
        auth_context: ObjectZipDownloadAuthContextSnapshot::from(&record.auth_context),
        bucket_incarnation: record.bucket_incarnation,
        request: match (record.identity_generation, record.selection) {
            (Some(generation), selection) => TicketRequest::IdentityBound {
                generation,
                download: record.request,
                selection,
            },
            (None, Some(selection)) => TicketRequest::Bound {
                request: record.request,
                selection,
            },
            (None, None) => TicketRequest::Legacy(record.request),
        },
        expires_at_unix: expires_at.unix_timestamp(),
    };
    let token = encode_download_token(&payload, credentials)?;

    Ok(CreatedObjectZipDownloadToken { id, token, expires_at })
}

fn validate_download_token(
    id: &str,
    token: &str,
    now: OffsetDateTime,
    credentials: &Credentials,
) -> S3Result<ObjectZipDownloadToken> {
    let payload = decode_download_token(token, credentials)?;
    if payload.id != id {
        return Err(s3_error!(AccessDenied, "invalid or expired download token"));
    }
    let expires_at = OffsetDateTime::from_unix_timestamp(payload.expires_at_unix)
        .map_err(|_| s3_error!(AccessDenied, "invalid or expired download token"))?;
    if expires_at <= now
        || payload
            .req_info
            .cred
            .as_ref()
            .and_then(|cred| cred.expiration)
            .is_some_and(|expiration| expiration <= now)
    {
        return Err(s3_error!(AccessDenied, "invalid or expired download token"));
    }

    let (request, selection, identity_generation) = match payload.request {
        TicketRequest::IdentityBound {
            generation,
            download,
            selection,
        } => (download, selection, Some(generation)),
        TicketRequest::Legacy(request) => (request, None, None),
        TicketRequest::Bound { request, selection } => (request, Some(selection), None),
    };
    Ok(ObjectZipDownloadToken {
        id: payload.id,
        principal: payload.principal,
        identity_generation,
        req_info: payload.req_info.into(),
        auth_context: payload.auth_context.try_into()?,
        bucket_incarnation: payload.bucket_incarnation,
        request,
        selection,
    })
}

fn format_expires_at(value: OffsetDateTime) -> S3Result<String> {
    value
        .format(&Rfc3339)
        .map_err(|e| s3_error!(InternalError, "failed to format token expiration: {}", e))
}

fn build_download_url(req: &AdminRequest, id: &str, token: &str) -> String {
    build_download_url_under(req.console_api_prefix(), id, token)
}

// The browser follows this URL directly. Only Console-listener requests carry the external API
// prefix; the S3 listener serves the same route unprefixed.
fn build_download_url_under(api_prefix: &str, id: &str, token: &str) -> String {
    format!("{api_prefix}{ADMIN_PREFIX}{ADMIN_OBJECT_ZIP_DOWNLOADS_PATH}/{id}.zip?token={token}")
}

fn authenticate_object_zip_download_request(req: &mut AdminRequest) -> BoxFuture<'_, S3Result<()>> {
    Box::pin(async move {
        let Some(input_cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), input_cred.access_key()).await?;

        let request_context = req.request_context().cloned();
        req.install_req_info(ReqInfo {
            cred: Some(cred),
            is_owner: owner,
            region: current_region(),
            request_context,
            ..Default::default()
        });

        license_check().map_err(|er| match er.kind() {
            std::io::ErrorKind::PermissionDenied => s3_error!(AccessDenied, "{er}"),
            _ => {
                tracing::error!("license check failed due to unexpected error: {er}");
                s3_error!(InternalError, "License validation failed")
            }
        })?;

        Ok(())
    })
}

fn authenticated_zip_download_principal(req: &AdminRequest) -> S3Result<String> {
    let req_info = req
        .req_info()
        .ok_or_else(|| s3_error!(AccessDenied, "authentication required"))?;
    let credentials = req_info
        .cred
        .clone()
        .ok_or_else(|| s3_error!(AccessDenied, "authentication required"))?;

    Ok(credentials.access_key)
}

fn authenticated_zip_download_req_info(req: &AdminRequest) -> S3Result<ReqInfo> {
    req.req_info()
        .cloned()
        .ok_or_else(|| s3_error!(AccessDenied, "authentication required"))
}

// The browser presents a ticket without a new signature. Recheck the identity
// separately from current object permissions, even when the name is unchanged.
async fn download_identity_generation(req: &AdminRequest, info: &ReqInfo) -> S3Result<Option<[u8; 16]>> {
    let cred = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
    if (info.is_owner && !cred.is_service_account() && !info.keystone_session_present.unwrap_or(!cred.session_token.is_empty()))
        || cred.access_key.starts_with("keystone:")
    {
        return Ok(None);
    }
    let app =
        crate::admin::runtime_sources::app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let iam = app.iam().handle();
    let generation = if cred.is_service_account() {
        let root =
            crate::admin::auth::action_credentials_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        iam.service_account_version(&cred.access_key, &root)
            .await
            .map_err(|_| s3_error!(AccessDenied))?
            .filter(|v| {
                v.summary.enabled
                    && v.summary.parent_user == cred.parent_user
                    && v.summary.expiration.is_none_or(|exp| exp > OffsetDateTime::now_utc())
            })
            .and_then(|v| v.generation)
    } else if info.keystone_session_present.unwrap_or(!cred.session_token.is_empty()) {
        // Session tokens are deliberately absent from the encrypted snapshot.
        // check_key also validates the issuing parent's current STS generation.
        let root =
            crate::admin::auth::action_credentials_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let (user, valid) = rustfs_iam::sys::with_scoped_root_credentials(Some(root), iam.check_key(&cred.access_key))
            .await
            .map_err(|_| s3_error!(AccessDenied))?;
        let current = user.filter(|_| valid).ok_or_else(|| s3_error!(AccessDenied))?.credentials;
        if !current.is_temp()
            || current.is_service_account()
            || current.parent_user != cred.parent_user
            || current.expiration != cred.expiration
        {
            return Err(s3_error!(AccessDenied));
        }
        return Ok(None);
    } else {
        let (status, generation) = iam
            .user_status_with_revision(&cred.access_key)
            .await
            .map_err(|_| s3_error!(AccessDenied))?;
        if status != rustfs_madmin::AccountStatus::Enabled {
            return Err(s3_error!(AccessDenied));
        }
        generation
    };
    generation.map(Some).ok_or_else(|| s3_error!(AccessDenied))
}

fn authenticated_zip_download_auth_context(req: &AdminRequest) -> ObjectZipDownloadAuthContext {
    ObjectZipDownloadAuthContext {
        headers: req.headers().clone(),
        remote_addr: req.remote_addr().map(RemoteAddr),
        client_info: req.client_info().cloned(),
    }
}

fn authorize_object_zip_download_scope<'a>(
    req: &'a mut AdminRequest,
    request: &'a CreateObjectZipDownloadRequest,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        for prefix in listing_prefixes(request) {
            authorize_object_zip_download_list_prefix(req, &request.bucket, prefix).await?;
        }

        for object in &request.objects {
            authorize_object_zip_download_s3_action(req, &request.bucket, Some(object), S3Action::GetObjectAction).await?;
        }

        Ok(())
    })
}

fn authorize_object_zip_download_list_prefix<'a>(
    req: &'a mut AdminRequest,
    bucket: &'a str,
    prefix: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let original_uri = req.uri().clone();
        *req.envelope_mut().uri_mut() = uri_with_prefix_query(&original_uri, prefix)?;
        let result = authorize_object_zip_download_s3_action(req, bucket, None, S3Action::ListBucketAction).await;
        *req.envelope_mut().uri_mut() = original_uri;
        result
    })
}

fn authorize_object_zip_download_s3_action<'a>(
    req: &'a mut AdminRequest,
    bucket: &'a str,
    object: Option<&'a str>,
    action: S3Action,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        if let Some(req_info) = req.req_info_mut() {
            req_info.bucket = Some(bucket.to_string());
            req_info.object = object.map(str::to_string);
            req_info.version_id = None;
        }

        let mut extensions = http::Extensions::new();
        extensions.insert(req.remote_addr().map(RemoteAddr));
        if let Some(client_info) = req.client_info() {
            extensions.insert(client_info.clone());
        }
        if let Some(server_context) = req.envelope().server_context() {
            extensions.insert(server_context.clone());
        }
        if let Some(req_info) = req.req_info() {
            extensions.insert(req_info.clone());
        }
        let mut authorization = RequestEnvelope::from_parts(
            RequestHead {
                method: req.method().clone(),
                uri: req.uri().clone(),
                headers: req.headers().clone(),
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        );
        authorize_owned_request(&mut authorization, Action::S3Action(action), None).await
    })
}

/// Builds the owned authorization request used when a download token is redeemed.
fn token_authorization_request(
    method: Method,
    uri: Uri,
    auth_context: &ObjectZipDownloadAuthContext,
    server_context: Option<Arc<ServerContextSlot>>,
    req_info: Option<ReqInfo>,
) -> RequestEnvelope {
    let mut extensions = http::Extensions::new();
    extensions.insert(auth_context.remote_addr);
    if let Some(client_info) = auth_context.client_info.clone() {
        extensions.insert(client_info);
    }
    if let Some(server_context) = server_context {
        extensions.insert(server_context);
    }
    if let Some(req_info) = req_info {
        extensions.insert(req_info);
    }
    RequestEnvelope::from_parts(
        RequestHead {
            method,
            uri,
            headers: auth_context.headers.clone(),
            credentials: None,
            region: None,
            service: None,
        },
        extensions,
    )
}

fn uri_with_prefix_query(uri: &Uri, prefix: &str) -> S3Result<Uri> {
    let existing_pairs: Vec<(String, String)> = uri
        .query()
        .map(|query| {
            form_urlencoded::parse(query.as_bytes())
                .map(|(k, v)| (k.into_owned(), v.into_owned()))
                .collect()
        })
        .unwrap_or_default();
    let mut query = form_urlencoded::Serializer::new(String::new());
    for (key, value) in existing_pairs {
        if key != "prefix" {
            query.append_pair(&key, &value);
        }
    }
    query.append_pair("prefix", prefix);
    let path_and_query = format!("{}?{}", uri.path(), query.finish());
    let mut parts = uri.clone().into_parts();
    parts.path_and_query = Some(
        path_and_query
            .parse()
            .map_err(|e| s3_error!(InvalidRequest, "invalid prefix authorization URI: {}", e))?,
    );
    Uri::from_parts(parts).map_err(|e| s3_error!(InvalidRequest, "invalid prefix authorization URI: {}", e))
}

fn build_json_response(status: StatusCode, body: &impl Serialize, request_id: Option<&HeaderValue>) -> S3Result<AdminResponse> {
    let data = serde_json::to_vec(body).map_err(|e| s3_error!(InternalError, "failed to serialize response: {}", e))?;
    let mut header = HeaderMap::new();
    header.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    if let Some(value) = request_id {
        header.insert("x-request-id", value.clone());
    }
    Ok(AdminResponse::with_headers(status, Body::from(data), header))
}

fn query_value_exact(uri: &Uri, key: &str) -> Option<String> {
    uri.query().and_then(|query| {
        form_urlencoded::parse(query.as_bytes())
            .find_map(|(name, value)| if name == key { Some(value.into_owned()) } else { None })
    })
}

pub struct CreateObjectZipDownloadHandler {}

#[async_trait::async_trait]
impl Operation for CreateObjectZipDownloadHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authenticate_object_zip_download_request(&mut req).await?;
        let identity_generation =
            download_identity_generation(&req, req.req_info().ok_or_else(|| s3_error!(AccessDenied))?).await?;

        let body = req
            .take_body()
            .store_all_limited(MAX_ADMIN_REQUEST_BODY_SIZE)
            .await
            .map_err(|e| s3_error!(InvalidRequest, "failed to read request body: {}", e))?;
        let request: CreateObjectZipDownloadRequest =
            serde_json::from_slice(&body).map_err(|e| s3_error!(InvalidRequest, "invalid JSON: {}", e))?;
        request.validate()?;
        // Bind the bucket before evaluating its policy without revealing its
        // existence through an error until scope authorization has succeeded.
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let snapshot = read_scoped_listing_snapshot(&store, &request.bucket, false).await;
        authorize_object_zip_download_scope(&mut req, &request).await?;
        let bucket_incarnation = snapshot.map_err(storage_error_to_s3)?.bucket_incarnation;
        let record = ObjectZipDownloadToken {
            id: Uuid::new_v4().to_string(),
            principal: authenticated_zip_download_principal(&req)?,
            identity_generation,
            req_info: authenticated_zip_download_req_info(&req)?,
            auth_context: authenticated_zip_download_auth_context(&req),
            bucket_incarnation,
            request,
            selection: None,
        };
        let created = create_download_token(record, OffsetDateTime::now_utc(), &current_download_token_credentials()?)?;

        build_json_response(
            StatusCode::OK,
            &CreateObjectZipDownloadResponse {
                download_url: build_download_url(&req, &created.id, &created.token),
                expires_at: Some(format_expires_at(created.expires_at)?),
            },
            req.headers().get("x-request-id"),
        )
    }
}

pub struct DownloadObjectZipHandler {}

#[async_trait::async_trait]
impl Operation for DownloadObjectZipHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let id = params.get("id").unwrap_or("");
        let token = query_value_exact(req.uri(), "token").unwrap_or_default();
        if id.is_empty() || token.is_empty() {
            return Err(s3_error!(AccessDenied, "invalid or expired download token"));
        }

        let credentials = current_download_token_credentials()?;
        let record = validate_download_token(id, &token, OffsetDateTime::now_utc(), &credentials)?;
        if download_identity_generation(&req, &record.req_info).await? != record.identity_generation {
            return Err(s3_error!(AccessDenied));
        }
        zip_response(record).await
    }
}

async fn zip_response(record: ObjectZipDownloadToken) -> S3Result<AdminResponse> {
    let prepared = prepare_zip_download_archive(&record).await?;
    let body = build_zip_stream_body(prepared);

    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/zip"));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_str(&format!(
            "attachment; filename=\"{}\"",
            sanitize_content_disposition_filename(record.request.filename.as_deref().unwrap_or("download.zip"))
        ))
        .map_err(|e| s3_error!(InternalError, "invalid download filename: {}", e))?,
    );

    Ok(AdminResponse::with_headers(StatusCode::OK, body, headers))
}

fn sanitize_content_disposition_filename(filename: &str) -> String {
    let cleaned = filename
        .chars()
        .map(|ch| match ch {
            '"' | '\\' | '\r' | '\n' => '_',
            ch if ch.is_control() => '_',
            ch => ch,
        })
        .collect::<String>();
    if cleaned.trim().is_empty() {
        "download.zip".to_string()
    } else {
        cleaned
    }
}

fn zip_entry_name(base_prefix: Option<&str>, key: &str) -> S3Result<String> {
    let relative = base_prefix
        .filter(|base| !base.is_empty() && key.starts_with(*base))
        .map(|base| &key[base.len()..])
        .unwrap_or(key);
    let entry_name = relative.trim_start_matches('/').to_string();
    validate_zip_entry_name(&entry_name)?;
    Ok(entry_name)
}

fn validate_zip_entry_name(entry_name: &str) -> S3Result<()> {
    if entry_name.is_empty() {
        return Err(s3_error!(InvalidRequest, "zip entry name must not be empty"));
    }
    if entry_name.starts_with('/') || entry_name.contains('\\') || entry_name.split('/').any(|part| part == "..") {
        return Err(s3_error!(InvalidRequest, "zip entry name must be relative"));
    }
    Ok(())
}

fn preflight_zip_items<'a>(
    request: &'a CreateObjectZipDownloadRequest,
    read_principal: &'a SseKmsPrincipal,
    items: &'a [ZipDownloadItem],
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let store = current_object_store_handle().ok_or_else(|| s3_error!(InternalError, "object store not initialized"))?;
        let mut total_bytes: u64 = 0;
        for item in items {
            let info = store
                .get_object_info(&request.bucket, &item.key, &ObjectOptions::default())
                .await
                .map_err(storage_error_to_s3)?;
            // `s3:GetObject` on the item does not cover `kms:Decrypt` on its SSE-KMS
            // key. Enforce the key policy here before building any archive so a
            // denied key returns AccessDenied like GetObject.
            authorize_sse_kms_object_read(Some(read_principal), &info.user_defined).await?;
            total_bytes = total_bytes.saturating_add(u64::try_from(info.size).unwrap_or(0));
            if total_bytes > OBJECT_ZIP_DOWNLOAD_MAX_ARCHIVE_BYTES {
                return Err(s3_error!(
                    InvalidRequest,
                    "ZIP download exceeds the maximum archive size of {} bytes",
                    OBJECT_ZIP_DOWNLOAD_MAX_ARCHIVE_BYTES
                ));
            }
        }
        Ok(())
    })
}

fn storage_error_to_s3(err: crate::admin::storage_api::error::Error) -> rustfs_s3_types::S3Error {
    ApiError::from(err).into()
}

async fn verify_zip_download_bucket(record: &ObjectZipDownloadToken) -> S3Result<()> {
    let store = current_object_store_handle().ok_or_else(|| s3_error!(InternalError, "object store not initialized"))?;
    let snapshot = read_scoped_listing_snapshot(&store, &record.request.bucket, false)
        .await
        .map_err(storage_error_to_s3)?;
    if snapshot.bucket_incarnation != record.bucket_incarnation {
        return Err(s3_error!(AccessDenied, "invalid or expired download token"));
    }
    Ok(())
}

fn validate_zip_download_request(record: &ObjectZipDownloadToken) -> BoxFuture<'_, S3Result<()>> {
    Box::pin(async move {
        check_valid_bucket_name_strict(&record.request.bucket)
            .map_err(|_| s3_error!(InvalidBucketName, "The specified bucket is not valid."))?;
        let store = current_object_store_handle().ok_or_else(|| s3_error!(InternalError, "object store not initialized"))?;
        store
            .get_bucket_info(&record.request.bucket, &BucketOptions::default())
            .await
            .map_err(storage_error_to_s3)?;

        verify_zip_download_bucket(record).await?;
        for prefix in listing_prefixes(&record.request) {
            authorize_zip_listing_prefix_for_download(record, prefix).await?;
        }
        validate_zip_download_items(record, &collect_explicit_zip_items(&record.request)?).await?;
        Ok(())
    })
}

fn validate_zip_download_items<'a>(
    record: &'a ObjectZipDownloadToken,
    items: &'a [ZipDownloadItem],
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        authorize_zip_items_for_download(record, items).await?;
        let read_principal = zip_download_sse_kms_principal(record)?;
        preflight_zip_items(&record.request, &read_principal, items).await
    })
}

fn listing_prefixes(request: &CreateObjectZipDownloadRequest) -> Vec<&str> {
    if request.objects.is_empty()
        && request.prefixes.is_empty()
        && let Some(prefix) = request.prefix.as_deref().filter(|prefix| !prefix.is_empty())
    {
        return vec![prefix];
    }

    request.prefixes.iter().map(String::as_str).collect()
}

/// Rebuild the owned request envelope a download token stands for so every
/// download-time authorization check evaluates the same caller and context.
fn zip_download_authorization_request(record: &ObjectZipDownloadToken, object: Option<&str>) -> S3Result<RequestEnvelope> {
    let path = if record.selection.is_some() {
        "/media/v5/objectZipDownloads"
    } else {
        ADMIN_OBJECT_ZIP_DOWNLOADS_PATH
    };
    let uri = format!("{ADMIN_PREFIX}{path}/{}.zip", record.id)
        .parse()
        .map_err(|e| s3_error!(InternalError, "failed to build download authorization URI: {}", e))?;
    let mut req_info = record.req_info.clone();
    req_info.bucket = Some(record.request.bucket.clone());
    req_info.object = object.map(str::to_string);
    req_info.version_id = None;
    Ok(token_authorization_request(Method::GET, uri, &record.auth_context, None, Some(req_info)))
}

/// The caller identity under which SSE-KMS reads for this download are authorized.
///
/// The object layer unwraps data keys without a request identity, and the SSE
/// layer treats a `None` principal as a trusted internal caller. Download tokens
/// always represent an authenticated external caller, so this fails closed with
/// `AccessDenied` whenever credentials or the derived principal are absent.
fn zip_download_sse_kms_principal(record: &ObjectZipDownloadToken) -> S3Result<SseKmsPrincipal> {
    if record.req_info.cred.is_none() {
        return Err(s3_error!(AccessDenied, "authentication required"));
    }
    let req = zip_download_authorization_request(record, None)?;
    SseKmsPrincipal::from_request(&req).ok_or_else(|| s3_error!(AccessDenied, "authentication required"))
}

fn authorize_zip_items_for_download<'a>(
    record: &'a ObjectZipDownloadToken,
    items: &'a [ZipDownloadItem],
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        for item in items {
            let mut req = zip_download_authorization_request(record, Some(&item.key))?;
            authorize_owned_request(&mut req, Action::S3Action(S3Action::GetObjectAction), None).await?;
        }
        Ok(())
    })
}

fn authorize_zip_listing_prefix_for_download<'a>(
    record: &'a ObjectZipDownloadToken,
    prefix: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let mut req = zip_download_authorization_request(record, None)?;
        let original_uri = req.uri().clone();
        *req.uri_mut() = uri_with_prefix_query(&original_uri, prefix)?;
        authorize_owned_request(&mut req, Action::S3Action(S3Action::ListBucketAction), None).await
    })
}

fn collect_explicit_zip_items(request: &CreateObjectZipDownloadRequest) -> S3Result<Vec<ZipDownloadItem>> {
    let mut items = Vec::new();
    let mut seen = HashSet::new();
    for key in &request.objects {
        push_zip_item(request, &mut seen, &mut items, key.clone())?;
    }
    Ok(items)
}

fn push_zip_item(
    request: &CreateObjectZipDownloadRequest,
    seen: &mut HashSet<String>,
    items: &mut Vec<ZipDownloadItem>,
    key: String,
) -> S3Result<()> {
    if seen.insert(key.clone()) {
        items.push(ZipDownloadItem {
            entry_name: zip_entry_name(request.prefix.as_deref(), &key)?,
            key,
        });
    }
    Ok(())
}

fn explicit_zip_item_keys(items: &[ZipDownloadItem]) -> HashSet<String> {
    items.iter().map(|item| item.key.clone()).collect()
}

fn normalized_listing_prefixes(request: &CreateObjectZipDownloadRequest) -> Vec<String> {
    let mut prefixes: Vec<String> = listing_prefixes(request).into_iter().map(str::to_string).collect();
    prefixes.sort();
    prefixes.dedup();

    let mut normalized = Vec::new();
    for prefix in prefixes {
        if normalized.iter().any(|existing: &String| prefix.starts_with(existing)) {
            continue;
        }
        normalized.push(prefix);
    }
    normalized
}

fn build_zip_stream_body(prepared: PreparedZipArchive) -> Body {
    let staged = StagedZipArchiveStream::new(prepared);
    staged.spawn_idle_release(OBJECT_ZIP_DOWNLOAD_IDLE_TIMEOUT);
    let stream = ReaderStream::with_capacity(staged, ZIP_STREAM_BUFFER_SIZE);
    Body::from_stream(stream)
}

fn acquire_object_zip_download_permit(principal: &str) -> S3Result<ZipDownloadPermit> {
    OBJECT_ZIP_DOWNLOAD_ADMISSION.try_acquire(principal)
}

enum ZipArchiveError {
    S3(S3Error),
    Io(io::Error),
}

impl From<io::Error> for ZipArchiveError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<S3Error> for ZipArchiveError {
    fn from(err: S3Error) -> Self {
        Self::S3(err)
    }
}

impl From<ApiError> for ZipArchiveError {
    fn from(err: ApiError) -> Self {
        Self::S3(err.into())
    }
}

fn prepare_zip_download_archive(record: &ObjectZipDownloadToken) -> BoxFuture<'_, S3Result<PreparedZipArchive>> {
    Box::pin(async move {
        if record.selection.is_none() {
            validate_zip_download_request(record).await?;
        }
        let permit = acquire_object_zip_download_permit(&record.principal)?;

        let temp_file =
            tempfile::tempfile().map_err(|err| s3_error!(InternalError, "failed to create ZIP temp file: {}", err))?;
        let std_file = temp_file;
        let mut file = File::from_std(std_file);

        let mut writer = BoundedZipWriter::new(&mut file, OBJECT_ZIP_DOWNLOAD_MAX_ARCHIVE_BYTES);
        generate_zip_archive(record, &mut writer).await.map_err(|err| {
            if writer.exceeded() {
                s3_error!(
                    InvalidRequest,
                    "ZIP download exceeds the maximum archive size of {} bytes",
                    OBJECT_ZIP_DOWNLOAD_MAX_ARCHIVE_BYTES
                )
            } else {
                match err {
                    ZipArchiveError::S3(s3_err) => s3_err,
                    ZipArchiveError::Io(io_err) => s3_error!(InternalError, "failed to prepare ZIP download: {}", io_err),
                }
            }
        })?;
        // A delete/recreate while staging must not release a mixed archive.
        verify_zip_download_bucket(record).await?;
        file.seek(std::io::SeekFrom::Start(0))
            .await
            .map_err(|err| s3_error!(InternalError, "failed to rewind ZIP temp file: {}", err))?;

        Ok(PreparedZipArchive { file, _permit: permit })
    })
}

fn generate_zip_archive<'a, W>(record: &'a ObjectZipDownloadToken, writer: W) -> BoxFuture<'a, Result<(), ZipArchiveError>>
where
    W: AsyncWrite + Unpin + Send + 'a,
{
    Box::pin(async move {
        let mut zip = ZipFileWriter::with_tokio(writer).force_zip64();
        let store = current_object_store_handle().ok_or_else(|| io::Error::other("object store not initialized"))?;
        let read_principal = zip_download_sse_kms_principal(record)?;

        if let Some(selection) = &record.selection {
            let items = v5::redeem(record, selection, &store).await?;
            for entry in &items {
                write_zip_item(&mut zip, &record.request.bucket, &read_principal, &entry.item, Some(entry)).await?;
            }
            zip.close().await.map_err(io::Error::other)?;
            return Ok(());
        }
        let explicit_items = collect_explicit_zip_items(&record.request)?;
        let explicit_keys = explicit_zip_item_keys(&explicit_items);
        write_zip_items(&mut zip, &record.request.bucket, &read_principal, &explicit_items).await?;

        for prefix in normalized_listing_prefixes(&record.request) {
            authorize_zip_listing_prefix_for_download(record, &prefix).await?;
            let mut continuation_token = None;
            loop {
                let listed = store
                    .clone()
                    .list_objects_v2(
                        &record.request.bucket,
                        prefix.as_str(),
                        continuation_token.clone(),
                        None,
                        ZIP_LIST_MAX_KEYS,
                        false,
                        None,
                        false,
                    )
                    .await
                    .map_err(|err| io::Error::other(format!("failed to list prefix `{prefix}` for ZIP stream: {err}")))?;

                let mut page_items = Vec::new();
                for object in listed.objects {
                    if object.name == prefix && object.size == 0 {
                        continue;
                    }
                    if explicit_keys.contains(&object.name) {
                        continue;
                    }
                    page_items.push(ZipDownloadItem {
                        entry_name: zip_entry_name(record.request.prefix.as_deref(), &object.name)?,
                        key: object.name,
                    });
                }
                validate_zip_download_items(record, &page_items).await?;
                write_zip_items(&mut zip, &record.request.bucket, &read_principal, &page_items).await?;

                if !listed.is_truncated {
                    break;
                }
                continuation_token = listed.next_continuation_token;
                if continuation_token.is_none() {
                    break;
                }
            }
        }

        zip.close()
            .await
            .map(|_| ())
            .map_err(|err| ZipArchiveError::Io(io::Error::other(format!("failed to finish ZIP archive: {err}"))))
    })
}

fn write_zip_items<'a, W>(
    zip: &'a mut async_zip::tokio::write::ZipFileWriter<W>,
    bucket: &'a str,
    read_principal: &'a SseKmsPrincipal,
    items: &'a [ZipDownloadItem],
) -> BoxFuture<'a, Result<(), ZipArchiveError>>
where
    W: tokio::io::AsyncWrite + Unpin + Send,
{
    Box::pin(async move {
        for item in items {
            write_zip_item(zip, bucket, read_principal, item, None)
                .await
                .map_err(|err| match err {
                    ZipArchiveError::S3(s3_err) => ZipArchiveError::S3(s3_err),
                    ZipArchiveError::Io(io_err) => ZipArchiveError::Io(io::Error::other(format!(
                        "failed to write bucket `{}` object `{}` into ZIP entry `{}`: {}",
                        bucket, item.key, item.entry_name, io_err
                    ))),
                })?;
        }
        Ok(())
    })
}

fn write_zip_item<'a, W>(
    zip: &'a mut async_zip::tokio::write::ZipFileWriter<W>,
    bucket: &'a str,
    read_principal: &'a SseKmsPrincipal,
    item: &'a ZipDownloadItem,
    bound: Option<&'a v5::Entry>,
) -> BoxFuture<'a, Result<(), ZipArchiveError>>
where
    W: tokio::io::AsyncWrite + Unpin + Send,
{
    Box::pin(async move {
        let store = current_object_store_handle().ok_or_else(|| io::Error::other("object store not initialized"))?;
        let options = bound.map(v5::Entry::options).unwrap_or_default();
        let mut reader = store
            .get_object_reader(bucket, &item.key, None, HeaderMap::new(), &options)
            .await
            .map_err(|err| io::Error::other(format!("failed to open object reader: {err}")))?;
        // The object layer resolves SSE-KMS read material without a request identity.
        // Re-authorize against the object version actually opened before any bytes
        // are copied into the archive, defending against concurrent replacement.
        if let Some(entry) = bound {
            entry.verify(&reader.object_info)?;
        }
        authorize_sse_kms_object_read(Some(read_principal), &reader.object_info.user_defined).await?;
        let entry = ZipEntryBuilder::new(item.entry_name.clone().into(), Compression::Stored);
        let mut entry_writer = zip
            .write_entry_stream(entry)
            .await
            .map_err(|err| io::Error::other(format!("failed to start ZIP entry: {err}")))?;

        let mut buffer = vec![0_u8; ZIP_OBJECT_BUFFER_SIZE];
        loop {
            let read = reader.read(&mut buffer).await?;
            if read == 0 {
                break;
            }
            entry_writer.write_all(&buffer[..read]).await?;
        }
        entry_writer
            .close()
            .await
            .map_err(|err| ZipArchiveError::Io(io::Error::other(format!("failed to close ZIP entry: {err}"))))
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ZipDownloadItem {
    key: String,
    entry_name: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_s3_types::S3ErrorCode;

    #[tokio::test]
    async fn zip_scope_authorizes_real_iam_and_restores_prefix_query() {
        use crate::admin::operation::test_support::TestRequest;
        use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface};
        use crate::storage::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use rustfs_iam::store::{Store as _, UserType};
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        use rustfs_policy::policy::Policy;

        struct ReadyIam(Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>);
        impl IamInterface for ReadyIam {
            fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
                Arc::clone(&self.0)
            }
            fn is_ready(&self) -> bool {
                true
            }
        }
        struct TestKms;
        impl KmsInterface for TestKms {
            fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                Arc::new(rustfs_kms::KmsServiceManager::new())
            }
        }

        let (_temp_dir, _disk_paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        store
            .make_bucket("photos", &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
            .save_iam_config(
                serde_json::json!({"version": 1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("initialize IAM");
        let access_key = "zip-scope-user";
        iam.create_user(
            access_key,
            &AddOrUpdateUserReq {
                secret_key: "zip-scope-secret-key".to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create user");
        iam.set_policy(
            "zip-scope-policy",
            Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::photos","Condition":{"StringEquals":{"s3:prefix":"allowed/"}}},{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::photos/allowed/*"}]}"#)
                .expect("parse policy"),
        )
        .await
        .expect("store policy");
        iam.policy_db_set(access_key, UserType::Reg, false, "zip-scope-policy")
            .await
            .expect("attach policy");
        let credentials = iam.get_user(access_key).await.expect("load user").credentials;
        let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms)));
        let slot = ServerContextSlot::new();
        assert!(slot.install(context));
        let original_uri = "/rustfs/admin/v3/object-zip-downloads?prefix=old&marker=1";
        let mut request = TestRequest::new(Method::POST, original_uri)
            .extension(slot)
            .extension(ReqInfo {
                cred: Some(credentials),
                ..Default::default()
            })
            .build();

        let mut selection = valid_request();
        selection.prefix = None;
        selection.prefixes = vec!["allowed/".to_owned()];
        selection.objects = vec!["allowed/file".to_owned()];
        authorize_object_zip_download_scope(&mut request, &selection)
            .await
            .expect("allowed prefix and object");
        assert_eq!(request.uri().to_string(), original_uri);

        selection.prefixes = vec!["denied/".to_owned()];
        let err = authorize_object_zip_download_scope(&mut request, &selection)
            .await
            .expect_err("another prefix is denied");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
        assert_eq!(request.uri().to_string(), original_uri);

        selection.prefixes = vec!["allowed/".to_owned()];
        selection.objects = vec!["denied/file".to_owned()];
        let err = authorize_object_zip_download_scope(&mut request, &selection)
            .await
            .expect_err("another object is denied");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
        assert_eq!(request.uri().to_string(), original_uri);
    }

    #[test]
    #[serial_test::serial]
    fn token_redemption_authorizes_each_item_through_real_iam() {
        crate::app::gating_test_env::run_large_stack_test("zip-token-redemption", || async {
            use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
            use crate::storage::storage_api::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};
            use rustfs_iam::store::{Store as _, UserType};
            use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
            use rustfs_policy::policy::Policy;

            struct ReadyIam(Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>);
            impl IamInterface for ReadyIam {
                fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
                    Arc::clone(&self.0)
                }
                fn is_ready(&self) -> bool {
                    true
                }
            }
            struct TestKms;
            impl KmsInterface for TestKms {
                fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                    Arc::new(rustfs_kms::KmsServiceManager::new())
                }
            }

            let previous = crate::runtime_sources::current_app_context();
            let (_temp_dir, _disk_paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            store
                .make_bucket("photos", &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed IAM format");
            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("initialize IAM");
            let access_key = "zip-redeem-user";
            iam.create_user(
                access_key,
                &AddOrUpdateUserReq {
                    secret_key: "zip-redeem-secret-key".to_owned(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create user");
            iam.set_policy(
                "zip-redeem-policy",
                Policy::parse_config(
                    br#"{"Version":"2012-10-17","Statement":[
                        {"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::photos/allowed/*"},
                        {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::photos","Condition":{"StringEquals":{"s3:prefix":"allowed/ + %/"}}}
                    ]}"#,
                )
                .expect("parse policy"),
            )
            .await
            .expect("store policy");
            iam.policy_db_set(access_key, UserType::Reg, false, "zip-redeem-policy")
                .await
                .expect("attach policy");
            let credentials = iam.get_user(access_key).await.expect("load user").credentials;
            // Redemption carries no server context slot, so it resolves the ambient context.
            publish_test_app_context(Arc::new(AppContext::new(
                Arc::clone(&store),
                Arc::new(ReadyIam(Arc::clone(&iam))),
                Arc::new(TestKms),
            )));

            let mut record = zip_redemption_record(access_key, credentials, test_auth_context());
            record.bucket_incarnation = read_scoped_listing_snapshot(&store, "photos", false)
                .await
                .expect("original bucket")
                .bucket_incarnation;

            authorize_zip_items_for_download(&record, &[zip_item("allowed/one"), zip_item("allowed/two")])
                .await
                .expect("every saved item is readable by the token principal");
            let err = authorize_zip_items_for_download(&record, &[zip_item("allowed/one"), zip_item("denied/one")])
                .await
                .expect_err("one unreadable item denies the download");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            let err = authorize_zip_items_for_download(&record, &[zip_item("denied/one")])
                .await
                .expect_err("an unreadable item is denied");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

            record.request.prefixes = vec!["allowed/ + %/".to_owned()];
            validate_zip_download_request(&record)
                .await
                .expect("literal prefix is authorized");
            record.request.prefixes.push("denied/".to_owned());
            let err = validate_zip_download_request(&record)
                .await
                .expect_err("each prefix needs ListBucket");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            record.request.prefixes.pop();
            iam.set_policy(
                "zip-redeem-policy",
                Policy::parse_config(
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::photos/allowed/*"}]}"#,
                )
                .expect("object-only policy"),
            )
            .await
            .expect("revoke only listing access");
            authorize_zip_items_for_download(&record, &[zip_item("allowed/one")])
                .await
                .expect("object access remains");
            let err = validate_zip_download_request(&record)
                .await
                .expect_err("revoking ListBucket invalidates the selection");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

            let err = authorize_zip_listing_prefix_for_download(&record, "allowed/")
                .await
                .expect_err("listing a prefix requires a current ListBucket grant");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

            iam
                .set_policy(
                    "zip-redeem-policy",
                    Policy::parse_config(
                        br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::photos"},{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::photos/allowed/*"}]}"#,
                    )
                    .expect("parse listing policy"),
                )
                .await
                .expect("grant ListBucket");
            authorize_zip_listing_prefix_for_download(&record, "allowed/")
                .await
                .expect("ListBucket allows the listing prefix before revocation");

            iam
                .set_policy(
                    "zip-redeem-policy",
                    Policy::parse_config(
                        br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::photos/allowed/*"}]}"#,
                    )
                    .expect("parse object-only policy"),
                )
                .await
                .expect("revoke ListBucket");
            let err = authorize_zip_listing_prefix_for_download(&record, "allowed/")
                .await
                .expect_err("ListBucket revoked after token creation must deny listing");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

            record.request.prefixes.clear();
            record.request.objects.push("allowed/one".to_owned());
            store
                .delete_bucket("photos", &DeleteBucketOptions::default())
                .await
                .expect("remove original bucket");
            store
                .make_bucket("photos", &MakeBucketOptions::default())
                .await
                .expect("create replacement");
            let err = validate_zip_download_request(&record)
                .await
                .expect_err("an object-only ticket cannot follow a bucket name");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

            if let Some(previous) = previous {
                publish_test_app_context(previous);
            }
        });
    }

    /// A saved copy-source header is a body-derived policy input the token cannot supply,
    /// so redemption fails closed before any policy is evaluated.
    #[tokio::test]
    async fn token_redemption_denies_saved_copy_source_header() {
        let mut auth_context = test_auth_context();
        auth_context
            .headers
            .insert("x-amz-copy-source", HeaderValue::from_static("/photos/allowed/one"));
        let record = zip_redemption_record("zip-redeem-user", rustfs_credentials::Credentials::default(), auth_context);
        let err = authorize_zip_items_for_download(&record, &[zip_item("allowed/one")])
            .await
            .expect_err("an unresolved copy-source input fails closed");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
        assert_eq!(err.message(), Some("request body policy input is missing for this action"));
    }

    fn zip_redemption_record(
        access_key: &str,
        credentials: rustfs_credentials::Credentials,
        auth_context: ObjectZipDownloadAuthContext,
    ) -> ObjectZipDownloadToken {
        ObjectZipDownloadToken {
            id: "zip-redeem-token".to_owned(),
            principal: access_key.to_owned(),
            identity_generation: None,
            req_info: ReqInfo {
                cred: Some(credentials),
                ..Default::default()
            },
            auth_context,
            bucket_incarnation: Uuid::new_v4(),
            selection: None,
            request: CreateObjectZipDownloadRequest {
                bucket: "photos".to_owned(),
                prefix: None,
                objects: Vec::new(),
                prefixes: Vec::new(),
                filename: None,
            },
        }
    }

    fn zip_item(key: &str) -> ZipDownloadItem {
        ZipDownloadItem {
            key: key.to_owned(),
            entry_name: key.to_owned(),
        }
    }

    fn valid_request() -> CreateObjectZipDownloadRequest {
        CreateObjectZipDownloadRequest {
            bucket: "photos".to_string(),
            prefix: Some("2026/".to_string()),
            objects: Vec::new(),
            prefixes: Vec::new(),
            filename: None,
        }
    }

    fn assert_invalid_request(request: CreateObjectZipDownloadRequest, expected_message: &str) {
        let err = request.validate().expect_err("request should be invalid");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some(expected_message));
    }

    #[test]
    fn validation_accepts_prefix_objects_or_prefixes() {
        valid_request().validate().expect("prefix selection should be valid");

        let mut object_request = valid_request();
        object_request.prefix = None;
        object_request.objects = vec!["a.txt".to_string()];
        object_request.validate().expect("object selection should be valid");

        let mut prefix_request = valid_request();
        prefix_request.prefix = None;
        prefix_request.prefixes = vec!["folder/".to_string()];
        prefix_request.validate().expect("prefixes selection should be valid");
    }

    #[test]
    fn validation_rejects_empty_bucket() {
        let mut request = valid_request();
        request.bucket = "   ".to_string();

        assert_invalid_request(request, "bucket must not be empty");
    }

    #[test]
    fn validation_rejects_reserved_and_invalid_bucket_names() {
        for bucket in [
            ".rustfs.sys",
            ".minio.sys",
            ".rustfs.sys/config",
            "../secret",
            "UPPER",
            "rustfs",
        ] {
            let mut request = valid_request();
            request.bucket = bucket.to_string();

            let err = request.validate().expect_err("reserved or invalid bucket must be rejected");
            assert_eq!(err.code(), &S3ErrorCode::InvalidBucketName, "{bucket}");
        }

        for bucket in ["photos", "my-bucket", "logs.2026"] {
            let mut request = valid_request();
            request.bucket = bucket.to_string();
            request
                .validate()
                .unwrap_or_else(|err| panic!("{bucket} should remain valid: {err}"));
        }
    }

    #[test]
    fn validation_rejects_empty_selection() {
        let mut request = valid_request();
        request.prefix = None;

        assert_invalid_request(request, "at least one of prefix, objects, or prefixes is required");
    }

    #[test]
    fn validation_rejects_empty_objects_and_prefixes() {
        let mut object_request = valid_request();
        object_request.objects = vec!["".to_string()];
        assert_invalid_request(object_request, "objects must not contain empty strings");

        let mut prefix_request = valid_request();
        prefix_request.prefixes = vec!["".to_string()];
        assert_invalid_request(prefix_request, "prefixes must not contain empty strings");
    }

    #[test]
    fn request_deserialization_defaults_optional_collections() {
        let request: CreateObjectZipDownloadRequest =
            serde_json::from_str(r#"{"bucket":"photos","prefix":"2026/"}"#).expect("request should deserialize");

        assert_eq!(request.bucket, "photos");
        assert_eq!(request.prefix.as_deref(), Some("2026/"));
        assert!(request.objects.is_empty());
        assert!(request.prefixes.is_empty());
        assert_eq!(request.filename, None);
    }

    #[test]
    fn request_deserialization_denies_unknown_fields() {
        let err =
            serde_json::from_str::<CreateObjectZipDownloadRequest>(r#"{"bucket":"photos","prefix":"2026/","unexpected":true}"#)
                .expect_err("unknown fields should be rejected");

        assert!(err.to_string().contains("unknown field"));
    }

    #[test]
    fn response_serialization_skips_absent_expires_at() {
        let response = CreateObjectZipDownloadResponse {
            download_url: "/rustfs/admin/v3/object-zip-downloads/id.zip?token=token".to_string(),
            expires_at: None,
        };

        let json = serde_json::to_value(response).expect("response should serialize");
        assert_eq!(json["download_url"], "/rustfs/admin/v3/object-zip-downloads/id.zip?token=token");
        assert!(json.get("expires_at").is_none());
    }

    #[test]
    fn create_download_token_returns_browser_download_url_parts() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let created = create_test_download_token(now);

        assert!(!created.id.is_empty());
        assert!(!created.token.is_empty());
        assert_eq!(created.expires_at, now + OBJECT_ZIP_DOWNLOAD_TOKEN_TTL);
        let download_url = build_download_url_under("", &created.id, &created.token);
        assert!(download_url.starts_with("/rustfs/admin/v3/object-zip-downloads/"));
        assert!(download_url.ends_with(&format!(".zip?token={}", created.token)));
    }

    #[test]
    fn build_download_url_includes_console_api_prefix() {
        assert_eq!(
            build_download_url_under("", "id", "tok"),
            "/rustfs/admin/v3/object-zip-downloads/id.zip?token=tok"
        );
        assert_eq!(
            build_download_url_under("/tools/rustfs/api", "id", "tok"),
            "/tools/rustfs/api/rustfs/admin/v3/object-zip-downloads/id.zip?token=tok"
        );
    }

    #[test]
    fn build_download_url_uses_console_api_prefix_only_on_console_listener() {
        const CHILD_ENV: &str = "RUSTFS_TEST_ZIP_DOWNLOAD_CONSOLE_LISTENER_CHILD";
        if std::env::var_os(CHILD_ENV).is_none() {
            let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
                .args([
                    "build_download_url_uses_console_api_prefix_only_on_console_listener",
                    "--nocapture",
                ])
                .env(CHILD_ENV, "1")
                .env(rustfs_config::ENV_RUSTFS_CONSOLE_API_PREFIX, "/tools/rustfs/api")
                .env_remove(rustfs_config::ENV_RUSTFS_CONSOLE_PREFIX)
                .output()
                .expect("run isolated ZIP download URL prefix test");
            assert!(
                output.status.success(),
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        use crate::admin::operation::test_support::TestRequest;

        crate::server::init_console_prefix().expect("console API prefix initializes");
        assert_eq!(crate::server::console_api_prefix(), Some("/tools/rustfs/api"));
        let s3_request = TestRequest::new(Method::POST, "/rustfs/admin/v3/object-zip-downloads")
            .console_enabled(false)
            .build();
        let console_request = TestRequest::new(Method::POST, "/rustfs/admin/v3/object-zip-downloads")
            .console_enabled(true)
            .build();

        assert_eq!(
            build_download_url(&s3_request, "id", "tok"),
            "/rustfs/admin/v3/object-zip-downloads/id.zip?token=tok"
        );
        assert_eq!(
            build_download_url(&console_request, "id", "tok"),
            "/tools/rustfs/api/rustfs/admin/v3/object-zip-downloads/id.zip?token=tok"
        );
    }

    #[test]
    fn validate_download_token_rejects_unknown_token() {
        let credentials = test_signing_credentials();
        let err = validate_download_token("missing", "missing", OffsetDateTime::UNIX_EPOCH, &credentials)
            .expect_err("unknown token should be rejected");

        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    #[test]
    fn validate_download_token_rejects_mismatched_token_value() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let created = create_test_download_token(now);
        let credentials = test_signing_credentials();

        let err = validate_download_token("different-id", &created.token, now, &credentials)
            .expect_err("wrong token id should be rejected");

        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    #[test]
    fn validate_download_token_rejects_expired_token() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let created = create_test_download_token(now);
        let credentials = test_signing_credentials();

        let err = validate_download_token(&created.id, &created.token, now + OBJECT_ZIP_DOWNLOAD_TOKEN_TTL, &credentials)
            .expect_err("expired token should be rejected");

        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    #[test]
    fn validate_download_token_accepts_unexpired_matching_token() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let created = create_test_download_token(now);
        let credentials = test_signing_credentials();

        let record =
            validate_download_token(&created.id, &created.token, now, &credentials).expect("matching token should be accepted");

        assert_eq!(record.req_info.keystone_session_present, Some(true));
        assert!(record.req_info.cred.as_ref().expect("credential").session_token.is_empty());
        assert_eq!(record.id, created.id);
        assert_eq!(record.principal, "alice");
        assert_eq!(record.request.bucket, "photos");
        assert_eq!(record.bucket_incarnation, Uuid::from_u128(1));
        assert_eq!(record.req_info.cred.as_ref().map(|cred| cred.access_key.as_str()), Some("alice"));
        assert_eq!(record.req_info.cred.as_ref().map(|cred| cred.secret_key.as_str()), Some(""));
        assert_eq!(
            record
                .auth_context
                .headers
                .get("user-agent")
                .and_then(|value| value.to_str().ok()),
            Some("object-zip-test")
        );
        assert_eq!(
            record.auth_context.remote_addr.map(|addr| addr.0),
            Some("127.0.0.1:9000".parse().expect("test socket addr should parse"))
        );
        assert_eq!(
            record.auth_context.client_info.as_ref().map(|info| info.real_ip),
            Some("203.0.113.10".parse().expect("test IP should parse"))
        );
    }

    #[test]
    fn validate_download_token_requires_a_versioned_ticket() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let created = create_test_download_token(now);
        let credentials = test_signing_credentials();
        let unversioned = created.token.strip_prefix("v2.").expect("versioned ticket");
        for input in [unversioned, &format!("v1.{unversioned}"), &format!("v3.{unversioned}")] {
            let err = validate_download_token(&created.id, input, now, &credentials).expect_err("incompatible format");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
        }
    }

    #[test]
    fn validate_download_token_rejects_tampered_payload() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let created = create_test_download_token(now);
        let (nonce, ciphertext) = created
            .token
            .rsplit_once('.')
            .expect("token should contain nonce and ciphertext");
        let mut ciphertext = base64_decode_url_safe_no_pad(ciphertext.as_bytes()).expect("ciphertext should decode");
        let first = ciphertext.first_mut().expect("ciphertext should not be empty");
        *first ^= 0x01;
        let tampered = format!("{}.{}", nonce, base64_encode_url_safe_no_pad(&ciphertext));
        let credentials = test_signing_credentials();

        let err =
            validate_download_token(&created.id, &tampered, now, &credentials).expect_err("tampered token should be rejected");

        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    #[test]
    fn object_zip_download_tokens_are_stateless_encrypted_payloads() {
        let src = include_str!("object_zip_download.rs");

        assert!(
            src.contains("ObjectZipDownloadTokenPayload"),
            "object ZIP download token should carry an authenticated payload"
        );
        assert!(
            src.contains("current_action_credentials"),
            "object ZIP download token should be verifiable by any node sharing global credentials"
        );
        assert!(
            src.contains("Aes256Gcm"),
            "object ZIP download token payload should not expose captured authorization headers in clear text"
        );
        assert!(
            !src.contains(&format!("{}{}{}", "OnceLock<", "RwLock<", "HashMap")),
            "object ZIP download tokens must not use process-local storage"
        );
    }

    #[test]
    fn create_download_token_does_not_expose_payload_plaintext() {
        let created = create_test_download_token(OffsetDateTime::UNIX_EPOCH);

        assert!(!created.token.contains("alice"));
        assert!(!created.token.contains("photos"));
        assert!(!created.token.contains("object-zip-test"));
    }

    #[test]
    fn uri_with_prefix_query_preserves_existing_query_and_overrides_prefix() {
        let uri: Uri = "/rustfs/admin/v3/object-zip-downloads?X-Amz-Algorithm=AWS4-HMAC-SHA256&prefix=old&marker=1"
            .parse()
            .expect("uri should parse");

        let updated = uri_with_prefix_query(&uri, "new/prefix/").expect("uri should be rewritten");
        let query = updated.query().expect("query should exist");

        assert!(query.contains("X-Amz-Algorithm=AWS4-HMAC-SHA256"));
        assert!(query.contains("marker=1"));
        assert!(query.contains("prefix=new%2Fprefix%2F"));
        assert!(!query.contains("prefix=old"));
    }

    #[test]
    fn sanitize_content_disposition_filename_removes_unsafe_characters() {
        assert_eq!(sanitize_content_disposition_filename("bad\"\\\r\nname.zip"), "bad____name.zip");
        assert_eq!(sanitize_content_disposition_filename("   "), "download.zip");
    }

    #[test]
    fn zip_entry_name_strips_base_prefix() {
        assert_eq!(
            zip_entry_name(Some("2026/events/"), "2026/events/a.txt").expect("entry name should build"),
            "a.txt"
        );
        assert_eq!(
            zip_entry_name(Some("2026/events/"), "2026/events/nested/b.txt").expect("entry name should build"),
            "nested/b.txt"
        );
    }

    #[test]
    fn zip_entry_name_falls_back_to_full_key_when_outside_base_prefix() {
        assert_eq!(
            zip_entry_name(Some("2026/events/"), "other/a.txt").expect("entry name should build"),
            "other/a.txt"
        );
        assert_eq!(
            zip_entry_name(None, "/absolute-ish.txt").expect("entry name should build"),
            "absolute-ish.txt"
        );
    }

    #[test]
    fn zip_entry_name_rejects_empty_or_parent_directory_entries() {
        assert_eq!(
            zip_entry_name(Some("2026/events/"), "2026/events/")
                .expect_err("empty relative entry should be rejected")
                .code(),
            &S3ErrorCode::InvalidRequest
        );
        assert_eq!(
            zip_entry_name(None, "../secret.txt")
                .expect_err("parent directory entry should be rejected")
                .code(),
            &S3ErrorCode::InvalidRequest
        );
        assert_eq!(
            zip_entry_name(None, "..\\secret.txt")
                .expect_err("windows parent directory entry should be rejected")
                .code(),
            &S3ErrorCode::InvalidRequest
        );
    }

    #[test]
    fn collect_explicit_zip_items_deduplicates_keys_preserving_order() {
        let mut request = valid_request();
        request.prefix = Some("2026/events/".to_string());
        request.objects = vec![
            "2026/events/a.txt".to_string(),
            "2026/events/a.txt".to_string(),
            "2026/events/b.txt".to_string(),
        ];

        let items = collect_explicit_zip_items(&request).expect("items should collect");

        assert_eq!(
            items,
            vec![
                ZipDownloadItem {
                    key: "2026/events/a.txt".to_string(),
                    entry_name: "a.txt".to_string()
                },
                ZipDownloadItem {
                    key: "2026/events/b.txt".to_string(),
                    entry_name: "b.txt".to_string()
                },
            ]
        );
    }

    #[test]
    fn push_zip_item_deduplicates_across_explicit_and_listed_keys() {
        let mut request = valid_request();
        request.prefix = Some("2026/events/".to_string());
        request.objects = vec!["2026/events/a.txt".to_string()];

        let mut seen = HashSet::new();
        let mut items = collect_explicit_zip_items(&request).expect("explicit items should collect");
        seen.extend(items.iter().map(|item| item.key.clone()));

        push_zip_item(&request, &mut seen, &mut items, "2026/events/a.txt".to_string())
            .expect("duplicate listed item should be ignored");
        push_zip_item(&request, &mut seen, &mut items, "2026/events/nested/b.txt".to_string())
            .expect("new listed item should be added");

        assert_eq!(
            items,
            vec![
                ZipDownloadItem {
                    key: "2026/events/a.txt".to_string(),
                    entry_name: "a.txt".to_string()
                },
                ZipDownloadItem {
                    key: "2026/events/nested/b.txt".to_string(),
                    entry_name: "nested/b.txt".to_string()
                },
            ]
        );
    }

    #[test]
    fn listing_prefixes_uses_prefix_as_scope_only_when_no_explicit_selection() {
        let request = valid_request();

        assert_eq!(listing_prefixes(&request), vec!["2026/"]);

        let mut mixed = valid_request();
        mixed.objects = vec!["2026/a.txt".to_string()];
        mixed.prefixes = vec!["2026/nested/".to_string()];

        assert_eq!(listing_prefixes(&mixed), vec!["2026/nested/"]);
    }

    #[test]
    fn normalized_listing_prefixes_removes_duplicates_and_nested_prefixes() {
        let mut request = valid_request();
        request.prefix = None;
        request.prefixes = vec![
            "2026/".to_string(),
            "2026/reports/".to_string(),
            "2026/".to_string(),
            "2027/".to_string(),
        ];

        assert_eq!(normalized_listing_prefixes(&request), vec!["2026/".to_string(), "2027/".to_string()]);
    }

    #[test]
    fn download_handler_prepares_archive_before_streaming_response() {
        let src = include_str!("object_zip_download.rs");
        let handler_block = extract_block_between_markers(
            src,
            "impl Operation for DownloadObjectZipHandler",
            "fn sanitize_content_disposition_filename",
        );

        assert!(
            handler_block.contains("prepare_zip_download_archive(&record).await?;"),
            "download handler should fully prepare the ZIP archive before returning the ZIP response"
        );
        assert!(
            handler_block.contains("build_zip_stream_body(prepared)"),
            "download handler should stream the prepared archive instead of rebuilding request scope during response"
        );
        assert!(
            !handler_block.contains("tokio::spawn"),
            "download handler should not defer archive generation to a background task after returning 200"
        );
    }

    #[test]
    fn zip_download_preflight_preserves_storage_error_semantics() {
        let src = include_str!("object_zip_download.rs");
        let preflight_block = extract_block_between_markers(src, "fn preflight_zip_items", "fn storage_error_to_s3");
        let validation_block =
            extract_block_between_markers(src, "fn validate_zip_download_request", "fn validate_zip_download_items");

        assert!(
            preflight_block.contains(".map_err(storage_error_to_s3)?;"),
            "preflight object checks should preserve storage-layer S3 semantics"
        );
        assert!(
            validation_block.contains(".map_err(storage_error_to_s3)?;"),
            "bucket and listing checks should preserve storage-layer S3 semantics"
        );
        assert!(
            preflight_block.contains(".get_object_info(&request.bucket, &item.key, &ObjectOptions::default())")
                && !preflight_block.contains("failed to prepare object"),
            "preflight object checks must not wrap expected missing object errors with a custom InternalError message"
        );
        assert!(
            validation_block.contains(".get_bucket_info(&record.request.bucket, &BucketOptions::default())")
                && !validation_block.contains("failed to validate bucket")
                && !validation_block.contains("failed to list prefix"),
            "bucket checks must not wrap expected user-facing errors with custom InternalError messages"
        );
    }

    #[test]
    fn zip_download_sse_kms_principal_preserves_token_identity_and_fails_closed() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let created = create_test_download_token(now);
        let credentials = test_signing_credentials();
        let mut record =
            validate_download_token(&created.id, &created.token, now, &credentials).expect("matching token should be accepted");

        let principal = zip_download_sse_kms_principal(&record).expect("authenticated token should yield a KMS principal");
        assert_eq!(principal.account(), "alice");
        assert!(!principal.is_owner());

        record.req_info.cred = None;
        let err = zip_download_sse_kms_principal(&record).expect_err("missing credentials must fail closed");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    #[test]
    fn zip_download_authorizes_sse_kms_key_for_every_object_read() {
        let src = include_str!("object_zip_download.rs");
        let preflight_block = extract_block_between_markers(src, "fn preflight_zip_items", "fn storage_error_to_s3");
        let write_block = extract_block_between_markers(src, "fn write_zip_item<'a, W>", "struct ZipDownloadItem");

        assert!(
            preflight_block.contains("authorize_sse_kms_object_read(Some(read_principal), &info.user_defined).await?;"),
            "download preflight must require kms:Decrypt on each object's key as the token identity"
        );
        let authorized = write_block
            .find("authorize_sse_kms_object_read(Some(read_principal), &reader.object_info.user_defined)")
            .expect("ZIP entries must be authorized against the object version the reader opened");
        let copied = write_block
            .find("entry_writer.write_all")
            .expect("ZIP entry writer should copy object bytes");
        assert!(authorized < copied, "the key check must run before any object bytes reach the archive");
    }

    #[test]
    #[serial_test::serial]
    fn object_zip_download_admission_enforces_global_and_per_principal_caps() {
        // One principal cannot exhaust all global slots and starve other tenants.
        let alice_permits = (0..OBJECT_ZIP_DOWNLOAD_MAX_CONCURRENCY_PER_PRINCIPAL)
            .map(|_| acquire_object_zip_download_permit("alice").expect("alice admission slot"))
            .collect::<Vec<_>>();
        let err = acquire_object_zip_download_permit("alice").expect_err("per-principal cap must reject alice");
        assert_eq!(err.code(), &S3ErrorCode::SlowDown);

        // Another principal still gets the remaining global slots.
        let bob_permits = (0..(OBJECT_ZIP_DOWNLOAD_MAX_CONCURRENCY - OBJECT_ZIP_DOWNLOAD_MAX_CONCURRENCY_PER_PRINCIPAL))
            .map(|_| acquire_object_zip_download_permit("bob").expect("bob admission slot"))
            .collect::<Vec<_>>();
        let err = acquire_object_zip_download_permit("charlie").expect_err("global cap must reject charlie");
        assert_eq!(err.code(), &S3ErrorCode::SlowDown);
        assert_eq!(OBJECT_ZIP_DOWNLOAD_ADMISSION.active_total(), OBJECT_ZIP_DOWNLOAD_MAX_CONCURRENCY);

        // Releasing one slot frees capacity for another principal.
        drop(alice_permits);
        assert_eq!(OBJECT_ZIP_DOWNLOAD_ADMISSION.active_for_principal("alice"), 0);
        let charlie = acquire_object_zip_download_permit("charlie").expect("released slot must be reusable");
        drop(charlie);
        drop(bob_permits);
        assert_eq!(OBJECT_ZIP_DOWNLOAD_ADMISSION.active_total(), 0);
        assert_eq!(OBJECT_ZIP_DOWNLOAD_ADMISSION.active_for_principal("bob"), 0);
    }

    #[tokio::test]
    async fn bounded_zip_writer_rejects_writes_past_the_archive_cap() {
        use tokio::io::AsyncWriteExt as _;

        let mut writer = BoundedZipWriter::new(Vec::new(), 8);
        writer
            .write_all(b"12345")
            .await
            .expect("writes within the cap should succeed");
        assert!(!writer.exceeded());

        writer
            .write_all(b"6789")
            .await
            .expect_err("a write crossing the cap must fail");
        assert!(writer.exceeded());
        assert_eq!(writer.inner, b"12345", "a rejected write must not be applied");

        writer.write_all(b"678").await.expect("the remaining budget stays usable");
        assert_eq!(writer.inner, b"12345678");
    }

    async fn staged_test_archive(
        admission: &'static ZipDownloadAdmission,
        principal: &str,
        contents: &[u8],
    ) -> PreparedZipArchive {
        let permit = admission.try_acquire(principal).expect("test admission slot");
        let mut file = File::from_std(tempfile::tempfile().expect("temp file"));
        tokio::io::AsyncWriteExt::write_all(&mut file, contents)
            .await
            .expect("seed temp file");
        file.seek(std::io::SeekFrom::Start(0)).await.expect("rewind temp file");
        PreparedZipArchive { file, _permit: permit }
    }

    #[tokio::test(start_paused = true)]
    async fn staged_archive_is_released_after_idle_timeout() {
        static ADMISSION: ZipDownloadAdmission = ZipDownloadAdmission::const_new(1, 1);
        let staged = StagedZipArchiveStream::new(staged_test_archive(&ADMISSION, "alice", b"zip").await);
        staged.spawn_idle_release(OBJECT_ZIP_DOWNLOAD_IDLE_TIMEOUT);

        tokio::task::yield_now().await;
        tokio::time::advance(OBJECT_ZIP_DOWNLOAD_IDLE_TIMEOUT / 2).await;
        assert!(!staged.released(), "an archive within the idle timeout must stay staged");
        assert_eq!(ADMISSION.active_total(), 1, "the staging slot is still held");
        assert_eq!(ADMISSION.active_for_principal("alice"), 1);

        tokio::time::advance(OBJECT_ZIP_DOWNLOAD_IDLE_TIMEOUT).await;
        tokio::task::yield_now().await;
        assert!(staged.released(), "an idle archive must be released after the idle timeout");
        assert_eq!(ADMISSION.active_total(), 0, "releasing the archive frees its global slot");
        assert_eq!(
            ADMISSION.active_for_principal("alice"),
            0,
            "releasing the archive frees its per-principal slot"
        );

        let mut buf = [0_u8; 8];
        let err = tokio::io::AsyncReadExt::read(&mut tokio::io::BufReader::new(staged), &mut buf)
            .await
            .expect_err("reading a released archive must fail");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test(start_paused = true)]
    async fn staged_archive_stays_while_client_reads_and_releases_on_eof() {
        static ADMISSION: ZipDownloadAdmission = ZipDownloadAdmission::const_new(1, 1);
        let mut staged = StagedZipArchiveStream::new(staged_test_archive(&ADMISSION, "alice", b"zip").await);
        staged.spawn_idle_release(OBJECT_ZIP_DOWNLOAD_IDLE_TIMEOUT);

        let mut buf = [0_u8; 1];
        for expected in *b"zip" {
            tokio::time::advance(OBJECT_ZIP_DOWNLOAD_IDLE_TIMEOUT / 2 + std::time::Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
            let read = tokio::io::AsyncReadExt::read(&mut staged, &mut buf)
                .await
                .expect("active download keeps streaming");
            assert_eq!(read, 1);
            assert_eq!(buf[0], expected);
        }
        assert!(!staged.released(), "archive stays staged until EOF or drop");

        // Reaching EOF immediately releases the temp file and concurrency slot.
        let eof = tokio::io::AsyncReadExt::read(&mut staged, &mut buf)
            .await
            .expect("EOF read must succeed");
        assert_eq!(eof, 0);
        assert!(staged.released(), "EOF releases staged temp file immediately");
        assert_eq!(ADMISSION.active_total(), 0, "EOF frees the staging slot immediately");

        // Polling again after EOF still yields clean EOF rather than TimedOut.
        let eof_again = tokio::io::AsyncReadExt::read(&mut staged, &mut buf)
            .await
            .expect("subsequent EOF poll must stay clean");
        assert_eq!(eof_again, 0);
    }

    #[test]
    fn download_handler_bounds_staging_concurrency_size_and_idle_lifetime() {
        let src = include_str!("object_zip_download.rs");
        let prepare_block = extract_block_between_markers(src, "fn prepare_zip_download_archive", "fn generate_zip_archive");
        let stream_block = extract_block_between_markers(
            src,
            "fn build_zip_stream_body(prepared: PreparedZipArchive) -> Body",
            "fn acquire_object_zip_download_permit",
        );

        assert!(
            prepare_block.contains("acquire_object_zip_download_permit(&record.principal)?;"),
            "archive staging should enforce global and per-principal concurrency caps"
        );
        assert!(
            prepare_block.contains("BoundedZipWriter::new(&mut file, OBJECT_ZIP_DOWNLOAD_MAX_ARCHIVE_BYTES)"),
            "archive staging should enforce the hard staged archive byte cap"
        );
        assert!(
            prepare_block.contains("PreparedZipArchive { file, _permit: permit }"),
            "the admission permit must live until the staged temp file is released"
        );
        assert!(
            stream_block.contains("staged.spawn_idle_release(OBJECT_ZIP_DOWNLOAD_IDLE_TIMEOUT);")
                && stream_block.contains("Body::from_stream(stream)"),
            "response streaming should spawn the idle reaper and stream via rustfs_s3_types::Body::from_stream"
        );
    }

    #[test]
    #[serial_test::serial]
    fn preflight_zip_items_enforces_sse_kms_key_authorization() {
        crate::app::gating_test_env::run_large_stack_test("zip-preflight-kms-authz", || async {
            use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
            use crate::admin::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            use crate::admin::storage_api::object::StoragePutObjReader;
            use rustfs_iam::store::Store as _;
            use rustfs_policy::policy::action::KmsAction;
            use rustfs_sse::TestAuthorizationHooks;
            use rustfs_sse::testing::{RecordingKmsKeyAuthorizer, sse_kms_object_metadata};
            use std::collections::HashMap;

            struct ReadyIam(Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>);
            impl IamInterface for ReadyIam {
                fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
                    Arc::clone(&self.0)
                }
                fn is_ready(&self) -> bool {
                    true
                }
            }
            struct TestKms;
            impl KmsInterface for TestKms {
                fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                    Arc::new(rustfs_kms::KmsServiceManager::new())
                }
            }

            let previous = crate::runtime_sources::current_app_context();
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed IAM format");
            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
            store
                .make_bucket("photos", &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            store
                .put_object(
                    "photos",
                    "plain.txt",
                    &mut StoragePutObjReader::from_vec(b"plain".to_vec()),
                    &ObjectOptions::default(),
                )
                .await
                .expect("put plain object");
            store
                .put_object(
                    "photos",
                    "salaries.csv",
                    &mut StoragePutObjReader::from_vec(b"secret".to_vec()),
                    &ObjectOptions {
                        user_defined: sse_kms_object_metadata(),
                        ..Default::default()
                    },
                )
                .await
                .expect("put SSE-KMS object");

            publish_test_app_context(Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms))));

            let mut request = valid_request();
            request.prefix = None;
            request.objects = vec!["salaries.csv".to_string()];

            let deny_authorizer = RecordingKmsKeyAuthorizer::new(false);
            let denied_principal = SseKmsPrincipal::new("alice".to_string(), None, false, HashMap::new(), HashMap::new())
                .with_test_hooks(Some(TestAuthorizationHooks {
                    enforced: true,
                    authorizer: deny_authorizer.clone(),
                }));
            let err = preflight_zip_items(&request, &denied_principal, &[zip_item("salaries.csv")])
                .await
                .expect_err("denied KMS key policy must reject ZIP preflight");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            assert_eq!(deny_authorizer.calls(), vec![(KmsAction::DecryptAction, "finance-key".to_string())]);

            // Plain objects remain allowed even when KMS denies decrypt.
            let plain_authorizer = RecordingKmsKeyAuthorizer::new(false);
            let plain_principal = SseKmsPrincipal::new("alice".to_string(), None, false, HashMap::new(), HashMap::new())
                .with_test_hooks(Some(TestAuthorizationHooks {
                    enforced: true,
                    authorizer: plain_authorizer.clone(),
                }));
            preflight_zip_items(&request, &plain_principal, &[zip_item("plain.txt")])
                .await
                .expect("unencrypted object should pass preflight");
            assert!(plain_authorizer.calls().is_empty());

            // Allowed KMS key policy passes preflight.
            let allow_authorizer = RecordingKmsKeyAuthorizer::new(true);
            let allowed_principal = SseKmsPrincipal::new("alice".to_string(), None, false, HashMap::new(), HashMap::new())
                .with_test_hooks(Some(TestAuthorizationHooks {
                    enforced: true,
                    authorizer: allow_authorizer.clone(),
                }));
            preflight_zip_items(&request, &allowed_principal, &[zip_item("salaries.csv")])
                .await
                .expect("allowed KMS key policy should pass preflight");
            assert_eq!(allow_authorizer.calls(), vec![(KmsAction::DecryptAction, "finance-key".to_string())]);

            if let Some(previous) = previous {
                publish_test_app_context(previous);
            }
        });
    }

    #[test]
    fn object_zip_download_handler_requires_admin_authorization_contract() {
        let src = include_str!("object_zip_download.rs");
        let handler_block =
            extract_block_between_markers(src, "impl Operation for CreateObjectZipDownloadHandler", "#[cfg(test)]");

        assert!(
            handler_block.contains("authenticate_object_zip_download_request(&mut req).await?;"),
            "object ZIP download POST should authenticate the signed request"
        );
        assert!(
            handler_block.contains("authorize_object_zip_download_scope(&mut req, &request).await?;"),
            "object ZIP download POST should authorize the requested object/list scope"
        );
        assert!(
            !handler_block.contains("ServerInfoAdminAction"),
            "object ZIP download POST must not use broad server-info admin authorization for object reads"
        );
    }

    #[test]
    fn prefix_authorization_binds_body_prefix_to_list_bucket_query_conditions() {
        let src = include_str!("object_zip_download.rs");
        let scope_block = extract_block_between_markers(
            src,
            "fn authorize_object_zip_download_scope",
            "fn authorize_object_zip_download_s3_action",
        );

        assert!(
            scope_block.contains("listing_prefixes(request)"),
            "object ZIP download should authorize the actual prefixes used for listing"
        );
        assert!(
            !scope_block.contains("request.prefix.as_deref()"),
            "base prefix alone should not force ListBucket authorization for explicit object selection"
        );
        assert!(
            scope_block.contains("authorize_object_zip_download_list_prefix"),
            "prefix list authorization should bind body prefixes into s3:prefix conditions"
        );

        let generate_block = extract_block_between_markers(src, "fn generate_zip_archive", "fn write_zip_items");
        assert!(
            generate_block.contains("authorize_zip_listing_prefix_for_download(record, &prefix).await?;"),
            "redemption must re-authorize ListBucket for every listed prefix before enumerating it"
        );
    }

    fn extract_block_between_markers<'a>(src: &'a str, start_marker: &str, end_marker: &str) -> &'a str {
        let start = src
            .find(start_marker)
            .unwrap_or_else(|| panic!("Expected marker `{start_marker}` in source"));
        let after_start = &src[start..];
        let end = after_start
            .find(end_marker)
            .unwrap_or_else(|| panic!("Expected end marker `{end_marker}` in source"));
        &after_start[..end]
    }

    fn create_test_download_token(now: OffsetDateTime) -> CreatedObjectZipDownloadToken {
        let credentials = test_signing_credentials();
        create_download_token(
            ObjectZipDownloadToken {
                id: Uuid::new_v4().to_string(),
                principal: "alice".to_string(),
                identity_generation: None,
                req_info: test_req_info(),
                auth_context: test_auth_context(),
                bucket_incarnation: Uuid::from_u128(1),
                request: valid_request(),
                selection: None,
            },
            now,
            &credentials,
        )
        .expect("token should be created")
    }

    fn test_signing_credentials() -> Credentials {
        Credentials {
            access_key: "TESTROOTACCESSKEY".to_string(),
            secret_key: "TESTROOTSECRET1234567890".to_string(),
            ..Default::default()
        }
    }

    fn test_req_info() -> ReqInfo {
        let credentials = rustfs_credentials::Credentials {
            access_key: "alice".to_string(),
            secret_key: "should-not-be-serialized".to_string(),
            session_token: "should-not-be-serialized".to_string(),
            ..Default::default()
        };

        ReqInfo {
            cred: Some(credentials),
            is_owner: false,
            keystone_session_present: None,
            bucket: Some("photos".to_string()),
            object: None,
            version_id: None,
            replication_request_authorized: false,
            region: current_region(),
            request_context: None,
            suppress_denial_log: false,
            suppress_denial_audit: false,
        }
    }

    fn test_auth_context() -> ObjectZipDownloadAuthContext {
        let mut headers = HeaderMap::new();
        headers.insert("user-agent", HeaderValue::from_static("object-zip-test"));
        ObjectZipDownloadAuthContext {
            headers,
            remote_addr: Some(RemoteAddr("127.0.0.1:9000".parse().expect("test socket addr should parse"))),
            client_info: Some(ClientInfo {
                real_ip: "203.0.113.10".parse().expect("test IP should parse"),
                forwarded_host: Some("console.example.test".to_string()),
                forwarded_proto: Some("https".to_string()),
                is_from_trusted_proxy: true,
                proxy_ip: Some("192.0.2.10".parse().expect("test IP should parse")),
                proxy_hops: 1,
                validation_mode: ValidationMode::HopByHop,
                warnings: Vec::new(),
            }),
        }
    }

    #[test]
    #[serial_test::serial]
    fn download_identity_generation_tracks_root_service_account_and_root_sts_liveness() {
        use crate::admin::operation::test_support::TestRequest;
        use crate::admin::runtime_sources::{AppContext, ServerContextSlot};
        use crate::app::gating_test_env::{isolated_multi_pool_ecstore, run_isolated_root_test};
        use rustfs_iam::store::{Store as _, object::IAM_CONFIG_PREFIX};
        use rustfs_iam::sys::{NewServiceAccountOpts, UpdateServiceAccountOpts, with_scoped_root_credentials};
        use rustfs_policy::auth::get_new_credentials_with_metadata;
        use std::collections::HashMap;

        run_isolated_root_test("zip-download-root-derived-generation", || async {
            let (_dir, _paths, store) = isolated_multi_pool_ecstore().await;
            rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
                .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
                .await
                .expect("seed IAM format");
            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
            let root = Credentials {
                access_key: "zip-gen-root".to_owned(),
                secret_key: "zip-gen-root-secret-1234".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            };
            let app = Arc::new(AppContext::with_default_interfaces(
                Arc::clone(&store),
                Arc::clone(&iam),
                Arc::new(rustfs_kms::KmsServiceManager::new()),
            ));
            assert!(app.publish_action_credentials(root.clone()));
            let slot = ServerContextSlot::new();
            assert!(slot.install(Arc::clone(&app)));
            let req = TestRequest::new(Method::POST, "/rustfs/admin/v3/object-zip-downloads")
                .extension(slot)
                .build();

            // 1. Direct root bypasses generation lookup both on create and snapshot redemption.
            let root_info = ReqInfo {
                cred: Some(root.clone()),
                is_owner: true,
                ..Default::default()
            };
            assert_eq!(download_identity_generation(&req, &root_info).await.unwrap(), None);
            let root_snapshot_info = ReqInfo::from(ObjectZipDownloadReqInfoSnapshot::from(&root_info));
            assert_eq!(download_identity_generation(&req, &root_snapshot_info).await.unwrap(), None);

            // 2. Unrestricted root-owned service account (`is_owner == true`) tracks generation and liveness.
            let sa_key = "zip-root-sa-key";
            let sa_secret = "zip-root-sa-secret-1234";
            let (sa_cred, _) = with_scoped_root_credentials(
                Some(root.clone()),
                iam.new_service_account(
                    &root.access_key,
                    None,
                    NewServiceAccountOpts {
                        access_key: sa_key.to_owned(),
                        secret_key: sa_secret.to_owned(),
                        ..Default::default()
                    },
                ),
            )
            .await
            .expect("create root service account");
            let (verified_sa, sa_is_owner) =
                crate::admin::auth::check_admin_key_valid_with_context("", &sa_cred.access_key, Some(app.as_ref()))
                    .await
                    .expect("authenticate root service account");
            assert!(sa_is_owner);
            assert!(verified_sa.is_service_account());
            let sa_info = ReqInfo {
                cred: Some(verified_sa),
                is_owner: sa_is_owner,
                ..Default::default()
            };
            let sa_snapshot_info = ReqInfo::from(ObjectZipDownloadReqInfoSnapshot::from(&sa_info));
            let gen1 = download_identity_generation(&req, &sa_info)
                .await
                .expect("active root SA has generation")
                .expect("non-None generation");
            assert_eq!(download_identity_generation(&req, &sa_snapshot_info).await.unwrap(), Some(gen1));

            // Disabled root SA is rejected.
            iam.update_service_account(
                sa_key,
                UpdateServiceAccountOpts {
                    session_policy: None,
                    secret_key: None,
                    name: None,
                    description: None,
                    expiration: None,
                    status: Some("off".to_owned()),
                    parent_user: None,
                    allow_site_replicator_account: false,
                },
            )
            .await
            .expect("disable root SA");
            assert_eq!(
                download_identity_generation(&req, &sa_snapshot_info)
                    .await
                    .expect_err("disabled root SA denied")
                    .code(),
                &S3ErrorCode::AccessDenied
            );

            // Deleted root SA is rejected.
            iam.delete_service_account(sa_key, false).await.expect("delete root SA");
            assert_eq!(
                download_identity_generation(&req, &sa_snapshot_info)
                    .await
                    .expect_err("deleted root SA denied")
                    .code(),
                &S3ErrorCode::AccessDenied
            );

            // Recreated root SA with the exact same access key gets a distinct generation.
            with_scoped_root_credentials(
                Some(root.clone()),
                iam.new_service_account(
                    &root.access_key,
                    None,
                    NewServiceAccountOpts {
                        access_key: sa_key.to_owned(),
                        secret_key: sa_secret.to_owned(),
                        ..Default::default()
                    },
                ),
            )
            .await
            .expect("recreate root service account");
            let gen2 = download_identity_generation(&req, &sa_snapshot_info)
                .await
                .expect("recreated root SA has generation")
                .expect("non-None recreated generation");
            assert_ne!(gen1, gen2, "recreated root SA must invalidate prior ticket generation");

            // 3. Unrestricted root STS session (`is_owner == true`) checks liveness via check_key.
            let exp_ts = (OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp();
            let sts_claims = HashMap::from([
                ("parent".to_owned(), serde_json::Value::String(root.access_key.clone())),
                ("exp".to_owned(), serde_json::json!(exp_ts)),
            ]);
            let mut root_sts = get_new_credentials_with_metadata(&sts_claims, &root.secret_key).expect("mint root STS");
            root_sts.parent_user = root.access_key.clone();
            iam.set_temp_user(&root_sts.access_key, &root_sts, None)
                .await
                .expect("persist root STS");
            let (verified_sts, sts_is_owner) = crate::admin::auth::check_admin_key_valid_with_context(
                &root_sts.session_token,
                &root_sts.access_key,
                Some(app.as_ref()),
            )
            .await
            .expect("authenticate root STS");
            assert!(sts_is_owner);
            assert!(verified_sts.is_temp() && !verified_sts.is_service_account());
            let sts_info = ReqInfo {
                cred: Some(verified_sts),
                is_owner: sts_is_owner,
                ..Default::default()
            };
            let sts_snapshot_info = ReqInfo::from(ObjectZipDownloadReqInfoSnapshot::from(&sts_info));
            assert_eq!(download_identity_generation(&req, &sts_info).await.unwrap(), None);
            assert_eq!(download_identity_generation(&req, &sts_snapshot_info).await.unwrap(), None);

            iam.delete_temp_account(&root_sts.access_key, false)
                .await
                .expect("revoke root STS");
            assert_eq!(
                download_identity_generation(&req, &sts_snapshot_info)
                    .await
                    .expect_err("revoked root STS denied")
                    .code(),
                &S3ErrorCode::AccessDenied
            );
        });
    }
}
