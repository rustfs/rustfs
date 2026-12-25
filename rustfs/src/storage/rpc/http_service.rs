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

use crate::server::RPC_PREFIX;
use crate::storage::request_context::spawn_traced;
use crate::storage::storage_api::rpc_consumer::http_service::{
    BackgroundPipeWriter, BackgroundReaderStream, DEFAULT_READ_BUFFER_SIZE, DeleteOptions, DiskStore,
    InternodeReadHeadroomPermit, NS_SCANNER_PROTOCOL_VERSION, NsScannerCapabilityResponse, PUT_FILE_AUTH_TRAILER_LEN,
    PUT_FILE_AUTH_V1, PUT_FILE_CAPABILITY_VERSION, PutFileCapabilityResponse, RemoteBackgroundIo,
    STREAM_RESPONSE_AUTH_ACCEPT_HEADER, STREAM_RESPONSE_AUTH_HEADER, STREAM_RESPONSE_AUTH_V1, STREAM_RESPONSE_AUTH_V2,
    STREAM_RESPONSE_FRAME_MAX_PAYLOAD, StorageDiskRpcExt as _, StreamAuthVersion, StreamResponseAuthDomain,
    StreamResponseAuthSealer, StreamResponseAuthVersion, WALK_DIR_STREAM_COMPLETION_V1, WalkDirOptions, background_pipe,
    can_coalesce_file_writer_bytes, check_and_record_signed_rpc_nonce_for_peer, find_local_disk_by_ref_for_rpc,
    find_local_disk_by_ref_for_scanner_rpc, rpc_background_admission, sign_ns_scanner_capability_with_usage_capabilities,
    sign_ns_scanner_tier_registry_preflight_capability, sign_ns_scanner_usage_watch_capability, sign_put_file_capability,
    try_reserve_internode_mmap_read_headroom, verify_put_file_auth_trailer, verify_rpc_signature, with_remote_background_io,
    with_rpc_background_request, write_file_writer_bytes,
};
#[cfg(test)]
use crate::storage::storage_api::rpc_consumer::http_service::{
    INTERNODE_MMAP_READ_MAX_BYTES, NS_SCANNER_BODY_SHA256_QUERY, NS_SCANNER_CAPABILITY_CHALLENGE_QUERY, NS_SCANNER_CYCLE_QUERY,
    NS_SCANNER_LEADER_EPOCH_QUERY, NS_SCANNER_REQUEST_ID_QUERY, NS_SCANNER_SERVER_EPOCH_QUERY, NS_SCANNER_SESSION_ID_QUERY,
    NS_SCANNER_SESSION_SEQUENCE_QUERY, NS_SCANNER_TIER_REGISTRY_GENERATION_QUERY, PUT_FILE_CAPABILITY_CHALLENGE_QUERY,
    PUT_FILE_CAPABILITY_QUERY, STREAM_RESPONSE_AUTH_NONCE_QUERY, STREAM_RESPONSE_AUTH_QUERY, STREAM_RESPONSE_DATA_HEADER_LEN,
    STREAM_RESPONSE_EOF_FRAME_LEN, StreamAuthMacTemplate, WALK_DIR_BODY_SHA256_QUERY,
    global_internode_in_flight_read_budget_used_bytes, verify_stream_auth_data_frame, verify_stream_auth_eof_frame,
};
use crate::storage::storage_api::runtime_sources_consumer::runtime_sources;
use crate::storage::storage_api::tonic_rpc_auth_failure_reason;
use crate::storage::storage_api::{DiskError, FileReader};
use bytes::{Bytes, BytesMut};
use futures_util::{Stream, StreamExt, TryStreamExt, stream};
use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode, Uri};
use http_body_util::{BodyExt, Limited};
use hyper::body::Incoming;
use rustfs_common::trace_bus::{TelemetryTraceEvent, TelemetryTraceOperation, TelemetryTraceStatus, telemetry_trace_emit};
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_io_metrics::internode_metrics::{
    INTERNODE_OPERATION_NS_SCANNER, INTERNODE_OPERATION_PUT_FILE_CAPABILITY, INTERNODE_OPERATION_PUT_FILE_STREAM,
    INTERNODE_OPERATION_READ_FILE_STREAM, INTERNODE_OPERATION_WALK_DIR, INTERNODE_TRANSPORT_BACKEND_TCP_HTTP, InternodeMetrics,
};
use rustfs_s3_types::Body;
use rustfs_utils::crypto::{Sha256Hasher, sha256};
use serde::de::DeserializeOwned;
use serde_urlencoded::from_bytes;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{self, AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Mutex, oneshot};
use tokio_util::sync::CancellationToken;
use tower::Service;
use tracing::{error, warn};

type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;
type RpcErrorResponse = Box<Response<Body>>;
const LOG_COMPONENT_INTERNODE_RPC: &str = "internode_rpc";
const LOG_SUBSYSTEM_FILE_TRANSFER: &str = "file_transfer";
const LOG_SUBSYSTEM_DIRECTORY_WALK: &str = "directory_walk";
const LOG_SUBSYSTEM_NAMESPACE_SCANNER: &str = "namespace_scanner";
const LOG_SUBSYSTEM_ROUTING: &str = "routing";
const EVENT_RPC_REQUEST_REJECTED: &str = "rpc_request_rejected";
const EVENT_RPC_REQUEST_FAILED: &str = "rpc_request_failed";
const RUSTFS_META_BUCKET: &str = ".rustfs.sys";
const MIGRATING_META_BUCKET: &str = ".minio.sys";
const EVENT_RPC_BACKGROUND_TASK_FAILED: &str = "rpc_background_task_failed";
const RPC_OPERATION_UNKNOWN: &str = "unknown";
const READ_FILE_STREAM_PATH: &str = "/rustfs/rpc/read_file_stream";
#[cfg(all(feature = "nixl", target_os = "linux"))]
use crate::storage::storage_api::rpc_consumer::nixl_read::{READ_FILE_NIXL_PATH, WRITE_FILE_NIXL_PATH};
const PUT_FILE_STREAM_PATH: &str = "/rustfs/rpc/put_file_stream";
const PUT_FILE_AUTH_STREAM_PATH: &str = "/rustfs/rpc/put_file_stream_v1";
const PUT_FILE_CAPABILITY_PATH: &str = "/rustfs/rpc/put_file_capability";
const WALK_DIR_PATH: &str = "/rustfs/rpc/walk_dir";
const NS_SCANNER_PATH: &str = "/rustfs/rpc/ns_scanner";
const NS_SCANNER_PREFLIGHT_TIMEOUT: Duration = Duration::from_secs(15);
const NS_SCANNER_REQUEST_BODY_TIMEOUT: Duration = Duration::from_secs(15);
const NS_SCANNER_STREAM_BUFFER_SIZE: usize = 64 * 1024;
/// Maximum time an active remote namespace scanner stream may take to unwind
/// cooperatively after the HTTP server begins graceful shutdown. Kept well below
/// the 10s HTTP/1+2 graceful connection drain deadline.
const NS_SCANNER_SERVER_SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
/// Target payload size per authenticated response stream frame (`<= STREAM_RESPONSE_FRAME_MAX_PAYLOAD`).
/// Keeps multi-stripe large-object GETs pipelined (emitting the first 256 KiB frame immediately
/// so stripe 0 can be decoded and streamed to the client on 4x4/3x2 instead of store-and-forwarding
/// an entire 853 KiB-1 MiB shard before Byte 0) while keeping per-frame HTTP/pread overhead low.
const STREAM_RESPONSE_AUTH_TX_CHUNK_SIZE: usize = 256 * 1024;
const _: () = assert!(STREAM_RESPONSE_AUTH_TX_CHUNK_SIZE <= STREAM_RESPONSE_FRAME_MAX_PAYLOAD);
static NS_SCANNER_SERVER_EPOCH: LazyLock<uuid::Uuid> = LazyLock::new(uuid::Uuid::new_v4);
pub(super) static PUT_FILE_CAPABILITY_SERVER_EPOCH: LazyLock<uuid::Uuid> = LazyLock::new(uuid::Uuid::new_v4);
pub(super) static PUT_FILE_AUTH_STRICT: LazyLock<bool> = LazyLock::new(|| {
    rustfs_utils::get_env_bool(
        rustfs_config::ENV_INTERNODE_RPC_BODY_DIGEST_STRICT,
        rustfs_config::DEFAULT_INTERNODE_RPC_BODY_DIGEST_STRICT,
    )
});
static STREAM_RESPONSE_AUTH_STRICT: LazyLock<bool> = LazyLock::new(|| {
    rustfs_utils::get_env_bool(
        rustfs_config::ENV_INTERNODE_RPC_STREAM_AUTH_STRICT,
        rustfs_config::DEFAULT_INTERNODE_RPC_STREAM_AUTH_STRICT,
    )
});
const PUT_FILE_TARGET_LOCK_SHARDS: usize = 64;
const PUT_FILE_TARGET_LOCK_INITIAL_GC_THRESHOLD: usize = 64;

#[derive(Clone, Copy, Default)]
struct Xxh3TargetKeyHasher(u64);

impl std::hash::Hasher for Xxh3TargetKeyHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        self.0 = xxhash_rust::xxh3::xxh3_64(bytes);
    }

    #[inline]
    fn write_usize(&mut self, _i: usize) {}

    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
}

type Xxh3TargetKeyBuildHasher = std::hash::BuildHasherDefault<Xxh3TargetKeyHasher>;

struct PutFileTargetLockShard {
    entries: HashMap<Box<[u8]>, Weak<Mutex<()>>, Xxh3TargetKeyBuildHasher>,
    next_gc_threshold: usize,
}

impl Default for PutFileTargetLockShard {
    fn default() -> Self {
        Self {
            entries: HashMap::default(),
            next_gc_threshold: PUT_FILE_TARGET_LOCK_INITIAL_GC_THRESHOLD,
        }
    }
}

struct ShardedPutFileTargetLockRegistry {
    shards: [parking_lot::Mutex<PutFileTargetLockShard>; PUT_FILE_TARGET_LOCK_SHARDS],
}

impl ShardedPutFileTargetLockRegistry {
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| parking_lot::Mutex::new(PutFileTargetLockShard::default())),
        }
    }

    #[inline]
    fn get_or_create(&self, key: &[u8]) -> Arc<Mutex<()>> {
        let hash = xxhash_rust::xxh3::xxh3_64(key);
        let shard_idx = ((hash >> 32) as usize) & (PUT_FILE_TARGET_LOCK_SHARDS - 1);
        let mut shard = self.shards[shard_idx].lock();
        if let Some(existing) = shard.entries.get(key).and_then(Weak::upgrade) {
            return existing;
        }
        let created = Arc::new(Mutex::new(()));
        let weak = Arc::downgrade(&created);
        if let Some(slot) = shard.entries.get_mut(key) {
            *slot = weak;
            return created;
        }
        if shard.entries.len() >= shard.next_gc_threshold {
            shard.entries.retain(|_, lock| lock.strong_count() > 0);
            shard.next_gc_threshold = shard
                .entries
                .len()
                .saturating_add(1)
                .saturating_mul(2)
                .max(PUT_FILE_TARGET_LOCK_INITIAL_GC_THRESHOLD);
        }
        shard.entries.insert(key.into(), weak);
        created
    }
}

static PUT_FILE_TARGET_LOCKS: LazyLock<ShardedPutFileTargetLockRegistry> = LazyLock::new(ShardedPutFileTargetLockRegistry::new);

macro_rules! log_internode_rpc_response_failure {
    ($status:expr, $rpc_path:expr, $method:expr, $operation:expr, $reason:expr, $result:expr, Some(($context_key:expr, $context_value:expr)), Some($error_text:expr)) => {{
        let operation = $operation.unwrap_or(RPC_OPERATION_UNKNOWN);
        let subsystem = internode_rpc_subsystem(Some(operation));
        if $status.is_server_error() {
            error!(
                event = EVENT_RPC_REQUEST_FAILED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem,
                operation,
                result = $result,
                status_code = $status.as_u16(),
                rpc_path = $rpc_path,
                method = %$method,
                reason = $reason,
                $context_key = $context_value,
                error = %$error_text,
                "internode rpc request failed"
            );
        } else {
            warn!(
                event = EVENT_RPC_REQUEST_REJECTED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem,
                operation,
                result = $result,
                status_code = $status.as_u16(),
                rpc_path = $rpc_path,
                method = %$method,
                reason = $reason,
                $context_key = $context_value,
                error = %$error_text,
                "internode rpc request rejected"
            );
        }
    }};
    ($status:expr, $rpc_path:expr, $method:expr, $operation:expr, $reason:expr, $result:expr, Some(($context_key:expr, $context_value:expr)), None) => {{
        let operation = $operation.unwrap_or(RPC_OPERATION_UNKNOWN);
        let subsystem = internode_rpc_subsystem(Some(operation));
        if $status.is_server_error() {
            error!(
                event = EVENT_RPC_REQUEST_FAILED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem,
                operation,
                result = $result,
                status_code = $status.as_u16(),
                rpc_path = $rpc_path,
                method = %$method,
                reason = $reason,
                $context_key = $context_value,
                "internode rpc request failed"
            );
        } else {
            warn!(
                event = EVENT_RPC_REQUEST_REJECTED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem,
                operation,
                result = $result,
                status_code = $status.as_u16(),
                rpc_path = $rpc_path,
                method = %$method,
                reason = $reason,
                $context_key = $context_value,
                "internode rpc request rejected"
            );
        }
    }};
    ($status:expr, $rpc_path:expr, $method:expr, $operation:expr, $reason:expr, $result:expr, None, Some($error_text:expr)) => {{
        let operation = $operation.unwrap_or(RPC_OPERATION_UNKNOWN);
        let subsystem = internode_rpc_subsystem(Some(operation));
        if $status.is_server_error() {
            error!(
                event = EVENT_RPC_REQUEST_FAILED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem,
                operation,
                result = $result,
                status_code = $status.as_u16(),
                rpc_path = $rpc_path,
                method = %$method,
                reason = $reason,
                error = %$error_text,
                "internode rpc request failed"
            );
        } else {
            warn!(
                event = EVENT_RPC_REQUEST_REJECTED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem,
                operation,
                result = $result,
                status_code = $status.as_u16(),
                rpc_path = $rpc_path,
                method = %$method,
                reason = $reason,
                error = %$error_text,
                "internode rpc request rejected"
            );
        }
    }};
    ($status:expr, $rpc_path:expr, $method:expr, $operation:expr, $reason:expr, $result:expr, None, None) => {{
        let operation = $operation.unwrap_or(RPC_OPERATION_UNKNOWN);
        let subsystem = internode_rpc_subsystem(Some(operation));
        if $status.is_server_error() {
            error!(
                event = EVENT_RPC_REQUEST_FAILED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem,
                operation,
                result = $result,
                status_code = $status.as_u16(),
                rpc_path = $rpc_path,
                method = %$method,
                reason = $reason,
                "internode rpc request failed"
            );
        } else {
            warn!(
                event = EVENT_RPC_REQUEST_REJECTED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem,
                operation,
                result = $result,
                status_code = $status.as_u16(),
                rpc_path = $rpc_path,
                method = %$method,
                reason = $reason,
                "internode rpc request rejected"
            );
        }
    }};
}

/// Answers the internode rpc paths itself and hands every other request to
/// `inner`. Its own responses are built as [`Body`] and converted into the
/// wrapped service's response body type, so both leave as one type.
#[derive(Clone)]
pub struct InternodeRpcService<S> {
    inner: S,
    shutdown: Option<CancellationToken>,
    #[cfg(feature = "internode-transport")]
    external: Option<Arc<super::external_transport::InstalledControlService>>,
}

impl<S> InternodeRpcService<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            shutdown: None,
            #[cfg(feature = "internode-transport")]
            external: None,
        }
    }

    #[cfg(feature = "internode-transport")]
    pub(crate) fn with_external_control(
        inner: S,
        external: Option<Arc<super::external_transport::InstalledControlService>>,
    ) -> Self {
        Self {
            inner,
            shutdown: None,
            external,
        }
    }

    pub(crate) fn with_shutdown(mut self, shutdown: CancellationToken) -> Self {
        self.shutdown = Some(shutdown);
        self
    }
}

#[derive(Debug, Default, serde::Deserialize)]
struct ReadFileQuery {
    disk: String,
    volume: String,
    path: String,
    offset: usize,
    length: usize,
    stream_auth: Option<String>,
    stream_auth_nonce: Option<uuid::Uuid>,
}

#[derive(Debug, Default, serde::Deserialize)]
struct WalkDirQuery {
    disk: String,
    walk_dir_stream_completion: Option<String>,
    walk_dir_body_sha256: Option<String>,
    stream_auth: Option<String>,
    stream_auth_nonce: Option<uuid::Uuid>,
}

#[derive(Clone, Debug)]
struct StreamResponseAuthContext {
    domain: StreamResponseAuthDomain,
    version: StreamResponseAuthVersion,
    url: String,
    method: Method,
    nonce: uuid::Uuid,
}

fn negotiate_stream_response_auth_version(headers: &HeaderMap) -> StreamAuthVersion {
    if headers
        .get(STREAM_RESPONSE_AUTH_ACCEPT_HEADER)
        .is_some_and(|value| value == STREAM_RESPONSE_AUTH_V2)
    {
        StreamAuthVersion::V2
    } else {
        StreamAuthVersion::V1
    }
}

fn response_framing(query: Option<&str>, negotiated: StreamAuthVersion) -> StreamResponseAuthVersion {
    if query == Some(STREAM_RESPONSE_AUTH_V2) {
        StreamResponseAuthVersion::QueryV2
    } else {
        StreamResponseAuthVersion::Hmac(negotiated)
    }
}

fn parse_stream_response_auth(
    stream_auth: Option<&str>,
    stream_auth_nonce: Option<uuid::Uuid>,
    strict: bool,
) -> io::Result<Option<uuid::Uuid>> {
    match stream_auth {
        None => {
            if stream_auth_nonce.is_some() {
                return Err(io::Error::other("unexpected stream_auth_nonce without stream_auth"));
            }
            if strict {
                return Err(io::Error::other("internode stream response auth required"));
            }
            Ok(None)
        }
        Some(STREAM_RESPONSE_AUTH_V1 | STREAM_RESPONSE_AUTH_V2) => {
            let nonce = stream_auth_nonce
                .filter(|nonce| !nonce.is_nil())
                .ok_or_else(|| io::Error::other("Invalid stream response auth nonce"))?;
            Ok(Some(nonce))
        }
        Some(_) => Err(io::Error::other("Unsupported stream response auth version")),
    }
}

struct AuthenticatedResponseStream<S> {
    inner: Pin<Box<S>>,
    auth: StreamResponseAuthContext,
    sealer: Option<StreamResponseAuthSealer>,
    seq: u64,
    total_bytes: u64,
    pending_frames: std::collections::VecDeque<Bytes>,
    done: bool,
}

impl<S> AuthenticatedResponseStream<S> {
    fn new(inner: S, auth: StreamResponseAuthContext) -> Self {
        Self {
            inner: Box::pin(inner),
            auth,
            sealer: None,
            seq: 0,
            total_bytes: 0,
            pending_frames: std::collections::VecDeque::new(),
            done: false,
        }
    }

    fn sealer(&mut self) -> io::Result<&mut StreamResponseAuthSealer> {
        if self.sealer.is_none() {
            self.sealer = Some(StreamResponseAuthSealer::new(
                self.auth.version,
                self.auth.domain,
                &self.auth.url,
                &self.auth.method,
                self.auth.nonce,
            )?);
        }
        self.sealer
            .as_mut()
            .ok_or_else(|| io::Error::other("missing stream response auth sealer"))
    }
}

impl<S> Stream for AuthenticatedResponseStream<S>
where
    S: Stream<Item = io::Result<Bytes>>,
{
    type Item = io::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        if let Some(frame) = this.pending_frames.pop_front() {
            return Poll::Ready(Some(Ok(frame)));
        }
        if this.done {
            return Poll::Ready(None);
        }

        loop {
            match this.inner.as_mut().poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(mut bytes))) => {
                    if bytes.is_empty() {
                        continue;
                    }
                    if let Err(err) = this.sealer() {
                        this.done = true;
                        return Poll::Ready(Some(Err(err)));
                    }
                    while !bytes.is_empty() {
                        let chunk = if bytes.len() <= STREAM_RESPONSE_AUTH_TX_CHUNK_SIZE {
                            std::mem::take(&mut bytes)
                        } else {
                            bytes.split_to(STREAM_RESPONSE_AUTH_TX_CHUNK_SIZE)
                        };
                        let (header, header_len) = match this
                            .sealer
                            .as_mut()
                            .expect("stream auth MAC template initialized")
                            .encode_data_header(this.seq, &chunk)
                        {
                            Ok(header) => header,
                            Err(err) => {
                                this.done = true;
                                return Poll::Ready(Some(Err(err)));
                            }
                        };
                        let header = &header[..header_len];
                        this.total_bytes = this.total_bytes.saturating_add(chunk.len() as u64);
                        this.seq = this.seq.saturating_add(1);
                        if chunk.len() <= 4096 {
                            let mut combined = BytesMut::with_capacity(header.len() + chunk.len());
                            combined.extend_from_slice(header);
                            combined.extend_from_slice(&chunk);
                            this.pending_frames.push_back(combined.freeze());
                        } else {
                            this.pending_frames.push_back(Bytes::copy_from_slice(header));
                            this.pending_frames.push_back(chunk);
                        }
                    }
                    if let Some(frame) = this.pending_frames.pop_front() {
                        return Poll::Ready(Some(Ok(frame)));
                    }
                }
                Poll::Ready(Some(Err(err))) => {
                    // Never emit a signed EOF frame when the producer fails.
                    this.done = true;
                    return Poll::Ready(Some(Err(err)));
                }
                Poll::Ready(None) => {
                    this.done = true;
                    let seq = this.seq;
                    let total_bytes = this.total_bytes;
                    let eof = match this.sealer().and_then(|sealer| sealer.encode_eof_frame(seq, total_bytes)) {
                        Ok(eof) => eof,
                        Err(err) => return Poll::Ready(Some(Err(err))),
                    };
                    return Poll::Ready(Some(Ok(Bytes::copy_from_slice(&eof))));
                }
            }
        }
    }
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct NsScannerQuery {
    disk: String,
    ns_scanner_request_id: uuid::Uuid,
    ns_scanner_server_epoch: uuid::Uuid,
    ns_scanner_session_id: uuid::Uuid,
    ns_scanner_session_sequence: u64,
    ns_scanner_cycle: u64,
    ns_scanner_leader_epoch: u64,
    ns_scanner_body_sha256: Option<String>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct NsScannerCapabilityQuery {
    ns_scanner_protocol: Option<u16>,
    ns_scanner_challenge: Option<uuid::Uuid>,
    #[serde(rename = "ns_scanner_tier_registry_generation")]
    ns_scanner_tier_registry_generation: Option<bool>,
    ns_scanner_checkpoint_coverage: Option<bool>,
    ns_scanner_durable_progress: Option<bool>,
    ns_scanner_complete_observation: Option<bool>,
    ns_scanner_usage_watch: Option<bool>,
    ns_scanner_tier_registry_preflight: Option<bool>,
}

fn verify_ns_scanner_body_digest(query: &NsScannerQuery, body: &[u8]) -> bool {
    let Some(expected) = query.ns_scanner_body_sha256.as_deref() else {
        return false;
    };
    let actual = hex_simd::encode_to_string(sha256(body), hex_simd::AsciiCase::Lower);
    expected == actual
}

fn supports_walk_dir_stream_completion(query: &WalkDirQuery) -> bool {
    query.walk_dir_stream_completion.as_deref() == Some(WALK_DIR_STREAM_COMPLETION_V1)
}

fn verify_walk_dir_body_digest(query: &WalkDirQuery, body: &[u8]) -> bool {
    if !supports_walk_dir_stream_completion(query) {
        return true;
    }

    let Some(expected) = query.walk_dir_body_sha256.as_deref() else {
        return false;
    };
    let actual = hex_simd::encode_to_string(sha256(body), hex_simd::AsciiCase::Lower);
    expected == actual
}

fn validate_walk_dir_completion_request(query: &WalkDirQuery, body: &[u8]) -> Option<bool> {
    let propagate_completion_errors = supports_walk_dir_stream_completion(query);
    if !verify_walk_dir_body_digest(query, body) {
        return None;
    }
    Some(propagate_completion_errors)
}

#[derive(Clone, Debug, Default, serde::Deserialize)]
pub(super) struct PutFileQuery {
    pub(super) disk: String,
    pub(super) volume: String,
    pub(super) path: String,
    pub(super) append: bool,
    pub(super) size: i64,
    pub(super) put_file_auth: Option<String>,
    pub(super) put_file_nonce: Option<uuid::Uuid>,
    pub(super) put_file_server_epoch: Option<uuid::Uuid>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PutFileCapabilityQuery {
    put_file_capability: Option<u16>,
    put_file_challenge: Option<uuid::Uuid>,
}

fn put_file_auth_nonce(query: &PutFileQuery) -> io::Result<Option<uuid::Uuid>> {
    match query.put_file_auth.as_deref() {
        None => {
            if *PUT_FILE_AUTH_STRICT {
                return Err(io::Error::other("put_file auth required"));
            }
            Ok(None)
        }
        Some(PUT_FILE_AUTH_V1) => {
            let nonce = query
                .put_file_nonce
                .filter(|nonce| !nonce.is_nil())
                .ok_or_else(|| io::Error::other("Invalid RPC nonce"))?;
            Ok(Some(nonce))
        }
        Some(_) => Err(io::Error::other("Unsupported put_file auth version")),
    }
}

fn put_file_server_epoch_matches(query: &PutFileQuery) -> bool {
    query.put_file_server_epoch == Some(*PUT_FILE_CAPABILITY_SERVER_EPOCH)
}

pub(super) fn put_file_server_epoch_accepted(query: &PutFileQuery, strict: bool) -> bool {
    if put_file_server_epoch_matches(query) {
        return true;
    }
    if strict {
        return false;
    }

    // RUSTFS_COMPAT_TODO(put-file-auth-epoch-strict): accept signed, non-nil stale epochs because rc.2 peers can cache a server epoch before a rolling restart and cannot recover from the v1 409. Remove after the minimum supported RustFS peer version re-probes put_file capability after server-epoch conflicts and legacy put_file auth is no longer accepted.
    query.put_file_server_epoch.is_some_and(|epoch| !epoch.is_nil())
}

impl<S, ResBody> Service<Request<Incoming>> for InternodeRpcService<S>
where
    S: Service<Request<Incoming>, Response = Response<ResBody>> + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Into<BoxError> + Send + 'static,
    ResBody: From<Body> + Send + 'static,
{
    type Response = Response<ResBody>;
    type Error = S::Error;
    type Future = futures::future::Either<S::Future, futures::future::BoxFuture<'static, Result<Self::Response, Self::Error>>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<Incoming>) -> Self::Future {
        if !is_internode_rpc_path(req.uri().path()) {
            // Dispatch on the same service that returned ready.
            return futures::future::Either::Left(self.inner.call(req));
        }

        let shutdown = self.shutdown.clone();
        #[cfg(feature = "internode-transport")]
        let external = self.external.clone();
        futures::future::Either::Right(Box::pin(async move {
            Ok(handle_internode_rpc(
                req,
                shutdown,
                #[cfg(feature = "internode-transport")]
                external,
            )
            .await
            .map(ResBody::from))
        }))
    }
}

fn is_internode_rpc_path(path: &str) -> bool {
    path.strip_prefix(RPC_PREFIX)
        .is_some_and(|suffix| suffix.is_empty() || suffix.starts_with('/'))
}

async fn handle_internode_rpc(
    req: Request<Incoming>,
    shutdown: Option<CancellationToken>,
    #[cfg(feature = "internode-transport")] external: Option<Arc<super::external_transport::InstalledControlService>>,
) -> Response<Body> {
    let operation = internode_http_operation(req.uri().path());
    let started_at = Instant::now();
    if let Err(response) = verify_internode_rpc_signature(req.uri(), req.method(), req.headers()) {
        record_internode_rpc_error(operation);
        let response = *response;
        emit_internode_rpc_telemetry(started_at, response.status());
        return response;
    }

    let wire_background = match rpc_background_admission(req.headers()) {
        Ok(background) => background,
        Err(_) => {
            return response_with_status(StatusCode::FORBIDDEN, "invalid background admission request");
        }
    };
    let local_admission = if wire_background || (req.method() == Method::POST && req.uri().path() == NS_SCANNER_PATH) {
        crate::startup_background::background_node_admission()
    } else {
        None
    };
    if wire_background && local_admission.is_none() {
        return response_with_status(StatusCode::SERVICE_UNAVAILABLE, "background resource admission is not enabled");
    }
    let inferred_background = !wire_background && local_admission.is_some();
    let is_background_read = wire_background || local_admission.is_some();
    let response_future = with_remote_background_io(local_admission.map(RemoteBackgroundIo::new), async move {
        let method = req.method().clone();
        let path = req.uri().path();
        let response = match (method, path) {
            #[cfg(feature = "internode-transport")]
            (Method::POST, super::external_transport::CONTROL_PATH) => match external {
                Some(installed) => match super::external_transport::handle(&installed, req).await {
                    Ok(reader) => {
                        let stream = tokio_util::io::ReaderStream::with_capacity(reader, 64 * 1024);
                        Response::new(Body::from_stream(stream))
                    }
                    Err(error) => response_with_status(error.status, error.message),
                },
                None => response_with_status(StatusCode::NOT_FOUND, "internode rpc route not found"),
            },
            (Method::GET, READ_FILE_STREAM_PATH) | (Method::HEAD, READ_FILE_STREAM_PATH) => {
                if shutdown.as_ref().is_some_and(CancellationToken::is_cancelled) {
                    response_with_status(StatusCode::SERVICE_UNAVAILABLE, "server is shutting down")
                } else {
                    handle_read_file(req, is_background_read).await
                }
            }
            #[cfg(all(feature = "nixl", target_os = "linux"))]
            (Method::GET, READ_FILE_NIXL_PATH) => super::nixl_read::handle_read_file_nixl(req).await,
            #[cfg(all(feature = "nixl", target_os = "linux"))]
            (Method::PUT, WRITE_FILE_NIXL_PATH) => super::nixl_read::handle_write_file_nixl(req).await,
            (Method::GET, WALK_DIR_PATH) | (Method::HEAD, WALK_DIR_PATH) => {
                if shutdown.as_ref().is_some_and(CancellationToken::is_cancelled) {
                    response_with_status(StatusCode::SERVICE_UNAVAILABLE, "server is shutting down")
                } else {
                    let shutdown_grace = if wire_background {
                        Duration::ZERO
                    } else {
                        FOREGROUND_WALK_DIR_SHUTDOWN_GRACE
                    };
                    handle_walk_dir(req, shutdown, shutdown_grace).await
                }
            }
            (Method::GET, NS_SCANNER_PATH) => match parse_query::<NsScannerCapabilityQuery>(&req) {
                Ok(query) if query.ns_scanner_protocol == Some(NS_SCANNER_PROTOCOL_VERSION) => match query.ns_scanner_challenge {
                    Some(challenge) if !challenge.is_nil() => ns_scanner_capability_response(challenge, query),
                    Some(_) | None => response_with_status(StatusCode::BAD_REQUEST, "namespace scanner challenge is invalid"),
                },
                Ok(_) => response_with_status(StatusCode::UPGRADE_REQUIRED, "namespace scanner protocol is unsupported"),
                Err(response) => *response,
            },
            (Method::POST, NS_SCANNER_PATH) => handle_ns_scanner(req, shutdown).await,
            (Method::GET, PUT_FILE_CAPABILITY_PATH) => match parse_query::<PutFileCapabilityQuery>(&req) {
                Ok(query) if query.put_file_capability == Some(PUT_FILE_CAPABILITY_VERSION) => {
                    match query.put_file_challenge.filter(|challenge| !challenge.is_nil()) {
                        Some(challenge) => put_file_capability_response(challenge),
                        None => response_with_status(StatusCode::BAD_REQUEST, "put_file capability challenge is invalid"),
                    }
                }
                Ok(_) => response_with_status(StatusCode::UPGRADE_REQUIRED, "put_file capability is unsupported"),
                Err(response) => *response,
            },
            (Method::PUT, PUT_FILE_STREAM_PATH) => {
                if shutdown.as_ref().is_some_and(CancellationToken::is_cancelled) {
                    response_with_status(StatusCode::SERVICE_UNAVAILABLE, "server is shutting down")
                } else {
                    handle_put_file(req, false).await
                }
            }
            (Method::PUT, PUT_FILE_AUTH_STREAM_PATH) => {
                if shutdown.as_ref().is_some_and(CancellationToken::is_cancelled) {
                    response_with_status(StatusCode::SERVICE_UNAVAILABLE, "server is shutting down")
                } else {
                    handle_put_file(req, true).await
                }
            }
            _ => response_with_status(StatusCode::NOT_FOUND, "internode rpc route not found"),
        };
        if !response.status().is_success() {
            RemoteBackgroundIo::discard_current_progress();
        }
        response
    });
    let response = if inferred_background {
        // Local admission must not change the wire class of nested RPC signatures.
        with_rpc_background_request(wire_background, response_future).await
    } else {
        response_future.await
    };

    if !response.status().is_success() {
        record_internode_rpc_error(operation);
    }

    if let Some(operation) = operation {
        runtime_sources::current_internode_metrics().record_duration_for_operation_and_backend(
            operation,
            INTERNODE_TRANSPORT_BACKEND_TCP_HTTP,
            started_at.elapsed(),
        );
    }
    emit_internode_rpc_telemetry(started_at, response.status());

    response
}

fn emit_internode_rpc_telemetry(started_at: Instant, status: StatusCode) {
    let status = if status.is_success() {
        TelemetryTraceStatus::Ok
    } else {
        TelemetryTraceStatus::Error
    };
    telemetry_trace_emit(|| TelemetryTraceEvent::new(TelemetryTraceOperation::InternalRpc, started_at.elapsed(), status));
}

fn internode_http_operation(path: &str) -> Option<&'static str> {
    match path {
        READ_FILE_STREAM_PATH => Some(INTERNODE_OPERATION_READ_FILE_STREAM),
        #[cfg(all(feature = "nixl", target_os = "linux"))]
        READ_FILE_NIXL_PATH => Some(INTERNODE_OPERATION_READ_FILE_STREAM),
        #[cfg(all(feature = "nixl", target_os = "linux"))]
        WRITE_FILE_NIXL_PATH => Some(INTERNODE_OPERATION_PUT_FILE_STREAM),
        PUT_FILE_STREAM_PATH | PUT_FILE_AUTH_STREAM_PATH => Some(INTERNODE_OPERATION_PUT_FILE_STREAM),
        PUT_FILE_CAPABILITY_PATH => Some(INTERNODE_OPERATION_PUT_FILE_CAPABILITY),
        WALK_DIR_PATH => Some(INTERNODE_OPERATION_WALK_DIR),
        NS_SCANNER_PATH => Some(INTERNODE_OPERATION_NS_SCANNER),
        _ => None,
    }
}

fn record_internode_rpc_error(operation: Option<&'static str>) {
    let metrics = runtime_sources::current_internode_metrics();
    match operation {
        Some(operation) => metrics.record_error_for_operation_and_backend(operation, INTERNODE_TRANSPORT_BACKEND_TCP_HTTP),
        None => metrics.record_error(),
    }
}

fn ns_scanner_capability_response(challenge: uuid::Uuid, query: NsScannerCapabilityQuery) -> Response<Body> {
    // A previous coordinator cannot replan a tier registry mismatch. Return its signed
    // baseline so it keeps scanning these disks through its own coordinator.
    let negotiated = if query.ns_scanner_tier_registry_preflight == Some(true) {
        query
    } else {
        NsScannerCapabilityQuery::default()
    };
    let include_tier_registry_generation = negotiated.ns_scanner_tier_registry_generation == Some(true);
    let include_checkpoint_coverage = negotiated.ns_scanner_checkpoint_coverage == Some(true);
    let include_durable_progress = negotiated.ns_scanner_durable_progress == Some(true);
    let include_complete_observation = negotiated.ns_scanner_complete_observation == Some(true);
    let include_usage_watch = negotiated.ns_scanner_usage_watch == Some(true);
    let server_epoch = *NS_SCANNER_SERVER_EPOCH;
    let proof = match sign_ns_scanner_capability_with_usage_capabilities(
        challenge,
        server_epoch,
        include_tier_registry_generation,
        include_checkpoint_coverage,
        include_durable_progress,
        include_complete_observation,
    ) {
        Ok(proof) => proof,
        Err(err) => {
            error!(
                event = EVENT_RPC_REQUEST_FAILED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem = LOG_SUBSYSTEM_NAMESPACE_SCANNER,
                operation = INTERNODE_OPERATION_NS_SCANNER,
                result = "failed",
                status_code = StatusCode::UPGRADE_REQUIRED.as_u16(),
                rpc_path = NS_SCANNER_PATH,
                method = %Method::GET,
                reason = "capability_authentication_unavailable",
                error = %err,
                "internode rpc request failed"
            );
            return response_with_status(StatusCode::UPGRADE_REQUIRED, "namespace scanner RPC authentication is unavailable");
        }
    };
    let usage_watch_proof = match include_usage_watch
        .then(|| sign_ns_scanner_usage_watch_capability(challenge, server_epoch))
        .transpose()
    {
        Ok(proof) => proof,
        Err(_) => {
            return response_with_status(
                StatusCode::UPGRADE_REQUIRED,
                "namespace scanner usage watch authentication is unavailable",
            );
        }
    };
    let tier_registry_preflight_proof = match (negotiated.ns_scanner_tier_registry_preflight == Some(true))
        .then(|| sign_ns_scanner_tier_registry_preflight_capability(challenge, server_epoch))
        .transpose()
    {
        Ok(proof) => proof,
        Err(_) => {
            return response_with_status(
                StatusCode::UPGRADE_REQUIRED,
                "namespace scanner tier registry authentication is unavailable",
            );
        }
    };
    let body = match rmp_serde::to_vec_named(&NsScannerCapabilityResponse {
        version: NS_SCANNER_PROTOCOL_VERSION,
        server_epoch,
        proof,
        supports_tier_registry_generation: include_tier_registry_generation.then_some(true),
        supports_checkpoint_coverage: include_checkpoint_coverage.then_some(true),
        supports_durable_progress: include_durable_progress.then_some(true),
        supports_complete_observation: include_complete_observation.then_some(true),
        usage_watch_proof,
        tier_registry_preflight_proof,
    }) {
        Ok(body) => body,
        Err(err) => {
            error!(
                event = EVENT_RPC_REQUEST_FAILED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem = LOG_SUBSYSTEM_NAMESPACE_SCANNER,
                operation = INTERNODE_OPERATION_NS_SCANNER,
                result = "failed",
                status_code = StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
                rpc_path = NS_SCANNER_PATH,
                method = %Method::GET,
                reason = "capability_response_encode_failed",
                error = %err,
                "internode rpc request failed"
            );
            return response_with_status(
                StatusCode::INTERNAL_SERVER_ERROR,
                "namespace scanner capability response encoding failed",
            );
        }
    };
    let mut response = Response::new(Body::from(Bytes::from(body)));
    response
        .headers_mut()
        .insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/msgpack"));
    response
}

fn put_file_capability_response(challenge: uuid::Uuid) -> Response<Body> {
    let server_epoch = *PUT_FILE_CAPABILITY_SERVER_EPOCH;
    let proof = match sign_put_file_capability(challenge, server_epoch, PUT_FILE_CAPABILITY_VERSION) {
        Ok(proof) => proof,
        Err(err) => {
            return response_with_status(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("put_file capability authentication is unavailable: {err}"),
            );
        }
    };
    match rmp_serde::to_vec_named(&PutFileCapabilityResponse {
        version: PUT_FILE_CAPABILITY_VERSION,
        server_epoch,
        proof,
    }) {
        Ok(body) => {
            let mut response = Response::new(Body::from(Bytes::from(body)));
            response
                .headers_mut()
                .insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/msgpack"));
            response
        }
        Err(err) => response_with_status(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("put_file capability response encoding failed: {err}"),
        ),
    }
}

fn ns_scanner_server_epoch_matches(server_epoch: uuid::Uuid) -> bool {
    server_epoch == *NS_SCANNER_SERVER_EPOCH
}

fn verify_internode_rpc_signature(uri: &Uri, method: &Method, headers: &HeaderMap) -> Result<(), RpcErrorResponse> {
    verify_rpc_signature(&uri.to_string(), method, headers).map_err(|e| {
        let message = format!("rpc signature verification failed: {e}");
        let operation = internode_http_operation(uri.path());
        runtime_sources::current_internode_metrics().record_rpc_auth_failure_for_operation_and_backend(
            operation.unwrap_or(RPC_OPERATION_UNKNOWN),
            INTERNODE_TRANSPORT_BACKEND_TCP_HTTP,
            tonic_rpc_auth_failure_reason(&e),
        );
        log_internode_rpc_response_failure!(
            StatusCode::FORBIDDEN,
            uri.path(),
            method,
            operation,
            "signature_verification_failed",
            "rejected",
            None,
            Some(&e)
        );
        Box::new(response_with_status(StatusCode::FORBIDDEN, message))
    })
}

fn try_reserve_internode_read_headroom(volume: &str, path: &str, length: usize) -> Option<InternodeReadHeadroomPermit> {
    if volume == RUSTFS_META_BUCKET || volume == MIGRATING_META_BUCKET {
        let trimmed = path.trim_start_matches('/');
        if matches!(trimmed, "format.json" | "format.json.bootstrap" | "format.json.bootstrap.done") {
            return None;
        }
    }
    try_reserve_internode_mmap_read_headroom(length)
}

fn normalize_mmap_read_disk_error(error: DiskError) -> DiskError {
    match error {
        DiskError::Io(io_err) => match io_err.kind() {
            io::ErrorKind::NotFound | io::ErrorKind::InvalidInput => DiskError::FileNotFound,
            io::ErrorKind::PermissionDenied | io::ErrorKind::NotADirectory | io::ErrorKind::DirectoryNotEmpty => {
                DiskError::FileAccessDenied
            }
            io::ErrorKind::IsADirectory => DiskError::IsNotRegular,
            io::ErrorKind::InvalidData => DiskError::FileCorrupt,
            _ => DiskError::Io(io_err),
        },
        other => other,
    }
}

fn is_definitive_read_file_error(error: &DiskError) -> bool {
    matches!(
        error,
        DiskError::FileNotFound
            | DiskError::VolumeNotFound
            | DiskError::FileCorrupt
            | DiskError::VolumeAccessDenied
            | DiskError::FileAccessDenied
            | DiskError::IsNotRegular
            | DiskError::FaultyDisk
            | DiskError::InvalidPath
    )
}

async fn serve_read_file_request(
    disk: &DiskStore,
    request_id: &str,
    rpc_path: &str,
    request_method: &Method,
    query: &ReadFileQuery,
    stream_auth: Option<StreamResponseAuthContext>,
    is_background: bool,
) -> Response<Body> {
    let metrics = runtime_sources::current_internode_metrics();
    serve_read_file_request_with_metrics(disk, request_id, rpc_path, request_method, query, stream_auth, is_background, &metrics)
        .await
}

#[allow(clippy::too_many_arguments)]
async fn serve_read_file_request_with_metrics(
    disk: &DiskStore,
    request_id: &str,
    rpc_path: &str,
    request_method: &Method,
    query: &ReadFileQuery,
    stream_auth: Option<StreamResponseAuthContext>,
    is_background: bool,
    metrics: &Arc<InternodeMetrics>,
) -> Response<Body> {
    if !is_background && let Some(headroom_permit) = try_reserve_internode_read_headroom(&query.volume, &query.path, query.length)
    {
        match read_file_mmap_copy_with_legacy_meta_fallback(disk, &query.volume, &query.path, query.offset, query.length).await {
            Ok(bytes) if bytes.len() == query.length => {
                let bytes = headroom_permit.attach_to_bytes(bytes);
                if let Ok(response) =
                    read_file_bytes_response_with_auth_and_metrics(bytes, stream_auth.clone(), Arc::clone(metrics))
                {
                    metrics.record_incoming_request_for_operation_and_backend(
                        INTERNODE_OPERATION_READ_FILE_STREAM,
                        INTERNODE_TRANSPORT_BACKEND_TCP_HTTP,
                    );
                    return response;
                }
            }
            Ok(_) => {
                drop(headroom_permit);
                rustfs_io_metrics::record_zero_copy_fallback("internode_short_mmap_read");
            }
            Err(e) if is_definitive_read_file_error(&e) => {
                drop(headroom_permit);
                let message = format!("read file err {e}");
                log_read_file_failure(request_id, rpc_path, request_method, query, &e);
                return response_with_disk_error(&e, message);
            }
            Err(e) => {
                drop(headroom_permit);
                rustfs_io_metrics::record_zero_copy_fallback(&format!("{e:?}"));
            }
        }
    }

    let file =
        match read_file_stream_with_legacy_meta_fallback(disk, &query.volume, &query.path, query.offset, query.length).await {
            Ok(file) => file,
            Err(e) => {
                let message = format!("read file err {e}");
                log_read_file_failure(request_id, rpc_path, request_method, query, &e);
                return response_with_disk_error(&e, message);
            }
        };

    metrics.record_incoming_request_for_operation_and_backend(
        INTERNODE_OPERATION_READ_FILE_STREAM,
        INTERNODE_TRANSPORT_BACKEND_TCP_HTTP,
    );
    read_file_response_with_auth(file, query.length, stream_auth)
}

async fn handle_read_file(req: Request<Incoming>, is_background: bool) -> Response<Body> {
    if req.method() == Method::HEAD {
        return empty_ok();
    }

    let request_url = req.uri().to_string();
    let request_method = req.method().clone();
    let stream_auth_version = negotiate_stream_response_auth_version(req.headers());
    let request_id = req
        .headers()
        .get(rustfs_utils::http::headers::REQUEST_ID_HEADER)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("-")
        .to_owned();
    let query = match parse_query::<ReadFileQuery>(&req) {
        Ok(query) => query,
        Err(response) => return *response,
    };
    let stream_auth_nonce =
        match parse_stream_response_auth(query.stream_auth.as_deref(), query.stream_auth_nonce, *STREAM_RESPONSE_AUTH_STRICT) {
            Ok(nonce) => nonce,
            Err(err) => {
                log_internode_rpc_response_failure!(
                    StatusCode::FORBIDDEN,
                    req.uri().path(),
                    &request_method,
                    Some(INTERNODE_OPERATION_READ_FILE_STREAM),
                    "stream_response_auth_invalid",
                    "rejected",
                    Some(("disk", query.disk.as_str())),
                    Some(&err)
                );
                return response_with_status(StatusCode::FORBIDDEN, format!("invalid stream response auth: {err}"));
            }
        };

    let disk = match find_local_disk_by_ref_for_rpc(&query.disk).await {
        Ok(disk) => disk,
        Err(_) => return response_with_status(StatusCode::SERVICE_UNAVAILABLE, "background storage admission deferred"),
    };
    let Some(disk) = disk else {
        warn!(
            event = EVENT_RPC_REQUEST_REJECTED,
            component = LOG_COMPONENT_INTERNODE_RPC,
            subsystem = LOG_SUBSYSTEM_FILE_TRANSFER,
            operation = INTERNODE_OPERATION_READ_FILE_STREAM,
            request_id = %request_id,
            result = "rejected",
            status_code = StatusCode::BAD_REQUEST.as_u16(),
            rpc_path = req.uri().path(),
            method = %req.method(),
            reason = "disk_not_found",
            disk = %query.disk,
            volume = %query.volume,
            path = %query.path,
            offset = query.offset,
            length = query.length,
            "internode rpc request rejected"
        );
        return response_with_status(StatusCode::BAD_REQUEST, "disk not found");
    };

    let stream_auth = stream_auth_nonce.map(|nonce| StreamResponseAuthContext {
        domain: StreamResponseAuthDomain::ReadFileStream,
        version: response_framing(query.stream_auth.as_deref(), stream_auth_version),
        url: request_url,
        method: request_method.clone(),
        nonce,
    });

    serve_read_file_request(&disk, &request_id, req.uri().path(), &request_method, &query, stream_auth, is_background).await
}

struct AuthenticatedBytesAuthState {
    sealer: StreamResponseAuthSealer,
    next_seq: u64,
    total_bytes: u64,
    pending_payload: Option<Bytes>,
    eof_emitted: bool,
}

struct AuthenticatedBytesStream {
    bytes: Bytes,
    auth: Option<AuthenticatedBytesAuthState>,
    metrics: Arc<InternodeMetrics>,
}

impl Stream for AuthenticatedBytesStream {
    type Item = io::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let Some(state) = this.auth.as_mut() else {
            if this.bytes.is_empty() {
                return Poll::Ready(None);
            }
            let take = this.bytes.len().min(STREAM_RESPONSE_AUTH_TX_CHUNK_SIZE);
            let chunk = this.bytes.split_to(take);
            this.metrics.record_sent_bytes_for_operation_and_backend(
                INTERNODE_OPERATION_READ_FILE_STREAM,
                INTERNODE_TRANSPORT_BACKEND_TCP_HTTP,
                chunk.len(),
            );
            return Poll::Ready(Some(Ok(chunk)));
        };

        if let Some(payload) = state.pending_payload.take() {
            this.metrics.record_sent_bytes_for_operation_and_backend(
                INTERNODE_OPERATION_READ_FILE_STREAM,
                INTERNODE_TRANSPORT_BACKEND_TCP_HTTP,
                payload.len(),
            );
            return Poll::Ready(Some(Ok(payload)));
        }
        if !this.bytes.is_empty() {
            let take = this.bytes.len().min(STREAM_RESPONSE_AUTH_TX_CHUNK_SIZE);
            let chunk = this.bytes.split_to(take);
            let (header, header_len) = match state.sealer.encode_data_header(state.next_seq, &chunk) {
                Ok(header) => header,
                Err(err) => {
                    this.bytes = Bytes::new();
                    state.eof_emitted = true;
                    return Poll::Ready(Some(Err(err)));
                }
            };
            state.next_seq = state.next_seq.saturating_add(1);
            state.pending_payload = Some(chunk);
            return Poll::Ready(Some(Ok(Bytes::copy_from_slice(&header[..header_len]))));
        }
        if !state.eof_emitted {
            state.eof_emitted = true;
            let eof = state.sealer.encode_eof_frame(state.next_seq, state.total_bytes)?;
            return Poll::Ready(Some(Ok(Bytes::copy_from_slice(&eof))));
        }
        Poll::Ready(None)
    }
}

#[cfg(test)]
fn read_file_bytes_response_with_auth(
    bytes: Bytes,
    stream_auth: Option<StreamResponseAuthContext>,
) -> io::Result<Response<Body>> {
    read_file_bytes_response_with_auth_and_metrics(bytes, stream_auth, runtime_sources::current_internode_metrics())
}

fn read_file_bytes_response_with_auth_and_metrics(
    bytes: Bytes,
    stream_auth: Option<StreamResponseAuthContext>,
    metrics: Arc<InternodeMetrics>,
) -> io::Result<Response<Body>> {
    let Some(auth) = stream_auth else {
        let len = bytes.len();
        let body = Body::from_stream(AuthenticatedBytesStream {
            bytes,
            auth: None,
            metrics,
        });
        let mut response = Response::new(body);
        response
            .headers_mut()
            .insert(http::header::CONTENT_LENGTH, HeaderValue::from(len));
        return Ok(response);
    };

    let sealer = StreamResponseAuthSealer::new(auth.version, auth.domain, &auth.url, &auth.method, auth.nonce)?;
    let header_value = auth.version.header_value();
    let total_bytes = bytes.len() as u64;
    let num_frames = bytes.len().div_ceil(STREAM_RESPONSE_AUTH_TX_CHUNK_SIZE);
    let wire_len = bytes
        .len()
        .checked_add(
            num_frames
                .checked_mul(auth.version.data_header_len())
                .ok_or_else(|| io::Error::other("authenticated wire length overflow"))?,
        )
        .and_then(|n| n.checked_add(auth.version.eof_frame_len()))
        .ok_or_else(|| io::Error::other("authenticated wire length overflow"))?;

    let body = Body::from_stream(AuthenticatedBytesStream {
        bytes,
        auth: Some(AuthenticatedBytesAuthState {
            sealer,
            next_seq: 0,
            total_bytes,
            pending_payload: None,
            eof_emitted: false,
        }),
        metrics,
    });

    let mut response = Response::new(body);
    response
        .headers_mut()
        .insert(STREAM_RESPONSE_AUTH_HEADER, HeaderValue::from_static(header_value));
    response
        .headers_mut()
        .insert(http::header::CONTENT_LENGTH, HeaderValue::from(wire_len));
    Ok(response)
}

#[cfg(test)]
fn read_file_response<R>(reader: R, length: usize) -> Response<Body>
where
    R: tokio::io::AsyncRead + Unpin + Send + Sync + 'static,
{
    read_file_response_with_auth(reader, length, None)
}

fn read_file_response_with_auth<R>(reader: R, length: usize, stream_auth: Option<StreamResponseAuthContext>) -> Response<Body>
where
    R: tokio::io::AsyncRead + Unpin + Send + Sync + 'static,
{
    if let Some(auth) = stream_auth {
        let buffer_size = read_file_stream_buffer_size(length).min(STREAM_RESPONSE_AUTH_TX_CHUNK_SIZE);
        let stream = read_file_body_stream_with_buffer_size(reader, length, INTERNODE_OPERATION_READ_FILE_STREAM, buffer_size);
        let header_value = auth.version.header_value();
        let auth_stream = AuthenticatedResponseStream::new(stream, auth);
        let mut response = Response::new(Body::from_stream(auth_stream));
        response
            .headers_mut()
            .insert(STREAM_RESPONSE_AUTH_HEADER, HeaderValue::from_static(header_value));
        return response;
    }
    let stream = read_file_body_stream(reader, length, INTERNODE_OPERATION_READ_FILE_STREAM);
    let mut response = Response::new(Body::from_stream(stream));
    if length != 0 {
        // Bounded shard readers stop at the requested byte count. Exact framing
        // lets HTTP/1.1 reuse the connection without waiting for a chunked EOF.
        // Zero means read to EOF, not an empty response.
        response
            .headers_mut()
            .insert(http::header::CONTENT_LENGTH, HeaderValue::from(length));
    }
    response
}

#[cfg(feature = "internode-transport")]
pub(super) async fn read_external_stream(
    instance: &Arc<crate::storage::storage_api::InstanceContext>,
    request: super::external_transport::ReadStreamRequest,
) -> Result<FileReader, DiskError> {
    let disk = crate::storage::storage_api::ecstore_internode::external_rpc_disk(instance, &request.disk).await?;
    let reader =
        read_file_stream_with_legacy_meta_fallback(&disk, &request.volume, &request.path, request.offset, request.length).await?;
    let length = (request.length != 0)
        .then(|| u64::try_from(request.length))
        .transpose()
        .map_err(DiskError::other)?;
    let reader = match length {
        Some(length) => Box::new(reader.take(length)) as FileReader,
        None => reader,
    };
    let completion = RemoteBackgroundIo::take_current_completion();
    if length.is_none() && completion.is_none() {
        return Ok(reader);
    }
    Ok(Box::new(ExternalReadCompletion {
        reader,
        remaining: length,
        completion,
    }))
}

#[cfg(feature = "internode-transport")]
struct ExternalReadCompletion {
    reader: FileReader,
    remaining: Option<u64>,
    completion: Option<rustfs_concurrency::adaptive::permit_set::NodeResourceCompletion>,
}

#[cfg(feature = "internode-transport")]
impl tokio::io::AsyncRead for ExternalReadCompletion {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut tokio::io::ReadBuf<'_>) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let before = buf.filled().len();
        if let Err(error) = std::task::ready!(Pin::new(&mut self.reader).poll_read(cx, buf)) {
            self.completion.take();
            return Poll::Ready(Err(error));
        }
        let read = buf.filled().len() - before;
        if read == 0 && self.remaining.is_some_and(|remaining| remaining > 0) {
            self.completion.take();
            return Poll::Ready(Err(io::Error::new(io::ErrorKind::UnexpectedEof, "truncated internode read")));
        }
        let done = match &mut self.remaining {
            Some(remaining) => {
                *remaining = remaining.saturating_sub(u64::try_from(read).unwrap_or(u64::MAX));
                *remaining == 0
            }
            None => read == 0,
        };
        if done && let Some(completion) = self.completion.take() {
            completion.complete();
        }
        Poll::Ready(Ok(()))
    }
}

#[cfg(feature = "internode-transport")]
pub(super) async fn write_external_chunks(
    instance: &Arc<crate::storage::storage_api::InstanceContext>,
    request: super::external_transport::WriteStreamRequest,
    mut reader: rustfs_rio::ChunkReaderBox,
) -> Result<u64, DiskError> {
    let body = stream::poll_fn(move |cx| {
        Pin::new(reader.as_mut())
            .poll_read_chunk(cx, DEFAULT_READ_BUFFER_SIZE)
            .map(Result::transpose)
    });
    let disk = crate::storage::storage_api::ecstore_internode::external_rpc_disk(instance, &request.disk).await?;
    let query = PutFileQuery {
        disk: request.disk,
        volume: request.volume,
        path: request.path,
        append: request.append,
        size: request.size,
        ..Default::default()
    };
    write_staged_put_file(&disk, body, &query, StagedWriteAuth::VerifiedStream)
        .await
        .map_err(|(_, error)| match error.downcast::<DiskError>() {
            Ok(error) => *error,
            Err(error) => match error.downcast::<io::Error>() {
                Ok(error) => DiskError::from(*error),
                Err(error) => DiskError::other(error),
            },
        })
}

fn read_file_body_stream<R>(
    reader: R,
    length: usize,
    operation: &'static str,
) -> impl futures::Stream<Item = io::Result<Bytes>> + Send + Sync
where
    R: tokio::io::AsyncRead + Unpin + Send + Sync + 'static,
{
    let read_buffer_size = read_file_stream_buffer_size(length);
    read_file_body_stream_with_buffer_size(reader, length, operation, read_buffer_size)
}

fn read_file_body_stream_with_buffer_size<R>(
    reader: R,
    length: usize,
    operation: &'static str,
    read_buffer_size: usize,
) -> impl futures::Stream<Item = io::Result<Bytes>> + Send + Sync
where
    R: tokio::io::AsyncRead + Unpin + Send + Sync + 'static,
{
    let metrics = runtime_sources::current_internode_metrics();
    let read_limit = if length == 0 {
        u64::MAX
    } else {
        u64::try_from(length).unwrap_or(u64::MAX)
    };
    let mut reader = BackgroundReaderStream::with_capacity(reader.take(read_limit), read_buffer_size);
    let mut completion = RemoteBackgroundIo::take_current_completion();
    let mut remaining = (length != 0).then_some(length);
    stream::poll_fn(move |cx| {
        let chunk = std::task::ready!(Pin::new(&mut reader).poll_next(cx));
        match &chunk {
            Some(Ok(bytes)) => {
                metrics.record_sent_bytes_for_operation_and_backend(operation, INTERNODE_TRANSPORT_BACKEND_TCP_HTTP, bytes.len());
                if let Some(remaining) = &mut remaining {
                    *remaining -= bytes.len();
                    // A Content-Length response may never poll the source EOF.
                    if *remaining == 0
                        && let Some(completion) = completion.take()
                    {
                        completion.complete();
                    }
                }
            }
            None if remaining.is_none() => {
                if let Some(completion) = completion.take() {
                    completion.complete();
                }
            }
            Some(Err(_)) | None => drop(completion.take()),
        }
        Poll::Ready(chunk)
    })
}

fn read_file_stream_buffer_size(length: usize) -> usize {
    if length == 0 {
        DEFAULT_READ_BUFFER_SIZE
    } else {
        length.min(DEFAULT_READ_BUFFER_SIZE)
    }
}

async fn handle_walk_dir(
    req: Request<Incoming>,
    shutdown: Option<CancellationToken>,
    shutdown_grace: Duration,
) -> Response<Body> {
    if req.method() == Method::HEAD {
        return empty_ok();
    }
    if shutdown.as_ref().is_some_and(CancellationToken::is_cancelled) {
        warn!(
            event = EVENT_RPC_REQUEST_REJECTED,
            component = LOG_COMPONENT_INTERNODE_RPC,
            subsystem = LOG_SUBSYSTEM_DIRECTORY_WALK,
            operation = INTERNODE_OPERATION_WALK_DIR,
            result = "rejected",
            status_code = StatusCode::SERVICE_UNAVAILABLE.as_u16(),
            rpc_path = WALK_DIR_PATH,
            method = %req.method(),
            reason = "server_shutting_down",
            "internode rpc request rejected"
        );
        return response_with_status(StatusCode::SERVICE_UNAVAILABLE, "background directory walk unavailable during shutdown");
    }

    let request_url = req.uri().to_string();
    let request_method = req.method().clone();
    let stream_auth_version = negotiate_stream_response_auth_version(req.headers());
    let query = match parse_query::<WalkDirQuery>(&req) {
        Ok(query) => query,
        Err(response) => return *response,
    };
    let stream_auth_nonce =
        match parse_stream_response_auth(query.stream_auth.as_deref(), query.stream_auth_nonce, *STREAM_RESPONSE_AUTH_STRICT) {
            Ok(nonce) => nonce,
            Err(err) => {
                log_internode_rpc_response_failure!(
                    StatusCode::FORBIDDEN,
                    req.uri().path(),
                    &request_method,
                    Some(INTERNODE_OPERATION_WALK_DIR),
                    "stream_response_auth_invalid",
                    "rejected",
                    Some(("disk", query.disk.as_str())),
                    Some(&err)
                );
                return response_with_status(StatusCode::FORBIDDEN, format!("invalid stream response auth: {err}"));
            }
        };
    let disk = match find_local_disk_by_ref_for_rpc(&query.disk).await {
        Ok(disk) => disk,
        Err(_) => return response_with_status(StatusCode::SERVICE_UNAVAILABLE, "background storage admission deferred"),
    };
    let Some(disk) = disk else {
        warn!(
            event = EVENT_RPC_REQUEST_REJECTED,
            component = LOG_COMPONENT_INTERNODE_RPC,
            subsystem = LOG_SUBSYSTEM_DIRECTORY_WALK,
            operation = INTERNODE_OPERATION_WALK_DIR,
            result = "rejected",
            status_code = StatusCode::BAD_REQUEST.as_u16(),
            rpc_path = req.uri().path(),
            method = %req.method(),
            reason = "disk_not_found",
            disk = %query.disk,
            "internode rpc request rejected"
        );
        return response_with_status(StatusCode::BAD_REQUEST, "disk not found");
    };

    let body = match Limited::new(req.into_body(), MAX_ADMIN_REQUEST_BODY_SIZE).collect().await {
        Ok(body) => body.to_bytes(),
        Err(e) => {
            let message = format!("read body err {e}");
            log_internode_rpc_response_failure!(
                StatusCode::PAYLOAD_TOO_LARGE,
                WALK_DIR_PATH,
                &Method::GET,
                Some(INTERNODE_OPERATION_WALK_DIR),
                "request_body_read_failed",
                "rejected",
                Some(("disk", query.disk.as_str())),
                Some(&e)
            );
            return response_with_status(StatusCode::PAYLOAD_TOO_LARGE, message);
        }
    };
    // RUSTFS_COMPAT_TODO(rustfs-4648): old clients retry terminal stream failures on an already-used writer. Remove after every supported peer version advertises walk-dir stream completion v1.
    let propagate_completion_errors = match validate_walk_dir_completion_request(&query, &body) {
        Some(propagate_completion_errors) => propagate_completion_errors,
        None => {
            warn!(
                event = EVENT_RPC_REQUEST_REJECTED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem = LOG_SUBSYSTEM_DIRECTORY_WALK,
                operation = INTERNODE_OPERATION_WALK_DIR,
                result = "rejected",
                status_code = StatusCode::FORBIDDEN.as_u16(),
                rpc_path = WALK_DIR_PATH,
                method = %Method::GET,
                reason = "request_body_digest_mismatch",
                "internode rpc request rejected"
            );
            return response_with_status(StatusCode::FORBIDDEN, "invalid request body digest");
        }
    };

    let args: WalkDirOptions = match serde_json::from_slice(&body) {
        Ok(args) => args,
        Err(e) => {
            let message = format!("unmarshal body err {e}");
            warn!(
                event = EVENT_RPC_REQUEST_REJECTED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem = LOG_SUBSYSTEM_DIRECTORY_WALK,
                operation = INTERNODE_OPERATION_WALK_DIR,
                result = "rejected",
                status_code = StatusCode::BAD_REQUEST.as_u16(),
                rpc_path = WALK_DIR_PATH,
                method = %Method::GET,
                reason = "request_body_decode_failed",
                disk = %query.disk,
                error = %e,
                "internode rpc request rejected"
            );
            return response_with_status(StatusCode::BAD_REQUEST, message);
        }
    };

    let log_disk = query.disk.clone();
    let log_bucket = args.bucket.clone();
    let log_base_dir = args.base_dir.clone();
    let log_recursive = args.recursive;
    let log_report_notfound = args.report_notfound;
    let log_filter_prefix = args.filter_prefix.clone();
    let log_forward_to = args.forward_to.clone();
    let log_limit = args.limit;
    let log_disk_id = args.disk_id.clone();
    let log_skip_total_timeout = args.skip_total_timeout;
    // Only callers requesting missing-path reporting need a typed pre-stream status.
    let preflight_missing_path_error = propagate_completion_errors && args.report_notfound;
    runtime_sources::current_internode_metrics()
        .record_incoming_request_for_operation_and_backend(INTERNODE_OPERATION_WALK_DIR, INTERNODE_TRANSPORT_BACKEND_TCP_HTTP);

    let stream_auth = stream_auth_nonce.map(|nonce| StreamResponseAuthContext {
        domain: StreamResponseAuthDomain::WalkDir,
        version: response_framing(query.stream_auth.as_deref(), stream_auth_version),
        url: request_url,
        method: request_method,
        nonce,
    });
    let stream_auth_header = stream_auth.as_ref().map(|auth| auth.version.header_value());
    let body = walk_dir_response_body_with_auth_and_shutdown(
        propagate_completion_errors,
        preflight_missing_path_error,
        stream_auth,
        shutdown,
        shutdown_grace,
        move |mut writer| async move {
            walk_dir_with_legacy_meta_fallback(&disk, args, &mut writer)
                .await
                .map_err(|e| {
                    warn!(
                        event = EVENT_RPC_BACKGROUND_TASK_FAILED,
                        component = LOG_COMPONENT_INTERNODE_RPC,
                        subsystem = LOG_SUBSYSTEM_DIRECTORY_WALK,
                        operation = INTERNODE_OPERATION_WALK_DIR,
                        result = "failed",
                        disk = %log_disk,
                        bucket = %log_bucket,
                        base_dir = %log_base_dir,
                        recursive = log_recursive,
                        report_notfound = log_report_notfound,
                        filter_prefix = ?log_filter_prefix,
                        forward_to = ?log_forward_to,
                        limit = log_limit,
                        disk_id = %log_disk_id,
                        skip_total_timeout = log_skip_total_timeout,
                        error = %e,
                        "internode rpc background task failed"
                    );
                    e
                })
        },
    )
    .await;

    let body = match body {
        Ok(body) => body,
        Err(error) => return response_with_disk_error(&error, error.to_string()),
    };

    let mut builder = Response::builder().status(StatusCode::OK);
    if let Some(header_value) = stream_auth_header {
        builder = builder.header(STREAM_RESPONSE_AUTH_HEADER, header_value);
    }
    builder.body(body).expect("failed to build walk dir response")
}

fn legacy_meta_bucket_alias(volume: &str) -> Option<String> {
    if volume == MIGRATING_META_BUCKET {
        return Some(RUSTFS_META_BUCKET.to_string());
    }
    volume
        .strip_prefix(MIGRATING_META_BUCKET)
        .filter(|rest| rest.starts_with('/'))
        .map(|rest| format!("{RUSTFS_META_BUCKET}{rest}"))
}

fn legacy_meta_alias_can_retry(error: &DiskError, volume: &str) -> bool {
    matches!(error, DiskError::FileNotFound | DiskError::VolumeNotFound) && legacy_meta_bucket_alias(volume).is_some()
}

pub(super) async fn read_file_stream_with_legacy_meta_fallback(
    disk: &DiskStore,
    volume: &str,
    path: &str,
    offset: usize,
    length: usize,
) -> Result<FileReader, DiskError> {
    match disk.read_file_stream(volume, path, offset, length).await {
        Ok(file) => Ok(file),
        // A legacy format is migration evidence. Substituting the RustFS
        // format would grant remote peers authority they did not establish.
        Err(error)
            if !(volume == MIGRATING_META_BUCKET && path == "format.json") && legacy_meta_alias_can_retry(&error, volume) =>
        {
            let alias = legacy_meta_bucket_alias(volume).expect("legacy meta alias checked before retry");
            disk.read_file_stream(&alias, path, offset, length).await
        }
        Err(error) => Err(error),
    }
}

async fn read_file_mmap_copy_with_legacy_meta_fallback(
    disk: &DiskStore,
    volume: &str,
    path: &str,
    offset: usize,
    length: usize,
) -> Result<Bytes, DiskError> {
    match disk
        .read_file_mmap_copy(volume, path, offset, length)
        .await
        .map_err(normalize_mmap_read_disk_error)
    {
        Ok(bytes) => Ok(bytes),
        Err(error)
            if !(volume == MIGRATING_META_BUCKET && path == "format.json") && legacy_meta_alias_can_retry(&error, volume) =>
        {
            let alias = legacy_meta_bucket_alias(volume).expect("legacy meta alias checked before retry");
            disk.read_file_mmap_copy(&alias, path, offset, length)
                .await
                .map_err(normalize_mmap_read_disk_error)
        }
        Err(error) => Err(error),
    }
}

async fn walk_dir_with_legacy_meta_fallback<W: tokio::io::AsyncWrite + Unpin + Send>(
    disk: &DiskStore,
    args: WalkDirOptions,
    writer: &mut W,
) -> Result<(), DiskError> {
    let original_bucket = args.bucket.clone();
    match disk.walk_dir(args.clone(), writer).await {
        Ok(()) => Ok(()),
        Err(error) if legacy_meta_alias_can_retry(&error, &original_bucket) => {
            let mut retry_args = args;
            retry_args.bucket = legacy_meta_bucket_alias(&original_bucket).expect("legacy meta alias checked before retry");
            disk.walk_dir(retry_args, writer).await
        }
        Err(error) => Err(error),
    }
}

async fn handle_ns_scanner(req: Request<Incoming>, shutdown: Option<CancellationToken>) -> Response<Body> {
    if shutdown.as_ref().is_some_and(CancellationToken::is_cancelled) {
        warn!(
            event = EVENT_RPC_REQUEST_REJECTED,
            component = LOG_COMPONENT_INTERNODE_RPC,
            subsystem = LOG_SUBSYSTEM_NAMESPACE_SCANNER,
            operation = INTERNODE_OPERATION_NS_SCANNER,
            result = "rejected",
            status_code = StatusCode::SERVICE_UNAVAILABLE.as_u16(),
            rpc_path = NS_SCANNER_PATH,
            method = %Method::POST,
            reason = "server_shutting_down",
            "internode rpc request rejected"
        );
        return response_with_status(StatusCode::SERVICE_UNAVAILABLE, "namespace scanner unavailable during server shutdown");
    }
    let query = match parse_query::<NsScannerQuery>(&req) {
        Ok(query) => query,
        Err(response) => return *response,
    };
    if !ns_scanner_server_epoch_matches(query.ns_scanner_server_epoch) {
        warn!(
            event = EVENT_RPC_REQUEST_REJECTED,
            component = LOG_COMPONENT_INTERNODE_RPC,
            subsystem = LOG_SUBSYSTEM_NAMESPACE_SCANNER,
            operation = INTERNODE_OPERATION_NS_SCANNER,
            result = "rejected",
            status_code = StatusCode::CONFLICT.as_u16(),
            rpc_path = NS_SCANNER_PATH,
            method = %Method::POST,
            reason = "server_epoch_mismatch",
            "internode rpc request rejected"
        );
        return response_with_status(StatusCode::CONFLICT, "namespace scanner server epoch is stale");
    }
    let disk = match tokio::time::timeout(NS_SCANNER_PREFLIGHT_TIMEOUT, find_local_disk_by_ref_for_scanner_rpc(&query.disk)).await
    {
        Ok(Ok(disk)) => disk,
        Ok(Err(_)) | Err(_) => {
            return response_with_status(StatusCode::SERVICE_UNAVAILABLE, "background storage admission deferred");
        }
    };
    let Some(disk) = disk else {
        warn!(
            event = EVENT_RPC_REQUEST_REJECTED,
            component = LOG_COMPONENT_INTERNODE_RPC,
            subsystem = LOG_SUBSYSTEM_NAMESPACE_SCANNER,
            operation = INTERNODE_OPERATION_NS_SCANNER,
            result = "rejected",
            status_code = StatusCode::BAD_REQUEST.as_u16(),
            rpc_path = NS_SCANNER_PATH,
            method = %Method::POST,
            reason = "disk_not_found",
            disk = %query.disk,
            "internode rpc request rejected"
        );
        return response_with_status(StatusCode::BAD_REQUEST, "disk not found");
    };
    if let Err(err) = rustfs_scanner::preflight_remote_scanner_request(
        disk.as_ref(),
        query.ns_scanner_session_id,
        query.ns_scanner_cycle,
        query.ns_scanner_leader_epoch,
        query.ns_scanner_session_sequence,
    ) {
        let (status, reason, message) = remote_scanner_claim_rejection(&err);
        warn!(
            event = EVENT_RPC_REQUEST_REJECTED,
            component = LOG_COMPONENT_INTERNODE_RPC,
            subsystem = LOG_SUBSYSTEM_NAMESPACE_SCANNER,
            operation = INTERNODE_OPERATION_NS_SCANNER,
            result = "rejected",
            status_code = status.as_u16(),
            rpc_path = NS_SCANNER_PATH,
            method = %Method::POST,
            reason,
            disk = %query.disk,
            error = %err,
            "internode rpc request rejected"
        );
        return response_with_status(status, message);
    }
    if let Err(err) =
        rustfs_scanner::validate_remote_scanner_request_fence(query.ns_scanner_cycle, query.ns_scanner_leader_epoch).await
    {
        warn!(
            event = EVENT_RPC_REQUEST_REJECTED,
            component = LOG_COMPONENT_INTERNODE_RPC,
            subsystem = LOG_SUBSYSTEM_NAMESPACE_SCANNER,
            operation = INTERNODE_OPERATION_NS_SCANNER,
            result = "rejected",
            status_code = StatusCode::CONFLICT.as_u16(),
            rpc_path = NS_SCANNER_PATH,
            method = %Method::POST,
            reason = "scanner_cycle_mismatch",
            disk = %query.disk,
            error = %err,
            "internode rpc request rejected"
        );
        return response_with_status(StatusCode::CONFLICT, "namespace scanner cycle does not match persisted state");
    }
    // Acquire the per-disk permit before reading the request body. This bounds
    // slow or duplicated authenticated uploads to one request per physical disk;
    // dropping the request on timeout releases the permit without consuming its
    // replay sequence.
    let admission = match rustfs_scanner::admit_remote_scanner_request(disk.as_ref()) {
        Ok(admission) => admission,
        Err(rustfs_scanner::ScannerError::RemoteDiskBusy) => {
            warn!(
                event = EVENT_RPC_REQUEST_REJECTED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem = LOG_SUBSYSTEM_NAMESPACE_SCANNER,
                operation = INTERNODE_OPERATION_NS_SCANNER,
                result = "rejected",
                status_code = StatusCode::TOO_MANY_REQUESTS.as_u16(),
                rpc_path = NS_SCANNER_PATH,
                method = %Method::POST,
                reason = "disk_scan_already_active",
                disk = %query.disk,
                "internode rpc request rejected"
            );
            return response_with_status(StatusCode::TOO_MANY_REQUESTS, "namespace scanner disk is already active");
        }
        Err(err) => {
            let (status, reason, message) = remote_scanner_claim_rejection(&err);
            warn!(
                event = EVENT_RPC_REQUEST_REJECTED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem = LOG_SUBSYSTEM_NAMESPACE_SCANNER,
                operation = INTERNODE_OPERATION_NS_SCANNER,
                result = "rejected",
                status_code = status.as_u16(),
                rpc_path = NS_SCANNER_PATH,
                method = %Method::POST,
                reason,
                disk = %query.disk,
                error = %err,
                "internode rpc request rejected"
            );
            return response_with_status(status, message);
        }
    };
    let body = match tokio::time::timeout(
        NS_SCANNER_REQUEST_BODY_TIMEOUT,
        Limited::new(req.into_body(), rustfs_scanner::NS_SCANNER_MAX_REQUEST_BODY_SIZE).collect(),
    )
    .await
    {
        Ok(Ok(body)) => body.to_bytes(),
        Ok(Err(err)) => {
            log_internode_rpc_response_failure!(
                StatusCode::PAYLOAD_TOO_LARGE,
                NS_SCANNER_PATH,
                &Method::POST,
                Some(INTERNODE_OPERATION_NS_SCANNER),
                "request_body_read_failed",
                "rejected",
                Some(("disk", query.disk.as_str())),
                Some(&err)
            );
            return response_with_status(StatusCode::PAYLOAD_TOO_LARGE, "namespace scanner request body is too large");
        }
        Err(_) => {
            warn!(
                event = EVENT_RPC_REQUEST_REJECTED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem = LOG_SUBSYSTEM_NAMESPACE_SCANNER,
                operation = INTERNODE_OPERATION_NS_SCANNER,
                result = "rejected",
                status_code = StatusCode::REQUEST_TIMEOUT.as_u16(),
                rpc_path = NS_SCANNER_PATH,
                method = %Method::POST,
                reason = "request_body_timeout",
                disk = %query.disk,
                "internode rpc request rejected"
            );
            return response_with_status(StatusCode::REQUEST_TIMEOUT, "namespace scanner request body timed out");
        }
    };

    if !verify_ns_scanner_body_digest(&query, &body) {
        warn!(
            event = EVENT_RPC_REQUEST_REJECTED,
            component = LOG_COMPONENT_INTERNODE_RPC,
            subsystem = LOG_SUBSYSTEM_NAMESPACE_SCANNER,
            operation = INTERNODE_OPERATION_NS_SCANNER,
            result = "rejected",
            status_code = StatusCode::FORBIDDEN.as_u16(),
            rpc_path = NS_SCANNER_PATH,
            method = %Method::POST,
            reason = "request_body_digest_mismatch",
            disk = %query.disk,
            "internode rpc request rejected"
        );
        return response_with_status(StatusCode::FORBIDDEN, "invalid request body digest");
    }

    let request = match rustfs_scanner::decode_remote_scanner_request(&body) {
        Ok(request) => request,
        Err(err) => {
            warn!(
                event = EVENT_RPC_REQUEST_REJECTED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem = LOG_SUBSYSTEM_NAMESPACE_SCANNER,
                operation = INTERNODE_OPERATION_NS_SCANNER,
                result = "rejected",
                status_code = StatusCode::BAD_REQUEST.as_u16(),
                rpc_path = NS_SCANNER_PATH,
                method = %Method::POST,
                reason = "request_body_decode_failed",
                disk = %query.disk,
                error = %err,
                "internode rpc request rejected"
            );
            return response_with_status(StatusCode::BAD_REQUEST, "invalid namespace scanner request");
        }
    };
    if !rustfs_scanner::remote_scanner_request_matches_envelope(
        &request,
        query.ns_scanner_request_id,
        query.ns_scanner_server_epoch,
        query.ns_scanner_session_id,
        query.ns_scanner_session_sequence,
        query.ns_scanner_cycle,
        query.ns_scanner_leader_epoch,
    ) {
        warn!(
            event = EVENT_RPC_REQUEST_REJECTED,
            component = LOG_COMPONENT_INTERNODE_RPC,
            subsystem = LOG_SUBSYSTEM_NAMESPACE_SCANNER,
            operation = INTERNODE_OPERATION_NS_SCANNER,
            result = "rejected",
            status_code = StatusCode::FORBIDDEN.as_u16(),
            rpc_path = NS_SCANNER_PATH,
            method = %Method::POST,
            reason = "request_envelope_mismatch",
            disk = %query.disk,
            "internode rpc request rejected"
        );
        return response_with_status(StatusCode::FORBIDDEN, "namespace scanner request envelope mismatch");
    }
    if let Err(err) = rustfs_scanner::claim_remote_scanner_request(
        disk.as_ref(),
        query.ns_scanner_session_id,
        query.ns_scanner_cycle,
        query.ns_scanner_leader_epoch,
        query.ns_scanner_session_sequence,
    ) {
        let (status, reason, message) = remote_scanner_claim_rejection(&err);
        warn!(
            event = EVENT_RPC_REQUEST_REJECTED,
            component = LOG_COMPONENT_INTERNODE_RPC,
            subsystem = LOG_SUBSYSTEM_NAMESPACE_SCANNER,
            operation = INTERNODE_OPERATION_NS_SCANNER,
            result = "rejected",
            status_code = status.as_u16(),
            rpc_path = NS_SCANNER_PATH,
            method = %Method::POST,
            reason,
            disk = %query.disk,
            error = %err,
            "internode rpc request rejected"
        );
        return response_with_status(status, message);
    }

    let metrics = runtime_sources::current_internode_metrics();
    metrics
        .record_incoming_request_for_operation_and_backend(INTERNODE_OPERATION_NS_SCANNER, INTERNODE_TRANSPORT_BACKEND_TCP_HTTP);
    metrics.record_recv_bytes_for_operation_and_backend(
        INTERNODE_OPERATION_NS_SCANNER,
        INTERNODE_TRANSPORT_BACKEND_TCP_HTTP,
        body.len(),
    );

    let log_disk = query.disk;
    let response_body = ns_scanner_response_body_with_shutdown(shutdown, move |writer, disconnect| async move {
        let _admission = admission;
        let memory = writer.memory_budget();
        rustfs_scanner::serve_remote_scanner_request_with_memory(disk, request, writer, disconnect, memory)
            .await
            .map_err(|err| {
                error!(
                    event = EVENT_RPC_BACKGROUND_TASK_FAILED,
                    component = LOG_COMPONENT_INTERNODE_RPC,
                    subsystem = LOG_SUBSYSTEM_NAMESPACE_SCANNER,
                    operation = INTERNODE_OPERATION_NS_SCANNER,
                    result = "failed",
                    disk = %log_disk,
                    error = %err,
                    "internode rpc background task failed"
                );
                io::Error::other("remote namespace scanner failed")
            })
    });

    let mut response = Response::new(response_body);
    response
        .headers_mut()
        .insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/msgpack"));
    response
}

fn remote_scanner_claim_rejection(error: &rustfs_scanner::ScannerError) -> (StatusCode, &'static str, &'static str) {
    match error {
        rustfs_scanner::ScannerError::RemoteRequestReplay => {
            (StatusCode::CONFLICT, "request_replay", "namespace scanner request was already accepted")
        }
        rustfs_scanner::ScannerError::RemoteReplayCapacity => (
            StatusCode::TOO_MANY_REQUESTS,
            "replay_capacity",
            "namespace scanner request capacity is temporarily exhausted",
        ),
        _ => (
            StatusCode::SERVICE_UNAVAILABLE,
            "replay_state_unavailable",
            "namespace scanner replay state is unavailable",
        ),
    }
}

#[cfg(test)]
async fn walk_dir_response_body<F, Fut>(
    propagate_completion_errors: bool,
    preflight_missing_path_error: bool,
    producer: F,
) -> Result<Body, DiskError>
where
    F: FnOnce(BackgroundPipeWriter) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), DiskError>> + Send + 'static,
{
    walk_dir_response_body_with_auth(propagate_completion_errors, preflight_missing_path_error, None, producer).await
}

fn wrap_walk_dir_body<S>(stream: S, stream_auth: Option<StreamResponseAuthContext>) -> Body
where
    S: Stream<Item = io::Result<Bytes>> + Send + Sync + 'static,
{
    match stream_auth {
        Some(auth) => Body::from_stream(AuthenticatedResponseStream::new(stream, auth)),
        None => Body::from_stream(stream),
    }
}

#[cfg(test)]
async fn walk_dir_response_body_with_auth<F, Fut>(
    propagate_completion_errors: bool,
    preflight_missing_path_error: bool,
    stream_auth: Option<StreamResponseAuthContext>,
    producer: F,
) -> Result<Body, DiskError>
where
    F: FnOnce(BackgroundPipeWriter) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), DiskError>> + Send + 'static,
{
    walk_dir_response_body_with_auth_and_shutdown(
        propagate_completion_errors,
        preflight_missing_path_error,
        stream_auth,
        None,
        Duration::ZERO,
        producer,
    )
    .await
}

/// Grace window granted to in-flight foreground `walk_dir` streams once HTTP server
/// shutdown begins. This leaves time for the connection to drain within the
/// default listener budget. Shorter configured budgets may abort the connection first.
const FOREGROUND_WALK_DIR_SHUTDOWN_GRACE: Duration = Duration::from_secs(7);

async fn walk_dir_response_body_with_auth_and_shutdown<F, Fut>(
    propagate_completion_errors: bool,
    preflight_missing_path_error: bool,
    stream_auth: Option<StreamResponseAuthContext>,
    shutdown: Option<CancellationToken>,
    shutdown_grace: Duration,
    producer: F,
) -> Result<Body, DiskError>
where
    F: FnOnce(BackgroundPipeWriter) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), DiskError>> + Send + 'static,
{
    let (reader, writer) = background_pipe(DEFAULT_READ_BUFFER_SIZE);
    let reader = BackgroundReaderStream::with_capacity(reader, DEFAULT_READ_BUFFER_SIZE);
    let (mut completion_tx, completion_rx) = oneshot::channel();
    let resource_context = RemoteBackgroundIo::take_current();
    spawn_traced(with_remote_background_io(resource_context, async move {
        let shutdown_fut = async {
            match shutdown.as_ref() {
                Some(token) => {
                    token.cancelled().await;
                    if !shutdown_grace.is_zero() {
                        tokio::time::sleep(shutdown_grace).await;
                    }
                }
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            result = producer(writer) => {
                if result.is_err() {
                    RemoteBackgroundIo::discard_current_progress();
                }
                let _ = completion_tx.send(result);
            }
            _ = completion_tx.closed() => RemoteBackgroundIo::discard_current_progress(),
            _ = shutdown_fut => {
                RemoteBackgroundIo::discard_current_progress();
                let _ = completion_tx.send(Err(DiskError::Io(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    "remote walk_dir aborted by server shutdown",
                ))));
            }
        }
    }));

    let metrics = runtime_sources::current_internode_metrics();
    let stream = reader.map_ok(move |bytes| {
        metrics.record_sent_bytes_for_operation_and_backend(
            INTERNODE_OPERATION_WALK_DIR,
            INTERNODE_TRANSPORT_BACKEND_TCP_HTTP,
            bytes.len(),
        );
        bytes
    });
    let mut stream = Box::pin(stream);
    if !preflight_missing_path_error {
        let stream = append_walk_dir_completion(stream, completion_rx, propagate_completion_errors);
        return Ok(wrap_walk_dir_body(stream, stream_auth));
    }

    // Keep the first chunk bounded in memory so a missing-path error can use
    // the typed HTTP error headers before the response status is committed.
    match stream.next().await {
        Some(Ok(first_bytes)) => {
            let stream = stream::once(async move { Ok(first_bytes) }).chain(stream);
            let stream = append_walk_dir_completion(stream, completion_rx, propagate_completion_errors);
            Ok(wrap_walk_dir_body(stream, stream_auth))
        }
        Some(Err(first_error)) => {
            let stream = stream::once(async move { Err(first_error) }).chain(stream);
            let stream = append_walk_dir_completion(stream, completion_rx, propagate_completion_errors);
            Ok(wrap_walk_dir_body(stream, stream_auth))
        }
        None => match completion_rx.await {
            Ok(Ok(())) => match stream_auth {
                Some(auth) => {
                    let sealer = StreamResponseAuthSealer::new(auth.version, auth.domain, &auth.url, &auth.method, auth.nonce)
                        .map_err(DiskError::other)?;
                    let eof = sealer.encode_eof_frame(0, 0).map_err(DiskError::other)?;
                    Ok(Body::from(Bytes::copy_from_slice(&eof)))
                }
                None => Ok(Body::empty()),
            },
            Ok(Err(DiskError::Io(ref io_err))) if io_err.kind() == io::ErrorKind::ConnectionAborted => {
                Ok(walk_dir_error_body("remote walk_dir aborted by server shutdown"))
            }
            Ok(Err(error)) if propagate_completion_errors => match error {
                DiskError::FileNotFound | DiskError::VolumeNotFound => Err(error),
                _ => Ok(walk_dir_error_body("remote walk_dir failed")),
            },
            Err(_) if propagate_completion_errors => Ok(walk_dir_error_body("remote walk_dir task ended without a result")),
            Ok(Err(_)) | Err(_) => Ok(Body::empty()),
        },
    }
}

fn walk_dir_error_body(message: &'static str) -> Body {
    let stream = stream::once(async move { Err(io::Error::other(message)) });
    Body::from_stream(stream)
}

fn append_walk_dir_completion<S>(
    stream: S,
    completion_rx: oneshot::Receiver<Result<(), DiskError>>,
    propagate_completion_errors: bool,
) -> impl Stream<Item = io::Result<Bytes>>
where
    S: Stream<Item = io::Result<Bytes>>,
{
    stream.chain(
        stream::once(async move {
            match completion_rx.await {
                Ok(Ok(())) => None,
                Ok(Err(DiskError::Io(io_err))) if io_err.kind() == io::ErrorKind::ConnectionAborted => Some(Err(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    "remote walk_dir aborted by server shutdown",
                ))),
                Ok(Err(_)) if propagate_completion_errors => Some(Err(io::Error::other("remote walk_dir failed"))),
                Err(_) if propagate_completion_errors => {
                    Some(Err(io::Error::other("remote walk_dir task ended without a result")))
                }
                Ok(Err(_)) | Err(_) => None,
            }
        })
        .filter_map(std::future::ready),
    )
}

#[cfg(test)]
fn ns_scanner_response_body<F, Fut>(producer: F) -> Body
where
    F: FnOnce(BackgroundPipeWriter, CancellationToken) -> Fut + Send + 'static,
    Fut: Future<Output = io::Result<()>> + Send + 'static,
{
    ns_scanner_response_body_with_shutdown(None, producer)
}

fn ns_scanner_response_body_with_shutdown<F, Fut>(shutdown: Option<CancellationToken>, producer: F) -> Body
where
    F: FnOnce(BackgroundPipeWriter, CancellationToken) -> Fut + Send + 'static,
    Fut: Future<Output = io::Result<()>> + Send + 'static,
{
    let (reader, writer) = background_pipe(NS_SCANNER_STREAM_BUFFER_SIZE);
    let reader = BackgroundReaderStream::with_capacity(reader, NS_SCANNER_STREAM_BUFFER_SIZE);
    let (mut completion_tx, completion_rx) = oneshot::channel();
    let disconnect = CancellationToken::new();
    // Scanner reacquires each operation outside its cache lease. Carrying the
    // preflight node unit into that scheduler would deadlock at capacity one.
    drop(RemoteBackgroundIo::take_current());
    spawn_traced(async move {
        let producer = producer(writer, disconnect.clone());
        tokio::pin!(producer);
        let shutdown_fut = async {
            match shutdown.as_ref() {
                Some(token) => token.cancelled().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            result = &mut producer => {
                let _ = completion_tx.send(result);
            }
            _ = completion_tx.closed() => {
                disconnect.cancel();
                let _ = producer.await;
            }
            _ = shutdown_fut => {
                disconnect.cancel();
                let _ = tokio::time::timeout(NS_SCANNER_SERVER_SHUTDOWN_GRACE, &mut producer).await;
                let _ = completion_tx.send(Err(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    "remote namespace scanner aborted by server shutdown",
                )));
            }
        }
    });

    let metrics = runtime_sources::current_internode_metrics();
    let stream = reader.map_ok(move |bytes| {
        metrics.record_sent_bytes_for_operation_and_backend(
            INTERNODE_OPERATION_NS_SCANNER,
            INTERNODE_TRANSPORT_BACKEND_TCP_HTTP,
            bytes.len(),
        );
        bytes
    });
    let completion = stream::once(async move {
        match completion_rx.await {
            Ok(Ok(())) => None,
            Ok(Err(err)) => Some(Err(err)),
            Err(err) => Some(Err(io::Error::other(format!(
                "remote namespace scanner task ended without a result: {err}"
            )))),
        }
    })
    .filter_map(std::future::ready);

    Body::from_stream(stream.chain(completion))
}

fn put_file_target_lock(disk: &DiskStore, query: &PutFileQuery) -> Arc<Mutex<()>> {
    let disk_addr = (Arc::as_ptr(disk) as usize).to_ne_bytes();
    let vol_bytes = query.volume.as_bytes();
    let vol_len = (vol_bytes.len() as u64).to_ne_bytes();
    let path_bytes = query.path.as_bytes();
    let total_len = disk_addr.len() + vol_len.len() + vol_bytes.len() + path_bytes.len();

    let mut stack_buf = [0u8; 512];
    if total_len <= stack_buf.len() {
        let mut pos = 0;
        stack_buf[pos..pos + disk_addr.len()].copy_from_slice(&disk_addr);
        pos += disk_addr.len();
        stack_buf[pos..pos + vol_len.len()].copy_from_slice(&vol_len);
        pos += vol_len.len();
        stack_buf[pos..pos + vol_bytes.len()].copy_from_slice(vol_bytes);
        pos += vol_bytes.len();
        stack_buf[pos..pos + path_bytes.len()].copy_from_slice(path_bytes);
        return PUT_FILE_TARGET_LOCKS.get_or_create(&stack_buf[..total_len]);
    }

    let mut heap_key = Vec::with_capacity(total_len);
    heap_key.extend_from_slice(&disk_addr);
    heap_key.extend_from_slice(&vol_len);
    heap_key.extend_from_slice(vol_bytes);
    heap_key.extend_from_slice(path_bytes);
    PUT_FILE_TARGET_LOCKS.get_or_create(&heap_key)
}

async fn remove_put_file_staging(disk: &DiskStore, volume: &str, path: &str) -> Result<(), BoxError> {
    disk.delete(
        volume,
        path,
        DeleteOptions {
            immediate: true,
            ..Default::default()
        },
    )
    .await
    .map_err(Into::into)
}

pub(super) fn write_authenticated_put_file<S, E>(
    disk: &DiskStore,
    body: S,
    query: &PutFileQuery,
    nonce: uuid::Uuid,
    url: &str,
) -> impl Future<Output = Result<u64, (&'static str, BoxError)>>
where
    S: futures::TryStream<Ok = Bytes, Error = E> + Unpin,
    E: Into<BoxError>,
{
    write_staged_put_file(disk, body, query, StagedWriteAuth::Signed { nonce, url })
}

#[derive(Clone, Copy)]
enum StagedWriteAuth<'a> {
    Signed {
        nonce: uuid::Uuid,
        url: &'a str,
    },
    #[cfg(feature = "internode-transport")]
    VerifiedStream,
}

async fn write_staged_put_file<S, E>(
    disk: &DiskStore,
    body: S,
    query: &PutFileQuery,
    auth: StagedWriteAuth<'_>,
) -> Result<u64, (&'static str, BoxError)>
where
    S: futures::TryStream<Ok = Bytes, Error = E> + Unpin,
    E: Into<BoxError>,
{
    let target_lock = put_file_target_lock(disk, query);
    let _target_guard = target_lock.lock_owned().await;
    let staging_name = format!(".rustfs-put-{}", uuid::Uuid::new_v4());
    let staging_path = match query.path.rsplit_once('/') {
        Some((parent, _)) => format!("{parent}/{staging_name}"),
        None => staging_name,
    };

    let result = async {
        let staging_size = query.size;
        #[cfg(feature = "internode-transport")]
        let append_size = match auth {
            StagedWriteAuth::VerifiedStream if query.append && query.size > 0 => Some(query.size.unsigned_abs()),
            _ => None,
        };
        // A provider's append length excludes the existing prefix. A positive total-size
        // hint would let the local writer close before it consumes the new payload.
        #[cfg(feature = "internode-transport")]
        let staging_size = if append_size.is_some() { 0 } else { staging_size };
        let mut file = disk
            .create_file("", &query.volume, &staging_path, staging_size)
            .await
            .map_err(|err| ("create_staging", Box::new(err) as BoxError))?;

        if query.append {
            match disk.read_file(&query.volume, &query.path).await {
                Ok(mut source) => {
                    tokio::io::copy(&mut source, &mut file)
                        .await
                        .map_err(|err| ("copy_existing", Box::new(err) as BoxError))?;
                }
                Err(DiskError::FileNotFound) => {}
                Err(err) => return Err(("read_existing", Box::new(err) as BoxError)),
            }
        }

        let copied = match auth {
            StagedWriteAuth::Signed { nonce, url } => {
                write_put_file_body_chunks_to_writer(body, &mut file, query, Some(nonce), url)
                    .await
                    .map_err(BoxError::from)
            }
            #[cfg(feature = "internode-transport")]
            StagedWriteAuth::VerifiedStream => write_verified_chunks(body, &mut file).await,
        }
        .map_err(|err| ("write_body", err))?;
        let size_mismatch = put_body_size_mismatch(query, copied);
        #[cfg(feature = "internode-transport")]
        let size_mismatch = size_mismatch || append_size.is_some_and(|size| size != copied);
        if size_mismatch {
            return Err(("verify_size", Box::new(incomplete_put_file_body(query.size, copied)) as BoxError));
        }
        file.shutdown().await.map_err(|err| ("shutdown", Box::new(err) as BoxError))?;
        drop(file);

        disk.rename_file(&query.volume, &staging_path, &query.volume, &query.path)
            .await
            .map_err(|err| ("publish", Box::new(err) as BoxError))?;
        Ok(copied)
    }
    .await;

    match result {
        Ok(copied) => Ok(copied),
        Err((stage, primary)) => {
            if let Err(cleanup) = remove_put_file_staging(disk, &query.volume, &staging_path).await {
                #[cfg(feature = "internode-transport")]
                if matches!(auth, StagedWriteAuth::VerifiedStream) {
                    // A missing staging file is expected when creation failed. Keep the typed
                    // primary disk error for the peer's quorum and recovery decisions.
                    if !matches!(
                        cleanup.downcast_ref::<DiskError>(),
                        Some(DiskError::FileNotFound | DiskError::VolumeNotFound)
                    ) {
                        log_put_file_failure(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            PUT_FILE_AUTH_STREAM_PATH,
                            "cleanup_staging",
                            query,
                            cleanup.as_ref(),
                        );
                    }
                    return Err((stage, primary));
                }
                return Err((stage, Box::new(PutFileStagingCleanupError { primary, cleanup }) as BoxError));
            }
            Err((stage, primary))
        }
    }
}

#[cfg(feature = "internode-transport")]
async fn write_verified_chunks<S, E, W>(mut body: S, writer: &mut W) -> Result<u64, BoxError>
where
    S: futures::TryStream<Ok = Bytes, Error = E> + Unpin,
    E: Into<BoxError>,
    W: tokio::io::AsyncWrite + Unpin + 'static,
{
    // Keep the provider's registered window alive until the disk writer consumes it.
    let mut copied = 0_u64;
    while let Some(chunk) = body.try_next().await.map_err(Into::<BoxError>::into)? {
        let count = u64::try_from(chunk.len()).map_err(io::Error::other)?;
        flush_put_file_bytes(writer, chunk).await?;
        copied = copied
            .checked_add(count)
            .ok_or_else(|| io::Error::other("stream length overflow"))?;
    }
    Ok(copied)
}

async fn handle_put_file(req: Request<Incoming>, require_auth: bool) -> Response<Body> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let url = req.uri().to_string();
    let query = match parse_query::<PutFileQuery>(&req) {
        Ok(query) => query,
        Err(response) => return *response,
    };
    let auth_nonce = match put_file_auth_nonce(&query) {
        Ok(nonce) => nonce,
        Err(e) => {
            log_internode_rpc_response_failure!(
                StatusCode::FORBIDDEN,
                &path,
                &method,
                Some(INTERNODE_OPERATION_PUT_FILE_STREAM),
                "put_file_auth_invalid",
                "rejected",
                Some(("disk", query.disk.as_str())),
                Some(&e)
            );
            return response_with_status(StatusCode::FORBIDDEN, format!("invalid put_file auth: {e}"));
        }
    };
    if require_auth && auth_nonce.is_none() {
        return response_with_status(StatusCode::FORBIDDEN, "invalid put_file auth: put_file auth required");
    }
    if require_auth && !put_file_server_epoch_accepted(&query, *PUT_FILE_AUTH_STRICT) {
        return response_with_status(StatusCode::CONFLICT, "put_file capability server epoch changed");
    }
    let peer_ip = req.extensions().get::<std::net::SocketAddr>().map(std::net::SocketAddr::ip);
    if let Some(nonce) = auth_nonce
        && let Err(e) = check_and_record_signed_rpc_nonce_for_peer(
            req.headers(),
            nonce,
            &path,
            INTERNODE_OPERATION_PUT_FILE_STREAM,
            INTERNODE_TRANSPORT_BACKEND_TCP_HTTP,
            peer_ip,
        )
    {
        if crate::storage::storage_api::rpc_auth_is_resource_exhausted(&e) {
            return response_with_status(StatusCode::SERVICE_UNAVAILABLE, "RPC replay admission exhausted");
        }
        log_internode_rpc_response_failure!(
            StatusCode::FORBIDDEN,
            &path,
            &method,
            Some(INTERNODE_OPERATION_PUT_FILE_STREAM),
            "put_file_replay_rejected",
            "rejected",
            Some(("disk", query.disk.as_str())),
            Some(&e)
        );
        return response_with_status(StatusCode::FORBIDDEN, format!("invalid put_file auth: {e}"));
    }

    let disk = match find_local_disk_by_ref_for_rpc(&query.disk).await {
        Ok(disk) => disk,
        Err(_) => return response_with_status(StatusCode::SERVICE_UNAVAILABLE, "background storage admission deferred"),
    };
    let Some(disk) = disk else {
        log_internode_rpc_response_failure!(
            StatusCode::BAD_REQUEST,
            &path,
            &method,
            Some(INTERNODE_OPERATION_PUT_FILE_STREAM),
            "disk_not_found",
            "rejected",
            Some(("disk", query.disk.as_str())),
            None
        );
        return response_with_status(StatusCode::BAD_REQUEST, "disk not found");
    };

    if let Some(nonce) = auth_nonce {
        let copied = match write_authenticated_put_file(&disk, req.into_body().into_data_stream(), &query, nonce, &url).await {
            Ok(copied) => copied,
            Err((stage, e)) => {
                return put_file_failure_response(&path, stage, &query, e.as_ref());
            }
        };
        record_put_file_metrics(copied);
        return empty_ok();
    }

    let target_lock = put_file_target_lock(&disk, &query);
    let _target_guard = target_lock.lock_owned().await;

    let mut file = if query.append {
        match disk.append_file(&query.volume, &query.path).await {
            Ok(file) => file,
            Err(e) => {
                return put_file_failure_response(&path, "append", &query, &e);
            }
        }
    } else {
        match disk.create_file("", &query.volume, &query.path, query.size).await {
            Ok(file) => file,
            Err(e) => {
                return put_file_failure_response(&path, "create", &query, &e);
            }
        }
    };

    let copied =
        match write_put_file_body_chunks_to_writer(req.into_body().into_data_stream(), &mut file, &query, auth_nonce, &url).await
        {
            Ok(copied) => copied,
            Err(e) => {
                return put_file_failure_response(&path, "write_body", &query, &e);
            }
        };

    record_put_file_metrics(copied);

    if put_body_size_mismatch(&query, copied) {
        let err = incomplete_put_file_body(query.size, copied);
        return put_file_failure_response(&path, "verify_size", &query, &err);
    }

    if let Err(e) = file.flush().await {
        return put_file_failure_response(&path, "flush", &query, &e);
    }

    empty_ok()
}

fn record_put_file_metrics(copied: u64) {
    let metrics = runtime_sources::current_internode_metrics();
    metrics.record_incoming_request_for_operation_and_backend(
        INTERNODE_OPERATION_PUT_FILE_STREAM,
        INTERNODE_TRANSPORT_BACKEND_TCP_HTTP,
    );
    metrics.record_recv_bytes_for_operation_and_backend(
        INTERNODE_OPERATION_PUT_FILE_STREAM,
        INTERNODE_TRANSPORT_BACKEND_TCP_HTTP,
        usize::try_from(copied).unwrap_or(usize::MAX),
    );
}

#[derive(thiserror::Error, Debug)]
enum PutFileBodyError {
    #[error("{0}")]
    Receive(#[source] BoxError),
    #[error("body size mismatch: expected {expected} bytes, received {received}")]
    Short { expected: i64, received: u64 },
    #[error("put_file auth trailer is incomplete")]
    IncompleteAuthTrailer,
}

#[derive(Debug)]
struct PutFileStagingCleanupError {
    primary: BoxError,
    cleanup: BoxError,
}

impl std::fmt::Display for PutFileStagingCleanupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}; staging cleanup failed: {}", self.primary, self.cleanup)
    }
}

impl std::error::Error for PutFileStagingCleanupError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.primary.as_ref())
    }
}

fn incomplete_put_file_body(expected: i64, received: u64) -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, PutFileBodyError::Short { expected, received })
}

fn put_file_body_receive_error(error: impl Into<BoxError>) -> io::Error {
    io::Error::other(PutFileBodyError::Receive(error.into()))
}

const PUT_FILE_STAGING_MIN_POOL_BYTES: usize = 4 * 1024;
const PUT_FILE_STAGING_POOL_MAX_PER_SHARD: usize = 2;
const PUT_FILE_STAGING_POOL_MAX_BYTES_PER_SHARD: usize = 2 * 1024 * 1024;

static PUT_FILE_STAGING_BUFFER_POOL: LazyLock<rustfs_rio::buffer_pool::ShardedBufferPool<BytesMut>> = LazyLock::new(|| {
    rustfs_rio::buffer_pool::ShardedBufferPool::new(
        PUT_FILE_STAGING_MIN_POOL_BYTES,
        DEFAULT_READ_BUFFER_SIZE,
        PUT_FILE_STAGING_POOL_MAX_PER_SHARD,
        PUT_FILE_STAGING_POOL_MAX_BYTES_PER_SHARD,
    )
});

struct PooledPutFilePendingBuf(BytesMut);

impl PooledPutFilePendingBuf {
    fn new() -> Self {
        Self(BytesMut::new())
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    #[inline]
    fn len(&self) -> usize {
        self.0.len()
    }

    fn push_slice(&mut self, slice: &[u8], target_capacity: usize) {
        if slice.is_empty() {
            return;
        }
        if self.0.is_empty() && self.0.capacity() < target_capacity {
            let previous =
                std::mem::replace(&mut self.0, PUT_FILE_STAGING_BUFFER_POOL.checkout(target_capacity.max(slice.len())));
            PUT_FILE_STAGING_BUFFER_POOL.checkin(previous);
        }
        self.0.extend_from_slice(slice);
    }

    fn take_frozen(&mut self) -> Bytes {
        PUT_FILE_STAGING_BUFFER_POOL.into_pooled_bytes(std::mem::take(&mut self.0))
    }
}

impl Drop for PooledPutFilePendingBuf {
    fn drop(&mut self) {
        PUT_FILE_STAGING_BUFFER_POOL.checkin(std::mem::take(&mut self.0));
    }
}

fn writer_supports_put_file_coalescing<W>(writer: &mut W) -> bool
where
    W: tokio::io::AsyncWrite + Unpin + 'static,
{
    (writer as &mut dyn std::any::Any)
        .downcast_mut::<crate::storage::storage_api::FileWriter>()
        .is_some_and(can_coalesce_file_writer_bytes)
}

async fn flush_put_file_bytes<W>(writer: &mut W, payload: Bytes) -> io::Result<()>
where
    W: tokio::io::AsyncWrite + Unpin + 'static,
{
    if payload.is_empty() {
        return Ok(());
    }
    if let Some(file_writer) = (writer as &mut dyn std::any::Any).downcast_mut::<crate::storage::storage_api::FileWriter>() {
        return write_file_writer_bytes(file_writer, payload).await;
    }
    writer.write_all(&payload).await
}

#[cfg(test)]
async fn write_body_chunks_to_writer<S, E, W>(body: S, writer: &mut W) -> io::Result<u64>
where
    S: futures::TryStream<Ok = Bytes, Error = E> + Unpin,
    E: Into<BoxError>,
    W: tokio::io::AsyncWrite + Unpin + 'static,
{
    let coalesce_enabled = writer_supports_put_file_coalescing(writer);
    write_body_chunks_with_coalescing(body, writer, coalesce_enabled).await
}

async fn write_body_chunks_with_coalescing<S, E, W>(body: S, writer: &mut W, coalesce_enabled: bool) -> io::Result<u64>
where
    S: futures::TryStream<Ok = Bytes, Error = E> + Unpin,
    E: Into<BoxError>,
    W: tokio::io::AsyncWrite + Unpin + 'static,
{
    let mut body = body;
    let mut copied = 0_u64;
    let mut pending = PooledPutFilePendingBuf::new();

    loop {
        let next_chunk = match body.try_next().await {
            Ok(chunk) => chunk,
            Err(err) => {
                if !pending.is_empty() {
                    flush_put_file_bytes(writer, pending.take_frozen()).await?;
                }
                return Err(put_file_body_receive_error(err));
            }
        };
        let Some(bytes) = next_chunk else {
            break;
        };
        if bytes.is_empty() {
            continue;
        }
        copied = copied.saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX));
        if !coalesce_enabled {
            writer.write_all(&bytes).await?;
            continue;
        }
        if pending.is_empty() && bytes.len() >= DEFAULT_READ_BUFFER_SIZE {
            flush_put_file_bytes(writer, bytes).await?;
            continue;
        }
        pending.push_slice(&bytes, DEFAULT_READ_BUFFER_SIZE);

        if pending.len() >= DEFAULT_READ_BUFFER_SIZE {
            flush_put_file_bytes(writer, pending.take_frozen()).await?;
        }
    }

    if !pending.is_empty() {
        flush_put_file_bytes(writer, pending.take_frozen()).await?;
    }

    Ok(copied)
}

async fn write_put_file_body_chunks_to_writer<S, E, W>(
    body: S,
    writer: &mut W,
    query: &PutFileQuery,
    auth_nonce: Option<uuid::Uuid>,
    url: &str,
) -> io::Result<u64>
where
    S: futures::TryStream<Ok = Bytes, Error = E> + Unpin,
    E: Into<BoxError>,
    W: tokio::io::AsyncWrite + Unpin + 'static,
{
    let coalesce_enabled = writer_supports_put_file_coalescing(writer);
    write_put_file_body_chunks_with_coalescing(body, writer, query, auth_nonce, url, coalesce_enabled).await
}

async fn write_put_file_body_chunks_with_coalescing<S, E, W>(
    body: S,
    writer: &mut W,
    query: &PutFileQuery,
    auth_nonce: Option<uuid::Uuid>,
    url: &str,
    coalesce_enabled: bool,
) -> io::Result<u64>
where
    S: futures::TryStream<Ok = Bytes, Error = E> + Unpin,
    E: Into<BoxError>,
    W: tokio::io::AsyncWrite + Unpin + 'static,
{
    let Some(nonce) = auth_nonce else {
        return write_body_chunks_with_coalescing(body, writer, coalesce_enabled).await;
    };

    let expected_size = (!query.append && query.size > 0)
        .then(|| {
            u64::try_from(query.size)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "put_file auth size cannot be represented"))
        })
        .transpose()?;
    let coalesce_target = expected_size
        .and_then(|size| usize::try_from(size).ok())
        .map_or(DEFAULT_READ_BUFFER_SIZE, |size| {
            size.clamp(PUT_FILE_STAGING_MIN_POOL_BYTES, DEFAULT_READ_BUFFER_SIZE)
        });
    let mut body = body;
    let mut remaining = expected_size;
    let mut copied = 0_u64;
    let mut pending = PooledPutFilePendingBuf::new();
    let mut trailer = Vec::with_capacity(PUT_FILE_AUTH_TRAILER_LEN);
    let mut hasher = Sha256Hasher::new();

    loop {
        let next_chunk = match body.try_next().await {
            Ok(chunk) => chunk,
            Err(err) => {
                if !pending.is_empty() {
                    flush_put_file_bytes(writer, pending.take_frozen()).await?;
                }
                return Err(put_file_body_receive_error(err));
            }
        };
        let Some(bytes) = next_chunk else {
            break;
        };
        if let Some(remaining) = remaining.as_mut() {
            let chunk_len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            let data_len = usize::try_from((*remaining).min(chunk_len))
                .map_err(|_| io::Error::other("put_file body length cannot be represented"))?;
            if data_len > 0 {
                hasher.update(&bytes[..data_len]);
                copied = copied
                    .checked_add(
                        u64::try_from(data_len).map_err(|_| io::Error::other("put_file body length cannot be represented"))?,
                    )
                    .ok_or_else(|| io::Error::other("put_file body length overflow"))?;
                *remaining -=
                    u64::try_from(data_len).map_err(|_| io::Error::other("put_file body length cannot be represented"))?;
                if !coalesce_enabled {
                    writer.write_all(&bytes[..data_len]).await?;
                } else if pending.is_empty() && (*remaining == 0 || data_len >= coalesce_target) {
                    flush_put_file_bytes(writer, bytes.slice(..data_len)).await?;
                } else {
                    pending.push_slice(&bytes[..data_len], coalesce_target);
                    if pending.len() >= coalesce_target || *remaining == 0 {
                        flush_put_file_bytes(writer, pending.take_frozen()).await?;
                    }
                }
            }

            if data_len < bytes.len() {
                trailer.extend_from_slice(&bytes[data_len..]);
                if trailer.len() > PUT_FILE_AUTH_TRAILER_LEN {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "put_file auth trailer has trailing data"));
                }
            }
        } else {
            let write_len = trailer
                .len()
                .saturating_add(bytes.len())
                .saturating_sub(PUT_FILE_AUTH_TRAILER_LEN);
            if write_len > 0 {
                let buffered_write_len = write_len.min(trailer.len());
                if buffered_write_len > 0 {
                    if coalesce_enabled {
                        pending.push_slice(&trailer[..buffered_write_len], DEFAULT_READ_BUFFER_SIZE);
                    } else {
                        writer.write_all(&trailer[..buffered_write_len]).await?;
                    }
                    hasher.update(&trailer[..buffered_write_len]);
                    copied = copied
                        .checked_add(
                            u64::try_from(buffered_write_len)
                                .map_err(|_| io::Error::other("put_file body length cannot be represented"))?,
                        )
                        .ok_or_else(|| io::Error::other("put_file body length overflow"))?;
                    trailer = trailer.split_off(buffered_write_len);
                }

                let chunk_write_len = write_len - buffered_write_len;
                if chunk_write_len > 0 {
                    if coalesce_enabled {
                        pending.push_slice(&bytes[..chunk_write_len], DEFAULT_READ_BUFFER_SIZE);
                    } else {
                        writer.write_all(&bytes[..chunk_write_len]).await?;
                    }
                    hasher.update(&bytes[..chunk_write_len]);
                }
                if coalesce_enabled && pending.len() >= DEFAULT_READ_BUFFER_SIZE {
                    flush_put_file_bytes(writer, pending.take_frozen()).await?;
                }
                copied = copied
                    .checked_add(
                        u64::try_from(chunk_write_len)
                            .map_err(|_| io::Error::other("put_file body length cannot be represented"))?,
                    )
                    .ok_or_else(|| io::Error::other("put_file body length overflow"))?;
                trailer.extend_from_slice(&bytes[chunk_write_len..]);
            } else {
                trailer.extend_from_slice(&bytes);
            }
        }
    }

    if !pending.is_empty() {
        flush_put_file_bytes(writer, pending.take_frozen()).await?;
    }

    if remaining.is_some_and(|remaining| remaining != 0) {
        return Err(incomplete_put_file_body(query.size, copied));
    }
    if trailer.len() != PUT_FILE_AUTH_TRAILER_LEN {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, PutFileBodyError::IncompleteAuthTrailer));
    }

    let expected = verify_put_file_auth_trailer(url, &Method::PUT, nonce, &trailer)?;
    let actual = hex_simd::encode_to_string(hasher.finalize(), hex_simd::AsciiCase::Lower);
    if actual != expected {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "put_file body digest mismatch"));
    }
    Ok(copied)
}

fn parse_query<T>(req: &Request<Incoming>) -> Result<T, RpcErrorResponse>
where
    T: DeserializeOwned + Default,
{
    match req.uri().query() {
        Some(query) => from_bytes(query.as_bytes()).map_err(|e| {
            let message = format!("get query failed {e}");
            log_internode_rpc_response_failure!(
                StatusCode::BAD_REQUEST,
                req.uri().path(),
                req.method(),
                internode_http_operation(req.uri().path()),
                "query_parse_failed",
                "rejected",
                None,
                Some(&e)
            );
            Box::new(response_with_status(StatusCode::BAD_REQUEST, message))
        }),
        None => Ok(T::default()),
    }
}

fn empty_ok() -> Response<Body> {
    Response::builder()
        .status(StatusCode::OK)
        .body(Body::empty())
        .expect("failed to build empty ok response")
}

fn response_with_status(status: StatusCode, message: impl Into<String>) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Body::from(Bytes::from(message.into())))
        .expect("failed to build rpc error response")
}

fn response_with_disk_error(error: &DiskError, message: impl Into<String>) -> Response<Body> {
    let disk_error = match error {
        DiskError::FileNotFound => Some(rustfs_rio::INTERNODE_FILE_NOT_FOUND),
        DiskError::VolumeNotFound => Some(rustfs_rio::INTERNODE_VOLUME_NOT_FOUND),
        DiskError::FileCorrupt => Some(rustfs_rio::INTERNODE_FILE_CORRUPT),
        _ => None,
    };
    let mut response = response_with_status(StatusCode::INTERNAL_SERVER_ERROR, message);
    if let Some(disk_error) = disk_error {
        response
            .headers_mut()
            .insert(rustfs_rio::INTERNODE_DISK_ERROR_HEADER, HeaderValue::from_static(disk_error));
    }
    response
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReadFileFailureLog {
    level: tracing::Level,
    status_code: StatusCode,
    result: &'static str,
    reason: &'static str,
}

/// Classifies `read_file_stream` disk errors for server-side observability
/// without altering the HTTP 500 + `x-rustfs-disk-error` wire contract expected
/// by `remote_disk` / `rustfs-rio` readers.
fn classify_read_file_failure_log(error: &DiskError) -> ReadFileFailureLog {
    match error {
        DiskError::FileNotFound | DiskError::VolumeNotFound | DiskError::FileVersionNotFound | DiskError::PathNotFound => {
            ReadFileFailureLog {
                level: tracing::Level::DEBUG,
                status_code: StatusCode::NOT_FOUND,
                result: "not_found",
                reason: "read_file_not_found",
            }
        }
        DiskError::Timeout
        | DiskError::FaultyDisk
        | DiskError::FaultyRemoteDisk
        | DiskError::DiskNotFound
        | DiskError::DiskFull
        | DiskError::TooManyOpenFiles
        | DiskError::DiskOngoingReq => ReadFileFailureLog {
            level: tracing::Level::WARN,
            status_code: StatusCode::SERVICE_UNAVAILABLE,
            result: "unavailable",
            reason: "read_file_unavailable",
        },
        _ => ReadFileFailureLog {
            level: tracing::Level::ERROR,
            status_code: StatusCode::INTERNAL_SERVER_ERROR,
            result: "failed",
            reason: "read_file_failed",
        },
    }
}

fn log_read_file_failure(request_id: &str, rpc_path: &str, method: &Method, query: &ReadFileQuery, error: &DiskError) {
    let classification = classify_read_file_failure_log(error);
    macro_rules! emit_read_file_failure {
        ($level:expr, $message:literal) => {
            tracing::event!(
                $level,
                event = EVENT_RPC_REQUEST_FAILED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem = LOG_SUBSYSTEM_FILE_TRANSFER,
                operation = INTERNODE_OPERATION_READ_FILE_STREAM,
                request_id = %request_id,
                result = classification.result,
                status_code = classification.status_code.as_u16(),
                rpc_path = rpc_path,
                method = %method,
                reason = classification.reason,
                disk = %query.disk,
                volume = %query.volume,
                path = %query.path,
                offset = query.offset,
                length = query.length,
                error = %error,
                $message
            )
        };
    }
    match classification.level {
        tracing::Level::DEBUG => emit_read_file_failure!(tracing::Level::DEBUG, "internode rpc read_file target not found"),
        tracing::Level::WARN => emit_read_file_failure!(tracing::Level::WARN, "internode storage unavailable"),
        _ => emit_read_file_failure!(tracing::Level::ERROR, "internode rpc request failed"),
    }
}

fn internode_rpc_subsystem(operation: Option<&'static str>) -> &'static str {
    match operation {
        Some(INTERNODE_OPERATION_WALK_DIR) => LOG_SUBSYSTEM_DIRECTORY_WALK,
        Some(INTERNODE_OPERATION_NS_SCANNER) => LOG_SUBSYSTEM_NAMESPACE_SCANNER,
        Some(
            INTERNODE_OPERATION_READ_FILE_STREAM | INTERNODE_OPERATION_PUT_FILE_STREAM | INTERNODE_OPERATION_PUT_FILE_CAPABILITY,
        ) => LOG_SUBSYSTEM_FILE_TRANSFER,
        _ => LOG_SUBSYSTEM_ROUTING,
    }
}

/// A writer that is dropped mid-stream (cancelled sender task) terminates the chunked
/// body cleanly, indistinguishable from intentional EOF. When the client declared the
/// exact size up front (create path; append and unknown-size writes send `size <= 0`),
/// a byte-count mismatch means the body was truncated and must not be acknowledged.
fn put_body_size_mismatch(query: &PutFileQuery, copied: u64) -> bool {
    !query.append && query.size > 0 && copied != u64::try_from(query.size).unwrap_or(u64::MAX)
}

fn classify_put_file_stage_status(err: &(dyn std::error::Error + 'static)) -> StatusCode {
    crate::error::error_chain_find(err, |cause| {
        if cause.is::<PutFileBodyError>() {
            return Some(StatusCode::BAD_REQUEST);
        }
        if matches!(
            cause.downcast_ref::<DiskError>(),
            Some(
                DiskError::Timeout
                    | DiskError::FaultyDisk
                    | DiskError::FaultyRemoteDisk
                    | DiskError::DiskNotFound
                    | DiskError::DiskFull
                    | DiskError::TooManyOpenFiles
                    | DiskError::DiskOngoingReq
            )
        ) {
            return Some(StatusCode::SERVICE_UNAVAILABLE);
        }
        cause
            .downcast_ref::<io::Error>()
            .is_some_and(|err| matches!(err.kind(), io::ErrorKind::TimedOut | io::ErrorKind::StorageFull))
            .then_some(StatusCode::SERVICE_UNAVAILABLE)
    })
    .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
}

fn log_put_file_failure(
    status: StatusCode,
    path: &str,
    stage: &str,
    query: &PutFileQuery,
    err: &(dyn std::error::Error + 'static),
) {
    macro_rules! log_failure {
        ($level:expr, $result:literal, $reason:literal, $message:literal) => {
            tracing::event!(
                $level,
                event = EVENT_RPC_REQUEST_FAILED,
                component = LOG_COMPONENT_INTERNODE_RPC,
                subsystem = LOG_SUBSYSTEM_FILE_TRANSFER,
                operation = INTERNODE_OPERATION_PUT_FILE_STREAM,
                result = $result,
                status_code = status.as_u16(),
                rpc_path = path,
                method = %Method::PUT,
                reason = $reason,
                stage,
                disk = %query.disk,
                volume = %query.volume,
                path = %query.path,
                append = query.append,
                size = query.size,
                error = %err,
                $message
            )
        };
    }
    match status {
        StatusCode::BAD_REQUEST => log_failure!(
            tracing::Level::DEBUG,
            "aborted_by_sender",
            "put_file_body_aborted",
            "internode put_file stream aborted by sender"
        ),
        StatusCode::SERVICE_UNAVAILABLE => log_failure!(
            tracing::Level::WARN,
            "unavailable",
            "put_file_stage_failed",
            "internode storage unavailable"
        ),
        _ => log_failure!(tracing::Level::ERROR, "failed", "put_file_stage_failed", "internode rpc request failed"),
    }
}

fn put_file_failure_response(
    path: &str,
    stage: &str,
    query: &PutFileQuery,
    err: &(dyn std::error::Error + 'static),
) -> Response<Body> {
    let status = classify_put_file_stage_status(err);
    log_put_file_failure(status, path, stage, query, err);
    response_with_status(status, put_file_stage_error_message(stage, query, err))
}

fn put_file_stage_error_message(stage: &str, query: &PutFileQuery, err: &dyn std::fmt::Display) -> String {
    format!(
        "{stage} file err {err} [disk={}, volume={}, path={}, append={}, size={}]",
        query.disk, query.volume, query.path, query.append, query.size
    )
}

#[cfg(test)]
mod namespace_memory_tests;

#[cfg(test)]
mod tests {
    use super::{
        DEFAULT_READ_BUFFER_SIZE, DiskError, INTERNODE_MMAP_READ_MAX_BYTES, InternodeRpcService, LOG_SUBSYSTEM_DIRECTORY_WALK,
        LOG_SUBSYSTEM_FILE_TRANSFER, LOG_SUBSYSTEM_NAMESPACE_SCANNER, LOG_SUBSYSTEM_ROUTING, NS_SCANNER_BODY_SHA256_QUERY,
        NS_SCANNER_CAPABILITY_CHALLENGE_QUERY, NS_SCANNER_CYCLE_QUERY, NS_SCANNER_LEADER_EPOCH_QUERY, NS_SCANNER_PATH,
        NS_SCANNER_REQUEST_ID_QUERY, NS_SCANNER_SERVER_EPOCH_QUERY, NS_SCANNER_SESSION_ID_QUERY,
        NS_SCANNER_SESSION_SEQUENCE_QUERY, NS_SCANNER_TIER_REGISTRY_GENERATION_QUERY, NsScannerCapabilityResponse,
        NsScannerQuery, PUT_FILE_AUTH_STREAM_PATH, PUT_FILE_CAPABILITY_PATH, PUT_FILE_STREAM_PATH, PutFileQuery,
        READ_FILE_STREAM_PATH, STREAM_RESPONSE_AUTH_HEADER, STREAM_RESPONSE_AUTH_NONCE_QUERY, STREAM_RESPONSE_AUTH_QUERY,
        STREAM_RESPONSE_AUTH_V1, STREAM_RESPONSE_DATA_HEADER_LEN, STREAM_RESPONSE_EOF_FRAME_LEN, StreamResponseAuthDomain,
        WALK_DIR_BODY_SHA256_QUERY, WALK_DIR_PATH, WalkDirQuery, append_walk_dir_completion,
        global_internode_in_flight_read_budget_used_bytes, internode_http_operation, internode_rpc_subsystem,
        is_internode_rpc_path, legacy_meta_bucket_alias, ns_scanner_response_body, ns_scanner_server_epoch_matches,
        put_body_size_mismatch, put_file_auth_nonce, put_file_capability_response, put_file_server_epoch_accepted,
        put_file_server_epoch_matches, put_file_stage_error_message, put_file_target_lock, read_file_body_stream,
        read_file_response, read_file_stream_buffer_size, remote_scanner_claim_rejection, response_with_disk_error,
        supports_walk_dir_stream_completion, try_reserve_internode_mmap_read_headroom, validate_walk_dir_completion_request,
        verify_internode_rpc_signature, verify_ns_scanner_body_digest, verify_stream_auth_data_frame,
        verify_stream_auth_eof_frame, verify_walk_dir_body_digest, walk_dir_response_body, write_authenticated_put_file,
        write_body_chunks_to_writer, write_put_file_body_chunks_to_writer,
    };
    use crate::storage::storage_api::ecstore_rpc::{build_put_file_auth_trailer, gen_signature_headers};
    use crate::storage::storage_api::rpc_consumer::http_service::{DiskAPI as _, DiskOption, DiskStore, Endpoint, new_disk};
    use bytes::Bytes;
    use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode, Uri};
    use http_body_util::{BodyExt, Empty};
    use hyper::{client::conn::http1 as client_http1, server::conn::http1 as server_http1};
    use hyper_util::{rt::TokioIo, service::TowerToHyperService};
    use metrics::with_local_recorder;
    use metrics_util::debugging::DebuggingRecorder;
    use rustfs_io_metrics::internode_metrics::{
        INTERNODE_OPERATION_NS_SCANNER, INTERNODE_OPERATION_PUT_FILE_CAPABILITY, INTERNODE_OPERATION_PUT_FILE_STREAM,
        INTERNODE_OPERATION_READ_FILE_STREAM, INTERNODE_OPERATION_WALK_DIR, INTERNODE_TRANSPORT_BACKEND_TCP_HTTP,
        global_internode_metrics,
    };
    use sha2::{Digest as _, Sha256};
    use std::collections::HashMap;
    use std::convert::Infallible;
    use std::future::Future as _;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use std::time::Duration;
    use tokio::io;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_stream::StreamExt;
    use tokio_stream::iter;

    struct RejectExtraPollReader {
        emitted: bool,
    }

    impl io::AsyncRead for RejectExtraPollReader {
        fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut io::ReadBuf<'_>) -> Poll<io::Result<()>> {
            if self.emitted {
                return Poll::Ready(Err(io::Error::other("reader polled past the requested length")));
            }

            let bytes = b"hello world";
            buf.put_slice(&bytes[..buf.remaining().min(bytes.len())]);
            self.emitted = true;
            Poll::Ready(Ok(()))
        }
    }

    async fn new_put_file_test_disk() -> (DiskStore, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("temp directory should be created");
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("temp path should be utf8")).expect("disk endpoint should parse");
        let disk = new_disk(&endpoint, &DiskOption::default())
            .await
            .expect("local disk should be created");
        disk.make_volume("bucket").await.expect("test volume should be created");
        (disk, dir)
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn internode_rpc_telemetry_publishes_only_classified_completions() {
        let mut subscription = rustfs_common::trace_bus::subscribe_telemetry_trace_events();

        super::emit_internode_rpc_telemetry(std::time::Instant::now() - Duration::from_micros(7), StatusCode::FORBIDDEN);
        super::emit_internode_rpc_telemetry(std::time::Instant::now() - Duration::from_micros(11), StatusCode::OK);

        let error = tokio::time::timeout(Duration::from_secs(1), subscription.recv())
            .await
            .expect("telemetry event should arrive")
            .expect("telemetry source should remain open");
        let success = tokio::time::timeout(Duration::from_secs(1), subscription.recv())
            .await
            .expect("telemetry event should arrive")
            .expect("telemetry source should remain open");
        assert_eq!(error.operation, rustfs_common::trace_bus::TelemetryTraceOperation::InternalRpc);
        assert_eq!(error.status, rustfs_common::trace_bus::TelemetryTraceStatus::Error);
        assert!(error.duration > Duration::ZERO);
        assert_eq!(success.operation, rustfs_common::trace_bus::TelemetryTraceOperation::InternalRpc);
        assert_eq!(success.status, rustfs_common::trace_bus::TelemetryTraceStatus::Ok);
        assert!(success.duration > Duration::ZERO);
    }

    #[tokio::test]
    async fn local_admission_scope_keeps_unmarked_nested_rpc_signatures() {
        let _ = rustfs_credentials::set_global_rpc_secret("namespace-classification-test-secret".to_string());
        let node = rustfs_concurrency::adaptive::NodeAdmission::new(std::num::NonZeroU16::MIN);
        super::with_rpc_background_request(
            false,
            super::with_remote_background_io(Some(super::RemoteBackgroundIo::new(node)), async {
                let headers = gen_signature_headers("/rustfs/rpc/read_file_stream?disk=peer", &Method::GET)
                    .expect("nested signature should build");
                assert!(!super::rpc_background_admission(&headers).expect("nested wire class"));
                super::verify_rpc_signature("/rustfs/rpc/read_file_stream?disk=peer", &Method::GET, &headers)
                    .expect("unmarked nested signature should verify");
            }),
        )
        .await;
    }

    #[tokio::test]
    async fn non_rpc_request_calls_the_service_that_reported_ready() {
        struct Fallback(bool);

        impl Clone for Fallback {
            fn clone(&self) -> Self {
                Self(false)
            }
        }

        impl tower::Service<Request<hyper::body::Incoming>> for Fallback {
            type Response = Response<super::Body>;
            type Error = Infallible;
            type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

            fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                self.0 = true;
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, _: Request<hyper::body::Incoming>) -> Self::Future {
                assert!(std::mem::take(&mut self.0), "fallback called without readiness");
                std::future::ready(Ok(Response::new(super::Body::empty())))
            }
        }

        let (mut client, socket) = io::duplex(4096);
        client
            .write_all(b"GET /bucket/object HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("exchange HTTP bytes");
        server_http1::Builder::new()
            .serve_connection(TokioIo::new(socket), TowerToHyperService::new(InternodeRpcService::new(Fallback(false))))
            .await
            .expect("non-RPC request");
        let mut response = String::new();
        client.read_to_string(&mut response).await.expect("exchange HTTP bytes");
        assert!(response.starts_with("HTTP/1.1 200 "));
    }

    #[tokio::test]
    async fn namespace_post_infers_only_enabled_local_admission() {
        const CHILD: &str = "RUSTFS_NAMESPACE_CLASSIFICATION_TEST_CHILD";
        const TEST: &str = "storage::rpc::http_service::tests::namespace_post_infers_only_enabled_local_admission";
        let mode = match std::env::var(CHILD) {
            Ok(mode) => mode,
            Err(_) => {
                for mode in ["enabled", "disabled"] {
                    let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
                        .args(["--exact", TEST, "--nocapture", "--test-threads=1"])
                        .env(CHILD, mode)
                        .output()
                        .expect("isolated namespace classification test");
                    assert!(
                        output.status.success(),
                        "namespace classification {mode}: {}{}",
                        String::from_utf8_lossy(&output.stdout),
                        String::from_utf8_lossy(&output.stderr)
                    );
                    assert!(String::from_utf8_lossy(&output.stdout).contains("NAMESPACE_CLASSIFICATION_OK"));
                }
                return;
            }
        };
        let enabled = mode == "enabled";
        let _ = rustfs_credentials::set_global_rpc_secret("namespace-classification-test-secret".to_string());
        if enabled {
            crate::startup_background::install_background_node_admission_for_test(
                rustfs_concurrency::adaptive::NodeAdmission::new(std::num::NonZeroU16::MIN),
            );
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("test listener");
        let address = listener.local_addr().expect("test listener address");
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("accept namespace classification connection");
            let fallback = tower::service_fn(|_| async { Ok::<_, Infallible>(Response::new(rustfs_s3_types::Body::empty())) });
            server_http1::Builder::new()
                .serve_connection(TokioIo::new(socket), TowerToHyperService::new(InternodeRpcService::new(fallback)))
                .await
                .expect("namespace classification connection");
        });
        let (mut sender, connection) =
            client_http1::handshake(TokioIo::new(TcpStream::connect(address).await.expect("test client connection")))
                .await
                .expect("HTTP handshake");
        let client = tokio::spawn(async move { connection.await.expect("client connection") });
        let missing_disk = uuid::Uuid::new_v4();
        let namespace_uri = format!(
            "{NS_SCANNER_PATH}?disk={missing_disk}&ns_scanner_request_id={}&ns_scanner_server_epoch={}&ns_scanner_session_id={}&ns_scanner_session_sequence=0&ns_scanner_cycle=0&ns_scanner_leader_epoch=0",
            uuid::Uuid::new_v4(),
            *super::NS_SCANNER_SERVER_EPOCH,
            uuid::Uuid::new_v4()
        );
        let capability_uri = format!(
            "{NS_SCANNER_PATH}?ns_scanner_protocol={}&ns_scanner_challenge={}",
            super::NS_SCANNER_PROTOCOL_VERSION,
            uuid::Uuid::new_v4()
        );
        for (method, uri, wire_background, tamper, expected) in [
            (
                Method::POST,
                namespace_uri.clone(),
                false,
                false,
                if enabled {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::BAD_REQUEST
                },
            ),
            (Method::POST, namespace_uri.clone(), true, false, StatusCode::SERVICE_UNAVAILABLE),
            (Method::POST, namespace_uri.clone(), true, true, StatusCode::FORBIDDEN),
            (Method::GET, capability_uri, false, false, StatusCode::OK),
            (
                Method::GET,
                format!("{WALK_DIR_PATH}?disk={missing_disk}"),
                false,
                false,
                StatusCode::BAD_REQUEST,
            ),
        ] {
            let mut headers = super::with_rpc_background_request(wire_background, async {
                gen_signature_headers(&uri, &method).expect("request signature")
            })
            .await;
            assert_eq!(super::rpc_background_admission(&headers).expect("original wire class"), wire_background);
            if tamper {
                headers.insert("x-rustfs-signature", HeaderValue::from_static("00"));
            }
            let mut request = Request::builder()
                .method(method)
                .uri(&uri)
                .header(http::header::HOST, address.to_string())
                .body(Empty::<Bytes>::new())
                .expect("classification request");
            request.headers_mut().extend(headers);
            let response = sender.send_request(request).await.expect("classification response");
            assert_eq!(
                response.status(),
                expected,
                "mode={mode}, wire_background={wire_background}, tamper={tamper}, uri={uri}"
            );
            let body = response
                .into_body()
                .collect()
                .await
                .expect("drain classification response")
                .to_bytes();
            if uri == namespace_uri && !tamper {
                let expected_body = if !enabled && wire_background {
                    "background resource admission is not enabled"
                } else if enabled {
                    "background storage admission deferred"
                } else {
                    "disk not found"
                };
                assert_eq!(body.as_ref(), expected_body.as_bytes());
            }
        }
        drop(sender);
        client.await.expect("client task");
        server.await.expect("server task");
        println!("NAMESPACE_CLASSIFICATION_OK");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn authenticated_put_route_checks_server_epoch_before_disk_lookup() {
        let _ = rustfs_credentials::set_global_rpc_secret("put-file-auth-body-test-secret".to_string());
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = listener.local_addr().expect("listener address should be available");
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("test server should accept a connection");
            let fallback = tower::service_fn(|_| async { Ok::<_, Infallible>(Response::new(super::Body::empty())) });
            server_http1::Builder::new()
                .serve_connection(TokioIo::new(socket), TowerToHyperService::new(InternodeRpcService::new(fallback)))
                .await
                .expect("test connection should complete");
        });

        let stream = TcpStream::connect(addr).await.expect("test client should connect");
        let (mut sender, connection) = client_http1::handshake(TokioIo::new(stream))
            .await
            .expect("HTTP/1 handshake should succeed");
        let client = tokio::spawn(async move {
            connection.await.expect("test client connection should complete");
        });

        let challenge = uuid::Uuid::new_v4();
        let capability_query = format!(
            "{}={}&{}={challenge}",
            super::PUT_FILE_CAPABILITY_QUERY,
            super::PUT_FILE_CAPABILITY_VERSION,
            super::PUT_FILE_CAPABILITY_CHALLENGE_QUERY
        );
        let capability_uri = format!("{PUT_FILE_CAPABILITY_PATH}?{capability_query}");
        let mut capability_request = Request::builder()
            .method(Method::GET)
            .uri(&capability_uri)
            .header(http::header::HOST, addr.to_string())
            .body(Empty::<Bytes>::new())
            .expect("capability request should build");
        capability_request
            .headers_mut()
            .extend(gen_signature_headers(&capability_uri, &Method::GET).expect("capability signature should build"));
        let response = sender
            .send_request(capability_request)
            .await
            .expect("capability request should complete");
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            !response
                .into_body()
                .collect()
                .await
                .expect("capability response should drain")
                .to_bytes()
                .is_empty()
        );

        let legacy_probe_uri = format!("{PUT_FILE_STREAM_PATH}?{capability_query}");
        let mut legacy_probe_request = Request::builder()
            .method(Method::GET)
            .uri(&legacy_probe_uri)
            .header(http::header::HOST, addr.to_string())
            .body(Empty::<Bytes>::new())
            .expect("legacy-path probe request should build");
        legacy_probe_request
            .headers_mut()
            .extend(gen_signature_headers(&legacy_probe_uri, &Method::GET).expect("legacy-path signature should build"));
        let response = sender
            .send_request(legacy_probe_request)
            .await
            .expect("legacy-path probe should complete");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        response
            .into_body()
            .collect()
            .await
            .expect("legacy-path response should drain");

        for (server_epoch, expected_status) in [
            (None, StatusCode::CONFLICT),
            (Some(uuid::Uuid::new_v4()), StatusCode::BAD_REQUEST),
            (Some(*super::PUT_FILE_CAPABILITY_SERVER_EPOCH), StatusCode::BAD_REQUEST),
        ] {
            let nonce = uuid::Uuid::new_v4();
            let mut uri = format!(
                "{PUT_FILE_AUTH_STREAM_PATH}?disk=definitely-missing&volume=bucket&path=object&append=false&size=0&put_file_auth=digest-trailer-v1&put_file_nonce={nonce}"
            );
            if let Some(server_epoch) = server_epoch {
                uri.push_str(&format!("&put_file_server_epoch={server_epoch}"));
            }
            let headers = gen_signature_headers(&uri, &Method::PUT).expect("request signature should build");
            let mut request = Request::builder()
                .method(Method::PUT)
                .uri(&uri)
                .header(http::header::HOST, addr.to_string())
                .body(Empty::<Bytes>::new())
                .expect("test request should build");
            request.headers_mut().extend(headers);

            let response = sender.send_request(request).await.expect("test request should complete");
            assert_eq!(response.status(), expected_status, "unexpected status for server epoch {server_epoch:?}");
            response.into_body().collect().await.expect("response body should drain");
        }

        drop(sender);
        client.await.expect("test client task should join");
        server.await.expect("test server task should join");
    }

    struct DropNotifier(Option<tokio::sync::oneshot::Sender<()>>);

    impl Drop for DropNotifier {
        fn drop(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }

    struct GatedPutBody {
        started: Option<tokio::sync::oneshot::Sender<()>>,
        release: tokio::sync::oneshot::Receiver<()>,
        payload: Option<Bytes>,
    }

    impl futures_util::Stream for GatedPutBody {
        type Item = io::Result<Bytes>;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if let Some(started) = self.started.take() {
                let _ = started.send(());
            }
            if self.payload.is_none() {
                return Poll::Ready(None);
            }
            match Pin::new(&mut self.release).poll(cx) {
                Poll::Ready(Ok(())) => Poll::Ready(self.payload.take().map(Ok)),
                Poll::Ready(Err(_)) => Poll::Ready(Some(Err(io::Error::other("gated body release dropped")))),
                Poll::Pending => Poll::Pending,
            }
        }
    }

    #[test]
    fn internode_rpc_path_matches_rpc_prefix() {
        assert!(is_internode_rpc_path("/rustfs/rpc"));
        assert!(is_internode_rpc_path("/rustfs/rpc/read_file_stream"));
        assert!(is_internode_rpc_path("/rustfs/rpc/walk_dir"));
        assert!(is_internode_rpc_path("/rustfs/rpc/ns_scanner"));
        assert!(!is_internode_rpc_path("/rustfs/rpcx/k"));
        assert!(!is_internode_rpc_path("/rustfs/admin/v3/info"));
    }

    #[test]
    fn internode_http_operation_maps_only_known_routes() {
        assert_eq!(
            internode_http_operation(READ_FILE_STREAM_PATH),
            Some(INTERNODE_OPERATION_READ_FILE_STREAM)
        );
        assert_eq!(internode_http_operation(PUT_FILE_STREAM_PATH), Some(INTERNODE_OPERATION_PUT_FILE_STREAM));
        assert_eq!(
            internode_http_operation(PUT_FILE_AUTH_STREAM_PATH),
            Some(INTERNODE_OPERATION_PUT_FILE_STREAM)
        );
        assert_eq!(
            internode_http_operation(PUT_FILE_CAPABILITY_PATH),
            Some(INTERNODE_OPERATION_PUT_FILE_CAPABILITY)
        );
        assert_eq!(internode_http_operation(WALK_DIR_PATH), Some(INTERNODE_OPERATION_WALK_DIR));
        assert_eq!(internode_http_operation(NS_SCANNER_PATH), Some(INTERNODE_OPERATION_NS_SCANNER));
        assert_eq!(internode_http_operation("/rustfs/rpc/unknown"), None);
    }

    #[test]
    fn file_stream_head_requires_a_valid_signature() {
        let _ = rustfs_credentials::set_global_rpc_secret("head-signature-test-secret".to_string());
        for path in [READ_FILE_STREAM_PATH, WALK_DIR_PATH] {
            let uri: Uri = path.parse().expect("uri");
            let unsigned = verify_internode_rpc_signature(&uri, &Method::HEAD, &HeaderMap::new())
                .expect_err("unsigned HEAD must be refused");
            assert_eq!(unsigned.status(), StatusCode::FORBIDDEN);

            let headers = gen_signature_headers(path, &Method::HEAD).expect("sign HEAD");
            verify_internode_rpc_signature(&uri, &Method::HEAD, &headers).expect("signed HEAD must verify");
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn head_routes_dispatch_signed_and_reject_unsigned_over_http() {
        let _ = rustfs_credentials::set_global_rpc_secret("head-signature-http-test-secret".to_string());
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("test server should accept a connection");
            let fallback = tower::service_fn(|_| async { Ok::<_, Infallible>(Response::new(super::Body::empty())) });
            server_http1::Builder::new()
                .serve_connection(TokioIo::new(socket), TowerToHyperService::new(InternodeRpcService::new(fallback)))
                .await
                .expect("test connection should complete");
        });
        let stream = TcpStream::connect(addr).await.expect("test client should connect");
        let (mut sender, connection) = client_http1::handshake(TokioIo::new(stream))
            .await
            .expect("HTTP/1 handshake should succeed");
        let client = tokio::spawn(async move { connection.await.expect("client connection should complete") });

        for path in [READ_FILE_STREAM_PATH, WALK_DIR_PATH] {
            let uri = format!("{path}?disk={}", uuid::Uuid::new_v4());
            let unsigned_request = Request::builder()
                .method(Method::HEAD)
                .uri(&uri)
                .header(http::header::HOST, addr.to_string())
                .body(Empty::<Bytes>::new())
                .expect("unsigned HEAD request should build");
            let response = sender
                .send_request(unsigned_request)
                .await
                .expect("unsigned HEAD request should complete");
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "unsigned HEAD {path}");
            response
                .into_body()
                .collect()
                .await
                .expect("unsigned HEAD response should drain");

            let mut wrong_method_request = Request::builder()
                .method(Method::HEAD)
                .uri(&uri)
                .header(http::header::HOST, addr.to_string())
                .body(Empty::<Bytes>::new())
                .expect("wrong-method HEAD request should build");
            wrong_method_request
                .headers_mut()
                .extend(gen_signature_headers(&uri, &Method::GET).expect("GET signature should build"));
            let response = sender
                .send_request(wrong_method_request)
                .await
                .expect("wrong-method HEAD request should complete");
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "GET-signed HEAD {path}");
            response
                .into_body()
                .collect()
                .await
                .expect("wrong-method HEAD response should drain");

            let mut signed_request = Request::builder()
                .method(Method::HEAD)
                .uri(&uri)
                .header(http::header::HOST, addr.to_string())
                .body(Empty::<Bytes>::new())
                .expect("signed HEAD request should build");
            signed_request
                .headers_mut()
                .extend(gen_signature_headers(&uri, &Method::HEAD).expect("HEAD signature should build"));
            let response = sender
                .send_request(signed_request)
                .await
                .expect("signed HEAD request should complete");
            assert_eq!(response.status(), StatusCode::OK, "signed HEAD {path}");
            assert!(
                response
                    .into_body()
                    .collect()
                    .await
                    .expect("signed HEAD response should drain")
                    .to_bytes()
                    .is_empty(),
                "signed HEAD {path} must return an empty body"
            );
        }

        drop(sender);
        client.await.expect("client task should join");
        server.await.expect("server task should join");
    }

    #[test]
    fn namespace_scanner_capability_get_requires_signature() {
        let challenge = uuid::Uuid::new_v4();
        let uri: Uri = format!(
            "{NS_SCANNER_PATH}?ns_scanner_protocol={}&{NS_SCANNER_CAPABILITY_CHALLENGE_QUERY}={challenge}",
            super::NS_SCANNER_PROTOCOL_VERSION
        )
        .parse()
        .expect("uri");
        let headers = HeaderMap::new();
        let response = verify_internode_rpc_signature(&uri, &Method::GET, &headers).expect_err("response");
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[test]
    fn put_file_capability_get_requires_signature() {
        let challenge = uuid::Uuid::new_v4();
        let uri: Uri = format!(
            "{PUT_FILE_CAPABILITY_PATH}?{}={}&{}={challenge}",
            super::PUT_FILE_CAPABILITY_QUERY,
            super::PUT_FILE_CAPABILITY_VERSION,
            super::PUT_FILE_CAPABILITY_CHALLENGE_QUERY
        )
        .parse()
        .expect("uri");
        let response = verify_internode_rpc_signature(&uri, &Method::GET, &HeaderMap::new()).expect_err("response");
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn put_file_capability_response_is_authenticated() {
        let _ = rustfs_credentials::set_global_rpc_secret("put-file-capability-server-test-secret".to_string());
        let challenge = uuid::Uuid::new_v4();
        let response = put_file_capability_response(challenge);
        assert_eq!(response.status(), StatusCode::OK);
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .expect("response body should collect")
            .to_bytes();
        let capability: super::PutFileCapabilityResponse = rmp_serde::from_slice(&body).expect("capability should decode");
        assert_eq!(capability.version, super::PUT_FILE_CAPABILITY_VERSION);
        assert!(!capability.server_epoch.is_nil());
        crate::storage::storage_api::ecstore_rpc::verify_put_file_capability(
            challenge,
            capability.server_epoch,
            capability.version,
            &capability.proof,
        )
        .expect("capability proof should verify");
    }

    #[test]
    fn namespace_scanner_rejects_requests_from_a_prior_server_epoch() {
        assert!(ns_scanner_server_epoch_matches(*super::NS_SCANNER_SERVER_EPOCH));
        assert!(!ns_scanner_server_epoch_matches(uuid::Uuid::nil()));
    }

    #[test]
    fn rpc_get_request_requires_signature() {
        let uri: Uri = READ_FILE_STREAM_PATH.parse().expect("uri");
        let headers = HeaderMap::new();
        let response = verify_internode_rpc_signature(&uri, &Method::GET, &headers).expect_err("response");
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[test]
    fn rpc_get_request_auth_failure_records_failure_reason_metric() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let uri: Uri = READ_FILE_STREAM_PATH.parse().expect("uri");
        let headers = HeaderMap::new();

        with_local_recorder(&recorder, || {
            let response = verify_internode_rpc_signature(&uri, &Method::GET, &headers).expect_err("response");
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        });

        let entries: Vec<_> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(composite, _, _, _)| composite.key().name() == "rustfs_system_network_internode_rpc_auth_failures_total")
            .collect();
        assert_eq!(entries.len(), 1);
        let labels: HashMap<_, _> = entries[0]
            .0
            .key()
            .labels()
            .map(|label| (label.key().to_string(), label.value().to_string()))
            .collect();
        assert_eq!(labels.get("operation").map(String::as_str), Some(INTERNODE_OPERATION_READ_FILE_STREAM));
        assert_eq!(labels.get("backend").map(String::as_str), Some(INTERNODE_TRANSPORT_BACKEND_TCP_HTTP));
        assert_eq!(labels.get("failure_reason").map(String::as_str), Some("missing_v1_signature"));
        assert!(labels.get("server").is_some_and(|value| !value.is_empty()));
    }

    #[tokio::test]
    async fn put_file_failure_http_status_distinguishes_peer_body_and_disk_errors() {
        let query = PutFileQuery::default();
        let input = futures_util::stream::iter([Err::<Bytes, _>(io::Error::from(io::ErrorKind::BrokenPipe))]);
        let peer_error = write_put_file_body_chunks_to_writer(input, &mut tokio::io::sink(), &query, None, "")
            .await
            .expect_err("peer ended the request body");
        let response = super::put_file_failure_response(PUT_FILE_STREAM_PATH, "write_body", &query, &peer_error);
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let input = futures_util::stream::iter([Ok::<_, io::Error>(Bytes::from_static(b"shard"))]);
        let (mut writer, closed_disk) = tokio::io::duplex(8);
        drop(closed_disk);
        let disk_error = write_put_file_body_chunks_to_writer(input, &mut writer, &query, None, "")
            .await
            .expect_err("the disk writer failed");
        assert_eq!(disk_error.kind(), io::ErrorKind::BrokenPipe);
        let response = super::put_file_failure_response(PUT_FILE_STREAM_PATH, "write_body", &query, &disk_error);
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

        let unavailable_disk = io::Error::other(DiskError::DiskOngoingReq);
        let response = super::put_file_failure_response(PUT_FILE_AUTH_STREAM_PATH, "write_body", &query, &unavailable_disk);
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[test]
    fn put_file_stage_error_message_includes_stage_and_request_context() {
        let query = PutFileQuery {
            disk: "disk-a".to_string(),
            volume: ".rustfs.sys/tmp".to_string(),
            path: "tmp/object/part.1".to_string(),
            append: false,
            size: 1024,
            put_file_auth: None,
            put_file_nonce: None,
            put_file_server_epoch: None,
        };

        let msg = put_file_stage_error_message("write_body", &query, &"connection reset");
        assert!(msg.contains("write_body"));
        assert!(msg.contains("disk=disk-a"));
        assert!(msg.contains("volume=.rustfs.sys/tmp"));
        assert!(msg.contains("path=tmp/object/part.1"));
        assert!(msg.contains("append=false"));
        assert!(msg.contains("size=1024"));
    }

    #[test]
    fn put_body_size_mismatch_rejects_truncated_create_only() {
        let query = |append: bool, size: i64| PutFileQuery {
            disk: "disk-a".to_string(),
            volume: "bucket".to_string(),
            path: "object/part.1".to_string(),
            append,
            size,
            put_file_auth: None,
            put_file_nonce: None,
            put_file_server_epoch: None,
        };

        // Truncated (or over-long) body on the create path is rejected.
        assert!(put_body_size_mismatch(&query(false, 1024), 512));
        assert!(put_body_size_mismatch(&query(false, 1024), 2048));
        assert!(!put_body_size_mismatch(&query(false, 1024), 1024));
        // Append streams send size=0; unknown-size creates send size<=0 — never rejected.
        assert!(!put_body_size_mismatch(&query(true, 0), 512));
        assert!(!put_body_size_mismatch(&query(false, 0), 512));
        assert!(!put_body_size_mismatch(&query(false, -1), 512));
    }

    #[test]
    fn internode_rpc_subsystem_matches_known_operations() {
        assert_eq!(
            internode_rpc_subsystem(Some(INTERNODE_OPERATION_READ_FILE_STREAM)),
            LOG_SUBSYSTEM_FILE_TRANSFER
        );
        assert_eq!(
            internode_rpc_subsystem(Some(INTERNODE_OPERATION_PUT_FILE_STREAM)),
            LOG_SUBSYSTEM_FILE_TRANSFER
        );
        assert_eq!(
            internode_rpc_subsystem(Some(INTERNODE_OPERATION_PUT_FILE_CAPABILITY)),
            LOG_SUBSYSTEM_FILE_TRANSFER
        );
        assert_eq!(internode_rpc_subsystem(Some(INTERNODE_OPERATION_WALK_DIR)), LOG_SUBSYSTEM_DIRECTORY_WALK);
        assert_eq!(
            internode_rpc_subsystem(Some(INTERNODE_OPERATION_NS_SCANNER)),
            LOG_SUBSYSTEM_NAMESPACE_SCANNER
        );
        assert_eq!(internode_rpc_subsystem(None), LOG_SUBSYSTEM_ROUTING);
    }

    #[test]
    fn namespace_scanner_requires_matching_signed_body_digest() {
        let body = br#"{"scan_plan_digest":[1],"checkpoint_plan_digest":[2]}"#;
        let digest = hex_simd::encode_to_string(sha2::Sha256::digest(body), hex_simd::AsciiCase::Lower);
        let request_id = uuid::Uuid::new_v4();
        let server_epoch = uuid::Uuid::new_v4();
        let session_id = uuid::Uuid::new_v4();
        let valid: NsScannerQuery = serde_urlencoded::from_str(&format!(
            "disk=disk-a&{NS_SCANNER_REQUEST_ID_QUERY}={request_id}&{NS_SCANNER_SERVER_EPOCH_QUERY}={server_epoch}&{NS_SCANNER_SESSION_ID_QUERY}={session_id}&{NS_SCANNER_SESSION_SEQUENCE_QUERY}=0&{NS_SCANNER_CYCLE_QUERY}=7&{NS_SCANNER_LEADER_EPOCH_QUERY}=9&{NS_SCANNER_BODY_SHA256_QUERY}={digest}"
        ))
        .expect("query should parse");
        let missing: NsScannerQuery = serde_urlencoded::from_str(&format!(
            "disk=disk-a&{NS_SCANNER_REQUEST_ID_QUERY}={request_id}&{NS_SCANNER_SERVER_EPOCH_QUERY}={server_epoch}&{NS_SCANNER_SESSION_ID_QUERY}={session_id}&{NS_SCANNER_SESSION_SEQUENCE_QUERY}=0&{NS_SCANNER_CYCLE_QUERY}=7&{NS_SCANNER_LEADER_EPOCH_QUERY}=9"
        ))
        .expect("query should parse");

        assert!(verify_ns_scanner_body_digest(&valid, body));
        assert!(!verify_ns_scanner_body_digest(
            &valid,
            br#"{"scan_plan_digest":[1],"checkpoint_plan_digest":[3]}"#
        ));
        assert!(!verify_ns_scanner_body_digest(&valid, b"tampered"));
        assert!(!verify_ns_scanner_body_digest(&missing, body));
    }

    #[test]
    fn namespace_scanner_queries_reject_unknown_fields() {
        let request_id = uuid::Uuid::new_v4();
        let server_epoch = uuid::Uuid::new_v4();
        let session_id = uuid::Uuid::new_v4();
        let query = format!(
            "disk=disk-a&{NS_SCANNER_REQUEST_ID_QUERY}={request_id}&{NS_SCANNER_SERVER_EPOCH_QUERY}={server_epoch}&{NS_SCANNER_SESSION_ID_QUERY}={session_id}&{NS_SCANNER_SESSION_SEQUENCE_QUERY}=0&{NS_SCANNER_CYCLE_QUERY}=7&{NS_SCANNER_LEADER_EPOCH_QUERY}=9&{NS_SCANNER_BODY_SHA256_QUERY}=digest&unexpected=true"
        );
        assert!(serde_urlencoded::from_str::<NsScannerQuery>(&query).is_err());
        assert!(serde_urlencoded::from_str::<super::NsScannerCapabilityQuery>("ns_scanner_protocol=1&unexpected=true").is_err());
        let marked =
            format!("ns_scanner_protocol=3&ns_scanner_challenge={request_id}&{NS_SCANNER_TIER_REGISTRY_GENERATION_QUERY}=true");
        assert_eq!(
            serde_urlencoded::from_str::<super::NsScannerCapabilityQuery>(&marked)
                .expect("generation marker should be accepted")
                .ns_scanner_tier_registry_generation,
            Some(true)
        );
        let coverage = format!("{marked}&ns_scanner_checkpoint_coverage=true");
        assert_eq!(
            serde_urlencoded::from_str::<super::NsScannerCapabilityQuery>(&coverage)
                .expect("checkpoint marker should be accepted")
                .ns_scanner_checkpoint_coverage,
            Some(true)
        );
    }

    #[test]
    fn namespace_scanner_checkpoint_capability_get_requires_signature() {
        let uri: Uri = format!(
            "{NS_SCANNER_PATH}?ns_scanner_protocol=3&ns_scanner_challenge={}&ns_scanner_tier_registry_generation=true&ns_scanner_checkpoint_coverage=true",
            uuid::Uuid::new_v4(),
        ).parse().expect("capability URI");
        let response = verify_internode_rpc_signature(&uri, &Method::GET, &HeaderMap::new()).expect_err("unsigned capability");
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn namespace_scanner_returns_authenticated_baseline_for_coordinators_without_preflight() {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct LegacyResponse {
            version: u16,
            server_epoch: uuid::Uuid,
            proof: Vec<u8>,
        }

        let _ = rustfs_credentials::set_global_rpc_secret("checkpoint-capability-server-test-secret".to_string());
        for requested in [None, Some(false), Some(true)] {
            let challenge = uuid::Uuid::new_v4();
            let query = super::NsScannerCapabilityQuery {
                ns_scanner_tier_registry_preflight: requested,
                ns_scanner_tier_registry_generation: Some(true),
                ns_scanner_checkpoint_coverage: Some(true),
                ns_scanner_durable_progress: Some(true),
                ns_scanner_complete_observation: Some(true),
                ns_scanner_usage_watch: Some(true),
                ..Default::default()
            };
            let response = super::ns_scanner_capability_response(challenge, query);
            assert_eq!(response.status(), StatusCode::OK);
            let body = http_body_util::BodyExt::collect(response.into_body())
                .await
                .expect("capability body")
                .to_bytes();
            if requested == Some(true) {
                let current: NsScannerCapabilityResponse = rmp_serde::from_slice(&body).expect("current capability response");
                assert_eq!(current.supports_checkpoint_coverage, Some(true));
                assert!(current.usage_watch_proof.is_some());
                crate::storage::storage_api::ecstore_rpc::verify_ns_scanner_tier_registry_preflight_capability(
                    challenge,
                    current.server_epoch,
                    current.tier_registry_preflight_proof.as_deref().expect("preflight proof"),
                )
                .expect("preflight capability bound to the request and peer");
            } else {
                let legacy: LegacyResponse = rmp_serde::from_slice(&body).expect("only the authenticated legacy fields");
                assert_eq!(legacy.version, super::NS_SCANNER_PROTOCOL_VERSION);
                crate::storage::storage_api::ecstore_rpc::verify_ns_scanner_capability_with_checkpoint_coverage(
                    challenge,
                    legacy.server_epoch,
                    &legacy.proof,
                    false,
                    false,
                )
                .expect("older coordinator authenticates the unsupported remote-worker result");
            }
        }
    }

    #[tokio::test]
    async fn namespace_scanner_usage_capabilities_are_emitted_only_when_requested() {
        let _ = rustfs_credentials::set_global_rpc_secret("usage-capability-server-test-secret".to_string());
        for progress in [false, true] {
            for observation in [false, true] {
                let challenge = uuid::Uuid::new_v4();
                let response = super::ns_scanner_capability_response(
                    challenge,
                    super::NsScannerCapabilityQuery {
                        ns_scanner_tier_registry_preflight: Some(true),
                        ns_scanner_tier_registry_generation: Some(true),
                        ns_scanner_checkpoint_coverage: Some(true),
                        ns_scanner_durable_progress: Some(progress),
                        ns_scanner_complete_observation: Some(observation),
                        ..Default::default()
                    },
                );
                assert_eq!(response.status(), StatusCode::OK);
                let body = http_body_util::BodyExt::collect(response.into_body())
                    .await
                    .expect("body")
                    .to_bytes();
                let capability: NsScannerCapabilityResponse = rmp_serde::from_slice(&body).expect("response");
                crate::storage::storage_api::ecstore_rpc::verify_ns_scanner_capability_with_usage_capabilities(
                    challenge,
                    capability.server_epoch,
                    &capability.proof,
                    true,
                    true,
                    progress,
                    observation,
                )
                .expect("exact authenticated scope");
                assert_eq!(capability.supports_durable_progress, progress.then_some(true));
                assert_eq!(capability.supports_complete_observation, observation.then_some(true));
            }
        }
    }

    #[test]
    fn namespace_scanner_capability_response_support_is_optional_for_old_peers() {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct LegacyCapabilityResponse {
            version: u16,
            server_epoch: uuid::Uuid,
            proof: Vec<u8>,
        }

        let old = rmp_serde::to_vec_named(&NsScannerCapabilityResponse {
            version: super::NS_SCANNER_PROTOCOL_VERSION,
            server_epoch: uuid::Uuid::new_v4(),
            proof: vec![1, 2, 3],
            supports_tier_registry_generation: None,
            supports_checkpoint_coverage: None,
            supports_durable_progress: None,
            supports_complete_observation: None,
            usage_watch_proof: None,
            tier_registry_preflight_proof: None,
        })
        .expect("old response shape should encode");
        let decoded: NsScannerCapabilityResponse = rmp_serde::from_slice(&old).expect("old response should decode");
        assert_eq!(decoded.supports_tier_registry_generation, None);
        assert_eq!(decoded.supports_checkpoint_coverage, None);
        let legacy_decoded: LegacyCapabilityResponse =
            rmp_serde::from_slice(&old).expect("legacy reader should decode old shape");
        assert_eq!(legacy_decoded.version, super::NS_SCANNER_PROTOCOL_VERSION);
        assert!(!legacy_decoded.server_epoch.is_nil());
        assert_eq!(legacy_decoded.proof, vec![1, 2, 3]);

        let current = rmp_serde::to_vec_named(&NsScannerCapabilityResponse {
            version: super::NS_SCANNER_PROTOCOL_VERSION,
            server_epoch: uuid::Uuid::new_v4(),
            proof: vec![1, 2, 3],
            supports_tier_registry_generation: Some(true),
            supports_checkpoint_coverage: None,
            supports_durable_progress: None,
            supports_complete_observation: None,
            usage_watch_proof: None,
            tier_registry_preflight_proof: None,
        })
        .expect("new response shape should encode");
        let decoded: NsScannerCapabilityResponse = rmp_serde::from_slice(&current).expect("new response should decode");
        assert_eq!(decoded.supports_tier_registry_generation, Some(true));
        assert!(rmp_serde::from_slice::<LegacyCapabilityResponse>(&current).is_err());
    }

    #[test]
    fn namespace_scanner_replay_capacity_is_retryable_without_weakening_replay_rejection() {
        let (replay_status, replay_reason, _) =
            remote_scanner_claim_rejection(&rustfs_scanner::ScannerError::RemoteRequestReplay);
        let (capacity_status, capacity_reason, _) =
            remote_scanner_claim_rejection(&rustfs_scanner::ScannerError::RemoteReplayCapacity);

        assert_eq!(replay_status, StatusCode::CONFLICT);
        assert_eq!(replay_reason, "request_replay");
        assert_eq!(capacity_status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(capacity_reason, "replay_capacity");
    }

    #[tokio::test]
    async fn namespace_scanner_body_surfaces_background_failure() {
        let body = ns_scanner_response_body(|mut writer, _disconnect| async move {
            writer.write_all(b"partial scanner frame").await?;
            Err(io::Error::other("remote namespace scanner failed"))
        });
        let err = BodyExt::collect(body)
            .await
            .expect_err("failed completion must fail body collection");

        assert!(err.to_string().contains("remote namespace scanner failed"));
    }

    #[tokio::test]
    async fn dropping_namespace_scanner_body_cancels_producer() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
        let body = ns_scanner_response_body(move |_writer, disconnect| async move {
            let _drop_notifier = DropNotifier(Some(dropped_tx));
            let _ = started_tx.send(());
            disconnect.cancelled().await;
            Ok(())
        });

        started_rx.await.expect("namespace scanner producer should start");
        drop(body);

        tokio::time::timeout(std::time::Duration::from_secs(1), dropped_rx)
            .await
            .expect("dropping the response body should cancel the namespace scanner producer")
            .expect("drop notifier should send a cancellation signal");
    }

    #[tokio::test]
    async fn server_shutdown_cancels_namespace_scanner_body_and_surfaces_error() {
        let shutdown = tokio_util::sync::CancellationToken::new();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
        let body = super::ns_scanner_response_body_with_shutdown(Some(shutdown.clone()), move |_writer, disconnect| async move {
            let _drop_notifier = DropNotifier(Some(dropped_tx));
            let _ = started_tx.send(());
            disconnect.cancelled().await;
            Ok(())
        });

        started_rx.await.expect("namespace scanner producer should start");
        shutdown.cancel();

        let err = tokio::time::timeout(std::time::Duration::from_secs(1), BodyExt::collect(body))
            .await
            .expect("shutdown should terminate namespace scanner response body promptly")
            .expect_err("shutdown-aborted namespace scanner stream must fail rather than emit clean EOF");
        assert!(err.to_string().contains("aborted by server shutdown"));

        tokio::time::timeout(std::time::Duration::from_secs(1), dropped_rx)
            .await
            .expect("shutdown should drop the namespace scanner producer")
            .expect("drop notifier should fire");
    }

    #[tokio::test]
    async fn server_shutdown_aborts_background_walk_dir_body_with_error() {
        let shutdown = tokio_util::sync::CancellationToken::new();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let body = super::walk_dir_response_body_with_auth_and_shutdown(
            true,
            false,
            None,
            Some(shutdown.clone()),
            std::time::Duration::ZERO,
            move |mut writer| async move {
                writer.write_all(b"partial entry").await.map_err(DiskError::from)?;
                let _ = started_tx.send(());
                std::future::pending::<Result<(), DiskError>>().await
            },
        )
        .await
        .expect("walk_dir body should construct");

        started_rx.await.expect("walk_dir producer should write initial chunk");
        shutdown.cancel();

        let err = tokio::time::timeout(std::time::Duration::from_secs(1), BodyExt::collect(body))
            .await
            .expect("shutdown should terminate background walk_dir body promptly")
            .expect_err("shutdown-aborted walk_dir stream must surface an error");
        assert!(err.to_string().contains("aborted by server shutdown"));
    }

    #[tokio::test]
    async fn server_shutdown_aborts_legacy_walk_dir_even_when_completion_errors_disabled() {
        let shutdown = tokio_util::sync::CancellationToken::new();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let body = super::walk_dir_response_body_with_auth_and_shutdown(
            false,
            false,
            None,
            Some(shutdown.clone()),
            std::time::Duration::ZERO,
            move |mut writer| async move {
                writer.write_all(b"partial entry").await.map_err(DiskError::from)?;
                let _ = started_tx.send(());
                std::future::pending::<Result<(), DiskError>>().await
            },
        )
        .await
        .expect("legacy walk_dir response body should initialize");

        started_rx.await.expect("legacy walk_dir producer should start");
        shutdown.cancel();

        let err = tokio::time::timeout(std::time::Duration::from_secs(1), BodyExt::collect(body))
            .await
            .expect("shutdown should terminate legacy walk_dir body promptly")
            .expect_err("shutdown-aborted legacy walk_dir must never look like clean EOF");
        assert!(err.to_string().contains("aborted by server shutdown"));
    }

    #[tokio::test]
    async fn foreground_walk_dir_grace_allows_fast_completion_but_aborts_stalled_stream() {
        let shutdown = tokio_util::sync::CancellationToken::new();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let body = super::walk_dir_response_body_with_auth_and_shutdown(
            true,
            false,
            None,
            Some(shutdown.clone()),
            std::time::Duration::from_millis(50),
            move |mut writer| async move {
                writer.write_all(b"partial").await.map_err(DiskError::from)?;
                let _ = started_tx.send(());
                std::future::pending::<Result<(), DiskError>>().await
            },
        )
        .await
        .expect("foreground walk_dir response body should initialize");

        started_rx.await.expect("foreground walk_dir producer should start");
        shutdown.cancel();

        let err = tokio::time::timeout(std::time::Duration::from_secs(1), BodyExt::collect(body))
            .await
            .expect("stalled foreground walk_dir should abort once grace expires")
            .expect_err("stalled foreground walk_dir must surface shutdown abort error");
        assert!(err.to_string().contains("aborted by server shutdown"));
    }

    #[tokio::test]
    async fn write_body_chunks_to_writer_streams_all_chunks() {
        let (mut reader, mut writer) = tokio::io::duplex(64);
        let body = iter(vec![
            Ok::<Bytes, io::Error>(Bytes::from_static(b"hello ")),
            Ok(Bytes::from_static(b"world")),
        ]);

        let copied = write_body_chunks_to_writer(body, &mut writer).await.expect("copy succeeds");
        drop(writer);

        let mut out = Vec::new();
        reader.read_to_end(&mut out).await.expect("read succeeds");

        assert_eq!(copied, 11);
        assert_eq!(out, b"hello world");
    }

    #[tokio::test]
    async fn put_file_coalescing_flushes_pending_disk_error_before_body_receive_error() {
        struct DiskFullWriter;

        impl tokio::io::AsyncWrite for DiskFullWriter {
            fn poll_write(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                _buf: &[u8],
            ) -> std::task::Poll<io::Result<usize>> {
                std::task::Poll::Ready(Err(io::Error::other(DiskError::DiskFull)))
            }

            fn poll_flush(self: std::pin::Pin<&mut Self>, _cx: &mut std::task::Context<'_>) -> std::task::Poll<io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }

            fn poll_shutdown(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
        }

        let query = PutFileQuery {
            disk: "disk-a".to_string(),
            volume: "bucket".to_string(),
            path: "object/part.1".to_string(),
            append: false,
            size: 16_384,
            put_file_auth: Some("digest-trailer-v1".to_string()),
            put_file_nonce: Some(uuid::Uuid::new_v4()),
            put_file_server_epoch: Some(*super::PUT_FILE_CAPABILITY_SERVER_EPOCH),
        };
        let input = futures_util::stream::iter([
            Ok::<Bytes, io::Error>(Bytes::from_static(&[0x5Au8; 4096])),
            Err(io::Error::from(io::ErrorKind::BrokenPipe)),
        ]);
        let mut writer = DiskFullWriter;
        let err = super::write_put_file_body_chunks_with_coalescing(
            input,
            &mut writer,
            &query,
            query.put_file_nonce,
            "/rustfs/rpc/put_file_auth_stream",
            true,
        )
        .await
        .expect_err("disk error on pending flush must win over subsequent body receive error");
        let response = super::put_file_failure_response(PUT_FILE_AUTH_STREAM_PATH, "write_body", &query, &err);
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn put_file_coalescing_is_enabled_for_foreground_writer_and_disabled_under_background_io() {
        let (disk, _dir) = new_put_file_test_disk().await;
        let mut fg_writer = disk
            .create_file("", "bucket", "fg/part.1", 8192)
            .await
            .expect("foreground create_file should succeed");
        assert!(
            super::writer_supports_put_file_coalescing(&mut fg_writer),
            "foreground LazyLocalFileWriter must enable coalescing"
        );
        let body = iter(vec![
            Ok::<Bytes, io::Error>(Bytes::from_static(&[0x11u8; 4096])),
            Ok(Bytes::from_static(&[0x22u8; 4096])),
        ]);
        let copied = write_body_chunks_to_writer(body, &mut fg_writer)
            .await
            .expect("foreground coalesced write should succeed");
        fg_writer.shutdown().await.expect("shutdown should succeed");
        assert_eq!(copied, 8192);
        let stored = disk.read_all("bucket", "fg/part.1").await.expect("read_all should succeed");
        assert_eq!(&stored[..4096], &[0x11u8; 4096]);
        assert_eq!(&stored[4096..], &[0x22u8; 4096]);

        let physical = rustfs_concurrency::adaptive::AdaptiveAdmission::new(std::num::NonZeroU16::MIN, 1);
        crate::storage::storage_api::ecstore_disk::with_background_resource_unit(
            physical.try_acquire().expect("physical admission"),
            async {
                let mut bg_writer = disk
                    .create_file("", "bucket", "bg/part.1", 8192)
                    .await
                    .expect("background create_file should succeed");
                assert!(
                    !super::writer_supports_put_file_coalescing(&mut bg_writer),
                    "background ResourceFileWriter must not stage into uncharged foreground pool"
                );
                let bg_body = iter(vec![
                    Ok::<Bytes, io::Error>(Bytes::from_static(&[0x33u8; 4096])),
                    Ok(Bytes::from_static(&[0x44u8; 4096])),
                ]);
                let bg_copied = write_body_chunks_to_writer(bg_body, &mut bg_writer)
                    .await
                    .expect("background direct write should succeed");
                bg_writer.shutdown().await.expect("background shutdown should succeed");
                assert_eq!(bg_copied, 8192);
            },
        )
        .await;
        let bg_stored = disk
            .read_all("bucket", "bg/part.1")
            .await
            .expect("bg read_all should succeed");
        assert_eq!(&bg_stored[..4096], &[0x33u8; 4096]);
        assert_eq!(&bg_stored[4096..], &[0x44u8; 4096]);
    }

    #[test]
    fn put_file_auth_nonce_accepts_v1_requests_with_non_nil_nonce() {
        let nonce = uuid::Uuid::new_v4();
        let query = PutFileQuery {
            disk: "disk-a".to_string(),
            volume: "bucket".to_string(),
            path: "object/part.1".to_string(),
            append: false,
            size: 11,
            put_file_auth: Some("digest-trailer-v1".to_string()),
            put_file_nonce: Some(nonce),
            put_file_server_epoch: Some(*super::PUT_FILE_CAPABILITY_SERVER_EPOCH),
        };

        assert_eq!(put_file_auth_nonce(&query).expect("v1 auth should parse"), Some(nonce));
        assert!(put_file_server_epoch_matches(&query));
        assert!(put_file_server_epoch_accepted(&query, false));
        assert!(put_file_server_epoch_accepted(&query, true));

        let mut stale_epoch = query.clone();
        stale_epoch.put_file_server_epoch = Some(uuid::Uuid::new_v4());
        assert!(!put_file_server_epoch_matches(&stale_epoch));
        assert!(put_file_server_epoch_accepted(&stale_epoch, false));
        assert!(!put_file_server_epoch_accepted(&stale_epoch, true));

        let mut missing_epoch = query.clone();
        missing_epoch.put_file_server_epoch = None;
        assert!(!put_file_server_epoch_matches(&missing_epoch));
        assert!(!put_file_server_epoch_accepted(&missing_epoch, false));

        let mut nil_epoch = query.clone();
        nil_epoch.put_file_server_epoch = Some(uuid::Uuid::nil());
        assert!(!put_file_server_epoch_accepted(&nil_epoch, false));

        let mut append = query.clone();
        append.append = true;
        assert_eq!(put_file_auth_nonce(&append).expect("append auth should parse"), Some(nonce));

        let mut unknown_size = query.clone();
        unknown_size.size = -1;
        assert_eq!(put_file_auth_nonce(&unknown_size).expect("unknown-size auth should parse"), Some(nonce));

        let mut nil = query.clone();
        nil.put_file_nonce = Some(uuid::Uuid::nil());
        assert!(put_file_auth_nonce(&nil).is_err());

        let mut unknown = query;
        unknown.put_file_auth = Some("digest-trailer-v2".to_string());
        assert!(put_file_auth_nonce(&unknown).is_err());
    }

    #[tokio::test]
    async fn put_file_auth_body_writes_only_data_and_verifies_trailer() {
        let _ = rustfs_credentials::set_global_rpc_secret("put-file-auth-body-test-secret".to_string());
        let nonce = uuid::Uuid::parse_str("11111111-2222-4333-8444-555555555555").expect("nonce");
        let url = concat!(
            "/rustfs/rpc/put_file_stream?disk=disk-a&volume=bucket&path=object%2Fpart.1",
            "&append=false&size=11&put_file_auth=digest-trailer-v1&put_file_nonce=11111111-2222-4333-8444-555555555555"
        );
        let digest = hex_simd::encode_to_string(sha2::Sha256::digest(b"hello world"), hex_simd::AsciiCase::Lower);
        let trailer = build_put_file_auth_trailer(url, &Method::PUT, nonce, &digest).expect("trailer should build");
        let query = PutFileQuery {
            disk: "disk-a".to_string(),
            volume: "bucket".to_string(),
            path: "object/part.1".to_string(),
            append: false,
            size: 11,
            put_file_auth: Some("digest-trailer-v1".to_string()),
            put_file_nonce: Some(nonce),
            put_file_server_epoch: Some(*super::PUT_FILE_CAPABILITY_SERVER_EPOCH),
        };
        let mut second = b"world".to_vec();
        second.extend_from_slice(&trailer[..7]);
        let body = iter(vec![
            Ok::<Bytes, io::Error>(Bytes::from_static(b"hello ")),
            Ok(Bytes::from(second)),
            Ok(Bytes::copy_from_slice(&trailer[7..])),
        ]);
        let mut writer = Vec::new();

        let copied = write_put_file_body_chunks_to_writer(body, &mut writer, &query, Some(nonce), url)
            .await
            .expect("authenticated body should verify");

        assert_eq!(copied, 11);
        assert_eq!(writer, b"hello world");
    }

    #[tokio::test]
    async fn put_file_auth_body_rejects_tampered_data() {
        let _ = rustfs_credentials::set_global_rpc_secret("put-file-auth-body-test-secret".to_string());
        let nonce = uuid::Uuid::parse_str("22222222-3333-4444-8555-666666666666").expect("nonce");
        let url = concat!(
            "/rustfs/rpc/put_file_stream?disk=disk-a&volume=bucket&path=object%2Fpart.1",
            "&append=false&size=11&put_file_auth=digest-trailer-v1&put_file_nonce=22222222-3333-4444-8555-666666666666"
        );
        let signed_digest = hex_simd::encode_to_string(sha2::Sha256::digest(b"hello world"), hex_simd::AsciiCase::Lower);
        let trailer = build_put_file_auth_trailer(url, &Method::PUT, nonce, &signed_digest).expect("trailer should build");
        let query = PutFileQuery {
            disk: "disk-a".to_string(),
            volume: "bucket".to_string(),
            path: "object/part.1".to_string(),
            append: false,
            size: 11,
            put_file_auth: Some("digest-trailer-v1".to_string()),
            put_file_nonce: Some(nonce),
            put_file_server_epoch: Some(*super::PUT_FILE_CAPABILITY_SERVER_EPOCH),
        };
        let mut payload = b"hello worle".to_vec();
        payload.extend_from_slice(&trailer);
        let body = iter(vec![Ok::<Bytes, io::Error>(Bytes::from(payload))]);
        let mut writer = Vec::new();

        let err = write_put_file_body_chunks_to_writer(body, &mut writer, &query, Some(nonce), url)
            .await
            .expect_err("tampered body must fail digest verification");

        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(err.to_string(), "put_file body digest mismatch");
    }

    #[tokio::test]
    async fn put_file_auth_append_body_uses_trailing_auth_record() {
        let _ = rustfs_credentials::set_global_rpc_secret("put-file-auth-body-test-secret".to_string());
        let nonce = uuid::Uuid::parse_str("33333333-4444-4555-8666-777777777777").expect("nonce");
        let url = concat!(
            "/rustfs/rpc/put_file_stream?disk=disk-a&volume=bucket&path=object%2Fpart.1",
            "&append=true&size=0&put_file_auth=digest-trailer-v1&put_file_nonce=33333333-4444-4555-8666-777777777777"
        );
        let digest = hex_simd::encode_to_string(sha2::Sha256::digest(b"append-data"), hex_simd::AsciiCase::Lower);
        let trailer = build_put_file_auth_trailer(url, &Method::PUT, nonce, &digest).expect("trailer should build");
        let query = PutFileQuery {
            disk: "disk-a".to_string(),
            volume: "bucket".to_string(),
            path: "object/part.1".to_string(),
            append: true,
            size: 0,
            put_file_auth: Some("digest-trailer-v1".to_string()),
            put_file_nonce: Some(nonce),
            put_file_server_epoch: Some(*super::PUT_FILE_CAPABILITY_SERVER_EPOCH),
        };
        let mut payload = b"append-data".to_vec();
        payload.extend_from_slice(&trailer);
        let body = iter(vec![Ok::<Bytes, io::Error>(Bytes::from(payload))]);
        let mut writer = Vec::new();

        let copied = write_put_file_body_chunks_to_writer(body, &mut writer, &query, Some(nonce), url)
            .await
            .expect("append body should verify");

        assert_eq!(copied, 11);
        assert_eq!(writer, b"append-data");
    }

    #[tokio::test]
    async fn put_file_auth_zero_size_create_uses_trailing_auth_record() {
        let _ = rustfs_credentials::set_global_rpc_secret("put-file-auth-body-test-secret".to_string());
        let nonce = uuid::Uuid::parse_str("43434343-4444-4555-8666-777777777777").expect("nonce");
        let url = concat!(
            "/rustfs/rpc/put_file_stream?disk=disk-a&volume=bucket&path=object%2Fpart.1",
            "&append=false&size=0&put_file_auth=digest-trailer-v1&put_file_nonce=43434343-4444-4555-8666-777777777777"
        );
        let digest = hex_simd::encode_to_string(sha2::Sha256::digest(b"unknown-size-data"), hex_simd::AsciiCase::Lower);
        let trailer = build_put_file_auth_trailer(url, &Method::PUT, nonce, &digest).expect("trailer should build");
        let query = PutFileQuery {
            disk: "disk-a".to_string(),
            volume: "bucket".to_string(),
            path: "object/part.1".to_string(),
            append: false,
            size: 0,
            put_file_auth: Some("digest-trailer-v1".to_string()),
            put_file_nonce: Some(nonce),
            put_file_server_epoch: Some(*super::PUT_FILE_CAPABILITY_SERVER_EPOCH),
        };
        let mut payload = b"unknown-size-data".to_vec();
        payload.extend_from_slice(&trailer);
        let body = iter(vec![Ok::<Bytes, io::Error>(Bytes::from(payload))]);
        let mut writer = Vec::new();

        let copied = write_put_file_body_chunks_to_writer(body, &mut writer, &query, Some(nonce), url)
            .await
            .expect("zero-size create body should verify");

        assert_eq!(copied, 17);
        assert_eq!(writer, b"unknown-size-data");
    }

    #[tokio::test]
    async fn authenticated_create_coalesces_fragmented_chunks_onto_local_file_writer() {
        let _ = rustfs_credentials::set_global_rpc_secret("put-file-auth-body-test-secret".to_string());
        let (disk, _dir) = new_put_file_test_disk().await;
        let nonce = uuid::Uuid::parse_str("67676767-6666-4777-8888-999999999999").expect("nonce");
        let payload: Vec<u8> = (0..24_576).map(|i| ((i * 17) % 251) as u8).collect();
        let url = format!(
            "/rustfs/rpc/put_file_stream_v1?disk=disk-a&volume=bucket&path=object%2Fpart.1&append=false&size={}&put_file_auth=digest-trailer-v1&put_file_nonce={nonce}",
            payload.len()
        );
        let signed_digest = hex_simd::encode_to_string(sha2::Sha256::digest(&payload), hex_simd::AsciiCase::Lower);
        let trailer = build_put_file_auth_trailer(&url, &Method::PUT, nonce, &signed_digest).expect("trailer should build");
        let query = PutFileQuery {
            disk: "disk-a".to_string(),
            volume: "bucket".to_string(),
            path: "object/part.1".to_string(),
            append: false,
            size: i64::try_from(payload.len()).expect("size"),
            put_file_auth: Some("digest-trailer-v1".to_string()),
            put_file_nonce: Some(nonce),
            put_file_server_epoch: None,
        };
        let mut wire = payload.clone();
        wire.extend_from_slice(&trailer);
        let chunks: Vec<Result<Bytes, io::Error>> = wire.chunks(1500).map(|c| Ok(Bytes::copy_from_slice(c))).collect();

        let copied = write_authenticated_put_file(&disk, iter(chunks), &query, nonce, &url)
            .await
            .expect("fragmented authenticated write should publish");
        assert_eq!(copied, payload.len() as u64);
        let stored = disk.read_all("bucket", "object/part.1").await.expect("read published shard");
        assert_eq!(stored.as_ref(), payload.as_slice());
    }

    #[tokio::test]
    async fn put_file_auth_append_body_rejects_missing_trailer() {
        let nonce = uuid::Uuid::parse_str("44444444-5555-4666-8777-888888888888").expect("nonce");
        let url = concat!(
            "/rustfs/rpc/put_file_stream?disk=disk-a&volume=bucket&path=object%2Fpart.1",
            "&append=true&size=0&put_file_auth=digest-trailer-v1&put_file_nonce=44444444-5555-4666-8777-888888888888"
        );
        let query = PutFileQuery {
            disk: "disk-a".to_string(),
            volume: "bucket".to_string(),
            path: "object/part.1".to_string(),
            append: true,
            size: 0,
            put_file_auth: Some("digest-trailer-v1".to_string()),
            put_file_nonce: Some(nonce),
            put_file_server_epoch: Some(*super::PUT_FILE_CAPABILITY_SERVER_EPOCH),
        };
        let body = iter(vec![Ok::<Bytes, io::Error>(Bytes::from_static(b"append-data"))]);
        let mut writer = Vec::new();

        let err = write_put_file_body_chunks_to_writer(body, &mut writer, &query, Some(nonce), url)
            .await
            .expect_err("missing trailer must fail");

        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(err.to_string(), "put_file auth trailer is incomplete");
    }

    #[tokio::test]
    async fn authenticated_create_tamper_preserves_existing_local_file() {
        let _ = rustfs_credentials::set_global_rpc_secret("put-file-auth-body-test-secret".to_string());
        let (disk, _dir) = new_put_file_test_disk().await;
        disk.write_all("bucket", "object/part.1", Bytes::from_static(b"old-data"))
            .await
            .expect("existing data should be written");
        let nonce = uuid::Uuid::parse_str("55555555-6666-4777-8888-999999999999").expect("nonce");
        let url = concat!(
            "/rustfs/rpc/put_file_stream?disk=disk-a&volume=bucket&path=object%2Fpart.1",
            "&append=false&size=11&put_file_auth=digest-trailer-v1&put_file_nonce=55555555-6666-4777-8888-999999999999"
        );
        let signed_digest = hex_simd::encode_to_string(sha2::Sha256::digest(b"hello world"), hex_simd::AsciiCase::Lower);
        let trailer = build_put_file_auth_trailer(url, &Method::PUT, nonce, &signed_digest).expect("trailer should build");
        let query = PutFileQuery {
            disk: "disk-a".to_string(),
            volume: "bucket".to_string(),
            path: "object/part.1".to_string(),
            append: false,
            size: 11,
            put_file_auth: Some("digest-trailer-v1".to_string()),
            put_file_nonce: Some(nonce),
            put_file_server_epoch: None,
        };
        let mut payload = b"hello worle".to_vec();
        payload.extend_from_slice(&trailer);

        let err =
            write_authenticated_put_file(&disk, iter(vec![Ok::<Bytes, io::Error>(Bytes::from(payload))]), &query, nonce, url)
                .await
                .expect_err("tampered body must not publish");

        assert_eq!(err.0, "write_body");
        assert_eq!(
            disk.read_all("bucket", "object/part.1")
                .await
                .expect("existing data should remain"),
            Bytes::from_static(b"old-data")
        );
    }

    #[cfg(feature = "internode-transport")]
    #[tokio::test]
    async fn peer_transport_bounded_read_reports_truncation_without_a_background_permit() {
        let dir = tempfile::tempdir().expect("temporary disk");
        let path = dir.path().join("shard");
        tokio::fs::write(&path, b"abcd").await.expect("initial shard");
        let file = tokio::fs::File::open(&path).await.expect("open shard");
        let mut reader = super::ExternalReadCompletion {
            reader: Box::new(file.take(4)),
            remaining: Some(4),
            completion: None,
        };
        let mut data = [0; 2];
        reader.read_exact(&mut data).await.expect("first bytes");
        assert_eq!(&data, b"ab");
        tokio::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .await
            .expect("open for truncation")
            .set_len(2)
            .await
            .expect("truncate shard");
        assert_eq!(reader.read(&mut []).await.expect("empty caller buffer"), 0);
        assert_eq!(
            reader.read(&mut data).await.expect_err("premature EOF").kind(),
            io::ErrorKind::UnexpectedEof
        );
    }

    #[cfg(feature = "internode-transport")]
    #[tokio::test]
    async fn peer_transport_staged_write_waits_for_verified_eof_and_preserves_append() {
        let (disk, dir) = new_put_file_test_disk().await;
        let mut query = PutFileQuery {
            volume: "bucket".into(),
            path: "part".into(),
            size: 3,
            ..Default::default()
        };
        super::write_staged_put_file(
            &disk,
            iter([Ok::<_, io::Error>(Bytes::from_static(b"old"))]),
            &query,
            super::StagedWriteAuth::VerifiedStream,
        )
        .await
        .expect("publish original bytes");
        for append in [false, true] {
            query.append = append;
            let unverified = iter([
                Ok(Bytes::from_static(b"new")),
                Err(io::Error::new(io::ErrorKind::InvalidData, "unverified EOF")),
            ]);
            let (stage, cause) = super::write_staged_put_file(&disk, unverified, &query, super::StagedWriteAuth::VerifiedStream)
                .await
                .expect_err("final verification failed");
            assert_eq!(stage, "write_body");
            assert_eq!(
                cause.downcast_ref::<io::Error>().expect("original verification error").kind(),
                io::ErrorKind::InvalidData
            );
            assert_eq!(disk.read_all("bucket", "part").await.expect("existing bytes"), Bytes::from_static(b"old"));
        }
        for incorrect in [Bytes::from_static(b"no"), Bytes::from_static(b"extra")] {
            let (stage, cause) = super::write_staged_put_file(
                &disk,
                iter([Ok::<_, io::Error>(incorrect)]),
                &query,
                super::StagedWriteAuth::VerifiedStream,
            )
            .await
            .expect_err("declared append length must match");
            assert_eq!(stage, "verify_size");
            assert_eq!(
                cause.downcast_ref::<io::Error>().expect("length error").kind(),
                io::ErrorKind::UnexpectedEof
            );
            assert_eq!(
                disk.read_all("bucket", "part")
                    .await
                    .expect("original after a length mismatch"),
                Bytes::from_static(b"old")
            );
        }
        super::write_staged_put_file(
            &disk,
            iter([Ok::<_, io::Error>(Bytes::from_static(b"new"))]),
            &query,
            super::StagedWriteAuth::VerifiedStream,
        )
        .await
        .expect("append verified bytes");
        assert_eq!(
            disk.read_all("bucket", "part").await.expect("appended bytes"),
            Bytes::from_static(b"oldnew")
        );
        for entry in std::fs::read_dir(dir.path().join("bucket")).expect("bucket entries") {
            assert!(
                !entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".rustfs-put-")
            );
        }
    }

    #[tokio::test]
    async fn authenticated_create_truncation_preserves_existing_local_file() {
        let _ = rustfs_credentials::set_global_rpc_secret("put-file-auth-body-test-secret".to_string());
        let (disk, _dir) = new_put_file_test_disk().await;
        disk.write_all("bucket", "object/part.1", Bytes::from_static(b"old-data"))
            .await
            .expect("existing data should be written");
        let nonce = uuid::Uuid::parse_str("66666666-7777-4888-8999-aaaaaaaaaaaa").expect("nonce");
        let url = concat!(
            "/rustfs/rpc/put_file_stream?disk=disk-a&volume=bucket&path=object%2Fpart.1",
            "&append=false&size=11&put_file_auth=digest-trailer-v1&put_file_nonce=66666666-7777-4888-8999-aaaaaaaaaaaa"
        );
        let query = PutFileQuery {
            disk: "disk-a".to_string(),
            volume: "bucket".to_string(),
            path: "object/part.1".to_string(),
            append: false,
            size: 11,
            put_file_auth: Some("digest-trailer-v1".to_string()),
            put_file_nonce: Some(nonce),
            put_file_server_epoch: None,
        };

        let err = write_authenticated_put_file(
            &disk,
            iter(vec![Ok::<Bytes, io::Error>(Bytes::from_static(b"short"))]),
            &query,
            nonce,
            url,
        )
        .await
        .expect_err("truncated body must not publish");

        assert_eq!(err.0, "write_body");
        assert_eq!(
            disk.read_all("bucket", "object/part.1")
                .await
                .expect("existing data should remain"),
            Bytes::from_static(b"old-data")
        );
    }

    #[tokio::test]
    async fn authenticated_append_missing_trailer_preserves_existing_local_file() {
        let (disk, _dir) = new_put_file_test_disk().await;
        disk.write_all("bucket", "object/part.1", Bytes::from_static(b"old-data"))
            .await
            .expect("existing data should be written");
        let nonce = uuid::Uuid::parse_str("77777777-8888-4999-8aaa-bbbbbbbbbbbb").expect("nonce");
        let url = concat!(
            "/rustfs/rpc/put_file_stream?disk=disk-a&volume=bucket&path=object%2Fpart.1",
            "&append=true&size=0&put_file_auth=digest-trailer-v1&put_file_nonce=77777777-8888-4999-8aaa-bbbbbbbbbbbb"
        );
        let query = PutFileQuery {
            disk: "disk-a".to_string(),
            volume: "bucket".to_string(),
            path: "object/part.1".to_string(),
            append: true,
            size: 0,
            put_file_auth: Some("digest-trailer-v1".to_string()),
            put_file_nonce: Some(nonce),
            put_file_server_epoch: None,
        };

        let err = write_authenticated_put_file(
            &disk,
            iter(vec![Ok::<Bytes, io::Error>(Bytes::from_static(b"append-data"))]),
            &query,
            nonce,
            url,
        )
        .await
        .expect_err("missing trailer must not publish");

        assert_eq!(err.0, "write_body");
        assert_eq!(
            disk.read_all("bucket", "object/part.1")
                .await
                .expect("existing data should remain"),
            Bytes::from_static(b"old-data")
        );
    }

    #[tokio::test]
    async fn authenticated_append_publishes_existing_and_new_bytes() {
        let _ = rustfs_credentials::set_global_rpc_secret("put-file-auth-body-test-secret".to_string());
        let (disk, _dir) = new_put_file_test_disk().await;
        disk.write_all("bucket", "object/part.1", Bytes::from_static(b"old-data"))
            .await
            .expect("existing data should be written");
        let nonce = uuid::Uuid::parse_str("88888888-9999-4aaa-8bbb-cccccccccccc").expect("nonce");
        let url = concat!(
            "/rustfs/rpc/put_file_stream?disk=disk-a&volume=bucket&path=object%2Fpart.1",
            "&append=true&size=0&put_file_auth=digest-trailer-v1&put_file_nonce=88888888-9999-4aaa-8bbb-cccccccccccc"
        );
        let digest = hex_simd::encode_to_string(sha2::Sha256::digest(b"append-data"), hex_simd::AsciiCase::Lower);
        let trailer = build_put_file_auth_trailer(url, &Method::PUT, nonce, &digest).expect("trailer should build");
        let query = PutFileQuery {
            disk: "disk-a".to_string(),
            volume: "bucket".to_string(),
            path: "object/part.1".to_string(),
            append: true,
            size: 0,
            put_file_auth: Some("digest-trailer-v1".to_string()),
            put_file_nonce: Some(nonce),
            put_file_server_epoch: None,
        };
        let mut payload = b"append-data".to_vec();
        payload.extend_from_slice(&trailer);

        let copied =
            write_authenticated_put_file(&disk, iter(vec![Ok::<Bytes, io::Error>(Bytes::from(payload))]), &query, nonce, url)
                .await
                .expect("authenticated append should publish");

        assert_eq!(copied, 11);
        assert_eq!(
            disk.read_all("bucket", "object/part.1")
                .await
                .expect("published data should be readable"),
            Bytes::from_static(b"old-dataappend-data")
        );
    }

    #[tokio::test]
    async fn concurrent_authenticated_appends_preserve_both_payloads_without_staging() {
        let _ = rustfs_credentials::set_global_rpc_secret("put-file-auth-body-test-secret".to_string());
        let (disk, dir) = new_put_file_test_disk().await;
        disk.write_all("bucket", "object/part.1", Bytes::from_static(b"old-data"))
            .await
            .expect("existing data should be written");

        let first_nonce = uuid::Uuid::parse_str("99999999-aaaa-4bbb-8ccc-dddddddddddd").expect("first nonce");
        let first_url = concat!(
            "/rustfs/rpc/put_file_stream?disk=disk-a&volume=bucket&path=object%2Fpart.1",
            "&append=true&size=0&put_file_auth=digest-trailer-v1&put_file_nonce=99999999-aaaa-4bbb-8ccc-dddddddddddd"
        );
        let first_digest = hex_simd::encode_to_string(sha2::Sha256::digest(b"first"), hex_simd::AsciiCase::Lower);
        let first_trailer =
            build_put_file_auth_trailer(first_url, &Method::PUT, first_nonce, &first_digest).expect("first trailer should build");
        let mut first_payload = b"first".to_vec();
        first_payload.extend_from_slice(&first_trailer);

        let second_nonce = uuid::Uuid::parse_str("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee").expect("second nonce");
        let second_url = concat!(
            "/rustfs/rpc/put_file_stream?disk=disk-a&volume=bucket&path=object%2Fpart.1",
            "&append=true&size=0&put_file_auth=digest-trailer-v1&put_file_nonce=aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
        );
        let second_digest = hex_simd::encode_to_string(sha2::Sha256::digest(b"second"), hex_simd::AsciiCase::Lower);
        let second_trailer = build_put_file_auth_trailer(second_url, &Method::PUT, second_nonce, &second_digest)
            .expect("second trailer should build");
        let mut second_payload = b"second".to_vec();
        second_payload.extend_from_slice(&second_trailer);

        let query = PutFileQuery {
            disk: "disk-a".to_string(),
            volume: "bucket".to_string(),
            path: "object/part.1".to_string(),
            append: true,
            size: 0,
            put_file_auth: Some("digest-trailer-v1".to_string()),
            put_file_nonce: Some(first_nonce),
            put_file_server_epoch: None,
        };
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let first_disk = disk.clone();
        let first_query = query.clone();
        let first = tokio::spawn(async move {
            write_authenticated_put_file(
                &first_disk,
                GatedPutBody {
                    started: Some(started_tx),
                    release: release_rx,
                    payload: Some(Bytes::from(first_payload)),
                },
                &first_query,
                first_nonce,
                first_url,
            )
            .await
        });
        started_rx.await.expect("first append should start reading its body");

        let second_disk = disk.clone();
        let mut second_query = query;
        second_query.put_file_nonce = Some(second_nonce);
        let second = tokio::spawn(async move {
            write_authenticated_put_file(
                &second_disk,
                iter(vec![Ok::<Bytes, io::Error>(Bytes::from(second_payload))]),
                &second_query,
                second_nonce,
                second_url,
            )
            .await
        });
        tokio::task::yield_now().await;
        assert!(!second.is_finished(), "second append must wait while the first holds the target lock");

        release_tx.send(()).expect("first append should still be waiting");
        assert_eq!(
            first
                .await
                .expect("first append task should join")
                .expect("first append should succeed"),
            5
        );
        assert_eq!(
            second
                .await
                .expect("second append task should join")
                .expect("second append should succeed"),
            6
        );
        let final_data = disk
            .read_all("bucket", "object/part.1")
            .await
            .expect("final data should be readable");
        assert!(
            final_data == Bytes::from_static(b"old-datafirstsecond") || final_data == Bytes::from_static(b"old-datasecondfirst"),
            "both complete append payloads must be preserved: {final_data:?}"
        );

        let object_dir = dir.path().join("bucket/object");
        let entries = std::fs::read_dir(object_dir).expect("object directory should be readable");
        assert!(
            entries
                .map(|entry| entry.expect("directory entry should be readable").file_name())
                .all(|name| !name.to_string_lossy().starts_with(".rustfs-put-")),
            "successful concurrent appends must not leave staging files"
        );
    }

    #[tokio::test]
    async fn legacy_and_authenticated_appends_share_the_target_lock() {
        let _ = rustfs_credentials::set_global_rpc_secret("put-file-auth-body-test-secret".to_string());
        let (disk, _dir) = new_put_file_test_disk().await;
        disk.write_all("bucket", "object/part.1", Bytes::from_static(b"old-data"))
            .await
            .expect("existing data should be written");
        let nonce = uuid::Uuid::parse_str("bbbbbbbb-cccc-4ddd-8eee-ffffffffffff").expect("nonce");
        let url = concat!(
            "/rustfs/rpc/put_file_stream?disk=disk-a&volume=bucket&path=object%2Fpart.1",
            "&append=true&size=0&put_file_auth=digest-trailer-v1&put_file_nonce=bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"
        );
        let digest = hex_simd::encode_to_string(sha2::Sha256::digest(b"authenticated"), hex_simd::AsciiCase::Lower);
        let trailer = build_put_file_auth_trailer(url, &Method::PUT, nonce, &digest).expect("trailer should build");
        let mut payload = b"authenticated".to_vec();
        payload.extend_from_slice(&trailer);
        let query = PutFileQuery {
            disk: "disk-a".to_string(),
            volume: "bucket".to_string(),
            path: "object/part.1".to_string(),
            append: true,
            size: 0,
            put_file_auth: Some("digest-trailer-v1".to_string()),
            put_file_nonce: Some(nonce),
            put_file_server_epoch: None,
        };

        let legacy_lock = put_file_target_lock(&disk, &query);
        let (legacy_started_tx, legacy_started_rx) = tokio::sync::oneshot::channel();
        let (legacy_release_tx, legacy_release_rx) = tokio::sync::oneshot::channel();
        let legacy_disk = disk.clone();
        let legacy = tokio::spawn(async move {
            let _guard = legacy_lock.lock_owned().await;
            legacy_started_tx.send(()).expect("test should observe legacy lock");
            legacy_release_rx.await.expect("legacy append should be released");
            let mut file = legacy_disk
                .append_file("bucket", "object/part.1")
                .await
                .expect("legacy append should open");
            file.write_all(b"legacy").await.expect("legacy append should write");
            file.shutdown().await.expect("legacy append should finish");
        });
        legacy_started_rx.await.expect("legacy append should hold the target lock");

        let authenticated_disk = disk.clone();
        let authenticated_query = query.clone();
        let authenticated = tokio::spawn(async move {
            write_authenticated_put_file(
                &authenticated_disk,
                iter(vec![Ok::<Bytes, io::Error>(Bytes::from(payload))]),
                &authenticated_query,
                nonce,
                url,
            )
            .await
        });
        tokio::task::yield_now().await;
        assert!(!authenticated.is_finished(), "authenticated append must wait for legacy append");

        legacy_release_tx.send(()).expect("legacy append should still be waiting");
        legacy.await.expect("legacy append task should join");
        authenticated
            .await
            .expect("authenticated append task should join")
            .expect("authenticated append should succeed");
        assert_eq!(
            disk.read_all("bucket", "object/part.1")
                .await
                .expect("final data should be readable"),
            Bytes::from_static(b"old-datalegacyauthenticated")
        );
    }

    #[tokio::test]
    async fn background_pipe_memory_denial_fails_walk_and_namespace_bodies() {
        const CHILD: &str = "RUSTFS_PIPE_MEMORY_TEST_CHILD";
        const TEST: &str = "storage::rpc::http_service::tests::background_pipe_memory_denial_fails_walk_and_namespace_bodies";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
                .args(["--exact", TEST, "--nocapture", "--test-threads=1"])
                .env(CHILD, "1")
                .output()
                .expect("isolated process memory owner test");
            assert!(
                output.status.success(),
                "background pipe memory: {}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("BACKGROUND_PIPE_MEMORY_OK"));
            return;
        }

        use crate::storage::storage_api::ecstore_disk::with_background_resource_unit;
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use std::num::NonZeroU16;
        let memory = crate::storage_api::startup::background::BackgroundMemoryBudget::new();
        assert!(memory.install(), "install the isolated process memory owner");
        let physical = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
        for mode in ["legacy", "capable", "namespace"] {
            let capacity = if mode == "namespace" {
                super::NS_SCANNER_STREAM_BUFFER_SIZE
            } else {
                DEFAULT_READ_BUFFER_SIZE
            };
            memory.set_sampled_limit(u64::try_from(capacity).expect("capacity fits u64"), Duration::from_secs(30));
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let body = with_background_resource_unit(physical.try_acquire().expect("physical admission"), async {
                if mode == "namespace" {
                    ns_scanner_response_body(move |mut writer, _| async move {
                        release_rx.await.expect("release namespace producer");
                        writer.write_all(b"namespace").await
                    })
                } else {
                    walk_dir_response_body(mode == "capable", false, move |mut writer| async move {
                        release_rx.await.expect("release directory producer");
                        writer.write_all(b"directory").await?;
                        Ok(())
                    })
                    .await
                    .expect("prepare directory stream")
                }
            })
            .await;
            assert_eq!(physical.snapshot().active, 0, "the escaped pipe must not retain disk capacity");
            let collected = BodyExt::collect(body);
            tokio::pin!(collected);
            assert!(futures_util::poll!(&mut collected).is_pending());
            assert_eq!(memory.snapshot().used, u64::try_from(capacity).expect("capacity fits u64"));
            release_tx
                .send(())
                .expect("release the producer after output staging reserves the budget");
            tokio::time::timeout(Duration::from_secs(2), &mut collected)
                .await
                .expect("bounded failed body")
                .expect_err("pipe admission denial must not turn into successful empty EOF");
            assert_eq!(memory.snapshot().used, 0, "failed body must release its output allocation");
        }
        println!("BACKGROUND_PIPE_MEMORY_OK");
    }

    #[tokio::test]
    async fn namespace_encode_allocation_failure_terminates_http_body() {
        const CHILD: &str = "RUSTFS_NAMESPACE_ENCODE_MEMORY_TEST_CHILD";
        const TEST: &str = "storage::rpc::http_service::tests::namespace_encode_allocation_failure_terminates_http_body";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
                .args(["--exact", TEST, "--nocapture", "--test-threads=1"])
                .env(CHILD, "1")
                .output()
                .expect("isolated namespace encoding memory owner");
            assert!(
                output.status.success(),
                "namespace encoding memory: {}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("NAMESPACE_ENCODE_MEMORY_OK"));
            return;
        }

        use crate::storage::storage_api::ecstore_disk::with_background_resource_unit;
        use crate::storage::storage_api::rpc_consumer::http_service::BackgroundEncodeBuffer;
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use std::num::NonZeroU16;
        use std::sync::Arc;
        let memory = crate::storage_api::startup::background::BackgroundMemoryBudget::new();
        assert!(memory.install(), "install the isolated process memory owner");
        let physical = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
        let capacity = super::NS_SCANNER_STREAM_BUFFER_SIZE;
        for phase in ["payload", "envelope"] {
            memory.set_sampled_limit(u64::try_from(2 * capacity).expect("budget fits u64"), Duration::from_secs(30));
            let source = vec![0_u8; if phase == "payload" { capacity + 1 } else { capacity / 2 }];
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let (failure_tx, failure_rx) = tokio::sync::oneshot::channel();
            let producer_memory = memory.clone();
            let body = with_background_resource_unit(physical.try_acquire().expect("physical admission"), async {
                ns_scanner_response_body(move |writer, _| async move {
                    release_rx.await.expect("release namespace encoding producer");
                    let captured = writer.memory_budget().expect("pipe retains the admitted memory owner");
                    assert!(Arc::ptr_eq(&captured, &producer_memory));
                    let mut payload = BackgroundEncodeBuffer::new(captured.clone(), 2 * capacity);
                    let mut envelope = BackgroundEncodeBuffer::new(captured.clone(), 2 * capacity);
                    let result = if phase == "payload" {
                        std::io::Write::write_all(&mut payload, &source)
                    } else {
                        std::io::Write::write_all(&mut payload, &source).expect("inner payload fits");
                        std::io::Write::write_all(&mut envelope, &source).expect("initial envelope storage fits");
                        std::io::Write::write_all(&mut envelope, &[1])
                    };
                    let error = result.expect_err("encoding must fail before attempting a pipe write");
                    failure_tx
                        .send((error.kind(), captured.snapshot().used))
                        .expect("record the actual encoding failure");
                    Err(error)
                })
            })
            .await;
            assert_eq!(physical.snapshot().active, 0, "encoding does not retain physical admission");
            let collected = BodyExt::collect(body);
            tokio::pin!(collected);
            assert!(futures_util::poll!(&mut collected).is_pending());
            assert_eq!(memory.snapshot().used, u64::try_from(capacity).expect("reader storage fits u64"));
            release_tx.send(()).expect("release the encoding producer");
            tokio::time::timeout(Duration::from_secs(2), &mut collected)
                .await
                .expect("bounded encoding failure")
                .expect_err("encoding denial must not become successful empty EOF");
            let (kind, retained) = failure_rx.await.expect("the producer reached encoding admission");
            assert_eq!(kind, io::ErrorKind::WouldBlock);
            let expected = if phase == "payload" { capacity } else { 2 * capacity };
            assert_eq!(retained, u64::try_from(expected).expect("retained storage fits u64"));
            assert_eq!(memory.snapshot().used, 0, "failed encoding and body release every allocation");
        }
        println!("NAMESPACE_ENCODE_MEMORY_OK");
    }

    #[tokio::test]
    async fn walk_dir_body_surfaces_background_failure_after_data() {
        let body = walk_dir_response_body(true, true, |mut writer| async move {
            writer.write_all(b"partial walk data").await?;
            Err(DiskError::Io(io::Error::other("remote walk_dir failed")))
        })
        .await
        .expect("partial output should retain the streaming response");
        let err = BodyExt::collect(body)
            .await
            .expect_err("failed completion must fail body collection");

        assert!(err.to_string().contains("remote walk_dir failed"));
    }

    #[tokio::test]
    async fn walk_dir_body_preserves_data_after_success() {
        let body = walk_dir_response_body(true, true, |mut writer| async move {
            writer.write_all(b"complete walk data").await?;
            Ok(())
        })
        .await
        .expect("successful response should be prepared");
        let bytes = BodyExt::collect(body)
            .await
            .expect("successful completion should preserve the body")
            .to_bytes();

        assert_eq!(bytes, Bytes::from_static(b"complete walk data"));
    }

    #[tokio::test]
    async fn walk_dir_pre_stream_missing_errors_remain_typed_for_capable_peers() {
        let error = match walk_dir_response_body(true, true, |_writer| async { Err(DiskError::FileNotFound) }).await {
            Ok(_) => panic!("capable peers should receive a pre-stream missing-path result"),
            Err(error) => error,
        };
        assert!(matches!(error, DiskError::FileNotFound));

        let body = walk_dir_response_body(false, false, |_writer| async { Err(DiskError::FileNotFound) })
            .await
            .expect("legacy peers should retain their clean-EOF behavior");
        assert!(
            BodyExt::collect(body)
                .await
                .expect("legacy missing-path response should remain clean EOF")
                .to_bytes()
                .is_empty()
        );

        let body = walk_dir_response_body(true, true, |_writer| async { Ok(()) })
            .await
            .expect("an empty successful walk should complete during preflight");
        assert!(
            BodyExt::collect(body)
                .await
                .expect("empty successful walk should remain a complete body")
                .to_bytes()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn capable_walk_without_missing_report_streams_before_producer_finishes() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let body = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            walk_dir_response_body(true, false, move |mut writer| async move {
                let _ = started_tx.send(());
                release_rx.await.expect("test should release the walk producer");
                writer.write_all(b"partial walk data").await?;
                Err(DiskError::Io(io::Error::other("remote walk_dir failed")))
            }),
        )
        .await
        .expect("ordinary v1 streams must return before the producer's first output")
        .expect("ordinary v1 stream response should be prepared");

        started_rx.await.expect("walk producer should start");
        release_tx.send(()).expect("walk producer should be released");
        let error = BodyExt::collect(body)
            .await
            .expect_err("terminal producer errors must still fail ordinary v1 streams");
        assert!(error.to_string().contains("remote walk_dir failed"));
    }

    #[tokio::test]
    async fn walk_dir_body_records_operation_sent_bytes() {
        let metrics = global_internode_metrics();
        let before = metrics.snapshot().sent_bytes_total;
        let payload = Bytes::from_static(b"metered walk data");
        let expected_len = u64::try_from(payload.len()).expect("test payload length should fit u64");
        let body = walk_dir_response_body(true, true, move |mut writer| async move {
            writer.write_all(&payload).await?;
            Ok(())
        })
        .await
        .expect("successful response should be prepared");

        let bytes = BodyExt::collect(body)
            .await
            .expect("successful completion should preserve the metered body")
            .to_bytes();
        let after = metrics.snapshot().sent_bytes_total;

        assert_eq!(bytes, Bytes::from_static(b"metered walk data"));
        assert!(
            after >= before.saturating_add(expected_len),
            "walk_dir response body should record streamed bytes as internode sent bytes: before={before}, after={after}, expected_delta={expected_len}"
        );
    }

    #[tokio::test]
    async fn walk_dir_completion_stream_surfaces_cancelled_producer() {
        let (completion_tx, completion_rx) = tokio::sync::oneshot::channel();
        drop(completion_tx);
        let stream = iter([Ok::<Bytes, io::Error>(Bytes::from_static(b"partial walk data"))]);
        let body = super::Body::from_stream(append_walk_dir_completion(stream, completion_rx, true));

        let err = BodyExt::collect(body)
            .await
            .expect_err("a cancelled producer must fail body collection");

        assert!(err.to_string().contains("ended without a result"));
    }

    #[tokio::test]
    async fn dropping_walk_dir_body_cancels_blocked_producer() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
        let body = walk_dir_response_body(true, false, move |_writer| async move {
            let _drop_notifier = DropNotifier(Some(dropped_tx));
            let _ = started_tx.send(());
            std::future::pending::<Result<(), DiskError>>().await
        })
        .await
        .expect("ordinary streams should start without a first-chunk preflight");

        started_rx.await.expect("walk producer should start");
        drop(body);

        tokio::time::timeout(std::time::Duration::from_secs(1), dropped_rx)
            .await
            .expect("dropping the response body should cancel the walk producer")
            .expect("drop notifier should send a cancellation signal");
    }

    #[tokio::test]
    async fn legacy_walk_dir_client_keeps_clean_eof_compatibility() {
        let body = walk_dir_response_body(false, false, |mut writer| async move {
            writer.write_all(b"legacy partial data").await?;
            Err(DiskError::Io(io::Error::other("remote walk_dir failed")))
        })
        .await
        .expect("legacy response should preserve clean EOF compatibility");

        let bytes = BodyExt::collect(body)
            .await
            .expect("legacy clients must retain clean EOF until they advertise stream completion support")
            .to_bytes();

        assert_eq!(bytes, Bytes::from_static(b"legacy partial data"));
    }

    #[tokio::test]
    async fn legacy_walk_dir_client_keeps_clean_eof_when_producer_is_cancelled() {
        let (completion_tx, completion_rx) = tokio::sync::oneshot::channel();
        drop(completion_tx);
        let stream = iter([Ok::<Bytes, io::Error>(Bytes::from_static(b"legacy partial data"))]);
        let body = super::Body::from_stream(append_walk_dir_completion(stream, completion_rx, false));

        let bytes = BodyExt::collect(body)
            .await
            .expect("legacy clients must retain clean EOF after producer cancellation")
            .to_bytes();

        assert_eq!(bytes, Bytes::from_static(b"legacy partial data"));
    }

    #[test]
    fn walk_dir_completion_requires_the_exact_signed_query_capability() {
        let legacy: WalkDirQuery = serde_urlencoded::from_str("disk=disk-a").expect("legacy query should parse");
        let unknown: WalkDirQuery =
            serde_urlencoded::from_str("disk=disk-a&walk_dir_stream_completion=error-v2").expect("unknown query should parse");
        let capable: WalkDirQuery =
            serde_urlencoded::from_str("disk=disk-a&walk_dir_stream_completion=error-v1").expect("capable query should parse");

        assert!(!supports_walk_dir_stream_completion(&legacy));
        assert!(!supports_walk_dir_stream_completion(&unknown));
        assert!(supports_walk_dir_stream_completion(&capable));
    }

    #[test]
    fn walk_dir_completion_requires_matching_signed_body_digest() {
        let body = br#"{"bucket":"bucket-a"}"#;
        let digest = hex_simd::encode_to_string(sha2::Sha256::digest(body), hex_simd::AsciiCase::Lower);
        let capable: WalkDirQuery = serde_urlencoded::from_str(&format!(
            "disk=disk-a&walk_dir_stream_completion=error-v1&{WALK_DIR_BODY_SHA256_QUERY}={digest}"
        ))
        .expect("capable query should parse");
        let missing: WalkDirQuery =
            serde_urlencoded::from_str("disk=disk-a&walk_dir_stream_completion=error-v1").expect("query should parse");
        let legacy: WalkDirQuery = serde_urlencoded::from_str("disk=disk-a").expect("legacy query should parse");

        assert!(verify_walk_dir_body_digest(&capable, body));
        assert!(!verify_walk_dir_body_digest(&capable, b"tampered"));
        assert!(!verify_walk_dir_body_digest(&missing, body));
        assert!(verify_walk_dir_body_digest(&legacy, b"legacy body"));
        assert_eq!(validate_walk_dir_completion_request(&capable, body), Some(true));
        assert_eq!(validate_walk_dir_completion_request(&legacy, b"legacy body"), Some(false));
        assert_eq!(validate_walk_dir_completion_request(&capable, b"tampered"), None);
    }

    #[tokio::test]
    async fn read_file_body_stream_keeps_full_stream_when_length_is_zero() {
        let (reader, mut writer) = tokio::io::duplex(64);
        tokio::spawn(async move {
            writer.write_all(b"hello world").await.expect("write succeeds");
        });

        let mut stream = read_file_body_stream(reader, 0, INTERNODE_OPERATION_READ_FILE_STREAM);
        let mut out = Vec::new();
        while let Some(chunk) = stream.next().await {
            out.extend_from_slice(&chunk.expect("chunk succeeds"));
        }

        assert_eq!(out, b"hello world");
    }

    #[tokio::test]
    async fn read_file_body_stream_truncates_to_requested_length() {
        let reader = RejectExtraPollReader { emitted: false };
        let mut stream = read_file_body_stream(reader, 5, INTERNODE_OPERATION_READ_FILE_STREAM);
        let mut out = Vec::new();
        while let Some(chunk) = stream.next().await {
            out.extend_from_slice(&chunk.expect("chunk succeeds"));
        }

        assert_eq!(out, b"hello");
    }

    #[tokio::test]
    async fn read_file_response_frames_bounded_reads_and_preserves_unbounded_reads() {
        for (length, expected_header, expected_body) in
            [(5, Some("5"), b"hello".as_slice()), (0, None, b"hello world".as_slice())]
        {
            let response = super::read_file_response(std::io::Cursor::new(b"hello world".to_vec()), length);
            assert_eq!(
                response
                    .headers()
                    .get(http::header::CONTENT_LENGTH)
                    .map(|value| value.to_str().expect("ASCII length")),
                expected_header
            );
            let body = http_body_util::BodyExt::collect(response.into_body())
                .await
                .expect("read response body")
                .to_bytes();
            assert_eq!(body, expected_body);
        }
    }

    #[test]
    fn read_file_response_does_not_hide_a_short_reader_by_shrinking_the_length() {
        let response = super::read_file_response(std::io::Cursor::new(b"short".to_vec()), 10);
        assert_eq!(response.headers()[http::header::CONTENT_LENGTH], "10");
    }

    #[test]
    fn read_file_body_stream_sizes_buffer_to_requested_length() {
        for (length, expected_capacity) in [
            (0, DEFAULT_READ_BUFFER_SIZE),
            (40 * 1024, 40 * 1024),
            (DEFAULT_READ_BUFFER_SIZE, DEFAULT_READ_BUFFER_SIZE),
            (DEFAULT_READ_BUFFER_SIZE + 1, DEFAULT_READ_BUFFER_SIZE),
        ] {
            assert_eq!(read_file_stream_buffer_size(length), expected_capacity);
        }
    }

    #[test]
    fn read_file_error_response_preserves_typed_disk_errors() {
        for (error, expected) in [
            (DiskError::FileNotFound, rustfs_rio::INTERNODE_FILE_NOT_FOUND),
            (DiskError::VolumeNotFound, rustfs_rio::INTERNODE_VOLUME_NOT_FOUND),
            (DiskError::FileCorrupt, rustfs_rio::INTERNODE_FILE_CORRUPT),
        ] {
            let response = response_with_disk_error(&error, error.to_string());
            assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
            assert_eq!(
                response.headers().get(rustfs_rio::INTERNODE_DISK_ERROR_HEADER),
                Some(&HeaderValue::from_static(expected))
            );
        }

        let response = response_with_disk_error(&DiskError::DiskAccessDenied, "permission denied");
        assert!(response.headers().get(rustfs_rio::INTERNODE_DISK_ERROR_HEADER).is_none());
    }

    #[test]
    fn read_file_failure_logging_downgrades_expected_not_found_probes_without_changing_wire_response() {
        use std::sync::{Arc, Mutex};
        use tracing::{Event, Level, Subscriber, field::Visit};
        use tracing_subscriber::{Layer, Registry, layer::Context as LayerContext, layer::SubscriberExt};

        #[derive(Debug, Default)]
        struct RecordedEvent {
            level: Option<Level>,
            status_code: Option<u64>,
            reason: Option<String>,
            result: Option<String>,
            volume: Option<String>,
        }

        impl Visit for RecordedEvent {
            fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                if field.name() == "status_code" {
                    self.status_code = Some(value);
                }
            }

            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                match field.name() {
                    "reason" => self.reason = Some(value.to_owned()),
                    "result" => self.result = Some(value.to_owned()),
                    "volume" => self.volume = Some(value.to_owned()),
                    _ => {}
                }
            }

            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "volume" {
                    self.volume = Some(format!("{value:?}").trim_matches('"').to_owned());
                }
            }
        }

        struct CaptureLayer(Arc<Mutex<Vec<RecordedEvent>>>);

        impl<S: Subscriber> Layer<S> for CaptureLayer {
            fn on_event(&self, event: &Event<'_>, _ctx: LayerContext<'_, S>) {
                let mut record = RecordedEvent {
                    level: Some(*event.metadata().level()),
                    ..Default::default()
                };
                event.record(&mut record);
                self.0.lock().expect("capture lock").push(record);
            }
        }

        let captured = Arc::new(Mutex::new(Vec::new()));
        let subscriber = Registry::default().with(CaptureLayer(Arc::clone(&captured)));
        let query = super::ReadFileQuery {
            disk: "/data/rustfs1".to_owned(),
            volume: super::MIGRATING_META_BUCKET.to_owned(),
            path: "format.json".to_owned(),
            offset: 0,
            length: 0,
            stream_auth: None,
            stream_auth_nonce: None,
        };

        tracing::subscriber::with_default(subscriber, || {
            for error in [
                DiskError::VolumeNotFound,
                DiskError::FileNotFound,
                DiskError::FileVersionNotFound,
                DiskError::PathNotFound,
            ] {
                super::log_read_file_failure("req-not-found", READ_FILE_STREAM_PATH, &Method::GET, &query, &error);
            }
            super::log_read_file_failure("req-timeout", READ_FILE_STREAM_PATH, &Method::GET, &query, &DiskError::Timeout);
            super::log_read_file_failure("req-corrupt", READ_FILE_STREAM_PATH, &Method::GET, &query, &DiskError::FileCorrupt);
        });

        let events = captured.lock().expect("capture lock");
        assert_eq!(events.len(), 6);
        for event in &events[..4] {
            assert_eq!(event.level, Some(Level::DEBUG), "missing probes must never log ERROR");
            assert_eq!(event.status_code, Some(StatusCode::NOT_FOUND.as_u16() as u64));
            assert_eq!(event.result.as_deref(), Some("not_found"));
            assert_eq!(event.reason.as_deref(), Some("read_file_not_found"));
            assert_eq!(event.volume.as_deref(), Some(super::MIGRATING_META_BUCKET));
        }

        assert_eq!(events[4].level, Some(Level::WARN));
        assert_eq!(events[4].status_code, Some(StatusCode::SERVICE_UNAVAILABLE.as_u16() as u64));
        assert_eq!(events[4].result.as_deref(), Some("unavailable"));
        assert_eq!(events[4].reason.as_deref(), Some("read_file_unavailable"));

        assert_eq!(events[5].level, Some(Level::ERROR));
        assert_eq!(events[5].status_code, Some(StatusCode::INTERNAL_SERVER_ERROR.as_u16() as u64));
        assert_eq!(events[5].result.as_deref(), Some("failed"));
        assert_eq!(events[5].reason.as_deref(), Some("read_file_failed"));

        // Wire compatibility check: remote_disk / rustfs-rio still relies on HTTP 500 + typed header.
        let wire_response = response_with_disk_error(&DiskError::VolumeNotFound, "read file err volume not found");
        assert_eq!(wire_response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            wire_response.headers().get(rustfs_rio::INTERNODE_DISK_ERROR_HEADER),
            Some(&HeaderValue::from_static(rustfs_rio::INTERNODE_VOLUME_NOT_FOUND))
        );
    }

    #[test]
    fn legacy_meta_bucket_alias_maps_only_legacy_system_metadata() {
        assert_eq!(legacy_meta_bucket_alias(".minio.sys").as_deref(), Some(".rustfs.sys"));
        assert_eq!(
            legacy_meta_bucket_alias(".minio.sys/config/iam").as_deref(),
            Some(".rustfs.sys/config/iam")
        );
        assert_eq!(legacy_meta_bucket_alias(".minio.sys-lookalike"), None);
        assert_eq!(legacy_meta_bucket_alias("user-bucket"), None);
    }

    #[tokio::test]
    async fn legacy_format_read_requires_the_original_namespace() {
        let (disk, _dir) = new_put_file_test_disk().await;
        disk.write_all(".rustfs.sys", "format.json", Bytes::from_static(b"rustfs-format"))
            .await
            .expect("RustFS format");
        disk.write_all(".rustfs.sys", "config/settings.json", Bytes::from_static(b"settings"))
            .await
            .expect("migrated configuration");

        for legacy_volume_exists in [false, true] {
            if legacy_volume_exists {
                disk.make_volume(".minio.sys").await.expect("empty legacy volume");
            }
            let result = super::read_file_stream_with_legacy_meta_fallback(&disk, ".minio.sys", "format.json", 0, 0).await;
            assert!(
                matches!(result, Err(DiskError::FileNotFound | DiskError::VolumeNotFound)),
                "a RustFS format must never count as legacy migration evidence"
            );
        }

        disk.write_all(".minio.sys", "format.json", Bytes::from_static(b"minio-format"))
            .await
            .expect("original legacy format");
        for (path, expected) in [
            ("format.json", b"minio-format".as_slice()),
            ("config/settings.json", b"settings"),
        ] {
            let mut reader = super::read_file_stream_with_legacy_meta_fallback(&disk, ".minio.sys", path, 0, 0)
                .await
                .expect("original formats and migrated configuration remain readable");
            let mut data = Vec::new();
            reader.read_to_end(&mut data).await.expect("read metadata");
            assert_eq!(data, expected);
        }
    }

    // ---- the wire: the exact bytes a peer reads for each rpc response body ----
    //
    // Bounded reads use Content-Length so peers can reuse the connection;
    // unbounded reads remain chunked. Pin the framing, payload and interrupted
    // stream bytes independently of the body implementation.

    /// Serves `response` to one HTTP/1.1 request through hyper's server encoder
    /// and returns the raw bytes the peer read until the connection closed. The
    /// date header is off, so the bytes depend on the response alone.
    async fn wire_bytes<B>(response: Response<B>, method: Method) -> Vec<u8>
    where
        B: http_body::Body<Data = Bytes> + Send + 'static,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let response = std::sync::Mutex::new(Some(response));
        let service = hyper::service::service_fn(move |_request| {
            let response = response.lock().ok().and_then(|mut slot| slot.take());
            async move { response.ok_or("one request per connection") }
        });
        let server = tokio::spawn(async move {
            // A body error cuts the connection; what the peer read before the
            // cut is the observation, not the server's own error.
            let _ = server_http1::Builder::new()
                .auto_date_header(false)
                .serve_connection(TokioIo::new(server), service)
                .await;
        });
        let request = format!("{method} /rustfs/rpc/wire HTTP/1.1\r\nhost: peer\r\nconnection: close\r\n\r\n");
        client.write_all(request.as_bytes()).await.expect("the request is written");
        let mut raw = Vec::new();
        client
            .read_to_end(&mut raw)
            .await
            .expect("the response is read until the close");
        server.await.expect("the server task ends");
        raw
    }

    /// `wire_bytes` for the responses whose bytes are all ASCII.
    async fn wire_text<B>(response: Response<B>, method: Method) -> String
    where
        B: http_body::Body<Data = Bytes> + Send + 'static,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        String::from_utf8(wire_bytes(response, method).await).expect("the scripted responses are ASCII")
    }

    fn ok<B>(body: B) -> Response<B> {
        Response::builder()
            .status(StatusCode::OK)
            .body(body)
            .expect("a valid test response")
    }

    /// A reader that yields `data`, pauses once so the server flushes it, then
    /// fails, the way a disk read that breaks mid-file does.
    struct FailAfterData {
        data: Option<&'static [u8]>,
        paused: bool,
    }

    impl io::AsyncRead for FailAfterData {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut io::ReadBuf<'_>) -> Poll<io::Result<()>> {
            if let Some(data) = self.data.take() {
                buf.put_slice(data);
                return Poll::Ready(Ok(()));
            }
            if !self.paused {
                self.paused = true;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Ready(Err(io::Error::other("disk read failed")))
        }
    }

    const WIRE_STATUS_404_GET: &str = "HTTP/1.1 404 Not Found\r\ncontent-type: text/plain; charset=utf-8\r\nconnection: close\r\ncontent-length: 29\r\n\r\ninternode rpc route not found";
    const WIRE_STATUS_404_HEAD: &str =
        "HTTP/1.1 404 Not Found\r\ncontent-type: text/plain; charset=utf-8\r\nconnection: close\r\ncontent-length: 29\r\n\r\n";
    const WIRE_DISK_ERROR_GET: &str = "HTTP/1.1 500 Internal Server Error\r\ncontent-type: text/plain; charset=utf-8\r\nx-rustfs-disk-error: file-not-found\r\nconnection: close\r\ncontent-length: 13\r\n\r\nread file err";
    const WIRE_STATUS_EMPTY_MESSAGE_GET: &str =
        "HTTP/1.1 403 Forbidden\r\ncontent-type: text/plain; charset=utf-8\r\nconnection: close\r\ncontent-length: 0\r\n\r\n";
    const WIRE_EMPTY_OK_GET: &str = "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 0\r\n\r\n";
    const WIRE_EMPTY_OK_HEAD: &str = "HTTP/1.1 200 OK\r\nconnection: close\r\n\r\n";
    const WIRE_READ_FILE_WHOLE: &str =
        "HTTP/1.1 200 OK\r\nconnection: close\r\ntransfer-encoding: chunked\r\n\r\nB\r\nhello world\r\n0\r\n\r\n";
    const WIRE_READ_FILE_RANGED: &str = "HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\nhello";
    const WIRE_READ_FILE_EMPTY: &str = "HTTP/1.1 200 OK\r\nconnection: close\r\ntransfer-encoding: chunked\r\n\r\n0\r\n\r\n";
    const WIRE_READ_FILE_BROKEN: &str =
        "HTTP/1.1 200 OK\r\nconnection: close\r\ntransfer-encoding: chunked\r\n\r\n7\r\npartial\r\n";
    const WIRE_WALK_DIR_STREAMED: &str =
        "HTTP/1.1 200 OK\r\nconnection: close\r\ntransfer-encoding: chunked\r\n\r\n12\r\ncomplete walk data\r\n0\r\n\r\n";
    const WIRE_WALK_DIR_EMPTY: &str = "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 0\r\n\r\n";
    const WIRE_WALK_DIR_LEGACY_CLEAN_END: &str =
        "HTTP/1.1 200 OK\r\nconnection: close\r\ntransfer-encoding: chunked\r\n\r\n13\r\nlegacy partial data\r\n0\r\n\r\n";
    const WIRE_WALK_DIR_FAILED_FIRST: &str = "";
    const WIRE_WALK_DIR_FAILED_AFTER_DATA: &str =
        "HTTP/1.1 200 OK\r\nconnection: close\r\ntransfer-encoding: chunked\r\n\r\n11\r\npartial walk data\r\n";
    const WIRE_NS_SCANNER_COMPLETE: &str =
        "HTTP/1.1 200 OK\r\nconnection: close\r\ntransfer-encoding: chunked\r\n\r\nD\r\nscanner frame\r\n0\r\n\r\n";
    const WIRE_NS_SCANNER_FAILED_AFTER_DATA: &str =
        "HTTP/1.1 200 OK\r\nconnection: close\r\ntransfer-encoding: chunked\r\n\r\n15\r\npartial scanner frame\r\n";

    #[tokio::test]
    async fn rpc_status_responses_keep_their_wire_bytes() {
        let not_found = || super::response_with_status(StatusCode::NOT_FOUND, "internode rpc route not found");
        assert_eq!(wire_text(not_found(), Method::GET).await, WIRE_STATUS_404_GET);
        assert_eq!(wire_text(not_found(), Method::HEAD).await, WIRE_STATUS_404_HEAD);
        assert_eq!(
            wire_text(response_with_disk_error(&DiskError::FileNotFound, "read file err"), Method::GET).await,
            WIRE_DISK_ERROR_GET
        );
        assert_eq!(
            wire_text(super::response_with_status(StatusCode::FORBIDDEN, ""), Method::GET).await,
            WIRE_STATUS_EMPTY_MESSAGE_GET
        );
    }

    #[tokio::test]
    async fn rpc_empty_ok_keeps_its_wire_bytes() {
        assert_eq!(wire_text(super::empty_ok(), Method::GET).await, WIRE_EMPTY_OK_GET);
        assert_eq!(wire_text(super::empty_ok(), Method::HEAD).await, WIRE_EMPTY_OK_HEAD);
    }

    #[tokio::test]
    async fn rpc_capability_responses_keep_their_wire_bytes() {
        let _ = rustfs_credentials::set_global_rpc_secret("put-file-capability-server-test-secret".to_string());
        let challenge = uuid::Uuid::new_v4();
        type ResponseBuilder = Box<dyn Fn() -> Response<super::Body>>;
        let builders: [(&str, ResponseBuilder); 3] = [
            ("put_file", Box::new(move || put_file_capability_response(challenge))),
            (
                "ns_scanner",
                Box::new(move || super::ns_scanner_capability_response(challenge, Default::default())),
            ),
            (
                "ns_scanner with tier generation",
                Box::new(move || {
                    super::ns_scanner_capability_response(
                        challenge,
                        super::NsScannerCapabilityQuery {
                            ns_scanner_tier_registry_generation: Some(true),
                            ns_scanner_tier_registry_preflight: Some(true),
                            ..Default::default()
                        },
                    )
                }),
            ),
        ];
        for (name, build) in builders {
            let response = build();
            assert_eq!(response.status(), StatusCode::OK, "{name}: the proof is signed");
            // Signing is deterministic for one challenge within one process, so
            // a second response carries the same payload.
            let payload = BodyExt::collect(response.into_body())
                .await
                .expect("an in-memory body")
                .to_bytes();
            assert!(!payload.is_empty(), "{name}");
            let raw = wire_bytes(build(), Method::GET).await;
            let head = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/msgpack\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
                payload.len()
            );
            assert_eq!(
                raw.get(..head.len()),
                Some(head.as_bytes()),
                "{name}: {:?}",
                String::from_utf8_lossy(&raw)
            );
            assert_eq!(&raw[head.len()..], &payload[..], "{name}: payload");
        }
    }

    #[tokio::test]
    async fn read_file_stream_responses_keep_their_wire_bytes() {
        let whole = read_file_response(std::io::Cursor::new(b"hello world".to_vec()), 0);
        assert_eq!(wire_text(whole, Method::GET).await, WIRE_READ_FILE_WHOLE);
        let ranged = read_file_response(std::io::Cursor::new(b"hello world".to_vec()), 5);
        assert_eq!(wire_text(ranged, Method::GET).await, WIRE_READ_FILE_RANGED);
        let empty = read_file_response(std::io::Cursor::new(Vec::new()), 0);
        assert_eq!(wire_text(empty, Method::GET).await, WIRE_READ_FILE_EMPTY);
        let broken = read_file_response(
            FailAfterData {
                data: Some(b"partial"),
                paused: false,
            },
            0,
        );
        assert_eq!(wire_text(broken, Method::GET).await, WIRE_READ_FILE_BROKEN);
    }

    #[tokio::test]
    async fn walk_dir_bodies_keep_their_wire_bytes() {
        let streamed = walk_dir_response_body(true, false, |mut writer| async move {
            writer.write_all(b"complete walk data").await?;
            Ok(())
        })
        .await
        .expect("an ordinary stream starts at once");
        assert_eq!(wire_text(ok(streamed), Method::GET).await, WIRE_WALK_DIR_STREAMED);

        let preflighted = walk_dir_response_body(true, true, |mut writer| async move {
            writer.write_all(b"complete walk data").await?;
            Ok(())
        })
        .await
        .expect("a preflighted stream keeps its first chunk");
        assert_eq!(wire_text(ok(preflighted), Method::GET).await, WIRE_WALK_DIR_STREAMED);

        let empty = walk_dir_response_body(true, true, |_writer| async { Ok(()) })
            .await
            .expect("an empty successful walk completes during preflight");
        assert_eq!(wire_text(ok(empty), Method::GET).await, WIRE_WALK_DIR_EMPTY);

        let legacy = walk_dir_response_body(false, false, |mut writer| async move {
            writer.write_all(b"legacy partial data").await?;
            Err(DiskError::Io(io::Error::other("remote walk_dir failed")))
        })
        .await
        .expect("legacy peers keep a clean end");
        assert_eq!(wire_text(ok(legacy), Method::GET).await, WIRE_WALK_DIR_LEGACY_CLEAN_END);

        let failed_first = walk_dir_response_body(true, true, |_writer| async {
            Err(DiskError::Io(io::Error::other("remote walk_dir failed")))
        })
        .await
        .expect("a failure before any data is an error body for capable peers");
        assert_eq!(wire_text(ok(failed_first), Method::GET).await, WIRE_WALK_DIR_FAILED_FIRST);

        // The pause lets the server flush the data before the failure arrives.
        let failed_after_data = walk_dir_response_body(true, false, |mut writer| async move {
            writer.write_all(b"partial walk data").await?;
            tokio::task::yield_now().await;
            Err(DiskError::Io(io::Error::other("remote walk_dir failed")))
        })
        .await
        .expect("an ordinary stream starts at once");
        assert_eq!(wire_text(ok(failed_after_data), Method::GET).await, WIRE_WALK_DIR_FAILED_AFTER_DATA);
    }

    #[tokio::test]
    async fn namespace_scanner_bodies_keep_their_wire_bytes() {
        let complete = ns_scanner_response_body(|mut writer, _disconnect| async move {
            writer.write_all(b"scanner frame").await?;
            Ok(())
        });
        assert_eq!(wire_text(ok(complete), Method::POST).await, WIRE_NS_SCANNER_COMPLETE);

        let failed = ns_scanner_response_body(|mut writer, _disconnect| async move {
            writer.write_all(b"partial scanner frame").await?;
            tokio::task::yield_now().await;
            Err(io::Error::other("remote namespace scanner failed"))
        });
        assert_eq!(wire_text(ok(failed), Method::POST).await, WIRE_NS_SCANNER_FAILED_AFTER_DATA);
    }

    #[tokio::test]
    async fn sharded_put_file_target_lock_separates_tuples_and_handles_long_keys() {
        let (disk_a, _dir_a) = new_put_file_test_disk().await;
        let (disk_b, _dir_b) = new_put_file_test_disk().await;

        let make_query = |volume: &str, path: &str| PutFileQuery {
            disk: "disk-a".to_string(),
            volume: volume.to_string(),
            path: path.to_string(),
            append: false,
            size: 0,
            put_file_auth: None,
            put_file_nonce: None,
            put_file_server_epoch: None,
        };

        let q1 = make_query("ab", "c");
        let q2 = make_query("a", "bc");
        let lock_q1_a = put_file_target_lock(&disk_a, &q1);
        let lock_q1_b = put_file_target_lock(&disk_a, &q1);
        let lock_q2 = put_file_target_lock(&disk_a, &q2);
        let lock_other_disk = put_file_target_lock(&disk_b, &q1);
        assert!(std::sync::Arc::ptr_eq(&lock_q1_a, &lock_q1_b));
        assert!(!std::sync::Arc::ptr_eq(&lock_q1_a, &lock_q2));
        assert!(!std::sync::Arc::ptr_eq(&lock_q1_a, &lock_other_disk));

        let long_path = "segment/".repeat(80);
        let q_long = make_query("bucket", &long_path);
        let lock_long_a = put_file_target_lock(&disk_a, &q_long);
        let lock_long_b = put_file_target_lock(&disk_a, &q_long);
        assert!(std::sync::Arc::ptr_eq(&lock_long_a, &lock_long_b));

        let registry = super::ShardedPutFileTargetLockRegistry::new();
        let held = registry.get_or_create(b"persistent-target");
        drop(registry.get_or_create(b"reused-target"));
        drop(registry.get_or_create(b"reused-target"));
        for i in 0..(super::PUT_FILE_TARGET_LOCK_SHARDS * super::PUT_FILE_TARGET_LOCK_INITIAL_GC_THRESHOLD * 3) {
            let key = format!("ephemeral-{i}");
            drop(registry.get_or_create(key.as_bytes()));
        }
        assert!(std::sync::Arc::ptr_eq(&held, &registry.get_or_create(b"persistent-target")));
        for shard in &registry.shards {
            let guard = shard.lock();
            assert!(guard.entries.len() <= guard.next_gc_threshold);
        }
    }

    #[tokio::test]
    async fn read_file_and_walk_dir_responses_emit_verified_framed_auth_streams() {
        let _ = rustfs_credentials::set_global_rpc_secret("stream-response-auth-test-secret".to_string());
        let read_nonce = uuid::Uuid::new_v4();
        let read_url = format!(
            "/rustfs/rpc/read_file_stream?disk=d1&volume=b&path=p&offset=0&length=11&{STREAM_RESPONSE_AUTH_QUERY}={STREAM_RESPONSE_AUTH_V1}&{STREAM_RESPONSE_AUTH_NONCE_QUERY}={read_nonce}"
        );
        let read_ctx = super::StreamResponseAuthContext {
            domain: StreamResponseAuthDomain::ReadFileStream,
            version: super::StreamResponseAuthVersion::Hmac(super::StreamAuthVersion::V1),
            url: read_url.clone(),
            method: Method::GET,
            nonce: read_nonce,
        };
        let response = super::read_file_response_with_auth(std::io::Cursor::new(b"hello world".to_vec()), 11, Some(read_ctx));
        assert_eq!(
            response
                .headers()
                .get(STREAM_RESPONSE_AUTH_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some(STREAM_RESPONSE_AUTH_V1)
        );
        assert!(
            response.headers().get(http::header::CONTENT_LENGTH).is_none(),
            "authenticated framed response must omit raw payload Content-Length"
        );
        let wire = response.into_body().collect().await.expect("framed body").to_bytes();
        assert_eq!(wire.len(), STREAM_RESPONSE_DATA_HEADER_LEN + 11 + STREAM_RESPONSE_EOF_FRAME_LEN);
        let header: [u8; STREAM_RESPONSE_DATA_HEADER_LEN] = wire[..STREAM_RESPONSE_DATA_HEADER_LEN].try_into().unwrap();
        let payload = &wire[STREAM_RESPONSE_DATA_HEADER_LEN..STREAM_RESPONSE_DATA_HEADER_LEN + 11];
        assert_eq!(payload, b"hello world");
        verify_stream_auth_data_frame(
            StreamResponseAuthDomain::ReadFileStream,
            &read_url,
            &Method::GET,
            read_nonce,
            0,
            &header,
            payload,
        )
        .expect("read_file data frame must verify");
        let eof: [u8; STREAM_RESPONSE_EOF_FRAME_LEN] = wire[STREAM_RESPONSE_DATA_HEADER_LEN + 11..].try_into().unwrap();
        let digest: [u8; 32] = Sha256::digest(payload).into();
        verify_stream_auth_eof_frame(
            StreamResponseAuthDomain::ReadFileStream,
            &read_url,
            &Method::GET,
            read_nonce,
            1,
            11,
            &digest,
            &eof,
        )
        .expect("read_file EOF frame must verify");

        // Empty walk_dir still emits an authenticated EOF frame.
        let walk_nonce = uuid::Uuid::new_v4();
        let walk_url = format!(
            "/rustfs/rpc/walk_dir?disk=d1&{STREAM_RESPONSE_AUTH_QUERY}={STREAM_RESPONSE_AUTH_V1}&{STREAM_RESPONSE_AUTH_NONCE_QUERY}={walk_nonce}"
        );
        let walk_ctx = super::StreamResponseAuthContext {
            domain: StreamResponseAuthDomain::WalkDir,
            version: super::StreamResponseAuthVersion::Hmac(super::StreamAuthVersion::V1),
            url: walk_url.clone(),
            method: Method::GET,
            nonce: walk_nonce,
        };
        let empty_walk = super::walk_dir_response_body_with_auth(true, true, Some(walk_ctx.clone()), |_w| async { Ok(()) })
            .await
            .expect("empty authenticated walk_dir should succeed");
        let empty_wire = empty_walk.collect().await.expect("empty walk wire").to_bytes();
        assert_eq!(empty_wire.len(), STREAM_RESPONSE_EOF_FRAME_LEN);
        let empty_eof: [u8; STREAM_RESPONSE_EOF_FRAME_LEN] = empty_wire[..].try_into().unwrap();
        let empty_digest: [u8; 32] = Sha256::digest([]).into();
        verify_stream_auth_eof_frame(
            StreamResponseAuthDomain::WalkDir,
            &walk_url,
            &Method::GET,
            walk_nonce,
            0,
            0,
            &empty_digest,
            &empty_eof,
        )
        .expect("empty walk_dir EOF frame must verify");

        // Failed mid-stream walk_dir must abort without emitting a signed EOF frame.
        let failed_walk = super::walk_dir_response_body_with_auth(true, false, Some(walk_ctx), |mut w| async move {
            w.write_all(b"partial-entry").await.expect("write partial");
            Err(DiskError::other("injected walk failure"))
        })
        .await
        .expect("stream starts before producer error");
        assert!(
            failed_walk.collect().await.is_err(),
            "failed walk_dir stream must error rather than emit an EOF frame"
        );

        // Strict query parsing rejects missing or unknown stream_auth.
        assert!(super::parse_stream_response_auth(None, None, false).unwrap().is_none());
        assert!(super::parse_stream_response_auth(None, None, true).is_err());
        assert!(super::parse_stream_response_auth(Some(STREAM_RESPONSE_AUTH_V1), None, false).is_err());
        assert!(super::parse_stream_response_auth(Some(STREAM_RESPONSE_AUTH_V1), Some(uuid::Uuid::nil()), false).is_err());
        assert!(super::parse_stream_response_auth(Some("framed-v99"), Some(read_nonce), false).is_err());

        // 1.1.0 sends the framing choice in the query instead of the accept header.
        let v2_query = Some(super::STREAM_RESPONSE_AUTH_V2);
        assert_eq!(
            super::parse_stream_response_auth(v2_query, Some(read_nonce), true).unwrap(),
            Some(read_nonce)
        );
        assert!(super::parse_stream_response_auth(v2_query, Some(uuid::Uuid::nil()), false).is_err());
        let query_mode = super::response_framing(v2_query, super::StreamAuthVersion::V1);
        assert_eq!(query_mode, super::StreamResponseAuthVersion::QueryV2);
        assert_eq!(super::response_framing(v2_query, super::StreamAuthVersion::V2), query_mode);
        let query_ctx = super::StreamResponseAuthContext {
            domain: StreamResponseAuthDomain::ReadFileStream,
            version: query_mode,
            url: read_url.replace("framed-v1", "framed-v2"),
            method: Method::GET,
            nonce: read_nonce,
        };
        let payload = Bytes::from_static(b"hello world");
        let response = super::read_file_bytes_response_with_auth(payload.clone(), Some(query_ctx.clone())).unwrap();
        let wire_len = query_mode.data_header_len() + payload.len() + query_mode.eof_frame_len();
        assert_eq!(response.headers()[http::header::CONTENT_LENGTH], wire_len.to_string());
        let wire = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(wire.len(), wire_len);
        assert_eq!(&wire[..8], query_mode.magic());
        assert_eq!(&wire[query_mode.data_header_len()..][..payload.len()], payload.as_ref());
        let streamed = super::read_file_response_with_auth(std::io::Cursor::new(payload), 11, Some(query_ctx));
        assert_eq!(streamed.into_body().collect().await.unwrap().to_bytes(), wire);

        // V2 negotiation emits framed-v2 header and hashes per-frame 32-byte MAC into EOF digest.
        let mut accept_headers = HeaderMap::new();
        assert_eq!(
            super::negotiate_stream_response_auth_version(&accept_headers),
            super::StreamAuthVersion::V1
        );
        accept_headers.insert(
            super::STREAM_RESPONSE_AUTH_ACCEPT_HEADER,
            HeaderValue::from_static(super::STREAM_RESPONSE_AUTH_V2),
        );
        assert_eq!(
            super::negotiate_stream_response_auth_version(&accept_headers),
            super::StreamAuthVersion::V2
        );

        let read_v2_ctx = super::StreamResponseAuthContext {
            domain: StreamResponseAuthDomain::ReadFileStream,
            version: super::StreamResponseAuthVersion::Hmac(super::StreamAuthVersion::V2),
            url: read_url.clone(),
            method: Method::GET,
            nonce: read_nonce,
        };
        let response_v2 =
            super::read_file_response_with_auth(std::io::Cursor::new(b"hello world".to_vec()), 11, Some(read_v2_ctx));
        assert_eq!(
            response_v2
                .headers()
                .get(STREAM_RESPONSE_AUTH_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some(super::STREAM_RESPONSE_AUTH_V2)
        );
        let wire_v2 = response_v2.into_body().collect().await.expect("framed v2 body").to_bytes();
        let hdr_v2: [u8; STREAM_RESPONSE_DATA_HEADER_LEN] = wire_v2[..STREAM_RESPONSE_DATA_HEADER_LEN].try_into().unwrap();
        let eof_v2: [u8; STREAM_RESPONSE_EOF_FRAME_LEN] = wire_v2[STREAM_RESPONSE_DATA_HEADER_LEN + 11..].try_into().unwrap();
        let mac_digest: [u8; 32] = Sha256::digest(&hdr_v2[21..53]).into();
        let tpl =
            super::StreamAuthMacTemplate::new(StreamResponseAuthDomain::ReadFileStream, &read_url, &Method::GET, read_nonce)
                .expect("v2 template");
        tpl.verify_eof_frame_for_version(super::StreamAuthVersion::V2, 1, 11, &mac_digest, &eof_v2)
            .expect("read_file V2 EOF frame must verify");
        assert!(
            tpl.verify_eof_frame_for_version(super::StreamAuthVersion::V1, 1, 11, &mac_digest, &eof_v2)
                .is_err(),
            "V2 EOF frame must not verify under V1 domain"
        );

        // Multi-frame pipelining: a 600 KiB payload splits into 3 authenticated frames (256 KiB, 256 KiB, 88 KiB) + EOF.
        let large_len = 600 * 1024;
        let large_payload = vec![0x5Au8; large_len];
        let large_ctx = super::StreamResponseAuthContext {
            domain: StreamResponseAuthDomain::ReadFileStream,
            version: super::StreamResponseAuthVersion::Hmac(super::StreamAuthVersion::V2),
            url: read_url.clone(),
            method: Method::GET,
            nonce: read_nonce,
        };
        let large_resp = super::read_file_response_with_auth(std::io::Cursor::new(large_payload), large_len, Some(large_ctx));
        let large_wire = large_resp.into_body().collect().await.expect("pipelined v2 body").to_bytes();
        assert_eq!(
            large_wire.len(),
            3 * STREAM_RESPONSE_DATA_HEADER_LEN + large_len + STREAM_RESPONSE_EOF_FRAME_LEN
        );
        let mut cursor = 0usize;
        let mut chain = Sha256::new();
        for (seq, expected_chunk_len) in [(0u64, 256 * 1024), (1, 256 * 1024), (2, 88 * 1024)] {
            let hdr: [u8; STREAM_RESPONSE_DATA_HEADER_LEN] = large_wire[cursor..cursor + STREAM_RESPONSE_DATA_HEADER_LEN]
                .try_into()
                .unwrap();
            cursor += STREAM_RESPONSE_DATA_HEADER_LEN;
            let body = &large_wire[cursor..cursor + expected_chunk_len];
            cursor += expected_chunk_len;
            tpl.verify_data_frame(seq, &hdr, body).expect("pipelined frame must verify");
            chain.update(&hdr[21..53]);
        }
        let eof_large: [u8; STREAM_RESPONSE_EOF_FRAME_LEN] = large_wire[cursor..].try_into().unwrap();
        let chain_digest: [u8; 32] = chain.finalize().into();
        tpl.verify_eof_frame_for_version(super::StreamAuthVersion::V2, 3, large_len as u64, &chain_digest, &eof_large)
            .expect("pipelined V2 EOF must verify");

        // Pre-read Bytes fast path sets exact framed Content-Length (without Transfer-Encoding) and verifies
        // both V1 and V2 MAC/EOF chains at 11 B, 5 KiB, and 600 KiB.
        for version in [super::StreamAuthVersion::V1, super::StreamAuthVersion::V2] {
            for payload in [b"hello world".to_vec(), vec![0x3Cu8; 5 * 1024], vec![0x5Au8; large_len]] {
                let ctx = super::StreamResponseAuthContext {
                    domain: StreamResponseAuthDomain::ReadFileStream,
                    version: super::StreamResponseAuthVersion::Hmac(version),
                    url: read_url.clone(),
                    method: Method::GET,
                    nonce: read_nonce,
                };
                let num_frames = payload.len().div_ceil(256 * 1024);
                let expected_wire_len =
                    num_frames * STREAM_RESPONSE_DATA_HEADER_LEN + payload.len() + STREAM_RESPONSE_EOF_FRAME_LEN;
                let resp =
                    super::read_file_bytes_response_with_auth(Bytes::from(payload.clone()), Some(ctx)).expect("bytes response");
                let raw_http = wire_bytes(resp, Method::GET).await;
                let sep = raw_http
                    .windows(4)
                    .position(|w| w == b"\r\n\r\n")
                    .expect("HTTP header separator");
                let head_text = std::str::from_utf8(&raw_http[..sep])
                    .expect("ASCII HTTP head")
                    .to_ascii_lowercase();
                assert!(
                    head_text.contains(&format!("content-length: {expected_wire_len}\r\n")),
                    "missing exact content-length in {head_text}"
                );
                assert!(
                    !head_text.contains("transfer-encoding"),
                    "bounded fast-path response must not use chunked encoding: {head_text}"
                );
                let body_wire = &raw_http[sep + 4..];
                assert_eq!(body_wire.len(), expected_wire_len);

                let mut pos = 0usize;
                let mut rem = payload.len();
                let mut seq = 0u64;
                let mut digest_acc = Sha256::new();
                let mut payload_pos = 0usize;
                while rem > 0 {
                    let take = rem.min(256 * 1024);
                    let hdr: [u8; STREAM_RESPONSE_DATA_HEADER_LEN] =
                        body_wire[pos..pos + STREAM_RESPONSE_DATA_HEADER_LEN].try_into().unwrap();
                    pos += STREAM_RESPONSE_DATA_HEADER_LEN;
                    let frame_body = &body_wire[pos..pos + take];
                    pos += take;
                    tpl.verify_data_frame(seq, &hdr, frame_body).expect("frame MAC must verify");
                    assert_eq!(frame_body, &payload[payload_pos..payload_pos + take]);
                    match version {
                        super::StreamAuthVersion::V1 => digest_acc.update(frame_body),
                        super::StreamAuthVersion::V2 => digest_acc.update(&hdr[21..53]),
                    }
                    payload_pos += take;
                    rem -= take;
                    seq += 1;
                }
                let eof: [u8; STREAM_RESPONSE_EOF_FRAME_LEN] = body_wire[pos..].try_into().unwrap();
                let final_digest: [u8; 32] = digest_acc.finalize().into();
                tpl.verify_eof_frame_for_version(version, seq, payload.len() as u64, &final_digest, &eof)
                    .expect("EOF frame must verify");
            }
        }

        // Unframed fast-path (`stream_auth == None`) advertises exact raw Content-Length without framing headers.
        let unframed_resp = super::read_file_bytes_response_with_auth(Bytes::from_static(b"raw-unframed"), None)
            .expect("unframed bytes response");
        let unframed_raw = wire_bytes(unframed_resp, Method::GET).await;
        let unframed_sep = unframed_raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("HTTP header separator");
        let unframed_head = std::str::from_utf8(&unframed_raw[..unframed_sep])
            .expect("ASCII HTTP head")
            .to_ascii_lowercase();
        assert!(unframed_head.contains("content-length: 12\r\n"));
        assert!(!unframed_head.contains("transfer-encoding"));
        assert!(!unframed_head.contains("x-rustfs-stream-auth"));
        assert_eq!(&unframed_raw[unframed_sep + 4..], b"raw-unframed");
    }

    #[tokio::test]
    #[serial_test::serial(internode_mmap_read_env)]
    async fn serve_read_file_request_covers_eligibility_permit_metrics_errors_and_fallbacks() {
        let _ = rustfs_credentials::set_global_rpc_secret("stream-response-auth-test-secret".to_string());
        let (disk, dir) = new_put_file_test_disk().await;
        disk.make_volume("shard-vol").await.expect("make shard-vol");
        let small_data = b"0123456789abcdef";
        disk.write_all("shard-vol", "obj/part.1", Bytes::from_static(small_data))
            .await
            .expect("write small shard");
        disk.write_all(".rustfs.sys", "format.json", Bytes::from_static(b"rustfs-format"))
            .await
            .expect("write format.json");
        disk.write_all(".rustfs.sys", "config/iam.json", Bytes::from_static(b"iam-config"))
            .await
            .expect("write iam.json");

        let nonce = uuid::Uuid::new_v4();
        let make_ctx = |url: &str| {
            Some(super::StreamResponseAuthContext {
                domain: StreamResponseAuthDomain::ReadFileStream,
                version: super::StreamResponseAuthVersion::Hmac(super::StreamAuthVersion::V2),
                url: url.to_string(),
                method: Method::GET,
                nonce,
            })
        };
        let make_query = |volume: &str, path: &str, offset: usize, length: usize| super::ReadFileQuery {
            disk: dir.path().to_string_lossy().into_owned(),
            volume: volume.to_string(),
            path: path.to_string(),
            offset,
            length,
            stream_auth: Some(super::STREAM_RESPONSE_AUTH_V1.to_string()),
            stream_auth_nonce: Some(nonce),
        };

        // 1. Permit retention + lazy sent_bytes accounting on <=4KiB authenticated response:
        //    use an isolated InternodeMetrics instance and the dedicated internode headroom counter
        //    so concurrent tests cannot perturb exact-equality assertions.
        let url_small = "/rustfs/rpc/read_file_stream?volume=shard-vol&path=obj/part.1&offset=0&length=16";
        let metrics = std::sync::Arc::new(super::InternodeMetrics::default());
        assert_eq!(global_internode_in_flight_read_budget_used_bytes(), 0);
        let resp_small = super::serve_read_file_request_with_metrics(
            &disk,
            "req-small",
            "/rustfs/rpc/read_file_stream",
            &Method::GET,
            &make_query("shard-vol", "obj/part.1", 0, small_data.len()),
            make_ctx(url_small),
            false,
            &metrics,
        )
        .await;
        assert!(
            resp_small.headers().contains_key(http::header::CONTENT_LENGTH),
            "eligible foreground shard read must set Content-Length"
        );
        assert_eq!(
            global_internode_in_flight_read_budget_used_bytes(),
            small_data.len(),
            "unpolled small authenticated response must retain its internode headroom permit"
        );
        assert_eq!(
            metrics.snapshot().sent_bytes_total,
            0,
            "unpolled response must not book sent_bytes eagerly"
        );
        let mut body_small = resp_small.into_body();
        let hdr_frame = body_small
            .frame()
            .await
            .expect("header frame")
            .expect("header ok")
            .into_data()
            .expect("header bytes");
        assert_eq!(hdr_frame.len(), STREAM_RESPONSE_DATA_HEADER_LEN);
        assert_eq!(
            metrics.snapshot().sent_bytes_total,
            0,
            "header frame must not count toward payload sent_bytes"
        );
        let payload_frame = body_small
            .frame()
            .await
            .expect("payload frame")
            .expect("payload ok")
            .into_data()
            .expect("payload bytes");
        assert_eq!(&payload_frame[..], small_data);
        assert_eq!(
            metrics.snapshot().sent_bytes_total,
            small_data.len() as u64,
            "polling payload frame must book exact payload sent_bytes"
        );
        assert_eq!(
            global_internode_in_flight_read_budget_used_bytes(),
            small_data.len(),
            "permit must remain held while caller retains payload Bytes slice"
        );
        drop(body_small);
        assert_eq!(
            global_internode_in_flight_read_budget_used_bytes(),
            small_data.len(),
            "permit must survive body drop while payload slice is still live"
        );
        drop(payload_frame);
        assert_eq!(
            global_internode_in_flight_read_budget_used_bytes(),
            0,
            "dropping the final payload Bytes slice must release the internode headroom permit"
        );

        // 2. Background reads, length == 0, length > INTERNODE_MMAP_READ_MAX_BYTES, format.json,
        //    and format.json.bootstrap bypass the fast path (no Content-Length on authenticated stream).
        let resp_bg = super::serve_read_file_request(
            &disk,
            "req-bg",
            "/rustfs/rpc/read_file_stream",
            &Method::GET,
            &make_query("shard-vol", "obj/part.1", 0, small_data.len()),
            make_ctx(url_small),
            true,
        )
        .await;
        assert!(resp_bg.headers().get(http::header::CONTENT_LENGTH).is_none());

        let resp_unbounded = super::serve_read_file_request(
            &disk,
            "req-zero",
            "/rustfs/rpc/read_file_stream",
            &Method::GET,
            &make_query("shard-vol", "obj/part.1", 0, 0),
            make_ctx(url_small),
            false,
        )
        .await;
        assert!(resp_unbounded.headers().get(http::header::CONTENT_LENGTH).is_none());

        assert!(
            super::try_reserve_internode_read_headroom("shard-vol", "obj/part.1", INTERNODE_MMAP_READ_MAX_BYTES + 1).is_none()
        );
        for protected in [
            "format.json",
            "/format.json",
            "format.json.bootstrap",
            "format.json.bootstrap.done",
        ] {
            assert!(super::try_reserve_internode_read_headroom(".rustfs.sys", protected, 8).is_none());
            assert!(super::try_reserve_internode_read_headroom(".minio.sys", protected, 8).is_none());
        }

        // Non-regular FIFO at .rustfs.sys/format.json.bootstrap must be rejected promptly via
        // open_format_bootstrap_reader (O_NONBLOCK) without blocking on std::fs::File::open.
        #[cfg(unix)]
        {
            let fifo_path = dir.path().join(".rustfs.sys").join("format.json.bootstrap");
            let status = std::process::Command::new("mkfifo")
                .arg(&fifo_path)
                .status()
                .expect("run mkfifo for bootstrap fixture");
            assert!(status.success(), "mkfifo must succeed");
            let fifo_resp = tokio::time::timeout(
                Duration::from_secs(2),
                super::serve_read_file_request(
                    &disk,
                    "req-fifo",
                    "/rustfs/rpc/read_file_stream",
                    &Method::GET,
                    &make_query(".rustfs.sys", "format.json.bootstrap", 0, 4),
                    make_ctx(url_small),
                    false,
                ),
            )
            .await
            .expect("FIFO bootstrap read must not block");
            assert_eq!(fifo_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
            std::fs::remove_file(&fifo_path).expect("cleanup fifo");
        }

        // 3. Env disable and 50% in-flight budget headroom exhaustion fall back cleanly to streaming
        //    with identical wire payload, then recover when the budget permits drop.
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_MMAP_READ_ENABLE, Some("false"))], async {
            assert!(super::try_reserve_internode_read_headroom("shard-vol", "obj/part.1", 16).is_none());
            let disabled_resp = super::serve_read_file_request(
                &disk,
                "req-disabled",
                "/rustfs/rpc/read_file_stream",
                &Method::GET,
                &make_query("shard-vol", "obj/part.1", 0, small_data.len()),
                make_ctx(url_small),
                false,
            )
            .await;
            assert!(disabled_resp.headers().get(http::header::CONTENT_LENGTH).is_none());
            let wire = disabled_resp.into_body().collect().await.expect("disabled body").to_bytes();
            assert_eq!(
                wire.len(),
                STREAM_RESPONSE_DATA_HEADER_LEN + small_data.len() + STREAM_RESPONSE_EOF_FRAME_LEN
            );
        })
        .await;
        {
            let mut held_headroom = Vec::new();
            for step in [INTERNODE_MMAP_READ_MAX_BYTES, 4096, 1] {
                while let Some(permit) = try_reserve_internode_mmap_read_headroom(step) {
                    held_headroom.push(permit);
                }
            }
            assert!(!held_headroom.is_empty(), "must exhaust internode headroom share");
            let fallback_resp = super::serve_read_file_request(
                &disk,
                "req-budget-cap",
                "/rustfs/rpc/read_file_stream",
                &Method::GET,
                &make_query("shard-vol", "obj/part.1", 0, small_data.len()),
                make_ctx(url_small),
                false,
            )
            .await;
            assert!(fallback_resp.headers().get(http::header::CONTENT_LENGTH).is_none());
            let wire = fallback_resp.into_body().collect().await.expect("fallback body").to_bytes();
            assert_eq!(
                wire.len(),
                STREAM_RESPONSE_DATA_HEADER_LEN + small_data.len() + STREAM_RESPONSE_EOF_FRAME_LEN
            );
            drop(held_headroom);
            assert_eq!(global_internode_in_flight_read_budget_used_bytes(), 0);
        }

        // 4. Missing shard and truncated shard match legacy status and x-rustfs-disk-error headers,
        //    and .minio.sys alias fallback works on read_file_mmap_copy_with_legacy_meta_fallback.
        for (path, length) in [("obj/missing", 8usize), ("obj/part.1", 64usize)] {
            let fast_err = super::serve_read_file_request(
                &disk,
                "req-err-fast",
                "/rustfs/rpc/read_file_stream",
                &Method::GET,
                &make_query("shard-vol", path, 0, length),
                make_ctx(url_small),
                false,
            )
            .await;
            let legacy_err = super::serve_read_file_request(
                &disk,
                "req-err-legacy",
                "/rustfs/rpc/read_file_stream",
                &Method::GET,
                &make_query("shard-vol", path, 0, length),
                make_ctx(url_small),
                true,
            )
            .await;
            assert_eq!(fast_err.status(), legacy_err.status());
            assert_eq!(
                fast_err.headers().get(rustfs_rio::INTERNODE_DISK_ERROR_HEADER),
                legacy_err.headers().get(rustfs_rio::INTERNODE_DISK_ERROR_HEADER)
            );
        }

        let alias_bytes = super::read_file_mmap_copy_with_legacy_meta_fallback(&disk, ".minio.sys", "config/iam.json", 0, 10)
            .await
            .expect("legacy .minio.sys alias read via mmap_copy");
        assert_eq!(&alias_bytes[..], b"iam-config");
    }

    #[test]
    fn put_file_staging_cleanup_error_preserves_primary_status_classification() {
        let faulty = super::PutFileStagingCleanupError {
            primary: Box::new(DiskError::FaultyDisk) as super::BoxError,
            cleanup: Box::new(DiskError::FileNotFound) as super::BoxError,
        };
        assert_eq!(super::classify_put_file_stage_status(&faulty), StatusCode::SERVICE_UNAVAILABLE);
        assert!(faulty.to_string().contains("staging cleanup failed:"));
        assert!(std::error::Error::source(&faulty).is_some());

        let timeout = super::PutFileStagingCleanupError {
            primary: Box::new(DiskError::Timeout) as super::BoxError,
            cleanup: Box::new(std::io::Error::other("cleanup failed")) as super::BoxError,
        };
        assert_eq!(super::classify_put_file_stage_status(&timeout), StatusCode::SERVICE_UNAVAILABLE);

        let short_body = super::PutFileStagingCleanupError {
            primary: Box::new(super::incomplete_put_file_body(128, 32)) as super::BoxError,
            cleanup: Box::new(DiskError::FileNotFound) as super::BoxError,
        };
        assert_eq!(super::classify_put_file_stage_status(&short_body), StatusCode::BAD_REQUEST);

        let incomplete_trailer = super::PutFileStagingCleanupError {
            primary: Box::new(super::PutFileBodyError::IncompleteAuthTrailer) as super::BoxError,
            cleanup: Box::new(DiskError::FileNotFound) as super::BoxError,
        };
        assert_eq!(super::classify_put_file_stage_status(&incomplete_trailer), StatusCode::BAD_REQUEST);

        let internal = super::PutFileStagingCleanupError {
            primary: Box::new(std::io::Error::other("unexpected primary failure")) as super::BoxError,
            cleanup: Box::new(DiskError::FileNotFound) as super::BoxError,
        };
        assert_eq!(super::classify_put_file_stage_status(&internal), StatusCode::INTERNAL_SERVER_ERROR);
    }
}
