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

#[cfg(test)]
mod channel_reset_tests;
pub mod compat_manifest;
// SAFETY: `generated` is prost/tonic-generated protocol code. The allowance is
// scoped to that module so generated internals do not relax lints elsewhere.
#[allow(unsafe_code)]
mod generated;
pub mod heal_control;
mod iam_cache;
pub use iam_cache::{IamCacheRevision, canonical_iam_cache_response_body};
mod runtime_sources;

use hyper_util::{client::legacy::connect::HttpConnector, rt::TokioIo};
use proto_gen::node_service::node_service_client::NodeServiceClient;
use rustfs_common::{
    GrpcConnectionSnapshot, GrpcConnectionState, cache_connection_with_state, cached_connection_with_state,
    remove_connection_with_log_level, remove_tracked_connection_if_current,
};
#[cfg(test)]
use rustfs_common::{cache_connection, evict_connection_with_log_level};
use std::{
    borrow::Cow,
    collections::HashMap,
    error::Error,
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicU8, AtomicUsize, Ordering},
    sync::{Arc, LazyLock, Mutex as StdMutex, RwLock as StdRwLock, Weak},
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{Mutex, RwLock};
use tonic::{
    Request, Status,
    body::Body,
    codegen::{Service, http::Request as HttpRequest, http::Uri},
    service::interceptor::InterceptedService,
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};
use tracing::{debug, info, warn};
use uuid::Uuid;

// Type alias for the complex client type
pub type NodeServiceClientType = NodeServiceClient<
    InterceptedService<Channel, Box<dyn Fn(Request<()>) -> Result<Request<()>, Status> + Send + Sync + 'static>>,
>;

pub use generated::*;

impl std::fmt::Debug for proto_gen::node_service::RenameDataResponse {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RenameDataResponse")
            .field("success", &self.success)
            .field("payload", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for proto_gen::node_service::RenameDataBatchResult {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RenameDataBatchResult")
            .field("item_index", &self.item_index)
            .field("success", &self.success)
            .field("error", &self.error)
            .field("rename_data_resp_msgpack", &"[REDACTED]")
            .finish()
    }
}

impl std::fmt::Debug for proto_gen::node_service::RecoverMultipartSourceRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RecoverMultipartSourceRequest")
            .field("protocol_version", &self.protocol_version)
            .field("operation", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for proto_gen::node_service::RecoverMultipartSourceResponse {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RecoverMultipartSourceResponse")
            .field("success", &self.success)
            .field("protocol_version", &self.protocol_version)
            .field("result", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}
pub use rustfs_common::ConnectionEvictionLogLevel;

// Default 100 MB
pub const DEFAULT_GRPC_SERVER_MESSAGE_LEN: usize = 100 * 1024 * 1024;

/// Default HTTPS prefix for rustfs
/// This is the default HTTPS prefix for rustfs.
/// It is used to identify HTTPS URLs.
/// Default value: https://
const RUSTFS_HTTPS_PREFIX: &str = "https://";
const TLS_GENERATION_CACHE_MAX_SIZE: usize = 512;
const INTERNODE_RPC_MSGPACK_ONLY_CACHE_UNSET: u8 = 0;
const INTERNODE_RPC_MSGPACK_ONLY_CACHE_FALSE: u8 = 1;
const INTERNODE_RPC_MSGPACK_ONLY_CACHE_TRUE: u8 = 2;
static TLS_GENERATION_CACHE: LazyLock<RwLock<HashMap<String, u64>>> = LazyLock::new(|| RwLock::new(HashMap::new()));
// Lock order: generation metadata, then the common connection cache. The dial
// registry's standard mutex is released before waiting on any async lock.
static DIAL_LOCK_REGISTRY: LazyLock<StdMutex<HashMap<String, Weak<DialSlot>>>> = LazyLock::new(|| StdMutex::new(HashMap::new()));

struct DialSlot {
    key: String,
    last_failure: Arc<Mutex<Option<std::io::ErrorKind>>>,
    completed_failures: AtomicUsize,
}

impl DialSlot {
    fn for_key(key: &str) -> Arc<Self> {
        let mut registry = DIAL_LOCK_REGISTRY.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(slot) = registry.get(key).and_then(Weak::upgrade) {
            return slot;
        }

        let slot = Arc::new(Self {
            key: key.to_owned(),
            last_failure: Arc::new(Mutex::new(None)),
            completed_failures: AtomicUsize::new(0),
        });
        registry.insert(key.to_owned(), Arc::downgrade(&slot));
        slot
    }
}

impl Drop for DialSlot {
    fn drop(&mut self) {
        let mut registry = DIAL_LOCK_REGISTRY.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        // A new caller can install a replacement after the last Arc is
        // dropped and before this destructor obtains the registry lock.
        if registry.get(&self.key).is_some_and(|slot| std::ptr::eq(slot.as_ptr(), self)) {
            registry.remove(&self.key);
        }
    }
}

static INTERNODE_RPC_MSGPACK_ONLY_CACHE: AtomicU8 = AtomicU8::new(INTERNODE_RPC_MSGPACK_ONLY_CACHE_UNSET);
static INTERNODE_RPC_MSGPACK_PEER_CAPABILITY_CACHE: AtomicU8 = AtomicU8::new(INTERNODE_RPC_MSGPACK_ONLY_CACHE_UNSET);
static INTERNODE_RPC_INLINE_DATA_BINARY_CACHE: AtomicU8 = AtomicU8::new(INTERNODE_RPC_MSGPACK_ONLY_CACHE_UNSET);

fn enforce_tls_generation_cache_bound(generation_cache: &mut HashMap<String, u64>, generation: u64, addr: &str) {
    if generation_cache.len() < TLS_GENERATION_CACHE_MAX_SIZE || generation_cache.contains_key(addr) {
        return;
    }

    generation_cache.retain(|_, g| *g == generation);
    if generation_cache.len() >= TLS_GENERATION_CACHE_MAX_SIZE
        && let Some(victim) = generation_cache.keys().next().cloned()
    {
        generation_cache.remove(&victim);
    }
}

fn internode_connect_timeout() -> Duration {
    Duration::from_secs(rustfs_utils::get_env_u64(
        rustfs_config::ENV_INTERNODE_CONNECT_TIMEOUT_SECS,
        rustfs_config::DEFAULT_INTERNODE_CONNECT_TIMEOUT_SECS,
    ))
}

fn internode_tcp_keepalive() -> Duration {
    Duration::from_secs(rustfs_utils::get_env_u64(
        rustfs_config::ENV_INTERNODE_TCP_KEEPALIVE_SECS,
        rustfs_config::DEFAULT_INTERNODE_TCP_KEEPALIVE_SECS,
    ))
}

fn internode_http2_keep_alive_interval() -> Duration {
    Duration::from_secs(rustfs_utils::get_env_u64(
        rustfs_config::ENV_INTERNODE_HTTP2_KEEPALIVE_INTERVAL_SECS,
        rustfs_config::DEFAULT_INTERNODE_HTTP2_KEEPALIVE_INTERVAL_SECS,
    ))
}

fn internode_http2_keep_alive_timeout() -> Duration {
    Duration::from_secs(rustfs_utils::get_env_u64(
        rustfs_config::ENV_INTERNODE_HTTP2_KEEPALIVE_TIMEOUT_SECS,
        rustfs_config::DEFAULT_INTERNODE_HTTP2_KEEPALIVE_TIMEOUT_SECS,
    ))
}

fn internode_rpc_timeout() -> Duration {
    fn read() -> Duration {
        normalize_internode_rpc_timeout(Duration::from_secs(rustfs_utils::get_env_u64(
            rustfs_config::ENV_INTERNODE_RPC_TIMEOUT_SECS,
            rustfs_config::DEFAULT_INTERNODE_RPC_TIMEOUT_SECS,
        )))
    }
    #[cfg(test)]
    {
        read()
    }
    #[cfg(not(test))]
    {
        static TIMEOUT: std::sync::LazyLock<Duration> = std::sync::LazyLock::new(read);
        *TIMEOUT
    }
}

fn normalize_internode_rpc_timeout(timeout: Duration) -> Duration {
    timeout.max(Duration::from_secs(1))
}

/// Budget for one heal-control execution, kept below the transport timeout so
/// the coordinator stops waiting for admission before the caller gives up.
pub fn heal_control_execution_timeout() -> Duration {
    heal_control_execution_timeout_for(internode_rpc_timeout())
}

fn heal_control_execution_timeout_for(transport_timeout: Duration) -> Duration {
    const TRANSPORT_GUARD: Duration = Duration::from_secs(1);
    let transport_timeout = transport_timeout.max(Duration::from_secs(1));
    transport_timeout
        .saturating_sub(TRANSPORT_GUARD.min(transport_timeout / 2))
        .max(Duration::from_millis(1))
        .min(Duration::from_millis(
            u64::try_from(heal_control::MAX_LIFETIME_MS).expect("positive heal control lifetime must fit u64"),
        ))
}

fn internode_rpc_tcp_nodelay() -> bool {
    rustfs_utils::get_env_bool(
        rustfs_config::ENV_INTERNODE_RPC_TCP_NODELAY,
        rustfs_config::DEFAULT_INTERNODE_RPC_TCP_NODELAY,
    )
}

/// HTTP/2 initial stream window size for the client channel, or `None` to use the
/// library default (a configured value of `0` opts out).
fn internode_rpc_http2_stream_window() -> Option<u32> {
    match rustfs_utils::get_env_u32(
        rustfs_config::ENV_INTERNODE_RPC_HTTP2_STREAM_WINDOW_SIZE,
        rustfs_config::DEFAULT_INTERNODE_RPC_HTTP2_STREAM_WINDOW_SIZE,
    ) {
        0 => None,
        v => Some(v),
    }
}

/// HTTP/2 initial connection window size for the client channel, or `None` to use the
/// library default (a configured value of `0` opts out).
fn internode_rpc_http2_conn_window() -> Option<u32> {
    match rustfs_utils::get_env_u32(
        rustfs_config::ENV_INTERNODE_RPC_HTTP2_CONN_WINDOW_SIZE,
        rustfs_config::DEFAULT_INTERNODE_RPC_HTTP2_CONN_WINDOW_SIZE,
    ) {
        0 => None,
        v => Some(v),
    }
}

/// Maximum encoded/decoded internode gRPC message size (bytes), shared by the client
/// `NodeServiceClient` and server `NodeServiceServer`. Defaults to
/// [`DEFAULT_GRPC_SERVER_MESSAGE_LEN`] (100 MiB) when the env var is unset.
pub fn internode_rpc_max_message_size() -> usize {
    rustfs_utils::get_env_usize(rustfs_config::ENV_INTERNODE_RPC_MAX_MESSAGE_SIZE, DEFAULT_GRPC_SERVER_MESSAGE_LEN)
}

/// The read stream has separate codec limits from large unary operations.
pub const READ_STREAM_REQUEST_LIMIT: usize = 16 * 1024;
pub const READ_STREAM_RESPONSE_LIMIT: usize = 256 * 1024;
pub const READ_STREAM_VERSION: u32 = 1;
pub const RENAME_STREAM_PATH: &str = "/node_service.RenameStreamService/RenameDataStream";
pub const RENAME_STREAM_VERSION_HEADER: &str = "x-rustfs-rename-stream-version";
pub const RENAME_STREAM_VERSION: &str = "3";
pub const RENAME_STREAM_SESSION_LIMIT: &str = "rename session limit";
/// Admission bound for a new rename request, not for the overwritten metadata.
pub const RENAME_STREAM_LIMIT: usize = 128 * 1024;
pub const RENAME_STREAM_WINDOW: usize = 32;
pub const RENAME_STREAM_LIFETIME: Duration = Duration::from_secs(300);

// A small overwrite can return a large transitioned source after publication.
// Match the normal internode reply budget while retaining the smaller request cap.
impl<T> proto_gen::node_service::rename_stream_service_server::RenameStreamServiceServer<T> {
    pub fn with_rename_limits(self) -> Self {
        let max = internode_rpc_max_message_size();
        self.max_decoding_message_size(RENAME_STREAM_LIMIT.min(max))
            .max_encoding_message_size(max)
    }
}

impl<T> proto_gen::node_service::rename_stream_service_client::RenameStreamServiceClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body>,
    T::Error: Into<tonic::codegen::StdError>,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub fn with_rename_limits(self) -> Self {
        let max = internode_rpc_max_message_size();
        self.max_encoding_message_size(RENAME_STREAM_LIMIT.min(max))
            .max_decoding_message_size(max)
    }
}

pub fn rename_stream_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| rustfs_utils::get_env_bool("RUSTFS_EXPERIMENTAL_RENAME_DATA_STREAM", false))
}

impl proto_gen::node_service::RenameDataBatchRequest {
    pub fn fits_rename_stream(&self) -> bool {
        // Two nonces, two signatures, timestamp, IDs and protobuf framing.
        prost::Message::encoded_len(self).saturating_add(512) <= RENAME_STREAM_LIMIT.min(internode_rpc_max_message_size())
    }
}

impl proto_gen::node_service::RenameStreamRequest {
    pub fn fits_stream_limit(&self) -> bool {
        prost::Message::encoded_len(self) <= RENAME_STREAM_LIMIT.min(internode_rpc_max_message_size())
    }
}

pub const READ_STREAM_PATH: &str = "/node_service.ReadVersionService/ReadVersionStream";
pub const READ_STREAM_TLS_RETIRED: &str = "read stream TLS generation retired";

impl proto_gen::node_service::ReadVersionStreamRequest {
    /// Account for the largest ID and timeout before queue admission.
    pub fn fits_stream(&self) -> bool {
        prost::Message::encoded_len(self) <= READ_STREAM_REQUEST_LIMIT.min(internode_rpc_max_message_size())
    }
}
pub const READ_STREAM_LIFETIME: Duration = Duration::from_secs(300);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadStreamMode {
    Off,
    Auto,
    On,
}

impl ReadStreamMode {
    fn parse(value: &str, coalescing: &str) -> std::io::Result<Self> {
        let batch = coalescing.eq_ignore_ascii_case("on") || coalescing.eq_ignore_ascii_case("auto");
        match value.trim().to_ascii_lowercase().as_str() {
            "off" | "" => Ok(Self::Off),
            "auto" if batch => Ok(Self::Off),
            "auto" => Ok(Self::Auto),
            "on" if !batch => Ok(Self::On),
            "on" => Err(std::io::Error::other("forced GET streaming conflicts with GET coalescing")),
            _ => Err(std::io::Error::other("RUSTFS_GET_READ_VERSION_STREAM must be off, auto or on")),
        }
    }

    /// Read once at startup. Invalid or conflicting settings reject startup.
    pub fn configured() -> std::io::Result<Self> {
        static MODE: std::sync::OnceLock<ReadStreamMode> = std::sync::OnceLock::new();
        if let Some(mode) = MODE.get() {
            return Ok(*mode);
        }
        let mode = Self::parse(
            &rustfs_utils::get_env_opt_str(rustfs_config::ENV_GET_READ_VERSION_STREAM).unwrap_or_default(),
            &rustfs_utils::get_env_opt_str("RUSTFS_GET_METADATA_READ_VERSION_COALESCE").unwrap_or_default(),
        )?;
        Ok(*MODE.get_or_init(|| mode))
    }
}

#[test]
fn read_version_stream_mode_respects_batching() {
    use ReadStreamMode::*;
    for (value, batch, expected) in [("", "", Off), ("auto", "auto", Off), ("auto", "", Auto), ("ON", "off", On)] {
        assert_eq!(ReadStreamMode::parse(value, batch).expect("valid mode"), expected);
    }
    assert!(ReadStreamMode::parse("on", "on").is_err());
    assert!(ReadStreamMode::parse("unknown", "").is_err());
}

pub const HEAL_CONTROL_RPC_MAX_MESSAGE_SIZE: usize = heal_control::RESULT_MAX_SIZE + 1024;
pub const HEAL_CONTROL_PROTOCOL_VERSION: u32 = 3;
pub const DYNAMIC_CONFIG_PROTOCOL_VERSION: u32 = 1;
pub const BACKGROUND_HEAL_STATUS_PROTOCOL_VERSION: u32 = 3;
// v2 lets the server answer a v1 caller in the v1 shape: `transferred` becomes
// `unrecoverable` and `successorTaskId` is omitted, because a v1 decoder
// rejects both.
pub const REPLACEMENT_RECOVERY_STATUS_PROTOCOL_VERSION: u32 = 2;
// v4 is an admission boundary, not a transport version bump. A peer that
// cannot recognize this probe must fail the Admin Heal capability preflight;
// accepting the older v3 probe would allow an upgraded node to silently lose
// newly validated request semantics during a rolling upgrade.
pub const HEAL_CONTROL_CAPABILITY_PROBE_PREFIX: &[u8] = b"rustfs-heal-control-capability-v4\0";
pub const REMOTE_VERSION_STATE_CAPABILITY_PROBE_PREFIX: &[u8] = b"rustfs-tier-remote-version-state-capability-v1\0";
pub const RESTORE_COPYBACK_CAPABILITY_PROBE_PREFIX: &[u8] = b"rustfs-restore-copyback-capability-v1\0";
/// Independent challenge for the directory writer. The cross-pool probe's
/// version does not grant permission to publish v8 directory checkpoints.
pub const DIRECTORY_WRITER_CAPABILITY_PROBE_PREFIX: &[u8] = b"rustfs-directory-writer-capability-v2\0";
pub const CROSS_POOL_FENCE_CAPABILITY_PROBE_PREFIX: &[u8] = b"rustfs-cross-pool-fence-capability-v1\0";
pub const MRF_LIFECYCLE_READER_CAPABILITY_PROBE_PREFIX: &[u8] = b"rustfs-mrf-lifecycle-reader-capability-v1\0";
pub const ILM_RECOVERY_EXPORT_CAPABILITY_PROBE_PREFIX: &[u8] = b"rustfs-ilm-recovery-export-capability-v1\0";
pub const HOURLY_LIFECYCLE_CAPABILITY_PROBE_PREFIX: &[u8] = b"rustfs-hourly-lifecycle-capability-v1\0";
pub const TRANSITION_TRANSACTION_COMPACTION_CAPABILITY_PROBE_PREFIX: &[u8] =
    b"rustfs-transition-transaction-compaction-capability-v1\0";
pub const TIER_MUTATION_RPC_MAX_PREPARE_PAYLOAD_SIZE: usize = 64 * 1024;
pub const TIER_MUTATION_RPC_MAX_COMMIT_PAYLOAD_SIZE: usize = 1024;
pub const TIER_MUTATION_RPC_MAX_ABORT_PAYLOAD_SIZE: usize = TIER_MUTATION_RPC_MAX_PREPARE_PAYLOAD_SIZE;
pub const TIER_MUTATION_RPC_MAX_MESSAGE_SIZE: usize = TIER_MUTATION_RPC_MAX_PREPARE_PAYLOAD_SIZE + 4096;

pub fn heal_control_coordinator_epoch(topology_fingerprint: &str) -> Result<u64, &'static str> {
    let prefix = topology_fingerprint
        .get(..16)
        .ok_or("heal control topology fingerprint is too short")?;
    let epoch = u64::from_str_radix(prefix, 16).map_err(|_| "heal control topology fingerprint is not hexadecimal")?;
    if epoch == 0 {
        return Err("heal control topology epoch is zero");
    }
    Ok(epoch)
}

pub fn heal_control_capability_probe(nonce: &[u8; 16]) -> Vec<u8> {
    let mut probe = Vec::with_capacity(HEAL_CONTROL_CAPABILITY_PROBE_PREFIX.len() + nonce.len());
    probe.extend_from_slice(HEAL_CONTROL_CAPABILITY_PROBE_PREFIX);
    probe.extend_from_slice(nonce);
    probe
}

pub fn is_heal_control_capability_probe(command: &[u8]) -> bool {
    command.len() == HEAL_CONTROL_CAPABILITY_PROBE_PREFIX.len() + 16 && command.starts_with(HEAL_CONTROL_CAPABILITY_PROBE_PREFIX)
}

pub fn remote_version_state_capability_probe(nonce: &[u8; 16]) -> Vec<u8> {
    let mut probe = Vec::with_capacity(REMOTE_VERSION_STATE_CAPABILITY_PROBE_PREFIX.len() + nonce.len());
    probe.extend_from_slice(REMOTE_VERSION_STATE_CAPABILITY_PROBE_PREFIX);
    probe.extend_from_slice(nonce);
    probe
}

pub fn is_remote_version_state_capability_probe(command: &[u8]) -> bool {
    command.len() == REMOTE_VERSION_STATE_CAPABILITY_PROBE_PREFIX.len() + 16
        && command.starts_with(REMOTE_VERSION_STATE_CAPABILITY_PROBE_PREFIX)
}

pub fn restore_copyback_capability_probe(nonce: &[u8; 16]) -> Vec<u8> {
    let mut probe = Vec::with_capacity(RESTORE_COPYBACK_CAPABILITY_PROBE_PREFIX.len() + nonce.len());
    probe.extend_from_slice(RESTORE_COPYBACK_CAPABILITY_PROBE_PREFIX);
    probe.extend_from_slice(nonce);
    probe
}

pub fn is_restore_copyback_capability_probe(command: &[u8]) -> bool {
    command.len() == RESTORE_COPYBACK_CAPABILITY_PROBE_PREFIX.len() + 16
        && command.starts_with(RESTORE_COPYBACK_CAPABILITY_PROBE_PREFIX)
}

pub fn is_directory_writer_capability_probe(command: &[u8]) -> bool {
    command.len() == DIRECTORY_WRITER_CAPABILITY_PROBE_PREFIX.len() + 32 + 16
        && command.starts_with(DIRECTORY_WRITER_CAPABILITY_PROBE_PREFIX)
}

pub fn is_cross_pool_fence_capability_probe(command: &[u8]) -> bool {
    command.len() == CROSS_POOL_FENCE_CAPABILITY_PROBE_PREFIX.len() + 16
        && command.starts_with(CROSS_POOL_FENCE_CAPABILITY_PROBE_PREFIX)
}

pub fn ilm_recovery_export_capability_probe(nonce: &[u8; 16]) -> Vec<u8> {
    let mut probe = Vec::with_capacity(ILM_RECOVERY_EXPORT_CAPABILITY_PROBE_PREFIX.len() + nonce.len());
    probe.extend_from_slice(ILM_RECOVERY_EXPORT_CAPABILITY_PROBE_PREFIX);
    probe.extend_from_slice(nonce);
    probe
}

pub fn is_ilm_recovery_export_capability_probe(command: &[u8]) -> bool {
    command.len() == ILM_RECOVERY_EXPORT_CAPABILITY_PROBE_PREFIX.len() + 16
        && command.starts_with(ILM_RECOVERY_EXPORT_CAPABILITY_PROBE_PREFIX)
}

pub fn hourly_lifecycle_capability_probe(nonce: &[u8; 16]) -> Vec<u8> {
    let mut probe = Vec::with_capacity(HOURLY_LIFECYCLE_CAPABILITY_PROBE_PREFIX.len() + nonce.len());
    probe.extend_from_slice(HOURLY_LIFECYCLE_CAPABILITY_PROBE_PREFIX);
    probe.extend_from_slice(nonce);
    probe
}

pub fn is_hourly_lifecycle_capability_probe(command: &[u8]) -> bool {
    command.len() == HOURLY_LIFECYCLE_CAPABILITY_PROBE_PREFIX.len() + 16
        && command.starts_with(HOURLY_LIFECYCLE_CAPABILITY_PROBE_PREFIX)
}

pub fn transition_transaction_compaction_capability_probe(nonce: &[u8; 16]) -> Vec<u8> {
    let mut probe = Vec::with_capacity(TRANSITION_TRANSACTION_COMPACTION_CAPABILITY_PROBE_PREFIX.len() + nonce.len());
    probe.extend_from_slice(TRANSITION_TRANSACTION_COMPACTION_CAPABILITY_PROBE_PREFIX);
    probe.extend_from_slice(nonce);
    probe
}

pub fn is_transition_transaction_compaction_capability_probe(command: &[u8]) -> bool {
    command.len() == TRANSITION_TRANSACTION_COMPACTION_CAPABILITY_PROBE_PREFIX.len() + 16
        && command.starts_with(TRANSITION_TRANSACTION_COMPACTION_CAPABILITY_PROBE_PREFIX)
}

pub fn mrf_lifecycle_reader_capability_probe(nonce: &[u8; 16]) -> Vec<u8> {
    let mut probe = Vec::with_capacity(MRF_LIFECYCLE_READER_CAPABILITY_PROBE_PREFIX.len() + nonce.len());
    probe.extend_from_slice(MRF_LIFECYCLE_READER_CAPABILITY_PROBE_PREFIX);
    probe.extend_from_slice(nonce);
    probe
}

pub fn is_mrf_lifecycle_reader_capability_probe(command: &[u8]) -> bool {
    command.len() == MRF_LIFECYCLE_READER_CAPABILITY_PROBE_PREFIX.len() + 16
        && command.starts_with(MRF_LIFECYCLE_READER_CAPABILITY_PROBE_PREFIX)
}

pub fn encode_mrf_lifecycle_reader_capability(
    maximum_format_version: u8,
    topology_member: &str,
    process_epoch: &[u8; 16],
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let identity = encode_remote_version_state_capability(topology_member, process_epoch)?;
    let mut result = Vec::with_capacity(1 + identity.len());
    result.push(maximum_format_version);
    result.extend_from_slice(&identity);
    Ok(result)
}

pub fn encode_remote_version_state_capability(
    topology_member: &str,
    process_epoch: &[u8; 16],
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let topology_member = topology_member.as_bytes();
    let mut result = Vec::with_capacity(8 + topology_member.len() + process_epoch.len());
    result.extend_from_slice(&u64::try_from(topology_member.len())?.to_be_bytes());
    result.extend_from_slice(topology_member);
    result.extend_from_slice(process_epoch);
    Ok(result)
}

pub fn decode_remote_version_state_capability(result: &[u8]) -> Result<(&str, &[u8; 16]), &'static str> {
    let member_len = result
        .get(..8)
        .and_then(|value| value.try_into().ok())
        .map(u64::from_be_bytes)
        .ok_or("remote version state capability is truncated")?;
    let member_len = usize::try_from(member_len).map_err(|_| "remote version state member length cannot be represented")?;
    let member_end = 8_usize
        .checked_add(member_len)
        .ok_or("remote version state member length overflow")?;
    let topology_member = std::str::from_utf8(result.get(8..member_end).ok_or("remote version state member is truncated")?)
        .map_err(|_| "remote version state member is not UTF-8")?;
    let process_epoch = result
        .get(member_end..)
        .and_then(|value| value.try_into().ok())
        .ok_or("remote version state process epoch has an invalid length")?;
    Ok((topology_member, process_epoch))
}

pub fn encode_cross_pool_fence_capability(
    supported_version: u32,
    topology_member: &str,
    process_epoch: &[u8; 16],
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let identity = encode_remote_version_state_capability(topology_member, process_epoch)?;
    let mut result = Vec::with_capacity(4 + identity.len());
    result.extend_from_slice(&supported_version.to_be_bytes());
    result.extend_from_slice(&identity);
    Ok(result)
}

/// Builds the stable byte representation authenticated for a heal-control request.
///
/// This deliberately does not reuse protobuf encoding: mixed-version peers may
/// retain unknown protobuf fields, which must not change the signed contract.
pub fn canonical_heal_control_request_body(
    version: u32,
    topology_fingerprint: &str,
    command: &[u8],
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    const DOMAIN: &[u8] = b"rustfs-heal-control-v3\0";

    let fingerprint = topology_fingerprint.as_bytes();
    let mut body = Vec::with_capacity(DOMAIN.len() + 4 + 8 + fingerprint.len() + 8 + command.len());
    body.extend_from_slice(DOMAIN);
    body.extend_from_slice(&version.to_be_bytes());
    body.extend_from_slice(&u64::try_from(fingerprint.len())?.to_be_bytes());
    body.extend_from_slice(fingerprint);
    body.extend_from_slice(&u64::try_from(command.len())?.to_be_bytes());
    body.extend_from_slice(command);
    Ok(body)
}

/// Builds the exact acknowledgement expected from a peer that supports the
/// heal-control protocol and agrees with the caller's storage topology.
pub fn canonical_heal_control_capability_ack(
    version: u32,
    topology_fingerprint: &str,
    probe: &[u8],
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    const DOMAIN: &[u8] = b"rustfs-heal-control-capability-ack-v4\0";

    let fingerprint = topology_fingerprint.as_bytes();
    let mut body = Vec::with_capacity(DOMAIN.len() + 4 + 8 + fingerprint.len() + 8 + probe.len());
    body.extend_from_slice(DOMAIN);
    body.extend_from_slice(&version.to_be_bytes());
    body.extend_from_slice(&u64::try_from(fingerprint.len())?.to_be_bytes());
    body.extend_from_slice(fingerprint);
    body.extend_from_slice(&u64::try_from(probe.len())?.to_be_bytes());
    body.extend_from_slice(probe);
    Ok(body)
}

pub fn canonical_heal_control_response_body(
    version: u32,
    topology_fingerprint: &str,
    command: &[u8],
    result: &[u8],
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    const DOMAIN: &[u8] = b"rustfs-heal-control-response-v3\0";

    let fingerprint = topology_fingerprint.as_bytes();
    let mut body = Vec::with_capacity(DOMAIN.len() + 4 + 8 + fingerprint.len() + 8 + command.len() + 8 + result.len());
    body.extend_from_slice(DOMAIN);
    body.extend_from_slice(&version.to_be_bytes());
    body.extend_from_slice(&u64::try_from(fingerprint.len())?.to_be_bytes());
    body.extend_from_slice(fingerprint);
    body.extend_from_slice(&u64::try_from(command.len())?.to_be_bytes());
    body.extend_from_slice(command);
    body.extend_from_slice(&u64::try_from(result.len())?.to_be_bytes());
    body.extend_from_slice(result);
    Ok(body)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum TierMutationRpcPhase {
    Prepare,
    Commit,
    Abort,
}

impl TierMutationRpcPhase {
    fn as_wire_str(self) -> &'static str {
        match self {
            Self::Prepare => "prepare",
            Self::Commit => "commit",
            Self::Abort => "abort",
        }
    }
}

// Version 2 required peer Prepare to block new tier-reference creators and
// drain their in-flight operation leases. Version 3 additionally binds Abort
// to the canonical Prepare intent so a missing-record Abort can persist an
// identity-bound tombstone and linearize against a delayed Prepare. Version 4
// signs a typed failure classification while retaining the exact v3 proof
// bytes for rolling compatibility.
pub const TIER_MUTATION_RPC_PREVIOUS_PROTOCOL_VERSION: u32 = 3;
pub const TIER_MUTATION_RPC_PROTOCOL_VERSION: u32 = 4;
pub const TIER_MUTATION_RPC_MAX_ERROR_INFO_SIZE: usize = 1024;
pub const TIER_MUTATION_RPC_MAX_RESPONSE_PROOF_SIZE: usize = 4096;

pub fn canonical_tier_mutation_rpc_body(
    version: u32,
    phase: TierMutationRpcPhase,
    mutation_id: Uuid,
    canonical_payload: &[u8],
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    const DOMAIN: &[u8] = b"rustfs-tier-mutation-rpc-v1\0";

    let phase = phase.as_wire_str().as_bytes();
    let mutation_id = mutation_id.as_bytes();
    let mut body = Vec::with_capacity(DOMAIN.len() + 4 + 8 + phase.len() + mutation_id.len() + 8 + canonical_payload.len());
    body.extend_from_slice(DOMAIN);
    body.extend_from_slice(&version.to_be_bytes());
    body.extend_from_slice(&u64::try_from(phase.len())?.to_be_bytes());
    body.extend_from_slice(phase);
    body.extend_from_slice(mutation_id);
    body.extend_from_slice(&u64::try_from(canonical_payload.len())?.to_be_bytes());
    body.extend_from_slice(canonical_payload);
    Ok(body)
}

pub struct TierMutationRpcResponseProofInput<'a> {
    pub version: u32,
    pub phase: TierMutationRpcPhase,
    pub mutation_id: Uuid,
    pub canonical_payload: &'a [u8],
    pub success: bool,
    pub state: i32,
    pub applied: bool,
    pub error_info: Option<&'a str>,
    pub failure_class: i32,
}

pub fn canonical_tier_mutation_rpc_response_body(
    input: TierMutationRpcResponseProofInput<'_>,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    const V3_DOMAIN: &[u8] = b"rustfs-tier-mutation-rpc-response-v1\0";
    const V4_DOMAIN: &[u8] = b"rustfs-tier-mutation-rpc-response-v2\0";

    let phase = input.phase.as_wire_str().as_bytes();
    let mutation_id = input.mutation_id.as_bytes();
    let error_info = input.error_info.map(str::as_bytes);
    let error_info_len = error_info.map_or(0, <[u8]>::len);
    let is_v4 = input.version >= TIER_MUTATION_RPC_PROTOCOL_VERSION;
    let domain = if is_v4 { V4_DOMAIN } else { V3_DOMAIN };
    let mut body = Vec::with_capacity(
        domain.len()
            + 4
            + 8
            + phase.len()
            + mutation_id.len()
            + 8
            + input.canonical_payload.len()
            + 1
            + 4
            + 1
            + 1
            + 8
            + error_info_len
            + if is_v4 { 4 } else { 0 },
    );
    body.extend_from_slice(domain);
    body.extend_from_slice(&input.version.to_be_bytes());
    body.extend_from_slice(&u64::try_from(phase.len())?.to_be_bytes());
    body.extend_from_slice(phase);
    body.extend_from_slice(mutation_id);
    body.extend_from_slice(&u64::try_from(input.canonical_payload.len())?.to_be_bytes());
    body.extend_from_slice(input.canonical_payload);
    body.push(u8::from(input.success));
    body.extend_from_slice(&input.state.to_be_bytes());
    body.push(u8::from(input.applied));
    body.push(u8::from(error_info.is_some()));
    body.extend_from_slice(&u64::try_from(error_info_len)?.to_be_bytes());
    if let Some(error_info) = error_info {
        body.extend_from_slice(error_info);
    }
    if is_v4 {
        body.extend_from_slice(&input.failure_class.to_be_bytes());
    }
    Ok(body)
}

/// Authenticates a peer's owner-lock capability without changing the legacy tier response proof.
pub fn canonical_tier_mutation_owner_lock_capability_body(
    topology_member: &str,
    epoch: Uuid,
    challenge: Uuid,
    response_proof: &[u8],
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    const DOMAIN: &[u8] = b"rustfs-tier-mutation-owner-lock-v1\0";
    let member = topology_member.as_bytes();
    let mut body = Vec::with_capacity(DOMAIN.len() + 8 + member.len() + 16 + 16 + 8 + response_proof.len());
    body.extend_from_slice(DOMAIN);
    body.extend_from_slice(&u64::try_from(member.len())?.to_be_bytes());
    body.extend_from_slice(member);
    body.extend_from_slice(epoch.as_bytes());
    body.extend_from_slice(challenge.as_bytes());
    body.extend_from_slice(&u64::try_from(response_proof.len())?.to_be_bytes());
    body.extend_from_slice(response_proof);
    Ok(body)
}

/// Builds the stable byte representation authenticated for a scanner activity request.
pub fn canonical_scanner_activity_request_body(
    request: &proto_gen::node_service::ScannerActivityRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    const DOMAIN: &[u8] = b"rustfs-scanner-activity-request-v1\0";

    let challenge = request.challenge.as_ref();
    let acknowledge_instance_id = request.acknowledge_instance_id.as_bytes();
    let mut body = Vec::with_capacity(DOMAIN.len() + challenge.len() + acknowledge_instance_id.len() + 4 + 8 * 3);
    body.extend_from_slice(DOMAIN);
    body.extend_from_slice(&request.protocol_version.to_be_bytes());
    body.extend_from_slice(&u64::try_from(challenge.len())?.to_be_bytes());
    body.extend_from_slice(challenge);
    body.extend_from_slice(&u64::try_from(acknowledge_instance_id.len())?.to_be_bytes());
    body.extend_from_slice(acknowledge_instance_id);
    body.extend_from_slice(&request.acknowledge_dirty_usage_generation.to_be_bytes());
    Ok(body)
}

/// Builds the protocol-v4 byte representation authenticated for a scanner activity response.
pub fn canonical_scanner_activity_v4_response_body(
    challenge: &[u8],
    response: &proto_gen::node_service::ScannerActivityResponse,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    const DOMAIN: &[u8] = b"rustfs-scanner-activity-response-v1\0";

    let instance_id = response.instance_id.as_bytes();
    let topology_digest = response.topology_digest.as_ref();
    let mut body = Vec::with_capacity(DOMAIN.len() + challenge.len() + instance_id.len() + topology_digest.len() + 4 + 8 * 5 + 1);
    body.extend_from_slice(DOMAIN);
    body.extend_from_slice(&u64::try_from(challenge.len())?.to_be_bytes());
    body.extend_from_slice(challenge);
    body.extend_from_slice(&u64::try_from(instance_id.len())?.to_be_bytes());
    body.extend_from_slice(instance_id);
    body.extend_from_slice(&response.namespace_generation.to_be_bytes());
    body.extend_from_slice(&response.maintenance_generation.to_be_bytes());
    body.extend_from_slice(&response.protocol_version.to_be_bytes());
    body.extend_from_slice(&u64::try_from(topology_digest.len())?.to_be_bytes());
    body.extend_from_slice(topology_digest);
    body.push(u8::from(response.data_movement_active));
    Ok(body)
}

/// Builds the stable byte representation authenticated for a scanner activity response.
pub fn canonical_scanner_activity_response_body(
    challenge: &[u8],
    response: &proto_gen::node_service::ScannerActivityResponse,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    const DOMAIN: &[u8] = b"rustfs-scanner-activity-response-v2\0";

    let instance_id = response.instance_id.as_bytes();
    let topology_digest = response.topology_digest.as_ref();
    let mut body = Vec::with_capacity(DOMAIN.len() + challenge.len() + instance_id.len() + topology_digest.len() + 4 + 8 * 6 + 2);
    body.extend_from_slice(DOMAIN);
    body.extend_from_slice(&u64::try_from(challenge.len())?.to_be_bytes());
    body.extend_from_slice(challenge);
    body.extend_from_slice(&u64::try_from(instance_id.len())?.to_be_bytes());
    body.extend_from_slice(instance_id);
    body.extend_from_slice(&response.namespace_generation.to_be_bytes());
    body.extend_from_slice(&response.maintenance_generation.to_be_bytes());
    body.extend_from_slice(&response.protocol_version.to_be_bytes());
    body.extend_from_slice(&u64::try_from(topology_digest.len())?.to_be_bytes());
    body.extend_from_slice(topology_digest);
    body.push(u8::from(response.data_movement_active));
    body.extend_from_slice(&response.dirty_usage_generation.to_be_bytes());
    body.push(u8::from(response.dirty_usage_pending));
    Ok(body)
}

/// Builds the protocol-v7 response body.  The optional movement fields are
/// presence-bound so a missing terminal-generation proof cannot authenticate
/// as the value zero.
pub fn canonical_scanner_activity_v7_response_body(
    challenge: &[u8],
    response: &proto_gen::node_service::ScannerActivityResponse,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    const DOMAIN: &[u8] = b"rustfs-scanner-activity-response-v3\0";

    let instance_id = response.instance_id.as_bytes();
    let topology_digest = response.topology_digest.as_ref();
    let mut body = Vec::with_capacity(DOMAIN.len() + challenge.len() + instance_id.len() + topology_digest.len() + 4 + 8 * 8 + 4);
    body.extend_from_slice(DOMAIN);
    body.extend_from_slice(&u64::try_from(challenge.len())?.to_be_bytes());
    body.extend_from_slice(challenge);
    body.extend_from_slice(&u64::try_from(instance_id.len())?.to_be_bytes());
    body.extend_from_slice(instance_id);
    body.extend_from_slice(&response.namespace_generation.to_be_bytes());
    body.extend_from_slice(&response.maintenance_generation.to_be_bytes());
    body.extend_from_slice(&response.protocol_version.to_be_bytes());
    body.extend_from_slice(&u64::try_from(topology_digest.len())?.to_be_bytes());
    body.extend_from_slice(topology_digest);
    body.push(u8::from(response.data_movement_active));
    body.extend_from_slice(&response.dirty_usage_generation.to_be_bytes());
    body.push(u8::from(response.dirty_usage_pending));
    body.push(u8::from(response.movement_generation.is_some()));
    if let Some(generation) = response.movement_generation {
        body.extend_from_slice(&generation.to_be_bytes());
    }
    body.push(u8::from(response.publication_blocked.is_some()));
    if let Some(blocked) = response.publication_blocked {
        body.push(u8::from(blocked));
    }
    Ok(body)
}

pub mod scoped_dirty_usage;
pub mod usage_watch;

/// Binds checkpoint continuity independently of the fresh RPC process ID.
pub fn canonical_scanner_activity_v8_response_body(
    challenge: &[u8],
    response: &proto_gen::node_service::ScannerActivityResponse,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = canonical_scanner_activity_v7_response_body(challenge, response)?;
    body.extend_from_slice(b"rustfs-scanner-checkpoint-continuity-v1\0");
    body.push(u8::from(response.checkpoint_instance_id.is_some()));
    if let Some(instance) = &response.checkpoint_instance_id {
        body.extend_from_slice(&u64::try_from(instance.len())?.to_be_bytes());
        body.extend_from_slice(instance.as_bytes());
    }
    Ok(body)
}

pub fn canonical_scanner_dirty_usage_snapshot_request_body(
    request: &proto_gen::node_service::ScannerDirtyUsageSnapshotRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-scanner-dirty-usage-snapshot-request-v1\0");
    body.push_u32(request.protocol_version);
    body.push_bytes(request.challenge.as_ref())?;
    Ok(body.finish())
}

pub fn canonical_scanner_dirty_usage_snapshot_response_body(
    challenge: &[u8],
    response: &proto_gen::node_service::ScannerDirtyUsageSnapshotResponse,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-scanner-dirty-usage-snapshot-response-v1\0");
    body.push_bytes(challenge)?;
    body.push_str(&response.instance_id)?;
    body.push_u64(response.generation);
    body.push_u64(response.pending_bucket_count);
    body.push_u32(response.protocol_version);
    body.push_str(&response.owner_id)?;
    body.push_bool(response.complete);
    body.push_count(response.buckets.len())?;
    for bucket in &response.buckets {
        body.push_str(&bucket.bucket)?;
        body.push_u64(bucket.generation);
        body.push_bytes(bucket.bucket_incarnation.as_ref())?;
    }
    Ok(body.finish())
}

/// Builds the body authenticated by the short-lived remote scanner publication
/// lease request. This is a separate domain from ScannerActivity so v6/v7
/// observation proofs remain byte-for-byte compatible.
pub fn canonical_scanner_publication_lease_request_body(
    request: &proto_gen::node_service::ScannerPublicationLeaseRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    const STRICT_DOMAIN: &[u8] = b"rustfs-scanner-publication-lease-request-v1\0";
    const OBSERVATIONAL_DOMAIN: &[u8] = b"rustfs-scanner-observed-usage-lease-request-v1\0";
    let domain = if request.observational_only {
        OBSERVATIONAL_DOMAIN
    } else {
        STRICT_DOMAIN
    };
    let challenge = request.challenge.as_ref();
    let session_id = request.expected_session_id.as_bytes();
    let mut body = Vec::with_capacity(domain.len() + challenge.len() + session_id.len() + 40);
    body.extend_from_slice(domain);
    body.extend_from_slice(&u64::try_from(challenge.len())?.to_be_bytes());
    body.extend_from_slice(challenge);
    body.extend_from_slice(&request.expected_movement_generation.to_be_bytes());
    body.extend_from_slice(&request.ttl_ms.to_be_bytes());
    body.extend_from_slice(&u64::try_from(session_id.len())?.to_be_bytes());
    body.extend_from_slice(session_id);
    // Empty keeps the original acquire body byte-for-byte compatible.  A
    // non-empty token is the authenticated validation form used immediately
    // before a coordinator commits its final publication.
    let token = request.token.as_ref();
    if !token.is_empty() {
        body.extend_from_slice(&u64::try_from(token.len())?.to_be_bytes());
        body.extend_from_slice(token);
    }
    Ok(body)
}

/// Builds the body authenticated by a remote scanner publication lease
/// release request.
pub fn canonical_scanner_publication_lease_release_request_body(
    request: &proto_gen::node_service::ScannerPublicationLeaseReleaseRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    const DOMAIN: &[u8] = b"rustfs-scanner-publication-lease-release-request-v1\0";
    let challenge = request.challenge.as_ref();
    let token = request.token.as_ref();
    let mut body = Vec::with_capacity(DOMAIN.len() + challenge.len() + token.len() + 16);
    body.extend_from_slice(DOMAIN);
    body.extend_from_slice(&u64::try_from(challenge.len())?.to_be_bytes());
    body.extend_from_slice(challenge);
    body.extend_from_slice(&u64::try_from(token.len())?.to_be_bytes());
    body.extend_from_slice(token);
    let owner_id = request.owner_id.as_bytes();
    let session_id = request.session_id.as_bytes();
    body.extend_from_slice(&u64::try_from(owner_id.len())?.to_be_bytes());
    body.extend_from_slice(owner_id);
    body.extend_from_slice(&u64::try_from(session_id.len())?.to_be_bytes());
    body.extend_from_slice(session_id);
    Ok(body)
}

pub fn canonical_scanner_publication_lease_response_body(
    challenge: &[u8],
    response: &proto_gen::node_service::ScannerPublicationLeaseResponse,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    const STRICT_DOMAIN: &[u8] = b"rustfs-scanner-publication-lease-response-v1\0";
    const OBSERVATIONAL_DOMAIN: &[u8] = b"rustfs-scanner-observed-usage-lease-response-v1\0";
    let domain = if response.observational_only {
        OBSERVATIONAL_DOMAIN
    } else {
        STRICT_DOMAIN
    };
    let token = response.token.as_ref();
    let owner_id = response.owner_id.as_bytes();
    let session_id = response.session_id.as_bytes();
    let error_info = response.error.as_ref().map(|error| error.error_info.as_bytes());
    let error_code = response.error.as_ref().map_or(0, |error| error.code);
    let mut body = Vec::with_capacity(
        domain.len() + challenge.len() + token.len() + owner_id.len() + session_id.len() + error_info.map_or(0, |v| v.len()) + 72,
    );
    body.extend_from_slice(domain);
    body.extend_from_slice(&u64::try_from(challenge.len())?.to_be_bytes());
    body.extend_from_slice(challenge);
    body.push(u8::from(response.success));
    body.extend_from_slice(&u64::try_from(token.len())?.to_be_bytes());
    body.extend_from_slice(token);
    body.extend_from_slice(&response.movement_generation.to_be_bytes());
    body.extend_from_slice(&response.lease_ttl_ms.to_be_bytes());
    body.extend_from_slice(&u64::try_from(owner_id.len())?.to_be_bytes());
    body.extend_from_slice(owner_id);
    body.extend_from_slice(&u64::try_from(session_id.len())?.to_be_bytes());
    body.extend_from_slice(session_id);
    body.push(u8::from(response.error.is_some()));
    body.extend_from_slice(&error_code.to_be_bytes());
    body.extend_from_slice(&u64::try_from(error_info.map_or(0, |value| value.len()))?.to_be_bytes());
    if let Some(error_info) = error_info {
        body.extend_from_slice(error_info);
    }
    Ok(body)
}

pub fn canonical_scanner_publication_lease_release_response_body(
    challenge: &[u8],
    request: &proto_gen::node_service::ScannerPublicationLeaseReleaseRequest,
    response: &proto_gen::node_service::ScannerPublicationLeaseReleaseResponse,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    const DOMAIN: &[u8] = b"rustfs-scanner-publication-lease-release-response-v1\0";
    let token = request.token.as_ref();
    let owner_id = request.owner_id.as_bytes();
    let session_id = request.session_id.as_bytes();
    let error_info = response.error.as_ref().map(|error| error.error_info.as_bytes());
    let error_code = response.error.as_ref().map_or(0, |error| error.code);
    let mut body = Vec::with_capacity(
        DOMAIN.len() + challenge.len() + token.len() + owner_id.len() + session_id.len() + error_info.map_or(0, |v| v.len()) + 56,
    );
    body.extend_from_slice(DOMAIN);
    body.extend_from_slice(&u64::try_from(challenge.len())?.to_be_bytes());
    body.extend_from_slice(challenge);
    body.extend_from_slice(&u64::try_from(token.len())?.to_be_bytes());
    body.extend_from_slice(token);
    body.extend_from_slice(&u64::try_from(owner_id.len())?.to_be_bytes());
    body.extend_from_slice(owner_id);
    body.extend_from_slice(&u64::try_from(session_id.len())?.to_be_bytes());
    body.extend_from_slice(session_id);
    body.push(u8::from(response.success));
    body.push(u8::from(response.error.is_some()));
    body.extend_from_slice(&error_code.to_be_bytes());
    body.extend_from_slice(&u64::try_from(error_info.map_or(0, |value| value.len()))?.to_be_bytes());
    if let Some(error_info) = error_info {
        body.extend_from_slice(error_info);
    }
    Ok(body)
}

/// Streaming sink for canonical RPC body encoding.
///
/// Allows callers to hash canonical request bytes directly into SHA-256 without
/// allocating and copying an intermediate `Vec<u8>`.
pub trait CanonicalBodySink {
    fn update(&mut self, bytes: &[u8]);
}

impl CanonicalBodySink for Vec<u8> {
    #[inline]
    fn update(&mut self, bytes: &[u8]) {
        self.extend_from_slice(bytes);
    }
}

impl<S: CanonicalBodySink + ?Sized> CanonicalBodySink for &mut S {
    #[inline]
    fn update(&mut self, bytes: &[u8]) {
        (**self).update(bytes);
    }
}

/// Length-prefixed, domain-separated byte builder for the disk-mutation canonical bodies below.
/// Every variable-length field is u64-length-prefixed and every list u64-count-prefixed, so
/// distinct field values can never collide into the same canonical bytes.
struct CanonicalBodyBuilder<S = Vec<u8>> {
    body: S,
}

impl CanonicalBodyBuilder<Vec<u8>> {
    fn new(domain: &'static [u8]) -> Self {
        Self::with_capacity(domain, domain.len() + 128)
    }

    fn with_capacity(domain: &'static [u8], capacity: usize) -> Self {
        let mut body = Vec::with_capacity(capacity.max(domain.len()));
        body.extend_from_slice(domain);
        Self { body }
    }

    fn finish(self) -> Vec<u8> {
        self.body
    }
}

impl<S: CanonicalBodySink> CanonicalBodyBuilder<S> {
    fn from_sink(domain: &'static [u8], mut body: S) -> Self {
        body.update(domain);
        Self { body }
    }

    #[inline]
    fn push_bytes(&mut self, field: &[u8]) -> Result<(), std::num::TryFromIntError> {
        self.body.update(&u64::try_from(field.len())?.to_be_bytes());
        self.body.update(field);
        Ok(())
    }

    #[inline]
    fn push_str(&mut self, field: &str) -> Result<(), std::num::TryFromIntError> {
        self.push_bytes(field.as_bytes())
    }

    #[inline]
    fn push_optional_str(&mut self, field: Option<&str>) -> Result<(), std::num::TryFromIntError> {
        self.body.update(&[u8::from(field.is_some())]);
        self.push_str(field.unwrap_or_default())
    }

    #[inline]
    fn push_bool(&mut self, field: bool) {
        self.body.update(&[u8::from(field)]);
    }

    #[inline]
    fn push_u32(&mut self, field: u32) {
        self.body.update(&field.to_be_bytes());
    }

    #[inline]
    fn push_u64(&mut self, field: u64) {
        self.body.update(&field.to_be_bytes());
    }

    #[inline]
    fn push_count(&mut self, count: usize) -> Result<(), std::num::TryFromIntError> {
        self.body.update(&u64::try_from(count)?.to_be_bytes());
        Ok(())
    }
}

pub const PEER_RESTSIGNAL: &str = "signal";
pub const PEER_RESTSUB_SYS: &str = "sub-sys";
pub const PEER_RESTDRY_RUN: &str = "dry-run";

/// This dedicated subsystem binds the requested revision and acknowledgement
/// challenge without changing the request shape of established signals.
pub const KMS_RELOAD_V5: &str = "kms_reload_v5";
pub const KMS_RELOAD_CHALLENGE: &str = "kms-reload-challenge";
pub const KMS_RELOAD_PROOF: &str = "kms-reload-proof";

/// A stable semantic body for a side-effecting unary RPC.
///
/// Implementations deliberately enumerate handler-consumed fields instead of re-encoding the
/// protobuf message, whose unknown fields and map order are not a mixed-version contract.
pub trait CanonicalMutationBody {
    fn canonical_body(&self) -> Result<Vec<u8>, std::num::TryFromIntError>;
}

pub const MRF_LIFECYCLE_PROTOCOL_VERSION: u32 = 1;
pub const MRF_LIFECYCLE_MAX_COMMAND_BYTES: usize = 16 * 1024;
pub const MRF_LIFECYCLE_MAX_MESSAGE_BYTES: usize = 4 * 1024 * 1024;

impl CanonicalMutationBody for proto_gen::node_service::MrfLifecycleRequest {
    fn canonical_body(&self) -> Result<Vec<u8>, std::num::TryFromIntError> {
        let mut body = CanonicalBodyBuilder::new(b"rustfs-mrf-lifecycle-request-v1\0");
        body.push_u32(self.protocol_version);
        body.push_str(&self.topology_fingerprint)?;
        body.push_str(&self.node_id)?;
        body.push_bytes(&self.command)?;
        body.push_bytes(&self.challenge)?;
        Ok(body.finish())
    }
}

/// Binds a node observation or action acknowledgement to the exact challenged request.
/// Returns a length conversion error if a field cannot be represented on the wire.
pub fn canonical_mrf_lifecycle_response_body(
    request: &proto_gen::node_service::MrfLifecycleRequest,
    response: &proto_gen::node_service::MrfLifecycleResponse,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-mrf-lifecycle-response-v1\0");
    body.push_bytes(&request.canonical_body()?)?;
    body.push_u32(response.protocol_version);
    body.push_bytes(&response.result)?;
    Ok(body.finish())
}

macro_rules! impl_canonical_mutation_body {
    ($request:ty, $domain:expr, |$value:ident, $body:ident| $fields:block) => {
        impl CanonicalMutationBody for $request {
            fn canonical_body(&self) -> Result<Vec<u8>, std::num::TryFromIntError> {
                let $value = self;
                let mut $body = CanonicalBodyBuilder::new($domain);
                $fields
                Ok($body.finish())
            }
        }
    };
    ($request:ty, $domain:expr) => {
        impl CanonicalMutationBody for $request {
            fn canonical_body(&self) -> Result<Vec<u8>, std::num::TryFromIntError> {
                Ok(CanonicalBodyBuilder::new($domain).finish())
            }
        }
    };
}

impl_canonical_mutation_body!(
    proto_gen::node_service::SignalServiceRequest,
    b"rustfs-signal-service-request-v1\0",
    |request, body| {
        let vars = request.vars.as_ref().map(|vars| &vars.value);
        body.push_optional_str(vars.and_then(|vars| vars.get(PEER_RESTSIGNAL).map(String::as_str)))?;
        body.push_optional_str(vars.and_then(|vars| vars.get(PEER_RESTSUB_SYS).map(String::as_str)))?;
        body.push_optional_str(vars.and_then(|vars| vars.get(PEER_RESTDRY_RUN).map(String::as_str)))?;
        if let Some(vars) = vars.filter(|vars| vars.get(PEER_RESTSUB_SYS).is_some_and(|subsystem| subsystem == KMS_RELOAD_V5)) {
            body.push_optional_str(vars.get(KMS_RELOAD_CHALLENGE).map(String::as_str))?;
            body.push_optional_str(vars.get(KMS_RELOAD_PROOF).map(String::as_str))?;
        }
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::HealBucketRequest,
    b"rustfs-heal-bucket-request-v1\0",
    |request, body| {
        body.push_str(&request.bucket)?;
        body.push_str(&request.options)?;
        if !request.bucket_incarnation_id.is_empty() {
            body.push_bytes(&request.bucket_incarnation_id)?;
        }
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::MakeBucketRequest,
    b"rustfs-make-bucket-request-v1\0",
    |request, body| {
        body.push_str(&request.name)?;
        body.push_str(&request.options)?;
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::DeleteBucketRequest,
    b"rustfs-delete-bucket-request-v1\0",
    |request, body| {
        body.push_str(&request.bucket)?;
        body.push_str(&request.options)?;
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::GenerallyLockRequest,
    b"rustfs-lock-request-v1\0",
    |request, body| {
        body.push_str(&request.args)?;
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::BatchGenerallyLockRequest,
    b"rustfs-lock-batch-request-v1\0",
    |request, body| {
        body.push_count(request.args.len())?;
        for arg in &request.args {
            body.push_str(arg)?;
        }
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::LoadBucketMetadataRequest,
    b"rustfs-load-bucket-metadata-request-v1\0",
    |request, body| {
        body.push_str(&request.bucket)?;
        body.push_bool(request.scanner_maintenance_change);
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::EngineCallRequest,
    b"rustfs-engine-call-request-v1\0",
    |request, body| {
        body.push_str(&request.bucket)?;
        body.push_bytes(&request.bucket_incarnation_id)?;
        body.push_str(&request.engine)?;
        body.push_str(&request.operation)?;
        body.push_bytes(&request.body)?;
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::DeleteBucketMetadataRequest,
    b"rustfs-delete-bucket-metadata-request-v1\0",
    |request, body| {
        body.push_str(&request.bucket)?;
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::DeletePolicyRequest,
    b"rustfs-delete-policy-request-v1\0",
    |request, body| {
        body.push_str(&request.policy_name)?;
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::LoadPolicyRequest,
    b"rustfs-load-policy-request-v1\0",
    |request, body| {
        body.push_str(&request.policy_name)?;
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::LoadPolicyMappingRequest,
    b"rustfs-load-policy-mapping-request-v1\0",
    |request, body| {
        body.push_str(&request.user_or_group)?;
        body.push_u64(request.user_type);
        body.push_bool(request.is_group);
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::DeleteUserRequest,
    b"rustfs-delete-user-request-v1\0",
    |request, body| {
        body.push_str(&request.access_key)?;
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::DeleteServiceAccountRequest,
    b"rustfs-delete-service-account-request-v1\0",
    |request, body| {
        body.push_str(&request.access_key)?;
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::LoadUserRequest,
    b"rustfs-load-user-request-v1\0",
    |request, body| {
        body.push_str(&request.access_key)?;
        body.push_bool(request.temp);
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::LoadServiceAccountRequest,
    b"rustfs-load-service-account-request-v1\0",
    |request, body| {
        body.push_str(&request.access_key)?;
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::LoadGroupRequest,
    b"rustfs-load-group-request-v1\0",
    |request, body| {
        body.push_str(&request.group)?;
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::ReloadSiteReplicationConfigRequest,
    b"rustfs-reload-site-replication-config-request-v1\0"
);
impl_canonical_mutation_body!(proto_gen::node_service::ReloadPoolMetaRequest, b"rustfs-reload-pool-meta-request-v1\0");
impl_canonical_mutation_body!(
    proto_gen::node_service::StopRebalanceRequest,
    b"rustfs-stop-rebalance-request-v1\0",
    |request, body| {
        body.push_str(&request.expected_rebalance_id)?;
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::LoadRebalanceMetaRequest,
    b"rustfs-load-rebalance-meta-request-v1\0",
    |request, body| {
        body.push_bool(request.start_rebalance);
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::StartDecommissionRequest,
    b"rustfs-start-decommission-request-v1\0",
    |request, body| {
        body.push_count(request.pool_indices.len())?;
        for pool_index in &request.pool_indices {
            body.push_u32(*pool_index);
        }
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::CancelDecommissionRequest,
    b"rustfs-cancel-decommission-request-v1\0",
    |request, body| {
        body.push_u32(request.pool_index);
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::ClearDecommissionRequest,
    b"rustfs-clear-decommission-request-v1\0",
    |request, body| {
        body.push_u32(request.pool_index);
    }
);
impl_canonical_mutation_body!(
    proto_gen::node_service::LoadTransitionTierConfigRequest,
    b"rustfs-load-transition-tier-config-request-v1\0"
);

// Canonical request bodies for the mutating NodeService disk RPCs (backlog#1327 body-digest
// binding). Each covers every semantic wire field — including both the msgpack `_bin` payload and
// its JSON compatibility copy — so tampering with either encoding, or stripping `_bin` to force
// the JSON fallback decode path, breaks the signature-bound digest.

pub fn write_canonical_rename_data_request_body<S: CanonicalBodySink>(
    request: &proto_gen::node_service::RenameDataRequest,
    sink: &mut S,
) -> Result<(), std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::from_sink(b"rustfs-rename-data-request-v1\0", sink);
    body.push_str(&request.disk)?;
    body.push_str(&request.src_volume)?;
    body.push_str(&request.src_path)?;
    body.push_str(&request.file_info)?;
    body.push_str(&request.dst_volume)?;
    body.push_str(&request.dst_path)?;
    body.push_bytes(&request.file_info_bin)?;
    // Keep legacy rename requests byte-for-byte compatible.  The optional
    // token is included only for the scanner's target-side lease fence.
    if !request.scanner_publication_lease_token.is_empty() {
        body.push_bytes(&request.scanner_publication_lease_token)?;
    }
    if !request.bucket_incarnation_id.is_empty() {
        body.push_str("bucket-incarnation-v1")?;
        body.push_bytes(&request.bucket_incarnation_id)?;
    }
    Ok(())
}

pub fn canonical_rename_data_request_body(
    request: &proto_gen::node_service::RenameDataRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut out = Vec::with_capacity(128 + request.file_info.len() + request.file_info_bin.len());
    write_canonical_rename_data_request_body(request, &mut out)?;
    Ok(out)
}

const RENAME_DATA_BATCH_CANONICAL_DOMAIN: &[u8] = b"rustfs-rename-data-batch-request-v1\0";

fn rename_data_batch_canonical_body_capacity(request: &proto_gen::node_service::RenameDataBatchRequest) -> Option<usize> {
    request
        .src_volume
        .len()
        .checked_add(request.src_path.len())
        .and_then(|capacity| capacity.checked_add(request.dst_volume.len()))
        .and_then(|capacity| capacity.checked_add(request.dst_path.len()))
        .and_then(|capacity| capacity.checked_add(RENAME_DATA_BATCH_CANONICAL_DOMAIN.len() + 5 * std::mem::size_of::<u64>()))
        .and_then(|capacity| {
            request.items.iter().try_fold(capacity, |capacity, item| {
                capacity
                    .checked_add(std::mem::size_of::<u32>() + 2 * std::mem::size_of::<u64>())?
                    .checked_add(item.disk.len())?
                    .checked_add(item.file_info_msgpack.len())
            })
        })
}

pub fn canonical_rename_data_batch_request_body(
    request: &proto_gen::node_service::RenameDataBatchRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let exact_capacity = rename_data_batch_canonical_body_capacity(request);
    let mut out = Vec::with_capacity(exact_capacity.unwrap_or_default());
    #[cfg(debug_assertions)]
    let initial_capacity = exact_capacity.map(|_| out.capacity());
    write_canonical_rename_data_batch_request_body(request, &mut out)?;
    #[cfg(debug_assertions)]
    if let Some(initial_capacity) = initial_capacity {
        debug_assert_eq!(out.capacity(), initial_capacity, "exact rename batch capacity must avoid buffer growth");
    }
    Ok(out)
}

pub fn write_canonical_rename_data_batch_request_body<S: CanonicalBodySink>(
    request: &proto_gen::node_service::RenameDataBatchRequest,
    sink: S,
) -> Result<(), std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::from_sink(RENAME_DATA_BATCH_CANONICAL_DOMAIN, sink);
    body.push_str(&request.src_volume)?;
    body.push_str(&request.src_path)?;
    body.push_str(&request.dst_volume)?;
    body.push_str(&request.dst_path)?;
    body.push_count(request.items.len())?;
    for item in &request.items {
        body.push_u32(item.item_index);
        body.push_str(&item.disk)?;
        body.push_bytes(&item.file_info_msgpack)?;
    }
    Ok(())
}

/// The fixed-MPU recovery method authenticates every wire field in its own domain.
pub fn canonical_recover_multipart_source_request_body(
    request: &proto_gen::node_service::RecoverMultipartSourceRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-recover-multipart-source-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_str(&request.path)?;
    body.push_u32(request.protocol_version);
    body.push_bytes(&request.operation)?;
    Ok(body.finish())
}

pub const MULTIPART_SOURCE_RECOVERY_MAX_PAYLOAD_BYTES: usize = DEFAULT_GRPC_SERVER_MESSAGE_LEN;

/// Recovery transports exactly one bounded, typed operation or response.
pub fn decode_multipart_source_recovery_payload<T: serde::de::DeserializeOwned>(payload: &[u8]) -> std::io::Result<T> {
    if payload.is_empty() || payload.len() > MULTIPART_SOURCE_RECOVERY_MAX_PAYLOAD_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid multipart source recovery payload length",
        ));
    }
    let mut cursor = std::io::Cursor::new(payload);
    let value = rmp_serde::from_read(&mut cursor)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid multipart source recovery payload"))?;
    if cursor.position() != u64::try_from(payload.len()).map_err(std::io::Error::other)? {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "trailing multipart source recovery payload",
        ));
    }
    Ok(value)
}

#[cfg(test)]
mod multipart_source_rpc_tests {
    use super::*;

    #[test]
    fn multipart_source_recovery_canonical_body_binds_all_wire_fields_and_domain() {
        let request = proto_gen::node_service::RecoverMultipartSourceRequest {
            disk: "disk".into(),
            path: "upload".into(),
            protocol_version: 1,
            operation: vec![0x80].into(),
        };
        let canonical = canonical_recover_multipart_source_request_body(&request).expect("canonical recovery body");
        let mut bodies = std::collections::HashSet::from([canonical.clone()]);
        for change in [
            |request: &mut proto_gen::node_service::RecoverMultipartSourceRequest| request.disk = "other".into(),
            |request: &mut proto_gen::node_service::RecoverMultipartSourceRequest| request.path = "other".into(),
            |request: &mut proto_gen::node_service::RecoverMultipartSourceRequest| request.protocol_version = 2,
            |request: &mut proto_gen::node_service::RecoverMultipartSourceRequest| request.operation = vec![0x81].into(),
        ] {
            let mut changed = request.clone();
            change(&mut changed);
            assert!(bodies.insert(canonical_recover_multipart_source_request_body(&changed).expect("changed recovery body")));
        }
        let delete = proto_gen::node_service::RecoverDeleteTransactionRequest {
            disk: request.disk,
            volume: request.path,
            protocol_version: request.protocol_version,
            operation: request.operation,
        };
        assert_ne!(
            canonical,
            canonical_recover_delete_transaction_request_body(&delete).expect("other recovery domain")
        );
    }

    #[test]
    fn multipart_source_recovery_payload_requires_one_bounded_value() {
        let encoded = rmp_serde::to_vec_named(&vec![1_u32, 2]).expect("encoded operation");
        assert_eq!(
            decode_multipart_source_recovery_payload::<Vec<u32>>(&encoded).expect("one value"),
            vec![1, 2]
        );
        let mut trailing = encoded;
        trailing.push(0xc0);
        assert!(decode_multipart_source_recovery_payload::<Vec<u32>>(&trailing).is_err());
        assert!(decode_multipart_source_recovery_payload::<Vec<u32>>(&[]).is_err());
        assert!(decode_multipart_source_recovery_payload::<Vec<u32>>(&[0xc1]).is_err());
        assert!(
            decode_multipart_source_recovery_payload::<Vec<u32>>(&vec![0xc0; MULTIPART_SOURCE_RECOVERY_MAX_PAYLOAD_BYTES + 1])
                .is_err()
        );
    }

    #[test]
    fn multipart_source_wire_debug_redacts_capability_payloads() {
        let secret = "private-undo-capability";
        let rename = proto_gen::node_service::RenameDataResponse {
            success: true,
            rename_data_resp: secret.into(),
            rename_data_resp_bin: secret.as_bytes().to_vec().into(),
            error: None,
        };
        assert_eq!(
            format!("{rename:?}"),
            r#"RenameDataResponse { success: true, payload: "[REDACTED]", .. }"#
        );
        let request = proto_gen::node_service::RecoverMultipartSourceRequest {
            disk: secret.into(),
            path: secret.into(),
            protocol_version: 1,
            operation: secret.as_bytes().to_vec().into(),
        };
        assert_eq!(
            format!("{request:?}"),
            r#"RecoverMultipartSourceRequest { protocol_version: 1, operation: "[REDACTED]", .. }"#
        );
        let response = proto_gen::node_service::RecoverMultipartSourceResponse {
            success: true,
            protocol_version: 1,
            result: secret.as_bytes().to_vec().into(),
            error: None,
        };
        assert_eq!(
            format!("{response:?}"),
            r#"RecoverMultipartSourceResponse { success: true, protocol_version: 1, result: "[REDACTED]", .. }"#
                .replace("\\\"", "\"")
        );
    }
}

pub fn canonical_pool_meta_native_recovery_request_body(
    request: &proto_gen::node_service::PoolMetaNativeRecoveryRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-pool-meta-native-recovery-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_bytes(&request.payload)?;
    Ok(body.finish())
}

/// The native recovery RPC accepts exactly one bounded MessagePack value.
pub const POOL_META_NATIVE_RECOVERY_MAX_PAYLOAD_BYTES: usize = DEFAULT_GRPC_SERVER_MESSAGE_LEN;

pub fn decode_pool_meta_native_recovery_payload<T: serde::de::DeserializeOwned>(payload: &[u8]) -> std::io::Result<T> {
    if payload.is_empty() || payload.len() > POOL_META_NATIVE_RECOVERY_MAX_PAYLOAD_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid pool metadata recovery payload length",
        ));
    }
    let mut cursor = std::io::Cursor::new(payload);
    let value = rmp_serde::from_read(&mut cursor)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid pool metadata recovery payload"))?;
    if cursor.position() != u64::try_from(payload.len()).map_err(std::io::Error::other)? {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "trailing pool metadata recovery payload",
        ));
    }
    Ok(value)
}

#[cfg(test)]
mod pool_meta_native_rpc_tests {
    use super::*;

    #[test]
    fn pool_meta_native_recovery_body_binds_disk_and_payload_without_field_aliasing() {
        use proto_gen::node_service::PoolMetaNativeRecoveryRequest;
        let baseline = PoolMetaNativeRecoveryRequest {
            disk: "disk-a".to_owned(),
            payload: vec![1, 2].into(),
        };
        let body = canonical_pool_meta_native_recovery_request_body(&baseline).expect("body must encode");
        for changed in [
            PoolMetaNativeRecoveryRequest {
                disk: "disk-b".to_owned(),
                ..baseline.clone()
            },
            PoolMetaNativeRecoveryRequest {
                payload: vec![1, 3].into(),
                ..baseline
            },
            PoolMetaNativeRecoveryRequest {
                disk: "disk-a\u{1}".to_owned(),
                payload: vec![2].into(),
            },
        ] {
            assert_ne!(
                body,
                canonical_pool_meta_native_recovery_request_body(&changed).expect("changed body must encode")
            );
        }
    }

    #[test]
    fn pool_meta_native_recovery_codec_rejects_empty_malformed_and_trailing_values() {
        for payload in [vec![], vec![0xc1], vec![0x90, 0xc0]] {
            assert!(decode_pool_meta_native_recovery_payload::<Vec<u8>>(&payload).is_err());
        }
        assert_eq!(
            decode_pool_meta_native_recovery_payload::<Vec<u8>>(&[0x90]).expect("one empty array is valid"),
            Vec::<u8>::new()
        );
    }
}

pub const QUOTA_MUTATION_TOPOLOGY_HEADER: &str = "x-rustfs-quota-topology";

/// Binds a quota mutation to the coordinator's complete, ordered storage layout.
/// The inner canonical body retains its operation-specific domain and wire fields.
pub fn canonical_quota_mutation_request_body(
    topology_fingerprint: &str,
    mutation_body: &[u8],
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-quota-mutation-topology-request-v1\0");
    body.push_str(topology_fingerprint)?;
    body.push_bytes(mutation_body)?;
    Ok(body.finish())
}

pub fn write_canonical_delete_version_request_body<S: CanonicalBodySink>(
    request: &proto_gen::node_service::DeleteVersionRequest,
    sink: &mut S,
) -> Result<(), std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::from_sink(b"rustfs-delete-version-request-v1\0", sink);
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    body.push_str(&request.path)?;
    body.push_str(&request.file_info)?;
    body.push_bool(request.force_del_marker);
    body.push_str(&request.opts)?;
    body.push_bytes(&request.file_info_bin)?;
    body.push_bytes(&request.opts_bin)?;
    if !request.bucket_incarnation_id.is_empty() {
        body.push_bytes(&request.bucket_incarnation_id)?;
    }
    Ok(())
}

pub fn canonical_delete_version_request_body(
    request: &proto_gen::node_service::DeleteVersionRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut out = Vec::with_capacity(128 + request.file_info.len() + request.file_info_bin.len());
    write_canonical_delete_version_request_body(request, &mut out)?;
    Ok(out)
}

pub fn write_canonical_delete_versions_request_body<S: CanonicalBodySink>(
    request: &proto_gen::node_service::DeleteVersionsRequest,
    sink: &mut S,
) -> Result<(), std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::from_sink(b"rustfs-delete-versions-request-v1\0", sink);
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    body.push_count(request.versions.len())?;
    for version in &request.versions {
        body.push_str(version)?;
    }
    body.push_str(&request.opts)?;
    body.push_count(request.versions_bin.len())?;
    for version_bin in &request.versions_bin {
        body.push_bytes(version_bin)?;
    }
    body.push_bytes(&request.opts_bin)?;
    Ok(())
}

pub fn canonical_delete_versions_request_body(
    request: &proto_gen::node_service::DeleteVersionsRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut out = Vec::with_capacity(256);
    write_canonical_delete_versions_request_body(request, &mut out)?;
    Ok(out)
}

pub fn canonical_guarded_delete_versions_request_body(
    request: &proto_gen::node_service::GuardedDeleteVersionsRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-guarded-delete-versions-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    body.push_bytes(&request.payload)?;
    body.push_bool(request.probe_only);
    Ok(body.finish())
}

pub fn write_canonical_write_metadata_request_body<S: CanonicalBodySink>(
    request: &proto_gen::node_service::WriteMetadataRequest,
    sink: &mut S,
) -> Result<(), std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::from_sink(b"rustfs-write-metadata-request-v1\0", sink);
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    body.push_str(&request.path)?;
    body.push_str(&request.file_info)?;
    body.push_bytes(&request.file_info_bin)?;
    if !request.bucket_incarnation_id.is_empty() {
        body.push_str("bucket-incarnation-v1")?;
        body.push_bytes(&request.bucket_incarnation_id)?;
    }
    Ok(())
}

pub fn canonical_write_metadata_request_body(
    request: &proto_gen::node_service::WriteMetadataRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut out = Vec::with_capacity(128 + request.file_info.len() + request.file_info_bin.len());
    write_canonical_write_metadata_request_body(request, &mut out)?;
    Ok(out)
}

pub fn write_canonical_update_metadata_request_body<S: CanonicalBodySink>(
    request: &proto_gen::node_service::UpdateMetadataRequest,
    sink: &mut S,
) -> Result<(), std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::from_sink(b"rustfs-update-metadata-request-v1\0", sink);
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    body.push_str(&request.path)?;
    body.push_str(&request.file_info)?;
    body.push_str(&request.opts)?;
    body.push_bytes(&request.file_info_bin)?;
    body.push_bytes(&request.opts_bin)?;
    Ok(())
}

pub fn canonical_update_metadata_request_body(
    request: &proto_gen::node_service::UpdateMetadataRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut out = Vec::with_capacity(128 + request.file_info.len() + request.file_info_bin.len());
    write_canonical_update_metadata_request_body(request, &mut out)?;
    Ok(out)
}

pub fn write_canonical_write_all_request_body<S: CanonicalBodySink>(
    request: &proto_gen::node_service::WriteAllRequest,
    sink: &mut S,
) -> Result<(), std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::from_sink(b"rustfs-write-all-request-v1\0", sink);
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    body.push_str(&request.path)?;
    body.push_bytes(&request.data)?;
    Ok(())
}

pub fn canonical_write_all_request_body(
    request: &proto_gen::node_service::WriteAllRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut out = Vec::with_capacity(128 + request.data.len());
    write_canonical_write_all_request_body(request, &mut out)?;
    Ok(out)
}

/// Build the signed semantic body for atomic format-control publication.
///
/// # Errors
/// Returns a length conversion error when a field exceeds the canonical wire limit.
pub fn canonical_write_format_control_request_body(
    request: &proto_gen::node_service::WriteFormatControlRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-write-format-control-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_str(&request.path)?;
    body.push_bytes(&request.data)?;
    Ok(body.finish())
}

pub fn canonical_compare_and_update_file_request_body(
    request: &proto_gen::node_service::CompareAndUpdateFileRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-compare-and-update-file-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    body.push_str(&request.path)?;
    body.push_bool(request.expected.is_some());
    body.push_bytes(request.expected.as_deref().unwrap_or_default())?;
    body.push_bool(request.replacement.is_some());
    body.push_bytes(request.replacement.as_deref().unwrap_or_default())?;
    Ok(body.finish())
}

pub fn canonical_delete_request_body(
    request: &proto_gen::node_service::DeleteRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-delete-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    body.push_str(&request.path)?;
    body.push_str(&request.options)?;
    if !request.scanner_publication_lease_token.is_empty() {
        body.push_bytes(&request.scanner_publication_lease_token)?;
    }
    if !request.bucket_incarnation_id.is_empty() {
        body.push_str("bucket-incarnation-v1")?;
        body.push_bytes(&request.bucket_incarnation_id)?;
    }
    Ok(body.finish())
}

pub fn canonical_delete_paths_request_body(
    request: &proto_gen::node_service::DeletePathsRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-delete-paths-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    body.push_count(request.paths.len())?;
    for path in &request.paths {
        body.push_str(path)?;
    }
    Ok(body.finish())
}

pub fn canonical_snapshot_lease_request_body(
    request: &proto_gen::node_service::SnapshotLeaseRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-snapshot-lease-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    body.push_str(&request.path)?;
    body.push_u64(request.ttl_ms);
    Ok(body.finish())
}

pub fn canonical_snapshot_lease_renew_request_body(
    request: &proto_gen::node_service::SnapshotLeaseRenewRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-snapshot-lease-renew-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    body.push_str(&request.path)?;
    body.push_bytes(&request.token)?;
    body.push_u64(request.ttl_ms);
    Ok(body.finish())
}

pub fn canonical_snapshot_lease_release_request_body(
    request: &proto_gen::node_service::SnapshotLeaseReleaseRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-snapshot-lease-release-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    body.push_str(&request.path)?;
    body.push_bytes(&request.token)?;
    Ok(body.finish())
}

pub fn canonical_rename_file_request_body(
    request: &proto_gen::node_service::RenameFileRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-rename-file-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_str(&request.src_volume)?;
    body.push_str(&request.src_path)?;
    body.push_str(&request.dst_volume)?;
    body.push_str(&request.dst_path)?;
    // Preserve the release signature for ordinary renames. An older server
    // computes a different digest for a durable request and rejects mutation.
    if request.durable {
        body.push_bool(true);
    }
    Ok(body.finish())
}

pub fn canonical_rename_part_request_body(
    request: &proto_gen::node_service::RenamePartRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-rename-part-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_str(&request.src_volume)?;
    body.push_str(&request.src_path)?;
    body.push_str(&request.dst_volume)?;
    body.push_str(&request.dst_path)?;
    body.push_bytes(&request.meta)?;
    Ok(body.finish())
}

pub fn canonical_prepare_part_transaction_request_body(
    request: &proto_gen::node_service::PreparePartTransactionRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-prepare-part-transaction-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_str(&request.src_volume)?;
    body.push_str(&request.src_path)?;
    body.push_str(&request.dst_volume)?;
    body.push_str(&request.dst_path)?;
    body.push_bytes(&request.meta)?;
    Ok(body.finish())
}

/// Recovery messages are bounded and must contain exactly one MessagePack value.
pub const DELETE_RECOVERY_MAX_PAYLOAD_BYTES: usize = DEFAULT_GRPC_SERVER_MESSAGE_LEN;
pub const DELETE_RECOVERY_MAX_CONTROL_PAYLOAD_BYTES: usize = 1024 * 1024;

pub fn decode_delete_recovery_payload<T: serde::de::DeserializeOwned>(payload: &[u8]) -> std::io::Result<T> {
    if payload.is_empty() || payload.len() > DELETE_RECOVERY_MAX_PAYLOAD_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid delete recovery payload length",
        ));
    }
    let mut cursor = std::io::Cursor::new(payload);
    let value = rmp_serde::from_read(&mut cursor)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid delete recovery payload"))?;
    if cursor.position() != u64::try_from(payload.len()).map_err(std::io::Error::other)? {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "trailing delete recovery payload"));
    }
    Ok(value)
}

pub fn canonical_recover_delete_transaction_request_body(
    request: &proto_gen::node_service::RecoverDeleteTransactionRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut out = Vec::with_capacity(request.operation.len().saturating_add(128));
    write_canonical_recover_delete_transaction_request_body(request, &mut out)?;
    Ok(out)
}

/// Streams the v1 delete-recovery authentication body without copying the operation.
///
/// # Errors
/// Returns an error if a field length cannot be represented as a u64.
pub fn write_canonical_recover_delete_transaction_request_body<S: CanonicalBodySink>(
    request: &proto_gen::node_service::RecoverDeleteTransactionRequest,
    sink: &mut S,
) -> Result<(), std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::from_sink(b"rustfs-recover-delete-transaction-request-v1\0", sink);
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    body.push_u32(request.protocol_version);
    body.push_bytes(&request.operation)
}

pub fn canonical_settle_part_transaction_request_body(
    request: &proto_gen::node_service::SettlePartTransactionRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-settle-part-transaction-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    body.push_str(&request.path)?;
    body.push_bool(request.rollback);
    Ok(body.finish())
}

pub fn canonical_delete_volume_request_body(
    request: &proto_gen::node_service::DeleteVolumeRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-delete-volume-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    // Binding `force` is the point: an unbound recursive-delete flag lets an on-path attacker
    // turn a refuse-if-nonempty delete into a recursive volume wipe (backlog#1327).
    body.push_bool(request.force);
    Ok(body.finish())
}

pub fn canonical_make_volume_request_body(
    request: &proto_gen::node_service::MakeVolumeRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-make-volume-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_str(&request.volume)?;
    Ok(body.finish())
}

pub fn canonical_make_volumes_request_body(
    request: &proto_gen::node_service::MakeVolumesRequest,
) -> Result<Vec<u8>, std::num::TryFromIntError> {
    let mut body = CanonicalBodyBuilder::new(b"rustfs-make-volumes-request-v1\0");
    body.push_str(&request.disk)?;
    body.push_count(request.volumes.len())?;
    for volume in &request.volumes {
        body.push_str(volume)?;
    }
    Ok(body.finish())
}

#[cfg(test)]
mod disk_mutation_canonical_tests {
    use super::proto_gen::node_service::{
        CompareAndUpdateFileRequest, DeletePathsRequest, DeleteRequest, DeleteVersionRequest, DeleteVersionsRequest,
        DeleteVolumeRequest, MakeVolumeRequest, MakeVolumesRequest, PreparePartTransactionRequest, RenameDataBatchItem,
        RenameDataBatchRequest, RenameDataRequest, RenameFileRequest, RenamePartRequest, SettlePartTransactionRequest,
        SnapshotLeaseReleaseRequest, SnapshotLeaseRenewRequest, SnapshotLeaseRequest, UpdateMetadataRequest, WriteAllRequest,
        WriteMetadataRequest,
    };
    use super::*;

    #[test]
    fn quota_mutation_envelope_binds_topology_operation_and_field_boundaries() {
        let acquire = canonical_snapshot_lease_request_body(&SnapshotLeaseRequest::default()).expect("acquire body");
        let release =
            canonical_snapshot_lease_release_request_body(&SnapshotLeaseReleaseRequest::default()).expect("release body");
        let rename = canonical_rename_data_request_body(&RenameDataRequest::default()).expect("rename body");
        let topology = "a".repeat(64);
        let envelope = canonical_quota_mutation_request_body(&topology, &acquire).expect("quota envelope");
        assert_ne!(envelope, acquire, "quota and ordinary mutation domains must differ");
        assert_all_distinct(&[
            envelope,
            canonical_quota_mutation_request_body(&"b".repeat(64), &acquire).expect("changed topology"),
            canonical_quota_mutation_request_body(&topology, &release).expect("release envelope"),
            canonical_quota_mutation_request_body(&topology, &rename).expect("rename envelope"),
        ]);
        assert_ne!(
            canonical_quota_mutation_request_body("ab", b"c").expect("first boundary"),
            canonical_quota_mutation_request_body("a", b"bc").expect("second boundary"),
            "topology and operation bytes must be independently length delimited"
        );
    }

    #[test]
    fn guarded_delete_digest_binds_probe_and_payload() {
        let request = proto_gen::node_service::GuardedDeleteVersionsRequest {
            disk: "disk-a".into(),
            volume: "bucket-a".into(),
            payload: vec![0x80].into(),
            probe_only: false,
        };
        let original = canonical_guarded_delete_versions_request_body(&request).expect("encode guarded body");
        let mut candidates = Vec::new();
        let mut changed = request.clone();
        changed.disk = "disk-b".into();
        candidates.push(changed);
        let mut changed = request.clone();
        changed.volume = "bucket-b".into();
        candidates.push(changed);
        let mut changed = request.clone();
        changed.payload = vec![0x81].into();
        candidates.push(changed);
        let mut changed = request;
        changed.probe_only = true;
        candidates.push(changed);
        for changed in candidates {
            assert_ne!(
                canonical_guarded_delete_versions_request_body(&changed).expect("encode changed body"),
                original
            );
        }
    }

    #[test]
    fn delete_recovery_canonical_body_binds_all_wire_fields() {
        let request = proto_gen::node_service::RecoverDeleteTransactionRequest {
            disk: "disk".into(),
            volume: "volume".into(),
            protocol_version: 1,
            operation: vec![0x80].into(),
        };
        let mut bodies = vec![canonical_recover_delete_transaction_request_body(&request).expect("canonical body")];
        let expected = b"rustfs-recover-delete-transaction-request-v1\0\
            \x00\x00\x00\x00\x00\x00\x00\x04disk\
            \x00\x00\x00\x00\x00\x00\x00\x06volume\
            \x00\x00\x00\x01\
            \x00\x00\x00\x00\x00\x00\x00\x01\x80";
        assert_eq!(bodies[0].as_slice(), expected);
        for mutate in [
            |r: &mut proto_gen::node_service::RecoverDeleteTransactionRequest| r.disk = "other".into(),
            |r: &mut proto_gen::node_service::RecoverDeleteTransactionRequest| r.volume = "other".into(),
            |r: &mut proto_gen::node_service::RecoverDeleteTransactionRequest| r.protocol_version = 2,
            |r: &mut proto_gen::node_service::RecoverDeleteTransactionRequest| r.operation = vec![0x81].into(),
        ] {
            let mut changed = request.clone();
            mutate(&mut changed);
            bodies.push(canonical_recover_delete_transaction_request_body(&changed).expect("changed canonical body"));
        }
        assert_all_distinct(&bodies);
    }

    #[test]
    fn delete_recovery_payload_rejects_trailing_malformed_and_oversized_values() {
        let payload = rmp_serde::to_vec_named(&vec![1_u32, 2]).expect("encode test payload");
        assert_eq!(decode_delete_recovery_payload::<Vec<u32>>(&payload).expect("one payload"), vec![1, 2]);
        let mut trailing = payload;
        trailing.push(0xc0);
        assert!(decode_delete_recovery_payload::<Vec<u32>>(&trailing).is_err());
        assert!(decode_delete_recovery_payload::<Vec<u32>>(&[]).is_err());
        assert!(decode_delete_recovery_payload::<Vec<u32>>(&[0xc1]).is_err());
        assert!(decode_delete_recovery_payload::<Vec<u32>>(&vec![0xc0; DELETE_RECOVERY_MAX_PAYLOAD_BYTES + 1]).is_err());
    }

    fn assert_all_distinct(bodies: &[Vec<u8>]) {
        for (i, a) in bodies.iter().enumerate() {
            for (j, b) in bodies.iter().enumerate() {
                if i != j {
                    assert_ne!(a, b, "canonical bodies {i} and {j} must differ");
                }
            }
        }
    }

    #[test]
    fn rename_data_canonical_body_binds_every_field() {
        let baseline = RenameDataRequest {
            bucket_incarnation_id: Default::default(),
            disk: "disk-a".into(),
            src_volume: "src-vol".into(),
            src_path: "src-path".into(),
            file_info: "{\"v\":1}".into(),
            dst_volume: "dst-vol".into(),
            dst_path: "dst-path".into(),
            file_info_bin: vec![0x81, 0x01].into(),
            scanner_publication_lease_token: Vec::new().into(),
        };
        let mut bodies = vec![canonical_rename_data_request_body(&baseline).unwrap()];
        for mutate in [
            |r: &mut RenameDataRequest| r.disk = "disk-b".into(),
            |r: &mut RenameDataRequest| r.src_volume = "src-vol2".into(),
            |r: &mut RenameDataRequest| r.src_path = "src-path2".into(),
            |r: &mut RenameDataRequest| r.file_info = "{\"v\":2}".into(),
            |r: &mut RenameDataRequest| r.dst_volume = "dst-vol2".into(),
            |r: &mut RenameDataRequest| r.dst_path = "dst-path2".into(),
            |r: &mut RenameDataRequest| r.file_info_bin = vec![0x81, 0x02].into(),
            |r: &mut RenameDataRequest| r.file_info_bin = Vec::new().into(),
            |r: &mut RenameDataRequest| r.scanner_publication_lease_token = vec![0x01; 16].into(),
            |r: &mut RenameDataRequest| r.bucket_incarnation_id = vec![0x01; 16].into(),
        ] {
            let mut request = baseline.clone();
            mutate(&mut request);
            bodies.push(canonical_rename_data_request_body(&request).unwrap());
        }
        assert_all_distinct(&bodies);
    }

    #[test]
    fn rename_data_canonical_body_is_injective_across_field_boundaries() {
        // Length prefixes must prevent moving bytes between adjacent fields from colliding.
        let shifted_left = RenameDataRequest {
            src_volume: "ab".into(),
            src_path: "c".into(),
            ..Default::default()
        };
        let shifted_right = RenameDataRequest {
            src_volume: "a".into(),
            src_path: "bc".into(),
            ..Default::default()
        };
        assert_ne!(
            canonical_rename_data_request_body(&shifted_left).unwrap(),
            canonical_rename_data_request_body(&shifted_right).unwrap(),
        );
    }

    #[test]
    fn rename_data_batch_canonical_body_binds_every_field_and_item_order() {
        let baseline = RenameDataBatchRequest {
            src_volume: "src-vol".into(),
            src_path: "src-path".into(),
            dst_volume: "dst-vol".into(),
            dst_path: "dst-path".into(),
            items: vec![
                RenameDataBatchItem {
                    item_index: 1,
                    disk: "disk-a".into(),
                    file_info_msgpack: vec![0x81, 0x01].into(),
                },
                RenameDataBatchItem {
                    item_index: 2,
                    disk: "disk-b".into(),
                    file_info_msgpack: vec![0x81, 0x02].into(),
                },
            ],
        };
        let mut bodies = vec![canonical_rename_data_batch_request_body(&baseline).expect("baseline batch body")];
        for mutate in [
            |r: &mut RenameDataBatchRequest| r.src_volume = "src-vol2".into(),
            |r: &mut RenameDataBatchRequest| r.src_path = "src-path2".into(),
            |r: &mut RenameDataBatchRequest| r.dst_volume = "dst-vol2".into(),
            |r: &mut RenameDataBatchRequest| r.dst_path = "dst-path2".into(),
            |r: &mut RenameDataBatchRequest| r.items[0].item_index = 3,
            |r: &mut RenameDataBatchRequest| r.items[0].disk = "disk-c".into(),
            |r: &mut RenameDataBatchRequest| r.items[0].file_info_msgpack = vec![0x81, 0x03].into(),
            |r: &mut RenameDataBatchRequest| r.items.swap(0, 1),
            |r: &mut RenameDataBatchRequest| {
                r.items.pop();
            },
        ] {
            let mut changed = baseline.clone();
            mutate(&mut changed);
            bodies.push(canonical_rename_data_batch_request_body(&changed).expect("changed batch body"));
        }
        assert_all_distinct(&bodies);
        assert_ne!(
            canonical_rename_data_batch_request_body(&baseline).expect("batch body"),
            canonical_rename_data_request_body(&RenameDataRequest::default()).expect("unary body"),
        );
    }

    #[test]
    fn rename_data_batch_canonical_capacity_covers_real_inline_shapes() {
        for (width, payload_bytes) in [(4, 512), (4, 2_763), (4, 8_566), (4, 32_768), (16, 2_763), (16, 8_566)] {
            let request = RenameDataBatchRequest {
                src_volume: "bucket".into(),
                src_path: "tmp/source/xl.meta".into(),
                dst_volume: "bucket".into(),
                dst_path: "object/xl.meta".into(),
                items: (0..width)
                    .map(|slot| RenameDataBatchItem {
                        item_index: u32::try_from(slot).expect("fixture slot fits u32"),
                        disk: format!("http://node-{slot}:9000/data/rustfs{slot}"),
                        file_info_msgpack: vec![0x5a; payload_bytes].into(),
                    })
                    .collect(),
            };
            let expected_capacity = rename_data_batch_canonical_body_capacity(&request).expect("fixture capacity fits usize");
            let body = canonical_rename_data_batch_request_body(&request).expect("fixture body length fits u64");

            assert_eq!(body.len(), expected_capacity, "width={width}, payload_bytes={payload_bytes}");
        }
    }

    #[test]
    fn delete_version_canonical_body_binds_every_field() {
        let baseline = DeleteVersionRequest {
            bucket_incarnation_id: Default::default(),
            disk: "disk-a".into(),
            volume: "vol".into(),
            path: "path".into(),
            file_info: "{\"v\":1}".into(),
            force_del_marker: false,
            opts: "{}".into(),
            file_info_bin: vec![0x81].into(),
            opts_bin: vec![0x80].into(),
        };
        let mut bodies = vec![canonical_delete_version_request_body(&baseline).unwrap()];
        for mutate in [
            |r: &mut DeleteVersionRequest| r.disk = "disk-b".into(),
            |r: &mut DeleteVersionRequest| r.volume = "vol2".into(),
            |r: &mut DeleteVersionRequest| r.path = "path2".into(),
            |r: &mut DeleteVersionRequest| r.file_info = "{\"v\":2}".into(),
            |r: &mut DeleteVersionRequest| r.force_del_marker = true,
            |r: &mut DeleteVersionRequest| r.opts = "{\"o\":1}".into(),
            |r: &mut DeleteVersionRequest| r.file_info_bin = vec![0x82].into(),
            |r: &mut DeleteVersionRequest| r.opts_bin = Vec::new().into(),
            |r: &mut DeleteVersionRequest| r.bucket_incarnation_id = vec![1; 16].into(),
        ] {
            let mut request = baseline.clone();
            mutate(&mut request);
            bodies.push(canonical_delete_version_request_body(&request).unwrap());
        }
        assert_all_distinct(&bodies);
    }

    #[test]
    fn delete_versions_canonical_body_binds_lists_and_options() {
        let baseline = DeleteVersionsRequest {
            disk: "disk-a".into(),
            volume: "vol".into(),
            versions: vec!["v1".into(), "v2".into()],
            opts: "{}".into(),
            versions_bin: vec![vec![0x01].into(), vec![0x02].into()],
            opts_bin: vec![0x80].into(),
        };
        let mut bodies = vec![canonical_delete_versions_request_body(&baseline).unwrap()];
        for mutate in [
            |r: &mut DeleteVersionsRequest| r.disk = "disk-b".into(),
            |r: &mut DeleteVersionsRequest| r.volume = "vol2".into(),
            |r: &mut DeleteVersionsRequest| r.versions = vec!["v1".into(), "v3".into()],
            |r: &mut DeleteVersionsRequest| r.versions = vec!["v1v2".into()],
            |r: &mut DeleteVersionsRequest| r.opts = "{\"o\":1}".into(),
            |r: &mut DeleteVersionsRequest| r.versions_bin = vec![vec![0x01].into(), vec![0x03].into()],
            |r: &mut DeleteVersionsRequest| r.versions_bin = vec![vec![0x01, 0x02].into()],
            |r: &mut DeleteVersionsRequest| r.versions_bin = Vec::new(),
            |r: &mut DeleteVersionsRequest| r.opts_bin = vec![0x81].into(),
        ] {
            let mut request = baseline.clone();
            mutate(&mut request);
            bodies.push(canonical_delete_versions_request_body(&request).unwrap());
        }
        assert_all_distinct(&bodies);
    }

    #[test]
    fn remaining_disk_mutation_canonical_bodies_bind_every_field() {
        // Mutating each field in turn and asserting all bodies differ catches a dropped or
        // duplicated `push_*` in these hand-written builders — an unbound field is tamperable.
        let write_metadata = WriteMetadataRequest {
            bucket_incarnation_id: Default::default(),
            disk: "d".into(),
            volume: "v".into(),
            path: "p".into(),
            file_info: "{\"a\":1}".into(),
            file_info_bin: vec![0x81].into(),
        };
        let mut bodies = vec![canonical_write_metadata_request_body(&write_metadata).unwrap()];
        for mutate in [
            |r: &mut WriteMetadataRequest| r.disk = "d2".into(),
            |r: &mut WriteMetadataRequest| r.volume = "v2".into(),
            |r: &mut WriteMetadataRequest| r.path = "p2".into(),
            |r: &mut WriteMetadataRequest| r.file_info = "{\"a\":2}".into(),
            |r: &mut WriteMetadataRequest| r.file_info_bin = vec![0x82].into(),
            |r: &mut WriteMetadataRequest| r.bucket_incarnation_id = vec![1; 16].into(),
        ] {
            let mut request = write_metadata.clone();
            mutate(&mut request);
            bodies.push(canonical_write_metadata_request_body(&request).unwrap());
        }
        assert_all_distinct(&bodies);

        let update_metadata = UpdateMetadataRequest {
            disk: "d".into(),
            volume: "v".into(),
            path: "p".into(),
            file_info: "{\"a\":1}".into(),
            opts: "{\"o\":1}".into(),
            file_info_bin: vec![0x81].into(),
            opts_bin: vec![0x80].into(),
        };
        let mut bodies = vec![canonical_update_metadata_request_body(&update_metadata).unwrap()];
        for mutate in [
            |r: &mut UpdateMetadataRequest| r.disk = "d2".into(),
            |r: &mut UpdateMetadataRequest| r.volume = "v2".into(),
            |r: &mut UpdateMetadataRequest| r.path = "p2".into(),
            |r: &mut UpdateMetadataRequest| r.file_info = "{\"a\":2}".into(),
            |r: &mut UpdateMetadataRequest| r.opts = "{\"o\":2}".into(),
            |r: &mut UpdateMetadataRequest| r.file_info_bin = vec![0x82].into(),
            |r: &mut UpdateMetadataRequest| r.opts_bin = vec![0x81].into(),
        ] {
            let mut request = update_metadata.clone();
            mutate(&mut request);
            bodies.push(canonical_update_metadata_request_body(&request).unwrap());
        }
        assert_all_distinct(&bodies);

        let write_all = WriteAllRequest {
            disk: "d".into(),
            volume: "v".into(),
            path: "p".into(),
            data: vec![0xAA, 0xBB].into(),
        };
        let mut bodies = vec![canonical_write_all_request_body(&write_all).unwrap()];
        for mutate in [
            |r: &mut WriteAllRequest| r.disk = "d2".into(),
            |r: &mut WriteAllRequest| r.volume = "v2".into(),
            |r: &mut WriteAllRequest| r.path = "p2".into(),
            |r: &mut WriteAllRequest| r.data = vec![0xAA, 0xBC].into(),
        ] {
            let mut request = write_all.clone();
            mutate(&mut request);
            bodies.push(canonical_write_all_request_body(&request).unwrap());
        }
        assert_all_distinct(&bodies);

        let compare_and_update_file = CompareAndUpdateFileRequest {
            disk: "d".into(),
            volume: "v".into(),
            path: "p".into(),
            expected: Some(vec![0xAA, 0xBB].into()),
            replacement: Some(vec![0xCC, 0xDD].into()),
        };
        let mut bodies = vec![canonical_compare_and_update_file_request_body(&compare_and_update_file).unwrap()];
        for mutate in [
            |r: &mut CompareAndUpdateFileRequest| r.disk = "d2".into(),
            |r: &mut CompareAndUpdateFileRequest| r.volume = "v2".into(),
            |r: &mut CompareAndUpdateFileRequest| r.path = "p2".into(),
            |r: &mut CompareAndUpdateFileRequest| r.expected = None,
            |r: &mut CompareAndUpdateFileRequest| r.expected = Some(Vec::new().into()),
            |r: &mut CompareAndUpdateFileRequest| r.expected = Some(vec![0xAA, 0xBC].into()),
            |r: &mut CompareAndUpdateFileRequest| r.replacement = None,
            |r: &mut CompareAndUpdateFileRequest| r.replacement = Some(Vec::new().into()),
            |r: &mut CompareAndUpdateFileRequest| r.replacement = Some(vec![0xCC, 0xDE].into()),
        ] {
            let mut request = compare_and_update_file.clone();
            mutate(&mut request);
            bodies.push(canonical_compare_and_update_file_request_body(&request).unwrap());
        }
        assert_all_distinct(&bodies);

        let delete = DeleteRequest {
            bucket_incarnation_id: Default::default(),
            disk: "d".into(),
            volume: "v".into(),
            path: "p".into(),
            options: "{\"o\":1}".into(),
            scanner_publication_lease_token: Vec::new().into(),
        };
        let mut bodies = vec![canonical_delete_request_body(&delete).unwrap()];
        for mutate in [
            |r: &mut DeleteRequest| r.disk = "d2".into(),
            |r: &mut DeleteRequest| r.volume = "v2".into(),
            |r: &mut DeleteRequest| r.path = "p2".into(),
            |r: &mut DeleteRequest| r.options = "{\"recursive\":true}".into(),
            |r: &mut DeleteRequest| r.bucket_incarnation_id = vec![1; 16].into(),
            |r: &mut DeleteRequest| r.scanner_publication_lease_token = vec![0x01; 16].into(),
        ] {
            let mut request = delete.clone();
            mutate(&mut request);
            bodies.push(canonical_delete_request_body(&request).unwrap());
        }
        assert_all_distinct(&bodies);

        let delete_paths = DeletePathsRequest {
            disk: "d".into(),
            volume: "v".into(),
            paths: vec!["a".into(), "b".into()],
        };
        let mut bodies = vec![canonical_delete_paths_request_body(&delete_paths).unwrap()];
        for mutate in [
            |r: &mut DeletePathsRequest| r.disk = "d2".into(),
            |r: &mut DeletePathsRequest| r.volume = "v2".into(),
            |r: &mut DeletePathsRequest| r.paths = vec!["a".into(), "c".into()],
            |r: &mut DeletePathsRequest| r.paths = vec!["ab".into()],
        ] {
            let mut request = delete_paths.clone();
            mutate(&mut request);
            bodies.push(canonical_delete_paths_request_body(&request).unwrap());
        }
        assert_all_distinct(&bodies);

        let rename_file = RenameFileRequest {
            durable: false,
            disk: "d".into(),
            src_volume: "sv".into(),
            src_path: "sp".into(),
            dst_volume: "dv".into(),
            dst_path: "dp".into(),
        };
        let mut bodies = vec![canonical_rename_file_request_body(&rename_file).unwrap()];
        for mutate in [
            |r: &mut RenameFileRequest| r.durable = true,
            |r: &mut RenameFileRequest| r.disk = "d2".into(),
            |r: &mut RenameFileRequest| r.src_volume = "sv2".into(),
            |r: &mut RenameFileRequest| r.src_path = "sp2".into(),
            |r: &mut RenameFileRequest| r.dst_volume = "dv2".into(),
            |r: &mut RenameFileRequest| r.dst_path = "dp2".into(),
        ] {
            let mut request = rename_file.clone();
            mutate(&mut request);
            bodies.push(canonical_rename_file_request_body(&request).unwrap());
        }
        assert_all_distinct(&bodies);

        let prepare_part = PreparePartTransactionRequest {
            disk: "d".into(),
            src_volume: "sv".into(),
            src_path: "sp".into(),
            dst_volume: "dv".into(),
            dst_path: "dp".into(),
            meta: vec![0x01].into(),
        };
        let mut bodies = vec![canonical_prepare_part_transaction_request_body(&prepare_part).unwrap()];
        for mutate in [
            |r: &mut PreparePartTransactionRequest| r.disk = "d2".into(),
            |r: &mut PreparePartTransactionRequest| r.src_volume = "sv2".into(),
            |r: &mut PreparePartTransactionRequest| r.src_path = "sp2".into(),
            |r: &mut PreparePartTransactionRequest| r.dst_volume = "dv2".into(),
            |r: &mut PreparePartTransactionRequest| r.dst_path = "dp2".into(),
            |r: &mut PreparePartTransactionRequest| r.meta = vec![0x02].into(),
        ] {
            let mut request = prepare_part.clone();
            mutate(&mut request);
            bodies.push(canonical_prepare_part_transaction_request_body(&request).unwrap());
        }
        assert_all_distinct(&bodies);

        let settle_part = SettlePartTransactionRequest {
            disk: "d".into(),
            volume: "v".into(),
            path: "p".into(),
            rollback: false,
        };
        let mut bodies = vec![canonical_settle_part_transaction_request_body(&settle_part).unwrap()];
        for mutate in [
            |r: &mut SettlePartTransactionRequest| r.disk = "d2".into(),
            |r: &mut SettlePartTransactionRequest| r.volume = "v2".into(),
            |r: &mut SettlePartTransactionRequest| r.path = "p2".into(),
            |r: &mut SettlePartTransactionRequest| r.rollback = true,
        ] {
            let mut request = settle_part.clone();
            mutate(&mut request);
            bodies.push(canonical_settle_part_transaction_request_body(&request).unwrap());
        }
        assert_all_distinct(&bodies);

        let rename_part = RenamePartRequest {
            disk: "d".into(),
            src_volume: "sv".into(),
            src_path: "sp".into(),
            dst_volume: "dv".into(),
            dst_path: "dp".into(),
            meta: vec![0x01].into(),
        };
        let mut bodies = vec![canonical_rename_part_request_body(&rename_part).unwrap()];
        for mutate in [
            |r: &mut RenamePartRequest| r.disk = "d2".into(),
            |r: &mut RenamePartRequest| r.src_volume = "sv2".into(),
            |r: &mut RenamePartRequest| r.src_path = "sp2".into(),
            |r: &mut RenamePartRequest| r.dst_volume = "dv2".into(),
            |r: &mut RenamePartRequest| r.dst_path = "dp2".into(),
            |r: &mut RenamePartRequest| r.meta = vec![0x02].into(),
        ] {
            let mut request = rename_part.clone();
            mutate(&mut request);
            bodies.push(canonical_rename_part_request_body(&request).unwrap());
        }
        assert_all_distinct(&bodies);
    }

    #[test]
    fn volume_mutation_canonical_bodies_bind_their_fields() {
        let delete_volume = DeleteVolumeRequest {
            disk: "http://node-a:9000/data/rustfs0".into(),
            volume: "bucket".into(),
            force: false,
        };
        // The force flag must be part of the signed body: false → true is a recursive wipe.
        let mut recursive = delete_volume.clone();
        recursive.force = true;
        assert_ne!(
            canonical_delete_volume_request_body(&delete_volume).unwrap(),
            canonical_delete_volume_request_body(&recursive).unwrap(),
        );
        let mut retargeted = delete_volume.clone();
        retargeted.volume = "victim".into();
        assert_ne!(
            canonical_delete_volume_request_body(&delete_volume).unwrap(),
            canonical_delete_volume_request_body(&retargeted).unwrap(),
        );

        let make_volume = MakeVolumeRequest {
            disk: "d".into(),
            volume: "v".into(),
        };
        let mut tampered = make_volume.clone();
        tampered.volume = "v2".into();
        assert_ne!(
            canonical_make_volume_request_body(&make_volume).unwrap(),
            canonical_make_volume_request_body(&tampered).unwrap(),
        );

        let make_volumes = MakeVolumesRequest {
            disk: "d".into(),
            volumes: vec!["a".into(), "b".into()],
        };
        let mut merged = make_volumes.clone();
        merged.volumes = vec!["ab".into()];
        assert_ne!(
            canonical_make_volumes_request_body(&make_volumes).unwrap(),
            canonical_make_volumes_request_body(&merged).unwrap(),
        );
    }

    #[test]
    fn snapshot_lease_canonical_bodies_bind_every_field() {
        let acquire = SnapshotLeaseRequest {
            disk: "d".into(),
            volume: "v".into(),
            path: "p".into(),
            ttl_ms: 60_000,
        };
        let mut acquire_bodies = vec![canonical_snapshot_lease_request_body(&acquire).unwrap()];
        for mutate in [
            |r: &mut SnapshotLeaseRequest| r.disk = "d2".into(),
            |r: &mut SnapshotLeaseRequest| r.volume = "v2".into(),
            |r: &mut SnapshotLeaseRequest| r.path = "p2".into(),
            |r: &mut SnapshotLeaseRequest| r.ttl_ms = 60_001,
        ] {
            let mut request = acquire.clone();
            mutate(&mut request);
            acquire_bodies.push(canonical_snapshot_lease_request_body(&request).unwrap());
        }
        assert_all_distinct(&acquire_bodies);

        let renew = SnapshotLeaseRenewRequest {
            disk: "d".into(),
            volume: "v".into(),
            path: "p".into(),
            token: vec![1; 16].into(),
            ttl_ms: 60_000,
        };
        let mut changed_token = renew.clone();
        changed_token.token = vec![2; 16].into();
        let mut changed_ttl = renew.clone();
        changed_ttl.ttl_ms += 1;
        assert_all_distinct(&[
            canonical_snapshot_lease_renew_request_body(&renew).unwrap(),
            canonical_snapshot_lease_renew_request_body(&changed_token).unwrap(),
            canonical_snapshot_lease_renew_request_body(&changed_ttl).unwrap(),
        ]);

        let release = SnapshotLeaseReleaseRequest {
            disk: "d".into(),
            volume: "v".into(),
            path: "p".into(),
            token: vec![1; 16].into(),
        };
        let mut changed_release = release.clone();
        changed_release.token = vec![2; 16].into();
        assert_ne!(
            canonical_snapshot_lease_release_request_body(&release).unwrap(),
            canonical_snapshot_lease_release_request_body(&changed_release).unwrap()
        );
    }

    #[test]
    fn durable_rename_extension_preserves_old_wire_defaults_and_signatures() {
        use crate::proto_gen::node_service::RenameFileResponse;
        use prost::Message;
        // Release wire messages omitted request tag 6 and response tag 3.
        let mut request =
            RenameFileRequest::decode(b"\x0a\x01d\x12\x01s\x1a\x01p\x22\x01v\x2a\x01q".as_slice()).expect("release request");
        assert!(!request.durable);
        let old_body = b"rustfs-rename-file-request-v1\0\0\0\0\0\0\0\0\x01d\0\0\0\0\0\0\0\x01s\0\0\0\0\0\0\0\x01p\0\0\0\0\0\0\0\x01v\0\0\0\0\0\0\0\x01q";
        assert_eq!(canonical_rename_file_request_body(&request).expect("body"), old_body);
        request.durable = true;
        assert_ne!(canonical_rename_file_request_body(&request).expect("durable body"), old_body);
        let old_success = RenameFileResponse::decode(b"\x08\x01".as_slice()).expect("release response");
        assert!(old_success.success);
        assert!(!old_success.durability_applied, "old success cannot certify durable publication");
    }

    #[test]
    fn disk_mutation_canonical_domains_are_distinct_per_message() {
        // The same field values must never authenticate one RPC's request as another's.
        let rename_file = RenameFileRequest {
            durable: false,
            disk: "d".into(),
            src_volume: "sv".into(),
            src_path: "sp".into(),
            dst_volume: "dv".into(),
            dst_path: "dp".into(),
        };
        let rename_part = RenamePartRequest {
            disk: "d".into(),
            src_volume: "sv".into(),
            src_path: "sp".into(),
            dst_volume: "dv".into(),
            dst_path: "dp".into(),
            meta: Vec::new().into(),
        };
        assert_ne!(
            canonical_rename_file_request_body(&rename_file).unwrap(),
            canonical_rename_part_request_body(&rename_part).unwrap(),
        );
    }
}

#[cfg(test)]
mod non_disk_mutation_canonical_tests {
    use super::*;
    use proto_gen::node_service::*;
    use std::collections::HashMap;

    macro_rules! assert_fields_bound {
        ($request:ty, {$($field:ident: $value:expr),+ $(,)?}) => {{
            let baseline = <$request>::default();
            let expected = baseline.canonical_body().expect("baseline canonical body should encode");
            $(
                let mut variant = baseline.clone();
                variant.$field = $value;
                assert_ne!(
                    expected,
                    variant.canonical_body().expect("variant canonical body should encode"),
                    concat!(stringify!($request), " omitted field ", stringify!($field)),
                );
            )+
        }};
    }

    fn signal_request(signal: Option<&str>, sub_system: Option<&str>, dry_run: Option<&str>) -> SignalServiceRequest {
        let mut value = HashMap::new();
        if let Some(signal) = signal {
            value.insert(PEER_RESTSIGNAL.to_string(), signal.to_string());
        }
        if let Some(sub_system) = sub_system {
            value.insert(PEER_RESTSUB_SYS.to_string(), sub_system.to_string());
        }
        if let Some(dry_run) = dry_run {
            value.insert(PEER_RESTDRY_RUN.to_string(), dry_run.to_string());
        }
        SignalServiceRequest {
            vars: Some(Mss { value }),
        }
    }

    #[test]
    fn kms_reload_signal_binds_each_optional_field_without_changing_other_subsystems() {
        let request = |subsystem: &str, challenge: Option<&str>, proof: Option<&str>| {
            let mut request = signal_request(Some("2"), Some(subsystem), Some("false"));
            let vars = &mut request.vars.as_mut().expect("signal variables").value;
            for (key, value) in [("kms-reload-challenge", challenge), ("kms-reload-proof", proof)] {
                if let Some(value) = value {
                    vars.insert(key.to_owned(), value.to_owned());
                }
            }
            request.canonical_body().expect("small signal body")
        };
        let original = request("kms_reload_v5", Some("challenge"), Some("proof"));
        for (challenge, proof) in [
            (None, Some("proof")),
            (Some("challenge"), None),
            (Some("different"), Some("proof")),
            (Some("challenge"), Some("different")),
        ] {
            assert_ne!(original, request("kms_reload_v5", challenge, proof));
        }
        for other in ["kms", "scanner"] {
            assert_eq!(request(other, None, None), request(other, Some("challenge"), Some("proof")));
        }
    }

    #[test]
    fn signal_service_canonical_body_is_versioned_and_binds_every_semantic_field() {
        let request = signal_request(Some("2"), Some("scanner"), Some("false"));
        let baseline = request.canonical_body().expect("small signal request should encode");
        assert!(baseline.starts_with(b"rustfs-signal-service-request-v1\0"));

        for variant in [
            signal_request(Some("1"), Some("scanner"), Some("false")),
            signal_request(Some("2"), Some("heal"), Some("false")),
            signal_request(Some("2"), Some("scanner"), Some("true")),
            signal_request(None, Some("scanner"), Some("false")),
            signal_request(Some("2"), None, Some("false")),
            signal_request(Some("2"), Some("scanner"), None),
        ] {
            assert_ne!(baseline, variant.canonical_body().expect("small signal request should encode"));
        }

        let mut ignored_field = request;
        ignored_field
            .vars
            .as_mut()
            .expect("signal vars should exist")
            .value
            .insert("future-field".to_string(), "ignored".to_string());
        assert_eq!(
            baseline,
            ignored_field
                .canonical_body()
                .expect("unknown signal field should not affect the semantic body"),
        );
    }

    #[test]
    fn signal_service_canonical_body_distinguishes_missing_and_empty_fields() {
        assert_ne!(
            signal_request(None, Some("scanner"), Some("false"))
                .canonical_body()
                .expect("missing signal should encode"),
            signal_request(Some(""), Some("scanner"), Some("false"))
                .canonical_body()
                .expect("empty signal should encode"),
        );
    }

    #[test]
    fn bucket_and_lock_canonical_bodies_bind_every_semantic_field() {
        assert_fields_bound!(HealBucketRequest, { bucket: "bucket".into(), options: "opts".into(), bucket_incarnation_id: vec![1; 16].into() });
        assert_fields_bound!(MakeBucketRequest, { name: "bucket".into(), options: "opts".into() });
        assert_fields_bound!(DeleteBucketRequest, { bucket: "bucket".into(), options: "opts".into() });
        assert_fields_bound!(EngineCallRequest, {
            bucket: "bucket".into(),
            bucket_incarnation_id: vec![1; 16].into(),
            engine: "kv-cache".into(),
            operation: "batch-read".into(),
            body: vec![2; 8].into()
        });
        assert_fields_bound!(GenerallyLockRequest, { args: "lock".into() });
        assert_fields_bound!(BatchGenerallyLockRequest, { args: vec!["first".into(), "second".into()] });

        let first = BatchGenerallyLockRequest {
            args: vec!["first".into(), "second".into()],
        };
        let reversed = BatchGenerallyLockRequest {
            args: vec!["second".into(), "first".into()],
        };
        assert_ne!(first.canonical_body().unwrap(), reversed.canonical_body().unwrap());
    }

    #[test]
    fn metadata_and_iam_canonical_bodies_bind_every_semantic_field() {
        assert_fields_bound!(LoadBucketMetadataRequest, {
            bucket: "bucket".into(),
            scanner_maintenance_change: true,
        });
        assert_fields_bound!(DeleteBucketMetadataRequest, { bucket: "bucket".into() });
        assert_fields_bound!(DeletePolicyRequest, { policy_name: "policy".into() });
        assert_fields_bound!(LoadPolicyRequest, { policy_name: "policy".into() });
        assert_fields_bound!(LoadPolicyMappingRequest, {
            user_or_group: "user".into(),
            user_type: 1,
            is_group: true,
        });
        assert_fields_bound!(DeleteUserRequest, { access_key: "user".into() });
        assert_fields_bound!(DeleteServiceAccountRequest, { access_key: "service".into() });
        assert_fields_bound!(LoadUserRequest, { access_key: "user".into(), temp: true });
        assert_fields_bound!(LoadServiceAccountRequest, { access_key: "service".into() });
        assert_fields_bound!(LoadGroupRequest, { group: "group".into() });
    }

    #[test]
    fn control_plane_canonical_bodies_bind_every_semantic_field() {
        assert_fields_bound!(StopRebalanceRequest, { expected_rebalance_id: "rebalance".into() });
        assert_fields_bound!(LoadRebalanceMetaRequest, { start_rebalance: true });
        assert_fields_bound!(StartDecommissionRequest, { pool_indices: vec![1, 2] });
        assert_fields_bound!(CancelDecommissionRequest, { pool_index: 1 });
        assert_fields_bound!(ClearDecommissionRequest, { pool_index: 1 });

        let first = StartDecommissionRequest {
            pool_indices: vec![1, 2],
        };
        let reversed = StartDecommissionRequest {
            pool_indices: vec![2, 1],
        };
        assert_ne!(first.canonical_body().unwrap(), reversed.canonical_body().unwrap());

        let empty_domains = [
            ReloadSiteReplicationConfigRequest::default().canonical_body().unwrap(),
            ReloadPoolMetaRequest::default().canonical_body().unwrap(),
            LoadTransitionTierConfigRequest::default().canonical_body().unwrap(),
        ];
        assert!(empty_domains.iter().all(|body| !body.is_empty()));
        assert_ne!(empty_domains[0], empty_domains[1]);
        assert_ne!(empty_domains[0], empty_domains[2]);
        assert_ne!(empty_domains[1], empty_domains[2]);
    }
}

#[cfg(test)]
mod scanner_activity_tests {
    use super::{
        canonical_scanner_activity_request_body, canonical_scanner_activity_response_body,
        canonical_scanner_activity_v4_response_body, canonical_scanner_activity_v7_response_body,
        canonical_scanner_activity_v8_response_body, canonical_scanner_dirty_usage_snapshot_request_body,
        canonical_scanner_dirty_usage_snapshot_response_body, canonical_scanner_publication_lease_release_request_body,
        canonical_scanner_publication_lease_request_body, canonical_scanner_publication_lease_response_body,
        proto_gen::node_service::{
            ScannerActivityRequest, ScannerActivityResponse, ScannerDirtyUsageBucket, ScannerDirtyUsageSnapshotRequest,
            ScannerDirtyUsageSnapshotResponse, ScannerPublicationLeaseRequest, ScannerPublicationLeaseResponse,
        },
    };

    #[test]
    fn canonical_scanner_dirty_usage_snapshot_request_binds_every_field() {
        let request = ScannerDirtyUsageSnapshotRequest {
            challenge: vec![1; 16].into(),
            protocol_version: 1,
        };
        let baseline = canonical_scanner_dirty_usage_snapshot_request_body(&request)
            .expect("scanner dirty usage snapshot request should encode");

        for variant in [
            ScannerDirtyUsageSnapshotRequest {
                challenge: vec![2; 16].into(),
                ..request.clone()
            },
            ScannerDirtyUsageSnapshotRequest {
                protocol_version: 2,
                ..request
            },
        ] {
            assert_ne!(
                baseline,
                canonical_scanner_dirty_usage_snapshot_request_body(&variant)
                    .expect("scanner dirty usage snapshot request variant should encode")
            );
        }
    }

    #[test]
    fn canonical_scanner_dirty_usage_snapshot_response_binds_every_field() {
        let response = ScannerDirtyUsageSnapshotResponse {
            instance_id: "0123456789abcdef0123456789abcdef".to_string(),
            generation: 7,
            pending_bucket_count: 2,
            protocol_version: 1,
            complete: true,
            buckets: vec![
                ScannerDirtyUsageBucket {
                    bucket: "archive".to_string(),
                    generation: 3,
                    bucket_incarnation: vec![1; 16].into(),
                },
                ScannerDirtyUsageBucket {
                    bucket: "photos".to_string(),
                    generation: 7,
                    bucket_incarnation: vec![2; 16].into(),
                },
            ],
            response_proof: vec![9; 32].into(),
            owner_id: "11111111-1111-1111-1111-111111111111".to_string(),
        };
        let baseline = canonical_scanner_dirty_usage_snapshot_response_body(&[1; 16], &response)
            .expect("scanner dirty usage snapshot response should encode");
        let mut variants = Vec::new();
        let mut instance = response.clone();
        instance.instance_id = "fedcba9876543210fedcba9876543210".to_string();
        variants.push(instance);
        let mut generation = response.clone();
        generation.generation = 8;
        variants.push(generation);
        let mut count = response.clone();
        count.pending_bucket_count = 3;
        variants.push(count);
        let mut protocol = response.clone();
        protocol.protocol_version = 2;
        variants.push(protocol);
        let mut owner = response.clone();
        owner.owner_id = "22222222-2222-2222-2222-222222222222".to_string();
        variants.push(owner);
        let mut complete = response.clone();
        complete.complete = false;
        variants.push(complete);
        let mut bucket_name = response.clone();
        bucket_name.buckets[0].bucket = "backups".to_string();
        variants.push(bucket_name);
        let mut bucket_generation = response.clone();
        bucket_generation.buckets[0].generation = 4;
        variants.push(bucket_generation);
        let mut bucket_incarnation = response.clone();
        bucket_incarnation.buckets[0].bucket_incarnation = vec![3; 16].into();
        variants.push(bucket_incarnation);
        let mut bucket_order = response.clone();
        bucket_order.buckets.reverse();
        variants.push(bucket_order);

        for variant in variants {
            assert_ne!(
                baseline,
                canonical_scanner_dirty_usage_snapshot_response_body(&[1; 16], &variant)
                    .expect("scanner dirty usage snapshot response variant should encode")
            );
        }
        assert_ne!(
            baseline,
            canonical_scanner_dirty_usage_snapshot_response_body(&[2; 16], &response)
                .expect("scanner dirty usage snapshot response challenge variant should encode")
        );

        let mut proof_only = response;
        proof_only.response_proof = vec![8; 32].into();
        assert_eq!(
            baseline,
            canonical_scanner_dirty_usage_snapshot_response_body(&[1; 16], &proof_only)
                .expect("response proof must not authenticate itself")
        );
    }

    #[test]
    fn canonical_scanner_activity_request_binds_every_field() {
        let request = ScannerActivityRequest {
            challenge: vec![1; 16].into(),
            protocol_version: 5,
            acknowledge_instance_id: "0123456789abcdef0123456789abcdef".to_string(),
            acknowledge_dirty_usage_generation: 11,
        };
        let baseline = canonical_scanner_activity_request_body(&request).expect("scanner activity request should encode");

        let variants = [
            ScannerActivityRequest {
                challenge: vec![2; 16].into(),
                ..request.clone()
            },
            ScannerActivityRequest {
                protocol_version: 4,
                ..request.clone()
            },
            ScannerActivityRequest {
                acknowledge_instance_id: "1123456789abcdef0123456789abcdef".to_string(),
                ..request.clone()
            },
            ScannerActivityRequest {
                acknowledge_dirty_usage_generation: 12,
                ..request
            },
        ];
        for variant in variants {
            assert_ne!(
                baseline,
                canonical_scanner_activity_request_body(&variant).expect("scanner activity request variant should encode")
            );
        }
    }

    #[test]
    fn canonical_scanner_activity_response_binds_challenge_and_every_status_field() {
        let response = ScannerActivityResponse {
            checkpoint_instance_id: None,
            instance_id: "0123456789abcdef0123456789abcdef".to_string(),
            namespace_generation: 7,
            maintenance_generation: 3,
            protocol_version: 4,
            topology_digest: vec![9; 32].into(),
            data_movement_active: true,
            response_proof: Vec::new().into(),
            dirty_usage_generation: 11,
            dirty_usage_pending: true,
            movement_generation: Some(19),
            publication_blocked: Some(false),
        };
        let baseline =
            canonical_scanner_activity_response_body(&[1; 16], &response).expect("scanner activity response should encode");

        let variants = [
            ScannerActivityResponse {
                instance_id: "1123456789abcdef0123456789abcdef".to_string(),
                ..response.clone()
            },
            ScannerActivityResponse {
                namespace_generation: 8,
                ..response.clone()
            },
            ScannerActivityResponse {
                maintenance_generation: 4,
                ..response.clone()
            },
            ScannerActivityResponse {
                protocol_version: 5,
                ..response.clone()
            },
            ScannerActivityResponse {
                topology_digest: vec![8; 32].into(),
                ..response.clone()
            },
            ScannerActivityResponse {
                data_movement_active: false,
                ..response.clone()
            },
            ScannerActivityResponse {
                dirty_usage_generation: 12,
                ..response.clone()
            },
            ScannerActivityResponse {
                dirty_usage_pending: false,
                ..response.clone()
            },
        ];
        for variant in variants {
            assert_ne!(
                baseline,
                canonical_scanner_activity_response_body(&[1; 16], &variant)
                    .expect("scanner activity response variant should encode")
            );
        }
        assert_ne!(
            baseline,
            canonical_scanner_activity_response_body(&[2; 16], &response)
                .expect("scanner activity response with a different challenge should encode")
        );

        let v7_baseline =
            canonical_scanner_activity_v7_response_body(&[1; 16], &response).expect("scanner activity v7 response should encode");
        for variant in [
            ScannerActivityResponse {
                movement_generation: Some(20),
                ..response.clone()
            },
            ScannerActivityResponse {
                publication_blocked: Some(true),
                ..response
            },
        ] {
            assert_ne!(
                v7_baseline,
                canonical_scanner_activity_v7_response_body(&[1; 16], &variant)
                    .expect("scanner activity v7 response variant should encode")
            );
        }
    }

    #[test]
    fn scanner_activity_v8_authenticates_checkpoint_continuity() {
        let response = ScannerActivityResponse {
            protocol_version: 8,
            instance_id: "1".repeat(32),
            checkpoint_instance_id: Some("2".repeat(32)),
            ..Default::default()
        };
        let baseline = canonical_scanner_activity_v8_response_body(&[1; 16], &response).expect("v8 body");
        for checkpoint_instance_id in [None, Some("3".repeat(32))] {
            let changed = ScannerActivityResponse {
                checkpoint_instance_id,
                ..response.clone()
            };
            assert_ne!(
                baseline,
                canonical_scanner_activity_v8_response_body(&[1; 16], &changed).expect("changed body")
            );
            assert_eq!(
                canonical_scanner_activity_v7_response_body(&[1; 16], &response).expect("v7 body"),
                canonical_scanner_activity_v7_response_body(&[1; 16], &changed).expect("v7 compatibility"),
                "v7 does not authenticate continuity and its decoder must reject this field"
            );
        }
    }

    #[test]
    fn scanner_activity_v4_response_canonicalization_ignores_v5_fields() {
        let response = ScannerActivityResponse {
            checkpoint_instance_id: None,
            instance_id: "0123456789abcdef0123456789abcdef".to_string(),
            namespace_generation: 7,
            maintenance_generation: 3,
            protocol_version: 4,
            topology_digest: vec![9; 32].into(),
            data_movement_active: true,
            response_proof: Vec::new().into(),
            dirty_usage_generation: 0,
            dirty_usage_pending: false,
            movement_generation: None,
            publication_blocked: None,
        };
        let baseline =
            canonical_scanner_activity_v4_response_body(&[1; 16], &response).expect("scanner activity v4 response should encode");
        let expected = [
            b"rustfs-scanner-activity-response-v1\0".as_slice(),
            16u64.to_be_bytes().as_slice(),
            [1u8; 16].as_slice(),
            32u64.to_be_bytes().as_slice(),
            b"0123456789abcdef0123456789abcdef".as_slice(),
            7u64.to_be_bytes().as_slice(),
            3u64.to_be_bytes().as_slice(),
            4u32.to_be_bytes().as_slice(),
            32u64.to_be_bytes().as_slice(),
            [9u8; 32].as_slice(),
            [1u8].as_slice(),
        ]
        .concat();
        assert_eq!(
            baseline, expected,
            "protocol v4 response bytes must remain stable during rolling upgrades"
        );
        let extended = ScannerActivityResponse {
            dirty_usage_generation: 11,
            dirty_usage_pending: true,
            ..response
        };

        assert_eq!(
            baseline,
            canonical_scanner_activity_v4_response_body(&[1; 16], &extended)
                .expect("scanner activity v4 response should ignore v5 fields")
        );
    }

    #[test]
    fn scanner_publication_lease_canonical_bodies_bind_session_owner_and_generation() {
        let request = ScannerPublicationLeaseRequest {
            challenge: vec![1; 16].into(),
            expected_movement_generation: 7,
            ttl_ms: 60_000,
            expected_session_id: "session-a".to_string(),
            token: Vec::new().into(),
            observational_only: false,
        };
        let baseline = canonical_scanner_publication_lease_request_body(&request).unwrap();
        for variant in [
            ScannerPublicationLeaseRequest {
                expected_movement_generation: 8,
                ..request.clone()
            },
            ScannerPublicationLeaseRequest {
                expected_session_id: "session-b".to_string(),
                ..request.clone()
            },
            ScannerPublicationLeaseRequest {
                ttl_ms: 30_000,
                ..request.clone()
            },
            ScannerPublicationLeaseRequest {
                token: vec![3; 16].into(),
                ..request.clone()
            },
            ScannerPublicationLeaseRequest {
                observational_only: true,
                ..request
            },
        ] {
            assert_ne!(baseline, canonical_scanner_publication_lease_request_body(&variant).unwrap());
        }

        let release_a = crate::proto_gen::node_service::ScannerPublicationLeaseReleaseRequest {
            challenge: vec![2; 16].into(),
            token: vec![3; 16].into(),
            owner_id: "owner-a".to_string(),
            session_id: "session-a".to_string(),
        };
        let release_b = crate::proto_gen::node_service::ScannerPublicationLeaseReleaseRequest {
            owner_id: "owner-b".to_string(),
            ..release_a.clone()
        };
        assert_ne!(
            canonical_scanner_publication_lease_release_request_body(&release_a).unwrap(),
            canonical_scanner_publication_lease_release_request_body(&release_b).unwrap()
        );

        let response = ScannerPublicationLeaseResponse {
            success: true,
            token: vec![4; 16].into(),
            movement_generation: 7,
            lease_ttl_ms: 60_000,
            error: None,
            response_proof: Vec::new().into(),
            owner_id: "owner-a".to_string(),
            session_id: "session-a".to_string(),
            observational_only: false,
        };
        let response_changed = ScannerPublicationLeaseResponse {
            owner_id: "owner-b".to_string(),
            ..response.clone()
        };
        assert_ne!(
            canonical_scanner_publication_lease_response_body(&[1; 16], &response).unwrap(),
            canonical_scanner_publication_lease_response_body(&[1; 16], &response_changed).unwrap()
        );
        let observational_response = ScannerPublicationLeaseResponse {
            observational_only: true,
            ..response.clone()
        };
        assert_ne!(
            canonical_scanner_publication_lease_response_body(&[1; 16], &response).unwrap(),
            canonical_scanner_publication_lease_response_body(&[1; 16], &observational_response).unwrap()
        );
    }
}

#[cfg(test)]
mod mrf_lifecycle_canonical_tests {
    use super::{CanonicalMutationBody as _, canonical_mrf_lifecycle_response_body};
    use crate::proto_gen::node_service::{MrfLifecycleRequest, MrfLifecycleResponse};

    fn request() -> MrfLifecycleRequest {
        MrfLifecycleRequest {
            protocol_version: 1,
            topology_fingerprint: "ab".into(),
            node_id: "c".into(),
            command: b"de".to_vec().into(),
            challenge: b"f".to_vec().into(),
        }
    }

    fn changed_requests(baseline: &MrfLifecycleRequest) -> Vec<MrfLifecycleRequest> {
        [
            |r: &mut MrfLifecycleRequest| r.protocol_version += 1,
            |r: &mut MrfLifecycleRequest| r.topology_fingerprint = "ac".into(),
            |r: &mut MrfLifecycleRequest| r.node_id = "d".into(),
            |r: &mut MrfLifecycleRequest| r.command = b"df".to_vec().into(),
            |r: &mut MrfLifecycleRequest| r.challenge = b"g".to_vec().into(),
        ]
        .into_iter()
        .map(|change| {
            let mut request = baseline.clone();
            change(&mut request);
            request
        })
        .collect()
    }

    #[test]
    fn mrf_lifecycle_request_canonical_body_binds_every_field_and_wire_layout() {
        let request = request();
        let actual = request.canonical_body().expect("MRF request canonical body");
        let mut expected = b"rustfs-mrf-lifecycle-request-v1\0".to_vec();
        expected.extend_from_slice(&1_u32.to_be_bytes());
        for field in [b"ab".as_slice(), b"c", b"de", b"f"] {
            expected.extend_from_slice(&u64::try_from(field.len()).expect("fixture length").to_be_bytes());
            expected.extend_from_slice(field);
        }
        assert_eq!(actual, expected);
        for changed in changed_requests(&request) {
            assert_ne!(actual, changed.canonical_body().expect("changed MRF request"));
        }
    }

    #[test]
    fn mrf_lifecycle_request_canonical_body_separates_adjacent_field_boundaries() {
        let baseline = request();
        let baseline_body = baseline.canonical_body().expect("MRF request canonical body");
        let changes = [
            MrfLifecycleRequest {
                topology_fingerprint: "a".into(),
                node_id: "bc".into(),
                ..baseline.clone()
            },
            MrfLifecycleRequest {
                node_id: "cd".into(),
                command: b"e".to_vec().into(),
                ..baseline.clone()
            },
            MrfLifecycleRequest {
                command: b"d".to_vec().into(),
                challenge: b"ef".to_vec().into(),
                ..baseline
            },
        ];
        for changed in changes {
            assert_ne!(baseline_body, changed.canonical_body().expect("shifted MRF fields"));
        }
    }

    #[test]
    fn mrf_lifecycle_response_canonical_body_binds_request_and_response_fields() {
        let request = request();
        let response = MrfLifecycleResponse {
            protocol_version: 1,
            result: b"result".to_vec().into(),
            response_proof: b"proof".to_vec().into(),
        };
        let actual = canonical_mrf_lifecycle_response_body(&request, &response).expect("MRF response canonical body");
        let request_body = request.canonical_body().expect("MRF request canonical body");
        let mut expected = b"rustfs-mrf-lifecycle-response-v1\0".to_vec();
        expected.extend_from_slice(&u64::try_from(request_body.len()).expect("fixture length").to_be_bytes());
        expected.extend_from_slice(&request_body);
        expected.extend_from_slice(&1_u32.to_be_bytes());
        expected.extend_from_slice(&6_u64.to_be_bytes());
        expected.extend_from_slice(b"result");
        assert_eq!(actual, expected);
        assert_ne!(actual, request_body, "request and response domains must differ");
        for changed in changed_requests(&request) {
            assert_ne!(
                actual,
                canonical_mrf_lifecycle_response_body(&changed, &response).expect("changed response context")
            );
        }
        for change in [
            |r: &mut MrfLifecycleResponse| r.protocol_version += 1,
            |r: &mut MrfLifecycleResponse| r.result = b"changed".to_vec().into(),
        ] {
            let mut changed = response.clone();
            change(&mut changed);
            assert_ne!(
                actual,
                canonical_mrf_lifecycle_response_body(&request, &changed).expect("changed response")
            );
        }
        let mut changed_proof = response;
        changed_proof.response_proof = b"other-proof".to_vec().into();
        assert_eq!(
            actual,
            canonical_mrf_lifecycle_response_body(&request, &changed_proof).expect("proof excluded from its own input")
        );
    }
}

#[cfg(test)]
mod heal_control_tests {
    use super::{
        CROSS_POOL_FENCE_CAPABILITY_PROBE_PREFIX, HEAL_CONTROL_CAPABILITY_PROBE_PREFIX, HEAL_CONTROL_PROTOCOL_VERSION,
        ILM_RECOVERY_EXPORT_CAPABILITY_PROBE_PREFIX, REMOTE_VERSION_STATE_CAPABILITY_PROBE_PREFIX,
        RESTORE_COPYBACK_CAPABILITY_PROBE_PREFIX, TRANSITION_TRANSACTION_COMPACTION_CAPABILITY_PROBE_PREFIX,
        canonical_heal_control_capability_ack, canonical_heal_control_request_body, canonical_heal_control_response_body,
        decode_remote_version_state_capability, encode_cross_pool_fence_capability, encode_remote_version_state_capability,
        heal_control_capability_probe, heal_control_coordinator_epoch, heal_control_execution_timeout,
        heal_control_execution_timeout_for, ilm_recovery_export_capability_probe, internode_rpc_timeout,
        is_cross_pool_fence_capability_probe, is_heal_control_capability_probe, is_ilm_recovery_export_capability_probe,
        is_remote_version_state_capability_probe, is_restore_copyback_capability_probe,
        is_transition_transaction_compaction_capability_probe, normalize_internode_rpc_timeout,
        remote_version_state_capability_probe, restore_copyback_capability_probe,
        transition_transaction_compaction_capability_probe,
    };
    use crate::heal_control;
    use std::time::Duration;

    #[test]
    fn mrf_lifecycle_reader_capability_probe_is_distinct_and_strict() {
        let probe = super::mrf_lifecycle_reader_capability_probe(&[7; 16]);
        let mut expected = b"rustfs-mrf-lifecycle-reader-capability-v1\0".to_vec();
        expected.extend_from_slice(&[7; 16]);
        assert_eq!(probe, expected);
        assert!(super::is_mrf_lifecycle_reader_capability_probe(&probe));
        assert!(!is_heal_control_capability_probe(&probe));
        assert!(!is_cross_pool_fence_capability_probe(&probe));
        assert!(!is_remote_version_state_capability_probe(&probe));
        for length in 0..probe.len() {
            assert!(!super::is_mrf_lifecycle_reader_capability_probe(&probe[..length]));
        }
        let mut trailing = probe.clone();
        trailing.push(0);
        assert!(!super::is_mrf_lifecycle_reader_capability_probe(&trailing));
        let mut unknown = probe;
        unknown[0] ^= 1;
        assert!(!super::is_mrf_lifecycle_reader_capability_probe(&unknown));
        assert!(!super::is_mrf_lifecycle_reader_capability_probe(&heal_control_capability_probe(&[7; 16])));
    }

    #[test]
    fn mrf_lifecycle_reader_capability_carries_the_reported_format_and_identity() {
        let epoch = [9; 16];
        let result = super::encode_mrf_lifecycle_reader_capability(2, "node-a:9000", &epoch).expect("reader capability");
        assert_eq!(result[0], 2);
        assert_eq!(result.len(), 1 + 8 + "node-a:9000".len() + 16);
        let (member, decoded_epoch) = decode_remote_version_state_capability(&result[1..]).expect("capability identity");
        assert_eq!(member, "node-a:9000");
        assert_eq!(decoded_epoch, &epoch);
    }

    #[test]
    fn canonical_heal_control_body_binds_every_field_and_boundary() {
        let baseline = canonical_heal_control_request_body(1, "ab", b"c").expect("small request should encode");
        let mut golden = b"rustfs-heal-control-v3\0".to_vec();
        golden.extend_from_slice(&1_u32.to_be_bytes());
        golden.extend_from_slice(&2_u64.to_be_bytes());
        golden.extend_from_slice(b"ab");
        golden.extend_from_slice(&1_u64.to_be_bytes());
        golden.extend_from_slice(b"c");
        assert_eq!(baseline, golden);

        assert_ne!(
            baseline,
            canonical_heal_control_request_body(2, "ab", b"c").expect("small request should encode")
        );
        assert_ne!(
            baseline,
            canonical_heal_control_request_body(1, "ac", b"c").expect("small request should encode")
        );
        assert_ne!(
            baseline,
            canonical_heal_control_request_body(1, "ab", b"d").expect("small request should encode")
        );
        assert_ne!(
            canonical_heal_control_request_body(1, "ab", b"c").expect("small request should encode"),
            canonical_heal_control_request_body(1, "a", b"bc").expect("small request should encode")
        );
    }

    #[test]
    fn canonical_capability_ack_binds_version_and_topology() {
        assert_eq!(HEAL_CONTROL_PROTOCOL_VERSION, 3);
        assert!(HEAL_CONTROL_CAPABILITY_PROBE_PREFIX.starts_with(b"rustfs-heal-control-capability-v4"));
        let probe = heal_control_capability_probe(&[7; 16]);
        let ack = canonical_heal_control_capability_ack(1, "ab", &probe).expect("small acknowledgement should encode");
        let mut golden = b"rustfs-heal-control-capability-ack-v4\0".to_vec();
        golden.extend_from_slice(&1_u32.to_be_bytes());
        golden.extend_from_slice(&2_u64.to_be_bytes());
        golden.extend_from_slice(b"ab");
        golden.extend_from_slice(&u64::try_from(probe.len()).unwrap().to_be_bytes());
        golden.extend_from_slice(&probe);
        assert_eq!(ack, golden);
        assert_ne!(ack, canonical_heal_control_capability_ack(2, "ab", &probe).unwrap());
        assert_ne!(ack, canonical_heal_control_capability_ack(1, "ac", &probe).unwrap());
        assert_ne!(
            ack,
            canonical_heal_control_capability_ack(1, "ab", &heal_control_capability_probe(&[8; 16])).unwrap()
        );
        assert!(is_heal_control_capability_probe(&probe));
        assert!(!is_heal_control_capability_probe(HEAL_CONTROL_CAPABILITY_PROBE_PREFIX));
        let legacy_probe = [b"rustfs-heal-control-capability-v3\0".as_slice(), &[7; 16]].concat();
        assert!(!is_heal_control_capability_probe(&legacy_probe));
    }

    #[test]
    fn remote_version_state_capability_probe_requires_exact_nonce() {
        let probe = remote_version_state_capability_probe(&[7; 16]);
        assert!(is_remote_version_state_capability_probe(&probe));
        assert!(!is_remote_version_state_capability_probe(REMOTE_VERSION_STATE_CAPABILITY_PROBE_PREFIX));
    }

    #[test]
    fn restore_copyback_capability_probe_requires_exact_prefix_and_nonce() {
        let probe = restore_copyback_capability_probe(&[7; 16]);
        assert!(is_restore_copyback_capability_probe(&probe));
        assert!(!is_restore_copyback_capability_probe(RESTORE_COPYBACK_CAPABILITY_PROBE_PREFIX));
        let mut wrong_prefix = probe.clone();
        wrong_prefix[0] ^= 1;
        assert!(!is_restore_copyback_capability_probe(&wrong_prefix));
        let mut extra = probe;
        extra.push(0);
        assert!(!is_restore_copyback_capability_probe(&extra));
    }

    #[test]
    fn ilm_recovery_export_capability_probe_requires_exact_prefix_and_nonce() {
        let probe = ilm_recovery_export_capability_probe(&[7; 16]);
        assert!(is_ilm_recovery_export_capability_probe(&probe));
        assert!(!is_ilm_recovery_export_capability_probe(ILM_RECOVERY_EXPORT_CAPABILITY_PROBE_PREFIX));
        let mut wrong_prefix = probe.clone();
        wrong_prefix[0] ^= 1;
        assert!(!is_ilm_recovery_export_capability_probe(&wrong_prefix));
        let mut extra = probe;
        extra.push(0);
        assert!(!is_ilm_recovery_export_capability_probe(&extra));
    }

    #[test]
    fn hourly_lifecycle_capability_probe_requires_exact_prefix_and_nonce() {
        let probe = super::hourly_lifecycle_capability_probe(&[7; 16]);
        assert!(super::is_hourly_lifecycle_capability_probe(&probe));
        for length in 0..probe.len() {
            assert!(!super::is_hourly_lifecycle_capability_probe(&probe[..length]));
        }
        assert!(!super::is_hourly_lifecycle_capability_probe(&heal_control_capability_probe(&[7; 16])));
        let mut extra = probe;
        extra.push(0);
        assert!(!super::is_hourly_lifecycle_capability_probe(&extra));
    }

    #[test]
    fn transition_transaction_compaction_probe_requires_exact_prefix_and_nonce() {
        let probe = transition_transaction_compaction_capability_probe(&[7; 16]);
        assert!(is_transition_transaction_compaction_capability_probe(&probe));
        assert!(!is_transition_transaction_compaction_capability_probe(
            TRANSITION_TRANSACTION_COMPACTION_CAPABILITY_PROBE_PREFIX,
        ));
        let mut wrong_prefix = probe.clone();
        wrong_prefix[0] ^= 1;
        assert!(!is_transition_transaction_compaction_capability_probe(&wrong_prefix));
        let mut extra = probe;
        extra.push(0);
        assert!(!is_transition_transaction_compaction_capability_probe(&extra));
    }

    #[test]
    fn remote_version_state_capability_binds_member_and_process_epoch() {
        let encoded =
            encode_remote_version_state_capability("node-a:9000", &[7; 16]).expect("small capability response should encode");
        assert_eq!(
            decode_remote_version_state_capability(&encoded).expect("capability response should decode"),
            ("node-a:9000", &[7; 16])
        );
        assert!(decode_remote_version_state_capability(&encoded[..encoded.len() - 1]).is_err());

        let mut invalid_utf8 =
            encode_remote_version_state_capability("node-a", &[7; 16]).expect("small capability response should encode");
        invalid_utf8[8] = 0xff;
        assert!(decode_remote_version_state_capability(&invalid_utf8).is_err());
    }

    #[test]
    fn cross_pool_fence_capability_binds_version_member_and_epoch() {
        assert_eq!(CROSS_POOL_FENCE_CAPABILITY_PROBE_PREFIX, b"rustfs-cross-pool-fence-capability-v1\0");
        let mut probe = b"rustfs-cross-pool-fence-capability-v1\0".to_vec();
        probe.extend_from_slice(&[7; 16]);
        assert!(is_cross_pool_fence_capability_probe(&probe));
        assert!(!is_cross_pool_fence_capability_probe(CROSS_POOL_FENCE_CAPABILITY_PROBE_PREFIX));
        let mut wrong_prefix = probe.clone();
        wrong_prefix[0] ^= 1;
        assert!(!is_cross_pool_fence_capability_probe(&wrong_prefix));

        let encoded = encode_cross_pool_fence_capability(0x0102_0304, "node-a:9000", &[7; 16])
            .expect("small capability response should encode");
        let mut expected_response = vec![1, 2, 3, 4];
        expected_response.extend_from_slice(&11_u64.to_be_bytes());
        expected_response.extend_from_slice(b"node-a:9000");
        expected_response.extend_from_slice(&[7; 16]);
        assert_eq!(encoded, expected_response);
    }

    #[test]
    fn canonical_response_binds_request_and_result() {
        let baseline = canonical_heal_control_response_body(2, "abcdef", b"query", b"result").unwrap();
        assert_ne!(baseline, canonical_heal_control_response_body(1, "abcdef", b"query", b"result").unwrap());
        assert_ne!(baseline, canonical_heal_control_response_body(2, "bbcdef", b"query", b"result").unwrap());
        assert_ne!(baseline, canonical_heal_control_response_body(2, "abcdef", b"cancel", b"result").unwrap());
        assert_ne!(
            baseline,
            canonical_heal_control_response_body(2, "abcdef", b"query", b"tampered").unwrap()
        );
    }

    #[test]
    fn coordinator_epoch_is_stable_and_rejects_invalid_fingerprints() {
        assert_eq!(heal_control_coordinator_epoch("0123456789abcdefextra"), Ok(0x0123_4567_89ab_cdef));
        assert_eq!(
            heal_control_coordinator_epoch("0000000000000000"),
            Err("heal control topology epoch is zero")
        );
        assert_eq!(
            heal_control_coordinator_epoch("short"),
            Err("heal control topology fingerprint is too short")
        );
        assert_eq!(
            heal_control_coordinator_epoch("not-hex-value!!!!"),
            Err("heal control topology fingerprint is not hexadecimal")
        );
    }

    #[test]
    fn execution_budget_precedes_transport_timeout() {
        let execution = heal_control_execution_timeout();
        assert!(!execution.is_zero());
        assert!(execution < internode_rpc_timeout());
        assert!(execution <= std::time::Duration::from_millis(heal_control::MAX_LIFETIME_MS as u64));
    }

    #[test]
    fn execution_budget_is_nonzero_for_zero_transport_configuration() {
        let normalized_transport = Duration::from_secs(1);
        assert_eq!(normalize_internode_rpc_timeout(Duration::ZERO), normalized_transport);
        for configured_transport in [Duration::ZERO, normalized_transport] {
            let execution = heal_control_execution_timeout_for(configured_transport);
            assert!(execution > Duration::ZERO);
            assert!(execution < normalized_transport);
        }
    }
}

#[cfg(test)]
mod tier_mutation_rpc_tests {
    use super::{
        TIER_MUTATION_RPC_PREVIOUS_PROTOCOL_VERSION, TIER_MUTATION_RPC_PROTOCOL_VERSION, TierMutationRpcPhase,
        TierMutationRpcResponseProofInput, canonical_tier_mutation_rpc_body, canonical_tier_mutation_rpc_response_body,
    };
    use crate::proto_gen::node_service::{TierMutationFailureClass, TierMutationPeerState};
    use uuid::uuid;

    #[test]
    fn canonical_tier_mutation_body_binds_phase_id_and_payload() {
        let mutation_id = uuid!("12345678-1234-5678-9abc-def012345678");
        let payload = b"canonical-intent-record";
        let baseline = canonical_tier_mutation_rpc_body(
            TIER_MUTATION_RPC_PROTOCOL_VERSION,
            TierMutationRpcPhase::Prepare,
            mutation_id,
            payload,
        )
        .expect("small mutation body should encode");
        let mut golden = b"rustfs-tier-mutation-rpc-v1\0".to_vec();
        golden.extend_from_slice(&TIER_MUTATION_RPC_PROTOCOL_VERSION.to_be_bytes());
        golden.extend_from_slice(&7_u64.to_be_bytes());
        golden.extend_from_slice(b"prepare");
        golden.extend_from_slice(mutation_id.as_bytes());
        golden.extend_from_slice(&u64::try_from(payload.len()).expect("payload length should fit").to_be_bytes());
        golden.extend_from_slice(payload);
        assert_eq!(baseline, golden);

        assert_ne!(
            baseline,
            canonical_tier_mutation_rpc_body(
                TIER_MUTATION_RPC_PROTOCOL_VERSION + 1,
                TierMutationRpcPhase::Prepare,
                mutation_id,
                payload,
            )
            .expect("small mutation body should encode")
        );
        assert_ne!(
            baseline,
            canonical_tier_mutation_rpc_body(
                TIER_MUTATION_RPC_PROTOCOL_VERSION,
                TierMutationRpcPhase::Commit,
                mutation_id,
                payload,
            )
            .expect("small mutation body should encode")
        );
        assert_ne!(
            baseline,
            canonical_tier_mutation_rpc_body(
                TIER_MUTATION_RPC_PROTOCOL_VERSION,
                TierMutationRpcPhase::Prepare,
                uuid!("22345678-1234-5678-9abc-def012345678"),
                payload,
            )
            .expect("small mutation body should encode")
        );
        assert_ne!(
            baseline,
            canonical_tier_mutation_rpc_body(
                TIER_MUTATION_RPC_PROTOCOL_VERSION,
                TierMutationRpcPhase::Prepare,
                mutation_id,
                b"canonical-intent-record-tampered",
            )
            .expect("small mutation body should encode")
        );
    }

    #[test]
    fn tier_mutation_v3_request_and_response_golden_bytes_are_unchanged() {
        let mutation_id = uuid!("12345678-1234-5678-9abc-def012345678");
        let payload = b"canonical-intent-record";
        let request = canonical_tier_mutation_rpc_body(
            TIER_MUTATION_RPC_PREVIOUS_PROTOCOL_VERSION,
            TierMutationRpcPhase::Prepare,
            mutation_id,
            payload,
        )
        .expect("v3 request should encode");
        let mut request_golden = b"rustfs-tier-mutation-rpc-v1\0".to_vec();
        request_golden.extend_from_slice(&TIER_MUTATION_RPC_PREVIOUS_PROTOCOL_VERSION.to_be_bytes());
        request_golden.extend_from_slice(&7_u64.to_be_bytes());
        request_golden.extend_from_slice(b"prepare");
        request_golden.extend_from_slice(mutation_id.as_bytes());
        request_golden.extend_from_slice(&u64::try_from(payload.len()).expect("payload length should fit").to_be_bytes());
        request_golden.extend_from_slice(payload);
        assert_eq!(request, request_golden);

        let response = canonical_tier_mutation_rpc_response_body(TierMutationRpcResponseProofInput {
            version: TIER_MUTATION_RPC_PREVIOUS_PROTOCOL_VERSION,
            phase: TierMutationRpcPhase::Prepare,
            mutation_id,
            canonical_payload: payload,
            success: true,
            state: TierMutationPeerState::Prepared as i32,
            applied: true,
            error_info: None,
            // v3 must ignore the field so its authenticated bytes stay exact.
            failure_class: TierMutationFailureClass::PreDispatchRejected as i32,
        })
        .expect("v3 response should encode");
        let mut response_golden = b"rustfs-tier-mutation-rpc-response-v1\0".to_vec();
        response_golden.extend_from_slice(&TIER_MUTATION_RPC_PREVIOUS_PROTOCOL_VERSION.to_be_bytes());
        response_golden.extend_from_slice(&7_u64.to_be_bytes());
        response_golden.extend_from_slice(b"prepare");
        response_golden.extend_from_slice(mutation_id.as_bytes());
        response_golden.extend_from_slice(&u64::try_from(payload.len()).expect("payload length should fit").to_be_bytes());
        response_golden.extend_from_slice(payload);
        response_golden.push(1);
        response_golden.extend_from_slice(&(TierMutationPeerState::Prepared as i32).to_be_bytes());
        response_golden.push(1);
        response_golden.push(0);
        response_golden.extend_from_slice(&0_u64.to_be_bytes());
        assert_eq!(response, response_golden);
    }

    #[test]
    fn canonical_tier_mutation_v4_response_binds_request_result_and_failure_class() {
        let mutation_id = uuid!("12345678-1234-5678-9abc-def012345678");
        let payload = b"canonical-intent-record";
        let baseline = canonical_tier_mutation_rpc_response_body(TierMutationRpcResponseProofInput {
            version: TIER_MUTATION_RPC_PROTOCOL_VERSION,
            phase: TierMutationRpcPhase::Prepare,
            mutation_id,
            canonical_payload: payload,
            success: false,
            state: TierMutationPeerState::Unspecified as i32,
            applied: false,
            error_info: Some("failure"),
            failure_class: TierMutationFailureClass::Ambiguous as i32,
        })
        .expect("small v4 mutation response should encode");

        let cases = [
            TierMutationRpcResponseProofInput {
                version: TIER_MUTATION_RPC_PREVIOUS_PROTOCOL_VERSION,
                phase: TierMutationRpcPhase::Prepare,
                mutation_id,
                canonical_payload: payload,
                success: false,
                state: TierMutationPeerState::Unspecified as i32,
                applied: false,
                error_info: Some("failure"),
                failure_class: TierMutationFailureClass::Ambiguous as i32,
            },
            TierMutationRpcResponseProofInput {
                version: TIER_MUTATION_RPC_PROTOCOL_VERSION,
                phase: TierMutationRpcPhase::Commit,
                mutation_id,
                canonical_payload: payload,
                success: false,
                state: TierMutationPeerState::Unspecified as i32,
                applied: false,
                error_info: Some("failure"),
                failure_class: TierMutationFailureClass::Ambiguous as i32,
            },
            TierMutationRpcResponseProofInput {
                version: TIER_MUTATION_RPC_PROTOCOL_VERSION,
                phase: TierMutationRpcPhase::Prepare,
                mutation_id: uuid!("22345678-1234-5678-9abc-def012345678"),
                canonical_payload: payload,
                success: false,
                state: TierMutationPeerState::Unspecified as i32,
                applied: false,
                error_info: Some("failure"),
                failure_class: TierMutationFailureClass::Ambiguous as i32,
            },
            TierMutationRpcResponseProofInput {
                version: TIER_MUTATION_RPC_PROTOCOL_VERSION,
                phase: TierMutationRpcPhase::Prepare,
                mutation_id,
                canonical_payload: b"tampered-intent-record",
                success: false,
                state: TierMutationPeerState::Unspecified as i32,
                applied: false,
                error_info: Some("failure"),
                failure_class: TierMutationFailureClass::Ambiguous as i32,
            },
            TierMutationRpcResponseProofInput {
                version: TIER_MUTATION_RPC_PROTOCOL_VERSION,
                phase: TierMutationRpcPhase::Prepare,
                mutation_id,
                canonical_payload: payload,
                success: true,
                state: TierMutationPeerState::Unspecified as i32,
                applied: false,
                error_info: Some("failure"),
                failure_class: TierMutationFailureClass::Ambiguous as i32,
            },
            TierMutationRpcResponseProofInput {
                version: TIER_MUTATION_RPC_PROTOCOL_VERSION,
                phase: TierMutationRpcPhase::Prepare,
                mutation_id,
                canonical_payload: payload,
                success: false,
                state: TierMutationPeerState::Committed as i32,
                applied: false,
                error_info: Some("failure"),
                failure_class: TierMutationFailureClass::Ambiguous as i32,
            },
            TierMutationRpcResponseProofInput {
                version: TIER_MUTATION_RPC_PROTOCOL_VERSION,
                phase: TierMutationRpcPhase::Prepare,
                mutation_id,
                canonical_payload: payload,
                success: false,
                state: TierMutationPeerState::Unspecified as i32,
                applied: true,
                error_info: Some("failure"),
                failure_class: TierMutationFailureClass::Ambiguous as i32,
            },
            TierMutationRpcResponseProofInput {
                version: TIER_MUTATION_RPC_PROTOCOL_VERSION,
                phase: TierMutationRpcPhase::Prepare,
                mutation_id,
                canonical_payload: payload,
                success: false,
                state: TierMutationPeerState::Unspecified as i32,
                applied: false,
                error_info: Some("other failure"),
                failure_class: TierMutationFailureClass::Ambiguous as i32,
            },
            TierMutationRpcResponseProofInput {
                version: TIER_MUTATION_RPC_PROTOCOL_VERSION,
                phase: TierMutationRpcPhase::Prepare,
                mutation_id,
                canonical_payload: payload,
                success: false,
                state: TierMutationPeerState::Unspecified as i32,
                applied: false,
                error_info: Some("failure"),
                failure_class: TierMutationFailureClass::PreDispatchRejected as i32,
            },
        ];
        for case in cases {
            assert_ne!(
                baseline,
                canonical_tier_mutation_rpc_response_body(case).expect("small mutation response should encode")
            );
        }
    }
}

/// Whether internode metadata RPCs should send only the msgpack `_bin` payloads and leave the JSON
/// compatibility strings empty (grpc-optimization P2-1). Shared by the client (`remote_disk`) and
/// server (`node_service`) send paths.
///
/// The legacy flag alone is deliberately insufficient: emptying JSON breaks old peers that only
/// decode the compatibility field. Operators must also set the fleet-confirmed guard after the
/// convergence runbook proves every peer supports `_bin` and rollback.
pub fn internode_rpc_msgpack_only() -> bool {
    match INTERNODE_RPC_MSGPACK_ONLY_CACHE.load(Ordering::Acquire) {
        INTERNODE_RPC_MSGPACK_ONLY_CACHE_FALSE => return false,
        INTERNODE_RPC_MSGPACK_ONLY_CACHE_TRUE => return true,
        _ => {}
    }

    let enabled = rustfs_utils::get_env_bool(
        rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY,
        rustfs_config::DEFAULT_INTERNODE_RPC_MSGPACK_ONLY,
    ) && rustfs_utils::get_env_bool(
        rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED,
        rustfs_config::DEFAULT_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED,
    );
    INTERNODE_RPC_MSGPACK_ONLY_CACHE.store(
        if enabled {
            INTERNODE_RPC_MSGPACK_ONLY_CACHE_TRUE
        } else {
            INTERNODE_RPC_MSGPACK_ONLY_CACHE_FALSE
        },
        Ordering::Release,
    );
    enabled
}

/// Whether msgpack-only was requested and the default-off per-peer capability gate is enabled.
pub fn internode_rpc_msgpack_peer_capability_enabled() -> bool {
    match INTERNODE_RPC_MSGPACK_PEER_CAPABILITY_CACHE.load(Ordering::Acquire) {
        INTERNODE_RPC_MSGPACK_ONLY_CACHE_FALSE => return false,
        INTERNODE_RPC_MSGPACK_ONLY_CACHE_TRUE => return true,
        _ => {}
    }
    let enabled = rustfs_utils::get_env_bool(
        rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY,
        rustfs_config::DEFAULT_INTERNODE_RPC_MSGPACK_ONLY,
    ) && rustfs_utils::get_env_bool(
        rustfs_config::ENV_INTERNODE_RPC_MSGPACK_PEER_CAPABILITY,
        rustfs_config::DEFAULT_INTERNODE_RPC_MSGPACK_PEER_CAPABILITY,
    );
    INTERNODE_RPC_MSGPACK_PEER_CAPABILITY_CACHE.store(
        if enabled {
            INTERNODE_RPC_MSGPACK_ONLY_CACHE_TRUE
        } else {
            INTERNODE_RPC_MSGPACK_ONLY_CACHE_FALSE
        },
        Ordering::Release,
    );
    enabled
}

/// Whether a `RenameData` request with inline object data may omit JSON for a peer with a current
/// capability proof, independently of the msgpack-only flags (default off).
pub fn internode_rpc_inline_data_binary_enabled() -> bool {
    match INTERNODE_RPC_INLINE_DATA_BINARY_CACHE.load(Ordering::Acquire) {
        INTERNODE_RPC_MSGPACK_ONLY_CACHE_FALSE => return false,
        INTERNODE_RPC_MSGPACK_ONLY_CACHE_TRUE => return true,
        _ => {}
    }
    let enabled = rustfs_utils::get_env_bool(
        rustfs_config::ENV_INTERNODE_RPC_INLINE_DATA_BINARY,
        rustfs_config::DEFAULT_INTERNODE_RPC_INLINE_DATA_BINARY,
    );
    INTERNODE_RPC_INLINE_DATA_BINARY_CACHE.store(
        if enabled {
            INTERNODE_RPC_MSGPACK_ONLY_CACHE_TRUE
        } else {
            INTERNODE_RPC_MSGPACK_ONLY_CACHE_FALSE
        },
        Ordering::Release,
    );
    enabled
}

#[doc(hidden)]
pub fn reset_internode_rpc_msgpack_only_cache() {
    INTERNODE_RPC_MSGPACK_ONLY_CACHE.store(INTERNODE_RPC_MSGPACK_ONLY_CACHE_UNSET, Ordering::Release);
    INTERNODE_RPC_MSGPACK_PEER_CAPABILITY_CACHE.store(INTERNODE_RPC_MSGPACK_ONLY_CACHE_UNSET, Ordering::Release);
    INTERNODE_RPC_INLINE_DATA_BINARY_CACHE.store(INTERNODE_RPC_MSGPACK_ONLY_CACHE_UNSET, Ordering::Release);
}

/// Consecutive-failure threshold after which an internode peer is marked offline (grpc-optimization
/// P3). Drives the `rustfs_cluster_servers_offline_total` gauge.
fn internode_offline_failure_threshold() -> u32 {
    rustfs_utils::get_env_u32(
        rustfs_config::ENV_INTERNODE_OFFLINE_FAILURE_THRESHOLD,
        rustfs_config::DEFAULT_INTERNODE_OFFLINE_FAILURE_THRESHOLD,
    )
}

/// Class of internode gRPC channel used to route an RPC (grpc-optimization P1).
///
/// - [`ChannelClass::Control`]: latency-sensitive control-plane RPCs (locks, health, small
///   metadata). Always uses the per-peer control connection keyed by the bare address.
/// - [`ChannelClass::Bulk`]: large `bytes`-carrying unary RPCs
///   (`ReadAll`/`WriteAll`/`ReadMultiple`/`BatchReadVersion`). When channel isolation is enabled
///   these are routed onto a separate per-peer bulk connection pool so a large transfer cannot
///   head-of-line block a lock RPC on the shared HTTP/2 connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChannelClass {
    Control,
    Bulk,
}

/// A cached tonic channel paired with the physical transport generation used by its clones.
#[derive(Clone)]
pub struct InternodeChannel {
    channel: Channel,
    connection_state: Option<GrpcConnectionState>,
}

impl InternodeChannel {
    fn tracked(channel: Channel, connection_state: GrpcConnectionState) -> Self {
        Self {
            channel,
            connection_state: Some(connection_state),
        }
    }

    fn untracked(channel: Channel) -> Self {
        Self {
            channel,
            connection_state: None,
        }
    }

    /// Return the shared state used to observe this channel's physical reconnects.
    pub fn connection_state(&self) -> Option<GrpcConnectionState> {
        self.connection_state.clone()
    }

    /// Snapshot the currently connected physical transport, if the channel is tracked and ready.
    pub fn connection_snapshot(&self) -> Option<GrpcConnectionSnapshot> {
        self.connection_state.as_ref().and_then(GrpcConnectionState::snapshot)
    }

    /// Return the underlying tonic channel without exposing its observation handle to the caller.
    pub fn into_channel(self) -> Channel {
        self.channel
    }
}

impl std::fmt::Debug for InternodeChannel {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InternodeChannel")
            .field("connection", &self.connection_snapshot())
            .finish_non_exhaustive()
    }
}

impl Service<HttpRequest<Body>> for InternodeChannel {
    type Response = <Channel as Service<HttpRequest<Body>>>::Response;
    type Error = <Channel as Service<HttpRequest<Body>>>::Error;
    type Future = <Channel as Service<HttpRequest<Body>>>::Future;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.channel.poll_ready(context)
    }

    fn call(&mut self, request: HttpRequest<Body>) -> Self::Future {
        self.channel.call(request)
    }
}

struct ConnectionGenerationConnector<C> {
    inner: C,
    connection_state: GrpcConnectionState,
    peer: Arc<str>,
}

impl<C> ConnectionGenerationConnector<C> {
    fn new(inner: C, connection_state: GrpcConnectionState, peer: &str) -> Self {
        Self {
            inner,
            connection_state,
            peer: Arc::from(peer),
        }
    }
}

type ConnectorError = Box<dyn Error + Send + Sync>;

impl<C, T> Service<Uri> for ConnectionGenerationConnector<C>
where
    C: Service<Uri, Response = TokioIo<T>>,
    C::Future: Send + 'static,
    C::Error: Into<ConnectorError> + Send + 'static,
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Response = TokioIo<TrackedTransport<T>>;
    type Error = ConnectorError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(context).map_err(Into::into)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        // Tonic calls this for the first dial and for every transparent reconnect. A reconnect
        // means the transport of a channel still in use has ended.
        if self.connection_state.snapshot().is_some() {
            record_connection_lost(&self.peer);
        }
        let bound = match redial_after_connection_loss(&self.peer) {
            LostConnectionRedial::FailNow => {
                return Box::pin(std::future::ready(Err(lost_connection_redial_error(
                    "the last redial to this peer failed after its connection ended",
                ))));
            }
            LostConnectionRedial::Bounded(limit) => Some(limit),
            LostConnectionRedial::Normal => None,
        };
        let future = self.inner.call(uri);
        let connection_state = self.connection_state.clone();
        let peer = self.peer.clone();
        Box::pin(async move {
            let connected = match bound {
                Some(limit) => match tokio::time::timeout(limit, future).await {
                    Ok(connected) => connected.map_err(Into::into),
                    Err(_) => Err(lost_connection_redial_error("redial to a peer whose connection ended timed out")),
                },
                None => future.await.map_err(Into::into),
            };
            let io = match connected {
                Ok(io) => io.into_inner(),
                Err(error) => {
                    if bound.is_some() {
                        record_lost_connection_redial_failure(&peer);
                    }
                    return Err(error);
                }
            };
            clear_connection_lost(&peer);
            let generation = connection_state.record_connected().generation;
            Ok(TokioIo::new(TrackedTransport {
                io,
                connection_state,
                generation,
            }))
        })
    }
}

/// One physical transport of a tracked channel. The HTTP/2 client drops it when the connection
/// ends, including when the peer closes it, and the drop marks that generation closed.
struct TrackedTransport<T> {
    io: T,
    connection_state: GrpcConnectionState,
    generation: u64,
}

impl<T> Drop for TrackedTransport<T> {
    fn drop(&mut self) {
        self.connection_state.record_closed(self.generation);
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for TrackedTransport<T> {
    fn poll_read(mut self: Pin<&mut Self>, context: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_read(context, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for TrackedTransport<T> {
    fn poll_write(mut self: Pin<&mut Self>, context: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(context, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(context, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(context)
    }
}

/// How long after an in-use connection to a peer ends redials to it use the shorter timeout.
const LOST_CONNECTION_REDIAL_WINDOW: Duration = Duration::from_secs(10);
const LOST_CONNECTION_STATE_CAPACITY: usize = 1024;

#[derive(Clone, Copy)]
struct LostConnection {
    lost_at: Instant,
    failed_at: Option<Instant>,
}

// A peer that stops closes its connections, then may stop answering new ones: a Docker Swarm
// virtual IP or a stale Kubernetes address drops the SYN. Every redial would otherwise wait the
// full connect timeout while writes and lock acquisitions wait for that peer (rustfs#9586). The
// state is keyed by dial address, so every channel class to one peer shares it. Only transport
// evidence records a loss: a reconnect, a cached channel whose transport ended, or an eviction
// after a transport failure. Timeouts of a connected peer and channels RustFS drops record nothing.
static LOST_CONNECTIONS: LazyLock<StdMutex<HashMap<String, LostConnection>>> = LazyLock::new(|| StdMutex::new(HashMap::new()));

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LostConnectionRedial {
    Normal,
    Bounded(Duration),
    FailNow,
}

fn lost_connection_connect_timeout() -> Duration {
    Duration::from_millis(rustfs_utils::get_env_u64(
        rustfs_config::ENV_INTERNODE_REDIAL_CONNECT_TIMEOUT_MS,
        rustfs_config::DEFAULT_INTERNODE_REDIAL_CONNECT_TIMEOUT_MS,
    ))
    .min(internode_connect_timeout())
}

fn lost_connection_redial_error(message: &'static str) -> ConnectorError {
    Box::new(std::io::Error::new(std::io::ErrorKind::TimedOut, message))
}

/// Record that the transport of a channel still in use ended. An earlier record that is still
/// within its window keeps its time and its last failed redial.
fn record_connection_lost(peer: &str) {
    if lost_connection_connect_timeout().is_zero() {
        return;
    }
    let mut lost = LOST_CONNECTIONS.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if lost
        .get(peer)
        .is_some_and(|state| state.lost_at.elapsed() < LOST_CONNECTION_REDIAL_WINDOW)
    {
        return;
    }
    if lost.len() >= LOST_CONNECTION_STATE_CAPACITY
        && !lost.contains_key(peer)
        && let Some(victim) = lost.keys().next().cloned()
    {
        lost.remove(&victim);
    }
    lost.insert(
        peer.to_owned(),
        LostConnection {
            lost_at: Instant::now(),
            failed_at: None,
        },
    );
}

fn redial_after_connection_loss(peer: &str) -> LostConnectionRedial {
    let limit = lost_connection_connect_timeout();
    let mut lost = LOST_CONNECTIONS.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some(state) = lost.get(peer).copied() else {
        return LostConnectionRedial::Normal;
    };
    if limit.is_zero() || state.lost_at.elapsed() >= LOST_CONNECTION_REDIAL_WINDOW {
        lost.remove(peer);
        return LostConnectionRedial::Normal;
    }
    // Redials queued behind a failed one share its result instead of each waiting again.
    if state.failed_at.is_some_and(|failed_at| failed_at.elapsed() < limit) {
        LostConnectionRedial::FailNow
    } else {
        LostConnectionRedial::Bounded(limit)
    }
}

fn record_lost_connection_redial_failure(peer: &str) {
    if let Some(state) = LOST_CONNECTIONS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get_mut(peer)
    {
        state.failed_at = Some(Instant::now());
    }
}

fn clear_connection_lost(peer: &str) {
    LOST_CONNECTIONS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(peer);
}

/// Bounded reasons that make RustFS discard a cached channel and establish another one.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ChannelRebuildReason {
    RpcFailure,
    OperationTimeout,
    TransportFailure,
    LockTimeout,
    LockTransport,
    PeerProbe,
    TlsGenerationChanged,
    Manual,
}

impl ChannelRebuildReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::RpcFailure => "rpc_failure",
            Self::OperationTimeout => "operation_timeout",
            Self::TransportFailure => "transport_failure",
            Self::LockTimeout => "lock_timeout",
            Self::LockTransport => "lock_transport",
            Self::PeerProbe => "peer_probe",
            Self::TlsGenerationChanged => "tls_generation_changed",
            Self::Manual => "manual",
        }
    }
}

const CHANNEL_REBUILD_REASON_CAPACITY: usize = 1024;
static CHANNEL_REBUILD_REASONS: LazyLock<StdMutex<HashMap<String, ChannelRebuildReason>>> =
    LazyLock::new(|| StdMutex::new(HashMap::new()));

fn mark_channel_rebuild(cache_key: &str, reason: ChannelRebuildReason) {
    let mut reasons = CHANNEL_REBUILD_REASONS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if reasons.len() >= CHANNEL_REBUILD_REASON_CAPACITY
        && !reasons.contains_key(cache_key)
        && let Some(victim) = reasons.keys().next().cloned()
    {
        reasons.remove(&victim);
    }
    reasons.insert(cache_key.to_owned(), reason);
}

fn pending_channel_rebuild(cache_key: &str) -> Option<ChannelRebuildReason> {
    CHANNEL_REBUILD_REASONS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(cache_key)
        .copied()
}

fn take_channel_rebuild(cache_key: &str) -> Option<ChannelRebuildReason> {
    CHANNEL_REBUILD_REASONS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(cache_key)
}

#[cfg(test)]
fn clear_channel_rebuild(cache_key: &str, reason: ChannelRebuildReason) {
    let mut reasons = CHANNEL_REBUILD_REASONS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if reasons.get(cache_key).copied() == Some(reason) {
        reasons.remove(cache_key);
    }
}

fn complete_pending_rebuild_on_cache_hit(dial_addr: &str, cache_key: &str) -> bool {
    if let Some(reason) = take_channel_rebuild(cache_key) {
        runtime_sources::record_channel_rebuild_attempt(channel_cache_class(dial_addr, cache_key), reason.as_str(), true);
        true
    } else {
        false
    }
}

// Limits transport response futures; client RPC metrics separately cover unary body decoding.
pub const INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT: usize = 1024;

// Quorum reads cancel surplus metadata RPCs in bursts. Keep bounded reset state
// for their in-flight replies through the HTTP/2 grace period without spending
// the connection's protocol-error budget (h2 remembers only 50 resets by default).
const INTERNODE_RPC_MAX_CONCURRENT_RESET_STREAMS: usize = 8192;

/// Whether control/bulk channel isolation is enabled (env-gated, default off for safe rollout).
fn channel_isolation_enabled() -> bool {
    rustfs_utils::get_env_bool(
        rustfs_config::ENV_INTERNODE_CHANNEL_ISOLATION,
        rustfs_config::DEFAULT_INTERNODE_CHANNEL_ISOLATION,
    )
}

/// Number of bulk channels maintained per peer (>= 1).
fn bulk_channel_pool_size() -> usize {
    rustfs_utils::get_env_usize(rustfs_config::ENV_INTERNODE_BULK_CHANNELS, rustfs_config::DEFAULT_INTERNODE_BULK_CHANNELS).max(1)
}

/// Bounds peer-selection bookkeeping across topology changes. Evicting a cursor
/// only resets its next slot; established channels keep their existing cache identity.
const BULK_CHANNEL_CURSOR_CACHE_CAPACITY: usize = 512;
// Cover the default pool and common tuning pools without allocating
// from an arbitrarily large environment-configured pool size.
const BULK_CHANNEL_CACHED_KEYS: usize = 4;
static BULK_CHANNEL_CURSORS: LazyLock<BulkChannelCursors> = LazyLock::new(BulkChannelCursors::default);

#[derive(Default)]
struct BulkChannelCursors {
    peers: StdRwLock<HashMap<String, Arc<BulkChannelCursor>>>,
}

impl BulkChannelCursors {
    fn for_peer(&self, addr: &str) -> Arc<BulkChannelCursor> {
        let cached = self
            .peers
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(addr)
            .cloned();
        cached.unwrap_or_else(|| {
            let mut peers = self.peers.write().unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(cursor) = peers.get(addr) {
                return Arc::clone(cursor);
            }
            if peers.len() >= BULK_CHANNEL_CURSOR_CACHE_CAPACITY
                && let Some(victim) = peers.keys().next().cloned()
            {
                peers.remove(&victim);
            }
            let cursor = Arc::new(BulkChannelCursor {
                next: AtomicUsize::new(0),
                keys: std::array::from_fn(|index| bulk_cache_key(addr, index)),
            });
            peers.insert(addr.to_owned(), Arc::clone(&cursor));
            cursor
        })
    }
}

struct BulkChannelCursor {
    next: AtomicUsize,
    keys: [String; BULK_CHANNEL_CACHED_KEYS],
}

impl BulkChannelCursor {
    fn next(&self, pool_size: usize) -> usize {
        self.next.fetch_add(1, Ordering::Relaxed) % pool_size
    }

    fn cache_key(&self, addr: &str, index: usize) -> Cow<'_, str> {
        match self.keys.get(index) {
            Some(key) => Cow::Borrowed(key),
            None => Cow::Owned(bulk_cache_key(addr, index)),
        }
    }
}

/// Connection-cache key for the `idx`-th bulk channel to `addr`. The NUL separator cannot appear
/// in a URL, so a bulk key never collides with the control key (the bare `addr`).
fn bulk_cache_key(addr: &str, idx: usize) -> String {
    format!("{addr}\u{0}bulk\u{0}{idx}")
}

/// Return the cached channel unless the peer has closed its transport.
///
/// Tonic would reconnect such a channel inside the caller's next RPC. Every queued RPC then waits
/// for its own connect attempt, after the caller has treated the RPC as dispatched. When a peer
/// stops and stops answering connection attempts, a PUT can wait seconds for its rename to that
/// peer although write quorum was reached (rustfs#9586). Retiring the channel makes the caller
/// dial under its own pre-dispatch deadline instead, with concurrent callers sharing one dial.
async fn cached_channel_for_tls_generation(dial_addr: &str, cache_key: &str) -> Option<InternodeChannel> {
    let channel = cached_channel_for_current_tls_generation(dial_addr, cache_key).await?;
    let Some(state) = channel.connection_state.as_ref().filter(|state| state.transport_closed()) else {
        return Some(channel);
    };
    // Match the eviction lock order: TLS generation guard before the common connection cache.
    let mut generations = TLS_GENERATION_CACHE.write().await;
    if remove_tracked_connection_if_current(cache_key, state.channel_id()).await {
        mark_channel_rebuild(cache_key, ChannelRebuildReason::TransportFailure);
        generations.remove(cache_key);
        // The cached channel was in use when its transport ended, so the peer closed it or
        // stopped answering: bound the redials that follow.
        record_connection_lost(dial_addr);
    }
    None
}

async fn cached_channel_for_current_tls_generation(dial_addr: &str, cache_key: &str) -> Option<InternodeChannel> {
    if !dial_addr.starts_with(RUSTFS_HTTPS_PREFIX) {
        return cached_connection_with_state(cache_key)
            .await
            .map(|(channel, state)| match state {
                Some(state) => InternodeChannel::tracked(channel, state),
                None => InternodeChannel::untracked(channel),
            });
    }
    // Cache readers share the generation lock. Both publication and eviction take it before
    // the common connection cache, preserving the lock order and the generation/channel pair.
    {
        let generations = TLS_GENERATION_CACHE.read().await;
        let generation = runtime_sources::outbound_tls_generation();
        if generations.get(cache_key).copied() == Some(generation)
            && let Some((channel, state)) = cached_connection_with_state(cache_key).await
            && runtime_sources::outbound_tls_generation() == generation
        {
            return Some(match state {
                Some(state) => InternodeChannel::tracked(channel, state),
                None => InternodeChannel::untracked(channel),
            });
        }
    }
    let mut generations = TLS_GENERATION_CACHE.write().await;
    let Some((channel, state)) = cached_connection_with_state(cache_key).await else {
        generations.remove(cache_key);
        return None;
    };
    if generations.get(cache_key).copied() == Some(runtime_sources::outbound_tls_generation()) {
        return Some(match state {
            Some(state) => InternodeChannel::tracked(channel, state),
            None => InternodeChannel::untracked(channel),
        });
    }
    if remove_connection_with_log_level(cache_key, ConnectionEvictionLogLevel::Debug).await {
        mark_channel_rebuild(cache_key, ChannelRebuildReason::TlsGenerationChanged);
    }
    generations.remove(cache_key);
    runtime_sources::record_stale_grpc_channel_tls_generation();
    None
}

async fn cache_dialed_channel(dial_addr: &str, cache_key: &str, channel: &InternodeChannel, generation: Option<u64>) -> bool {
    let Some(connection_state) = channel.connection_state() else {
        return false;
    };
    if !dial_addr.starts_with(RUSTFS_HTTPS_PREFIX) {
        cache_connection_with_state(cache_key.to_string(), channel.channel.clone(), connection_state).await;
        return true;
    }
    let mut generations = TLS_GENERATION_CACHE.write().await;
    if generation != Some(runtime_sources::outbound_tls_generation()) {
        runtime_sources::record_stale_grpc_channel_tls_generation();
        return false;
    }
    cache_connection_with_state(cache_key.to_string(), channel.channel.clone(), connection_state).await;
    // Publication can advance while the common cache's async lock is awaited.
    if generation != Some(runtime_sources::outbound_tls_generation()) {
        if remove_connection_with_log_level(cache_key, ConnectionEvictionLogLevel::Debug).await {
            mark_channel_rebuild(cache_key, ChannelRebuildReason::TlsGenerationChanged);
        }
        generations.remove(cache_key);
        runtime_sources::record_stale_grpc_channel_tls_generation();
        return false;
    }
    if let Some(generation) = generation {
        enforce_tls_generation_cache_bound(&mut generations, generation, cache_key);
        generations.insert(cache_key.to_string(), generation);
    }
    true
}

fn channel_acquisition_timeout(_: tokio::time::error::Elapsed) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::TimedOut, "internode channel acquisition deadline elapsed")
}

fn checked_rpc_window(value: Option<u32>) -> std::io::Result<Option<u32>> {
    if value.is_some_and(|bytes| bytes > 0x7fff_ffff) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "internode HTTP/2 receive window exceeds the 31-bit flow-control limit",
        ));
    }
    Ok(value.filter(|bytes| *bytes != 0))
}

fn bulk_window_override(name: &str, inherited: Option<u32>) -> Option<u32> {
    match rustfs_utils::get_env_u32(name, inherited.unwrap_or(0)) {
        0 => None,
        value => Some(value),
    }
}

/// Keep inline rename frames off the lock and health connection when the
/// existing bulk pool has the same HTTP/2 flow-control settings. A custom
/// bulk window must never change the window used by this experiment.
pub fn rename_stream_channel_class() -> ChannelClass {
    let stream = internode_rpc_http2_stream_window();
    let conn = internode_rpc_http2_conn_window();
    if channel_isolation_enabled()
        && bulk_window_override(rustfs_config::ENV_INTERNODE_BULK_HTTP2_STREAM_WINDOW_SIZE, stream) == stream
        && bulk_window_override(rustfs_config::ENV_INTERNODE_BULK_HTTP2_CONN_WINDOW_SIZE, conn) == conn
    {
        ChannelClass::Bulk
    } else {
        ChannelClass::Control
    }
}

fn checked_rpc_capacity(value: usize) -> std::io::Result<usize> {
    if value > tokio::sync::Semaphore::MAX_PERMITS {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "internode bulk admission exceeds the semaphore capacity limit",
        ));
    }
    Ok(value.max(1))
}

/// Acquire a cached-or-newly-dialed channel for the given peer and channel class.
///
/// For [`ChannelClass::Control`] (or whenever isolation is disabled) this is exactly the legacy
/// behavior: reuse the cached control channel keyed by `addr`, else dial a new one. For
/// [`ChannelClass::Bulk`] with isolation enabled, a channel is round-robin selected from the
/// per-peer bulk pool and dialed on demand, physically isolating large transfers from
/// control-plane RPCs.
pub async fn get_channel_for_class(addr: &str, class: ChannelClass) -> Result<Channel, Box<dyn Error>> {
    get_internode_channel_for_class(addr, class)
        .await
        .map(InternodeChannel::into_channel)
}

/// Acquire a cached-or-new channel together with its physical-connection generation state.
///
/// # Errors
///
/// Returns an error when the peer URI or transport configuration is invalid, the connection
/// deadline expires, TLS setup fails, or the initial physical connection cannot be established.
pub async fn get_internode_channel_for_class(addr: &str, class: ChannelClass) -> Result<InternodeChannel, Box<dyn Error>> {
    let deadline = tokio::time::Instant::now() + internode_connect_timeout();
    tokio::time::timeout_at(deadline, async {
        if class == ChannelClass::Control || !channel_isolation_enabled() {
            if let Some(channel) = cached_channel_for_tls_generation(addr, addr).await {
                return Ok(channel);
            }
            return build_channel_until(addr, addr, deadline, Some(internode_rpc_timeout())).await;
        }

        let pool_size = bulk_channel_pool_size();
        let cursor = BULK_CHANNEL_CURSORS.for_peer(addr);
        let idx = cursor.next(pool_size);
        let cache_key = cursor.cache_key(addr, idx);
        if let Some(channel) = cached_channel_for_tls_generation(addr, &cache_key).await {
            return Ok(channel);
        }
        build_channel_until(addr, &cache_key, deadline, Some(internode_rpc_timeout())).await
    })
    .await
    .map_err(channel_acquisition_timeout)?
}

/// Prewarms every cached channel used by a peer and channel class.
///
/// Control prewarm performs one dial. When isolation is enabled, bulk prewarm
/// fills the configured per-peer pool so the first large RPC does not pay a
/// connection setup cost. With isolation disabled, bulk resolves to the
/// existing control cache and keeps the legacy connection count.
pub async fn prewarm_channel_class(addr: &str, class: ChannelClass) -> Result<(), Box<dyn Error>> {
    let count = if class == ChannelClass::Bulk && channel_isolation_enabled() {
        bulk_channel_pool_size()
    } else {
        1
    };

    for _ in 0..count {
        get_channel_for_class(addr, class).await?;
    }
    Ok(())
}

/// Creates a new gRPC channel with optimized keepalive settings for cluster resilience.
///
/// This function is designed to detect dead peers quickly using env-configurable
/// internode transport settings. Defaults come from `rustfs_config` constants:
/// - Connect timeout: `DEFAULT_INTERNODE_CONNECT_TIMEOUT_SECS` (3s)
/// - TCP keepalive: `DEFAULT_INTERNODE_TCP_KEEPALIVE_SECS` (10s)
/// - HTTP/2 keepalive interval: `DEFAULT_INTERNODE_HTTP2_KEEPALIVE_INTERVAL_SECS` (5s)
/// - HTTP/2 keepalive timeout: `DEFAULT_INTERNODE_HTTP2_KEEPALIVE_TIMEOUT_SECS` (20s)
/// - RPC timeout: `DEFAULT_INTERNODE_RPC_TIMEOUT_SECS` (30s)
pub async fn create_new_channel(addr: &str) -> Result<Channel, Box<dyn Error>> {
    // The control channel is cached under the bare address, preserving the legacy key.
    build_channel(addr, addr).await.map(InternodeChannel::into_channel)
}

/// Dial a new gRPC channel to `dial_addr` and cache it under `cache_key`.
///
/// `dial_addr` is the real peer URL used for the TCP/TLS connection and hostname verification;
/// `cache_key` is the connection-cache key. They are identical for control channels and differ
/// for isolated bulk channels (see [`bulk_cache_key`]), letting several physically distinct
/// channels to the same peer be cached independently.
async fn build_channel(dial_addr: &str, cache_key: &str) -> Result<InternodeChannel, Box<dyn Error>> {
    let deadline = tokio::time::Instant::now() + internode_connect_timeout();
    build_channel_until(dial_addr, cache_key, deadline, Some(internode_rpc_timeout())).await
}

/// A separate channel deadline for slow authenticated recovery work. The cache
/// key keeps this deadline from changing foreground lock, read, and write RPCs.
#[derive(Debug)]
pub enum DeleteRecoveryChannelError {
    Connection(Box<dyn Error>),
}

impl std::fmt::Display for DeleteRecoveryChannelError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Connection(error) => write!(formatter, "delete recovery channel connection failed: {error}"),
        }
    }
}

impl Error for DeleteRecoveryChannelError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Connection(error) => Some(error.as_ref()),
        }
    }
}

pub async fn create_channel_with_timeout(addr: &str, rpc_timeout: Duration) -> Result<Channel, DeleteRecoveryChannelError> {
    create_internode_channel_with_timeout(addr, rpc_timeout)
        .await
        .map(InternodeChannel::into_channel)
}

/// Create a recovery channel while retaining its physical-connection generation state.
///
/// # Errors
///
/// Returns [`DeleteRecoveryChannelError`] when the peer cannot be connected before the shared
/// internode acquisition deadline or its transport/TLS configuration is invalid.
pub async fn create_internode_channel_with_timeout(
    addr: &str,
    rpc_timeout: Duration,
) -> Result<InternodeChannel, DeleteRecoveryChannelError> {
    let cache_key = format!("delete-recovery:{}:{addr}", rpc_timeout.as_millis());
    let deadline = tokio::time::Instant::now() + internode_connect_timeout();
    build_channel_until(addr, &cache_key, deadline, Some(rpc_timeout))
        .await
        .map_err(DeleteRecoveryChannelError::Connection)
}

fn staged_verify_cache_key(addr: &str) -> String {
    format!("{addr}\0verify-shard")
}

/// Acquire a per-peer channel for VerifyFile requests carrying a deadline sized
/// for the staged shard. Connection establishment uses the usual connect timeout.
///
/// # Errors
///
/// Returns an error if the authenticated internode transport cannot be established.
pub async fn staged_shard_verification_channel(addr: &str) -> Result<InternodeChannel, Box<dyn Error>> {
    let cache_key = staged_verify_cache_key(addr);
    let deadline = tokio::time::Instant::now() + internode_connect_timeout();
    build_channel_until(addr, &cache_key, deadline, None).await
}

async fn build_channel_until(
    dial_addr: &str,
    cache_key: &str,
    deadline: tokio::time::Instant,
    rpc_timeout: Option<Duration>,
) -> Result<InternodeChannel, Box<dyn Error>> {
    tokio::time::timeout_at(deadline, async {
        if let Some(channel) = cached_channel_for_tls_generation(dial_addr, cache_key).await {
            let _ = complete_pending_rebuild_on_cache_hit(dial_addr, cache_key);
            return Ok(channel);
        }
        let slot = DialSlot::for_key(cache_key);
        let observed_failures = slot.completed_failures.load(Ordering::Acquire);
        let mut last_failure = slot.last_failure.clone().lock_owned().await;
        loop {
            // A successful concurrent miss has already populated this exact key.
            if let Some(channel) = cached_channel_for_tls_generation(dial_addr, cache_key).await {
                let _ = complete_pending_rebuild_on_cache_hit(dial_addr, cache_key);
                return Ok(channel);
            }
            if slot.completed_failures.load(Ordering::Relaxed) != observed_failures
                && let Some(kind) = *last_failure
            {
                return Err(std::io::Error::new(kind, "transport error: concurrent internode dial failed").into());
            }

            let rebuild_metrics =
                ChannelRebuildMetricsGuard::new(channel_cache_class(dial_addr, cache_key), pending_channel_rebuild(cache_key));
            let prepared = match prepare_dial(dial_addr, cache_key, rpc_timeout).await {
                Ok(prepared) => prepared,
                Err(error) => {
                    publish_dial_failure(&slot, &mut last_failure, error.as_ref());
                    return Err(error);
                }
            };
            // The connection attempt owns the slot until it completes, on its own task. A caller
            // whose deadline expires first stops waiting, but the attempt still publishes its
            // channel or its failure to the callers queued behind it. Otherwise every caller with
            // a deadline shorter than the connect timeout would cancel its own attempt, and an
            // unreachable peer would never be reported as failed (rustfs#9586).
            let attempt = tokio::spawn(finish_dial(
                prepared,
                slot.clone(),
                last_failure,
                rebuild_metrics,
                dial_addr.to_owned(),
                cache_key.to_owned(),
            ));
            let (guard, published) = attempt
                .await
                .map_err(|error| Box::new(std::io::Error::other(error)) as Box<dyn Error>)?;
            last_failure = guard;
            // Re-check only the TLS generation: a channel whose transport closed right after
            // publication is still returned, so its caller's RPC reports the failure instead of
            // this loop dialing again until the deadline.
            if published.map_err(|error| error as Box<dyn Error>)?
                && let Some(channel) = cached_channel_for_current_tls_generation(dial_addr, cache_key).await
            {
                debug!(
                    "Successfully created and cached gRPC channel to: {} (cache key: {})",
                    dial_addr, cache_key
                );
                return Ok(channel);
            }
            // A generation published during dial cannot be returned; rebuilding
            // shares the original deadline with lock wait and all earlier dials.
        }
    })
    .await
    .map_err(channel_acquisition_timeout)?
}

type DialFailureGuard = tokio::sync::OwnedMutexGuard<Option<std::io::ErrorKind>>;

// Publish to callers already waiting on this slot. Later callers can dial immediately.
fn publish_dial_failure(slot: &DialSlot, last_failure: &mut DialFailureGuard, error: &(dyn Error + 'static)) {
    let kind = error
        .downcast_ref::<std::io::Error>()
        .map_or(std::io::ErrorKind::NotConnected, std::io::Error::kind);
    **last_failure = Some(kind);
    slot.completed_failures.fetch_add(1, Ordering::Release);
}

/// Connect a prepared dial, bounded by the connect timeout, and publish its outcome to the slot.
async fn finish_dial(
    prepared: PreparedDial,
    slot: Arc<DialSlot>,
    mut last_failure: DialFailureGuard,
    mut rebuild_metrics: ChannelRebuildMetricsGuard,
    dial_addr: String,
    cache_key: String,
) -> (DialFailureGuard, Result<bool, ConnectorError>) {
    let connected = tokio::time::timeout(internode_connect_timeout(), prepared.connect())
        .await
        .map_err(|error| Box::new(channel_acquisition_timeout(error)) as ConnectorError)
        .and_then(std::convert::identity);
    let result = match connected {
        Ok((channel, generation)) => {
            let published = cache_dialed_channel(&dial_addr, &cache_key, &channel, generation).await;
            if published {
                rebuild_metrics.published(&dial_addr, &cache_key);
            }
            Ok(published)
        }
        Err(error) => {
            publish_dial_failure(&slot, &mut last_failure, error.as_ref());
            Err(error)
        }
    };
    (last_failure, result)
}

struct GrpcDialMetricsGuard {
    started_at: Instant,
    connected: bool,
}

impl Drop for GrpcDialMetricsGuard {
    fn drop(&mut self) {
        runtime_sources::record_grpc_dial_result(self.started_at.elapsed(), self.connected);
    }
}

struct ChannelRebuildMetricsGuard {
    channel_class: &'static str,
    reason: Option<ChannelRebuildReason>,
    finished: bool,
}

impl ChannelRebuildMetricsGuard {
    fn new(channel_class: &'static str, reason: Option<ChannelRebuildReason>) -> Self {
        Self {
            channel_class,
            reason,
            finished: false,
        }
    }

    fn published(&mut self, dial_addr: &str, cache_key: &str) {
        let _ = complete_pending_rebuild_on_cache_hit(dial_addr, cache_key);
        self.finished = true;
    }
}

impl Drop for ChannelRebuildMetricsGuard {
    fn drop(&mut self) {
        if !self.finished
            && let Some(reason) = self.reason
        {
            runtime_sources::record_channel_rebuild_attempt(self.channel_class, reason.as_str(), false);
        }
    }
}

fn channel_cache_class(dial_addr: &str, cache_key: &str) -> &'static str {
    if cache_key
        .strip_prefix(dial_addr)
        .is_some_and(|suffix| suffix.starts_with("\0bulk\0"))
    {
        "bulk"
    } else if cache_key.starts_with("delete-recovery:") {
        "recovery"
    } else {
        "control"
    }
}

#[cfg(feature = "diagnostic-internode-http2-ping")]
#[derive(Clone, Copy, Debug, Default)]
struct InternodeHttp2TracingExecutor;

#[cfg(feature = "diagnostic-internode-http2-ping")]
impl hyper::rt::Executor<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>> for InternodeHttp2TracingExecutor {
    fn execute(&self, future: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>) {
        // Match tonic's default executor: dropping the handle detaches the connection task.
        drop(tokio::spawn(rustfs_io_metrics::internode_metrics::scope_internode_http2_client_task(
            future,
        )));
    }
}

/// A dial whose endpoint, TLS configuration and connector are ready; only the connection remains.
struct PreparedDial {
    dial_addr: String,
    endpoint: Endpoint,
    connector: ConnectionGenerationConnector<HttpConnector>,
    connection_state: GrpcConnectionState,
    generation: Option<u64>,
    metrics: GrpcDialMetricsGuard,
}

impl PreparedDial {
    async fn connect(mut self) -> Result<(InternodeChannel, Option<u64>), ConnectorError> {
        match self.endpoint.connect_with_connector(self.connector).await {
            Ok(channel) => {
                self.metrics.connected = true;
                // A successful dial marks the peer online (grpc-optimization P3). Keyed by the real
                // peer address, so control and bulk channels to one peer share health state.
                runtime_sources::record_peer_reachable(&self.dial_addr);
                Ok((InternodeChannel::tracked(channel, self.connection_state), self.generation))
            }
            Err(err) => {
                runtime_sources::record_peer_unreachable(&self.dial_addr, internode_offline_failure_threshold());
                Err(err.into())
            }
        }
    }
}

#[cfg(test)]
async fn dial_channel(
    dial_addr: &str,
    cache_key: &str,
    rpc_timeout: Option<Duration>,
) -> Result<(InternodeChannel, Option<u64>), Box<dyn Error>> {
    let prepared = prepare_dial(dial_addr, cache_key, rpc_timeout).await?;
    prepared.connect().await.map_err(|error| error as Box<dyn Error>)
}

async fn prepare_dial(dial_addr: &str, cache_key: &str, rpc_timeout: Option<Duration>) -> Result<PreparedDial, Box<dyn Error>> {
    debug!("Creating new gRPC channel to: {} (cache key: {})", dial_addr, cache_key);
    let dial_started_at = Instant::now();
    let connect_timeout = internode_connect_timeout();
    let tcp_keepalive = internode_tcp_keepalive();
    let http2_keepalive_interval = internode_http2_keep_alive_interval();
    let http2_keepalive_timeout = internode_http2_keep_alive_timeout();
    let is_bulk = cache_key
        .strip_prefix(dial_addr)
        .is_some_and(|suffix| suffix.starts_with("\0bulk\0"));
    let mut stream_window = internode_rpc_http2_stream_window();
    let mut conn_window = internode_rpc_http2_conn_window();
    let concurrency_limit = if is_bulk {
        stream_window = bulk_window_override(rustfs_config::ENV_INTERNODE_BULK_HTTP2_STREAM_WINDOW_SIZE, stream_window);
        conn_window = bulk_window_override(rustfs_config::ENV_INTERNODE_BULK_HTTP2_CONN_WINDOW_SIZE, conn_window);
        checked_rpc_capacity(rustfs_utils::get_env_usize(
            rustfs_config::ENV_INTERNODE_BULK_CONCURRENCY_LIMIT,
            rustfs_config::DEFAULT_INTERNODE_BULK_CONCURRENCY_LIMIT,
        ))?
    } else {
        INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT
    };
    let stream_window = checked_rpc_window(stream_window)?;
    let conn_window = checked_rpc_window(conn_window)?;
    let mut endpoint = Endpoint::from_shared(dial_addr.to_string())?
        .concurrency_limit(concurrency_limit)
        .http2_max_concurrent_reset_streams(INTERNODE_RPC_MAX_CONCURRENT_RESET_STREAMS)
        // HTTP/2 PING frames for application-layer health check
        .http2_keep_alive_interval(http2_keepalive_interval)
        // How long to wait for PING ACK before considering connection dead
        .keep_alive_timeout(http2_keepalive_timeout)
        // Send PINGs even when no active streams (critical for idle connections)
        .keep_alive_while_idle(true);
    if let Some(timeout) = rpc_timeout {
        endpoint = endpoint.timeout(timeout);
    }

    // Apply the selected receive-credit policy. A zero setting delegates to the linked
    // library's defaults; isolated bulk channels can override the common RPC settings.
    if is_bulk {
        endpoint = endpoint.buffer_size(checked_rpc_capacity(rustfs_utils::get_env_usize(
            rustfs_config::ENV_INTERNODE_BULK_BUFFER_SIZE,
            rustfs_config::DEFAULT_INTERNODE_BULK_BUFFER_SIZE,
        ))?);
    }
    if let Some(stream_window) = stream_window {
        endpoint = endpoint.initial_stream_window_size(stream_window);
    }
    if let Some(conn_window) = conn_window {
        endpoint = endpoint.initial_connection_window_size(conn_window);
    }
    #[cfg(feature = "diagnostic-internode-http2-ping")]
    {
        endpoint = endpoint.executor(InternodeHttp2TracingExecutor);
    }

    let dial_metrics = GrpcDialMetricsGuard {
        started_at: dial_started_at,
        connected: false,
    };
    let mut generation = None;
    if dial_addr.starts_with(RUSTFS_HTTPS_PREFIX) {
        let outbound_tls = runtime_sources::outbound_tls_state().await;
        generation = Some(outbound_tls.generation.0);
        let mut tls = if let Some(cert_pem) = outbound_tls.root_ca_pem.as_ref() {
            ClientTlsConfig::new().ca_certificate(Certificate::from_pem(cert_pem))
        } else {
            ClientTlsConfig::new().with_native_roots()
        };
        if let Some(id) = outbound_tls.mtls_identity.as_ref() {
            tls = tls.identity(tonic::transport::Identity::from_pem(id.cert_pem.clone(), id.key_pem.clone()));
        }
        // Tonic derives certificate names and SNI from the URI, including IPv6. Native-root
        // loading and certificate parsing run off the async workers under the same deadline.
        endpoint = tokio::task::spawn_blocking(move || endpoint.tls_config(tls)).await??;
    }

    // Tonic invokes this connector for both the initial dial and every transparent reconnect.
    // Mirror Endpoint's default HttpConnector options so generation observation does not change
    // TCP behavior or the per-address connect deadline.
    let connection_state = GrpcConnectionState::new();
    let mut tcp_connector = HttpConnector::new();
    tcp_connector.enforce_http(false);
    tcp_connector.set_connect_timeout(Some(connect_timeout));
    tcp_connector.set_keepalive(Some(tcp_keepalive));
    tcp_connector.set_nodelay(internode_rpc_tcp_nodelay());
    let connector = ConnectionGenerationConnector::new(tcp_connector, connection_state.clone(), dial_addr);
    Ok(PreparedDial {
        dial_addr: dial_addr.to_owned(),
        endpoint,
        connector,
        connection_state,
        generation,
        metrics: dial_metrics,
    })
}

/// Evict a connection from the cache after a failure.
/// This should be called when an RPC fails to ensure fresh connections are tried.
pub async fn evict_failed_connection(addr: &str) {
    evict_failed_connection_with_reason(addr, ChannelRebuildReason::RpcFailure, ConnectionEvictionLogLevel::Warn).await;
}

#[cfg(test)]
async fn evict_cached_channel(cache_key: &str, log_level: ConnectionEvictionLogLevel) {
    evict_cached_channel_for_reason(cache_key, log_level, None).await;
}

async fn evict_cached_channel_for_reason(
    cache_key: &str,
    log_level: ConnectionEvictionLogLevel,
    reason: Option<ChannelRebuildReason>,
) {
    // Match publication's lock order. Holding the generation guard across the short in-memory
    // cache mutation prevents an older eviction from deleting a replacement's generation.
    let mut generations = TLS_GENERATION_CACHE.write().await;
    if remove_connection_with_log_level(cache_key, log_level).await
        && let Some(reason) = reason
    {
        mark_channel_rebuild(cache_key, reason);
    }
    generations.remove(cache_key);
}

/// Evict a connection from the cache after a failure with an explicit log level.
pub async fn evict_failed_connection_with_log_level(addr: &str, log_level: ConnectionEvictionLogLevel) {
    evict_failed_connection_with_reason(addr, ChannelRebuildReason::RpcFailure, log_level).await;
}

const EVICTION_LOG_COALESCE_WINDOW: Duration = Duration::from_secs(5);
const EVICTION_LOG_MAX_ENTRIES: usize = 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum EvictionLogDecision {
    Emit { suppressed: u64 },
    Suppress,
}

#[derive(Clone, Copy, Debug)]
struct EvictionLogState {
    last_logged_at: Instant,
    suppressed: u64,
}

/// Bounded per-`(addr, reason)` rate limiter for gRPC eviction logs.
///
/// Only controls log emission; connection eviction itself still executes
/// immediately on every failure.
struct EvictionLogRateLimiter {
    window: Duration,
    max_entries: usize,
    total_entries: usize,
    entries: HashMap<String, Vec<(ChannelRebuildReason, EvictionLogState)>>,
}

impl EvictionLogRateLimiter {
    fn new(window: Duration, max_entries: usize) -> Self {
        Self {
            window,
            max_entries: max_entries.max(1),
            total_entries: 0,
            entries: HashMap::new(),
        }
    }

    fn check_at(&mut self, addr: &str, reason: ChannelRebuildReason, now: Instant) -> EvictionLogDecision {
        if let Some(reasons) = self.entries.get_mut(addr)
            && let Some((_, state)) = reasons.iter_mut().find(|(entry_reason, _)| *entry_reason == reason)
        {
            if now.saturating_duration_since(state.last_logged_at) >= self.window {
                let suppressed = std::mem::take(&mut state.suppressed);
                state.last_logged_at = now;
                return EvictionLogDecision::Emit { suppressed };
            }
            state.suppressed = state.suppressed.saturating_add(1);
            return EvictionLogDecision::Suppress;
        }

        if self.total_entries >= self.max_entries {
            self.prune_expired(now);
            if self.total_entries >= self.max_entries {
                self.evict_oldest();
            }
        }

        self.entries.entry(addr.to_owned()).or_default().push((
            reason,
            EvictionLogState {
                last_logged_at: now,
                suppressed: 0,
            },
        ));
        self.total_entries = self.total_entries.saturating_add(1);
        EvictionLogDecision::Emit { suppressed: 0 }
    }

    fn prune_expired(&mut self, now: Instant) {
        let window = self.window;
        let mut removed = 0usize;
        self.entries.retain(|_, reasons| {
            let before = reasons.len();
            reasons.retain(|(_, state)| now.saturating_duration_since(state.last_logged_at) < window);
            removed = removed.saturating_add(before.saturating_sub(reasons.len()));
            !reasons.is_empty()
        });
        self.total_entries = self.total_entries.saturating_sub(removed);
    }

    fn evict_oldest(&mut self) {
        let oldest = self
            .entries
            .iter()
            .flat_map(|(addr, reasons)| {
                reasons
                    .iter()
                    .enumerate()
                    .map(move |(idx, (_, state))| (state.last_logged_at, addr, idx))
            })
            .min_by_key(|(last_logged_at, _, _)| *last_logged_at)
            .map(|(_, addr, idx)| (addr.clone(), idx));
        if let Some((addr, idx)) = oldest
            && let Some(reasons) = self.entries.get_mut(&addr)
        {
            reasons.swap_remove(idx);
            self.total_entries = self.total_entries.saturating_sub(1);
            if reasons.is_empty() {
                self.entries.remove(&addr);
            }
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.total_entries
    }
}

static EVICTION_LOG_RATE_LIMITER: LazyLock<StdMutex<EvictionLogRateLimiter>> =
    LazyLock::new(|| StdMutex::new(EvictionLogRateLimiter::new(EVICTION_LOG_COALESCE_WINDOW, EVICTION_LOG_MAX_ENTRIES)));

fn record_eviction_log(addr: &str, reason: ChannelRebuildReason) -> EvictionLogDecision {
    EVICTION_LOG_RATE_LIMITER
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .check_at(addr, reason, Instant::now())
}

/// Evict cached channels for one peer and retain a bounded reason for the next dial attempt.
///
/// [`ChannelRebuildReason::LockTimeout`] only evicts the control path and does not advance
/// the shared peer-offline counter so isolated [`ChannelClass::Bulk`] channels and data RPCs
/// remain unaffected when lock RPCs are slow.
pub async fn evict_failed_connection_with_reason(
    addr: &str,
    reason: ChannelRebuildReason,
    log_level: ConnectionEvictionLogLevel,
) {
    if let EvictionLogDecision::Emit { suppressed } = record_eviction_log(addr, reason) {
        match log_level {
            ConnectionEvictionLogLevel::Warn => {
                warn!(
                    addr = %addr,
                    reason = reason.as_str(),
                    suppressed,
                    "Evicting cached gRPC connection after RPC failure; the next request will attempt to reconnect automatically"
                );
            }
            ConnectionEvictionLogLevel::Info => {
                info!(
                    addr = %addr,
                    reason = reason.as_str(),
                    suppressed,
                    "Evicting cached gRPC connection after RPC failure; the next request will attempt to reconnect automatically"
                );
            }
            ConnectionEvictionLogLevel::Debug => {
                debug!(
                    addr = %addr,
                    reason = reason.as_str(),
                    suppressed,
                    "Evicting cached gRPC connection after RPC failure; the next request will attempt to reconnect automatically"
                );
            }
        }
    }

    let cache_log_level = match log_level {
        ConnectionEvictionLogLevel::Warn => ConnectionEvictionLogLevel::Info,
        level => level,
    };
    evict_cached_channel_for_reason(addr, cache_log_level, Some(reason)).await;
    evict_cached_channel_for_reason(&staged_verify_cache_key(addr), cache_log_level, Some(reason)).await;

    // An RPC-triggered eviction is a peer-failure signal; feed it into the online/offline state so
    // the peer flips offline after enough consecutive failures (grpc-optimization P3).
    // Skip `LockTimeout`: a slow lock control path must not increment the shared peer offline
    // counter and mark a healthy peer offline for data RPCs.
    if reason != ChannelRebuildReason::LockTimeout {
        runtime_sources::record_peer_unreachable(addr, internode_offline_failure_threshold());
    }
    // Only a transport failure of the evicted connection bounds the redials that follow.
    if matches!(reason, ChannelRebuildReason::TransportFailure | ChannelRebuildReason::LockTransport) {
        record_connection_lost(addr);
    }

    // A peer failure typically affects every channel to that peer, so also drop any isolated
    // bulk channels rather than leaving a half-dead connection cached. Round-robin selection
    // means the caller cannot know which bulk index it hit, so evict the whole pool.
    // A lock RPC deadline (`LockTimeout`) is scoped to the control lock path: a slow lock
    // peer must not tear down established, healthy bulk data channels and force them to re-dial.
    if channel_isolation_enabled() && reason != ChannelRebuildReason::LockTimeout {
        for idx in 0..bulk_channel_pool_size() {
            let cache_key = bulk_cache_key(addr, idx);
            evict_cached_channel_for_reason(&cache_key, cache_log_level, Some(reason)).await;
        }
    }
}

#[cfg(test)]
mod reset_stream_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message as _;
    use std::sync::Mutex;

    static TLS02_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    static INTERNODE_RPC_MSGPACK_ONLY_ENV_LOCK: Mutex<()> = Mutex::new(());

    fn tracked_test_channel(channel: Channel) -> InternodeChannel {
        let connection_state = GrpcConnectionState::new();
        connection_state.record_connected();
        InternodeChannel::tracked(channel, connection_state)
    }

    #[cfg(feature = "diagnostic-internode-http2-ping")]
    mod http2_ping_observability {
        use super::*;
        use std::{
            future::Future,
            io,
            pin::Pin,
            sync::{
                Arc,
                atomic::{AtomicUsize, Ordering},
            },
            task::{Context, Poll},
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tracing::{Event, Subscriber, field::Visit};
        use tracing_subscriber::{Layer, Registry, layer::Context as LayerContext, layer::SubscriberExt};

        const CLIENT_PREFACE: &[u8; 24] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
        const FRAME_SETTINGS: u8 = 0x4;
        const FRAME_PING: u8 = 0x6;
        const FLAG_ACK: u8 = 0x1;
        const KEEPALIVE_TIMEOUT_MESSAGE: &str = "connection keep-alive timed out";

        #[derive(Clone, Copy)]
        enum PingBehavior {
            AckThree,
            Ignore,
            CloseBeforePing,
        }

        struct Frame {
            kind: u8,
            flags: u8,
            payload: Vec<u8>,
        }

        async fn read_frame(stream: &mut tokio::net::TcpStream) -> io::Result<Option<Frame>> {
            let mut header = [0_u8; 9];
            match stream.read_exact(&mut header).await {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
                Err(error) => return Err(error),
            }
            let length = usize::try_from(u32::from_be_bytes([0, header[0], header[1], header[2]]))
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "HTTP/2 frame length overflow"))?;
            if length > 64 * 1024 {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpectedly large test HTTP/2 frame"));
            }
            let mut payload = vec![0_u8; length];
            stream.read_exact(&mut payload).await?;
            Ok(Some(Frame {
                kind: header[3],
                flags: header[4],
                payload,
            }))
        }

        async fn write_frame(stream: &mut tokio::net::TcpStream, kind: u8, flags: u8, payload: &[u8]) -> io::Result<()> {
            let length = u32::try_from(payload.len())
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "test HTTP/2 frame is too large"))?;
            let length_bytes = length.to_be_bytes();
            let header = [length_bytes[1], length_bytes[2], length_bytes[3], kind, flags, 0, 0, 0, 0];
            stream.write_all(&header).await?;
            stream.write_all(payload).await?;
            stream.flush().await
        }

        async fn serve_peer(
            listener: tokio::net::TcpListener,
            behavior: PingBehavior,
            first_ping: tokio::sync::oneshot::Sender<()>,
        ) -> io::Result<()> {
            let (mut stream, _) = listener.accept().await?;
            let mut preface = [0_u8; CLIENT_PREFACE.len()];
            stream.read_exact(&mut preface).await?;
            if &preface != CLIENT_PREFACE {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid HTTP/2 client preface"));
            }

            let settings = read_frame(&mut stream)
                .await?
                .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "missing client SETTINGS"))?;
            if settings.kind != FRAME_SETTINGS || settings.flags & FLAG_ACK != 0 {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "first HTTP/2 frame was not SETTINGS"));
            }
            write_frame(&mut stream, FRAME_SETTINGS, 0, &[]).await?;
            write_frame(&mut stream, FRAME_SETTINGS, FLAG_ACK, &[]).await?;

            if matches!(behavior, PingBehavior::CloseBeforePing) {
                return stream.shutdown().await;
            }

            let mut first_ping = Some(first_ping);
            let mut acknowledged = 0_usize;
            while let Some(frame) = read_frame(&mut stream).await? {
                if frame.kind != FRAME_PING || frame.flags & FLAG_ACK != 0 {
                    continue;
                }
                if frame.payload.len() != 8 {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid HTTP/2 PING payload"));
                }
                if let Some(sender) = first_ping.take() {
                    let _ = sender.send(());
                }
                match behavior {
                    PingBehavior::AckThree => {
                        write_frame(&mut stream, FRAME_PING, FLAG_ACK, &frame.payload).await?;
                        acknowledged += 1;
                        if acknowledged == 3 {
                            return stream.shutdown().await;
                        }
                    }
                    PingBehavior::Ignore => {}
                    PingBehavior::CloseBeforePing => unreachable!("close behavior returns before the frame loop"),
                }
            }
            Ok(())
        }

        #[derive(Default)]
        struct TimeoutVisitor {
            matched: bool,
        }

        impl Visit for TimeoutVisitor {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" && format!("{value:?}") == KEEPALIVE_TIMEOUT_MESSAGE {
                    self.matched = true;
                }
            }
        }

        #[derive(Clone)]
        struct TimeoutLayer(Arc<AtomicUsize>);

        impl<S: Subscriber> Layer<S> for TimeoutLayer {
            fn on_event(&self, event: &Event<'_>, _context: LayerContext<'_, S>) {
                if event.metadata().target() != "hyper::proto::h2::client"
                    || !rustfs_io_metrics::internode_metrics::is_internode_http2_client_task()
                {
                    return;
                }
                let mut visitor = TimeoutVisitor::default();
                event.record(&mut visitor);
                if visitor.matched {
                    self.0.fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        struct WithDispatch {
            future: Pin<Box<dyn Future<Output = ()> + Send>>,
            dispatch: tracing::Dispatch,
        }

        impl Future for WithDispatch {
            type Output = ();

            fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
                let dispatch = self.dispatch.clone();
                tracing::dispatcher::with_default(&dispatch, || self.future.as_mut().poll(context))
            }
        }

        #[derive(Clone)]
        struct DispatchExecutor(tracing::Dispatch);

        impl hyper::rt::Executor<Pin<Box<dyn Future<Output = ()> + Send>>> for DispatchExecutor {
            fn execute(&self, future: Pin<Box<dyn Future<Output = ()> + Send>>) {
                let wrapped = WithDispatch {
                    future,
                    dispatch: self.0.clone(),
                };
                drop(tokio::spawn(rustfs_io_metrics::internode_metrics::scope_internode_http2_client_task(
                    wrapped,
                )));
            }
        }

        async fn connect_to_peer(
            behavior: PingBehavior,
            dispatch: tracing::Dispatch,
        ) -> (
            tonic::transport::Channel,
            tokio::sync::oneshot::Receiver<()>,
            tokio::task::JoinHandle<io::Result<()>>,
        ) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind fake HTTP/2 peer");
            let addr = format!("http://{}", listener.local_addr().expect("fake peer address"));
            let (ping_tx, ping_rx) = tokio::sync::oneshot::channel();
            let peer = tokio::spawn(serve_peer(listener, behavior, ping_tx));
            let channel = tonic::transport::Endpoint::from_shared(addr)
                .expect("fake peer endpoint")
                .http2_keep_alive_interval(Duration::from_millis(20))
                .keep_alive_timeout(Duration::from_millis(40))
                .keep_alive_while_idle(true)
                .executor(DispatchExecutor(dispatch))
                .connect()
                .await
                .expect("connect fake HTTP/2 peer");
            (channel, ping_rx, peer)
        }

        #[tokio::test]
        async fn hyper_timeout_event_distinguishes_ack_timeout_from_ack_and_close() {
            let timeouts = Arc::new(AtomicUsize::new(0));
            let subscriber = Registry::default().with(TimeoutLayer(Arc::clone(&timeouts)));
            let dispatch = tracing::Dispatch::new(subscriber);

            let (closed_channel, _, closed_peer) = connect_to_peer(PingBehavior::CloseBeforePing, dispatch.clone()).await;
            tokio::time::timeout(Duration::from_secs(2), closed_peer)
                .await
                .expect("close-before-PING peer completes")
                .expect("close-before-PING peer task")
                .expect("close-before-PING peer protocol");
            drop(closed_channel);
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(timeouts.load(Ordering::Relaxed), 0, "generic connection close is not a PING timeout");

            let (ack_channel, first_ack_ping, ack_peer) = connect_to_peer(PingBehavior::AckThree, dispatch.clone()).await;
            tokio::time::timeout(Duration::from_secs(2), first_ack_ping)
                .await
                .expect("ACK peer observes PING")
                .expect("ACK peer PING signal");
            tokio::time::timeout(Duration::from_secs(2), ack_peer)
                .await
                .expect("ACK peer completes")
                .expect("ACK peer task")
                .expect("ACK peer protocol");
            drop(ack_channel);
            assert_eq!(timeouts.load(Ordering::Relaxed), 0, "acknowledged PING is not a timeout");

            let (ignored_channel, ignored_ping, ignored_peer) = connect_to_peer(PingBehavior::Ignore, dispatch).await;
            tokio::time::timeout(Duration::from_secs(2), ignored_ping)
                .await
                .expect("ignoring peer observes PING")
                .expect("ignoring peer PING signal");
            tokio::time::timeout(Duration::from_secs(2), async {
                while timeouts.load(Ordering::Relaxed) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("Hyper emits exact keepalive timeout event");
            assert_eq!(timeouts.load(Ordering::Relaxed), 1, "one physical timeout emits one exact event");
            drop(ignored_channel);
            tokio::time::timeout(Duration::from_secs(2), ignored_peer)
                .await
                .expect("ignoring peer observes connection close")
                .expect("ignoring peer task")
                .expect("ignoring peer protocol");
        }
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct BackgroundHealStatusRequestV1 {}

    #[test]
    fn background_heal_status_request_remains_rolling_upgrade_compatible() {
        let current = proto_gen::node_service::BackgroundHealStatusRequest {
            protocol_version: BACKGROUND_HEAL_STATUS_PROTOCOL_VERSION,
        };
        let encoded = current.encode_to_vec();
        BackgroundHealStatusRequestV1::decode(encoded.as_slice()).expect("v1 server should ignore the version field");

        let encoded = BackgroundHealStatusRequestV1 {}.encode_to_vec();
        let decoded = proto_gen::node_service::BackgroundHealStatusRequest::decode(encoded.as_slice())
            .expect("v2 server should accept a v1 request");
        assert_eq!(decoded.protocol_version, 0);
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct ReplacementRecoveryStatusRequestV1 {}

    #[test]
    fn replacement_recovery_status_request_remains_rolling_upgrade_compatible() {
        let current = proto_gen::node_service::ReplacementRecoveryStatusRequest {
            protocol_version: REPLACEMENT_RECOVERY_STATUS_PROTOCOL_VERSION,
        };
        let encoded = current.encode_to_vec();
        // Field 1 as a varint carrying 2: a v1 server skips it, a v2 server reads it.
        assert_eq!(encoded, [0x08, 0x02]);
        ReplacementRecoveryStatusRequestV1::decode(encoded.as_slice()).expect("v1 server should ignore the version field");

        let encoded = ReplacementRecoveryStatusRequestV1 {}.encode_to_vec();
        let decoded = proto_gen::node_service::ReplacementRecoveryStatusRequest::decode(encoded.as_slice())
            .expect("v2 server should accept a v1 request");
        assert_eq!(decoded.protocol_version, 0);
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct GetLiveEventsRequestV1 {
        #[prost(uint64, tag = "1")]
        after_sequence: u64,
        #[prost(uint32, tag = "2")]
        limit: u32,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct GetLiveEventsResponseV1 {
        #[prost(bool, tag = "1")]
        success: bool,
        #[prost(bytes = "vec", tag = "2")]
        events: Vec<u8>,
        #[prost(uint64, tag = "3")]
        next_sequence: u64,
        #[prost(bool, tag = "4")]
        truncated: bool,
        #[prost(string, optional, tag = "5")]
        error_info: Option<String>,
    }

    #[test]
    fn get_live_events_request_remains_rolling_upgrade_compatible() {
        let current = proto_gen::node_service::GetLiveEventsRequest {
            after_sequence: 42,
            limit: 128,
            supports_reset_replay: true,
            incarnation_id: "incarnation-a".to_string(),
            head_only: true,
            filter_bucket: "bucket".to_string(),
            filter_prefix: "logs/".to_string(),
            filter_suffix: ".json".to_string(),
            event_mask_lo: 3,
            event_mask_hi: 4,
        };
        let encoded = current.encode_to_vec();
        let legacy = GetLiveEventsRequestV1::decode(encoded.as_slice()).expect("v1 server should ignore new request fields");
        assert_eq!((legacy.after_sequence, legacy.limit), (42, 128));

        let legacy_encoded = GetLiveEventsRequestV1 {
            after_sequence: 7,
            limit: 256,
        }
        .encode_to_vec();
        let decoded = proto_gen::node_service::GetLiveEventsRequest::decode(legacy_encoded.as_slice())
            .expect("new server should accept a v1 request");
        assert_eq!(decoded.after_sequence, 7);
        assert_eq!(decoded.limit, 256);
        assert!(
            !decoded.supports_reset_replay,
            "pre-change listeners must not enable reset replay by default"
        );
        assert!(decoded.incarnation_id.is_empty());
        assert!(!decoded.head_only);
        assert!(decoded.filter_bucket.is_empty());
        assert!(decoded.filter_prefix.is_empty());
        assert!(decoded.filter_suffix.is_empty());
        assert_eq!((decoded.event_mask_lo, decoded.event_mask_hi), (0, 0));

        // Lock the additive field numbers: supports_reset_replay = 3,
        // incarnation_id = 4, head_only = 5, filter fields = 6..=10.
        let new_only = proto_gen::node_service::GetLiveEventsRequest {
            after_sequence: 0,
            limit: 0,
            supports_reset_replay: true,
            incarnation_id: "id".to_string(),
            head_only: true,
            filter_bucket: String::new(),
            filter_prefix: String::new(),
            filter_suffix: String::new(),
            event_mask_lo: 0,
            event_mask_hi: 0,
        }
        .encode_to_vec();
        assert_eq!(new_only, vec![0x18, 0x01, 0x22, 0x02, b'i', b'd', 0x28, 0x01]);
    }

    #[test]
    fn get_live_events_filter_fields_remain_rolling_upgrade_compatible() {
        let request = proto_gen::node_service::GetLiveEventsRequest {
            after_sequence: 0,
            limit: 0,
            supports_reset_replay: false,
            incarnation_id: String::new(),
            head_only: false,
            filter_bucket: "b".to_string(),
            filter_prefix: "p".to_string(),
            filter_suffix: "s".to_string(),
            event_mask_lo: 1,
            event_mask_hi: 2,
        };
        let encoded = request.encode_to_vec();
        assert_eq!(
            encoded,
            vec![0x32, 0x01, b'b', 0x3a, 0x01, b'p', 0x42, 0x01, b's', 0x48, 0x01, 0x50, 0x02]
        );
        let legacy = GetLiveEventsRequestV1::decode(encoded.as_slice()).expect("v1 server should ignore filter fields");
        assert_eq!((legacy.after_sequence, legacy.limit), (0, 0));
    }

    #[test]
    fn get_live_events_response_remains_rolling_upgrade_compatible() {
        let current = proto_gen::node_service::GetLiveEventsResponse {
            success: true,
            events: vec![1_u8, 2, 3].into(),
            next_sequence: 42,
            truncated: true,
            error_info: Some("detail".to_string()),
            gap: true,
            incarnation_id: "incarnation-a".to_string(),
            supports_reset_replay: true,
        };
        let encoded = current.encode_to_vec();
        let legacy = GetLiveEventsResponseV1::decode(encoded.as_slice()).expect("v1 caller should ignore new response fields");
        assert!(legacy.success);
        assert_eq!(legacy.events, vec![1, 2, 3]);
        assert_eq!(legacy.next_sequence, 42);
        assert!(legacy.truncated);
        assert_eq!(legacy.error_info.as_deref(), Some("detail"));

        let legacy_encoded = GetLiveEventsResponseV1 {
            success: true,
            events: Vec::new(),
            next_sequence: 9,
            truncated: false,
            error_info: None,
        }
        .encode_to_vec();
        let decoded = proto_gen::node_service::GetLiveEventsResponse::decode(legacy_encoded.as_slice())
            .expect("new caller should accept a v1 response");
        assert!(decoded.success);
        assert_eq!(decoded.next_sequence, 9);
        assert!(!decoded.gap, "pre-change responses lack gap");
        assert!(decoded.incarnation_id.is_empty(), "pre-change responses lack an incarnation id");
        assert!(
            !decoded.supports_reset_replay,
            "pre-change responders must not be treated as reset-replay capable"
        );

        // Lock the additive field numbers: gap = 6, incarnation_id = 7,
        // supports_reset_replay = 8.
        let new_only = proto_gen::node_service::GetLiveEventsResponse {
            success: false,
            events: Default::default(),
            next_sequence: 0,
            truncated: false,
            error_info: None,
            gap: true,
            incarnation_id: "id".to_string(),
            supports_reset_replay: true,
        }
        .encode_to_vec();
        assert_eq!(new_only, vec![0x30, 0x01, 0x3a, 0x02, b'i', b'd', 0x40, 0x01]);
    }

    use crate::compat_manifest::{CompatPayloadField, REQUEST_COMPAT_SEND_SITES, RESPONSE_COMPAT_SEND_SITES, RequestJsonPolicy};

    fn proto_bin_json_fields(message_suffix: &str) -> Vec<CompatPayloadField> {
        let proto = include_str!("node.proto");
        let mut fields = Vec::new();
        let mut current_message = None;

        for line in proto.lines() {
            let line = line.trim();
            if let Some(rest) = line.strip_prefix("message ") {
                current_message = rest.split_whitespace().next();
                continue;
            }
            if line == "}" {
                current_message = None;
                continue;
            }
            let Some(message) = current_message else {
                continue;
            };
            if line.starts_with("//") || !message.ends_with(message_suffix) || !line.contains("_bin") {
                continue;
            }
            let Some(bin_field) = line.split_whitespace().find(|part| part.ends_with("_bin")) else {
                continue;
            };
            let Some(json_field) = bin_field.strip_suffix("_bin") else {
                continue;
            };
            fields.push(CompatPayloadField {
                message,
                json_field,
                bin_field,
            });
        }

        fields.sort();
        fields
    }

    #[test]
    fn format_control_canonical_body_binds_every_field_and_operation() {
        use proto_gen::node_service::{WriteAllRequest, WriteFormatControlRequest};
        let request = WriteFormatControlRequest {
            disk: "http://node-a:9000/data".into(),
            path: "format.json.bootstrap".into(),
            data: vec![1, 2, 3].into(),
        };
        let canonical = canonical_write_format_control_request_body(&request).expect("canonical format control");
        for mutate in [
            |r: &mut WriteFormatControlRequest| r.disk = "http://node-b:9000/data".into(),
            |r: &mut WriteFormatControlRequest| r.path = "format.json".into(),
            |r: &mut WriteFormatControlRequest| r.data = vec![1, 2, 4].into(),
        ] {
            let mut changed = request.clone();
            mutate(&mut changed);
            assert_ne!(
                canonical_write_format_control_request_body(&changed).expect("changed canonical body"),
                canonical
            );
        }
        let ordinary = WriteAllRequest {
            disk: request.disk,
            volume: ".rustfs.sys".into(),
            path: request.path,
            data: request.data,
        };
        assert_ne!(canonical_write_all_request_body(&ordinary).expect("ordinary canonical body"), canonical);
    }

    #[test]
    fn request_compat_send_site_manifest_covers_node_proto_bin_fields() {
        let mut manifest_fields = REQUEST_COMPAT_SEND_SITES
            .iter()
            .map(|send_site| send_site.field)
            .collect::<Vec<_>>();
        manifest_fields.sort();
        manifest_fields.dedup();

        assert_eq!(
            manifest_fields.len(),
            REQUEST_COMPAT_SEND_SITES.len(),
            "duplicate request send-site manifest entry"
        );
        assert_eq!(manifest_fields, proto_bin_json_fields("Request"));
    }

    #[test]
    fn request_compat_send_site_manifest_pins_exact_json_policies() {
        let mut policies = REQUEST_COMPAT_SEND_SITES
            .iter()
            .map(|send_site| (send_site.field.message, send_site.field.json_field, send_site.policy))
            .collect::<Vec<_>>();
        policies.sort_by_key(|(message, json_field, _)| (*message, *json_field));

        assert_eq!(
            policies,
            [
                (
                    "BatchReadVersionRequest",
                    "batch_read_version_req",
                    RequestJsonPolicy::MsgpackOnlyEligible
                ),
                ("DeleteVersionRequest", "file_info", RequestJsonPolicy::AlwaysDualWriteUntilFallbackZero,),
                ("DeleteVersionRequest", "opts", RequestJsonPolicy::AlwaysDualWriteUntilFallbackZero),
                ("DeleteVersionsRequest", "opts", RequestJsonPolicy::MsgpackOnlyEligible),
                ("DeleteVersionsRequest", "versions", RequestJsonPolicy::MsgpackOnlyEligible),
                ("ReadMultipleRequest", "read_multiple_req", RequestJsonPolicy::MsgpackOnlyEligible),
                ("ReadVersionRequest", "opts", RequestJsonPolicy::MsgpackOnlyEligible),
                ("RenameDataRequest", "file_info", RequestJsonPolicy::MsgpackOnlyEligible),
                ("UpdateMetadataRequest", "file_info", RequestJsonPolicy::MsgpackOnlyEligible),
                ("UpdateMetadataRequest", "opts", RequestJsonPolicy::MsgpackOnlyEligible),
                ("WriteMetadataRequest", "file_info", RequestJsonPolicy::MsgpackOnlyEligible),
            ]
        );
    }

    #[test]
    fn response_compat_send_site_manifest_covers_node_proto_bin_fields() {
        let mut manifest_fields = RESPONSE_COMPAT_SEND_SITES
            .iter()
            .map(|send_site| send_site.field)
            .collect::<Vec<_>>();
        manifest_fields.sort();
        manifest_fields.dedup();

        assert_eq!(
            manifest_fields.len(),
            RESPONSE_COMPAT_SEND_SITES.len(),
            "duplicate response send-site manifest entry"
        );
        assert_eq!(manifest_fields, proto_bin_json_fields("Response"));
    }

    #[tokio::test]
    async fn tls02_stale_https_control_and_bulk_cache_entries_are_evicted() {
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let addr = "https://tls02-stale-cache.invalid:9000";
        let generation = rustfs_tls_runtime::load_global_outbound_tls_generation().0;
        let stale_generation = generation.checked_add(1).unwrap_or(0);
        for key in [addr.to_string(), bulk_cache_key(addr, 0), staged_verify_cache_key(addr)] {
            cache_connection(key.clone(), Endpoint::from_static("http://127.0.0.1:1").connect_lazy()).await;
            TLS_GENERATION_CACHE.write().await.insert(key.clone(), stale_generation);
            assert!(
                cached_channel_for_tls_generation(addr, &key).await.is_none(),
                "TLS02_INVARIANT stale HTTPS cache entry cannot be returned"
            );
            assert!(
                !rustfs_common::has_cached_connection(&key).await,
                "TLS02_INVARIANT stale entry is removed from the real connection cache"
            );
        }
    }

    #[tokio::test]
    async fn tls02_missing_https_generation_control_and_bulk_cache_entries_are_evicted() {
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let addr = "https://tls02-missing-generation.invalid:9000";
        for key in [addr.to_string(), bulk_cache_key(addr, 0), staged_verify_cache_key(addr)] {
            cache_connection(key.clone(), Endpoint::from_static("http://127.0.0.1:1").connect_lazy()).await;
            TLS_GENERATION_CACHE.write().await.remove(&key);
            assert!(
                cached_channel_for_tls_generation(addr, &key).await.is_none(),
                "TLS02_INVARIANT HTTPS channel without a generation cannot be returned"
            );
            assert!(
                !rustfs_common::has_cached_connection(&key).await,
                "TLS02_INVARIANT unbound entry is removed from the real connection cache"
            );
        }
    }

    #[tokio::test]
    async fn tls02_delete_recovery_channels_reject_unbound_and_stale_https_cache() {
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve recovery peer address");
        let addr = format!("https://{}", listener.local_addr().expect("recovery peer address"));
        drop(listener);
        let rpc_timeout = Duration::from_secs(20);
        let cache_key = format!("delete-recovery:{}:{addr}", rpc_timeout.as_millis());
        let generation = runtime_sources::outbound_tls_generation();
        for cached_generation in [None, Some(generation.checked_add(1).unwrap_or(0))] {
            cache_connection(cache_key.clone(), Endpoint::from_static("http://127.0.0.1:1").connect_lazy()).await;
            if let Some(generation) = cached_generation {
                TLS_GENERATION_CACHE.write().await.insert(cache_key.clone(), generation);
            } else {
                TLS_GENERATION_CACHE.write().await.remove(&cache_key);
            }
            assert!(
                create_channel_with_timeout(&addr, rpc_timeout).await.is_err(),
                "recovery must dial the unavailable HTTPS peer instead of returning an unbound or stale cached channel"
            );
            assert!(!rustfs_common::has_cached_connection(&cache_key).await);
            assert!(!TLS_GENERATION_CACHE.write().await.contains_key(&cache_key));
        }
    }

    #[tokio::test]
    async fn tls02_current_https_control_and_bulk_cache_entries_are_reused() {
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let addr = "https://tls02-current-generation.invalid:9000";
        let generation = rustfs_tls_runtime::load_global_outbound_tls_generation().0;
        for key in [addr.to_string(), bulk_cache_key(addr, 0), staged_verify_cache_key(addr)] {
            cache_connection(key.clone(), Endpoint::from_static("http://127.0.0.1:1").connect_lazy()).await;
            TLS_GENERATION_CACHE.write().await.insert(key.clone(), generation);
            assert!(
                cached_channel_for_tls_generation(addr, &key).await.is_some(),
                "TLS02_INVARIANT HTTPS channel at the canonical generation is reused"
            );
            assert!(rustfs_common::has_cached_connection(&key).await);
            evict_connection_with_log_level(&key, ConnectionEvictionLogLevel::Debug).await;
            TLS_GENERATION_CACHE.write().await.remove(&key);
        }
    }

    #[tokio::test]
    async fn tls02_http_control_and_bulk_cache_ignore_tls_generation() {
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let addr = "http://tls02-http-cache.invalid:9000";
        let generation = rustfs_tls_runtime::load_global_outbound_tls_generation().0;
        for key in [addr.to_string(), bulk_cache_key(addr, 0), staged_verify_cache_key(addr)] {
            cache_connection(key.clone(), Endpoint::from_static("http://127.0.0.1:1").connect_lazy()).await;
            TLS_GENERATION_CACHE
                .write()
                .await
                .insert(key.clone(), generation.checked_add(1).unwrap_or(0));
            assert!(
                cached_channel_for_tls_generation(addr, &key).await.is_some(),
                "TLS02_INVARIANT HTTP cache is independent of TLS generations"
            );
            TLS_GENERATION_CACHE.write().await.remove(&key);
            assert!(
                cached_channel_for_tls_generation(addr, &key).await.is_some(),
                "TLS02_INVARIANT HTTP cache needs no TLS generation metadata"
            );
            evict_connection_with_log_level(&key, ConnectionEvictionLogLevel::Debug).await;
        }
    }

    #[tokio::test]
    async fn tls02_captured_identity_is_immutable_and_late_dial_keeps_its_actual_generation() {
        use rustfs_common::MtlsIdentityPem;
        use rustfs_tls_runtime::{OutboundTlsMaterial, TlsGeneration, publish_global_outbound_tls_state};
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let previous = runtime_sources::outbound_tls_state().await;
        let first_generation = previous.generation.0.checked_add(1).expect("test generation capacity");
        let first = OutboundTlsMaterial {
            root_ca_pem: b"root-a".to_vec(),
            mtls_identity: Some(MtlsIdentityPem {
                cert_pem: b"certificate-a".to_vec(),
                key_pem: b"test-key-a".to_vec(),
            }),
        };
        publish_global_outbound_tls_state(TlsGeneration(first_generation), &first).await;
        let captured = runtime_sources::outbound_tls_state().await;
        let second = OutboundTlsMaterial {
            root_ca_pem: b"root-b".to_vec(),
            mtls_identity: Some(MtlsIdentityPem {
                cert_pem: b"certificate-b".to_vec(),
                key_pem: b"test-key-b".to_vec(),
            }),
        };
        publish_global_outbound_tls_state(TlsGeneration(first_generation + 1), &second).await;
        let current = runtime_sources::outbound_tls_state().await;
        let addr = "https://tls02-late-dial.invalid:9000";
        let channel = tracked_test_channel(Endpoint::from_static("http://127.0.0.1:1").connect_lazy());
        let cached = cache_dialed_channel(addr, addr, &channel, Some(captured.generation.0)).await;
        let original_key = captured.mtls_identity.as_ref().expect("captured identity").key_pem.clone();
        let current_key = current.mtls_identity.as_ref().expect("current identity").key_pem.clone();
        let restore = OutboundTlsMaterial {
            root_ca_pem: previous.root_ca_pem.unwrap_or_default(),
            mtls_identity: previous.mtls_identity,
        };
        publish_global_outbound_tls_state(TlsGeneration(first_generation + 2), &restore).await;
        assert_eq!(
            original_key, b"test-key-a",
            "TLS02_INVARIANT captured identity cannot change with publication"
        );
        assert_eq!(captured.root_ca_pem.as_deref(), Some(b"root-a".as_slice()));
        assert_eq!(current_key, b"test-key-b");
        assert!(!cached, "TLS02_INVARIANT late dial cannot be relabeled with the current generation");
        assert!(
            !rustfs_common::has_cached_connection(addr).await,
            "TLS02_INVARIANT late stale dial is never cached"
        );
        assert!(!TLS_GENERATION_CACHE.write().await.contains_key(addr));
    }

    #[tokio::test]
    async fn tls02_custom_ca_uses_ipv6_uri_and_rejects_wrong_certificate_names() {
        use rustfs_tls_runtime::{OutboundTlsMaterial, TlsGeneration, publish_global_outbound_tls_state};
        use tonic::codegen::tokio_stream::{StreamExt, wrappers::TcpListenerStream};
        use tonic::transport::ServerTlsConfig;

        let _test_guard = TLS02_TEST_LOCK.lock().await;
        rustfs_tls_runtime::ensure_crypto_provider().expect("install the configured TLS crypto provider");
        let previous = runtime_sources::outbound_tls_state().await;
        let cases = [
            ("DNS", "127.0.0.1:0", "localhost", "localhost", true),
            ("IPv4", "127.0.0.1:0", "127.0.0.1", "127.0.0.1", true),
            ("IPv6", "[::1]:0", "[::1]", "::1", true),
            ("IPv6 name mismatch", "[::1]:0", "[::1]", "localhost", false),
        ];
        let restore_offset = u64::try_from(cases.len() + 1).expect("bounded TLS case count");
        let restore_generation = previous
            .generation
            .0
            .checked_add(restore_offset)
            .expect("test generation capacity");
        let mut observations = Vec::new();
        for (index, (case, listen_addr, dial_host, certificate_name, expected)) in cases.into_iter().enumerate() {
            let certificate =
                rcgen::generate_simple_self_signed(vec![certificate_name.to_owned()]).expect("ephemeral TLS test certificate");
            let certificate_pem = certificate.cert.pem();
            let server_tls = ServerTlsConfig::new().identity(tonic::transport::Identity::from_pem(
                &certificate_pem,
                certificate.signing_key.serialize_pem(),
            ));
            let listener = tokio::net::TcpListener::bind(listen_addr)
                .await
                .expect("loopback TLS listener");
            let port = listener.local_addr().expect("TLS test server address").port();
            let addr = format!("https://{dial_host}:{port}/data");
            let accepted = Arc::new(AtomicUsize::new(0));
            let counter = Arc::clone(&accepted);
            let incoming = TcpListenerStream::new(listener).map(move |stream| {
                if stream.is_ok() {
                    counter.fetch_add(1, Ordering::SeqCst);
                }
                stream
            });
            let mut server = tonic::transport::Server::builder()
                .tls_config(server_tls)
                .expect("valid TLS server configuration");
            let server = tokio::spawn(async move {
                server
                    .add_routes(tonic::service::Routes::default())
                    .serve_with_incoming(incoming)
                    .await
            });
            let material = OutboundTlsMaterial {
                root_ca_pem: certificate_pem.into_bytes(),
                mtls_identity: None,
            };
            let offset = u64::try_from(index + 1).expect("bounded generation offset");
            publish_global_outbound_tls_state(TlsGeneration(previous.generation.0 + offset), &material).await;
            let mut results = Vec::new();
            for key in [addr.clone(), bulk_cache_key(&addr, 0)] {
                let (connected, reached_rpc) = match build_channel(&addr, &key).await {
                    Ok(channel) => {
                        let mut client = NodeServiceClient::new(channel);
                        let response = tokio::time::timeout(
                            Duration::from_secs(3),
                            client.ping(proto_gen::node_service::PingRequest::default()),
                        )
                        .await;
                        // The empty router answers only after TLS and HTTP/2 reach the server.
                        let reached_rpc = matches!(response, Ok(Err(status)) if status.code() == tonic::Code::Unimplemented);
                        (Ok(()), reached_rpc)
                    }
                    Err(error) => (Err(error.to_string()), false),
                };
                results.push((connected, reached_rpc));
                evict_cached_channel(&key, ConnectionEvictionLogLevel::Debug).await;
            }
            server.abort();
            let _ = server.await;
            observations.push((case, expected, results, accepted.load(Ordering::SeqCst)));
        }
        let restore = OutboundTlsMaterial {
            root_ca_pem: previous.root_ca_pem.unwrap_or_default(),
            mtls_identity: previous.mtls_identity,
        };
        publish_global_outbound_tls_state(TlsGeneration(restore_generation), &restore).await;

        let restored = runtime_sources::outbound_tls_state().await;
        assert_eq!(restored.root_ca_pem.as_deref().unwrap_or_default(), restore.root_ca_pem.as_slice());
        assert_eq!(
            restored
                .mtls_identity
                .as_ref()
                .map(|identity| (&identity.cert_pem, &identity.key_pem)),
            restore
                .mtls_identity
                .as_ref()
                .map(|identity| (&identity.cert_pem, &identity.key_pem)),
        );
        assert!(restored.generation.0 > previous.generation.0);

        for (case, expected, results, accepted) in observations {
            for (connected, reached_rpc) in results {
                assert_eq!(
                    connected.is_ok(),
                    expected,
                    "{case} must verify the URI certificate identity: {connected:?}"
                );
                assert_eq!(reached_rpc, expected, "{case} must reach the RPC service only after successful TLS");
            }
            assert_eq!(accepted, 2, "{case} must exercise actual control and bulk connections");
        }
    }

    #[tokio::test]
    async fn tls02_native_roots_preserve_mtls_identity_and_private_ca_scope() {
        use rustfs_common::MtlsIdentityPem;
        use rustfs_tls_runtime::{OutboundTlsMaterial, TlsGeneration, publish_global_outbound_tls_state};
        use tonic::codegen::tokio_stream::wrappers::TcpListenerStream;
        use tonic::transport::{Identity, ServerTlsConfig};

        let _test_guard = TLS02_TEST_LOCK.lock().await;
        rustfs_tls_runtime::ensure_crypto_provider().expect("install the configured TLS crypto provider");
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("CA parameters");
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_key = rcgen::KeyPair::generate().expect("CA key");
        let ca = ca_params.self_signed(&ca_key).expect("CA certificate");
        let issuer = rcgen::Issuer::from_params(&ca_params, &ca_key);
        let server_key = rcgen::KeyPair::generate().expect("server key");
        let server_cert = rcgen::CertificateParams::new(vec!["127.0.0.1".into()])
            .expect("server parameters")
            .signed_by(&server_key, &issuer)
            .expect("server certificate");
        let mut client_params = rcgen::CertificateParams::new(vec!["client.example".into()]).expect("client parameters");
        client_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
        let client_key = rcgen::KeyPair::generate().expect("client key");
        let client_cert = client_params.signed_by(&client_key, &issuer).expect("client certificate");
        let identity = MtlsIdentityPem {
            cert_pem: client_cert.pem().into_bytes(),
            key_pem: client_key.serialize_pem().into_bytes(),
        };
        let other_ca = rcgen::generate_simple_self_signed(vec!["other-ca.example".into()]).expect("other CA");
        let directory = tempfile::tempdir().expect("native root fixture directory");
        let roots_file = directory.path().join("roots.pem");
        let roots_directory = directory.path().join("empty");
        std::fs::write(&roots_file, ca.pem()).expect("native trust fixture");
        std::fs::create_dir(&roots_directory).expect("empty native trust directory");

        temp_env::async_with_vars(
            [
                ("SSL_CERT_FILE", roots_file.to_str()),
                ("SSL_CERT_DIR", roots_directory.to_str()),
                (rustfs_config::ENV_INTERNODE_CHANNEL_ISOLATION, Some("true")),
                (rustfs_config::ENV_INTERNODE_BULK_CHANNELS, Some("1")),
            ],
            async {
                let previous = runtime_sources::outbound_tls_state().await;
                let restore_generation = previous.generation.0.checked_add(5).expect("test generation capacity");
                let cases = [
                    ("native server trust", false, false, false, true),
                    ("native mTLS identity", true, true, false, true),
                    ("required client identity", true, false, false, false),
                    ("explicit private trust", false, false, true, false),
                ];
                let mut observations = Vec::new();
                for (index, (case, require_identity, send_identity, private_root, expected)) in cases.into_iter().enumerate() {
                    let mut tls =
                        ServerTlsConfig::new().identity(Identity::from_pem(server_cert.pem(), server_key.serialize_pem()));
                    if require_identity {
                        tls = tls
                            .client_ca_root(Certificate::from_pem(ca.pem()))
                            .client_auth_optional(false);
                    }
                    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("TLS listener");
                    let addr = format!("https://{}", listener.local_addr().expect("TLS test address"));
                    let mut server = tonic::transport::Server::builder()
                        .tls_config(tls)
                        .expect("TLS server configuration");
                    let server = tokio::spawn(async move {
                        server
                            .add_routes(tonic::service::Routes::default())
                            .serve_with_incoming(TcpListenerStream::new(listener))
                            .await
                    });
                    let material = OutboundTlsMaterial {
                        root_ca_pem: if private_root {
                            other_ca.cert.pem().into_bytes()
                        } else {
                            Vec::new()
                        },
                        mtls_identity: send_identity.then(|| identity.clone()),
                    };
                    let offset = u64::try_from(index + 1).expect("bounded generation offset");
                    publish_global_outbound_tls_state(TlsGeneration(previous.generation.0 + offset), &material).await;
                    for class in [ChannelClass::Control, ChannelClass::Bulk] {
                        let reached_rpc = match get_channel_for_class(&addr, class).await {
                            Ok(channel) => {
                                let mut client = NodeServiceClient::new(channel);
                                let result = tokio::time::timeout(
                                    Duration::from_secs(3),
                                    client.ping(proto_gen::node_service::PingRequest::default()),
                                )
                                .await;
                                // The empty router returns Unimplemented only after the peer completes TLS.
                                matches!(result, Ok(Err(status)) if status.code() == tonic::Code::Unimplemented)
                            }
                            Err(_) => false,
                        };
                        observations.push((case, class, reached_rpc, expected));
                    }
                    evict_cached_channel(&addr, ConnectionEvictionLogLevel::Debug).await;
                    evict_cached_channel(&bulk_cache_key(&addr, 0), ConnectionEvictionLogLevel::Debug).await;
                    server.abort();
                    let _ = server.await;
                }
                let restore = OutboundTlsMaterial {
                    root_ca_pem: previous.root_ca_pem.unwrap_or_default(),
                    mtls_identity: previous.mtls_identity,
                };
                publish_global_outbound_tls_state(TlsGeneration(restore_generation), &restore).await;
                for (case, class, actual, expected) in observations {
                    assert_eq!(actual, expected, "{case} on {class:?}");
                }
            },
        )
        .await;
    }

    #[tokio::test]
    async fn tls02_invalid_tls_configuration_records_one_failure_per_attempt() {
        use rustfs_tls_runtime::{OutboundTlsMaterial, TlsGeneration, publish_global_outbound_tls_state};

        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let previous = runtime_sources::outbound_tls_state().await;
        let generation = previous.generation.0.checked_add(2).expect("test generation capacity");
        publish_global_outbound_tls_state(
            TlsGeneration(generation - 1),
            &OutboundTlsMaterial {
                root_ca_pem: b"invalid certificate fixture".to_vec(),
                mtls_identity: Some(rustfs_common::MtlsIdentityPem {
                    cert_pem: b"invalid client certificate fixture".to_vec(),
                    key_pem: b"invalid client key fixture".to_vec(),
                }),
            },
        )
        .await;
        let before = runtime_sources::grpc_dial_errors_total();
        let addr = "https://127.0.0.1:1";
        let control = build_channel(addr, addr).await;
        let bulk = build_channel(addr, &bulk_cache_key(addr, 0)).await;
        let recorded = runtime_sources::grpc_dial_errors_total() - before;
        let cached = rustfs_common::has_cached_connection(addr).await;
        let restore = OutboundTlsMaterial {
            root_ca_pem: previous.root_ca_pem.unwrap_or_default(),
            mtls_identity: previous.mtls_identity,
        };
        publish_global_outbound_tls_state(TlsGeneration(generation), &restore).await;
        assert!(
            control.is_err() && bulk.is_err(),
            "malformed client identity rejects both channel classes"
        );
        assert!(!cached, "failed configuration leaves no cached control channel");
        assert_eq!(recorded, 2, "each failed TLS setup contributes exactly one dial failure");
    }

    #[test]
    fn tls02_queued_tls_configuration_obeys_acquisition_deadline() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .expect("single blocking-worker runtime");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("connection observation listener");
        listener.set_nonblocking(true).expect("nonblocking connection observation");
        let addr = format!("https://{}", listener.local_addr().expect("observation address"));
        runtime.block_on(async {
            use rustfs_tls_runtime::{OutboundTlsMaterial, TlsGeneration, publish_global_outbound_tls_state};

            let _test_guard = TLS02_TEST_LOCK.lock().await;
            let previous = runtime_sources::outbound_tls_state().await;
            let generation = previous.generation.0.checked_add(2).expect("test generation capacity");
            let certificate = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).expect("test certificate");
            publish_global_outbound_tls_state(
                TlsGeneration(generation - 1),
                &OutboundTlsMaterial {
                    root_ca_pem: certificate.cert.pem().into_bytes(),
                    mtls_identity: None,
                },
            )
            .await;
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started_tx.send(()).expect("report occupied blocking worker");
                release_rx.recv().expect("release occupied blocking worker");
            });
            started_rx.await.expect("blocking worker is occupied");
            let errors_before = runtime_sources::grpc_dial_errors_total();
            let deadline = tokio::time::Instant::now() + Duration::from_millis(100);
            let result = build_channel_until(&addr, &addr, deadline, Some(internode_rpc_timeout())).await;
            let dial_failures = runtime_sources::grpc_dial_errors_total() - errors_before;
            let timed_out = result
                .as_ref()
                .err()
                .and_then(|error| error.downcast_ref::<std::io::Error>())
                .is_some_and(|error| error.kind() == std::io::ErrorKind::TimedOut);
            let cached = rustfs_common::has_cached_connection(&addr).await;
            let registered = DIAL_LOCK_REGISTRY.lock().expect("dial registry").contains_key(&addr);
            release_tx.send(()).expect("release blocking worker before assertions");
            blocker.await.expect("original blocking worker joined");
            let restore = OutboundTlsMaterial {
                root_ca_pem: previous.root_ca_pem.unwrap_or_default(),
                mtls_identity: previous.mtls_identity,
            };
            publish_global_outbound_tls_state(TlsGeneration(generation), &restore).await;
            assert!(timed_out, "queued TLS configuration shares the original acquisition deadline");
            assert!(!cached, "timed-out TLS setup leaves no published channel");
            assert!(!registered, "timed-out TLS setup releases its dial registry entry");
            assert_eq!(dial_failures, 1, "a cancelled TLS setup contributes one dial failure");
        });
        // Runtime retirement joins the queued certificate work before inspecting its side effects.
        drop(runtime);
        let accepted = listener.accept();
        assert!(
            matches!(accepted, Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
            "a timed-out queued TLS configuration must retire before opening a connection"
        );
    }

    #[tokio::test]
    async fn tls02_concurrent_control_and_bulk_misses_merge_successful_real_dials() {
        use tonic::codegen::tokio_stream::{StreamExt, wrappers::TcpListenerStream};
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let errors_before = runtime_sources::grpc_dial_errors_total();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind HTTP/2 test server");
        let addr = format!("http://{}", listener.local_addr().expect("test server address"));
        let accepted = Arc::new(AtomicUsize::new(0));
        let counter = accepted.clone();
        let incoming = TcpListenerStream::new(listener).map(move |stream| {
            if stream.is_ok() {
                counter.fetch_add(1, Ordering::SeqCst);
            }
            stream
        });
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_routes(tonic::service::Routes::default())
                .serve_with_incoming(incoming)
                .await
        });
        for key in [addr.clone(), bulk_cache_key(&addr, 0)] {
            let mut tasks = Vec::new();
            for _ in 0..32 {
                let dial_addr = addr.clone();
                let cache_key = key.clone();
                tasks.push(tokio::spawn(async move {
                    build_channel(&dial_addr, &cache_key).await.map_err(|error| error.to_string())
                }));
            }
            for task in tasks {
                let channel = task.await.expect("channel acquisition task").expect("real HTTP/2 dial");
                drop(channel);
            }
            assert!(rustfs_common::has_cached_connection(&key).await);
            assert!(
                !DIAL_LOCK_REGISTRY.lock().expect("dial registry").contains_key(&key),
                "TLS02_INVARIANT completed miss groups leave no lock entries"
            );
        }
        // Tonic returns its channel before the server task necessarily polls the
        // already-established sockets out of the listener's accept queue.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let connections = accepted.load(Ordering::SeqCst);
        let dial_failures = runtime_sources::grpc_dial_errors_total() - errors_before;
        evict_connection_with_log_level(&addr, ConnectionEvictionLogLevel::Debug).await;
        evict_connection_with_log_level(&bulk_cache_key(&addr, 0), ConnectionEvictionLogLevel::Debug).await;
        server.abort();
        let _ = server.await;
        assert_eq!(connections, 2, "TLS02_INVARIANT 32 misses per control/bulk key dial once each");
        assert_eq!(dial_failures, 0, "successful coalesced dials keep the error counter flat");
    }

    #[tokio::test]
    async fn tls02_concurrent_waiters_share_bounded_total_deadlines_and_release_registry() {
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let addr = "http://tls02-contended-dial.invalid:9000";
        let owner = DialSlot::for_key(addr);
        let guard = owner.last_failure.lock().await;
        let mut tasks = Vec::new();
        for _ in 0..8 {
            tasks.push(tokio::spawn(async move {
                let deadline = tokio::time::Instant::now() + Duration::from_millis(40);
                let result = build_channel_until(addr, addr, deadline, Some(internode_rpc_timeout())).await;
                result.err().is_some_and(|error| {
                    error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::TimedOut)
                })
            }));
        }
        let completed = tokio::time::timeout(Duration::from_millis(250), async {
            for task in tasks {
                assert!(
                    task.await.expect("deadline waiter"),
                    "TLS02_INVARIANT wait and rebuild share a typed timeout"
                );
            }
        })
        .await;
        drop(guard);
        drop(owner);
        assert!(
            completed.is_ok(),
            "TLS02_INVARIANT eight waiters cannot accumulate eight connect timeouts"
        );
        assert!(
            !DIAL_LOCK_REGISTRY.lock().expect("dial registry").contains_key(addr),
            "TLS02_INVARIANT cancelled waiters release the lock registry"
        );
    }

    #[tokio::test]
    async fn concurrent_failed_dial_is_shared_only_with_registered_waiters() {
        // The kernel cannot establish a connection to destination port zero.
        let addr = "http://127.0.0.1:0";
        let owner = DialSlot::for_key(addr);
        let guard = owner.last_failure.lock().await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let mut first = std::pin::pin!(build_channel_until(addr, addr, deadline, None));
        let mut waiting = std::pin::pin!(build_channel_until(addr, addr, deadline, None));
        std::future::poll_fn(|cx| {
            assert!(first.as_mut().poll(cx).is_pending());
            assert!(waiting.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;

        drop(guard);
        assert!(first.await.is_err(), "the first dial must fail");
        let shared = waiting
            .await
            .map(drop)
            .expect_err("queued waiter must receive the completed dial failure");
        assert_eq!(shared.to_string(), "transport error: concurrent internode dial failed");
        assert_eq!(owner.completed_failures.load(Ordering::Acquire), 1, "one physical attempt for the cohort");

        let result = build_channel(addr, addr).await;
        assert!(result.is_err(), "the independent caller must run its own failed dial");
        assert_eq!(
            owner.completed_failures.load(Ordering::Acquire),
            2,
            "old failures cannot throttle a new caller"
        );
    }

    #[test]
    fn tls02_dial_registry_reclaims_unique_keys_and_preserves_live_lock_identity() {
        for index in 0..1000 {
            let key = format!("http://tls02-registry-{index}.invalid");
            let first = DialSlot::for_key(&key);
            let second = DialSlot::for_key(&key);
            assert!(Arc::ptr_eq(&first, &second), "TLS02_INVARIANT one live lock per cache key");
            drop(first);
            assert!(DIAL_LOCK_REGISTRY.lock().expect("dial registry").contains_key(&key));
            drop(second);
            assert!(
                !DIAL_LOCK_REGISTRY.lock().expect("dial registry").contains_key(&key),
                "TLS02_INVARIANT last owner removes its own weak entry"
            );
        }
    }

    #[test]
    fn tls02_dial_registry_old_destructor_keeps_replacement() {
        let key = "http://tls02-registry-replacement.invalid";
        let old = DialSlot::for_key(key);
        let replacement = Arc::new(DialSlot {
            key: key.to_owned(),
            last_failure: Arc::new(tokio::sync::Mutex::new(None)),
            completed_failures: AtomicUsize::new(0),
        });
        DIAL_LOCK_REGISTRY
            .lock()
            .expect("dial registry")
            .insert(key.to_owned(), Arc::downgrade(&replacement));

        drop(old);
        assert!(Arc::ptr_eq(&DialSlot::for_key(key), &replacement));
        drop(replacement);
        assert!(!DIAL_LOCK_REGISTRY.lock().expect("dial registry").contains_key(key));
    }

    #[test]
    fn enforce_tls_generation_cache_bound_evicts_when_retained_entries_still_full() {
        let mut cache = HashMap::new();
        for i in 0..TLS_GENERATION_CACHE_MAX_SIZE {
            cache.insert(format!("node-{i}"), 42);
        }

        enforce_tls_generation_cache_bound(&mut cache, 42, "new-node");
        assert_eq!(cache.len(), TLS_GENERATION_CACHE_MAX_SIZE - 1);
    }

    #[tokio::test]
    async fn evict_failed_connection_with_log_level_removes_cached_connection() {
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let addr = "http://evict-failed-connection-debug-test";
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        cache_connection(addr.to_string(), channel).await;

        evict_failed_connection_with_reason(addr, ChannelRebuildReason::TransportFailure, ConnectionEvictionLogLevel::Debug)
            .await;

        assert!(!rustfs_common::has_cached_connection(addr).await);
        assert_eq!(pending_channel_rebuild(addr), Some(ChannelRebuildReason::TransportFailure));
        clear_channel_rebuild(addr, ChannelRebuildReason::TransportFailure);
    }

    #[tokio::test]
    async fn evict_failed_connection_lock_timeout_preserves_isolated_bulk_channels() {
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_INTERNODE_CHANNEL_ISOLATION, Some("true")),
                (rustfs_config::ENV_INTERNODE_BULK_CHANNELS, Some("2")),
            ],
            async {
                let addr = "http://evict-lock-timeout-preserves-bulk-test:9000";
                let bulk0 = bulk_cache_key(addr, 0);
                let bulk1 = bulk_cache_key(addr, 1);

                for key in [addr, bulk0.as_str(), bulk1.as_str()] {
                    cache_connection(key.to_owned(), Endpoint::from_static("http://127.0.0.1:1").connect_lazy()).await;
                    assert!(rustfs_common::has_cached_connection(key).await);
                }

                evict_failed_connection_with_reason(addr, ChannelRebuildReason::LockTimeout, ConnectionEvictionLogLevel::Debug)
                    .await;

                assert!(
                    !rustfs_common::has_cached_connection(addr).await,
                    "LockTimeout must evict the cached control channel"
                );
                assert_eq!(pending_channel_rebuild(addr), Some(ChannelRebuildReason::LockTimeout));
                assert!(
                    rustfs_common::has_cached_connection(&bulk0).await,
                    "LockTimeout must preserve isolated bulk channel 0"
                );
                assert!(
                    rustfs_common::has_cached_connection(&bulk1).await,
                    "LockTimeout must preserve isolated bulk channel 1"
                );
                assert_eq!(pending_channel_rebuild(&bulk0), None);
                assert_eq!(pending_channel_rebuild(&bulk1), None);
                clear_channel_rebuild(addr, ChannelRebuildReason::LockTimeout);

                for reason in [ChannelRebuildReason::LockTransport, ChannelRebuildReason::TransportFailure] {
                    for key in [addr, bulk0.as_str(), bulk1.as_str()] {
                        cache_connection(key.to_owned(), Endpoint::from_static("http://127.0.0.1:1").connect_lazy()).await;
                    }
                    evict_failed_connection_with_reason(addr, reason, ConnectionEvictionLogLevel::Debug).await;

                    for key in [addr, bulk0.as_str(), bulk1.as_str()] {
                        assert!(
                            !rustfs_common::has_cached_connection(key).await,
                            "{reason:?} must evict both control and isolated bulk channels ({key})"
                        );
                        assert_eq!(pending_channel_rebuild(key), Some(reason));
                        clear_channel_rebuild(key, reason);
                    }
                }
            },
        )
        .await;
    }

    #[tokio::test]
    async fn evict_failed_connection_lock_timeout_does_not_mark_peer_offline() {
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        temp_env::async_with_vars([(rustfs_config::ENV_INTERNODE_OFFLINE_FAILURE_THRESHOLD, Some("2"))], async {
            let addr = "http://evict-lock-timeout-keeps-peer-online-test:9000";
            rustfs_io_metrics::internode_metrics::record_peer_reachable(addr);

            for _ in 0..4 {
                cache_connection(addr.to_owned(), Endpoint::from_static("http://127.0.0.1:1").connect_lazy()).await;
                evict_failed_connection_with_reason(addr, ChannelRebuildReason::LockTimeout, ConnectionEvictionLogLevel::Debug)
                    .await;
            }
            assert!(
                !rustfs_io_metrics::internode_metrics::cluster_peer_is_offline(addr),
                "repeated LockTimeout evictions must not mark the peer offline for data RPCs"
            );
            clear_channel_rebuild(addr, ChannelRebuildReason::LockTimeout);

            for _ in 0..2 {
                evict_failed_connection_with_reason(addr, ChannelRebuildReason::LockTransport, ConnectionEvictionLogLevel::Debug)
                    .await;
            }
            assert!(
                rustfs_io_metrics::internode_metrics::cluster_peer_is_offline(addr),
                "transport evictions must continue to advance the peer offline counter"
            );
            clear_channel_rebuild(addr, ChannelRebuildReason::LockTransport);
            rustfs_io_metrics::internode_metrics::record_peer_reachable(addr);
        })
        .await;
    }

    #[tokio::test]
    async fn channel_rebuild_reason_survives_until_replacement_is_published() {
        use tonic::codegen::tokio_stream::{StreamExt, wrappers::TcpListenerStream};
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind h2 peer");
        let addr = format!("http://{}", listener.local_addr().expect("peer address"));
        let accepted = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&accepted);
        let incoming = TcpListenerStream::new(listener).map(move |stream| {
            if stream.is_ok() {
                count.fetch_add(1, Ordering::SeqCst);
            }
            stream
        });
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_routes(tonic::service::Routes::default())
                .serve_with_incoming(incoming)
                .await
        });

        build_channel(&addr, &addr).await.expect("initial channel");
        evict_failed_connection_with_reason(&addr, ChannelRebuildReason::OperationTimeout, ConnectionEvictionLogLevel::Debug)
            .await;
        assert_eq!(pending_channel_rebuild(&addr), Some(ChannelRebuildReason::OperationTimeout));
        build_channel(&addr, &addr).await.expect("replacement channel");
        assert_eq!(pending_channel_rebuild(&addr), None);
        tokio::time::timeout(Duration::from_secs(1), async {
            while accepted.load(Ordering::SeqCst) < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("peer accepts replacement connection");
        evict_cached_channel(&addr, ConnectionEvictionLogLevel::Debug).await;
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn connection_generation_advances_on_tonic_transparent_reconnect() {
        use tonic::codegen::tokio_stream::wrappers::TcpListenerStream;

        async fn serve_until_shutdown(
            listener: std::net::TcpListener,
            shutdown: tokio::sync::oneshot::Receiver<()>,
        ) -> Result<(), tonic::transport::Error> {
            let listener = tokio::net::TcpListener::from_std(listener).expect("tokio listener from nonblocking socket");
            tonic::transport::Server::builder()
                .add_routes(tonic::service::Routes::default())
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = shutdown.await;
                })
                .await
        }

        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind reconnect peer");
        listener.set_nonblocking(true).expect("nonblocking reconnect peer");
        let first_listener = listener.try_clone().expect("clone first reconnect listener");
        let second_listener = listener.try_clone().expect("clone second reconnect listener");
        let addr = format!("http://{}", listener.local_addr().expect("reconnect peer address"));
        drop(listener);

        let (first_shutdown, first_stopped) = tokio::sync::oneshot::channel();
        let first_server = tokio::spawn(serve_until_shutdown(first_listener, first_stopped));
        let channel = build_channel(&addr, &addr).await.expect("initial tracked channel");
        let first = channel.connection_snapshot().expect("initial physical generation");
        let mut client = NodeServiceClient::new(channel.clone());
        let first_status = client
            .ping(proto_gen::node_service::PingRequest::default())
            .await
            .expect_err("empty router response");
        assert_eq!(first_status.code(), tonic::Code::Unimplemented);

        first_shutdown.send(()).expect("stop first reconnect server");
        tokio::time::timeout(Duration::from_secs(3), first_server)
            .await
            .expect("first reconnect server stops")
            .expect("first reconnect server task")
            .expect("first reconnect server result");

        let (second_shutdown, second_stopped) = tokio::sync::oneshot::channel();
        let second_server = tokio::spawn(serve_until_shutdown(second_listener, second_stopped));
        let second_status =
            tokio::time::timeout(Duration::from_secs(3), client.ping(proto_gen::node_service::PingRequest::default()))
                .await
                .expect("transparent reconnect completes")
                .expect_err("empty replacement router response");
        assert_eq!(second_status.code(), tonic::Code::Unimplemented);
        let second = channel.connection_snapshot().expect("replacement physical generation");
        assert_eq!(first.channel_id, second.channel_id);
        assert_ne!(first.generation, second.generation);

        second_shutdown.send(()).expect("stop replacement reconnect server");
        tokio::time::timeout(Duration::from_secs(3), second_server)
            .await
            .expect("replacement reconnect server stops")
            .expect("replacement reconnect server task")
            .expect("replacement reconnect server result");
        evict_cached_channel(&addr, ConnectionEvictionLogLevel::Debug).await;
    }

    #[tokio::test]
    async fn cache_redials_a_channel_whose_peer_closed_its_transport() {
        use tonic::codegen::tokio_stream::wrappers::TcpListenerStream;

        async fn serve_until_shutdown(
            listener: std::net::TcpListener,
            shutdown: tokio::sync::oneshot::Receiver<()>,
        ) -> Result<(), tonic::transport::Error> {
            let listener = tokio::net::TcpListener::from_std(listener).expect("tokio listener from nonblocking socket");
            tonic::transport::Server::builder()
                .add_routes(tonic::service::Routes::default())
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = shutdown.await;
                })
                .await
        }

        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind closing peer");
        listener.set_nonblocking(true).expect("nonblocking closing peer");
        let first_listener = listener.try_clone().expect("clone first peer listener");
        let second_listener = listener.try_clone().expect("clone second peer listener");
        let addr = format!("http://{}", listener.local_addr().expect("closing peer address"));
        drop(listener);

        let (first_shutdown, first_stopped) = tokio::sync::oneshot::channel();
        let first_server = tokio::spawn(serve_until_shutdown(first_listener, first_stopped));
        let first = get_internode_channel_for_class(&addr, ChannelClass::Control)
            .await
            .expect("first cached channel");
        let first_state = first.connection_state().expect("cached channels are tracked");
        let status = NodeServiceClient::new(first.clone())
            .ping(proto_gen::node_service::PingRequest::default())
            .await
            .expect_err("empty router response");
        assert_eq!(status.code(), tonic::Code::Unimplemented);

        first_shutdown.send(()).expect("stop first peer");
        tokio::time::timeout(Duration::from_secs(3), first_server)
            .await
            .expect("first peer stops")
            .expect("first peer task")
            .expect("first peer result");
        tokio::time::timeout(Duration::from_secs(3), async {
            while !first_state.transport_closed() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the client should observe that the stopped peer closed its transport");

        let (second_shutdown, second_stopped) = tokio::sync::oneshot::channel();
        let second_server = tokio::spawn(serve_until_shutdown(second_listener, second_stopped));
        let second = tokio::time::timeout(Duration::from_secs(3), get_internode_channel_for_class(&addr, ChannelClass::Control))
            .await
            .expect("the cache lookup completes")
            .expect("replacement channel");
        let second_state = second.connection_state().expect("cached channels are tracked");
        assert_ne!(
            second_state.channel_id(),
            first_state.channel_id(),
            "the cache returned a channel whose peer closed its transport; its next RPC would reconnect after dispatch"
        );
        assert!(!second_state.transport_closed(), "the replacement must hold an open transport");

        second_shutdown.send(()).expect("stop second peer");
        tokio::time::timeout(Duration::from_secs(3), second_server)
            .await
            .expect("second peer stops")
            .expect("second peer task")
            .expect("second peer result");
        evict_cached_channel(&addr, ConnectionEvictionLogLevel::Debug).await;
    }

    /// Bind `addr` without accepting and fill its accept queue: Linux then drops every new SYN,
    /// as a Docker Swarm virtual IP does once its task has stopped (rustfs#9586).
    #[cfg(target_os = "linux")]
    async fn unanswered_address(addr: std::net::SocketAddr) -> (tokio::net::TcpListener, tokio::net::TcpStream) {
        let socket = tokio::net::TcpSocket::new_v4().expect("unanswered socket");
        socket.set_reuseaddr(true).expect("reuse the peer port");
        socket.bind(addr).expect("bind the peer port");
        let listener = socket.listen(0).expect("listen without accepting");
        let queued = tokio::net::TcpStream::connect(addr)
            .await
            .expect("one connection fills the accept queue");
        assert!(
            tokio::time::timeout(Duration::from_millis(200), tokio::net::TcpStream::connect(addr))
                .await
                .is_err(),
            "a full accept queue must leave new connection attempts unanswered (net.ipv4.tcp_abort_on_overflow=0)"
        );
        (listener, queued)
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn redials_after_a_peer_closed_its_connections_fail_within_the_redial_timeout() {
        use tonic::codegen::tokio_stream::wrappers::TcpListenerStream;

        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind closing peer");
        let socket_addr = listener.local_addr().expect("closing peer address");
        let addr = format!("http://{socket_addr}");
        let (shutdown, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_routes(tonic::service::Routes::default())
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
        });
        let channel = get_internode_channel_for_class(&addr, ChannelClass::Control)
            .await
            .expect("first cached channel");
        let state = channel.connection_state().expect("cached channels are tracked");
        let status = NodeServiceClient::new(channel.clone())
            .ping(proto_gen::node_service::PingRequest::default())
            .await
            .expect_err("empty router response");
        assert_eq!(status.code(), tonic::Code::Unimplemented);

        shutdown.send(()).expect("stop peer");
        tokio::time::timeout(Duration::from_secs(3), server)
            .await
            .expect("peer stops")
            .expect("peer task")
            .expect("peer result");
        tokio::time::timeout(Duration::from_secs(3), async {
            while !state.transport_closed() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the client should observe that the stopped peer closed its transport");
        let (_unanswered, _queued) = unanswered_address(socket_addr).await;

        // RPCs that already hold the channel reconnect inside tonic, one connect attempt each.
        let mut held = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let mut client = NodeServiceClient::new(channel.clone());
            held.spawn(async move { client.ping(proto_gen::node_service::PingRequest::default()).await });
        }
        let held = tokio::time::timeout(Duration::from_millis(1500), held.join_all())
            .await
            .expect("queued RPCs on a held channel each waited for the full connect timeout");
        assert!(held.iter().all(Result::is_err), "a peer that drops new connections cannot answer");

        // A caller that asks the cache dials again under the same bound.
        let redial =
            tokio::time::timeout(Duration::from_millis(1500), get_internode_channel_for_class(&addr, ChannelClass::Control))
                .await
                .expect("the cache redial waited for the full connect timeout");
        assert!(redial.is_err(), "a peer that drops new connections cannot be dialed");
        evict_cached_channel(&addr, ConnectionEvictionLogLevel::Debug).await;
        clear_connection_lost(&addr);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_dial_whose_caller_deadline_expired_still_reports_its_failure() {
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve a port");
        let socket_addr = probe.local_addr().expect("reserved address");
        drop(probe);
        let (_unanswered, _queued) = unanswered_address(socket_addr).await;
        let addr = format!("http://{socket_addr}");
        temp_env::async_with_vars([(rustfs_config::ENV_INTERNODE_CONNECT_TIMEOUT_SECS, Some("1"))], async {
            let errors_before = runtime_sources::grpc_dial_errors_total();
            let first = build_channel_until(&addr, &addr, tokio::time::Instant::now() + Duration::from_millis(100), None).await;
            assert!(
                first
                    .err()
                    .and_then(|error| error.downcast_ref::<std::io::Error>().map(std::io::Error::kind))
                    == Some(std::io::ErrorKind::TimedOut),
                "the first caller gives up at its own deadline"
            );

            let second = tokio::time::timeout(
                Duration::from_secs(3),
                build_channel_until(&addr, &addr, tokio::time::Instant::now() + Duration::from_secs(3), None),
            )
            .await
            .expect("the second caller is bounded by the connect timeout")
            .map(drop)
            .expect_err("a peer that drops new connections cannot be dialed");
            assert_eq!(
                second.to_string(),
                "transport error: concurrent internode dial failed",
                "the attempt of a caller whose deadline expired must still report its failure to later waiters"
            );
            assert_eq!(
                runtime_sources::grpc_dial_errors_total() - errors_before,
                1,
                "both callers share one physical attempt"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn overlapping_publication_consumes_pending_rebuild_reason_on_cache_hit() {
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let addr = "http://overlapping-rebuild-publication.invalid:9000";
        cache_connection(addr.to_owned(), Endpoint::from_static("http://127.0.0.1:1").connect_lazy()).await;
        mark_channel_rebuild(addr, ChannelRebuildReason::TransportFailure);
        build_channel(addr, addr).await.expect("cache hit completes pending rebuild");
        assert_eq!(pending_channel_rebuild(addr), None);
        evict_cached_channel(addr, ConnectionEvictionLogLevel::Debug).await;
    }

    #[tokio::test]
    async fn concurrent_cache_hits_consume_one_rebuild_reason_once() {
        let addr = "http://concurrent-rebuild-publication.invalid:9000";
        mark_channel_rebuild(addr, ChannelRebuildReason::TransportFailure);

        let mut hits = Vec::new();
        for _ in 0..32 {
            hits.push(tokio::spawn(async move { complete_pending_rebuild_on_cache_hit(addr, addr) }));
        }

        let mut completed = 0;
        for hit in hits {
            completed += usize::from(hit.await.expect("cache-hit attribution task"));
        }
        assert_eq!(completed, 1);
        assert_eq!(pending_channel_rebuild(addr), None);
    }

    #[test]
    fn bulk_cache_key_is_distinct_and_cannot_collide_with_control_key() {
        let addr = "https://node-a:9000";
        let k0 = bulk_cache_key(addr, 0);
        let k1 = bulk_cache_key(addr, 1);
        assert_ne!(k0, k1);
        assert_ne!(k0, addr);
        assert!(k0.starts_with(addr));
        // The NUL separator cannot appear in a URL, so a bulk key never equals a real address.
        assert!(k0.contains('\u{0}'));
    }

    #[test]
    fn bulk_channel_pool_size_is_at_least_one() {
        // Even without env configuration the pool size is clamped to a usable minimum.
        assert!(bulk_channel_pool_size() >= 1);
    }

    #[test]
    fn bulk_round_robin_is_independent_for_interleaved_peers() {
        let cursors = BulkChannelCursors::default();
        for round in 0..12 {
            for peer in ["peer-a", "peer-b"] {
                assert_eq!(cursors.for_peer(peer).next(2), round % 2, "each peer must use both slots");
            }
        }
    }

    #[test]
    fn bulk_round_robin_balances_concurrent_acquisitions() {
        let cursors = Arc::new(BulkChannelCursors::default());
        let tasks = (0..8)
            .map(|_| {
                let cursors = Arc::clone(&cursors);
                std::thread::spawn(move || {
                    let mut counts = [[0; 4]; 2];
                    for _ in 0..100 {
                        for (peer, counts) in ["peer-a", "peer-b"].into_iter().zip(&mut counts) {
                            counts[cursors.for_peer(peer).next(4)] += 1;
                        }
                    }
                    counts
                })
            })
            .collect::<Vec<_>>();
        let mut total = [[0; 4]; 2];
        for task in tasks {
            for (total, counts) in total.iter_mut().zip(task.join().expect("selection worker")) {
                for (total, count) in total.iter_mut().zip(counts) {
                    *total += count;
                }
            }
        }
        assert_eq!(total, [[200; 4]; 2]);
    }

    #[test]
    fn bulk_round_robin_bounds_retired_peer_bookkeeping() {
        let cursors = BulkChannelCursors::default();
        for index in 0..BULK_CHANNEL_CURSOR_CACHE_CAPACITY * 3 {
            assert_eq!(cursors.for_peer(&format!("peer-{index}")).next(2), 0);
        }
        assert_eq!(cursors.peers.read().expect("cursor cache").len(), BULK_CHANNEL_CURSOR_CACHE_CAPACITY);
        assert_eq!(cursors.for_peer("current-peer").next(2), 0);
        assert_eq!(cursors.for_peer("current-peer").next(2), 1);
    }

    #[test]
    fn bulk_pool_hits_borrow_stable_keys_and_large_pools_remain_bounded() {
        let cursors = BulkChannelCursors::default();
        let peer = cursors.for_peer("https://peer.example:9000");
        let same_peer = cursors.for_peer("https://peer.example:9000");
        assert!(Arc::ptr_eq(&peer, &same_peer));
        for index in 0..BULK_CHANNEL_CACHED_KEYS {
            let first = peer.cache_key("https://peer.example:9000", index);
            let second = same_peer.cache_key("https://peer.example:9000", index);
            assert!(matches!(first, Cow::Borrowed(_)));
            assert_eq!(first, bulk_cache_key("https://peer.example:9000", index));
            assert_eq!(first.as_ptr(), second.as_ptr(), "cache hits reuse the established key allocation");
        }
        let key = peer.cache_key("https://peer.example:9000", usize::MAX - 1);
        assert!(matches!(key, Cow::Owned(_)));
        assert_eq!(key, bulk_cache_key("https://peer.example:9000", usize::MAX - 1));
        assert_eq!(peer.keys.len(), BULK_CHANNEL_CACHED_KEYS);
        for (sequence, size) in [1, 2, 4, usize::MAX, 2].into_iter().enumerate() {
            assert_eq!(peer.next(size), sequence % size, "pool changes preserve the peer's selection sequence");
        }
    }

    #[test]
    fn grpc_receive_windows_reject_overflow_and_preserve_library_default() {
        assert_eq!(checked_rpc_window(None).expect("unset window"), None);
        assert_eq!(checked_rpc_window(Some(0)).expect("default window"), None);
        assert_eq!(checked_rpc_window(Some(1)).expect("minimum window"), Some(1));
        assert_eq!(checked_rpc_window(Some(0x7fff_ffff)).expect("maximum window"), Some(0x7fff_ffff));
        assert_eq!(
            checked_rpc_window(Some(0x8000_0000)).expect_err("overflow window").kind(),
            std::io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn grpc_bulk_capacity_rejects_overflow_and_normalizes_zero() {
        assert_eq!(checked_rpc_capacity(0).expect("minimum capacity"), 1);
        assert_eq!(checked_rpc_capacity(64).expect("default concurrency"), 64);
        assert_eq!(checked_rpc_capacity(1024).expect("default buffer"), 1024);
        assert_eq!(
            checked_rpc_capacity(usize::MAX).expect_err("oversized capacity").kind(),
            std::io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn rename_stream_uses_isolated_channel_only_with_matching_windows() {
        use rustfs_config::{
            ENV_INTERNODE_BULK_HTTP2_CONN_WINDOW_SIZE as conn, ENV_INTERNODE_BULK_HTTP2_STREAM_WINDOW_SIZE as stream,
            ENV_INTERNODE_CHANNEL_ISOLATION as isolation, ENV_INTERNODE_RPC_HTTP2_CONN_WINDOW_SIZE as base_conn,
            ENV_INTERNODE_RPC_HTTP2_STREAM_WINDOW_SIZE as base_stream,
        };
        for (on, s, c, expected) in [
            ("true", None, None, ChannelClass::Bulk),
            ("false", None, None, ChannelClass::Control),
            ("true", Some("0"), None, ChannelClass::Control),
            ("true", None, Some("8388608"), ChannelClass::Control),
            ("true", Some("1048576"), Some("2097152"), ChannelClass::Bulk),
        ] {
            temp_env::with_vars(
                [
                    (isolation, Some(on)),
                    (base_stream, Some("1048576")),
                    (base_conn, Some("2097152")),
                    (stream, s),
                    (conn, c),
                ],
                || assert_eq!(rename_stream_channel_class(), expected),
            );
        }
    }

    #[test]
    fn grpc_bulk_windows_inherit_legacy_settings_and_allow_library_default() {
        let name = rustfs_config::ENV_INTERNODE_BULK_HTTP2_CONN_WINDOW_SIZE;
        for (setting, expected) in [(None, Some(2097152)), (Some("0"), None), (Some("8388608"), Some(8388608))] {
            temp_env::with_var(name, setting, || {
                assert_eq!(
                    checked_rpc_window(bulk_window_override(name, Some(2097152))).expect("valid bulk window"),
                    expected
                );
            });
        }
    }

    #[tokio::test]
    async fn tls02_cache_hits_allow_concurrent_generation_readers() {
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let addr = "https://tls02-shared-cache.invalid:9000";
        let generation = runtime_sources::outbound_tls_generation();
        let channel = tracked_test_channel(Endpoint::from_static("http://127.0.0.1:1").connect_lazy());
        assert!(cache_dialed_channel(addr, addr, &channel, Some(generation)).await);
        let generations = TLS_GENERATION_CACHE.read().await;
        let cached = tokio::time::timeout(Duration::from_secs(1), cached_channel_for_tls_generation(addr, addr))
            .await
            .expect("cache hit must not acquire an exclusive generation lock");
        assert!(cached.is_some());
        drop(generations);
        evict_connection_with_log_level(addr, ConnectionEvictionLogLevel::Debug).await;
        TLS_GENERATION_CACHE.write().await.remove(addr);
    }

    #[tokio::test]
    async fn tls02_eviction_cannot_remove_a_replacement_generation() {
        use std::future::Future;
        use std::task::{Context, Waker};
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let addr = "https://tls02-replacement-race.invalid:9000";
        let generation = runtime_sources::outbound_tls_generation();
        let channel = tracked_test_channel(Endpoint::from_static("http://127.0.0.1:1").connect_lazy());
        assert!(cache_dialed_channel(addr, addr, &channel, Some(generation)).await);

        // Pause eviction on generation metadata. It must retain the cached channel until it
        // owns that metadata, then allow the queued replacement to publish a matching pair.
        let generations = TLS_GENERATION_CACHE.read().await;
        let mut eviction = Box::pin(evict_failed_connection_with_log_level(addr, ConnectionEvictionLogLevel::Debug));
        let mut replacement = Box::pin(cache_dialed_channel(addr, addr, &channel, Some(generation)));
        let mut context = Context::from_waker(Waker::noop());
        assert!(eviction.as_mut().poll(&mut context).is_pending());
        assert!(replacement.as_mut().poll(&mut context).is_pending());
        assert!(
            rustfs_common::has_cached_connection(addr).await,
            "eviction must acquire generation metadata before removing the channel"
        );
        drop(generations);
        let (_, published) = tokio::time::timeout(Duration::from_secs(1), async { tokio::join!(eviction, replacement) })
            .await
            .expect("eviction and replacement must make progress");
        assert!(published);
        assert!(
            cached_channel_for_tls_generation(addr, addr).await.is_some(),
            "replacement keeps its TLS generation"
        );
        evict_failed_connection_with_log_level(addr, ConnectionEvictionLogLevel::Debug).await;
    }

    #[tokio::test]
    async fn bulk_pool_interleaving_reuses_two_real_connections_per_peer() {
        use tonic::codegen::tokio_stream::{StreamExt, wrappers::TcpListenerStream};
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_INTERNODE_CHANNEL_ISOLATION, Some("true")),
                (rustfs_config::ENV_INTERNODE_BULK_CHANNELS, Some("2")),
                (rustfs_config::ENV_INTERNODE_BULK_HTTP2_CONN_WINDOW_SIZE, Some("8388608")),
                (rustfs_config::ENV_INTERNODE_BULK_CONCURRENCY_LIMIT, Some("2")),
                (rustfs_config::ENV_INTERNODE_BULK_BUFFER_SIZE, Some("4")),
            ],
            async {
                let mut peers = Vec::new();
                for _ in 0..2 {
                    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind peer");
                    let addr = format!("http://{}", listener.local_addr().expect("peer address"));
                    let accepted = Arc::new(AtomicUsize::new(0));
                    let changed = Arc::new(tokio::sync::Notify::new());
                    let count = Arc::clone(&accepted);
                    let notify = Arc::clone(&changed);
                    let incoming = TcpListenerStream::new(listener).map(move |stream| {
                        if stream.is_ok() {
                            count.fetch_add(1, Ordering::SeqCst);
                            notify.notify_one();
                        }
                        stream
                    });
                    let task = tokio::spawn(async move {
                        tonic::transport::Server::builder()
                            .add_routes(tonic::service::Routes::default())
                            .serve_with_incoming(incoming)
                            .await
                    });
                    peers.push((addr, accepted, changed, task));
                }
                for _ in 0..8 {
                    for (addr, _, _, _) in &peers {
                        get_channel_for_class(addr, ChannelClass::Bulk).await.expect("bulk channel");
                    }
                }
                for (addr, accepted, changed, task) in peers {
                    get_channel_for_class(&addr, ChannelClass::Control)
                        .await
                        .expect("control channel");
                    tokio::time::timeout(Duration::from_secs(2), async {
                        while accepted.load(Ordering::SeqCst) < 3 {
                            changed.notified().await;
                        }
                    })
                    .await
                    .expect("server accepts all three pooled sockets");
                    assert_eq!(accepted.load(Ordering::SeqCst), 3, "two bulk connections plus one control connection");
                    for key in [addr.clone(), bulk_cache_key(&addr, 0), bulk_cache_key(&addr, 1)] {
                        assert!(rustfs_common::has_cached_connection(&key).await);
                        evict_connection_with_log_level(&key, ConnectionEvictionLogLevel::Debug).await;
                    }
                    task.abort();
                    let _ = task.await;
                }
            },
        )
        .await;
    }

    #[tokio::test]
    async fn prewarm_channel_class_reuses_legacy_cache_when_isolation_is_disabled() {
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        let addr = "http://prewarm-legacy-cache.invalid:9000";
        cache_connection(addr.to_owned(), Endpoint::from_static("http://127.0.0.1:1").connect_lazy()).await;

        temp_env::async_with_vars([(rustfs_config::ENV_INTERNODE_CHANNEL_ISOLATION, Some("false"))], async {
            prewarm_channel_class(addr, ChannelClass::Control)
                .await
                .expect("control prewarm cache hit");
            prewarm_channel_class(addr, ChannelClass::Bulk)
                .await
                .expect("bulk prewarm reuses legacy cache");
            assert!(rustfs_common::has_cached_connection(addr).await);
        })
        .await;

        evict_connection_with_log_level(addr, ConnectionEvictionLogLevel::Debug).await;
    }

    #[tokio::test]
    async fn invalid_bulk_window_fails_before_dial_and_control_keeps_its_settings() {
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        temp_env::async_with_vars(
            [(rustfs_config::ENV_INTERNODE_BULK_HTTP2_STREAM_WINDOW_SIZE, Some("4294967295"))],
            async {
                let addr = "http://127.0.0.1:1";
                let error = dial_channel(addr, &bulk_cache_key(addr, 0), Some(Duration::from_secs(1)))
                    .await
                    .expect_err("reject overflowing bulk window");
                assert_eq!(
                    error
                        .downcast_ref::<std::io::Error>()
                        .expect("typed configuration error")
                        .kind(),
                    std::io::ErrorKind::InvalidInput
                );
                assert_eq!(
                    checked_rpc_window(internode_rpc_http2_stream_window()).expect("control setting"),
                    Some(rustfs_config::DEFAULT_INTERNODE_RPC_HTTP2_STREAM_WINDOW_SIZE)
                );
            },
        )
        .await;
    }

    #[test]
    fn internode_rpc_msgpack_only_reuses_cached_env_until_reset() {
        let _guard = INTERNODE_RPC_MSGPACK_ONLY_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());

        reset_internode_rpc_msgpack_only_cache();

        temp_env::with_vars(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, Some("true")),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, Some("true")),
            ],
            || {
                assert!(internode_rpc_msgpack_only());
            },
        );

        temp_env::with_vars(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, None::<&str>),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, None::<&str>),
            ],
            || {
                assert!(internode_rpc_msgpack_only(), "cached value should avoid repeated env reads");
                reset_internode_rpc_msgpack_only_cache();
                assert!(!internode_rpc_msgpack_only(), "reset must reload current env values");
            },
        );

        reset_internode_rpc_msgpack_only_cache();
    }

    #[test]
    fn internode_rpc_msgpack_only_requires_request_and_fleet_confirmation() {
        let _guard = INTERNODE_RPC_MSGPACK_ONLY_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());

        for (requested, fleet_confirmed, expected) in [
            (None, None, false),
            (Some("true"), None, false),
            (None, Some("true"), false),
            (Some("true"), Some("false"), false),
            (Some("false"), Some("true"), false),
            (Some("true"), Some("true"), true),
        ] {
            reset_internode_rpc_msgpack_only_cache();
            temp_env::with_vars(
                [
                    (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, requested),
                    (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, fleet_confirmed),
                ],
                || {
                    assert_eq!(internode_rpc_msgpack_only(), expected);
                },
            );
        }

        reset_internode_rpc_msgpack_only_cache();
    }

    #[test]
    fn internode_rpc_msgpack_peer_capability_requires_request_and_peer_gate() {
        let _guard = INTERNODE_RPC_MSGPACK_ONLY_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());

        for (requested, peer_capability, expected) in [
            (None, None, false),
            (Some("true"), None, false),
            (None, Some("true"), false),
            (Some("true"), Some("false"), false),
            (Some("false"), Some("true"), false),
            (Some("true"), Some("true"), true),
        ] {
            reset_internode_rpc_msgpack_only_cache();
            temp_env::with_vars(
                [
                    (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, requested),
                    (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_PEER_CAPABILITY, peer_capability),
                ],
                || {
                    assert_eq!(internode_rpc_msgpack_peer_capability_enabled(), expected);
                },
            );
        }

        reset_internode_rpc_msgpack_only_cache();
    }

    #[tokio::test]
    async fn get_channel_for_class_bulk_reuses_control_cache_when_isolation_disabled() {
        let _test_guard = TLS02_TEST_LOCK.lock().await;
        temp_env::async_with_vars([(rustfs_config::ENV_INTERNODE_CHANNEL_ISOLATION, Some("false"))], async {
            // When isolation is explicitly disabled, a Bulk request must reuse the control channel
            // keyed by the bare address and must NOT create a separate bulk-keyed entry.
            let addr = "http://get-channel-isolation-off-test";
            let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
            cache_connection(addr.to_string(), channel).await;

            let acquired = get_channel_for_class(addr, ChannelClass::Bulk).await;
            assert!(acquired.is_ok());
            assert!(!rustfs_common::has_cached_connection(&bulk_cache_key(addr, 0)).await);

            evict_failed_connection_with_log_level(addr, ConnectionEvictionLogLevel::Debug).await;
        })
        .await;
    }

    #[test]
    fn eviction_log_rate_limiter_coalesces_within_window_emits_suppressed_count_and_bounds_size() {
        let mut limiter = EvictionLogRateLimiter::new(Duration::from_secs(5), 3);
        let t0 = Instant::now();

        // Immediate emission on first occurrence.
        assert_eq!(
            limiter.check_at("http://node1:9000", ChannelRebuildReason::RpcFailure, t0),
            EvictionLogDecision::Emit { suppressed: 0 }
        );
        // Repeated identical (addr, reason) within the 5s window is suppressed.
        assert_eq!(
            limiter.check_at("http://node1:9000", ChannelRebuildReason::RpcFailure, t0 + Duration::from_secs(1)),
            EvictionLogDecision::Suppress
        );
        assert_eq!(
            limiter.check_at("http://node1:9000", ChannelRebuildReason::RpcFailure, t0 + Duration::from_secs(4)),
            EvictionLogDecision::Suppress
        );
        // Distinct reason or distinct peer still emits immediately.
        assert_eq!(
            limiter.check_at("http://node1:9000", ChannelRebuildReason::OperationTimeout, t0 + Duration::from_secs(2)),
            EvictionLogDecision::Emit { suppressed: 0 }
        );
        assert_eq!(
            limiter.check_at("http://node2:9000", ChannelRebuildReason::RpcFailure, t0 + Duration::from_secs(3)),
            EvictionLogDecision::Emit { suppressed: 0 }
        );
        assert_eq!(limiter.len(), 3);

        // Once the window elapses, re-emission carries the exact suppressed count and resets it.
        assert_eq!(
            limiter.check_at("http://node1:9000", ChannelRebuildReason::RpcFailure, t0 + Duration::from_secs(5)),
            EvictionLogDecision::Emit { suppressed: 2 }
        );
        assert_eq!(
            limiter.check_at("http://node1:9000", ChannelRebuildReason::RpcFailure, t0 + Duration::from_secs(6)),
            EvictionLogDecision::Suppress
        );
        assert_eq!(
            limiter.check_at("http://node1:9000", ChannelRebuildReason::RpcFailure, t0 + Duration::from_secs(10)),
            EvictionLogDecision::Emit { suppressed: 1 }
        );

        // Exceeding max_entries keeps map cardinality strictly bounded.
        let t_burst = t0 + Duration::from_secs(11);
        for idx in 0..20 {
            let addr = format!("http://burst-node-{idx}:9000");
            assert_eq!(
                limiter.check_at(&addr, ChannelRebuildReason::TransportFailure, t_burst),
                EvictionLogDecision::Emit { suppressed: 0 }
            );
            assert!(
                limiter.len() <= 3,
                "eviction log limiter must stay bounded at max_entries=3, got {}",
                limiter.len()
            );
        }
    }

    #[tokio::test]
    async fn evict_failed_connection_with_reason_still_evicts_every_time_when_log_suppressed() {
        use tracing::{Event, Level, Subscriber, instrument::WithSubscriber as _};
        use tracing_subscriber::{Layer, Registry, layer::Context as LayerContext, layer::SubscriberExt};

        struct WarnCountLayer(Arc<StdMutex<usize>>);

        impl<S: Subscriber> Layer<S> for WarnCountLayer {
            fn on_event(&self, event: &Event<'_>, _ctx: LayerContext<'_, S>) {
                if *event.metadata().level() == Level::WARN {
                    *self.0.lock().expect("warn count lock") += 1;
                }
            }
        }

        let addr = format!("http://evict-suppressed-{}.local:9000", Uuid::new_v4());
        let endpoint = Endpoint::from_shared(addr.clone()).expect("valid endpoint");
        let warn_count = Arc::new(StdMutex::new(0usize));

        cache_connection(addr.clone(), endpoint.connect_lazy()).await;
        assert!(rustfs_common::cached_connection(&addr).await.is_some());
        evict_failed_connection_with_reason(&addr, ChannelRebuildReason::RpcFailure, ConnectionEvictionLogLevel::Warn)
            .with_subscriber(Registry::default().with(WarnCountLayer(Arc::clone(&warn_count))))
            .await;
        assert!(
            rustfs_common::cached_connection(&addr).await.is_none(),
            "first eviction must remove cached channel immediately"
        );
        assert_eq!(*warn_count.lock().expect("warn count lock"), 1);

        // Re-populate immediately within the 5s log suppression window and evict again.
        cache_connection(addr.clone(), endpoint.connect_lazy()).await;
        assert!(rustfs_common::cached_connection(&addr).await.is_some());
        evict_failed_connection_with_reason(&addr, ChannelRebuildReason::RpcFailure, ConnectionEvictionLogLevel::Warn)
            .with_subscriber(Registry::default().with(WarnCountLayer(Arc::clone(&warn_count))))
            .await;
        assert!(
            rustfs_common::cached_connection(&addr).await.is_none(),
            "suppressed eviction log must never skip actual channel eviction"
        );
        assert_eq!(
            *warn_count.lock().expect("warn count lock"),
            1,
            "second eviction within the 5s window should suppress duplicate WARN log"
        );
    }
}

#[cfg(test)]
mod lock_release_tests {
    use super::proto_gen::node_service::{GenerallyLockResponse, GenerallyLockResult, LockAcquireStatus, LockReleaseStatus};
    use prost::Message;

    /// The release response schema before structured outcomes were added.
    #[derive(Clone, PartialEq, Message)]
    struct LegacyReleaseResponse {
        #[prost(bool, tag = "1")]
        success: bool,
        #[prost(string, optional, tag = "2")]
        error_info: Option<String>,
        #[prost(string, optional, tag = "3")]
        lock_info: Option<String>,
    }

    #[test]
    fn legacy_release_response_does_not_confirm_absence() {
        let legacy = LegacyReleaseResponse {
            success: false,
            error_info: Some("lock not found for release".to_string()),
            lock_info: None,
        };
        let encoded = legacy.encode_to_vec();
        let response = GenerallyLockResponse::decode(encoded.as_slice()).expect("decode legacy release response");
        let result = GenerallyLockResult::decode(encoded.as_slice()).expect("decode legacy batch entry");
        assert!(!response.success);
        assert_eq!(response.error_info, legacy.error_info);
        assert_eq!(response.release_status(), LockReleaseStatus::Unspecified);
        assert_eq!(result.release_status(), LockReleaseStatus::Unspecified);
    }

    #[test]
    fn structured_release_results_preserve_legacy_success_and_failure() {
        for (status, success, error) in [
            (LockReleaseStatus::Released, true, None),
            (LockReleaseStatus::AlreadyAbsent, false, Some("lock not found for release".to_string())),
        ] {
            let response = GenerallyLockResponse {
                success,
                error_info: error.clone(),
                lock_info: None,
                release_status: status.into(),
                cache_fence_stamp: None,
            };
            let result = GenerallyLockResult {
                success,
                error_info: error.clone(),
                lock_info: None,
                release_status: status.into(),
                ..Default::default()
            };
            for encoded in [response.encode_to_vec(), result.encode_to_vec()] {
                let legacy = LegacyReleaseResponse::decode(encoded.as_slice()).expect("old peer ignores additive outcome");
                assert_eq!(legacy.success, success);
                assert_eq!(legacy.error_info, error);
                assert!(legacy.lock_info.is_none());
            }
        }
    }

    #[test]
    fn batch_acquire_outcomes_are_additive_and_preserve_legacy_grants() {
        for success in [false, true] {
            let legacy = LegacyReleaseResponse {
                success,
                error_info: (!success).then(|| "legacy failure".to_string()),
                lock_info: None,
            };
            let result = GenerallyLockResult::decode(legacy.encode_to_vec().as_slice()).expect("decode legacy acquire");
            assert_eq!(result.success, success);
            assert_eq!(result.acquire_status(), LockAcquireStatus::Unspecified);
        }
        for status in [LockAcquireStatus::RetryableNoGrant, LockAcquireStatus::RejectedNoGrant] {
            let result = GenerallyLockResult {
                success: false,
                error_info: Some("not granted".to_string()),
                acquire_status: status.into(),
                ..Default::default()
            };
            let legacy = LegacyReleaseResponse::decode(result.encode_to_vec().as_slice()).expect("decode additive acquire");
            assert!(!legacy.success);
            assert_eq!(legacy.error_info, result.error_info);
            let single =
                GenerallyLockResponse::decode(result.encode_to_vec().as_slice()).expect("single schema ignores batch field");
            assert_eq!(single.release_status(), LockReleaseStatus::Unspecified);
        }
    }

    #[test]
    fn batch_acquire_unknown_status_is_preserved_for_conservative_classification() {
        let result = GenerallyLockResult {
            acquire_status: 99,
            ..Default::default()
        };
        let decoded = GenerallyLockResult::decode(result.encode_to_vec().as_slice()).expect("decode unknown enum");
        assert_eq!(decoded.acquire_status, 99);
        assert!(LockAcquireStatus::try_from(decoded.acquire_status).is_err());
    }

    #[test]
    fn cache_fence_stamp_is_additive_for_single_and_batch_lock_responses() {
        let stamp = prost::bytes::Bytes::from_static(b"fixed-width-cache-fence-proof");
        let response = GenerallyLockResponse {
            success: true,
            cache_fence_stamp: Some(stamp.clone()),
            ..Default::default()
        };
        let result = GenerallyLockResult {
            success: true,
            cache_fence_stamp: Some(stamp),
            ..Default::default()
        };
        for encoded in [response.encode_to_vec(), result.encode_to_vec()] {
            let legacy = LegacyReleaseResponse::decode(encoded.as_slice()).expect("old peer ignores additive cache proof");
            assert!(legacy.success);
        }

        let legacy = LegacyReleaseResponse {
            success: true,
            error_info: None,
            lock_info: None,
        }
        .encode_to_vec();
        assert!(
            GenerallyLockResponse::decode(legacy.as_slice())
                .expect("new single response decodes legacy peer")
                .cache_fence_stamp
                .is_none()
        );
        assert!(
            GenerallyLockResult::decode(legacy.as_slice())
                .expect("new batch result decodes legacy peer")
                .cache_fence_stamp
                .is_none()
        );
    }
}
