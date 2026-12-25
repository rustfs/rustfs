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

use crate::cluster::rpc::client::{peer_authenticated_boot_epoch_for_addr, probe_authenticated_peer_boot_epoch_for_addr};
use crate::cluster::rpc::{
    StreamAuthMacTemplate, StreamAuthVersion, StreamResponseAuthDomain, build_auth_headers, build_put_file_auth_trailer,
    context_propagation::propagated_request_id, normalize_tonic_rpc_audience,
    verify_ns_scanner_capability_with_checkpoint_coverage, verify_ns_scanner_capability_with_durable_progress,
    verify_ns_scanner_capability_with_tier_registry_generation, verify_ns_scanner_capability_with_usage_capabilities,
    verify_put_file_capability,
};
use crate::disk::error::{Error, Result};
use crate::disk::{FileReader, FileWriter};
use crate::storage_api_contracts::internode::{
    NS_SCANNER_BODY_SHA256_QUERY, NS_SCANNER_CAPABILITY_CHALLENGE_QUERY, NS_SCANNER_CHECKPOINT_COVERAGE_QUERY,
    NS_SCANNER_COMPLETE_OBSERVATION_QUERY, NS_SCANNER_CYCLE_QUERY, NS_SCANNER_DURABLE_PROGRESS_QUERY,
    NS_SCANNER_LEADER_EPOCH_QUERY, NS_SCANNER_PROTOCOL_VERSION, NS_SCANNER_PROTOCOL_VERSION_QUERY, NS_SCANNER_REQUEST_ID_QUERY,
    NS_SCANNER_SERVER_EPOCH_QUERY, NS_SCANNER_SESSION_ID_QUERY, NS_SCANNER_SESSION_SEQUENCE_QUERY,
    NS_SCANNER_TIER_REGISTRY_GENERATION_QUERY, NS_SCANNER_TIER_REGISTRY_PREFLIGHT_QUERY, NsScannerCapabilityResponse,
    PUT_FILE_AUTH_QUERY, PUT_FILE_AUTH_V1, PUT_FILE_CAPABILITY_CHALLENGE_QUERY, PUT_FILE_CAPABILITY_QUERY,
    PUT_FILE_CAPABILITY_VERSION, PUT_FILE_NONCE_QUERY, PUT_FILE_SERVER_EPOCH_QUERY, PutFileCapabilityResponse,
    STREAM_RESPONSE_AUTH_ACCEPT_HEADER, STREAM_RESPONSE_AUTH_HEADER, STREAM_RESPONSE_AUTH_NONCE_QUERY,
    STREAM_RESPONSE_AUTH_QUERY, STREAM_RESPONSE_AUTH_V1, STREAM_RESPONSE_AUTH_V2, STREAM_RESPONSE_DATA_HEADER_LEN,
    STREAM_RESPONSE_EOF_FRAME_LEN, STREAM_RESPONSE_FRAME_KIND_DATA, STREAM_RESPONSE_FRAME_KIND_EOF, STREAM_RESPONSE_FRAME_MAGIC,
    STREAM_RESPONSE_FRAME_MAX_PAYLOAD, WALK_DIR_BODY_SHA256_QUERY, WALK_DIR_STREAM_COMPLETION_QUERY,
    WALK_DIR_STREAM_COMPLETION_V1,
};
use async_trait::async_trait;
use bytes::{Buf, Bytes, BytesMut};
use http::{HeaderMap, HeaderValue, Method, header::CONTENT_TYPE};
use rustfs_config::{
    DEFAULT_INTERNODE_DATA_TRANSPORT, DEFAULT_INTERNODE_RPC_STREAM_AUTH_STRICT, ENV_INTERNODE_RPC_STREAM_AUTH_STRICT,
    ENV_RUSTFS_INTERNODE_DATA_TRANSPORT, INTERNODE_DATA_TRANSPORT_NIXL, INTERNODE_DATA_TRANSPORT_TCP,
    KNOWN_INTERNODE_DATA_TRANSPORT_BACKENDS,
};
use rustfs_rio::{
    ChunkReader, ChunkReaderBox, HttpChunkReader, HttpReader, HttpWriter, HttpWriterMemoryReservation, HttpWriterMemoryReserver,
};
use rustfs_utils::crypto::{Sha256Hasher, sha256};
#[cfg(test)]
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};
use tokio::sync::OnceCell;
use tracing::{info, warn};
use uuid::Uuid;

#[allow(
    dead_code,
    reason = "live in the cfg(not(test)) half of build_internode_data_transport_from_env (backlog#1823)"
)]
static INTERNODE_DATA_TRANSPORT: OnceLock<std::result::Result<Arc<dyn InternodeDataTransport>, String>> = OnceLock::new();

const READ_FILE_STREAM_PATH: &str = "/rustfs/rpc/read_file_stream";
const PUT_FILE_STREAM_PATH: &str = "/rustfs/rpc/put_file_stream";
const PUT_FILE_AUTH_STREAM_PATH: &str = "/rustfs/rpc/put_file_stream_v1";
const PUT_FILE_CAPABILITY_PATH: &str = "/rustfs/rpc/put_file_capability";
const WALK_DIR_PATH: &str = "/rustfs/rpc/walk_dir";
const NS_SCANNER_PATH: &str = "/rustfs/rpc/ns_scanner";
const NS_SCANNER_MAX_CAPABILITY_RESPONSE_SIZE: usize = 1024;
const PUT_FILE_MAX_CAPABILITY_RESPONSE_SIZE: usize = 1024;
const PUT_FILE_LEGACY_CAPABILITY_TTL: Duration = Duration::from_secs(30);
pub(super) const PUT_FILE_V1_CAPABILITY_TTL: Duration = Duration::from_secs(30);
const PUT_FILE_CAPABILITY_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const STREAM_AUTH_ROLLBACK_PROBE_TIMEOUT: Duration = Duration::from_millis(1500);
const CONTENT_TYPE_JSON: &str = "application/json";
const CONTENT_TYPE_MSGPACK: &str = "application/msgpack";

fn http_writer_memory_reserver() -> Option<HttpWriterMemoryReserver> {
    crate::disk::current_resource_unit()
        .and_then(|resources| resources.memory_budget())
        .map(|budget| {
            // Payloads can outlive the operation; never retain its node or disk units.
            Arc::new(move |capacity| {
                budget
                    .reserve(capacity)
                    .map(|reservation| Box::new(reservation) as HttpWriterMemoryReservation)
            }) as HttpWriterMemoryReserver
        })
}

fn unsupported_transport_message(transport: &str) -> String {
    format!(
        "invalid {ENV_RUSTFS_INTERNODE_DATA_TRANSPORT}={transport:?}; supported values: {}",
        KNOWN_INTERNODE_DATA_TRANSPORT_BACKENDS.join(", ")
    )
}

#[derive(Debug, Clone, Copy)]
pub(super) enum PutFileCapabilityState {
    LegacyUntil(Instant),
    V1 {
        server_epoch: Uuid,
        peer_boot_epoch: Option<Uuid>,
        revalidate_after: Instant,
    },
}

#[derive(Debug)]
struct PutFileCapabilityProbeFailure(Error);

impl PutFileCapabilityProbeFailure {
    fn to_error(&self) -> Error {
        match &self.0 {
            Error::Io(error) => rustfs_rio::clone_internode_http_io_error(error)
                .map(Error::Io)
                .unwrap_or_else(|| self.0.clone()),
            _ => self.0.clone(),
        }
    }
}

type PutFileCapabilityProbeOutcome = std::result::Result<Option<Uuid>, PutFileCapabilityProbeFailure>;

#[derive(Debug, Clone)]
struct PutFileCapabilityFlight {
    generation: u64,
    v1_was_pinned: bool,
    pinned_boot_epoch: Option<Uuid>,
    outcome: Arc<OnceCell<PutFileCapabilityProbeOutcome>>,
}

#[derive(Debug, Default)]
pub(super) struct PutFileCapabilityCacheState {
    pub(super) cached: Option<PutFileCapabilityState>,
    generation: u64,
    in_flight: Option<PutFileCapabilityFlight>,
    rejected_server_epoch: Option<Uuid>,
}

// The registry lock is released before taking an entry lock. Entry guards cover
// only cache transitions, never a probe or await; poll-based writers must be
// able to reject an epoch atomically with those transitions.
pub(super) type PutFileCapabilityCacheEntry = Arc<parking_lot::RwLock<PutFileCapabilityCacheState>>;

static PUT_FILE_CAPABILITY_CACHE: LazyLock<parking_lot::RwLock<HashMap<String, PutFileCapabilityCacheEntry>>> =
    LazyLock::new(|| parking_lot::RwLock::new(HashMap::new()));

static STREAM_RESPONSE_AUTH_STRICT: LazyLock<bool> =
    LazyLock::new(|| rustfs_utils::get_env_bool(ENV_INTERNODE_RPC_STREAM_AUTH_STRICT, DEFAULT_INTERNODE_RPC_STREAM_AUTH_STRICT));

// Once a peer proves cryptographic support for authenticated framed response streams,
// pin it to its HMAC-authenticated gRPC boot_epoch so an on-path attacker cannot strip
// the header and downgrade subsequent responses within the same peer incarnation, while
// a legitimate rolling rollback (proving possession of the cluster secret with a fresh
// boot_epoch) cleanly unpins when strict mode is disabled.
static STREAM_AUTH_PINNED_ENDPOINTS: LazyLock<parking_lot::RwLock<HashMap<String, Option<Uuid>>>> =
    LazyLock::new(|| parking_lot::RwLock::new(HashMap::new()));

fn normalize_stream_auth_endpoint(endpoint: &str) -> String {
    endpoint.trim().trim_end_matches('/').to_ascii_lowercase()
}

fn endpoint_matches_audience(endpoint: &str, audience: &str) -> bool {
    endpoint
        .parse::<http::Uri>()
        .ok()
        .and_then(|uri| uri.authority().map(|a| normalize_tonic_rpc_audience(a.as_str())))
        .and_then(std::result::Result::ok)
        .is_some_and(|normalized| normalized == audience)
}

pub(crate) fn on_authenticated_peer_capable_first_boot(audience: &str) {
    let owner = audience.to_string();
    if owner.is_empty() {
        return;
    }
    super::remote_locker::reset_lock_peer_health_for_audience(audience);
    crate::core::sets::notify_endpoint_reconnect();
    rustfs_common::mrf_channel::notify_mrf_peer_recovered();
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            let reclaimed = rustfs_lock::reclaim_all_local_guards_for_owner_without_incarnation(&owner).await;
            if reclaimed > 0 {
                info!(
                    event = "internode_peer_locks_reclaimed_on_upgrade",
                    owner = %owner,
                    reclaimed,
                    "Reclaimed untagged legacy local lock guards after peer proved dynamic replay capability"
                );
            }
        });
    }
}

#[cfg(test)]
pub(crate) fn on_authenticated_peer_boot_epoch_changed(audience: &str, old_epoch: Uuid, new_epoch: Uuid) {
    on_authenticated_peer_boot_epoch_changed_with_capability(audience, old_epoch, new_epoch, false);
}

pub(crate) fn on_authenticated_peer_boot_epoch_changed_with_capability(
    audience: &str,
    old_epoch: Uuid,
    new_epoch: Uuid,
    new_peer_has_dynamic_replay_cache: bool,
) {
    if old_epoch == new_epoch {
        return;
    }
    super::remote_locker::reset_lock_peer_health_for_audience(audience);
    crate::core::sets::notify_endpoint_reconnect();
    rustfs_common::mrf_channel::notify_mrf_peer_recovered();
    // Synchronously fence grant admission for `old_epoch` before scheduling the
    // shard sweep so late RPCs from `old_epoch` cannot be admitted and locks
    // granted to `new_epoch` are never disturbed.
    rustfs_lock::retire_local_owner_incarnation(audience, old_epoch);
    let owner = audience.to_string();
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            let mut reclaimed = rustfs_lock::reclaim_all_local_guards_for_owner_incarnation(&owner, old_epoch).await;
            if new_peer_has_dynamic_replay_cache {
                reclaimed =
                    reclaimed.saturating_add(rustfs_lock::reclaim_all_local_guards_for_owner_without_incarnation(&owner).await);
            }
            if reclaimed > 0 {
                info!(
                    event = "internode_peer_locks_reclaimed_on_restart",
                    owner = %owner,
                    old_boot_epoch = %old_epoch,
                    new_boot_epoch = %new_epoch,
                    reclaimed,
                    "Reclaimed stale local lock guards from restarted peer incarnation"
                );
            }
        });
    }
    if *STREAM_RESPONSE_AUTH_STRICT {
        return;
    }
    let mut removed_endpoints = Vec::new();
    {
        let mut pinned = STREAM_AUTH_PINNED_ENDPOINTS.write();
        pinned.retain(|endpoint, pinned_epoch| {
            let matches_peer =
                endpoint_matches_audience(endpoint, audience) && pinned_epoch.is_none_or(|epoch| epoch == old_epoch);
            if matches_peer {
                removed_endpoints.push(endpoint.clone());
                false
            } else {
                true
            }
        });
    }
    if !removed_endpoints.is_empty() {
        info!(
            event = "internode_stream_auth_unpinned_on_peer_restart",
            audience,
            old_boot_epoch = %old_epoch,
            new_boot_epoch = %new_epoch,
            endpoints = ?removed_endpoints,
            "Unpinned internode stream auth endpoints after authenticated peer boot_epoch transition"
        );
    }

    let matching_entries: Vec<(String, PutFileCapabilityCacheEntry)> = PUT_FILE_CAPABILITY_CACHE
        .read()
        .iter()
        .filter(|(endpoint, _)| endpoint_matches_audience(endpoint, audience))
        .map(|(endpoint, entry)| (endpoint.clone(), Arc::clone(entry)))
        .collect();
    for (endpoint, entry) in matching_entries {
        let mut state = entry.write();
        if matches!(
            state.cached,
            Some(PutFileCapabilityState::V1 { peer_boot_epoch, .. })
                if peer_boot_epoch.is_none_or(|epoch| epoch == old_epoch)
        ) {
            state.cached = None;
            state.rejected_server_epoch = None;
            info!(
                event = "internode_put_file_capability_unpinned_on_peer_restart",
                endpoint,
                audience,
                old_boot_epoch = %old_epoch,
                new_boot_epoch = %new_epoch,
                "Cleared put_file v1 capability pin after authenticated peer boot_epoch transition"
            );
        }
    }
}

fn pin_stream_auth_endpoint(endpoint: &str) {
    let key = normalize_stream_auth_endpoint(endpoint);
    if key.is_empty() {
        return;
    }
    let current_boot_epoch = peer_authenticated_boot_epoch_for_addr(endpoint);
    let needs_update = {
        let pinned = STREAM_AUTH_PINNED_ENDPOINTS.read();
        match pinned.get(&key) {
            None => true,
            Some(stored) => current_boot_epoch.is_some() && *stored != current_boot_epoch,
        }
    };
    if needs_update {
        STREAM_AUTH_PINNED_ENDPOINTS.write().insert(key, current_boot_epoch);
    }
}

fn try_unpin_if_boot_epoch_advanced(endpoint: &str, key: &str, pinned_epoch: Uuid, live_epoch: Uuid) -> bool {
    if live_epoch == pinned_epoch {
        return false;
    }
    let mut pinned = STREAM_AUTH_PINNED_ENDPOINTS.write();
    if pinned.get(key).copied() == Some(Some(pinned_epoch)) {
        pinned.remove(key);
        drop(pinned);
        info!(
            event = "internode_stream_auth_unpinned_on_peer_restart",
            request_id = %propagated_request_id(),
            endpoint,
            pinned_boot_epoch = %pinned_epoch,
            live_boot_epoch = %live_epoch,
            "Unpinned internode stream auth endpoint after verifying peer restart boot_epoch"
        );
        return true;
    }
    false
}

fn negotiate_response_stream_auth(
    endpoint: &str,
    response_headers: &HeaderMap,
    strict: bool,
) -> Result<Option<StreamAuthVersion>> {
    let mut values = response_headers.get_all(STREAM_RESPONSE_AUTH_HEADER).iter();
    match (values.next(), values.next()) {
        (Some(value), None) if value == STREAM_RESPONSE_AUTH_V2 => Ok(Some(StreamAuthVersion::V2)),
        (Some(value), None) if value == STREAM_RESPONSE_AUTH_V1 => Ok(Some(StreamAuthVersion::V1)),
        (Some(_), _) => Err(Error::other("unsupported or duplicate internode stream response auth header")),
        (None, _) => {
            let key = normalize_stream_auth_endpoint(endpoint);
            if strict {
                return Err(Error::other("internode stream response auth missing or downgraded"));
            }
            let pinned_entry = STREAM_AUTH_PINNED_ENDPOINTS.read().get(&key).copied();
            if let Some(pinned_epoch_opt) = pinned_entry {
                if let Some(pinned_epoch) = pinned_epoch_opt
                    && let Some(live_epoch) = peer_authenticated_boot_epoch_for_addr(endpoint)
                    && try_unpin_if_boot_epoch_advanced(endpoint, &key, pinned_epoch, live_epoch)
                {
                    return Ok(None);
                }
                return Err(Error::other("internode stream response auth missing or downgraded"));
            }
            Ok(None)
        }
    }
}

#[cfg(test)]
fn should_authenticate_response_stream(endpoint: &str, response_headers: &HeaderMap, strict: bool) -> Result<bool> {
    negotiate_response_stream_auth(endpoint, response_headers, strict).map(|version| version.is_some())
}

async fn negotiate_response_stream_auth_async(
    endpoint: &str,
    response_headers: &HeaderMap,
    strict: bool,
) -> Result<Option<StreamAuthVersion>> {
    match negotiate_response_stream_auth(endpoint, response_headers, strict) {
        Ok(version) => Ok(version),
        Err(err) => {
            if !strict && response_headers.get(STREAM_RESPONSE_AUTH_HEADER).is_none() {
                let key = normalize_stream_auth_endpoint(endpoint);
                let pinned_epoch = STREAM_AUTH_PINNED_ENDPOINTS.read().get(&key).copied().flatten();
                if let Some(pinned_epoch) = pinned_epoch {
                    let live_epoch =
                        probe_authenticated_peer_boot_epoch_for_addr(endpoint, STREAM_AUTH_ROLLBACK_PROBE_TIMEOUT).await;
                    if let Some(live_epoch) = live_epoch
                        && try_unpin_if_boot_epoch_advanced(endpoint, &key, pinned_epoch, live_epoch)
                    {
                        return Ok(None);
                    }
                    // Also handle the case where the probe's ReplayScopeChannel hook already unpinned the entry.
                    if !STREAM_AUTH_PINNED_ENDPOINTS.read().contains_key(&key) {
                        return Ok(None);
                    }
                    warn!(
                        event = "internode_stream_auth_downgrade_rejected",
                        request_id = %propagated_request_id(),
                        endpoint,
                        pinned_boot_epoch = %pinned_epoch,
                        live_boot_epoch = ?live_epoch,
                        "Rejected missing internode stream response auth header on same or unverified peer boot_epoch"
                    );
                }
            }
            Err(err)
        }
    }
}

const STREAM_RESPONSE_READ_CHUNK_DEFAULT: usize = 256 * 1024 + STREAM_RESPONSE_DATA_HEADER_LEN + STREAM_RESPONSE_EOF_FRAME_LEN;

fn initial_stream_read_reserve(expected_len: usize) -> usize {
    if expected_len == 0 {
        STREAM_RESPONSE_READ_CHUNK_DEFAULT
    } else {
        expected_len
            .saturating_add(STREAM_RESPONSE_DATA_HEADER_LEN + STREAM_RESPONSE_EOF_FRAME_LEN)
            .clamp(4096, STREAM_RESPONSE_READ_CHUNK_DEFAULT)
    }
}

struct AuthenticatedStreamSpec {
    endpoint: String,
    domain: StreamResponseAuthDomain,
    url: String,
    method: Method,
    nonce: Uuid,
    version: StreamAuthVersion,
    expected_len: usize,
}

struct AuthenticatedStreamReader<R> {
    inner: R,
    endpoint: String,
    pinned: bool,
    domain: StreamResponseAuthDomain,
    version: StreamAuthVersion,
    url: String,
    method: Method,
    nonce: Uuid,
    mac_template: Option<StreamAuthMacTemplate>,
    seq: u64,
    total_bytes: u64,
    hasher: Sha256Hasher,
    read_chunk_reserve: usize,
    raw_buf: BytesMut,
    decoded: Bytes,
    eof_verified: bool,
    failed: Option<String>,
}

impl<R> AuthenticatedStreamReader<R> {
    #[cfg(test)]
    fn new(inner: R, endpoint: String, domain: StreamResponseAuthDomain, url: String, method: Method, nonce: Uuid) -> Self {
        Self::new_with_version(inner, endpoint, domain, url, method, nonce, StreamAuthVersion::V1)
    }

    #[cfg(test)]
    fn new_with_version(
        inner: R,
        endpoint: String,
        domain: StreamResponseAuthDomain,
        url: String,
        method: Method,
        nonce: Uuid,
        version: StreamAuthVersion,
    ) -> Self {
        Self::new_with_spec(
            inner,
            AuthenticatedStreamSpec {
                endpoint,
                domain,
                url,
                method,
                nonce,
                version,
                expected_len: 0,
            },
        )
    }

    fn new_with_spec(inner: R, spec: AuthenticatedStreamSpec) -> Self {
        let read_chunk_reserve = initial_stream_read_reserve(spec.expected_len);
        Self {
            inner,
            endpoint: spec.endpoint,
            pinned: false,
            domain: spec.domain,
            version: spec.version,
            url: spec.url,
            method: spec.method,
            nonce: spec.nonce,
            mac_template: None,
            seq: 0,
            total_bytes: 0,
            hasher: Sha256Hasher::new(),
            read_chunk_reserve,
            raw_buf: BytesMut::new(),
            decoded: Bytes::new(),
            eof_verified: false,
            failed: None,
        }
    }

    fn ensure_mac_template(&mut self) -> io::Result<()> {
        if self.mac_template.is_none() {
            let template = StreamAuthMacTemplate::new(self.domain, &self.url, &self.method, self.nonce)?;
            self.mac_template = Some(template);
        }
        Ok(())
    }

    fn note_authenticated_peer(&mut self) {
        if !self.pinned {
            pin_stream_auth_endpoint(&self.endpoint);
            self.pinned = true;
        }
    }

    fn record_failure(&mut self, err: io::Error) -> io::Error {
        self.failed = Some(err.to_string());
        err
    }

    fn try_decode_buffered_frame(&mut self) -> io::Result<bool> {
        let avail_len = self.raw_buf.len();
        if avail_len >= 8 && &self.raw_buf[..8] != STREAM_RESPONSE_FRAME_MAGIC {
            return Err(self.record_failure(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid authenticated internode stream frame magic",
            )));
        }
        if avail_len < 9 {
            return Ok(false);
        }
        match self.raw_buf[8] {
            STREAM_RESPONSE_FRAME_KIND_DATA => {
                if avail_len < STREAM_RESPONSE_DATA_HEADER_LEN {
                    return Ok(false);
                }
                let declared_len = u32::from_be_bytes(
                    self.raw_buf[17..21]
                        .try_into()
                        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid stream frame length"))?,
                ) as usize;
                if declared_len == 0 || declared_len > STREAM_RESPONSE_FRAME_MAX_PAYLOAD {
                    return Err(self.record_failure(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "authenticated internode stream frame payload size is out of bounds",
                    )));
                }
                let frame_len = STREAM_RESPONSE_DATA_HEADER_LEN + declared_len;
                if avail_len < frame_len {
                    self.raw_buf.reserve(frame_len - avail_len);
                    return Ok(false);
                }
                if let Err(err) = self.ensure_mac_template() {
                    return Err(self.record_failure(err));
                }
                let avail = &self.raw_buf[..];
                let header: [u8; STREAM_RESPONSE_DATA_HEADER_LEN] = avail[..STREAM_RESPONSE_DATA_HEADER_LEN]
                    .try_into()
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid stream header"))?;
                let payload = &avail[STREAM_RESPONSE_DATA_HEADER_LEN..frame_len];
                if let Err(err) = self
                    .mac_template
                    .as_ref()
                    .expect("stream auth MAC template initialized")
                    .verify_data_frame(self.seq, &header, payload)
                {
                    return Err(self.record_failure(err));
                }
                match self.version {
                    StreamAuthVersion::V1 => self.hasher.update(payload),
                    StreamAuthVersion::V2 => self.hasher.update(&header[21..53]),
                }
                self.total_bytes = self.total_bytes.saturating_add(payload.len() as u64);
                self.seq = self.seq.saturating_add(1);
                let frame_bytes = self.raw_buf.split_to(frame_len).freeze();
                self.decoded = frame_bytes.slice(STREAM_RESPONSE_DATA_HEADER_LEN..);
                self.note_authenticated_peer();
                Ok(true)
            }
            STREAM_RESPONSE_FRAME_KIND_EOF => {
                if avail_len < STREAM_RESPONSE_EOF_FRAME_LEN {
                    return Ok(false);
                }
                if let Err(err) = self.ensure_mac_template() {
                    return Err(self.record_failure(err));
                }
                let avail = &self.raw_buf[..];
                let frame: [u8; STREAM_RESPONSE_EOF_FRAME_LEN] = avail[..STREAM_RESPONSE_EOF_FRAME_LEN]
                    .try_into()
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid stream EOF frame"))?;
                let digest: [u8; 32] = self.hasher.clone().finalize();
                if let Err(err) = self
                    .mac_template
                    .as_ref()
                    .expect("stream auth MAC template initialized")
                    .verify_eof_frame_for_version(self.version, self.seq, self.total_bytes, &digest, &frame)
                {
                    return Err(self.record_failure(err));
                }
                self.note_authenticated_peer();
                self.raw_buf.advance(STREAM_RESPONSE_EOF_FRAME_LEN);
                if !self.raw_buf.is_empty() {
                    return Err(self.record_failure(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unexpected trailing bytes after authenticated internode stream EOF",
                    )));
                }
                self.eof_verified = true;
                Ok(true)
            }
            _ => Err(self.record_failure(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid authenticated internode stream frame kind",
            ))),
        }
    }

    fn poll_next_verified_bytes(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<bool>>
    where
        R: AsyncRead + Unpin,
    {
        // Reserve `self.read_chunk_reserve` (sized to `expected_len` for small objects and
        // 128 KiB + framing for large pipelined streams). If a legacy peer sends a larger frame
        // (up to 4 MiB), `try_decode_buffered_frame` reserves the exact remaining length once.
        let read_chunk_reserve = self.read_chunk_reserve;
        loop {
            if !self.decoded.is_empty() {
                return Poll::Ready(Ok(true));
            }
            if let Some(msg) = &self.failed {
                return Poll::Ready(Err(io::Error::new(io::ErrorKind::InvalidData, msg.clone())));
            }
            if !self.eof_verified && self.try_decode_buffered_frame()? {
                continue;
            }
            if self.eof_verified {
                let mut probe = [0u8; 1];
                let mut read_buf = ReadBuf::new(&mut probe);
                match Pin::new(&mut self.inner).poll_read(cx, &mut read_buf) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(self.record_failure(err))),
                    Poll::Ready(Ok(())) => {
                        if read_buf.filled().is_empty() {
                            return Poll::Ready(Ok(false));
                        }
                        return Poll::Ready(Err(self.record_failure(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "unexpected trailing bytes after authenticated internode stream EOF",
                        ))));
                    }
                }
            }
            if self.raw_buf.capacity() - self.raw_buf.len() < read_chunk_reserve {
                self.raw_buf.reserve(read_chunk_reserve);
            }
            match tokio_util::io::poll_read_buf(Pin::new(&mut self.inner), cx, &mut self.raw_buf) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(err)) => return Poll::Ready(Err(self.record_failure(err))),
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(self.record_failure(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "truncated authenticated internode stream before EOF frame",
                    ))));
                }
                Poll::Ready(Ok(_)) => {}
            }
        }
    }
}

impl<R> AsyncRead for AuthenticatedStreamReader<R>
where
    R: AsyncRead + Unpin,
{
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let this = self.as_mut().get_mut();
        match std::task::ready!(this.poll_next_verified_bytes(cx)) {
            Ok(false) => Poll::Ready(Ok(())),
            Ok(true) => {
                let take = buf.remaining().min(this.decoded.len());
                buf.put_slice(&this.decoded.split_to(take));
                if this.decoded.is_empty() {
                    this.decoded = Bytes::new();
                }
                Poll::Ready(Ok(()))
            }
            Err(err) => Poll::Ready(Err(err)),
        }
    }
}

impl<R> ChunkReader for AuthenticatedStreamReader<R>
where
    R: AsyncRead + Send + Sync + Unpin,
{
    fn poll_read_chunk(mut self: Pin<&mut Self>, cx: &mut Context<'_>, max: usize) -> Poll<io::Result<Option<Bytes>>> {
        let this = self.as_mut().get_mut();
        match std::task::ready!(this.poll_next_verified_bytes(cx)) {
            Ok(false) => Poll::Ready(Ok(None)),
            Ok(true) => {
                let take = max.min(this.decoded.len());
                let out = this.decoded.split_to(take);
                if this.decoded.is_empty() {
                    this.decoded = Bytes::new();
                }
                Poll::Ready(Ok(Some(out)))
            }
            Err(err) => Poll::Ready(Err(err)),
        }
    }
}

const MAX_QUEUED_UNVERIFIED_SEGMENTS: usize = 64;
const STREAM_RESPONSE_CHUNK_PULL_LIMIT: usize =
    STREAM_RESPONSE_DATA_HEADER_LEN + STREAM_RESPONSE_FRAME_MAX_PAYLOAD + STREAM_RESPONSE_EOF_FRAME_LEN;

/// Zero-copy authenticated stream reader over a [`ChunkReader`] transport.
///
/// Retains incoming `Bytes` segments directly from the HTTP socket reader,
/// verifies each frame's `HmacSha256` in place across segment boundaries before
/// yielding payload `Bytes` slices, accumulates the `V1`/`V2` running digest for
/// terminal EOF verification, and coalesces pathological tiny segments above
/// [`MAX_QUEUED_UNVERIFIED_SEGMENTS`].
struct AuthenticatedChunkStreamReader<R> {
    inner: R,
    endpoint: String,
    pinned: bool,
    domain: StreamResponseAuthDomain,
    version: StreamAuthVersion,
    url: String,
    method: Method,
    nonce: Uuid,
    mac_template: Option<StreamAuthMacTemplate>,
    seq: u64,
    total_bytes: u64,
    hasher: Sha256Hasher,
    rx_chunks: std::collections::VecDeque<Bytes>,
    coalesce_tail: BytesMut,
    rx_queued_len: usize,
    verified_chunks: std::collections::VecDeque<Bytes>,
    eof_verified: bool,
    failed: Option<String>,
}

impl<R> AuthenticatedChunkStreamReader<R> {
    fn new_with_spec(inner: R, spec: AuthenticatedStreamSpec) -> Self {
        Self {
            inner,
            endpoint: spec.endpoint,
            pinned: false,
            domain: spec.domain,
            version: spec.version,
            url: spec.url,
            method: spec.method,
            nonce: spec.nonce,
            mac_template: None,
            seq: 0,
            total_bytes: 0,
            hasher: Sha256Hasher::new(),
            rx_chunks: std::collections::VecDeque::with_capacity(4),
            coalesce_tail: BytesMut::new(),
            rx_queued_len: 0,
            verified_chunks: std::collections::VecDeque::with_capacity(4),
            eof_verified: false,
            failed: None,
        }
    }

    fn ensure_mac_template(&mut self) -> io::Result<&StreamAuthMacTemplate> {
        if self.mac_template.is_none() {
            let template = StreamAuthMacTemplate::new(self.domain, &self.url, &self.method, self.nonce)?;
            self.mac_template = Some(template);
        }
        self.mac_template
            .as_ref()
            .ok_or_else(|| io::Error::other("stream auth MAC template unavailable"))
    }

    fn note_authenticated_peer(&mut self) {
        if !self.pinned {
            pin_stream_auth_endpoint(&self.endpoint);
            self.pinned = true;
        }
    }

    fn record_failure(&mut self, err: io::Error) -> io::Error {
        self.failed = Some(err.to_string());
        err
    }

    fn push_rx_chunk(&mut self, chunk: Bytes) {
        if chunk.is_empty() {
            return;
        }
        self.rx_queued_len = self.rx_queued_len.saturating_add(chunk.len());
        if self.rx_chunks.len() >= MAX_QUEUED_UNVERIFIED_SEGMENTS || !self.coalesce_tail.is_empty() {
            self.coalesce_tail.extend_from_slice(&chunk);
        } else {
            self.rx_chunks.push_back(chunk);
        }
    }

    fn flush_coalesce_tail(&mut self) {
        if !self.coalesce_tail.is_empty() {
            self.rx_chunks.push_back(self.coalesce_tail.split().freeze());
        }
    }

    fn peek_prefix<const N: usize>(&self, out: &mut [u8; N]) -> bool {
        if self.rx_queued_len < N {
            return false;
        }
        let mut copied = 0usize;
        for chunk in &self.rx_chunks {
            let take = (N - copied).min(chunk.len());
            out[copied..copied + take].copy_from_slice(&chunk[..take]);
            copied += take;
            if copied == N {
                return true;
            }
        }
        if !self.coalesce_tail.is_empty() {
            let take = (N - copied).min(self.coalesce_tail.len());
            out[copied..copied + take].copy_from_slice(&self.coalesce_tail[..take]);
            copied += take;
        }
        copied == N
    }

    fn advance_rx(&mut self, mut n: usize) {
        self.flush_coalesce_tail();
        self.rx_queued_len = self.rx_queued_len.saturating_sub(n);
        while n > 0 {
            let Some(front) = self.rx_chunks.front_mut() else {
                break;
            };
            if n >= front.len() {
                n -= front.len();
                self.rx_chunks.pop_front();
            } else {
                let _ = front.split_to(n);
                break;
            }
        }
    }

    fn try_decode_queued_frame(&mut self) -> io::Result<bool> {
        let mut magic = [0u8; 8];
        if self.peek_prefix(&mut magic) && &magic != STREAM_RESPONSE_FRAME_MAGIC {
            return Err(self.record_failure(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid authenticated internode stream frame magic",
            )));
        }
        let mut prefix9 = [0u8; 9];
        if !self.peek_prefix(&mut prefix9) {
            return Ok(false);
        }
        match prefix9[8] {
            STREAM_RESPONSE_FRAME_KIND_DATA => {
                let mut header = [0u8; STREAM_RESPONSE_DATA_HEADER_LEN];
                if !self.peek_prefix(&mut header) {
                    return Ok(false);
                }
                let declared_len = u32::from_be_bytes(
                    header[17..21]
                        .try_into()
                        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid stream frame length"))?,
                ) as usize;
                if declared_len == 0 || declared_len > STREAM_RESPONSE_FRAME_MAX_PAYLOAD {
                    return Err(self.record_failure(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "authenticated internode stream frame payload size is out of bounds",
                    )));
                }
                let frame_len = STREAM_RESPONSE_DATA_HEADER_LEN + declared_len;
                if self.rx_queued_len < frame_len {
                    return Ok(false);
                }
                self.flush_coalesce_tail();
                let seq = self.seq;
                if let Err(err) = self.ensure_mac_template() {
                    return Err(self.record_failure(err));
                }
                let verified = match &self.mac_template {
                    // The queued payload is walked once for every secret the template tries.
                    Some(template) => template.verify_data_frame_payload(seq, &header, declared_len, |mac| {
                        let mut skip = STREAM_RESPONSE_DATA_HEADER_LEN;
                        let mut remaining = declared_len;
                        for chunk in &self.rx_chunks {
                            if remaining == 0 {
                                break;
                            }
                            if skip >= chunk.len() {
                                skip -= chunk.len();
                                continue;
                            }
                            let slice = &chunk[skip..];
                            skip = 0;
                            let take = remaining.min(slice.len());
                            rustfs_utils::Mac::update(mac, &slice[..take]);
                            remaining -= take;
                        }
                    }),
                    None => Err(io::Error::other("stream auth MAC template unavailable")),
                };
                if let Err(err) = verified {
                    return Err(self.record_failure(err));
                }
                self.advance_rx(STREAM_RESPONSE_DATA_HEADER_LEN);
                let mut payload_left = declared_len;
                while payload_left > 0 {
                    let Some(mut front) = self.rx_chunks.pop_front() else {
                        return Err(self.record_failure(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "authenticated internode stream frame buffer underflow",
                        )));
                    };
                    let seg = if front.len() <= payload_left {
                        front
                    } else {
                        let head = front.split_to(payload_left);
                        self.rx_chunks.push_front(front);
                        head
                    };
                    payload_left -= seg.len();
                    self.rx_queued_len -= seg.len();
                    if matches!(self.version, StreamAuthVersion::V1) {
                        self.hasher.update(&seg);
                    }
                    self.verified_chunks.push_back(seg);
                }
                if matches!(self.version, StreamAuthVersion::V2) {
                    self.hasher.update(&header[21..53]);
                }
                self.total_bytes = self.total_bytes.saturating_add(declared_len as u64);
                self.seq = self.seq.saturating_add(1);
                self.note_authenticated_peer();
                Ok(true)
            }
            STREAM_RESPONSE_FRAME_KIND_EOF => {
                let mut frame = [0u8; STREAM_RESPONSE_EOF_FRAME_LEN];
                if !self.peek_prefix(&mut frame) {
                    return Ok(false);
                }
                self.flush_coalesce_tail();
                let version = self.version;
                let seq = self.seq;
                let total_bytes = self.total_bytes;
                let digest: [u8; 32] = self.hasher.clone().finalize();
                let template = match self.ensure_mac_template() {
                    Ok(template) => template,
                    Err(err) => return Err(self.record_failure(err)),
                };
                if let Err(err) = template.verify_eof_frame_for_version(version, seq, total_bytes, &digest, &frame) {
                    return Err(self.record_failure(err));
                }
                self.note_authenticated_peer();
                self.advance_rx(STREAM_RESPONSE_EOF_FRAME_LEN);
                if self.rx_queued_len != 0 {
                    return Err(self.record_failure(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unexpected trailing bytes after authenticated internode stream EOF",
                    )));
                }
                self.eof_verified = true;
                Ok(true)
            }
            _ => Err(self.record_failure(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid authenticated internode stream frame kind",
            ))),
        }
    }

    fn poll_next_verified_chunk(&mut self, cx: &mut Context<'_>, max: usize) -> Poll<io::Result<Option<Bytes>>>
    where
        R: ChunkReader + Unpin,
    {
        if max == 0 {
            return Poll::Ready(Err(io::Error::new(io::ErrorKind::InvalidInput, "chunk read limit must be non-zero")));
        }
        loop {
            if let Some(mut chunk) = self.verified_chunks.pop_front() {
                if chunk.len() > max {
                    let head = chunk.split_to(max);
                    self.verified_chunks.push_front(chunk);
                    return Poll::Ready(Ok(Some(head)));
                }
                return Poll::Ready(Ok(Some(chunk)));
            }
            if let Some(msg) = &self.failed {
                return Poll::Ready(Err(io::Error::new(io::ErrorKind::InvalidData, msg.clone())));
            }
            if !self.eof_verified && self.try_decode_queued_frame()? {
                continue;
            }
            if self.eof_verified {
                match Pin::new(&mut self.inner).poll_read_chunk(cx, 1) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(self.record_failure(err))),
                    Poll::Ready(Ok(None)) => return Poll::Ready(Ok(None)),
                    Poll::Ready(Ok(Some(extra))) if extra.is_empty() => continue,
                    Poll::Ready(Ok(Some(_))) => {
                        return Poll::Ready(Err(self.record_failure(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "unexpected trailing bytes after authenticated internode stream EOF",
                        ))));
                    }
                }
            }
            match Pin::new(&mut self.inner).poll_read_chunk(cx, STREAM_RESPONSE_CHUNK_PULL_LIMIT) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(err)) => return Poll::Ready(Err(self.record_failure(err))),
                Poll::Ready(Ok(None)) => {
                    return Poll::Ready(Err(self.record_failure(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "truncated authenticated internode stream before EOF frame",
                    ))));
                }
                Poll::Ready(Ok(Some(chunk))) => self.push_rx_chunk(chunk),
            }
        }
    }
}

impl<R> AsyncRead for AuthenticatedChunkStreamReader<R>
where
    R: ChunkReader + Unpin,
{
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let this = self.as_mut().get_mut();
        match std::task::ready!(this.poll_next_verified_chunk(cx, buf.remaining())) {
            Ok(Some(chunk)) => {
                buf.put_slice(&chunk);
                Poll::Ready(Ok(()))
            }
            Ok(None) => Poll::Ready(Ok(())),
            Err(err) => Poll::Ready(Err(err)),
        }
    }
}

impl<R> ChunkReader for AuthenticatedChunkStreamReader<R>
where
    R: ChunkReader + Send + Sync + Unpin,
{
    fn poll_read_chunk(mut self: Pin<&mut Self>, cx: &mut Context<'_>, max: usize) -> Poll<io::Result<Option<Bytes>>> {
        self.as_mut().get_mut().poll_next_verified_chunk(cx, max)
    }
}

pub(super) fn put_file_capability_cache_entry(endpoint: &str) -> PutFileCapabilityCacheEntry {
    if let Some(entry) = PUT_FILE_CAPABILITY_CACHE.read().get(endpoint).cloned() {
        return entry;
    }
    PUT_FILE_CAPABILITY_CACHE
        .write()
        .entry(endpoint.to_owned())
        .or_insert_with(|| Arc::new(parking_lot::RwLock::new(PutFileCapabilityCacheState::default())))
        .clone()
}

fn fresh_put_file_capability(state: Option<PutFileCapabilityState>, now: Instant) -> Option<Option<Uuid>> {
    match state {
        Some(PutFileCapabilityState::V1 {
            server_epoch,
            revalidate_after,
            ..
        }) if now < revalidate_after => Some(Some(server_epoch)),
        Some(PutFileCapabilityState::LegacyUntil(expires_at)) if now < expires_at => Some(None),
        Some(PutFileCapabilityState::V1 { .. }) | Some(PutFileCapabilityState::LegacyUntil(_)) | None => None,
    }
}

pub(super) fn reject_put_file_server_epoch(endpoint: &str, server_epoch: Uuid) {
    let entry = PUT_FILE_CAPABILITY_CACHE.read().get(endpoint).cloned();
    if let Some(entry) = entry {
        let mut state = entry.write();
        if matches!(state.cached, Some(PutFileCapabilityState::V1 { server_epoch: cached, .. }) if cached == server_epoch) {
            state.rejected_server_epoch = Some(server_epoch);
        }
    }
}

fn usable_put_file_capability(state: &PutFileCapabilityCacheState, now: Instant) -> Option<Option<Uuid>> {
    match fresh_put_file_capability(state.cached, now)? {
        Some(server_epoch) if state.rejected_server_epoch == Some(server_epoch) => None,
        capability => Some(capability),
    }
}

fn put_file_capability_status_is_legacy(status: u16) -> bool {
    status == 404
}

fn ns_scanner_capability_error_allows_legacy(error: &Error) -> bool {
    [400, 404, 405, 426]
        .into_iter()
        .any(|status| error.is_internode_http_status(status))
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[allow(
    dead_code,
    reason = "capability-negotiation seam; constructed only by transport test doubles (backlog#1823)"
)]
pub struct InternodeDataTransportCapabilities {
    /// Backend can open a streaming remote disk reader.
    pub streaming_read: bool,
    /// Backend can open a streaming remote disk writer.
    pub streaming_write: bool,
    /// Backend can stream walk-dir responses.
    pub streaming_walk_dir: bool,
    /// Backend preserves in-order delivery for each opened transfer.
    pub ordered_delivery: bool,
    /// Largest payload the backend accepts for one transfer, or no RustFS-level cap.
    pub max_transfer_size: Option<usize>,
    /// Backend can participate in the behavior-preserving TCP fallback path.
    pub fallback_supported: bool,
}

impl InternodeDataTransportCapabilities {
    #[allow(
        dead_code,
        reason = "capability-negotiation seam; used by transport test doubles (backlog#1823)"
    )]
    pub const fn tcp_http() -> Self {
        Self {
            streaming_read: true,
            streaming_write: true,
            streaming_walk_dir: true,
            ordered_delivery: true,
            max_transfer_size: None,
            fallback_supported: true,
        }
    }
}

#[derive(Debug, Clone)]
#[cfg_attr(
    feature = "internode-transport",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct ReadStreamRequest {
    pub endpoint: String,
    pub disk: String,
    pub volume: String,
    pub path: String,
    pub offset: usize,
    pub length: usize,
    pub stall_timeout: Option<Duration>,
}

#[derive(Debug, Clone)]
#[cfg_attr(
    feature = "internode-transport",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct WriteStreamRequest {
    pub endpoint: String,
    pub disk: String,
    pub volume: String,
    pub path: String,
    pub append: bool,
    pub size: i64,
}

#[derive(Debug, Clone)]
pub struct WalkDirStreamRequest {
    pub endpoint: String,
    pub disk: String,
    pub body: Vec<u8>,
    pub stall_timeout: Option<Duration>,
}

#[derive(Debug, Clone)]
pub struct NsScannerStreamRequest {
    pub endpoint: String,
    pub disk: String,
    pub request_id: Uuid,
    pub server_epoch: Uuid,
    pub session_id: Uuid,
    pub session_sequence: u64,
    pub next_cycle: u64,
    pub leader_epoch: u64,
    pub body: Vec<u8>,
    pub stall_timeout: Option<Duration>,
}

#[derive(Debug, Clone)]
pub struct NsScannerCapabilityRequest {
    pub endpoint: String,
    pub supports_tier_registry_generation: bool,
    pub supports_checkpoint_coverage: bool,
    pub supports_durable_progress: bool,
    pub supports_complete_observation: bool,
    pub supports_usage_watch: bool,
    pub supports_tier_registry_preflight: bool,
}

/// Data-plane stream opener used by `RemoteDisk`.
///
/// This boundary is limited to remote disk streams that can move large payloads.
/// Internode metadata, lock, health, and administrative calls remain on the
/// existing gRPC control plane.
///
/// Buffer ownership, backend selection, and fallback expectations are documented
/// in `crates/ecstore/docs/internode-transport/`.
#[async_trait]
pub trait InternodeDataTransport: Send + Sync + std::fmt::Debug {
    /// Whether shard reads must declare a nonzero byte limit.
    fn requires_bounded_reads(&self) -> bool {
        false
    }

    async fn open_read(&self, request: ReadStreamRequest) -> Result<FileReader>;
    async fn open_read_fresh(&self, request: ReadStreamRequest) -> Result<FileReader> {
        self.open_read(request).await
    }
    /// Opens an owned-chunk stream when this transport can retain receive-buffer
    /// ownership. `None` preserves the established `open_read` fallback.
    async fn open_read_chunks(&self, _request: ReadStreamRequest) -> Result<Option<ChunkReaderBox>> {
        Ok(None)
    }
    async fn open_read_chunks_fresh(&self, request: ReadStreamRequest) -> Result<Option<ChunkReaderBox>> {
        self.open_read_chunks(request).await
    }
    async fn open_write(&self, request: WriteStreamRequest) -> Result<FileWriter>;
    async fn open_walk_dir(&self, request: WalkDirStreamRequest) -> Result<FileReader>;
    async fn open_ns_scanner(&self, _request: NsScannerStreamRequest) -> Result<FileReader> {
        Err(Error::MethodNotAllowed)
    }
    async fn probe_ns_scanner(&self, _request: NsScannerCapabilityRequest) -> Result<Uuid> {
        Err(Error::MethodNotAllowed)
    }
    async fn probe_ns_scanner_capability(&self, request: NsScannerCapabilityRequest) -> Result<NsScannerCapabilityResponse> {
        let server_epoch = self.probe_ns_scanner(request).await?;
        Ok(NsScannerCapabilityResponse {
            version: NS_SCANNER_PROTOCOL_VERSION,
            server_epoch,
            proof: Vec::new(),
            supports_tier_registry_generation: None,
            supports_checkpoint_coverage: None,
            supports_durable_progress: None,
            supports_complete_observation: None,
            usage_watch_proof: None,
            tier_registry_preflight_proof: None,
        })
    }
    // Interface facet nobody calls yet: every transport implements both, but no
    // caller negotiates on them. Kept for the internode transport split
    // (backlog#1350); deleting them would delete the seam and six impls.
    #[allow(dead_code, reason = "unused capability-negotiation facet (backlog#1823)")]
    fn name(&self) -> &'static str;
    #[allow(dead_code, reason = "unused capability-negotiation facet (backlog#1823)")]
    fn capabilities(&self) -> InternodeDataTransportCapabilities;
}

#[derive(Debug, Default)]
pub struct TcpHttpInternodeDataTransport;

#[async_trait]
impl InternodeDataTransport for TcpHttpInternodeDataTransport {
    async fn open_read(&self, request: ReadStreamRequest) -> Result<FileReader> {
        let auth_nonce = Uuid::new_v4();
        let url = build_authenticated_read_file_stream_url(&request, auth_nonce);
        let mut headers = json_headers();
        headers.insert(STREAM_RESPONSE_AUTH_ACCEPT_HEADER, HeaderValue::from_static(STREAM_RESPONSE_AUTH_V2));
        build_auth_headers(&url, &Method::GET, &mut headers)?;
        let reader = HttpReader::new_with_stall_timeout(url.clone(), Method::GET, headers, None, request.stall_timeout).await?;
        if let Some(version) =
            negotiate_response_stream_auth_async(&request.endpoint, reader.response_headers(), *STREAM_RESPONSE_AUTH_STRICT)
                .await?
        {
            Ok(Box::new(AuthenticatedStreamReader::new_with_spec(
                reader,
                AuthenticatedStreamSpec {
                    endpoint: request.endpoint,
                    domain: StreamResponseAuthDomain::ReadFileStream,
                    url,
                    method: Method::GET,
                    nonce: auth_nonce,
                    version,
                    expected_len: request.length,
                },
            )))
        } else {
            Ok(Box::new(reader))
        }
    }

    async fn open_read_fresh(&self, request: ReadStreamRequest) -> Result<FileReader> {
        let auth_nonce = Uuid::new_v4();
        let url = build_authenticated_read_file_stream_url(&request, auth_nonce);
        let mut headers = json_headers();
        headers.insert(STREAM_RESPONSE_AUTH_ACCEPT_HEADER, HeaderValue::from_static(STREAM_RESPONSE_AUTH_V2));
        build_auth_headers(&url, &Method::GET, &mut headers)?;
        let reader =
            HttpReader::new_fresh_connection_with_stall_timeout(url.clone(), Method::GET, headers, None, request.stall_timeout)
                .await?;
        if let Some(version) =
            negotiate_response_stream_auth_async(&request.endpoint, reader.response_headers(), *STREAM_RESPONSE_AUTH_STRICT)
                .await?
        {
            Ok(Box::new(AuthenticatedStreamReader::new_with_spec(
                reader,
                AuthenticatedStreamSpec {
                    endpoint: request.endpoint,
                    domain: StreamResponseAuthDomain::ReadFileStream,
                    url,
                    method: Method::GET,
                    nonce: auth_nonce,
                    version,
                    expected_len: request.length,
                },
            )))
        } else {
            Ok(Box::new(reader))
        }
    }

    async fn open_read_chunks(&self, request: ReadStreamRequest) -> Result<Option<ChunkReaderBox>> {
        let auth_nonce = Uuid::new_v4();
        let url = build_authenticated_read_file_stream_url(&request, auth_nonce);
        let mut headers = json_headers();
        headers.insert(STREAM_RESPONSE_AUTH_ACCEPT_HEADER, HeaderValue::from_static(STREAM_RESPONSE_AUTH_V2));
        build_auth_headers(&url, &Method::GET, &mut headers)?;
        let reader =
            HttpChunkReader::new_with_stall_timeout(url.clone(), Method::GET, headers, None, request.stall_timeout).await?;
        if let Some(version) =
            negotiate_response_stream_auth_async(&request.endpoint, reader.response_headers(), *STREAM_RESPONSE_AUTH_STRICT)
                .await?
        {
            Ok(Some(Box::new(AuthenticatedChunkStreamReader::new_with_spec(
                reader,
                AuthenticatedStreamSpec {
                    endpoint: request.endpoint,
                    domain: StreamResponseAuthDomain::ReadFileStream,
                    url,
                    method: Method::GET,
                    nonce: auth_nonce,
                    version,
                    expected_len: request.length,
                },
            ))))
        } else {
            Ok(Some(Box::new(reader)))
        }
    }

    async fn open_read_chunks_fresh(&self, request: ReadStreamRequest) -> Result<Option<ChunkReaderBox>> {
        let auth_nonce = Uuid::new_v4();
        let url = build_authenticated_read_file_stream_url(&request, auth_nonce);
        let mut headers = json_headers();
        headers.insert(STREAM_RESPONSE_AUTH_ACCEPT_HEADER, HeaderValue::from_static(STREAM_RESPONSE_AUTH_V2));
        build_auth_headers(&url, &Method::GET, &mut headers)?;
        let reader = HttpChunkReader::new_fresh_connection_with_stall_timeout(
            url.clone(),
            Method::GET,
            headers,
            None,
            request.stall_timeout,
        )
        .await?;
        if let Some(version) =
            negotiate_response_stream_auth_async(&request.endpoint, reader.response_headers(), *STREAM_RESPONSE_AUTH_STRICT)
                .await?
        {
            Ok(Some(Box::new(AuthenticatedChunkStreamReader::new_with_spec(
                reader,
                AuthenticatedStreamSpec {
                    endpoint: request.endpoint,
                    domain: StreamResponseAuthDomain::ReadFileStream,
                    url,
                    method: Method::GET,
                    nonce: auth_nonce,
                    version,
                    expected_len: request.length,
                },
            ))))
        } else {
            Ok(Some(Box::new(reader)))
        }
    }

    async fn open_write(&self, request: WriteStreamRequest) -> Result<FileWriter> {
        let memory_reserver = http_writer_memory_reserver();
        let server_epoch = self.put_file_auth_capability(&request.endpoint).await?;
        let auth_scope = server_epoch.map(|server_epoch| (Uuid::new_v4(), server_epoch));
        let size_hint = (!request.append && request.size >= 0).then(|| {
            let base = usize::try_from(request.size).unwrap_or(usize::MAX);
            if auth_scope.is_some() {
                base.saturating_add(crate::storage_api_contracts::internode::PUT_FILE_AUTH_TRAILER_LEN)
            } else {
                base
            }
        });
        let url = build_put_file_stream_url(&request, auth_scope);
        let endpoint = request.endpoint;
        let mut headers = json_headers();
        build_auth_headers(&url, &Method::PUT, &mut headers)?;
        let writer = match memory_reserver {
            Some(reserve) => HttpWriter::new_with_memory_reserver(url.clone(), Method::PUT, headers, reserve).await?,
            None => HttpWriter::new_with_size_hint(url.clone(), Method::PUT, headers, size_hint).await?,
        };
        match auth_scope {
            Some((nonce, server_epoch)) => Ok(Box::new(PutFileAuthWriter::new(writer, url, nonce, endpoint, server_epoch))),
            None => Ok(Box::new(writer)),
        }
    }

    async fn open_walk_dir(&self, request: WalkDirStreamRequest) -> Result<FileReader> {
        let auth_nonce = Uuid::new_v4();
        let url = build_authenticated_walk_dir_url(&request, auth_nonce);
        let mut headers = json_headers();
        headers.insert(STREAM_RESPONSE_AUTH_ACCEPT_HEADER, HeaderValue::from_static(STREAM_RESPONSE_AUTH_V2));
        build_auth_headers(&url, &Method::GET, &mut headers)?;
        let reader =
            HttpReader::new_with_stall_timeout(url.clone(), Method::GET, headers, Some(request.body), request.stall_timeout)
                .await?;
        if let Some(version) =
            negotiate_response_stream_auth_async(&request.endpoint, reader.response_headers(), *STREAM_RESPONSE_AUTH_STRICT)
                .await?
        {
            Ok(Box::new(AuthenticatedStreamReader::new_with_spec(
                reader,
                AuthenticatedStreamSpec {
                    endpoint: request.endpoint,
                    domain: StreamResponseAuthDomain::WalkDir,
                    url,
                    method: Method::GET,
                    nonce: auth_nonce,
                    version,
                    expected_len: 0,
                },
            )))
        } else {
            Ok(Box::new(reader))
        }
    }

    async fn open_ns_scanner(&self, request: NsScannerStreamRequest) -> Result<FileReader> {
        let url = build_ns_scanner_url(&request);
        let mut headers = msgpack_headers();
        build_auth_headers(&url, &Method::POST, &mut headers)?;
        Ok(Box::new(
            HttpReader::new_with_stall_timeout(url, Method::POST, headers, Some(request.body), request.stall_timeout).await?,
        ))
    }

    async fn probe_ns_scanner(&self, request: NsScannerCapabilityRequest) -> Result<Uuid> {
        Ok(self.probe_ns_scanner_capability(request).await?.server_epoch)
    }

    async fn probe_ns_scanner_capability(&self, request: NsScannerCapabilityRequest) -> Result<NsScannerCapabilityResponse> {
        let request = if request.supports_tier_registry_preflight {
            match self.probe_ns_scanner_capability_once(&request).await {
                Ok(response) if response.tier_registry_preflight_proof.is_some() => return Ok(response),
                Err(error) if !ns_scanner_capability_error_allows_legacy(&error) => return Err(error),
                // A strict older parser rejects the marker. A permissive peer ignores it, and
                // an intermediary could strip the independent proof from a current response.
                // Authenticate what this peer grants without the marker under a fresh challenge.
                _ => NsScannerCapabilityRequest {
                    supports_tier_registry_preflight: false,
                    ..request
                },
            }
        } else {
            request
        };
        let request = if request.supports_usage_watch {
            match self.probe_ns_scanner_capability_once(&request).await {
                Ok(response) => return Ok(response),
                Err(error) if ns_scanner_capability_error_allows_legacy(&error) => NsScannerCapabilityRequest {
                    supports_usage_watch: false,
                    ..request
                },
                Err(error) => return Err(error),
            }
        } else {
            request
        };
        let request = if request.supports_complete_observation {
            match self.probe_ns_scanner_capability_once(&request).await {
                Ok(response) => return Ok(response),
                Err(error) if ns_scanner_capability_error_allows_legacy(&error) => NsScannerCapabilityRequest {
                    supports_complete_observation: false,
                    supports_usage_watch: false,
                    ..request
                },
                Err(error) => return Err(error),
            }
        } else {
            request
        };
        let request = if request.supports_durable_progress {
            match self.probe_ns_scanner_capability_once(&request).await {
                Ok(response) => return Ok(response),
                Err(error) if ns_scanner_capability_error_allows_legacy(&error) => NsScannerCapabilityRequest {
                    supports_durable_progress: false,
                    supports_complete_observation: false,
                    supports_usage_watch: false,
                    ..request
                },
                Err(error) => return Err(error),
            }
        } else {
            request
        };
        let request = if request.supports_checkpoint_coverage {
            match self.probe_ns_scanner_capability_once(&request).await {
                Ok(response) => return Ok(response),
                Err(error) if ns_scanner_capability_error_allows_legacy(&error) => NsScannerCapabilityRequest {
                    supports_checkpoint_coverage: false,
                    supports_durable_progress: false,
                    supports_complete_observation: false,
                    supports_usage_watch: false,
                    ..request
                },
                Err(error) => return Err(error),
            }
        } else {
            request
        };
        if request.supports_tier_registry_generation {
            return match self.probe_ns_scanner_capability_once(&request).await {
                Ok(response) => Ok(response),
                Err(marked_error) if ns_scanner_capability_error_allows_legacy(&marked_error) => {
                    // A v3 peer may reject the additive query marker, ignore
                    // it, or return its legacy proof. Retry once without the
                    // marker and only downgrade after that legacy response is
                    // authenticated; an unverified epoch is never trusted.
                    let legacy_request = NsScannerCapabilityRequest {
                        endpoint: request.endpoint.clone(),
                        supports_tier_registry_generation: false,
                        supports_checkpoint_coverage: false,
                        supports_durable_progress: false,
                        supports_complete_observation: false,
                        supports_usage_watch: false,
                        supports_tier_registry_preflight: false,
                    };
                    match self.probe_ns_scanner_capability_once(&legacy_request).await {
                        Ok(mut response) => {
                            response.supports_tier_registry_generation = None;
                            Ok(response)
                        }
                        Err(legacy_error) if ns_scanner_capability_error_allows_legacy(&legacy_error) => {
                            // Some old deployments expose only the legacy
                            // protocol response (or advertise 426). Treat
                            // the pair as an explicit unsupported result so
                            // the scanner can use its coordinator fallback.
                            Err(Error::MethodNotAllowed)
                        }
                        Err(_) => Err(marked_error),
                    }
                }
                // A server failure, network failure, or authentication error
                // is not evidence of an old parser. Do not issue an
                // unauthenticated legacy probe or silently downgrade.
                Err(marked_error) => Err(marked_error),
            };
        }
        self.probe_ns_scanner_capability_once(&request).await
    }

    fn name(&self) -> &'static str {
        DEFAULT_INTERNODE_DATA_TRANSPORT
    }

    fn capabilities(&self) -> InternodeDataTransportCapabilities {
        InternodeDataTransportCapabilities::tcp_http()
    }
}

impl TcpHttpInternodeDataTransport {
    async fn probe_ns_scanner_capability_once(
        &self,
        request: &NsScannerCapabilityRequest,
    ) -> Result<NsScannerCapabilityResponse> {
        let challenge = Uuid::new_v4();
        let url = build_ns_scanner_capability_url(request, challenge);
        let mut headers = msgpack_headers();
        build_auth_headers(&url, &Method::GET, &mut headers)?;
        let reader = HttpReader::new(url, Method::GET, headers, None).await?;
        let mut body = Vec::new();
        reader
            .take(u64::try_from(NS_SCANNER_MAX_CAPABILITY_RESPONSE_SIZE + 1).unwrap_or(u64::MAX))
            .read_to_end(&mut body)
            .await?;
        if body.is_empty() || body.len() > NS_SCANNER_MAX_CAPABILITY_RESPONSE_SIZE {
            return Err(Error::other("invalid remote namespace scanner capability response size"));
        }
        let mut response: NsScannerCapabilityResponse =
            rmp_serde::from_slice(&body).map_err(|_| Error::other("invalid remote namespace scanner capability response"))?;
        if response.version != NS_SCANNER_PROTOCOL_VERSION || response.server_epoch.is_nil() {
            return Err(Error::other("incompatible remote namespace scanner capability response"));
        }
        if request.supports_tier_registry_preflight {
            if let Some(proof) = response.tier_registry_preflight_proof.as_deref() {
                crate::cluster::rpc::verify_ns_scanner_tier_registry_preflight_capability(
                    challenge,
                    response.server_epoch,
                    proof,
                )
                .map_err(|_| Error::other("remote namespace scanner tier registry preflight capability authentication failed"))?;
            }
        } else {
            response.tier_registry_preflight_proof = None;
        }
        if request.supports_usage_watch {
            if let Some(proof) = response.usage_watch_proof.as_deref() {
                crate::cluster::rpc::verify_ns_scanner_usage_watch_capability(challenge, response.server_epoch, proof)
                    .map_err(|_| Error::other("remote namespace scanner usage watch capability authentication failed"))?;
            }
        } else {
            response.usage_watch_proof = None;
        }
        if let Err(err) = verify_ns_scanner_capability_with_usage_capabilities(
            challenge,
            response.server_epoch,
            &response.proof,
            request.supports_tier_registry_generation,
            request.supports_checkpoint_coverage,
            request.supports_durable_progress,
            request.supports_complete_observation,
        ) {
            if request.supports_complete_observation
                && verify_ns_scanner_capability_with_durable_progress(
                    challenge,
                    response.server_epoch,
                    &response.proof,
                    request.supports_tier_registry_generation,
                    request.supports_checkpoint_coverage,
                    request.supports_durable_progress,
                )
                .is_ok()
            {
                normalize_ns_scanner_capability_response(
                    &mut response,
                    request.supports_tier_registry_generation,
                    request.supports_checkpoint_coverage,
                    request.supports_durable_progress,
                    false,
                );
                return Ok(response);
            }
            if request.supports_durable_progress
                && verify_ns_scanner_capability_with_checkpoint_coverage(
                    challenge,
                    response.server_epoch,
                    &response.proof,
                    request.supports_tier_registry_generation,
                    request.supports_checkpoint_coverage,
                )
                .is_ok()
            {
                normalize_ns_scanner_capability_response(
                    &mut response,
                    request.supports_tier_registry_generation,
                    request.supports_checkpoint_coverage,
                    false,
                    false,
                );
                return Ok(response);
            }
            if request.supports_checkpoint_coverage
                && verify_ns_scanner_capability_with_tier_registry_generation(
                    challenge,
                    response.server_epoch,
                    &response.proof,
                    request.supports_tier_registry_generation,
                )
                .is_ok()
            {
                normalize_ns_scanner_capability_response(
                    &mut response,
                    request.supports_tier_registry_generation,
                    false,
                    false,
                    false,
                );
                return Ok(response);
            }
            // A permissive older peer can ignore the additive marker and
            // return a valid legacy-scope proof with HTTP 200. Accept that
            // response only after independently authenticating the legacy
            // scope; all other verification failures remain fail-closed.
            if request.supports_tier_registry_generation && ns_scanner_capability_legacy_proof_is_valid(challenge, &response) {
                response.supports_tier_registry_generation = None;
                response.supports_checkpoint_coverage = None;
                response.supports_durable_progress = None;
                response.supports_complete_observation = None;
                return Ok(response);
            }
            return Err(Error::other(format!("remote namespace scanner capability authentication failed: {err}")));
        }
        // The proof authenticates the requested capability scope, not the
        // optional response field. Derive the client-facing bit from that
        // verified scope so an intermediary cannot strip or rewrite the field
        // and force a silent downgrade after a successful generation-bound
        // handshake.
        normalize_ns_scanner_capability_response(
            &mut response,
            request.supports_tier_registry_generation,
            request.supports_checkpoint_coverage,
            request.supports_durable_progress,
            request.supports_complete_observation,
        );
        Ok(response)
    }

    pub(super) async fn put_file_auth_capability(&self, endpoint: &str) -> Result<Option<Uuid>> {
        resolve_put_file_auth_capability(endpoint, || async {
            tokio::time::timeout(PUT_FILE_CAPABILITY_PROBE_TIMEOUT, self.probe_put_file_auth(endpoint))
                .await
                .map_err(|_| {
                    Error::from(rustfs_rio::internode_http_timeout_error(
                        &Method::GET,
                        &format!("{endpoint}{PUT_FILE_CAPABILITY_PATH}"),
                    ))
                })?
        })
        .await
    }

    async fn probe_put_file_auth(&self, endpoint: &str) -> Result<Option<Uuid>> {
        let challenge = Uuid::new_v4();
        let url = build_put_file_capability_url(endpoint, challenge);
        let mut headers = msgpack_headers();
        build_auth_headers(&url, &Method::GET, &mut headers)?;
        let reader = match HttpReader::new(url, Method::GET, headers, None).await {
            Ok(reader) => reader,
            Err(err) => {
                let err = Error::from(err);
                if matches!(
                    err.internode_http_error_kind(),
                    Some(rustfs_rio::InternodeHttpErrorKind::HttpStatus(status))
                        if put_file_capability_status_is_legacy(status.as_u16())
                ) {
                    return Ok(None);
                }
                return Err(err);
            }
        };
        let mut body = Vec::new();
        reader
            .take(u64::try_from(PUT_FILE_MAX_CAPABILITY_RESPONSE_SIZE + 1).unwrap_or(u64::MAX))
            .read_to_end(&mut body)
            .await?;
        Ok(Some(verify_put_file_capability_response(challenge, &body)?))
    }
}

async fn resolve_put_file_auth_capability<F, Fut>(endpoint: &str, probe: F) -> Result<Option<Uuid>>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<Option<Uuid>>>,
{
    let entry = put_file_capability_cache_entry(endpoint);
    {
        let state = entry.read();
        if let Some(cached) = usable_put_file_capability(&state, Instant::now()) {
            return Ok(cached);
        }
    }

    let flight = {
        let mut state = entry.write();
        if let Some(cached) = usable_put_file_capability(&state, Instant::now()) {
            return Ok(cached);
        }
        if let Some(flight) = state.in_flight.clone() {
            flight
        } else {
            state.generation = state
                .generation
                .checked_add(1)
                .ok_or_else(|| Error::other("put_file capability probe generation exhausted"))?;
            let (v1_was_pinned, pinned_boot_epoch) = match state.cached {
                Some(PutFileCapabilityState::V1 { peer_boot_epoch, .. }) => (true, peer_boot_epoch),
                _ => (false, None),
            };
            let flight = PutFileCapabilityFlight {
                generation: state.generation,
                v1_was_pinned,
                pinned_boot_epoch,
                outcome: Arc::new(OnceCell::new()),
            };
            state.in_flight = Some(flight.clone());
            flight
        }
    };

    let outcome = flight
        .outcome
        .get_or_init(|| async { probe().await.map_err(PutFileCapabilityProbeFailure) })
        .await;

    let rollback_verified = if matches!(outcome, Ok(None)) && flight.v1_was_pinned && !*STREAM_RESPONSE_AUTH_STRICT {
        if let Some(pinned_boot_epoch) = flight.pinned_boot_epoch {
            let cached_boot_epoch = peer_authenticated_boot_epoch_for_addr(endpoint);
            let live_boot_epoch = if cached_boot_epoch.is_some_and(|live| live != pinned_boot_epoch) {
                cached_boot_epoch
            } else {
                probe_authenticated_peer_boot_epoch_for_addr(endpoint, STREAM_AUTH_ROLLBACK_PROBE_TIMEOUT).await
            };
            let verified = live_boot_epoch.is_some_and(|live| live != pinned_boot_epoch);
            if verified {
                info!(
                    event = "internode_put_file_capability_unpinned_on_peer_restart",
                    request_id = %propagated_request_id(),
                    endpoint,
                    pinned_boot_epoch = %pinned_boot_epoch,
                    live_boot_epoch = ?live_boot_epoch,
                    "Allowed put_file legacy fallback after authenticated peer boot_epoch change"
                );
            }
            verified
        } else {
            false
        }
    } else {
        false
    };

    {
        let mut state = entry.write();
        let is_current_flight = state
            .in_flight
            .as_ref()
            .is_some_and(|current| current.generation == flight.generation && Arc::ptr_eq(&current.outcome, &flight.outcome));
        if is_current_flight {
            match outcome {
                Ok(Some(server_epoch)) => {
                    if state.rejected_server_epoch != Some(*server_epoch) {
                        state.rejected_server_epoch = None;
                    }
                    state.cached = Some(PutFileCapabilityState::V1 {
                        server_epoch: *server_epoch,
                        peer_boot_epoch: peer_authenticated_boot_epoch_for_addr(endpoint),
                        revalidate_after: Instant::now() + PUT_FILE_V1_CAPABILITY_TTL,
                    });
                }
                Ok(None) if !flight.v1_was_pinned || rollback_verified => {
                    state.cached = Some(PutFileCapabilityState::LegacyUntil(Instant::now() + PUT_FILE_LEGACY_CAPABILITY_TTL));
                    state.rejected_server_epoch = None;
                }
                Ok(None) | Err(_) => {}
            }
            state.in_flight = None;
        }
    }

    match outcome {
        Ok(Some(server_epoch)) => Ok(Some(*server_epoch)),
        Ok(None) if flight.v1_was_pinned && !rollback_verified => {
            Err(Error::other("remote put_file capability downgrade rejected"))
        }
        Ok(None) => Ok(None),
        Err(failure) => Err(failure.to_error()),
    }
}

fn verify_put_file_capability_response(challenge: Uuid, body: &[u8]) -> Result<Uuid> {
    if body.is_empty() || body.len() > PUT_FILE_MAX_CAPABILITY_RESPONSE_SIZE {
        return Err(Error::other("invalid remote put_file capability response size"));
    }
    let response: PutFileCapabilityResponse =
        rmp_serde::from_slice(body).map_err(|_| Error::other("invalid remote put_file capability response"))?;
    if response.version != PUT_FILE_CAPABILITY_VERSION || response.server_epoch.is_nil() {
        return Err(Error::other("incompatible remote put_file capability response"));
    }
    verify_put_file_capability(challenge, response.server_epoch, response.version, &response.proof)
        .map_err(|err| Error::other(format!("remote put_file capability authentication failed: {err}")))?;
    Ok(response.server_epoch)
}

pub(super) fn build_read_file_stream_url(request: &ReadStreamRequest) -> String {
    format!(
        "{}{}?disk={}&volume={}&path={}&offset={}&length={}",
        request.endpoint,
        READ_FILE_STREAM_PATH,
        urlencoding::encode(&request.disk),
        urlencoding::encode(&request.volume),
        urlencoding::encode(&request.path),
        request.offset,
        request.length
    )
}

fn build_authenticated_read_file_stream_url(request: &ReadStreamRequest, auth_nonce: Uuid) -> String {
    format!(
        "{}&{}={}&{}={}",
        build_read_file_stream_url(request),
        STREAM_RESPONSE_AUTH_QUERY,
        STREAM_RESPONSE_AUTH_V1,
        STREAM_RESPONSE_AUTH_NONCE_QUERY,
        auth_nonce
    )
}

fn build_put_file_stream_url(request: &WriteStreamRequest, auth_scope: Option<(Uuid, Uuid)>) -> String {
    let stream_path = if auth_scope.is_some() {
        PUT_FILE_AUTH_STREAM_PATH
    } else {
        PUT_FILE_STREAM_PATH
    };
    let mut url = format!(
        "{}{}?disk={}&volume={}&path={}&append={}&size={}",
        request.endpoint,
        stream_path,
        urlencoding::encode(&request.disk),
        urlencoding::encode(&request.volume),
        urlencoding::encode(&request.path),
        request.append,
        request.size
    );
    if let Some((nonce, server_epoch)) = auth_scope {
        url.push_str(&format!(
            "&{}={}&{}={}&{}={}",
            PUT_FILE_AUTH_QUERY, PUT_FILE_AUTH_V1, PUT_FILE_NONCE_QUERY, nonce, PUT_FILE_SERVER_EPOCH_QUERY, server_epoch
        ));
    }
    url
}

fn build_put_file_capability_url(endpoint: &str, challenge: Uuid) -> String {
    format!(
        "{}{}?{}={}&{}={}",
        endpoint,
        PUT_FILE_CAPABILITY_PATH,
        PUT_FILE_CAPABILITY_QUERY,
        PUT_FILE_CAPABILITY_VERSION,
        PUT_FILE_CAPABILITY_CHALLENGE_QUERY,
        challenge
    )
}

pub(super) struct PutFileAuthWriter<W> {
    inner: W,
    url: String,
    nonce: Uuid,
    endpoint: String,
    server_epoch: Uuid,
    server_epoch_rejected: bool,
    hasher: Sha256Hasher,
    trailer: Option<Vec<u8>>,
    trailer_offset: usize,
}

impl<W> PutFileAuthWriter<W> {
    pub(super) fn new(inner: W, url: String, nonce: Uuid, endpoint: String, server_epoch: Uuid) -> Self {
        Self {
            inner,
            url,
            nonce,
            endpoint,
            server_epoch,
            server_epoch_rejected: false,
            hasher: Sha256Hasher::new(),
            trailer: None,
            trailer_offset: 0,
        }
    }

    fn ensure_trailer(&mut self) -> std::io::Result<()> {
        if self.trailer.is_some() {
            return Ok(());
        }
        let digest = hex_simd::encode_to_string(self.hasher.clone().finalize(), hex_simd::AsciiCase::Lower);
        self.trailer = Some(build_put_file_auth_trailer(&self.url, &Method::PUT, self.nonce, &digest)?);
        Ok(())
    }

    fn reject_server_epoch_on_conflict(&mut self, error: &io::Error) {
        if self.server_epoch_rejected || !io_error_has_put_file_epoch_conflict(error) {
            return;
        }
        reject_put_file_server_epoch(&self.endpoint, self.server_epoch);
        self.server_epoch_rejected = true;
    }

    fn poll_write_trailer(&mut self, cx: &mut Context<'_>) -> Poll<std::io::Result<()>>
    where
        W: AsyncWrite + Unpin,
    {
        self.ensure_trailer()?;
        let Some(trailer) = self.trailer.as_ref() else {
            return Poll::Ready(Err(std::io::Error::other("put_file auth trailer missing")));
        };
        while self.trailer_offset < trailer.len() {
            let written = match Pin::new(&mut self.inner).poll_write(cx, &trailer[self.trailer_offset..]) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::WriteZero,
                        "failed to write put_file auth trailer",
                    )));
                }
                Poll::Ready(Ok(written)) => written,
                Poll::Ready(Err(err)) => {
                    self.reject_server_epoch_on_conflict(&err);
                    return Poll::Ready(Err(err));
                }
                Poll::Pending => return Poll::Pending,
            };
            self.trailer_offset += written;
        }
        Poll::Ready(Ok(()))
    }
}

fn io_error_has_put_file_epoch_conflict(error: &io::Error) -> bool {
    error
        .get_ref()
        .and_then(|source| source.downcast_ref::<rustfs_rio::InternodeHttpError>())
        .is_some_and(
            |error| matches!(error.kind(), rustfs_rio::InternodeHttpErrorKind::HttpStatus(status) if status.as_u16() == 409),
        )
}

impl<W> AsyncWrite for PutFileAuthWriter<W>
where
    W: AsyncWrite + Unpin,
{
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        if self.trailer.is_some() {
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "cannot write after put_file auth trailer",
            )));
        }
        match Pin::new(&mut self.inner).poll_write(cx, buf) {
            Poll::Ready(Ok(written)) => {
                self.hasher.update(&buf[..written]);
                Poll::Ready(Ok(written))
            }
            Poll::Ready(Err(err)) => {
                self.reject_server_epoch_on_conflict(&err);
                Poll::Ready(Err(err))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        if self.trailer.is_some() {
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "cannot write after put_file auth trailer",
            )));
        }
        match Pin::new(&mut self.inner).poll_write_vectored(cx, bufs) {
            Poll::Ready(Ok(written)) => {
                let mut rem = written;
                for slice in bufs {
                    if rem == 0 {
                        break;
                    }
                    let take = rem.min(slice.len());
                    if take > 0 {
                        self.hasher.update(&slice[..take]);
                        rem -= take;
                    }
                }
                Poll::Ready(Ok(written))
            }
            Poll::Ready(Err(err)) => {
                self.reject_server_epoch_on_conflict(&err);
                Poll::Ready(Err(err))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match Pin::new(&mut self.inner).poll_flush(cx) {
            Poll::Ready(Err(err)) => {
                self.reject_server_epoch_on_conflict(&err);
                Poll::Ready(Err(err))
            }
            other => other,
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.poll_write_trailer(cx) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
            Poll::Pending => return Poll::Pending,
        }
        match Pin::new(&mut self.inner).poll_shutdown(cx) {
            Poll::Ready(Err(err)) => {
                self.reject_server_epoch_on_conflict(&err);
                Poll::Ready(Err(err))
            }
            other => other,
        }
    }
}

fn build_authenticated_walk_dir_url(request: &WalkDirStreamRequest, auth_nonce: Uuid) -> String {
    let body_sha256 = hex_simd::encode_to_string(sha256(&request.body), hex_simd::AsciiCase::Lower);
    format!(
        "{}{}?disk={}&{}={}&{}={}&{}={}&{}={}",
        request.endpoint,
        WALK_DIR_PATH,
        urlencoding::encode(&request.disk),
        WALK_DIR_STREAM_COMPLETION_QUERY,
        WALK_DIR_STREAM_COMPLETION_V1,
        WALK_DIR_BODY_SHA256_QUERY,
        body_sha256,
        STREAM_RESPONSE_AUTH_QUERY,
        STREAM_RESPONSE_AUTH_V1,
        STREAM_RESPONSE_AUTH_NONCE_QUERY,
        auth_nonce
    )
}

fn normalize_ns_scanner_capability_response(
    response: &mut NsScannerCapabilityResponse,
    requested_generation_support: bool,
    requested_checkpoint_coverage: bool,
    requested_durable_progress: bool,
    requested_complete_observation: bool,
) {
    response.supports_tier_registry_generation = requested_generation_support.then_some(true);
    response.supports_checkpoint_coverage = requested_checkpoint_coverage.then_some(true);
    response.supports_durable_progress = requested_durable_progress.then_some(true);
    response.supports_complete_observation = requested_complete_observation.then_some(true);
}

fn ns_scanner_capability_legacy_proof_is_valid(challenge: Uuid, response: &NsScannerCapabilityResponse) -> bool {
    verify_ns_scanner_capability_with_tier_registry_generation(challenge, response.server_epoch, &response.proof, false).is_ok()
}

fn build_ns_scanner_url(request: &NsScannerStreamRequest) -> String {
    let body_sha256 = hex_simd::encode_to_string(sha256(&request.body), hex_simd::AsciiCase::Lower);
    format!(
        "{}{}?disk={}&{}={}&{}={}&{}={}&{}={}&{}={}&{}={}&{}={}",
        request.endpoint,
        NS_SCANNER_PATH,
        urlencoding::encode(&request.disk),
        NS_SCANNER_REQUEST_ID_QUERY,
        request.request_id,
        NS_SCANNER_SERVER_EPOCH_QUERY,
        request.server_epoch,
        NS_SCANNER_SESSION_ID_QUERY,
        request.session_id,
        NS_SCANNER_SESSION_SEQUENCE_QUERY,
        request.session_sequence,
        NS_SCANNER_CYCLE_QUERY,
        request.next_cycle,
        NS_SCANNER_LEADER_EPOCH_QUERY,
        request.leader_epoch,
        NS_SCANNER_BODY_SHA256_QUERY,
        body_sha256
    )
}

fn build_ns_scanner_capability_url(request: &NsScannerCapabilityRequest, challenge: Uuid) -> String {
    let mut url = format!(
        "{}{}?{}={}&{}={}",
        request.endpoint,
        NS_SCANNER_PATH,
        NS_SCANNER_PROTOCOL_VERSION_QUERY,
        NS_SCANNER_PROTOCOL_VERSION,
        NS_SCANNER_CAPABILITY_CHALLENGE_QUERY,
        challenge
    );
    for (requested, key) in [
        (request.supports_tier_registry_generation, NS_SCANNER_TIER_REGISTRY_GENERATION_QUERY),
        (request.supports_checkpoint_coverage, NS_SCANNER_CHECKPOINT_COVERAGE_QUERY),
        (request.supports_durable_progress, NS_SCANNER_DURABLE_PROGRESS_QUERY),
        (request.supports_complete_observation, NS_SCANNER_COMPLETE_OBSERVATION_QUERY),
        (request.supports_usage_watch, "ns_scanner_usage_watch"),
        (request.supports_tier_registry_preflight, NS_SCANNER_TIER_REGISTRY_PREFLIGHT_QUERY),
    ] {
        if requested {
            url.push('&');
            url.push_str(key);
            url.push_str("=true");
        }
    }
    url
}

pub(super) fn json_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(CONTENT_TYPE_JSON));
    headers
}

fn msgpack_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(CONTENT_TYPE_MSGPACK));
    headers
}

fn build_internode_data_transport_result(
    configured_transport: Option<&str>,
) -> std::result::Result<Arc<dyn InternodeDataTransport>, String> {
    match configured_transport.map(str::trim).filter(|transport| !transport.is_empty()) {
        None => Ok(Arc::new(TcpHttpInternodeDataTransport)),
        Some(transport)
            if transport.eq_ignore_ascii_case(DEFAULT_INTERNODE_DATA_TRANSPORT)
                || transport.eq_ignore_ascii_case(INTERNODE_DATA_TRANSPORT_TCP) =>
        {
            Ok(Arc::new(TcpHttpInternodeDataTransport))
        }
        Some(transport) if transport.eq_ignore_ascii_case(INTERNODE_DATA_TRANSPORT_NIXL) => {
            Ok(Arc::new(super::nixl_internode::NixlInternodeDataTransport::from_env()))
        }
        Some(transport) => Err(unsupported_transport_message(transport)),
    }
}

#[allow(
    dead_code,
    reason = "live in the cfg(test) half of build_internode_data_transport_from_env, which bypasses the process static (backlog#1823)"
)]
pub fn build_internode_data_transport(configured_transport: Option<&str>) -> Result<Arc<dyn InternodeDataTransport>> {
    build_internode_data_transport_result(configured_transport).map_err(Error::other)
}

pub fn build_internode_data_transport_from_env() -> Result<Arc<dyn InternodeDataTransport>> {
    let configured_transport = std::env::var(ENV_RUSTFS_INTERNODE_DATA_TRANSPORT).ok();
    #[cfg(test)]
    {
        build_internode_data_transport(configured_transport.as_deref())
    }

    #[cfg(not(test))]
    INTERNODE_DATA_TRANSPORT
        .get_or_init(|| build_internode_data_transport_result(configured_transport.as_deref()))
        .as_ref()
        .map(Arc::clone)
        .map_err(|err| Error::other(err.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::io::AsyncWriteExt;
    use tokio::sync::{Barrier, Notify};

    fn memory_test_write_request(authenticated: bool) -> WriteStreamRequest {
        crate::runtime::sources::ensure_test_rpc_secret();
        let endpoint = format!("http://writer-memory-{}.invalid", Uuid::new_v4());
        put_file_capability_cache_entry(&endpoint).write().cached = Some(if authenticated {
            PutFileCapabilityState::V1 {
                server_epoch: Uuid::new_v4(),
                peer_boot_epoch: None,
                revalidate_after: Instant::now() + PUT_FILE_V1_CAPABILITY_TTL,
            }
        } else {
            PutFileCapabilityState::LegacyUntil(Instant::now() + PUT_FILE_LEGACY_CAPABILITY_TTL)
        });
        WriteStreamRequest {
            endpoint,
            disk: "disk-a".to_owned(),
            volume: "bucket".to_owned(),
            path: "part.1".to_owned(),
            append: false,
            size: 4,
        }
    }

    #[tokio::test]
    async fn http_write_memory_reserver_outlives_only_the_memory_scope() {
        use crate::disk::{BackgroundMemoryBudget, test_resource_units, with_optional_resource_unit};

        assert!(http_writer_memory_reserver().is_none(), "foreground must use the existing writer");
        let memory = BackgroundMemoryBudget::new();
        memory.set_sampled_limit(2 * 1024 * 1024, Duration::from_secs(30));
        let (resources, gates) = test_resource_units(2);
        let request = memory_test_write_request(true);
        let endpoint = request.endpoint.clone();
        let writer = with_optional_resource_unit(
            Some(resources.with_memory_budget(memory.clone())),
            TcpHttpInternodeDataTransport.open_write(request),
        )
        .await;
        PUT_FILE_CAPABILITY_CACHE.write().remove(&endpoint);
        let mut writer = writer.expect("admitted transport writer");
        assert!(
            gates.iter().all(|gate| gate.snapshot().active == 0),
            "the callback must not retain disk units"
        );
        assert_eq!(memory.snapshot().used, 1024 * 1024);
        writer.write_all(b"data").await.expect("buffered bytes");
        writer.flush().await.expect("transfer charged allocation to queue");
        memory.set_sampled_limit(2 * 1024 * 1024, Duration::ZERO);
        writer
            .write_all(&vec![0x5a; 1024 * 1024 - 4])
            .await
            .expect("reuse the already charged tail after observation expiry");
        assert_eq!(memory.snapshot().used, 1024 * 1024, "reuse must not allocate separate storage");
        let error = writer
            .write(b"rejected")
            .await
            .expect_err("expired observation must reject new storage");
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        assert!(
            crate::disk::background_memory::is_memory_pressure(&error),
            "preserve the typed memory-pressure marker"
        );
        assert_eq!(memory.snapshot().used, 1024 * 1024, "queued storage remains charged after expiry");
        drop(writer);
        tokio::task::yield_now().await;
        assert_eq!(memory.snapshot().used, 0);
    }

    #[tokio::test]
    async fn http_write_memory_denial_preserves_the_budget_error() {
        use crate::disk::{BackgroundMemoryBudget, test_resource_units, with_optional_resource_unit};

        for (authenticated, sample) in [false, true].into_iter().flat_map(|authenticated| {
            [
                None,
                Some((1024 * 1024 - 1, Duration::from_secs(30))),
                Some((1024 * 1024, Duration::ZERO)),
            ]
            .into_iter()
            .map(move |sample| (authenticated, sample))
        }) {
            let memory = BackgroundMemoryBudget::new();
            if let Some((limit, valid_for)) = sample {
                memory.set_sampled_limit(limit, valid_for);
            }
            let (resources, _) = test_resource_units(1);
            let request = memory_test_write_request(authenticated);
            let endpoint = request.endpoint.clone();
            let result = with_optional_resource_unit(
                Some(resources.with_memory_budget(memory.clone())),
                TcpHttpInternodeDataTransport.open_write(request),
            )
            .await;
            PUT_FILE_CAPABILITY_CACHE.write().remove(&endpoint);
            let error = match result {
                Err(Error::Io(error)) => error,
                Err(error) => panic!("unexpected transport error: {error}"),
                Ok(_) => panic!("unavailable memory must reject construction"),
            };
            assert!(crate::disk::background_memory::is_memory_pressure(&error));
            assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
            assert_eq!(memory.snapshot().used, 0);
        }
    }

    #[tokio::test]
    async fn admitted_remote_reads_bind_receiver_admission_to_the_http_signature() {
        use crate::disk::with_background_resource_unit;
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use std::num::NonZeroU16;

        crate::runtime::sources::ensure_test_rpc_secret();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("remote admission listener");
        let address = listener.local_addr().expect("remote admission address");
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("remote read connection");
            let mut bytes = Vec::new();
            while !bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                let mut chunk = [0; 1024];
                let read = socket.read(&mut chunk).await.expect("remote read headers");
                assert!(read > 0 && bytes.len() < 16 * 1024, "bounded complete request headers");
                bytes.extend_from_slice(&chunk[..read]);
            }
            let request = std::str::from_utf8(&bytes).expect("HTTP request");
            let mut lines = request.split("\r\n");
            let target = lines
                .next()
                .expect("request line")
                .split_whitespace()
                .nth(1)
                .expect("request target")
                .to_owned();
            let mut headers = HeaderMap::new();
            for line in lines.take_while(|line| !line.is_empty()) {
                let (name, value) = line.split_once(':').expect("header field");
                headers.append(
                    http::header::HeaderName::from_bytes(name.as_bytes()).expect("header name"),
                    HeaderValue::from_str(value.trim()).expect("header value"),
                );
            }
            socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\nhello")
                .await
                .expect("remote read response");
            (target, headers)
        });
        let gate = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
        let resource = gate.try_acquire().expect("sender device admission");
        let mut reader = tokio::time::timeout(
            Duration::from_secs(5),
            with_background_resource_unit(
                resource,
                TcpHttpInternodeDataTransport.open_read(ReadStreamRequest {
                    endpoint: format!("http://{address}"),
                    disk: "disk-a".to_owned(),
                    volume: "bucket".to_owned(),
                    path: "part.1".to_owned(),
                    offset: 0,
                    length: 5,
                    stall_timeout: Some(Duration::from_secs(5)),
                }),
            ),
        )
        .await
        .expect("bounded remote request")
        .expect("remote reader");
        let mut body = Vec::new();
        reader.read_to_end(&mut body).await.expect("complete remote body");
        assert_eq!(body, b"hello");
        let (target, headers) = server.await.expect("remote request capture");
        assert_eq!(gate.snapshot().active, 0, "remote body does not retain the sender's device");
        assert_eq!(
            headers
                .get("x-rustfs-rpc-background-admission")
                .and_then(|value| value.to_str().ok()),
            Some("v1"),
            "resource-controlled remote work must request receiver-side admission"
        );
        crate::cluster::rpc::verify_rpc_signature(&target, &Method::GET, &headers).expect("bound request signature");
        let mut stripped = headers;
        stripped.remove("x-rustfs-rpc-background-admission");
        assert!(
            crate::cluster::rpc::verify_rpc_signature(&target, &Method::GET, &stripped).is_err(),
            "removing background admission must invalidate the signature"
        );
    }

    async fn wait_for_capability_flight_waiters(entry: &PutFileCapabilityCacheEntry, waiters: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let strong_count = entry
                    .read()
                    .in_flight
                    .as_ref()
                    .map(|flight| Arc::strong_count(&flight.outcome))
                    .unwrap_or_default();
                if strong_count > waiters {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("capability callers should join the in-flight probe");
    }

    #[derive(Debug)]
    struct LegacyTestTransport;

    #[derive(Clone, Copy, Debug)]
    enum PutFileFailurePhase {
        Write,
        Flush,
        Shutdown,
    }

    struct PutFileFailureWriter {
        phase: PutFileFailurePhase,
        status: reqwest::StatusCode,
    }

    impl PutFileFailureWriter {
        fn error(&self) -> io::Error {
            rustfs_rio::new_test_internode_http_io_error(rustfs_rio::InternodeHttpErrorKind::HttpStatus(self.status))
        }
    }

    impl tokio::io::AsyncWrite for PutFileFailureWriter {
        fn poll_write(self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
            Poll::Ready(if matches!(self.phase, PutFileFailurePhase::Write) {
                Err(self.error())
            } else {
                Ok(buf.len())
            })
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(if matches!(self.phase, PutFileFailurePhase::Flush) {
                Err(self.error())
            } else {
                Ok(())
            })
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(if matches!(self.phase, PutFileFailurePhase::Shutdown) {
                Err(self.error())
            } else {
                Ok(())
            })
        }
    }

    #[async_trait::async_trait]
    impl InternodeDataTransport for LegacyTestTransport {
        async fn open_read(&self, _request: ReadStreamRequest) -> Result<FileReader> {
            Ok(Box::new(tokio::io::empty()))
        }

        async fn open_write(&self, _request: WriteStreamRequest) -> Result<FileWriter> {
            Ok(Box::new(tokio::io::sink()))
        }

        async fn open_walk_dir(&self, _request: WalkDirStreamRequest) -> Result<FileReader> {
            Ok(Box::new(tokio::io::empty()))
        }

        fn name(&self) -> &'static str {
            "legacy-test"
        }

        fn capabilities(&self) -> InternodeDataTransportCapabilities {
            InternodeDataTransportCapabilities::tcp_http()
        }
    }

    #[cfg(feature = "internode-transport")]
    #[test]
    fn peer_transport_is_selected_once_per_instance() {
        use crate::runtime::instance::InstanceContext;
        let first = InstanceContext::new();
        let second = InstanceContext::new();
        let provider: Arc<dyn InternodeDataTransport> = Arc::new(LegacyTestTransport);
        first
            .select_internode_data_transport(provider.clone(), Some(" LEGACY-TEST "))
            .expect("select external transport");
        let selected = first.internode_data_transport().expect("first instance selection");
        assert!(Arc::ptr_eq(selected, &provider));
        assert!(second.internode_data_transport().is_none());
        assert_eq!(
            first
                .select_internode_data_transport(provider.clone(), Some("tcp"))
                .expect_err("already configured")
                .kind(),
            io::ErrorKind::AlreadyExists
        );
        second
            .select_internode_data_transport(provider.clone(), None)
            .expect("ordinary TCP");
        assert_eq!(
            second.internode_data_transport().expect("ordinary selection").name(),
            DEFAULT_INTERNODE_DATA_TRANSPORT
        );
        let invalid = InstanceContext::new();
        assert!(invalid.select_internode_data_transport(provider, Some("unknown")).is_err());
        assert!(invalid.internode_data_transport().is_none());
    }

    #[tokio::test]
    async fn legacy_transport_defaults_namespace_scanner_to_unsupported() {
        let transport = LegacyTestTransport;

        let probe_err = transport
            .probe_ns_scanner(NsScannerCapabilityRequest {
                endpoint: "http://node1:9000".to_string(),
                supports_tier_registry_generation: false,
                supports_checkpoint_coverage: false,
                supports_durable_progress: false,
                supports_complete_observation: false,
                supports_usage_watch: false,
                supports_tier_registry_preflight: false,
            })
            .await
            .expect_err("legacy transport should report namespace scanner as unsupported");
        assert!(matches!(probe_err, Error::MethodNotAllowed));

        let open_result = transport
            .open_ns_scanner(NsScannerStreamRequest {
                endpoint: "http://node1:9000".to_string(),
                disk: "http://node1:9000/data/rustfs0".to_string(),
                request_id: Uuid::new_v4(),
                server_epoch: Uuid::new_v4(),
                session_id: Uuid::new_v4(),
                session_sequence: 0,
                next_cycle: 7,
                leader_epoch: 9,
                body: Vec::new(),
                stall_timeout: None,
            })
            .await;
        let open_err = match open_result {
            Ok(_) => panic!("legacy transport should not open namespace scanner streams"),
            Err(err) => err,
        };
        assert!(matches!(open_err, Error::MethodNotAllowed));
    }

    #[tokio::test]
    async fn namespace_scanner_preflight_and_watch_proofs_preserve_older_capabilities_and_reject_replay() {
        crate::runtime::sources::ensure_test_rpc_secret();
        for peer in [
            "current",
            "strict-old",
            "watch-only",
            "missing-watch",
            "permissive-old",
            "stripped-preflight",
            "replayed-fallback",
            "stale-watch",
            "stale-preflight",
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("watch capability listener");
            let address = listener.local_addr().expect("listener address");
            let epoch = Uuid::new_v4();
            let requests = match peer {
                "strict-old" => 3,
                "watch-only" | "permissive-old" | "stripped-preflight" | "replayed-fallback" => 2,
                _ => 1,
            };
            let server = tokio::spawn(async move {
                let mut first_challenge = None;
                for index in 0..requests {
                    let (mut socket, _) = listener.accept().await.expect("watch capability request");
                    let mut bytes = Vec::new();
                    while !bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                        let mut chunk = [0; 1024];
                        let read = socket.read(&mut chunk).await.expect("request headers");
                        assert!(read > 0 && bytes.len() < 16 * 1024);
                        bytes.extend_from_slice(&chunk[..read]);
                    }
                    let headers = std::str::from_utf8(&bytes).expect("HTTP headers");
                    let target = headers.split_whitespace().nth(1).expect("target");
                    let url = reqwest::Url::parse(&format!("http://{address}{target}")).expect("request URL");
                    let query: HashMap<_, _> = url.query_pairs().into_owned().collect();
                    assert_eq!(query.contains_key(NS_SCANNER_TIER_REGISTRY_PREFLIGHT_QUERY), index == 0);
                    assert_eq!(query.contains_key("ns_scanner_usage_watch"), index < 2);
                    assert!(query.contains_key(NS_SCANNER_DURABLE_PROGRESS_QUERY));
                    assert!(query.contains_key(NS_SCANNER_COMPLETE_OBSERVATION_QUERY));
                    let challenge = query[NS_SCANNER_CAPABILITY_CHALLENGE_QUERY].parse().expect("challenge");
                    if index == 0 {
                        first_challenge = Some(challenge);
                    } else {
                        assert_ne!(Some(challenge), first_challenge, "fallback must authenticate a fresh request");
                    }
                    if matches!(peer, "strict-old" | "watch-only") && index + 1 < requests {
                        socket
                            .write_all(b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                            .await
                            .expect("old parser rejects only the new field");
                        continue;
                    }
                    // A current server without the marker grants only its authenticated baseline.
                    let extensions = !(matches!(peer, "stripped-preflight" | "replayed-fallback") && index > 0);
                    let proof_challenge = if peer == "replayed-fallback" && index > 0 {
                        first_challenge.expect("first marked request")
                    } else {
                        challenge
                    };
                    let proof = crate::cluster::rpc::sign_ns_scanner_capability_with_usage_capabilities(
                        proof_challenge,
                        epoch,
                        extensions,
                        extensions,
                        extensions,
                        extensions,
                    )
                    .expect("prior capability proof");
                    let usage_watch_proof = match peer {
                        "current" | "watch-only" | "permissive-old" | "stripped-preflight" | "replayed-fallback"
                            if extensions =>
                        {
                            Some(
                                crate::cluster::rpc::sign_ns_scanner_usage_watch_capability(challenge, epoch)
                                    .expect("watch proof"),
                            )
                        }
                        "stale-watch" => Some(
                            crate::cluster::rpc::sign_ns_scanner_usage_watch_capability(Uuid::new_v4(), epoch)
                                .expect("stale watch proof"),
                        ),
                        _ => None,
                    };
                    let tier_registry_preflight_proof = match peer {
                        "current" | "missing-watch" => Some(
                            crate::cluster::rpc::sign_ns_scanner_tier_registry_preflight_capability(challenge, epoch)
                                .expect("preflight proof"),
                        ),
                        "stale-preflight" => Some(
                            crate::cluster::rpc::sign_ns_scanner_tier_registry_preflight_capability(Uuid::new_v4(), epoch)
                                .expect("stale proof"),
                        ),
                        _ => None,
                    };
                    let body = rmp_serde::to_vec_named(&NsScannerCapabilityResponse {
                        version: NS_SCANNER_PROTOCOL_VERSION,
                        server_epoch: epoch,
                        proof,
                        supports_tier_registry_generation: extensions.then_some(true),
                        supports_checkpoint_coverage: extensions.then_some(true),
                        supports_durable_progress: extensions.then_some(true),
                        supports_complete_observation: extensions.then_some(true),
                        usage_watch_proof,
                        tier_registry_preflight_proof,
                    })
                    .expect("capability body");
                    socket
                        .write_all(
                            format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len()).as_bytes(),
                        )
                        .await
                        .expect("response headers");
                    socket.write_all(&body).await.expect("response body");
                }
            });
            let response = tokio::time::timeout(
                Duration::from_secs(10),
                TcpHttpInternodeDataTransport.probe_ns_scanner_capability(NsScannerCapabilityRequest {
                    endpoint: format!("http://{address}"),
                    supports_tier_registry_generation: true,
                    supports_checkpoint_coverage: true,
                    supports_durable_progress: true,
                    supports_complete_observation: true,
                    supports_usage_watch: true,
                    supports_tier_registry_preflight: true,
                }),
            )
            .await
            .expect("bounded probe");
            if matches!(peer, "stale-watch" | "stale-preflight" | "replayed-fallback") {
                assert!(
                    response
                        .expect_err("stale response must fail authentication")
                        .to_string()
                        .contains("authentication failed")
                );
            } else {
                let response = response.expect("verified capability result");
                assert_eq!(
                    response.usage_watch_proof.is_some(),
                    matches!(peer, "current" | "watch-only" | "permissive-old")
                );
                assert_eq!(
                    response.tier_registry_preflight_proof.is_some(),
                    matches!(peer, "current" | "missing-watch")
                );
                let granted = (peer != "stripped-preflight").then_some(true);
                assert_eq!(response.supports_tier_registry_generation, granted);
                assert_eq!(response.supports_checkpoint_coverage, granted);
                assert_eq!(response.supports_durable_progress, granted);
                assert_eq!(response.supports_complete_observation, granted);
            }
            tokio::time::timeout(Duration::from_secs(10), server)
                .await
                .expect("all expected compatibility probes must arrive")
                .expect("capability server");
        }
    }

    #[tokio::test]
    async fn namespace_scanner_checkpoint_capability_authenticates_new_and_legacy_peers() {
        crate::runtime::sources::ensure_test_rpc_secret();
        for peer in ["current", "strict-old", "permissive-old", "invalid-proof", "missing-proof"] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("capability listener");
            let address = listener.local_addr().expect("capability listener address");
            let server_epoch = Uuid::new_v4();
            let server = tokio::spawn(async move {
                let requests = if peer == "strict-old" { 2 } else { 1 };
                for index in 0..requests {
                    let (mut socket, _) = listener.accept().await.expect("capability request");
                    let mut bytes = Vec::new();
                    while !bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                        let mut chunk = [0; 1024];
                        let read = socket.read(&mut chunk).await.expect("capability headers");
                        assert!(read > 0 && bytes.len() < 16 * 1024, "bounded complete capability headers");
                        bytes.extend_from_slice(&chunk[..read]);
                    }
                    let request = std::str::from_utf8(&bytes).expect("HTTP headers");
                    let target = request.split_whitespace().nth(1).expect("HTTP request target");
                    let url = reqwest::Url::parse(&format!("http://{address}{target}")).expect("capability URL");
                    let query: HashMap<_, _> = url.query_pairs().into_owned().collect();
                    assert_eq!(query.get(NS_SCANNER_TIER_REGISTRY_GENERATION_QUERY).map(String::as_str), Some("true"));
                    assert_eq!(query.contains_key(NS_SCANNER_CHECKPOINT_COVERAGE_QUERY), index == 0);
                    if peer == "strict-old" && index == 0 {
                        socket
                            .write_all(b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                            .await
                            .expect("legacy parser rejection");
                        continue;
                    }
                    let challenge = query[NS_SCANNER_CAPABILITY_CHALLENGE_QUERY].parse().expect("challenge UUID");
                    let proof = match peer {
                        "invalid-proof" => vec![0; 32],
                        "missing-proof" => Vec::new(),
                        _ => crate::cluster::rpc::sign_ns_scanner_capability_with_checkpoint_coverage(
                            challenge,
                            server_epoch,
                            true,
                            peer == "current",
                        )
                        .expect("server capability proof"),
                    };
                    let body = rmp_serde::to_vec_named(&NsScannerCapabilityResponse {
                        version: NS_SCANNER_PROTOCOL_VERSION,
                        server_epoch,
                        proof,
                        supports_tier_registry_generation: Some(true),
                        // Strip a supported bit, or forge it for an older peer.
                        supports_checkpoint_coverage: (peer != "current").then_some(true),
                        supports_durable_progress: None,
                        supports_complete_observation: None,
                        usage_watch_proof: None,
                        tier_registry_preflight_proof: None,
                    })
                    .expect("capability response");
                    socket
                        .write_all(
                            format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len()).as_bytes(),
                        )
                        .await
                        .expect("capability response headers");
                    socket.write_all(&body).await.expect("capability response body");
                }
                requests
            });
            let response = tokio::time::timeout(
                Duration::from_secs(10),
                TcpHttpInternodeDataTransport.probe_ns_scanner_capability(NsScannerCapabilityRequest {
                    endpoint: format!("http://{address}"),
                    supports_tier_registry_generation: true,
                    supports_checkpoint_coverage: true,
                    supports_durable_progress: false,
                    supports_complete_observation: false,
                    supports_usage_watch: false,
                    supports_tier_registry_preflight: false,
                }),
            )
            .await
            .expect("bounded capability probe");
            if peer.ends_with("proof") {
                assert!(
                    response
                        .expect_err("unverified capability must fail closed")
                        .to_string()
                        .contains("authentication failed")
                );
            } else {
                let response = response.expect("authenticated capability");
                assert_eq!(response.server_epoch, server_epoch);
                assert_eq!(response.supports_tier_registry_generation, Some(true));
                assert_eq!(response.supports_checkpoint_coverage, (peer == "current").then_some(true));
            }
            assert_eq!(server.await.expect("capability server"), if peer == "strict-old" { 2 } else { 1 });
        }
    }

    #[tokio::test]
    async fn namespace_scanner_durable_progress_capability_authenticates_new_and_legacy_peers() {
        crate::runtime::sources::ensure_test_rpc_secret();
        for peer in ["current", "strict-old", "permissive-old", "invalid-proof", "missing-proof"] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("capability listener");
            let address = listener.local_addr().expect("capability listener address");
            let server_epoch = Uuid::new_v4();
            let server = tokio::spawn(async move {
                let requests = if peer == "strict-old" { 2 } else { 1 };
                for index in 0..requests {
                    let (mut socket, _) = listener.accept().await.expect("capability request");
                    let mut bytes = Vec::new();
                    while !bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                        let mut chunk = [0; 1024];
                        let read = socket.read(&mut chunk).await.expect("capability headers");
                        assert!(read > 0 && bytes.len() < 16 * 1024, "bounded complete capability headers");
                        bytes.extend_from_slice(&chunk[..read]);
                    }
                    let request = std::str::from_utf8(&bytes).expect("HTTP headers");
                    let target = request.split_whitespace().nth(1).expect("HTTP request target");
                    let url = reqwest::Url::parse(&format!("http://{address}{target}")).expect("capability URL");
                    let query: HashMap<_, _> = url.query_pairs().into_owned().collect();
                    assert_eq!(query.get(NS_SCANNER_TIER_REGISTRY_GENERATION_QUERY).map(String::as_str), Some("true"));
                    assert_eq!(query.contains_key(NS_SCANNER_DURABLE_PROGRESS_QUERY), index == 0);
                    if peer == "strict-old" && index == 0 {
                        socket
                            .write_all(b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                            .await
                            .expect("legacy parser rejection");
                        continue;
                    }
                    let challenge = query[NS_SCANNER_CAPABILITY_CHALLENGE_QUERY].parse().expect("challenge UUID");
                    let proof = match peer {
                        "invalid-proof" => vec![0; 32],
                        "missing-proof" => Vec::new(),
                        _ => crate::cluster::rpc::sign_ns_scanner_capability_with_durable_progress(
                            challenge,
                            server_epoch,
                            true,
                            true,
                            peer == "current",
                        )
                        .expect("server capability proof"),
                    };
                    let body = rmp_serde::to_vec_named(&NsScannerCapabilityResponse {
                        version: NS_SCANNER_PROTOCOL_VERSION,
                        server_epoch,
                        proof,
                        supports_tier_registry_generation: Some(true),
                        // Strip a supported bit, or forge it for an older peer.
                        supports_checkpoint_coverage: Some(true),
                        supports_durable_progress: (peer != "current").then_some(true),
                        supports_complete_observation: None,
                        usage_watch_proof: None,
                        tier_registry_preflight_proof: None,
                    })
                    .expect("capability response");
                    socket
                        .write_all(
                            format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len()).as_bytes(),
                        )
                        .await
                        .expect("capability response headers");
                    socket.write_all(&body).await.expect("capability response body");
                }
                requests
            });
            let response = tokio::time::timeout(
                Duration::from_secs(10),
                TcpHttpInternodeDataTransport.probe_ns_scanner_capability(NsScannerCapabilityRequest {
                    endpoint: format!("http://{address}"),
                    supports_tier_registry_generation: true,
                    supports_checkpoint_coverage: true,
                    supports_durable_progress: true,
                    supports_complete_observation: false,
                    supports_usage_watch: false,
                    supports_tier_registry_preflight: false,
                }),
            )
            .await
            .expect("bounded capability probe");
            if peer.ends_with("proof") {
                assert!(
                    response
                        .expect_err("unverified capability must fail closed")
                        .to_string()
                        .contains("authentication failed")
                );
            } else {
                let response = response.expect("authenticated capability");
                assert_eq!(response.server_epoch, server_epoch);
                assert_eq!(response.supports_tier_registry_generation, Some(true));
                assert_eq!(response.supports_checkpoint_coverage, Some(true));
                assert_eq!(response.supports_durable_progress, (peer == "current").then_some(true));
            }
            assert_eq!(server.await.expect("capability server"), if peer == "strict-old" { 2 } else { 1 });
        }
    }

    #[tokio::test]
    async fn namespace_scanner_complete_observation_capability_authenticates_new_and_legacy_peers() {
        crate::runtime::sources::ensure_test_rpc_secret();
        for peer in ["current", "strict-old", "permissive-old", "invalid-proof", "missing-proof"] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("capability listener");
            let address = listener.local_addr().expect("capability listener address");
            let server_epoch = Uuid::new_v4();
            let server = tokio::spawn(async move {
                let requests = if peer == "strict-old" { 2 } else { 1 };
                for index in 0..requests {
                    let (mut socket, _) = listener.accept().await.expect("capability request");
                    let mut bytes = Vec::new();
                    while !bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                        let mut chunk = [0; 1024];
                        let read = socket.read(&mut chunk).await.expect("capability headers");
                        assert!(read > 0 && bytes.len() < 16 * 1024, "bounded complete capability headers");
                        bytes.extend_from_slice(&chunk[..read]);
                    }
                    let request = std::str::from_utf8(&bytes).expect("HTTP headers");
                    let target = request.split_whitespace().nth(1).expect("HTTP request target");
                    let url = reqwest::Url::parse(&format!("http://{address}{target}")).expect("capability URL");
                    let query: HashMap<_, _> = url.query_pairs().into_owned().collect();
                    assert_eq!(query.get(NS_SCANNER_TIER_REGISTRY_GENERATION_QUERY).map(String::as_str), Some("true"));
                    assert_eq!(query.contains_key(NS_SCANNER_COMPLETE_OBSERVATION_QUERY), index == 0);
                    if peer == "strict-old" && index == 0 {
                        socket
                            .write_all(b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                            .await
                            .expect("legacy parser rejection");
                        continue;
                    }
                    let challenge = query[NS_SCANNER_CAPABILITY_CHALLENGE_QUERY].parse().expect("challenge UUID");
                    let proof = match peer {
                        "invalid-proof" => vec![0; 32],
                        "missing-proof" => Vec::new(),
                        _ => crate::cluster::rpc::sign_ns_scanner_capability_with_usage_capabilities(
                            challenge,
                            server_epoch,
                            true,
                            true,
                            true,
                            peer == "current",
                        )
                        .expect("server capability proof"),
                    };
                    let body = rmp_serde::to_vec_named(&NsScannerCapabilityResponse {
                        version: NS_SCANNER_PROTOCOL_VERSION,
                        server_epoch,
                        proof,
                        supports_tier_registry_generation: Some(true),
                        // Strip a supported bit, or forge it for an older peer.
                        supports_checkpoint_coverage: Some(true),
                        supports_durable_progress: Some(true),
                        supports_complete_observation: (peer != "current").then_some(true),
                        usage_watch_proof: None,
                        tier_registry_preflight_proof: None,
                    })
                    .expect("capability response");
                    socket
                        .write_all(
                            format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len()).as_bytes(),
                        )
                        .await
                        .expect("capability response headers");
                    socket.write_all(&body).await.expect("capability response body");
                }
                requests
            });
            let response = tokio::time::timeout(
                Duration::from_secs(10),
                TcpHttpInternodeDataTransport.probe_ns_scanner_capability(NsScannerCapabilityRequest {
                    endpoint: format!("http://{address}"),
                    supports_tier_registry_generation: true,
                    supports_checkpoint_coverage: true,
                    supports_durable_progress: true,
                    supports_complete_observation: true,
                    supports_usage_watch: false,
                    supports_tier_registry_preflight: false,
                }),
            )
            .await
            .expect("bounded capability probe");
            if peer.ends_with("proof") {
                assert!(
                    response
                        .expect_err("unverified capability must fail closed")
                        .to_string()
                        .contains("authentication failed")
                );
            } else {
                let response = response.expect("authenticated capability");
                assert_eq!(response.server_epoch, server_epoch);
                assert_eq!(response.supports_tier_registry_generation, Some(true));
                assert_eq!(response.supports_checkpoint_coverage, Some(true));
                assert_eq!(response.supports_durable_progress, Some(true));
                assert_eq!(response.supports_complete_observation, (peer == "current").then_some(true));
            }
            assert_eq!(server.await.expect("capability server"), if peer == "strict-old" { 2 } else { 1 });
        }
    }

    #[tokio::test]
    async fn walk_dir_restores_explicit_remote_missing_error() {
        let _ = rustfs_credentials::set_global_rpc_secret("walk-dir-error-test-secret".to_string());
        let listener = match tokio::net::TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == io::ErrorKind::PermissionDenied => return,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = listener.local_addr().expect("test listener address should be available");
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("test server should accept the request");
            let mut request = [0_u8; 2048];
            let _ = socket.read(&mut request).await.expect("request should be readable");
            socket
                .write_all(
                    b"HTTP/1.1 500 Internal Server Error\r\nx-rustfs-disk-error: file-not-found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                )
                .await
                .expect("typed disk error response should be writable");
        });

        let endpoint = format!("http://{addr}");
        let error = match TcpHttpInternodeDataTransport
            .open_walk_dir(WalkDirStreamRequest {
                endpoint: endpoint.clone(),
                disk: "disk-a".to_string(),
                body: b"{}".to_vec(),
                stall_timeout: Some(Duration::from_secs(2)),
            })
            .await
        {
            Ok(_) => panic!("an explicit remote missing-path response must fail the open"),
            Err(error) => error,
        };

        assert!(matches!(error, Error::FileNotFound));
        server.await.expect("test server task should finish");
    }

    #[test]
    fn tcp_http_capabilities_are_behavior_preserving() {
        let transport = TcpHttpInternodeDataTransport;

        assert_eq!(transport.name(), DEFAULT_INTERNODE_DATA_TRANSPORT);
        assert_eq!(
            transport.capabilities(),
            InternodeDataTransportCapabilities {
                streaming_read: true,
                streaming_write: true,
                streaming_walk_dir: true,
                ordered_delivery: true,
                max_transfer_size: None,
                fallback_supported: true,
            }
        );
    }

    #[test]
    fn tcp_http_capabilities_are_conservative() {
        let capabilities = TcpHttpInternodeDataTransport.capabilities();

        assert!(capabilities.ordered_delivery);
        assert_eq!(capabilities.max_transfer_size, None);
        assert!(capabilities.fallback_supported);
    }

    #[test]
    fn read_file_stream_url_encodes_query_values() {
        let url = build_read_file_stream_url(&ReadStreamRequest {
            endpoint: "http://node1:9000".to_string(),
            disk: "http://node1:9000/data/rustfs0".to_string(),
            volume: ".rustfs.sys".to_string(),
            path: "pool.bin/../part.1".to_string(),
            offset: 7,
            length: 11,
            stall_timeout: None,
        });

        assert_eq!(
            url,
            "http://node1:9000/rustfs/rpc/read_file_stream?disk=http%3A%2F%2Fnode1%3A9000%2Fdata%2Frustfs0&volume=.rustfs.sys&path=pool.bin%2F..%2Fpart.1&offset=7&length=11"
        );
    }

    #[test]
    fn put_file_stream_url_encodes_query_values() {
        let url = build_put_file_stream_url(
            &WriteStreamRequest {
                endpoint: "http://node1:9000".to_string(),
                disk: "http://node1:9000/data/rustfs0".to_string(),
                volume: "bucket".to_string(),
                path: "object/part.1".to_string(),
                append: false,
                size: 4096,
            },
            None,
        );

        assert_eq!(
            url,
            "http://node1:9000/rustfs/rpc/put_file_stream?disk=http%3A%2F%2Fnode1%3A9000%2Fdata%2Frustfs0&volume=bucket&path=object%2Fpart.1&append=false&size=4096"
        );
    }

    #[test]
    fn put_file_stream_url_advertises_auth_nonce_when_enabled() {
        let nonce = Uuid::parse_str("11111111-2222-4333-8444-555555555555").expect("nonce");
        let server_epoch = Uuid::parse_str("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee").expect("server epoch");
        let url = build_put_file_stream_url(
            &WriteStreamRequest {
                endpoint: "http://node1:9000".to_string(),
                disk: "http://node1:9000/data/rustfs0".to_string(),
                volume: "bucket".to_string(),
                path: "object/part.1".to_string(),
                append: false,
                size: 4096,
            },
            Some((nonce, server_epoch)),
        );

        assert_eq!(
            url,
            concat!(
                "http://node1:9000/rustfs/rpc/put_file_stream_v1?disk=http%3A%2F%2Fnode1%3A9000%2Fdata%2Frustfs0",
                "&volume=bucket&path=object%2Fpart.1&append=false&size=4096",
                "&put_file_auth=digest-trailer-v1&put_file_nonce=11111111-2222-4333-8444-555555555555",
                "&put_file_server_epoch=aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
            )
        );
    }

    #[test]
    fn put_file_capability_url_binds_version_and_challenge() {
        let challenge = Uuid::parse_str("11111111-2222-4333-8444-555555555555").expect("challenge");

        assert_eq!(
            build_put_file_capability_url("http://node1:9000", challenge),
            concat!(
                "http://node1:9000/rustfs/rpc/put_file_capability?put_file_capability=1",
                "&put_file_challenge=11111111-2222-4333-8444-555555555555"
            )
        );
    }

    #[test]
    fn put_file_capability_legacy_statuses_are_exact() {
        assert!(put_file_capability_status_is_legacy(404));
        for status in [200, 400, 401, 403, 405, 408, 426, 429, 500, 503] {
            assert!(!put_file_capability_status_is_legacy(status));
        }
    }

    #[test]
    fn put_file_capability_timeout_is_retryable() {
        let error = Error::from(rustfs_rio::internode_http_timeout_error(
            &Method::GET,
            "http://node:9000/rustfs/rpc/put_file_capability",
        ));

        assert_eq!(
            error.internode_http_error_kind(),
            Some(rustfs_rio::InternodeHttpErrorKind::ConnectTimeout)
        );
        assert!(error.is_retryable_internode_write_failure());
    }

    #[tokio::test]
    async fn put_file_capability_cache_pins_v1_and_honors_live_legacy_ttl() {
        let transport = TcpHttpInternodeDataTransport;
        let v1_endpoint = format!("http://v1-{}.invalid", Uuid::new_v4());
        let v1_entry = put_file_capability_cache_entry(&v1_endpoint);
        let server_epoch = Uuid::new_v4();
        v1_entry.write().cached = Some(PutFileCapabilityState::V1 {
            server_epoch,
            peer_boot_epoch: None,
            revalidate_after: Instant::now() + PUT_FILE_V1_CAPABILITY_TTL,
        });
        assert_eq!(
            transport.put_file_auth_capability(&v1_endpoint).await.expect("v1 cache"),
            Some(server_epoch)
        );
        let cache_probe_called = AtomicBool::new(false);
        assert_eq!(
            resolve_put_file_auth_capability(&v1_endpoint, || async {
                cache_probe_called.store(true, Ordering::SeqCst);
                Ok(None)
            })
            .await
            .expect("live v1 cache"),
            Some(server_epoch)
        );
        assert!(!cache_probe_called.load(Ordering::SeqCst));
        v1_entry.write().cached = Some(PutFileCapabilityState::V1 {
            server_epoch,
            peer_boot_epoch: None,
            revalidate_after: Instant::now(),
        });
        assert!(
            resolve_put_file_auth_capability(&v1_endpoint, || async { Ok(None) })
                .await
                .is_err()
        );
        let replacement_epoch = Uuid::new_v4();
        assert_eq!(
            resolve_put_file_auth_capability(&v1_endpoint, || async { Ok(Some(replacement_epoch)) })
                .await
                .expect("authenticated replacement should refresh the epoch"),
            Some(replacement_epoch)
        );

        let legacy_endpoint = format!("http://legacy-{}.invalid", Uuid::new_v4());
        let legacy_entry = put_file_capability_cache_entry(&legacy_endpoint);
        legacy_entry.write().cached = Some(PutFileCapabilityState::LegacyUntil(Instant::now() + PUT_FILE_LEGACY_CAPABILITY_TTL));
        assert!(
            transport
                .put_file_auth_capability(&legacy_endpoint)
                .await
                .expect("legacy cache")
                .is_none()
        );

        let expired_endpoint = format!("http://expired-legacy-{}.invalid", Uuid::new_v4());
        let expired_entry = put_file_capability_cache_entry(&expired_endpoint);
        expired_entry.write().cached = Some(PutFileCapabilityState::LegacyUntil(Instant::now()));
        let reprobed = std::sync::atomic::AtomicBool::new(false);
        assert_eq!(
            resolve_put_file_auth_capability(&expired_endpoint, || async {
                reprobed.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(Some(server_epoch))
            })
            .await
            .expect("expired legacy cache should reprobe"),
            Some(server_epoch)
        );
        assert!(reprobed.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn legacy_put_file_capability_omits_the_auth_trailer_protocol() {
        let endpoint = format!("http://legacy-selection-{}.invalid", Uuid::new_v4());
        let server_epoch = resolve_put_file_auth_capability(&endpoint, || async { Ok(None) })
            .await
            .expect("legacy capability result");
        let auth_scope = server_epoch.map(|epoch| (Uuid::new_v4(), epoch));
        let url = build_put_file_stream_url(
            &WriteStreamRequest {
                endpoint,
                disk: "http://node1:9000/data/rustfs0".to_string(),
                volume: "bucket".to_string(),
                path: "object/part.1".to_string(),
                append: false,
                size: 4096,
            },
            auth_scope,
        );

        assert!(auth_scope.is_none());
        assert!(!url.contains(PUT_FILE_AUTH_QUERY));
        assert!(!url.contains(PUT_FILE_NONCE_QUERY));
    }

    #[tokio::test]
    async fn put_file_capability_probe_is_singleflight_per_endpoint() {
        let endpoint = format!("http://singleflight-{}.invalid", Uuid::new_v4());
        let entry = put_file_capability_cache_entry(&endpoint);
        let calls = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(Notify::new());
        let start = Arc::new(Barrier::new(65));
        let mut tasks = Vec::with_capacity(64);

        for _ in 0..64 {
            let endpoint = endpoint.clone();
            let calls = Arc::clone(&calls);
            let release = Arc::clone(&release);
            let start = Arc::clone(&start);
            tasks.push(tokio::spawn(async move {
                start.wait().await;
                resolve_put_file_auth_capability(&endpoint, || async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    release.notified().await;
                    Err(Error::from(rustfs_rio::new_test_internode_http_io_error(
                        rustfs_rio::InternodeHttpErrorKind::ConnectionRefused,
                    )))
                })
                .await
            }));
        }

        start.wait().await;
        wait_for_capability_flight_waiters(&entry, 64).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        release.notify_waiters();

        let results = tokio::time::timeout(Duration::from_secs(1), futures::future::join_all(tasks))
            .await
            .expect("all callers should finish within one probe window");
        for result in results {
            let error = result.expect("capability task should finish").expect_err("probe should fail");
            assert_eq!(
                error.internode_http_error_kind(),
                Some(rustfs_rio::InternodeHttpErrorKind::ConnectionRefused)
            );
            assert!(error.is_retryable_internode_write_failure());
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn put_file_capability_probe_recovers_when_initializer_is_cancelled() {
        let endpoint = format!("http://cancelled-singleflight-{}.invalid", Uuid::new_v4());
        let entry = put_file_capability_cache_entry(&endpoint);
        let calls = Arc::new(AtomicUsize::new(0));
        let initializer_started = Arc::new(Notify::new());
        let never_release = Arc::new(Notify::new());

        let first = {
            let endpoint = endpoint.clone();
            let calls = Arc::clone(&calls);
            let initializer_started = Arc::clone(&initializer_started);
            let never_release = Arc::clone(&never_release);
            tokio::spawn(async move {
                resolve_put_file_auth_capability(&endpoint, || async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    initializer_started.notify_one();
                    never_release.notified().await;
                    Ok(Some(Uuid::new_v4()))
                })
                .await
            })
        };
        initializer_started.notified().await;

        let replacement_epoch = Uuid::new_v4();
        let second = {
            let endpoint = endpoint.clone();
            let calls = Arc::clone(&calls);
            tokio::spawn(async move {
                resolve_put_file_auth_capability(&endpoint, || async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(Some(replacement_epoch))
                })
                .await
            })
        };
        wait_for_capability_flight_waiters(&entry, 2).await;
        first.abort();
        assert!(first.await.expect_err("initializer should be cancelled").is_cancelled());

        assert_eq!(
            second.await.expect("waiter should finish").expect("waiter should take over"),
            Some(replacement_epoch)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn put_file_capability_probe_recovers_after_all_callers_cancel() {
        let endpoint = format!("http://all-cancelled-{}.invalid", Uuid::new_v4());
        let entry = put_file_capability_cache_entry(&endpoint);
        let calls = Arc::new(AtomicUsize::new(0));
        let initializer_started = Arc::new(Notify::new());
        let never_release = Arc::new(Notify::new());

        let first = {
            let endpoint = endpoint.clone();
            let calls = Arc::clone(&calls);
            let initializer_started = Arc::clone(&initializer_started);
            let never_release = Arc::clone(&never_release);
            tokio::spawn(async move {
                resolve_put_file_auth_capability(&endpoint, || async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    initializer_started.notify_one();
                    never_release.notified().await;
                    Ok(None)
                })
                .await
            })
        };
        initializer_started.notified().await;
        let second = {
            let endpoint = endpoint.clone();
            let calls = Arc::clone(&calls);
            tokio::spawn(async move {
                resolve_put_file_auth_capability(&endpoint, || async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(None)
                })
                .await
            })
        };
        wait_for_capability_flight_waiters(&entry, 2).await;
        first.abort();
        second.abort();
        assert!(first.await.expect_err("initializer should be cancelled").is_cancelled());
        assert!(second.await.expect_err("waiter should be cancelled").is_cancelled());

        let server_epoch = Uuid::new_v4();
        assert_eq!(
            resolve_put_file_auth_capability(&endpoint, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(Some(server_epoch))
            })
            .await
            .expect("later caller should initialize the abandoned flight"),
            Some(server_epoch)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn put_file_capability_failed_wave_can_retry_immediately() {
        let endpoint = format!("http://retry-after-failure-{}.invalid", Uuid::new_v4());
        let first = resolve_put_file_auth_capability(&endpoint, || async { Err(Error::Timeout) }).await;
        assert!(matches!(first, Err(Error::Timeout)));

        let server_epoch = Uuid::new_v4();
        assert_eq!(
            resolve_put_file_auth_capability(&endpoint, || async { Ok(Some(server_epoch)) })
                .await
                .expect("new request should reprobe"),
            Some(server_epoch)
        );
    }

    #[tokio::test]
    async fn put_file_capability_probes_different_endpoints_in_parallel() {
        let first_endpoint = format!("http://parallel-a-{}.invalid", Uuid::new_v4());
        let second_endpoint = format!("http://parallel-b-{}.invalid", Uuid::new_v4());
        let probes_started = Arc::new(Barrier::new(2));
        let first_barrier = Arc::clone(&probes_started);
        let second_barrier = Arc::clone(&probes_started);

        let results = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                resolve_put_file_auth_capability(&first_endpoint, || async move {
                    first_barrier.wait().await;
                    Ok(None)
                }),
                resolve_put_file_auth_capability(&second_endpoint, || async move {
                    second_barrier.wait().await;
                    Ok(None)
                })
            )
        })
        .await
        .expect("different endpoints should not serialize");
        assert!(results.0.expect("first result").is_none());
        assert!(results.1.expect("second result").is_none());
    }

    #[tokio::test]
    async fn stale_put_file_capability_flight_cannot_overwrite_newer_state() {
        let endpoint = format!("http://stale-flight-{}.invalid", Uuid::new_v4());
        let entry = put_file_capability_cache_entry(&endpoint);
        let probe_started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let stale_epoch = Uuid::new_v4();
        let newer_epoch = Uuid::new_v4();

        let task = {
            let endpoint = endpoint.clone();
            let probe_started = Arc::clone(&probe_started);
            let release = Arc::clone(&release);
            tokio::spawn(async move {
                resolve_put_file_auth_capability(&endpoint, || async move {
                    probe_started.notify_one();
                    release.notified().await;
                    Ok(Some(stale_epoch))
                })
                .await
            })
        };
        probe_started.notified().await;
        {
            let mut state = entry.write();
            state.generation = state.generation.checked_add(1).expect("test generation should advance");
            state.cached = Some(PutFileCapabilityState::V1 {
                server_epoch: newer_epoch,
                peer_boot_epoch: None,
                revalidate_after: Instant::now() + PUT_FILE_V1_CAPABILITY_TTL,
            });
            state.in_flight = None;
        }
        release.notify_one();
        assert_eq!(
            task.await.expect("stale task should finish").expect("stale probe result"),
            Some(stale_epoch)
        );
        assert_eq!(fresh_put_file_capability(entry.read().cached, Instant::now()), Some(Some(newer_epoch)));
    }

    #[test]
    fn put_file_capability_response_fails_closed_on_malformed_or_unbound_data() {
        let _ = rustfs_credentials::set_global_rpc_secret("put-file-capability-response-test-secret".to_string());
        let challenge = Uuid::parse_str("11111111-2222-4333-8444-555555555555").expect("challenge");
        let server_epoch = Uuid::parse_str("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee").expect("server epoch");
        let proof = crate::cluster::rpc::sign_put_file_capability(challenge, server_epoch, PUT_FILE_CAPABILITY_VERSION)
            .expect("proof should build");
        let response = PutFileCapabilityResponse {
            version: PUT_FILE_CAPABILITY_VERSION,
            server_epoch,
            proof,
        };
        let body = rmp_serde::to_vec_named(&response).expect("response should encode");

        assert_eq!(
            verify_put_file_capability_response(challenge, &body).expect("response should verify"),
            server_epoch
        );
        assert!(verify_put_file_capability_response(Uuid::new_v4(), &body).is_err());
        assert!(verify_put_file_capability_response(challenge, &body[..body.len() - 1]).is_err());
        assert!(verify_put_file_capability_response(challenge, &[]).is_err());
        assert!(verify_put_file_capability_response(challenge, &vec![0_u8; PUT_FILE_MAX_CAPABILITY_RESPONSE_SIZE + 1]).is_err());
    }

    #[tokio::test]
    async fn put_file_auth_writer_appends_trailer_on_shutdown() {
        use tokio::io::AsyncWriteExt;

        let _ = rustfs_credentials::set_global_rpc_secret("put-file-auth-writer-test-secret".to_string());
        let nonce = Uuid::parse_str("11111111-2222-4333-8444-555555555555").expect("nonce");
        let server_epoch = Uuid::parse_str("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee").expect("server epoch");
        let endpoint = "http://node1:9000".to_string();
        let url = concat!(
            "http://node1:9000/rustfs/rpc/put_file_stream?disk=disk-a&volume=bucket&path=object%2Fpart.1",
            "&append=false&size=11&put_file_auth=digest-trailer-v1&put_file_nonce=11111111-2222-4333-8444-555555555555"
        )
        .to_string();
        let mut sink = Vec::new();

        {
            let mut writer = PutFileAuthWriter::new(&mut sink, url.clone(), nonce, endpoint, server_epoch);
            writer.write_all(b"hello world").await.expect("body write should succeed");
            writer.shutdown().await.expect("shutdown should append auth trailer");
            let err = writer
                .write_all(b"!")
                .await
                .expect_err("post-trailer writes must be rejected");
            assert_eq!(err.kind(), std::io::ErrorKind::BrokenPipe);
        }

        assert_eq!(&sink[..11], b"hello world");
        let trailer = &sink[11..];
        let expected_digest = hex_simd::encode_to_string(Sha256::digest(b"hello world"), hex_simd::AsciiCase::Lower);
        let verified = crate::cluster::rpc::verify_put_file_auth_trailer(&url, &Method::PUT, nonce, trailer)
            .expect("emitted trailer should verify");
        assert_eq!(verified, expected_digest);
    }

    #[tokio::test]
    async fn put_file_auth_writer_vectored_partial_writes_hash_exact_written_prefix() {
        use std::io::IoSlice;
        use tokio::io::AsyncWriteExt;

        struct MaxStepWriter {
            buf: Vec<u8>,
            max_step: usize,
        }

        impl AsyncWrite for MaxStepWriter {
            fn poll_write(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, src: &[u8]) -> Poll<std::io::Result<usize>> {
                let take = src.len().min(self.max_step);
                self.buf.extend_from_slice(&src[..take]);
                Poll::Ready(Ok(take))
            }

            fn poll_write_vectored(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                bufs: &[IoSlice<'_>],
            ) -> Poll<std::io::Result<usize>> {
                let mut left = self.max_step;
                let mut written = 0usize;
                for slice in bufs {
                    if left == 0 {
                        break;
                    }
                    let take = slice.len().min(left);
                    self.buf.extend_from_slice(&slice[..take]);
                    left -= take;
                    written += take;
                }
                Poll::Ready(Ok(written))
            }

            fn is_write_vectored(&self) -> bool {
                true
            }

            fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let _ = rustfs_credentials::set_global_rpc_secret("put-file-auth-vectored-test-secret".to_string());
        let nonce = Uuid::parse_str("21212121-2222-4333-8444-555555555555").expect("nonce");
        let server_epoch = Uuid::parse_str("bbbbbbbb-bbbb-4ccc-8ddd-eeeeeeeeeeee").expect("server epoch");
        let url = concat!(
            "http://node1:9000/rustfs/rpc/put_file_stream_v1?disk=disk-a&volume=bucket&path=object%2Fpart.1",
            "&append=false&size=15&put_file_auth=digest-trailer-v1&put_file_nonce=21212121-2222-4333-8444-555555555555"
        )
        .to_string();
        let mut inner = MaxStepWriter {
            buf: Vec::new(),
            max_step: 6,
        };

        {
            let mut writer =
                PutFileAuthWriter::new(&mut inner, url.clone(), nonce, "http://node1:9000".to_string(), server_epoch);
            assert!(writer.is_write_vectored());
            let mut a: &[u8] = b"0123";
            let mut b: &[u8] = b"456789abcde";
            while !a.is_empty() || !b.is_empty() {
                let slices = [IoSlice::new(a), IoSlice::new(b)];
                let n = writer.write_vectored(&slices).await.expect("vectored step");
                assert!(n > 0);
                if n < a.len() {
                    a = &a[n..];
                } else {
                    let rem = n - a.len();
                    a = &[];
                    b = &b[rem..];
                }
            }
            writer.shutdown().await.expect("shutdown should write trailer");
        }

        assert_eq!(&inner.buf[..15], b"0123456789abcde");
        let trailer = &inner.buf[15..];
        let expected_digest = hex_simd::encode_to_string(Sha256::digest(b"0123456789abcde"), hex_simd::AsciiCase::Lower);
        let verified = crate::cluster::rpc::verify_put_file_auth_trailer(&url, &Method::PUT, nonce, trailer)
            .expect("vectored trailer should verify");
        assert_eq!(verified, expected_digest);
    }

    #[tokio::test]
    async fn put_file_auth_writer_reprobes_after_server_epoch_conflict() {
        use tokio::io::AsyncWriteExt;

        let _ = rustfs_credentials::set_global_rpc_secret("put-file-epoch-conflict-test-secret".to_string());
        for status in [reqwest::StatusCode::CONFLICT, reqwest::StatusCode::BAD_REQUEST] {
            for (phase, trailer_write) in [
                (PutFileFailurePhase::Write, false),
                (PutFileFailurePhase::Write, true),
                (PutFileFailurePhase::Flush, false),
                (PutFileFailurePhase::Shutdown, false),
            ] {
                let endpoint = format!("http://epoch-conflict-{}.invalid", Uuid::new_v4());
                let stale_epoch = Uuid::new_v4();
                let replacement_epoch = Uuid::new_v4();
                resolve_put_file_auth_capability(&endpoint, || async { Ok(Some(stale_epoch)) })
                    .await
                    .expect("initial capability should resolve");
                let mut writer = PutFileAuthWriter::new(
                    PutFileFailureWriter { phase, status },
                    format!("{endpoint}{PUT_FILE_AUTH_STREAM_PATH}"),
                    Uuid::new_v4(),
                    endpoint.clone(),
                    stale_epoch,
                );
                let error = match (phase, trailer_write) {
                    (PutFileFailurePhase::Write, false) => writer.write_all(b"body").await,
                    (PutFileFailurePhase::Flush, _) => writer.flush().await,
                    _ => writer.shutdown().await,
                }
                .expect_err("injected writer error must reach the caller");
                let conflict = status == reqwest::StatusCode::CONFLICT;
                assert_eq!(io_error_has_put_file_epoch_conflict(&error), conflict);

                let probe_called = AtomicBool::new(false);
                let resolved = resolve_put_file_auth_capability(&endpoint, || async {
                    probe_called.store(true, Ordering::SeqCst);
                    Ok(Some(replacement_epoch))
                })
                .await
                .expect("capability should remain usable or be reprobed");
                assert_eq!(probe_called.load(Ordering::SeqCst), conflict, "phase={phase:?}, trailer={trailer_write}");
                assert_eq!(resolved, Some(if conflict { replacement_epoch } else { stale_epoch }));
            }
        }
    }

    #[tokio::test]
    async fn late_put_file_epoch_rejection_preserves_current_rejection() {
        let endpoint = format!("http://late-epoch-conflict-{}.invalid", Uuid::new_v4());
        let old_epoch = Uuid::new_v4();
        let current_epoch = Uuid::new_v4();
        let replacement_epoch = Uuid::new_v4();
        assert_eq!(
            resolve_put_file_auth_capability(&endpoint, || async { Ok(Some(old_epoch)) })
                .await
                .expect("initial epoch should be cached"),
            Some(old_epoch)
        );
        reject_put_file_server_epoch(&endpoint, old_epoch);
        assert_eq!(
            resolve_put_file_auth_capability(&endpoint, || async { Ok(Some(current_epoch)) })
                .await
                .expect("first restart should install a new epoch"),
            Some(current_epoch)
        );

        reject_put_file_server_epoch(&endpoint, current_epoch);
        // A writer opened before the first restart can report its 409 after
        // a newer writer has already rejected the second server incarnation.
        reject_put_file_server_epoch(&endpoint, old_epoch);
        let probe_called = AtomicBool::new(false);
        let resolved = resolve_put_file_auth_capability(&endpoint, || async {
            probe_called.store(true, Ordering::SeqCst);
            Ok(Some(replacement_epoch))
        })
        .await
        .expect("late old-epoch rejection must preserve the current rejection");

        assert!(probe_called.load(Ordering::SeqCst), "known-rejected current epoch must be reprobed");
        assert_eq!(resolved, Some(replacement_epoch));
    }

    #[tokio::test]
    async fn put_file_epoch_rejection_is_endpoint_and_epoch_scoped() {
        let endpoint = format!("http://scoped-epoch-{}.invalid", Uuid::new_v4());
        let other_endpoint = format!("http://other-epoch-{}.invalid", Uuid::new_v4());
        let current_epoch = Uuid::new_v4();
        for endpoint in [&endpoint, &other_endpoint] {
            resolve_put_file_auth_capability(endpoint, || async { Ok(Some(current_epoch)) })
                .await
                .expect("initial epoch should resolve");
        }
        reject_put_file_server_epoch(&endpoint, Uuid::new_v4());
        assert_eq!(
            resolve_put_file_auth_capability(&endpoint, || async { panic!("old writer must not invalidate a new epoch") })
                .await
                .expect("new epoch must remain cached"),
            Some(current_epoch)
        );
        reject_put_file_server_epoch(&endpoint, current_epoch);
        assert_eq!(
            resolve_put_file_auth_capability(&other_endpoint, || async { panic!("another endpoint must stay cached") })
                .await
                .expect("other endpoint must remain cached"),
            Some(current_epoch)
        );
    }

    #[tokio::test]
    async fn put_file_rejected_epoch_survives_failed_stale_and_downgrade_probes() {
        let endpoint = format!("http://rejected-probe-{}.invalid", Uuid::new_v4());
        let rejected_epoch = Uuid::new_v4();
        let replacement_epoch = Uuid::new_v4();
        resolve_put_file_auth_capability(&endpoint, || async { Ok(Some(rejected_epoch)) })
            .await
            .expect("initial epoch should resolve");
        reject_put_file_server_epoch(&endpoint, rejected_epoch);
        let failure = resolve_put_file_auth_capability(&endpoint, || async { Err(Error::other("injected probe failure")) })
            .await
            .expect_err("probe failure must be returned");
        assert!(failure.to_string().contains("injected probe failure"));
        let downgrade = resolve_put_file_auth_capability(&endpoint, || async { Ok(None) })
            .await
            .expect_err("rejection must not unpin authenticated v1");
        assert!(downgrade.to_string().contains("downgrade rejected"));
        resolve_put_file_auth_capability(&endpoint, || async { Ok(Some(rejected_epoch)) })
            .await
            .expect("a probe racing a restart can still return the old epoch");
        assert_eq!(
            resolve_put_file_auth_capability(&endpoint, || async { Ok(Some(replacement_epoch)) })
                .await
                .expect("same-epoch probe must not clear known rejection"),
            Some(replacement_epoch)
        );
    }

    #[test]
    fn walk_dir_url_encodes_disk_ref() {
        let auth_nonce = Uuid::parse_str("22222222-3333-4444-8555-666666666666").expect("auth nonce");
        let url = build_authenticated_walk_dir_url(
            &WalkDirStreamRequest {
                endpoint: "http://node1:9000".to_string(),
                disk: "http://node1:9000/data/rustfs0".to_string(),
                body: Vec::new(),
                stall_timeout: None,
            },
            auth_nonce,
        );

        assert_eq!(
            url,
            concat!(
                "http://node1:9000/rustfs/rpc/walk_dir?disk=http%3A%2F%2Fnode1%3A9000%2Fdata%2Frustfs0",
                "&walk_dir_stream_completion=error-v1",
                "&walk_dir_body_sha256=e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                "&stream_auth=framed-v1",
                "&stream_auth_nonce=22222222-3333-4444-8555-666666666666"
            )
        );
    }

    #[test]
    fn ns_scanner_url_binds_body_and_encodes_disk_ref() {
        let request_id = Uuid::parse_str("11111111-2222-4333-8444-555555555555").expect("request ID");
        let server_epoch = Uuid::parse_str("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee").expect("server epoch");
        let session_id = Uuid::parse_str("99999999-8888-4777-8666-555555555555").expect("session ID");
        let url = build_ns_scanner_url(&NsScannerStreamRequest {
            endpoint: "http://node1:9000".to_string(),
            disk: "http://node1:9000/data/rustfs0".to_string(),
            request_id,
            server_epoch,
            session_id,
            session_sequence: 3,
            next_cycle: 7,
            leader_epoch: 9,
            body: b"scanner-request".to_vec(),
            stall_timeout: None,
        });

        assert_eq!(
            url,
            concat!(
                "http://node1:9000/rustfs/rpc/ns_scanner?disk=http%3A%2F%2Fnode1%3A9000%2Fdata%2Frustfs0",
                "&ns_scanner_request_id=11111111-2222-4333-8444-555555555555",
                "&ns_scanner_server_epoch=aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
                "&ns_scanner_session_id=99999999-8888-4777-8666-555555555555",
                "&ns_scanner_session_sequence=3",
                "&ns_scanner_cycle=7",
                "&ns_scanner_leader_epoch=9",
                "&ns_scanner_body_sha256=c958f15ca28422275c1245399f4c44eaba628ca453fcd77d6b3d4484573e4387"
            )
        );
    }

    #[test]
    fn ns_scanner_capability_url_binds_version_and_challenge() {
        let challenge = Uuid::parse_str("12345678-1234-4234-8234-123456789abc").expect("challenge");
        let url = build_ns_scanner_capability_url(
            &NsScannerCapabilityRequest {
                endpoint: "http://node1:9000".to_string(),
                supports_tier_registry_generation: false,
                supports_checkpoint_coverage: false,
                supports_durable_progress: false,
                supports_complete_observation: false,
                supports_usage_watch: false,
                supports_tier_registry_preflight: false,
            },
            challenge,
        );

        assert_eq!(
            url,
            format!(
                "http://node1:9000/rustfs/rpc/ns_scanner?ns_scanner_protocol={NS_SCANNER_PROTOCOL_VERSION}&ns_scanner_challenge={challenge}"
            )
        );
    }

    #[test]
    fn ns_scanner_capability_url_marks_generation_support_only_when_requested() {
        let challenge = Uuid::new_v4();
        let url = build_ns_scanner_capability_url(
            &NsScannerCapabilityRequest {
                endpoint: "http://node1:9000".to_string(),
                supports_tier_registry_generation: true,
                supports_checkpoint_coverage: false,
                supports_durable_progress: false,
                supports_complete_observation: false,
                supports_usage_watch: false,
                supports_tier_registry_preflight: false,
            },
            challenge,
        );

        assert!(url.contains(&format!("&{}=true", NS_SCANNER_TIER_REGISTRY_GENERATION_QUERY)));
    }

    #[test]
    fn ns_scanner_capability_legacy_fallback_requires_explicit_compatibility_status() {
        for status in [400, 404, 405, 426] {
            let error = Error::from(rustfs_rio::new_test_internode_http_io_error(
                rustfs_rio::InternodeHttpErrorKind::HttpStatus(http::StatusCode::from_u16(status).expect("test status")),
            ));
            assert!(
                ns_scanner_capability_error_allows_legacy(&error),
                "status {status} should permit legacy retry"
            );
        }

        let marked_server_error = Error::from(rustfs_rio::new_test_internode_http_io_error(
            rustfs_rio::InternodeHttpErrorKind::HttpStatus(http::StatusCode::INTERNAL_SERVER_ERROR),
        ));
        let network_error = Error::from(rustfs_rio::new_test_internode_http_io_error(
            rustfs_rio::InternodeHttpErrorKind::ConnectionRefused,
        ));
        let authentication_error = Error::other("remote namespace scanner capability authentication failed");
        assert!(!ns_scanner_capability_error_allows_legacy(&marked_server_error));
        assert!(!ns_scanner_capability_error_allows_legacy(&network_error));
        assert!(!ns_scanner_capability_error_allows_legacy(&authentication_error));
    }

    #[test]
    fn authenticated_ns_scanner_capability_ignores_unprotected_response_bit() {
        let mut response = NsScannerCapabilityResponse {
            version: NS_SCANNER_PROTOCOL_VERSION,
            server_epoch: Uuid::new_v4(),
            proof: Vec::new(),
            supports_tier_registry_generation: None,
            supports_checkpoint_coverage: None,
            supports_durable_progress: None,
            supports_complete_observation: None,
            usage_watch_proof: None,
            tier_registry_preflight_proof: None,
        };

        normalize_ns_scanner_capability_response(&mut response, true, true, false, false);
        assert_eq!(response.supports_tier_registry_generation, Some(true));

        response.supports_tier_registry_generation = Some(false);
        normalize_ns_scanner_capability_response(&mut response, false, false, false, false);
        assert_eq!(response.supports_tier_registry_generation, None);
    }

    #[test]
    fn ns_scanner_capability_accepts_only_authenticated_legacy_scope_after_marker_mismatch() {
        crate::runtime::sources::ensure_test_rpc_secret();
        let challenge = Uuid::new_v4();
        let response = NsScannerCapabilityResponse {
            version: NS_SCANNER_PROTOCOL_VERSION,
            server_epoch: Uuid::new_v4(),
            proof: crate::cluster::rpc::sign_ns_scanner_capability(challenge, Uuid::new_v4())
                .expect("placeholder proof should be generated"),
            supports_tier_registry_generation: None,
            supports_checkpoint_coverage: None,
            supports_durable_progress: None,
            supports_complete_observation: None,
            usage_watch_proof: None,
            tier_registry_preflight_proof: None,
        };
        // A proof bound to a different challenge cannot authorize the legacy
        // fallback, even though the response has the expected shape.
        assert!(!ns_scanner_capability_legacy_proof_is_valid(challenge, &response));

        let server_epoch = response.server_epoch;
        let valid_response = NsScannerCapabilityResponse {
            proof: crate::cluster::rpc::sign_ns_scanner_capability(challenge, server_epoch)
                .expect("legacy proof should be generated"),
            ..response
        };
        assert!(ns_scanner_capability_legacy_proof_is_valid(challenge, &valid_response));
    }

    #[test]
    fn transport_config_defaults_to_tcp_http() {
        let transport = build_internode_data_transport(None).unwrap();

        assert_eq!(transport.name(), DEFAULT_INTERNODE_DATA_TRANSPORT);
    }

    #[test]
    fn transport_config_blank_value_falls_back_to_default() {
        let transport = build_internode_data_transport(Some("   ")).unwrap();

        assert_eq!(transport.name(), DEFAULT_INTERNODE_DATA_TRANSPORT);
    }

    #[test]
    fn transport_config_accepts_tcp_aliases() {
        for configured in [
            DEFAULT_INTERNODE_DATA_TRANSPORT,
            INTERNODE_DATA_TRANSPORT_TCP,
            "TCP-HTTP",
            "TCP",
        ] {
            let transport = build_internode_data_transport(Some(configured)).unwrap();

            assert_eq!(transport.name(), DEFAULT_INTERNODE_DATA_TRANSPORT);
        }
    }

    #[test]
    fn transport_config_known_backends_are_current_oss_values() {
        assert_eq!(
            KNOWN_INTERNODE_DATA_TRANSPORT_BACKENDS,
            &[
                DEFAULT_INTERNODE_DATA_TRANSPORT,
                INTERNODE_DATA_TRANSPORT_TCP,
                INTERNODE_DATA_TRANSPORT_NIXL
            ]
        );

        for configured in KNOWN_INTERNODE_DATA_TRANSPORT_BACKENDS {
            let transport = build_internode_data_transport(Some(configured)).unwrap();
            let expected = if *configured == INTERNODE_DATA_TRANSPORT_NIXL {
                INTERNODE_DATA_TRANSPORT_NIXL
            } else {
                DEFAULT_INTERNODE_DATA_TRANSPORT
            };

            assert_eq!(transport.name(), expected);
        }
    }

    #[test]
    fn transport_config_rejects_unknown_backend() {
        let err = build_internode_data_transport(Some("unsupported-backend")).expect_err("unknown backend should fail closed");

        assert!(err.to_string().contains(ENV_RUSTFS_INTERNODE_DATA_TRANSPORT));
        assert!(err.to_string().contains("unsupported-backend"));
        assert!(err.to_string().contains("supported values: tcp-http, tcp"));
    }

    #[test]
    fn cached_transport_config_error_uses_raw_message() {
        let err =
            build_internode_data_transport_result(Some("unsupported-backend")).expect_err("unknown backend should fail closed");

        assert!(!err.starts_with("io error "));
        assert!(err.contains(ENV_RUSTFS_INTERNODE_DATA_TRANSPORT));
        assert!(err.contains("unsupported-backend"));
    }

    #[tokio::test]
    async fn authenticated_stream_reader_verifies_roundtrip_and_rejects_tamper_truncation_and_trailing() {
        use crate::cluster::rpc::{encode_stream_auth_data_frame, encode_stream_auth_eof_frame};
        use std::io::Cursor;

        crate::runtime::sources::ensure_test_rpc_secret();
        let nonce = Uuid::new_v4();
        let url =
            format!("http://127.0.0.1:9000/rustfs/rpc/read_file_stream?disk=d1&stream_auth=framed-v1&stream_auth_nonce={nonce}");
        let part1 = b"chunk-one-";
        let part2 = b"chunk-two";
        let mut combined = Vec::new();
        combined.extend_from_slice(part1);
        combined.extend_from_slice(part2);

        let frame0 = encode_stream_auth_data_frame(StreamResponseAuthDomain::ReadFileStream, &url, &Method::GET, nonce, 0, part1)
            .expect("frame 0");
        let frame1 = encode_stream_auth_data_frame(StreamResponseAuthDomain::ReadFileStream, &url, &Method::GET, nonce, 1, part2)
            .expect("frame 1");
        let digest: [u8; 32] = Sha256::digest(&combined).into();
        let eof = encode_stream_auth_eof_frame(
            StreamResponseAuthDomain::ReadFileStream,
            &url,
            &Method::GET,
            nonce,
            2,
            combined.len() as u64,
            &digest,
        )
        .expect("eof");

        let mut wire = Vec::new();
        wire.extend_from_slice(&frame0);
        wire.extend_from_slice(&frame1);
        wire.extend_from_slice(&eof);

        let test_endpoint = format!("http://auth-reader-test-{}.invalid:9000", Uuid::new_v4());

        // 1. Valid multi-frame stream succeeds via AsyncRead.
        let mut reader = AuthenticatedStreamReader::new(
            Cursor::new(wire.clone()),
            test_endpoint.clone(),
            StreamResponseAuthDomain::ReadFileStream,
            url.clone(),
            Method::GET,
            nonce,
        );
        let mut out = Vec::new();
        reader.read_to_end(&mut out).await.expect("valid stream should read");
        assert_eq!(out, combined);

        // 2. Valid multi-frame stream succeeds via ChunkReader.
        let mut chunk_reader = AuthenticatedStreamReader::new(
            Cursor::new(wire.clone()),
            test_endpoint.clone(),
            StreamResponseAuthDomain::ReadFileStream,
            url.clone(),
            Method::GET,
            nonce,
        );
        let mut chunked = Vec::new();
        while let Some(chunk) = std::future::poll_fn(|cx| Pin::new(&mut chunk_reader).poll_read_chunk(cx, 5))
            .await
            .expect("valid chunk read")
        {
            chunked.extend_from_slice(&chunk);
        }
        assert_eq!(chunked, combined);

        // 3. Single flipped payload byte fails closed BEFORE returning tampered bytes.
        let mut tampered = wire.clone();
        tampered[STREAM_RESPONSE_DATA_HEADER_LEN] ^= 0xff;
        let mut bad_reader = AuthenticatedStreamReader::new(
            Cursor::new(tampered),
            test_endpoint.clone(),
            StreamResponseAuthDomain::ReadFileStream,
            url.clone(),
            Method::GET,
            nonce,
        );
        let mut bad_out = Vec::new();
        let err = bad_reader
            .read_to_end(&mut bad_out)
            .await
            .expect_err("tampered payload must fail closed");
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert!(bad_out.is_empty(), "tampered frame must not emit unverified bytes");

        // 4. Truncated stream (missing EOF frame) fails closed with UnexpectedEof.
        let truncated = wire[..frame0.len() + frame1.len()].to_vec();
        let mut trunc_reader = AuthenticatedStreamReader::new(
            Cursor::new(truncated),
            test_endpoint.clone(),
            StreamResponseAuthDomain::ReadFileStream,
            url.clone(),
            Method::GET,
            nonce,
        );
        let mut trunc_out = Vec::new();
        let err = trunc_reader
            .read_to_end(&mut trunc_out)
            .await
            .expect_err("missing EOF frame must fail closed");
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

        // 5. Trailing garbage after EOF frame fails closed.
        let mut trailing = wire.clone();
        trailing.extend_from_slice(b"junk");
        let mut trail_reader = AuthenticatedStreamReader::new(
            Cursor::new(trailing),
            test_endpoint.clone(),
            StreamResponseAuthDomain::ReadFileStream,
            url.clone(),
            Method::GET,
            nonce,
        );
        let mut trail_out = Vec::new();
        let err = trail_reader
            .read_to_end(&mut trail_out)
            .await
            .expect_err("trailing bytes after EOF frame must fail closed");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        STREAM_AUTH_PINNED_ENDPOINTS
            .write()
            .remove(&normalize_stream_auth_endpoint(&test_endpoint));
    }

    #[tokio::test]
    async fn rolling_back_one_peer_requires_the_pinned_caller_to_restart() {
        use bytes::Bytes;
        use http_body_util::Full;
        use hyper::{server::conn::http1, service::service_fn};
        use hyper_util::rt::TokioIo;

        crate::runtime::sources::ensure_test_rpc_secret();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let peer = endpoint.clone();
        let server = tokio::spawn(async move {
            for signed in [false, true, false, false, false] {
                let (socket, _) = listener.accept().await.unwrap();
                let peer = peer.clone();
                let service = service_fn(move |request: http::Request<hyper::body::Incoming>| {
                    let mut response = http::Response::builder();
                    let body = if signed {
                        let url = format!("{peer}{}", request.uri());
                        let parsed = url::Url::parse(&url).unwrap();
                        let nonce = parsed
                            .query_pairs()
                            .find(|(key, _)| key == STREAM_RESPONSE_AUTH_NONCE_QUERY)
                            .unwrap()
                            .1
                            .parse()
                            .unwrap();
                        response = response.header(STREAM_RESPONSE_AUTH_HEADER, STREAM_RESPONSE_AUTH_V1);
                        let digest = Sha256::digest([]).into();
                        Bytes::copy_from_slice(
                            &crate::cluster::rpc::encode_stream_auth_eof_frame(
                                StreamResponseAuthDomain::ReadFileStream,
                                &url,
                                request.method(),
                                nonce,
                                0,
                                0,
                                &digest,
                            )
                            .unwrap(),
                        )
                    } else {
                        Bytes::new()
                    };
                    async move { Ok::<_, std::convert::Infallible>(response.body(Full::new(body)).unwrap()) }
                });
                http1::Builder::new()
                    .keep_alive(false)
                    .serve_connection(TokioIo::new(socket), service)
                    .await
                    .unwrap();
            }
        });
        let transport = TcpHttpInternodeDataTransport;
        let read = || ReadStreamRequest {
            endpoint: endpoint.clone(),
            disk: "disk-a".into(),
            volume: "bucket".into(),
            path: "part.1".into(),
            offset: 0,
            length: 0,
            stall_timeout: Some(Duration::from_secs(2)),
        };
        let walk = || WalkDirStreamRequest {
            endpoint: endpoint.clone(),
            disk: "disk-a".into(),
            body: b"{}".to_vec(),
            stall_timeout: Some(Duration::from_secs(2)),
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            for _ in 0..2 {
                let mut reader = transport.open_read(read()).await.unwrap();
                assert_eq!(reader.read_to_end(&mut Vec::new()).await.unwrap(), 0);
            }
            let read_error = transport
                .open_read(read())
                .await
                .err()
                .expect("rolled-back reads must fail on the pinned caller");
            let walk_error = transport
                .open_walk_dir(walk())
                .await
                .err()
                .expect("rolled-back walks must fail on the pinned caller");
            for error in [read_error, walk_error] {
                assert!(error.to_string().contains("downgraded"), "{error}");
            }
            // A caller restart clears its in-memory peer pins.
            assert!(
                STREAM_AUTH_PINNED_ENDPOINTS
                    .write()
                    .remove(&normalize_stream_auth_endpoint(&endpoint))
                    .is_some()
            );
            let mut reader = transport.open_walk_dir(walk()).await.unwrap();
            assert_eq!(reader.read_to_end(&mut Vec::new()).await.unwrap(), 0);
            server.await.unwrap();
        })
        .await
        .expect("rolling peer fixture must finish");
    }

    #[tokio::test]
    async fn stream_response_auth_pins_peer_only_after_crypto_verification_and_blocks_downgrade() {
        use crate::cluster::rpc::encode_stream_auth_eof_frame;
        use std::io::Cursor;

        crate::runtime::sources::ensure_test_rpc_secret();
        let endpoint = format!("http://pin-stream-test-{}.invalid:9000", Uuid::new_v4());
        let empty = HeaderMap::new();
        assert!(
            !should_authenticate_response_stream(&endpoint, &empty, false)
                .expect("unpinned legacy peer allowed when strict is off")
        );
        assert!(
            should_authenticate_response_stream(&endpoint, &empty, true).is_err(),
            "strict mode must reject missing stream auth header"
        );

        // Header alone must NOT pin the endpoint before a frame cryptographically verifies
        // (prevents an unauthenticated on-path attacker from DoS-pinning a legacy peer).
        let mut valid_headers = HeaderMap::new();
        valid_headers.insert(STREAM_RESPONSE_AUTH_HEADER, HeaderValue::from_static(STREAM_RESPONSE_AUTH_V1));
        assert!(should_authenticate_response_stream(&endpoint, &valid_headers, false).expect("valid header should enable auth"));
        assert!(
            !should_authenticate_response_stream(&endpoint, &empty, false)
                .expect("header without verified MAC must not pin legacy peer")
        );

        // Duplicate or unknown header values fail closed.
        let mut dup_headers = valid_headers.clone();
        dup_headers.append(STREAM_RESPONSE_AUTH_HEADER, HeaderValue::from_static(STREAM_RESPONSE_AUTH_V1));
        assert!(should_authenticate_response_stream(&endpoint, &dup_headers, false).is_err());
        let mut unknown_headers = HeaderMap::new();
        unknown_headers.insert(STREAM_RESPONSE_AUTH_HEADER, HeaderValue::from_static("framed-v99"));
        assert!(should_authenticate_response_stream(&endpoint, &unknown_headers, false).is_err());

        // Once a peer proves possession of the RPC secret with a valid authenticated stream,
        // it is pinned (case/trailing-slash normalized) and header stripping is rejected.
        let nonce = Uuid::new_v4();
        let url = format!("{endpoint}/rustfs/rpc/walk_dir?disk=d1&stream_auth=framed-v1&stream_auth_nonce={nonce}");
        let empty_digest: [u8; 32] = Sha256::digest([]).into();
        let eof = encode_stream_auth_eof_frame(StreamResponseAuthDomain::WalkDir, &url, &Method::GET, nonce, 0, 0, &empty_digest)
            .expect("empty EOF");
        let mut reader = AuthenticatedStreamReader::new(
            Cursor::new(eof.to_vec()),
            endpoint.clone(),
            StreamResponseAuthDomain::WalkDir,
            url,
            Method::GET,
            nonce,
        );
        let mut out = Vec::new();
        reader.read_to_end(&mut out).await.expect("verified empty stream");
        assert!(out.is_empty());

        let variant = format!("{}/", endpoint.to_ascii_uppercase());
        assert!(
            should_authenticate_response_stream(&variant, &empty, false).is_err(),
            "stripping auth header from a cryptographically pinned peer must be rejected as a downgrade"
        );

        STREAM_AUTH_PINNED_ENDPOINTS
            .write()
            .remove(&normalize_stream_auth_endpoint(&endpoint));
    }

    #[tokio::test]
    async fn stream_response_auth_unpins_on_authenticated_boot_epoch_change_and_rejects_same_epoch() {
        use crate::cluster::rpc::client::{
            clear_peer_replay_state_for_addr, set_peer_authenticated_boot_epoch_for_addr_for_test,
        };
        use crate::cluster::rpc::encode_stream_auth_eof_frame;
        use std::io::Cursor;

        crate::runtime::sources::ensure_test_rpc_secret();
        let endpoint = format!("http://rollback-epoch-{}.invalid:9000", Uuid::new_v4());
        let empty = HeaderMap::new();
        let epoch_v2 = Uuid::new_v4();
        let epoch_rolled_back = Uuid::new_v4();

        // Peer authenticates under epoch_v2 and proves framed stream support -> pinned to epoch_v2.
        set_peer_authenticated_boot_epoch_for_addr_for_test(&endpoint, Some(epoch_v2));
        let nonce = Uuid::new_v4();
        let url = format!("{endpoint}/rustfs/rpc/read_file_stream?disk=d1&stream_auth=framed-v1&stream_auth_nonce={nonce}");
        let empty_digest: [u8; 32] = Sha256::digest([]).into();
        let eof = encode_stream_auth_eof_frame(
            StreamResponseAuthDomain::ReadFileStream,
            &url,
            &Method::GET,
            nonce,
            0,
            0,
            &empty_digest,
        )
        .expect("empty EOF");
        let mut reader = AuthenticatedStreamReader::new(
            Cursor::new(eof.to_vec()),
            endpoint.clone(),
            StreamResponseAuthDomain::ReadFileStream,
            url,
            Method::GET,
            nonce,
        );
        reader.read_to_end(&mut Vec::new()).await.expect("verified stream");

        // Same boot_epoch + stripped header MUST still fail closed (MITM downgrade protection).
        assert!(
            should_authenticate_response_stream(&endpoint, &empty, false).is_err(),
            "header stripping within same boot_epoch must still be rejected"
        );
        // Strict mode MUST reject even after boot_epoch transition.
        set_peer_authenticated_boot_epoch_for_addr_for_test(&endpoint, Some(epoch_rolled_back));
        assert!(
            should_authenticate_response_stream(&endpoint, &empty, true).is_err(),
            "strict mode must still reject unframed stream after peer restart"
        );
        // Non-strict mode allows unframed legacy stream once peer proves a new authenticated boot_epoch.
        assert!(
            !should_authenticate_response_stream(&endpoint, &empty, false)
                .expect("authenticated peer restart should unpin stream auth in non-strict mode")
        );

        let _ = clear_peer_replay_state_for_addr(&endpoint);
        STREAM_AUTH_PINNED_ENDPOINTS
            .write()
            .remove(&normalize_stream_auth_endpoint(&endpoint));
    }

    #[tokio::test]
    async fn put_file_capability_allows_rollback_on_authenticated_boot_epoch_change_and_rejects_same_epoch() {
        use crate::cluster::rpc::client::{
            clear_peer_replay_state_for_addr, set_peer_authenticated_boot_epoch_for_addr_for_test,
        };

        crate::runtime::sources::ensure_test_rpc_secret();
        let endpoint = format!("http://put-rollback-{}.invalid:9000", Uuid::new_v4());
        let epoch_v2 = Uuid::new_v4();
        let epoch_rolled_back = Uuid::new_v4();
        let server_epoch = Uuid::new_v4();

        set_peer_authenticated_boot_epoch_for_addr_for_test(&endpoint, Some(epoch_v2));
        assert_eq!(
            resolve_put_file_auth_capability(&endpoint, || async { Ok(Some(server_epoch)) })
                .await
                .expect("initial v1 capability"),
            Some(server_epoch)
        );

        // Expire TTL under SAME boot_epoch -> probe returning Ok(None) (404) MUST fail closed.
        put_file_capability_cache_entry(&endpoint).write().cached = Some(PutFileCapabilityState::V1 {
            server_epoch,
            peer_boot_epoch: Some(epoch_v2),
            revalidate_after: Instant::now(),
        });
        assert!(
            resolve_put_file_auth_capability(&endpoint, || async { Ok(None) })
                .await
                .is_err(),
            "same-epoch downgrade to legacy put_file must be rejected"
        );

        // Peer restarts and authenticates a new boot_epoch -> rollback to legacy put_file MUST succeed.
        set_peer_authenticated_boot_epoch_for_addr_for_test(&endpoint, Some(epoch_rolled_back));
        assert_eq!(
            resolve_put_file_auth_capability(&endpoint, || async { Ok(None) })
                .await
                .expect("authenticated peer restart should allow legacy put_file rollback"),
            None
        );

        let _ = clear_peer_replay_state_for_addr(&endpoint);
        PUT_FILE_CAPABILITY_CACHE.write().remove(&endpoint);
    }

    #[tokio::test]
    async fn authenticated_stream_reader_v2_roundtrip_large_frame_and_security_invariants() {
        use std::io::Cursor;

        crate::runtime::sources::ensure_test_rpc_secret();
        let endpoint = format!("http://v2-stream-test-{}.invalid:9000", Uuid::new_v4());
        let nonce = Uuid::new_v4();
        let url = format!("{endpoint}/rustfs/rpc/read_file_stream?disk=d1&stream_auth=framed-v1&stream_auth_nonce={nonce}");

        // Header negotiation accepts both V1 and V2, rejects duplicates/unknowns.
        let mut h_v2 = HeaderMap::new();
        h_v2.insert(STREAM_RESPONSE_AUTH_HEADER, HeaderValue::from_static(STREAM_RESPONSE_AUTH_V2));
        assert_eq!(
            negotiate_response_stream_auth(&endpoint, &h_v2, true).expect("v2 header accepted"),
            Some(StreamAuthVersion::V2)
        );
        let mut h_v1 = HeaderMap::new();
        h_v1.insert(STREAM_RESPONSE_AUTH_HEADER, HeaderValue::from_static(STREAM_RESPONSE_AUTH_V1));
        assert_eq!(
            negotiate_response_stream_auth(&endpoint, &h_v1, true).expect("v1 header accepted"),
            Some(StreamAuthVersion::V1)
        );

        let template =
            StreamAuthMacTemplate::new(StreamResponseAuthDomain::ReadFileStream, &url, &Method::GET, nonce).expect("template");

        // Multi-frame payload including a 128 KiB frame (larger than 64 KiB initial READ_CHUNK_RESERVE)
        // to exercise dynamic frame-length reservation.
        let chunk0 = vec![0xA5u8; 128 * 1024 + 17];
        let chunk1 = b"tail-frame-v2".to_vec();
        let hdr0 = template.encode_data_header(0, &chunk0).expect("hdr0");
        let hdr1 = template.encode_data_header(1, &chunk1).expect("hdr1");

        let mut mac_hasher = Sha256::new();
        mac_hasher.update(&hdr0[21..53]);
        mac_hasher.update(&hdr1[21..53]);
        let v2_digest: [u8; 32] = mac_hasher.finalize().into();
        let eof_v2 =
            template.encode_eof_frame_for_version(StreamAuthVersion::V2, 2, (chunk0.len() + chunk1.len()) as u64, &v2_digest);

        let mut wire_v2 = Vec::with_capacity(hdr0.len() + chunk0.len() + hdr1.len() + chunk1.len() + eof_v2.len());
        wire_v2.extend_from_slice(&hdr0);
        wire_v2.extend_from_slice(&chunk0);
        wire_v2.extend_from_slice(&hdr1);
        wire_v2.extend_from_slice(&chunk1);
        wire_v2.extend_from_slice(&eof_v2);

        // 1. Valid V2 roundtrip succeeds and matches payload byte-for-byte.
        let mut reader = AuthenticatedStreamReader::new_with_version(
            Cursor::new(wire_v2.clone()),
            endpoint.clone(),
            StreamResponseAuthDomain::ReadFileStream,
            url.clone(),
            Method::GET,
            nonce,
            StreamAuthVersion::V2,
        );
        let mut out = Vec::new();
        reader.read_to_end(&mut out).await.expect("valid v2 stream must verify");
        let mut expected = chunk0.clone();
        expected.extend_from_slice(&chunk1);
        assert_eq!(out, expected);

        // 2. Tampering a single payload byte fails closed.
        let mut tampered = wire_v2.clone();
        tampered[STREAM_RESPONSE_DATA_HEADER_LEN + 100] ^= 0x01;
        let mut reader = AuthenticatedStreamReader::new_with_version(
            Cursor::new(tampered),
            endpoint.clone(),
            StreamResponseAuthDomain::ReadFileStream,
            url.clone(),
            Method::GET,
            nonce,
            StreamAuthVersion::V2,
        );
        assert!(reader.read_to_end(&mut Vec::new()).await.is_err(), "tampered payload must fail");

        // 3. Truncation before EOF fails closed.
        let truncated = wire_v2[..wire_v2.len() - STREAM_RESPONSE_EOF_FRAME_LEN].to_vec();
        let mut reader = AuthenticatedStreamReader::new_with_version(
            Cursor::new(truncated),
            endpoint.clone(),
            StreamResponseAuthDomain::ReadFileStream,
            url.clone(),
            Method::GET,
            nonce,
            StreamAuthVersion::V2,
        );
        assert!(reader.read_to_end(&mut Vec::new()).await.is_err(), "truncated stream must fail");

        // 4. Cross-version downgrade/upgrade header spoofing (V2 wire fed to V1 reader) fails closed.
        let mut reader_v1 = AuthenticatedStreamReader::new_with_version(
            Cursor::new(wire_v2),
            endpoint.clone(),
            StreamResponseAuthDomain::ReadFileStream,
            url.clone(),
            Method::GET,
            nonce,
            StreamAuthVersion::V1,
        );
        assert!(
            reader_v1.read_to_end(&mut Vec::new()).await.is_err(),
            "V2 wire must be rejected by V1 reader"
        );

        // 5. Empty 0-byte stream domain separation: V2 EOF must be rejected by V1 reader and vice versa.
        let empty_digest: [u8; 32] = Sha256::digest([]).into();
        let empty_eof_v2 = template.encode_eof_frame_for_version(StreamAuthVersion::V2, 0, 0, &empty_digest);
        let empty_eof_v1 = template.encode_eof_frame_for_version(StreamAuthVersion::V1, 0, 0, &empty_digest);
        let mut empty_v2_as_v1 = AuthenticatedStreamReader::new_with_version(
            Cursor::new(empty_eof_v2.to_vec()),
            endpoint.clone(),
            StreamResponseAuthDomain::ReadFileStream,
            url.clone(),
            Method::GET,
            nonce,
            StreamAuthVersion::V1,
        );
        assert!(
            empty_v2_as_v1.read_to_end(&mut Vec::new()).await.is_err(),
            "empty V2 EOF must be rejected by V1 reader via eof-v2 domain separation"
        );
        let mut empty_v1_as_v2 = AuthenticatedStreamReader::new_with_version(
            Cursor::new(empty_eof_v1.to_vec()),
            endpoint.clone(),
            StreamResponseAuthDomain::ReadFileStream,
            url,
            Method::GET,
            nonce,
            StreamAuthVersion::V2,
        );
        assert!(
            empty_v1_as_v2.read_to_end(&mut Vec::new()).await.is_err(),
            "empty V1 EOF must be rejected by V2 reader via eof-v2 domain separation"
        );

        STREAM_AUTH_PINNED_ENDPOINTS
            .write()
            .remove(&normalize_stream_auth_endpoint(&endpoint));
    }

    struct ScriptedChunkReader {
        chunks: std::collections::VecDeque<Bytes>,
        pending_every_other: bool,
        yield_pending: bool,
    }

    impl ScriptedChunkReader {
        fn new(chunks: impl IntoIterator<Item = Bytes>) -> Self {
            Self {
                chunks: chunks.into_iter().collect(),
                pending_every_other: false,
                yield_pending: false,
            }
        }

        fn with_pending(chunks: impl IntoIterator<Item = Bytes>) -> Self {
            Self {
                chunks: chunks.into_iter().collect(),
                pending_every_other: true,
                yield_pending: true,
            }
        }
    }

    impl AsyncRead for ScriptedChunkReader {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            match std::task::ready!(ChunkReader::poll_read_chunk(self.as_mut(), cx, buf.remaining())) {
                Ok(Some(chunk)) => {
                    buf.put_slice(&chunk);
                    Poll::Ready(Ok(()))
                }
                Ok(None) => Poll::Ready(Ok(())),
                Err(err) => Poll::Ready(Err(err)),
            }
        }
    }

    impl ChunkReader for ScriptedChunkReader {
        fn poll_read_chunk(mut self: Pin<&mut Self>, cx: &mut Context<'_>, max: usize) -> Poll<io::Result<Option<Bytes>>> {
            if max == 0 {
                return Poll::Ready(Err(io::Error::new(io::ErrorKind::InvalidInput, "zero max")));
            }
            if self.pending_every_other && self.yield_pending {
                self.yield_pending = false;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            self.yield_pending = self.pending_every_other;
            while let Some(mut front) = self.chunks.pop_front() {
                if front.is_empty() {
                    continue;
                }
                if front.len() > max {
                    let head = front.split_to(max);
                    self.chunks.push_front(front);
                    return Poll::Ready(Ok(Some(head)));
                }
                return Poll::Ready(Ok(Some(front)));
            }
            Poll::Ready(Ok(None))
        }
    }

    fn encode_framed_stream(template: &StreamAuthMacTemplate, version: StreamAuthVersion, frames: &[&[u8]]) -> Vec<u8> {
        let mut wire = Vec::new();
        let mut hasher = Sha256Hasher::new();
        let mut total_bytes = 0u64;
        for (seq, payload) in frames.iter().enumerate() {
            let hdr = template.encode_data_header(seq as u64, payload).expect("encode header");
            match version {
                StreamAuthVersion::V1 => hasher.update(payload),
                StreamAuthVersion::V2 => hasher.update(&hdr[21..53]),
            }
            total_bytes += payload.len() as u64;
            wire.extend_from_slice(&hdr);
            wire.extend_from_slice(payload);
        }
        let eof = template.encode_eof_frame_for_version(version, frames.len() as u64, total_bytes, &hasher.finalize());
        wire.extend_from_slice(&eof);
        wire
    }

    #[tokio::test]
    async fn authenticated_chunk_stream_reader_preserves_zero_copy_slices_and_fails_closed() {
        crate::runtime::sources::ensure_test_rpc_secret();
        let endpoint = format!("http://chunk-auth-{}.invalid:9000", Uuid::new_v4());
        let nonce = Uuid::new_v4();
        let url = format!(
            "{endpoint}{READ_FILE_STREAM_PATH}?disk=d1&volume=b&path=p&offset=0&length=1024&{STREAM_RESPONSE_AUTH_QUERY}={STREAM_RESPONSE_AUTH_V1}&{STREAM_RESPONSE_AUTH_NONCE_QUERY}={nonce}"
        );
        let template =
            StreamAuthMacTemplate::new(StreamResponseAuthDomain::ReadFileStream, &url, &Method::GET, nonce).expect("template");

        let payload0: Vec<u8> = (0..700).map(|i| (i % 251) as u8).collect();
        let payload1: Vec<u8> = (0..324).map(|i| ((i * 7 + 3) % 251) as u8).collect();
        let mut expected = payload0.clone();
        expected.extend_from_slice(&payload1);

        for version in [StreamAuthVersion::V1, StreamAuthVersion::V2] {
            STREAM_AUTH_PINNED_ENDPOINTS
                .write()
                .remove(&normalize_stream_auth_endpoint(&endpoint));
            let contiguous = encode_framed_stream(&template, version, &[&payload0, &payload1]);
            let backing = Bytes::from(contiguous.clone());
            let backing_range = backing.as_ptr() as usize..backing.as_ptr() as usize + backing.len();

            // 1. Contiguous socket buffer preserves exact zero-copy `Bytes` pointer range and pins endpoint.
            let mut zero_copy_reader = AuthenticatedChunkStreamReader::new_with_spec(
                ScriptedChunkReader::new([backing.clone()]),
                AuthenticatedStreamSpec {
                    endpoint: endpoint.clone(),
                    domain: StreamResponseAuthDomain::ReadFileStream,
                    url: url.clone(),
                    method: Method::GET,
                    nonce,
                    version,
                    expected_len: 1024,
                },
            );
            assert!(
                std::future::poll_fn(|cx| Pin::new(&mut zero_copy_reader).poll_read_chunk(cx, 0))
                    .await
                    .is_err(),
                "max == 0 must return InvalidInput"
            );
            let mut out_zero_copy = Vec::new();
            while let Some(chunk) = std::future::poll_fn(|cx| Pin::new(&mut zero_copy_reader).poll_read_chunk(cx, 4096))
                .await
                .expect("zero-copy chunk read")
            {
                assert!(
                    backing_range.contains(&(chunk.as_ptr() as usize)),
                    "verified chunk must share the incoming socket Bytes allocation without copying"
                );
                out_zero_copy.extend_from_slice(&chunk);
            }
            assert_eq!(out_zero_copy, expected);
            assert!(
                STREAM_AUTH_PINNED_ENDPOINTS
                    .read()
                    .contains_key(&normalize_stream_auth_endpoint(&endpoint)),
                "verified frame must pin endpoint"
            );

            // 2. Arbitrary splits + Poll::Pending interleaving decode identically.
            let mut split_chunks = Vec::new();
            let mut cursor = 0usize;
            for step in [1usize, 7, 13, 32, 200, 300, 250, 19, 34, 150, 200, 40, 100] {
                if cursor >= backing.len() {
                    break;
                }
                let end = (cursor + step).min(backing.len());
                split_chunks.push(backing.slice(cursor..end));
                cursor = end;
            }
            if cursor < backing.len() {
                split_chunks.push(backing.slice(cursor..));
            }
            let mut split_reader = AuthenticatedChunkStreamReader::new_with_spec(
                ScriptedChunkReader::with_pending(split_chunks),
                AuthenticatedStreamSpec {
                    endpoint: endpoint.clone(),
                    domain: StreamResponseAuthDomain::ReadFileStream,
                    url: url.clone(),
                    method: Method::GET,
                    nonce,
                    version,
                    expected_len: 1024,
                },
            );
            let mut out_split = Vec::new();
            while let Some(chunk) = std::future::poll_fn(|cx| Pin::new(&mut split_reader).poll_read_chunk(cx, 137))
                .await
                .expect("split chunk read with Pending")
            {
                out_split.extend_from_slice(&chunk);
            }
            assert_eq!(out_split, expected);

            // 3. >64 1-byte segments coalesce in amortized O(N) tail buffer without quadratic copying,
            //    including across a multi-frame 270 KiB payload (276k+ 1-byte segments).
            let large_tiny_expected: Vec<u8> = (0usize..(270 * 1024)).map(|i| (i.wrapping_mul(17) & 0xFF) as u8).collect();
            let large_tiny_wire = Bytes::from(encode_framed_stream(
                &template,
                version,
                &[&large_tiny_expected[..256 * 1024], &large_tiny_expected[256 * 1024..]],
            ));
            let tiny_segments = (0..large_tiny_wire.len()).map(|idx| large_tiny_wire.slice(idx..idx + 1));
            let mut coalesced_reader = AuthenticatedChunkStreamReader::new_with_spec(
                ScriptedChunkReader::new(tiny_segments),
                AuthenticatedStreamSpec {
                    endpoint: endpoint.clone(),
                    domain: StreamResponseAuthDomain::ReadFileStream,
                    url: url.clone(),
                    method: Method::GET,
                    nonce,
                    version,
                    expected_len: large_tiny_expected.len(),
                },
            );
            let mut out_coalesced = Vec::with_capacity(large_tiny_expected.len());
            coalesced_reader
                .read_to_end(&mut out_coalesced)
                .await
                .expect("1-byte segment multi-frame coalescing must verify");
            assert_eq!(out_coalesced, large_tiny_expected);

            // 4. Empty 0-byte stream verifies cleanly.
            let empty_wire = encode_framed_stream(&template, version, &[]);
            let mut empty_reader = AuthenticatedChunkStreamReader::new_with_spec(
                ScriptedChunkReader::with_pending([Bytes::from(empty_wire)]),
                AuthenticatedStreamSpec {
                    endpoint: endpoint.clone(),
                    domain: StreamResponseAuthDomain::ReadFileStream,
                    url: url.clone(),
                    method: Method::GET,
                    nonce,
                    version,
                    expected_len: 0,
                },
            );
            let mut empty_out = Vec::new();
            empty_reader
                .read_to_end(&mut empty_out)
                .await
                .expect("0-byte authenticated stream must verify");
            assert!(empty_out.is_empty());

            // 5. Negative fail-closed matrix: tampered payload, bad magic, bad kind, zero/oversized len,
            // out-of-order seq, EOF digest/seq/total mismatch, truncation before EOF, trailing bytes in same or later chunk.
            let spec = || AuthenticatedStreamSpec {
                endpoint: endpoint.clone(),
                domain: StreamResponseAuthDomain::ReadFileStream,
                url: url.clone(),
                method: Method::GET,
                nonce,
                version,
                expected_len: 1024,
            };

            let mut tampered = contiguous.clone();
            tampered[STREAM_RESPONSE_DATA_HEADER_LEN + 500] ^= 0x01;
            let mut tampered_reader = AuthenticatedChunkStreamReader::new_with_spec(
                ScriptedChunkReader::new([
                    Bytes::copy_from_slice(&tampered[..300]),
                    Bytes::copy_from_slice(&tampered[300..]),
                ]),
                spec(),
            );
            let err = std::future::poll_fn(|cx| Pin::new(&mut tampered_reader).poll_read_chunk(cx, 4096))
                .await
                .expect_err("tampered payload must fail closed before returning frame bytes");
            assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);

            let mut bad_magic = contiguous.clone();
            bad_magic[0] ^= 0xFF;
            let mut bad_magic_reader =
                AuthenticatedChunkStreamReader::new_with_spec(ScriptedChunkReader::new([Bytes::from(bad_magic)]), spec());
            assert!(bad_magic_reader.read_to_end(&mut Vec::new()).await.is_err());

            let mut bad_kind = contiguous.clone();
            bad_kind[8] = 0x7F;
            let mut bad_kind_reader =
                AuthenticatedChunkStreamReader::new_with_spec(ScriptedChunkReader::new([Bytes::from(bad_kind)]), spec());
            assert!(bad_kind_reader.read_to_end(&mut Vec::new()).await.is_err());

            for invalid_len in [0u32, (STREAM_RESPONSE_FRAME_MAX_PAYLOAD as u32) + 1] {
                let mut bad_len = contiguous.clone();
                bad_len[17..21].copy_from_slice(&invalid_len.to_be_bytes());
                let mut bad_len_reader =
                    AuthenticatedChunkStreamReader::new_with_spec(ScriptedChunkReader::new([Bytes::from(bad_len)]), spec());
                assert!(bad_len_reader.read_to_end(&mut Vec::new()).await.is_err());
            }

            // Duplicate / reordered sequence number on frame 0 (signed as seq=1).
            let wrong_seq_hdr = template.encode_data_header(1, &payload0).expect("seq1 hdr");
            let mut wrong_seq = Vec::new();
            wrong_seq.extend_from_slice(&wrong_seq_hdr);
            wrong_seq.extend_from_slice(&payload0);
            let mut wrong_seq_reader =
                AuthenticatedChunkStreamReader::new_with_spec(ScriptedChunkReader::new([Bytes::from(wrong_seq)]), spec());
            assert!(wrong_seq_reader.read_to_end(&mut Vec::new()).await.is_err());

            // Truncated before EOF frame.
            let truncated = contiguous[..contiguous.len() - 10].to_vec();
            let mut truncated_reader =
                AuthenticatedChunkStreamReader::new_with_spec(ScriptedChunkReader::new([Bytes::from(truncated)]), spec());
            assert!(truncated_reader.read_to_end(&mut Vec::new()).await.is_err());

            // EOF total-bytes mismatch and digest mismatch.
            let bad_total_eof = template.encode_eof_frame_for_version(version, 2, 1025, &[0xAB; 32]);
            let mut bad_eof_wire = contiguous[..contiguous.len() - STREAM_RESPONSE_EOF_FRAME_LEN].to_vec();
            bad_eof_wire.extend_from_slice(&bad_total_eof);
            let mut bad_eof_reader =
                AuthenticatedChunkStreamReader::new_with_spec(ScriptedChunkReader::new([Bytes::from(bad_eof_wire)]), spec());
            assert!(bad_eof_reader.read_to_end(&mut Vec::new()).await.is_err());

            // Trailing bytes in same chunk and in a separate subsequent chunk.
            let mut trailing_same = contiguous.clone();
            trailing_same.push(0xFF);
            let mut trailing_same_reader =
                AuthenticatedChunkStreamReader::new_with_spec(ScriptedChunkReader::new([Bytes::from(trailing_same)]), spec());
            assert!(trailing_same_reader.read_to_end(&mut Vec::new()).await.is_err());

            let mut trailing_later_reader = AuthenticatedChunkStreamReader::new_with_spec(
                ScriptedChunkReader::with_pending([Bytes::from(contiguous), Bytes::from_static(&[0xEE])]),
                spec(),
            );
            assert!(trailing_later_reader.read_to_end(&mut Vec::new()).await.is_err());
        }

        STREAM_AUTH_PINNED_ENDPOINTS
            .write()
            .remove(&normalize_stream_auth_endpoint(&endpoint));
    }

    /// Read a framed stream to its end as a node whose RPC secrets are `secrets`.
    fn read_framed_stream_as(secrets: &[&str], chunked: bool, wire: &[u8], spec: AuthenticatedStreamSpec) -> io::Result<Vec<u8>> {
        crate::cluster::rpc::http_auth::with_test_rpc_secrets(secrets, || {
            // The reader builds its MAC template on this thread when the first frame arrives.
            let runtime = tokio::runtime::Builder::new_current_thread().build()?;
            runtime.block_on(async {
                let mut out = Vec::new();
                if chunked {
                    let segments = wire.chunks(7).map(Bytes::copy_from_slice);
                    let mut reader = AuthenticatedChunkStreamReader::new_with_spec(ScriptedChunkReader::new(segments), spec);
                    while let Some(chunk) = std::future::poll_fn(|cx| Pin::new(&mut reader).poll_read_chunk(cx, 4096)).await? {
                        out.extend_from_slice(&chunk);
                    }
                } else {
                    let mut reader = AuthenticatedStreamReader::new_with_spec(std::io::Cursor::new(wire.to_vec()), spec);
                    reader.read_to_end(&mut out).await?;
                }
                Ok(out)
            })
        })
    }

    #[test]
    fn authenticated_stream_readers_accept_signing_and_accept_only_rpc_secrets() {
        const SIGNING: &str = "rotation-signing-secret";
        const ACCEPT_ONLY: &str = "rotation-accept-only-secret";
        const UNRELATED: &str = "rotation-unrelated-secret";

        let endpoint = format!("http://rotation-{}.invalid:9000", Uuid::new_v4());
        let nonce = Uuid::new_v4();
        let url = format!("{endpoint}{READ_FILE_STREAM_PATH}?disk=d1&volume=b&path=p&{STREAM_RESPONSE_AUTH_NONCE_QUERY}={nonce}");
        let payloads: [&[u8]; 2] = [b"first-frame-payload", b"second-frame"];
        let expected = payloads.concat();

        for version in [StreamAuthVersion::V1, StreamAuthVersion::V2] {
            let written_by = |secret: &str, frames: &[&[u8]]| {
                crate::cluster::rpc::http_auth::with_test_rpc_secrets(&[secret], || {
                    let template =
                        StreamAuthMacTemplate::new(StreamResponseAuthDomain::ReadFileStream, &url, &Method::GET, nonce)
                            .expect("template");
                    encode_framed_stream(&template, version, frames)
                })
            };
            for chunked in [false, true] {
                let read = |secrets: &[&str], wire: &[u8]| {
                    let spec = AuthenticatedStreamSpec {
                        endpoint: endpoint.clone(),
                        domain: StreamResponseAuthDomain::ReadFileStream,
                        url: url.clone(),
                        method: Method::GET,
                        nonce,
                        version,
                        expected_len: expected.len(),
                    };
                    read_framed_stream_as(secrets, chunked, wire, spec)
                };
                let rotating = [SIGNING, ACCEPT_ONLY];

                assert_eq!(read(&rotating, &written_by(SIGNING, &payloads)).expect("signing secret"), expected);
                assert_eq!(
                    read(&rotating, &written_by(ACCEPT_ONLY, &payloads)).expect("accept-only secret"),
                    expected
                );
                // A stream without data is authenticated by its EOF frame alone.
                assert!(
                    read(&rotating, &written_by(ACCEPT_ONLY, &[]))
                        .expect("accept-only secret on an empty stream")
                        .is_empty()
                );

                let rejected = [
                    (&rotating[..], UNRELATED, &payloads[..], "data"),
                    (&[SIGNING][..], ACCEPT_ONLY, &payloads[..], "data"),
                    (&rotating[..], UNRELATED, &[][..], "EOF"),
                    (&[SIGNING][..], ACCEPT_ONLY, &[][..], "EOF"),
                ];
                for (secrets, writer, frames, frame_kind) in rejected {
                    let err =
                        read(secrets, &written_by(writer, frames)).expect_err("a secret that is not accepted must be rejected");
                    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
                    assert_eq!(err.to_string(), format!("invalid authenticated internode stream {frame_kind} frame MAC"));
                }
            }
        }

        STREAM_AUTH_PINNED_ENDPOINTS
            .write()
            .remove(&normalize_stream_auth_endpoint(&endpoint));
    }

    mod chunk_stream_proptests {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(48))]

            #[test]
            fn prop_authenticated_chunk_stream_roundtrip_and_tamper_rejection(
                frame_sizes in prop::collection::vec(1usize..4096, 0..6),
                split_steps in prop::collection::vec(1usize..512, 1..24),
                read_cap in 1usize..2048,
                use_v2 in any::<bool>(),
                inject_pending in any::<bool>(),
                flip_pos in any::<usize>(),
            ) {
                crate::runtime::sources::ensure_test_rpc_secret();
                let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("rt");
                rt.block_on(async {
                    let version = if use_v2 { StreamAuthVersion::V2 } else { StreamAuthVersion::V1 };
                    let endpoint = "http://prop-chunk-auth.invalid:9000".to_string();
                    let nonce = Uuid::new_v4();
                    let total_len: usize = frame_sizes.iter().sum();
                    let url = format!(
                        "{endpoint}{READ_FILE_STREAM_PATH}?disk=d1&volume=b&path=p&offset=0&length={total_len}&{STREAM_RESPONSE_AUTH_QUERY}={STREAM_RESPONSE_AUTH_V1}&{STREAM_RESPONSE_AUTH_NONCE_QUERY}={nonce}"
                    );
                    let template = StreamAuthMacTemplate::new(StreamResponseAuthDomain::ReadFileStream, &url, &Method::GET, nonce)
                        .expect("template");

                    let mut expected = Vec::with_capacity(total_len);
                    let mut frames_storage = Vec::with_capacity(frame_sizes.len());
                    for (f_idx, &sz) in frame_sizes.iter().enumerate() {
                        let f: Vec<u8> = (0..sz).map(|b| ((b * 13 + f_idx * 29) & 0xFF) as u8).collect();
                        expected.extend_from_slice(&f);
                        frames_storage.push(f);
                    }
                    let frame_refs: Vec<&[u8]> = frames_storage.iter().map(Vec::as_slice).collect();
                    let wire = encode_framed_stream(&template, version, &frame_refs);
                    let wire_bytes = Bytes::from(wire.clone());

                    let mut chunks = Vec::new();
                    let mut cursor = 0usize;
                    let mut step_idx = 0usize;
                    while cursor < wire_bytes.len() {
                        let step = split_steps[step_idx % split_steps.len()];
                        step_idx += 1;
                        let end = (cursor + step).min(wire_bytes.len());
                        chunks.push(wire_bytes.slice(cursor..end));
                        cursor = end;
                    }

                    let inner = if inject_pending {
                        ScriptedChunkReader::with_pending(chunks)
                    } else {
                        ScriptedChunkReader::new(chunks)
                    };
                    let mut reader = AuthenticatedChunkStreamReader::new_with_spec(
                        inner,
                        AuthenticatedStreamSpec {
                            endpoint: endpoint.clone(),
                            domain: StreamResponseAuthDomain::ReadFileStream,
                            url: url.clone(),
                            method: Method::GET,
                            nonce,
                            version,
                            expected_len: total_len,
                        },
                    );
                    let mut actual = Vec::with_capacity(total_len);
                    while let Some(chunk) = std::future::poll_fn(|cx| Pin::new(&mut reader).poll_read_chunk(cx, read_cap))
                        .await
                        .expect("valid stream must decode")
                    {
                        actual.extend_from_slice(&chunk);
                    }
                    assert_eq!(actual, expected);

                    // Any single bit flip anywhere in the wire stream must fail closed.
                    let mut corrupted = wire;
                    let idx = flip_pos % corrupted.len();
                    corrupted[idx] ^= 0x01;
                    let mut bad_reader = AuthenticatedChunkStreamReader::new_with_spec(
                        ScriptedChunkReader::new([Bytes::from(corrupted)]),
                        AuthenticatedStreamSpec {
                            endpoint: endpoint.clone(),
                            domain: StreamResponseAuthDomain::ReadFileStream,
                            url,
                            method: Method::GET,
                            nonce,
                            version,
                            expected_len: total_len,
                        },
                    );
                    assert!(
                        bad_reader.read_to_end(&mut Vec::new()).await.is_err(),
                        "corrupted byte at offset {idx} must be rejected"
                    );

                    STREAM_AUTH_PINNED_ENDPOINTS
                        .write()
                        .remove(&normalize_stream_auth_endpoint(&endpoint));
                });
            }
        }
    }
}
