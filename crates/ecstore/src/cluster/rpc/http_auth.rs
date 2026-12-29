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

//! Internode RPC HMAC authentication.
//!
//! # Security regression coverage
//!
//! GHSA-r5qv-rc46-hv8q (internode RPC authentication must fail closed, fixed in
//! rustfs/rustfs#4402) is anchored by the `ghsa_r5qv_*` tests in the module
//! below, plus the broader negative-signature suite. The advisory class is: a
//! node must never accept an RPC whose auth is missing, malformed, or signed
//! with the default/empty shared secret. Body-bound v2 requests and all replay-scoped v3
//! requests additionally receive process-local replay protection. See
//! `docs/testing/security-regressions.md` for the full advisory -> test map.
//!
//! Advisory: <https://github.com/rustfs/rustfs/security/advisories/GHSA-r5qv-rc46-hv8q>

use crate::cluster::fleet_capabilities::{CapabilityBits, FleetCapabilityRuntime, fleet_capability_runtime};
use crate::cluster::rpc::context_propagation::{inject_request_id_into_http_headers, inject_trace_context_into_http_headers};
use crate::storage_api_contracts::internode::{
    NS_SCANNER_PROTOCOL_VERSION, PUT_FILE_AUTH_TRAILER_DIGEST_LEN, PUT_FILE_AUTH_TRAILER_LEN, PUT_FILE_AUTH_TRAILER_MAC_LEN,
    PUT_FILE_AUTH_TRAILER_MAGIC, PUT_FILE_CAPABILITY_VERSION, STREAM_RESPONSE_AUTH_V1, STREAM_RESPONSE_AUTH_V2,
    STREAM_RESPONSE_DATA_HEADER_LEN, STREAM_RESPONSE_EOF_FRAME_LEN, STREAM_RESPONSE_FRAME_KIND_DATA,
    STREAM_RESPONSE_FRAME_KIND_EOF, STREAM_RESPONSE_FRAME_MAGIC, STREAM_RESPONSE_FRAME_MAGIC_V2,
    STREAM_RESPONSE_FRAME_MAX_PAYLOAD, STREAM_RESPONSE_V2_DATA_HEADER_LEN, STREAM_RESPONSE_V2_EOF_FRAME_LEN,
};

use hashbrown::HashSet;
use http::header::HeaderName;
use http::uri::Authority;
use http::{HeaderMap, HeaderValue, Method, Uri};
#[cfg(test)]
use rustfs_credentials::{DEFAULT_SECRET_KEY, RPC_SECRET_REQUIRED_MESSAGE};
use rustfs_credentials::{RPC_SECRET_REQUIRED_OPERATOR_MESSAGE, try_get_rpc_verification_tokens};
use rustfs_io_metrics::internode_metrics::{
    INTERNODE_OPERATION_GRPC_BATCH_READ_VERSION, INTERNODE_OPERATION_GRPC_COMPARE_AND_UPDATE_FILE,
    INTERNODE_OPERATION_GRPC_FORCE_UNLOCK, INTERNODE_OPERATION_GRPC_LOCK, INTERNODE_OPERATION_GRPC_LOCK_BATCH,
    INTERNODE_OPERATION_GRPC_OTHER, INTERNODE_OPERATION_GRPC_READ_ALL, INTERNODE_OPERATION_GRPC_READ_MULTIPLE,
    INTERNODE_OPERATION_GRPC_READ_VERSION, INTERNODE_OPERATION_GRPC_REFRESH, INTERNODE_OPERATION_GRPC_UNLOCK,
    INTERNODE_OPERATION_GRPC_UNLOCK_BATCH, INTERNODE_OPERATION_GRPC_WRITE_ALL, INTERNODE_TRANSPORT_BACKEND_GRPC,
    global_internode_metrics,
};
use rustfs_object_data_cache::{MemoryBasis, resolve_effective_memory};
#[cfg(test)]
use rustfs_utils::crypto::Aes256GmacOpener;
use rustfs_utils::crypto::Aes256GmacSealer;
use rustfs_utils::crypto::{HmacSha256, KeyInit, Mac, Sha256Hasher, sha256};
use rustfs_utils::get_env_bool;
#[cfg(test)]
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, HashMap, hash_map::RandomState};
use std::net::IpAddr;
use std::sync::{LazyLock, Mutex, Once, OnceLock};
use std::thread;
#[cfg(test)]
use std::time::Duration;
use std::time::Instant;
use time::OffsetDateTime;
use tracing::{error, info, warn};
use uuid::Uuid;

pub(crate) const SIGNATURE_HEADER: &str = "x-rustfs-signature";
pub const RPC_BACKGROUND_ADMISSION_HEADER: &str = "x-rustfs-rpc-background-admission";
const RPC_BACKGROUND_ADMISSION_V1: &str = "v1";
const RPC_BACKGROUND_ADMISSION_DOMAIN: &[u8] = b"rustfs-rpc-background-admission-v1\0";
pub(crate) const TIMESTAMP_HEADER: &str = "x-rustfs-timestamp";
pub(crate) const RPC_AUTH_VERSION_HEADER: &str = "x-rustfs-rpc-auth-version";
const RPC_SIGNATURE_V2_HEADER: &str = "x-rustfs-rpc-signature-v2";
const RPC_NONCE_HEADER: &str = "x-rustfs-rpc-nonce";
pub(crate) const RPC_CONTENT_SHA256_HEADER: &str = "x-rustfs-content-sha256";
pub(crate) const RPC_AUTH_VERSION_V2: &str = "2";
pub const RPC_REPLAY_SCOPE_VERSION_HEADER: &str = "x-rustfs-rpc-replay-scope-version";
pub const RPC_REPLAY_SCOPE_SIGNATURE_HEADER: &str = "x-rustfs-rpc-signature-v3";
pub const RPC_REPLAY_SCOPE_NONCE_HEADER: &str = "x-rustfs-rpc-replay-nonce";
pub const RPC_BOOT_EPOCH_HEADER: &str = "x-rustfs-rpc-boot-epoch";
pub const RPC_BOOT_EPOCH_CHALLENGE_HEADER: &str = "x-rustfs-rpc-boot-epoch-challenge";
pub const RPC_BOOT_EPOCH_PROOF_HEADER: &str = "x-rustfs-rpc-boot-epoch-proof";
pub(crate) const RPC_REPLAY_CACHE_CAPABILITY_HEADER: &str = "x-rustfs-rpc-replay-cache-capability";
pub(crate) const RPC_REPLAY_CACHE_CAPABILITY_PROOF_HEADER: &str = "x-rustfs-rpc-replay-cache-capability-proof";
pub(crate) const RPC_MSGPACK_MANIFEST_CAPABILITY_REQUEST_HEADER: &str = "x-rustfs-rpc-msgpack-manifest-request";
pub(crate) const RPC_MSGPACK_MANIFEST_CAPABILITY_HEADER: &str = "x-rustfs-rpc-msgpack-manifest-capability";
pub(crate) const RPC_MSGPACK_MANIFEST_CAPABILITY_PROOF_HEADER: &str = "x-rustfs-rpc-msgpack-manifest-capability-proof";
pub const RPC_CAPABILITY_BITSET_HEADER: &str = "x-rustfs-rpc-capability-bitset";
pub const RPC_CAPABILITY_BITSET_PROOF_HEADER: &str = "x-rustfs-rpc-capability-bitset-proof";
pub const RPC_CAPABILITY_BITSET_VERSION_V1: u32 = 1;
const RPC_REPLAY_SCOPE_VERSION_V3: &str = "3";
const RPC_RESPONSE_PROOF_DOMAIN: &[u8] = b"rustfs-rpc-response-proof-v1\0";

pub(crate) const SIGNATURE_HEADER_NAME: HeaderName = HeaderName::from_static(SIGNATURE_HEADER);
pub(crate) const RPC_BACKGROUND_ADMISSION_HEADER_NAME: HeaderName = HeaderName::from_static(RPC_BACKGROUND_ADMISSION_HEADER);
pub(crate) const TIMESTAMP_HEADER_NAME: HeaderName = HeaderName::from_static(TIMESTAMP_HEADER);
pub(crate) const RPC_AUTH_VERSION_HEADER_NAME: HeaderName = HeaderName::from_static(RPC_AUTH_VERSION_HEADER);
const RPC_SIGNATURE_V2_HEADER_NAME: HeaderName = HeaderName::from_static(RPC_SIGNATURE_V2_HEADER);
const RPC_NONCE_HEADER_NAME: HeaderName = HeaderName::from_static(RPC_NONCE_HEADER);
pub(crate) const RPC_CONTENT_SHA256_HEADER_NAME: HeaderName = HeaderName::from_static(RPC_CONTENT_SHA256_HEADER);
const RPC_REPLAY_SCOPE_VERSION_HEADER_NAME: HeaderName = HeaderName::from_static(RPC_REPLAY_SCOPE_VERSION_HEADER);
const RPC_REPLAY_SCOPE_SIGNATURE_HEADER_NAME: HeaderName = HeaderName::from_static(RPC_REPLAY_SCOPE_SIGNATURE_HEADER);
const RPC_REPLAY_SCOPE_NONCE_HEADER_NAME: HeaderName = HeaderName::from_static(RPC_REPLAY_SCOPE_NONCE_HEADER);
const RPC_BOOT_EPOCH_HEADER_NAME: HeaderName = HeaderName::from_static(RPC_BOOT_EPOCH_HEADER);
pub(crate) const RPC_BOOT_EPOCH_CHALLENGE_HEADER_NAME: HeaderName = HeaderName::from_static(RPC_BOOT_EPOCH_CHALLENGE_HEADER);
const RPC_BOOT_EPOCH_PROOF_HEADER_NAME: HeaderName = HeaderName::from_static(RPC_BOOT_EPOCH_PROOF_HEADER);
pub(crate) const RPC_REPLAY_CACHE_CAPABILITY_HEADER_NAME: HeaderName =
    HeaderName::from_static(RPC_REPLAY_CACHE_CAPABILITY_HEADER);
pub(crate) const RPC_REPLAY_CACHE_CAPABILITY_PROOF_HEADER_NAME: HeaderName =
    HeaderName::from_static(RPC_REPLAY_CACHE_CAPABILITY_PROOF_HEADER);
pub(crate) const RPC_MSGPACK_MANIFEST_CAPABILITY_REQUEST_HEADER_NAME: HeaderName =
    HeaderName::from_static(RPC_MSGPACK_MANIFEST_CAPABILITY_REQUEST_HEADER);
const RPC_MSGPACK_MANIFEST_CAPABILITY_HEADER_NAME: HeaderName = HeaderName::from_static(RPC_MSGPACK_MANIFEST_CAPABILITY_HEADER);
const RPC_MSGPACK_MANIFEST_CAPABILITY_PROOF_HEADER_NAME: HeaderName =
    HeaderName::from_static(RPC_MSGPACK_MANIFEST_CAPABILITY_PROOF_HEADER);
const RPC_CAPABILITY_BITSET_HEADER_NAME: HeaderName = HeaderName::from_static(RPC_CAPABILITY_BITSET_HEADER);
pub(crate) const RPC_CAPABILITY_BITSET_PROOF_HEADER_NAME: HeaderName =
    HeaderName::from_static(RPC_CAPABILITY_BITSET_PROOF_HEADER);

tokio::task_local! {
    static RPC_BACKGROUND_REQUEST: bool;
    static RPC_OMIT_LEGACY_SIGNATURE: bool;
}

pub(crate) fn current_rpc_background_request() -> bool {
    RPC_BACKGROUND_REQUEST
        .try_with(|background| *background)
        .unwrap_or_else(|_| crate::disk::has_resource_io_scope())
}

pub(crate) fn current_rpc_omit_legacy_signature() -> bool {
    RPC_OMIT_LEGACY_SIGNATURE.try_with(|omit| *omit).unwrap_or(false)
}

/// Execute `operation` while omitting the legacy unscoped v1 `x-rustfs-signature`
/// header from outbound gRPC metadata, ensuring candidate peer probes only send
/// audience-, method-, nonce-, and body-bound v2 signatures.
pub async fn with_v2_only_rpc_signing<F: std::future::Future>(operation: F) -> F::Output {
    RPC_OMIT_LEGACY_SIGNATURE.scope(true, operation).await
}

/// Preserve the authenticated wire class while polling locally admitted work.
/// This scope carries only the class, never node, disk, or memory ownership.
pub async fn with_rpc_background_request<F: std::future::Future>(background: bool, operation: F) -> F::Output {
    RPC_BACKGROUND_REQUEST.scope(background, operation).await
}

/// Parse the request class only; callers must verify the signature before using it.
pub fn rpc_background_admission(headers: &HeaderMap) -> std::io::Result<bool> {
    let mut values = headers.get_all(&RPC_BACKGROUND_ADMISSION_HEADER_NAME).iter();
    match (values.next(), values.next()) {
        (None, None) => Ok(false),
        (Some(value), None) if value == RPC_BACKGROUND_ADMISSION_V1 => Ok(true),
        _ => Err(std::io::Error::other("Invalid RPC background admission version")),
    }
}

#[cfg(test)]
fn bind_background_admission(mac: &mut HmacSha256, background: bool) {
    if background {
        // Every auth lane binds the class, so stripping the marker or falling
        // back to an older signature cannot turn admitted work into foreground I/O.
        mac.update(RPC_BACKGROUND_ADMISSION_DOMAIN);
    }
}

fn insert_background_admission(headers: &mut HeaderMap, background: bool) {
    if background {
        headers.insert(
            RPC_BACKGROUND_ADMISSION_HEADER_NAME,
            HeaderValue::from_static(RPC_BACKGROUND_ADMISSION_V1),
        );
    }
}
const RPC_REPLAY_SCOPE_DOMAIN: &[u8] = b"rustfs-rpc-replay-scope-v3\0";
const RPC_BOOT_EPOCH_PROOF_DOMAIN: &[u8] = b"rustfs-rpc-boot-epoch-proof-v1\0";
const RPC_REPLAY_CACHE_CAPABILITY_PROOF_DOMAIN: &[u8] = b"rustfs-rpc-replay-cache-capability-proof-v1\0";
const RPC_REPLAY_CACHE_CAPABILITY_V1: &str = "dynamic-replay-cache-v1";
const RPC_MSGPACK_MANIFEST_CAPABILITY_PROOF_DOMAIN: &[u8] = b"rustfs-rpc-msgpack-manifest-capability-proof-v1\0";
pub(crate) const RPC_MSGPACK_MANIFEST_CAPABILITY_V1: &str = "msgpack-compat-manifest-v1";
const RPC_CAPABILITY_BITSET_PROOF_DOMAIN: &[u8] = b"rustfs-rpc-capability-bitset-proof-v1\0";
const RPC_CAPABILITY_BITSET_VERSION_V1_TAG: &str = "v1";
const HTTP_PUT_FILE_AUTH_DOMAIN: &[u8] = b"rustfs-http-put-file-auth-v1\0";
const HTTP_PUT_FILE_CAPABILITY_AUTH_DOMAIN: &[u8] = b"rustfs-http-put-file-capability-v1\0";
const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";
const UNSIGNED_PAYLOAD_NONCE: &str = "unsigned";
const SIGNATURE_VALID_DURATION: i64 = 300; // 5 minutes
// Advance test clocks past the inclusive validity window.
#[cfg(test)]
const REPLAY_CACHE_RETENTION: Duration = Duration::from_secs(301);
// One continuous window only. Retained disjoint windows share entry and byte budgets.
#[cfg(test)]
const REPLAY_CACHE_CAPACITY_WINDOW_SECS: usize = 601;
// Policy budget, not a throughput estimate. Account growth before allocating.
const REPLAY_CACHE_AUTO_MEMORY_PERCENT: u64 = 13;
const REPLAY_CACHE_METADATA_BYTES: u64 = 1024 * 1024;
const REPLAY_CACHE_TABLE_OVERHEAD_BYTES: u64 = 512;
const NS_SCANNER_CAPABILITY_AUTH_DOMAIN: &[u8] = b"rustfs-ns-scanner-capability-v3";
const NS_SCANNER_COMPLETE_OBSERVATION_AUTH_DOMAIN: &[u8] = b"rustfs-ns-scanner-complete-observation-v1";
const NS_SCANNER_DURABLE_PROGRESS_AUTH_DOMAIN: &[u8] = b"rustfs-ns-scanner-durable-progress-v1";
const NS_SCANNER_CHECKPOINT_COVERAGE_AUTH_DOMAIN: &[u8] = b"rustfs-ns-scanner-checkpoint-coverage-v1";
const NS_SCANNER_TIER_REGISTRY_GENERATION_AUTH_DOMAIN: &[u8] = b"rustfs-ns-scanner-tier-registry-generation-v1";
pub const TONIC_RPC_PREFIX: &str = "/node_service.NodeService";
static INTERNODE_RPC_SIGNATURE_STRICT: LazyLock<bool> = LazyLock::new(|| {
    get_env_bool(
        rustfs_config::ENV_INTERNODE_RPC_SIGNATURE_STRICT,
        rustfs_config::DEFAULT_INTERNODE_RPC_SIGNATURE_STRICT,
    )
});
static INTERNODE_RPC_BODY_DIGEST_STRICT: LazyLock<bool> = LazyLock::new(|| {
    get_env_bool(
        rustfs_config::ENV_INTERNODE_RPC_BODY_DIGEST_STRICT,
        rustfs_config::DEFAULT_INTERNODE_RPC_BODY_DIGEST_STRICT,
    )
});

pub(crate) fn internode_rpc_body_digest_strict() -> bool {
    *INTERNODE_RPC_BODY_DIGEST_STRICT
}
static INTERNODE_RPC_REPLAY_SCOPE_STRICT: LazyLock<bool> = LazyLock::new(|| {
    get_env_bool(
        rustfs_config::ENV_INTERNODE_RPC_REPLAY_SCOPE_STRICT,
        rustfs_config::DEFAULT_INTERNODE_RPC_REPLAY_SCOPE_STRICT,
    )
});
// Automatic admission budgets physical table storage and growth peaks. An
// explicit operator count retains its compatibility floor and bypasses that policy.
static REPLAY_CACHE_CAPACITY: LazyLock<ReplayCacheCapacityDecision> = LazyLock::new(resolve_replay_cache_capacity);
static RPC_SECRET_RESOLUTION_LOG_ONCE: Once = Once::new();
static RPC_BOOT_EPOCH: LazyLock<Uuid> = LazyLock::new(Uuid::new_v4);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplayCacheCapacitySource {
    Env,
    EnvClampedToDefault,
    Auto,
    AutoInvalidEnv,
}

impl ReplayCacheCapacitySource {
    fn as_str(self) -> &'static str {
        match self {
            Self::Env => "env",
            Self::EnvClampedToDefault => "env_clamped_to_default",
            Self::Auto => "auto",
            Self::AutoInvalidEnv => "auto_invalid_env",
        }
    }

    fn is_env_clamped(self) -> bool {
        matches!(self, Self::EnvClampedToDefault)
    }

    fn is_env(self) -> bool {
        matches!(self, Self::Env)
    }

    fn is_invalid_env(self) -> bool {
        matches!(self, Self::AutoInvalidEnv)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReplayCacheCapacityDecision {
    capacity: usize,
    source: ReplayCacheCapacitySource,
    cpu_count: usize,
    memory_limit_bytes: Option<u64>,
    memory_basis: Option<MemoryBasis>,
    memory_based_capacity: usize,
    memory_budget_bytes: Option<u64>,
}

fn replay_cache_memory_budget(memory: u64) -> u64 {
    // Divide before multiplying so even an extreme reported limit cannot wrap.
    memory / 100 * REPLAY_CACHE_AUTO_MEMORY_PERCENT + memory % 100 * REPLAY_CACHE_AUTO_MEMORY_PERCENT / 100
}

fn replay_cache_capacity_decision(
    env: rustfs_utils::EnvParseOutcome<usize>,
    cpu_count: usize,
    memory_limit_bytes: Option<u64>,
    memory_basis: Option<MemoryBasis>,
) -> ReplayCacheCapacityDecision {
    let memory_budget_bytes = memory_limit_bytes.map(replay_cache_memory_budget);
    // This is only the absolute payload ceiling. Actual layout and growth
    // admission may reject earlier, depending on the signed-time distribution.
    let memory_based_capacity = memory_budget_bytes
        .map(|bytes| usize::try_from(bytes.saturating_sub(REPLAY_CACHE_METADATA_BYTES) / 16).unwrap_or(usize::MAX))
        .unwrap_or(rustfs_config::DEFAULT_INTERNODE_RPC_REPLAY_CACHE_CAPACITY);
    let (capacity, source, memory_budget_bytes) = match env {
        rustfs_utils::EnvParseOutcome::Parsed(configured) => (
            configured.max(rustfs_config::DEFAULT_INTERNODE_RPC_REPLAY_CACHE_CAPACITY),
            if configured < rustfs_config::DEFAULT_INTERNODE_RPC_REPLAY_CACHE_CAPACITY {
                ReplayCacheCapacitySource::EnvClampedToDefault
            } else {
                ReplayCacheCapacitySource::Env
            },
            None,
        ),
        rustfs_utils::EnvParseOutcome::Absent => (memory_based_capacity, ReplayCacheCapacitySource::Auto, memory_budget_bytes),
        rustfs_utils::EnvParseOutcome::Invalid => {
            (memory_based_capacity, ReplayCacheCapacitySource::AutoInvalidEnv, memory_budget_bytes)
        }
    };
    ReplayCacheCapacityDecision {
        capacity,
        source,
        cpu_count: cpu_count.max(1),
        memory_limit_bytes,
        memory_basis,
        memory_based_capacity,
        memory_budget_bytes,
    }
}

// hashbrown rounds 7/8 occupancy to a power of two. Include conservative
// control-byte alignment before charging the production allocator allowance.
fn replay_cache_table_growth_bytes(entries: usize) -> Option<u64> {
    let entries = u64::try_from(entries).ok()?;
    let buckets = entries.checked_mul(8)?.div_ceil(7).max(4).checked_next_power_of_two()?;
    replay_cache_table_charge(buckets.checked_mul(17)?.checked_add(64)?)
}

fn replay_cache_table_charge(bytes: u64) -> Option<u64> {
    if bytes == 0 {
        return Some(0);
    }
    bytes
        .checked_add(bytes.div_ceil(4))?
        .checked_add(REPLAY_CACHE_TABLE_OVERHEAD_BYTES)
}

fn detected_replay_cache_resources() -> (usize, Option<u64>, Option<MemoryBasis>) {
    let cpu_count = thread::available_parallelism().map(usize::from).unwrap_or(1).max(1);
    let memory = resolve_effective_memory();
    let memory_limit_bytes = (memory.total_bytes > 0).then_some(memory.total_bytes);
    (cpu_count, memory_limit_bytes, Some(memory.basis))
}

fn log_replay_cache_capacity_decision(decision: ReplayCacheCapacityDecision) {
    let source = decision.source.as_str();
    if decision.source.is_env_clamped() {
        warn!(
            event = "internode_rpc_replay_cache_capacity_resolved",
            component = "ecstore",
            subsystem = "rpc_auth",
            capacity = decision.capacity,
            source,
            default_capacity = rustfs_config::DEFAULT_INTERNODE_RPC_REPLAY_CACHE_CAPACITY,
            env = rustfs_config::ENV_INTERNODE_RPC_REPLAY_CACHE_CAPACITY,
            "internode rpc replay cache capacity clamped to default"
        );
        return;
    }
    if decision.source.is_env() {
        info!(
            event = "internode_rpc_replay_cache_capacity_resolved",
            component = "ecstore",
            subsystem = "rpc_auth",
            capacity = decision.capacity,
            source,
            default_capacity = rustfs_config::DEFAULT_INTERNODE_RPC_REPLAY_CACHE_CAPACITY,
            env = rustfs_config::ENV_INTERNODE_RPC_REPLAY_CACHE_CAPACITY,
            "internode rpc replay cache capacity resolved from env"
        );
        return;
    }
    if decision.source.is_invalid_env() {
        warn!(
            event = "internode_rpc_replay_cache_capacity_resolved",
            component = "ecstore",
            subsystem = "rpc_auth",
            capacity = decision.capacity,
            source,
            cpu_count = decision.cpu_count,
            memory_limit_bytes = decision.memory_limit_bytes,
            memory_basis = decision.memory_basis.map(MemoryBasis::as_str),
            memory_based_capacity = decision.memory_based_capacity,
            memory_budget_bytes = decision.memory_budget_bytes,
            env = rustfs_config::ENV_INTERNODE_RPC_REPLAY_CACHE_CAPACITY,
            "internode rpc replay cache capacity auto-sized after invalid env"
        );
        return;
    }
    info!(
        event = "internode_rpc_replay_cache_capacity_resolved",
        component = "ecstore",
        subsystem = "rpc_auth",
        capacity = decision.capacity,
        source,
        cpu_count = decision.cpu_count,
        memory_limit_bytes = decision.memory_limit_bytes,
        memory_basis = decision.memory_basis.map(MemoryBasis::as_str),
        memory_based_capacity = decision.memory_based_capacity,
        memory_budget_bytes = decision.memory_budget_bytes,
        "internode rpc replay cache capacity resolved"
    );
}

fn resolve_replay_cache_capacity() -> ReplayCacheCapacityDecision {
    let (cpu_count, memory_limit_bytes, memory_basis) = detected_replay_cache_resources();
    let decision = replay_cache_capacity_decision(
        rustfs_utils::get_env_parse_outcome(rustfs_config::ENV_INTERNODE_RPC_REPLAY_CACHE_CAPACITY),
        cpu_count,
        memory_limit_bytes,
        memory_basis,
    );
    global_internode_metrics().record_replay_cache_state(0, decision.capacity);
    log_replay_cache_capacity_decision(decision);
    decision
}

/// Resource limits reached after request authentication; no request was admitted.
#[derive(Debug, thiserror::Error)]
pub enum RpcReplayCacheAdmissionError {
    /// The configured count ceiling has been reached.
    #[error("RPC replay cache capacity exceeded")]
    Capacity,
    /// The next allocation would exceed the automatic byte budget.
    #[error("RPC replay cache memory budget exceeded")]
    MemoryBudget,
    /// One peer reached its isolated share of the replay cache.
    #[error("RPC replay cache peer quota exceeded")]
    PeerQuota,
}

/// Whether an RPC verifier failed because replay admission exhausted resources.
///
/// Invalid credentials, replayed requests and arbitrary I/O failures remain
/// authentication failures. Allocation errors preserve their concrete source.
pub fn rpc_auth_is_resource_exhausted(error: &std::io::Error) -> bool {
    error.get_ref().is_some_and(|source| {
        source.is::<RpcReplayCacheAdmissionError>()
            || (error.kind() == std::io::ErrorKind::OutOfMemory && source.is::<hashbrown::TryReserveError>())
    })
}

// Timestamp is HMAC-bound together with the nonce in every supported replay
// scope. Re-signing the same UUID at another time requires the signing secret;
// it is a new authorization, not replay of the old wire request.
#[derive(Default)]
struct RpcNonceBucket {
    nonces: HashSet<Uuid, RandomState>,
    charged_bytes: u64,
    peer_counts: HashMap<IpAddr, usize>,
}

#[cfg(feature = "fuzzing")]
pub mod clock_fuzz;

#[derive(Default)]
struct ReplayClock {
    anchor: Option<(Instant, i64)>,
    pending: Option<(Instant, i64)>,
}

impl ReplayClock {
    // Wall time validates signatures. Only advance irreversible eviction at
    // monotonic speed until a forward step survives a full signature window.
    fn eviction_time(&mut self, now: Instant, wall: i64, floor: i64) -> i64 {
        let (start, base) = *self.anchor.get_or_insert((now, wall));
        let elapsed = now.saturating_duration_since(start).as_secs();
        // Unix timestamps discard fractional seconds.
        let ceiling = base.saturating_add_unsigned(elapsed).saturating_add(1);
        if wall <= ceiling {
            self.pending = None;
            // Preserve elapsed time across a short rollback, even between sparse
            // requests. Once the observed gap reaches a full window, restart
            // the projection at the irreversible eviction floor.
            if wall < floor {
                if ceiling.saturating_sub(floor) >= SIGNATURE_VALID_DURATION {
                    self.anchor = Some((now, floor));
                }
            } else if ceiling.saturating_sub(wall) > 2 {
                self.anchor = Some((now, wall));
            }
            return wall;
        }
        let (since, candidate) = self.pending.get_or_insert((now, wall));
        let age = now.saturating_duration_since(*since).as_secs();
        // Confirm only the smallest offset sustained across all samples.
        *candidate = (*candidate).min(wall.saturating_sub_unsigned(age));
        if age < SIGNATURE_VALID_DURATION.unsigned_abs() {
            return ceiling;
        }
        let confirmed = candidate.saturating_add_unsigned(age);
        self.anchor = Some((now, confirmed));
        self.pending = None;
        confirmed
    }
}

struct RpcNonceCache {
    clock: ReplayClock,
    signed_times: BTreeMap<i64, RpcNonceBucket>,
    entries: usize,
    table_bytes: u64,
    max_wall_time: i64,
    peer_entries: HashMap<IpAddr, usize>,
}

impl Default for RpcNonceCache {
    fn default() -> Self {
        Self {
            clock: ReplayClock::default(),
            signed_times: BTreeMap::new(),
            entries: 0,
            table_bytes: 0,
            max_wall_time: i64::MIN,
            peer_entries: HashMap::new(),
        }
    }
}

#[derive(Clone, Copy)]
struct RpcReplayCacheMetricScope<'a> {
    operation: &'static str,
    backend: &'static str,
    rpc_path: &'a str,
}

#[derive(Clone, Copy)]
struct RpcNonceRecord<'a> {
    nonce: Uuid,
    compatibility_nonce: Option<Uuid>,
    signed_at: i64,
    wall_time: i64,
    now: Instant,
    capacity: usize,
    memory_budget_bytes: Option<u64>,
    peer: Option<IpAddr>,
    metric_scope: RpcReplayCacheMetricScope<'a>,
}

struct RpcNonceCacheMetrics<'a> {
    expired: usize,
    recorded: usize,
    entries: usize,
    capacity: usize,
    record_scope: Option<RpcReplayCacheMetricScope<'a>>,
    overflow_scope: Option<RpcReplayCacheMetricScope<'a>>,
}

fn publish_nonce_cache_metrics(metrics: Option<RpcNonceCacheMetrics<'_>>) {
    let Some(metrics) = metrics else {
        return;
    };
    let internode_metrics = global_internode_metrics();
    internode_metrics.record_replay_cache_evictions("expired", metrics.expired);
    internode_metrics.record_replay_cache_state(metrics.entries, metrics.capacity);
    if let Some(scope) = metrics.record_scope {
        for _ in 0..metrics.recorded {
            internode_metrics.record_replay_cache_record_for_operation_and_backend_path(
                scope.operation,
                scope.backend,
                scope.rpc_path,
            );
        }
    }
    if let Some(scope) = metrics.overflow_scope {
        internode_metrics.record_replay_cache_overflow_for_operation_and_backend_path(
            scope.operation,
            scope.backend,
            scope.rpc_path,
        );
    }
}

impl RpcNonceCache {
    #[cfg(test)]
    fn contains_nonce(&self, nonce: &Uuid) -> bool {
        self.signed_times.values().any(|bucket| bucket.nonces.contains(nonce))
    }

    fn remove_expired(&mut self, wall_time: i64) -> usize {
        self.max_wall_time = self.max_wall_time.max(wall_time);
        let first_valid = self.max_wall_time.saturating_sub(SIGNATURE_VALID_DURATION);
        let mut removed = 0;
        while self
            .signed_times
            .first_key_value()
            .is_some_and(|(signed, _)| *signed < first_valid)
        {
            if let Some((_, bucket)) = self.signed_times.pop_first() {
                removed += bucket.nonces.len();
                self.table_bytes -= bucket.charged_bytes;
                for (peer, count) in bucket.peer_counts {
                    if let Some(total) = self.peer_entries.get_mut(&peer) {
                        *total = total.saturating_sub(count);
                        if *total == 0 {
                            self.peer_entries.remove(&peer);
                        }
                    }
                }
            }
        }
        self.entries -= removed;
        removed
    }

    fn check_peer_quota(&self, record: &RpcNonceRecord<'_>, additional: usize, growth: u64) -> std::io::Result<()> {
        let Some(peer) = record.peer.map(|ip| ip.to_canonical()) else {
            return Ok(());
        };
        let current_peer_entries = self.peer_entries.get(&peer).copied().unwrap_or(0);
        // Reserve at least half the cache headroom unconditionally so no single noisy peer can
        // consume more than 50% of entries or memory budget. Enforce the stricter 1/active_peers
        // fair-share cap only once global utilization crosses the 50% high-watermark so an
        // asymmetric S3 coordinator in a large multi-pool cluster is not starved while most of
        // the global replay cache is idle.
        let active_peers = self.peer_entries.len() + usize::from(current_peer_entries == 0);
        let max_single_peer_entries = (record.capacity / 2).max(1);
        let projected_peer_entries = current_peer_entries
            .checked_add(additional)
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::WouldBlock, RpcReplayCacheAdmissionError::PeerQuota))?;
        let projected_total_entries = self.entries.saturating_add(additional).max(1);
        let global_entry_pressure = projected_total_entries > max_single_peer_entries;
        let peer_capacity_limit = if global_entry_pressure {
            (record.capacity / active_peers.max(2)).max(1)
        } else {
            max_single_peer_entries
        };
        if projected_peer_entries > peer_capacity_limit {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                RpcReplayCacheAdmissionError::PeerQuota,
            ));
        }

        if let Some(budget) = record.memory_budget_bytes
            && current_peer_entries > 0
        {
            let usable_budget = budget.saturating_sub(REPLAY_CACHE_METADATA_BYTES);
            let max_single_peer_budget = usable_budget / 2;
            let projected_total_bytes = self.table_bytes.saturating_add(growth);
            let global_memory_pressure = projected_total_bytes > max_single_peer_budget;
            let peer_budget_limit = if global_memory_pressure {
                usable_budget / (active_peers.max(2) as u64)
            } else {
                max_single_peer_budget
            };
            let projected_peer_bytes = u128::from(projected_total_bytes).saturating_mul(projected_peer_entries as u128)
                / (projected_total_entries as u128);
            if projected_peer_bytes > u128::from(peer_budget_limit) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    RpcReplayCacheAdmissionError::PeerQuota,
                ));
            }
        }

        Ok(())
    }

    fn reserve_nonces(
        &mut self,
        record: &RpcNonceRecord<'_>,
        additional: usize,
        (len, capacity): (usize, usize),
    ) -> std::io::Result<()> {
        let needed = len
            .checked_add(additional)
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::OutOfMemory, hashbrown::TryReserveError::CapacityOverflow))?;
        let grows = needed > capacity;
        let growth = if grows {
            replay_cache_table_growth_bytes(needed).ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::OutOfMemory, hashbrown::TryReserveError::CapacityOverflow)
            })?
        } else {
            0
        };
        self.check_peer_quota(record, additional, growth)?;
        if grows {
            // The old table stays live until growth completes. Do not subtract
            // it here, even though it will be replaced immediately afterwards.
            let peak = self
                .table_bytes
                .checked_add(growth)
                .and_then(|bytes| bytes.checked_add(REPLAY_CACHE_METADATA_BYTES))
                .ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::OutOfMemory, hashbrown::TryReserveError::CapacityOverflow)
                })?;
            if record.memory_budget_bytes.is_some_and(|limit| peak > limit) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    RpcReplayCacheAdmissionError::MemoryBudget,
                ));
            }
        }
        let bucket = self.signed_times.entry(record.signed_at).or_default();
        if grows {
            if let Err(error) = bucket.nonces.try_reserve(additional) {
                if len == 0 {
                    self.signed_times.remove(&record.signed_at);
                }
                return Err(std::io::Error::new(std::io::ErrorKind::OutOfMemory, error));
            }
            let after = u64::try_from(bucket.nonces.allocation_size())
                .ok()
                .and_then(replay_cache_table_charge)
                .ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::OutOfMemory, hashbrown::TryReserveError::CapacityOverflow)
                })?;
            self.table_bytes = self.table_bytes - bucket.charged_bytes + after;
            bucket.charged_bytes = after;
        }
        bucket.nonces.insert(record.nonce);
        if let Some(nonce) = record.compatibility_nonce {
            bucket.nonces.insert(nonce);
        }
        if let Some(peer) = record.peer.map(|ip| ip.to_canonical()) {
            *bucket.peer_counts.entry(peer).or_default() += additional;
            *self.peer_entries.entry(peer).or_default() += additional;
        }
        self.entries += additional;
        debug_assert!(self.signed_times.len() <= self.entries);
        Ok(())
    }

    fn check_and_record<'a>(&mut self, record: RpcNonceRecord<'a>) -> (std::io::Result<()>, Option<RpcNonceCacheMetrics<'a>>) {
        if record.signed_at.abs_diff(record.wall_time) > SIGNATURE_VALID_DURATION.unsigned_abs() {
            return (Err(std::io::Error::other("Request timestamp expired")), None);
        }
        let eviction_time = self.clock.eviction_time(record.now, record.wall_time, self.max_wall_time);
        if self.max_wall_time.saturating_sub(record.signed_at) > SIGNATURE_VALID_DURATION {
            return (Err(std::io::Error::other("RPC request timestamp expired after clock regression")), None);
        }
        // Only an advancing eviction floor can invalidate a signed-time bucket.
        let expired = if eviction_time > self.max_wall_time {
            self.remove_expired(eviction_time)
        } else {
            0
        };
        let metrics = RpcNonceCacheMetrics {
            expired,
            recorded: 0,
            entries: self.entries,
            capacity: record.capacity,
            record_scope: None,
            overflow_scope: None,
        };
        let bucket = self.signed_times.get(&record.signed_at);
        if record.compatibility_nonce == Some(record.nonce)
            || bucket.is_some_and(|bucket| {
                bucket.nonces.contains(&record.nonce)
                    || record.compatibility_nonce.is_some_and(|nonce| bucket.nonces.contains(&nonce))
            })
        {
            return (Err(std::io::Error::other("RPC request replay detected")), Some(metrics));
        }
        let additional = 1 + usize::from(record.compatibility_nonce.is_some());
        if self
            .entries
            .checked_add(additional)
            .is_none_or(|entries| entries > record.capacity)
        {
            return (
                Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    RpcReplayCacheAdmissionError::Capacity,
                )),
                Some(RpcNonceCacheMetrics {
                    overflow_scope: Some(record.metric_scope),
                    ..metrics
                }),
            );
        }
        let occupancy = bucket.map_or((0, 0), |bucket| (bucket.nonces.len(), bucket.nonces.capacity()));
        if let Err(error) = self.reserve_nonces(&record, additional, occupancy) {
            let overflow_scope = (error.kind() == std::io::ErrorKind::WouldBlock).then_some(record.metric_scope);
            return (
                Err(error),
                Some(RpcNonceCacheMetrics {
                    overflow_scope,
                    ..metrics
                }),
            );
        }
        (
            Ok(()),
            Some(RpcNonceCacheMetrics {
                entries: self.entries,
                recorded: additional,
                record_scope: Some(record.metric_scope),
                ..metrics
            }),
        )
    }
}

// This cache is a process-local wire-replay defense only. Mutation handlers
// still need a stable operation ID and coordinator-owned idempotency across
// retries, node failover, and restart.
static LOCAL_RPC_NONCE_CACHE: LazyLock<Mutex<RpcNonceCache>> = LazyLock::new(|| Mutex::new(RpcNonceCache::default()));

/// Get the shared secret for HMAC signing
#[cfg(test)]
fn resolve_shared_secret(env_secret: Option<&str>, global_secret: Option<&str>) -> std::io::Result<String> {
    if let Some(secret) = env_secret.map(str::trim).filter(|secret| !secret.is_empty()) {
        return (secret != DEFAULT_SECRET_KEY)
            .then(|| secret.to_string())
            .ok_or_else(|| std::io::Error::other(RPC_SECRET_REQUIRED_MESSAGE));
    }

    global_secret
        .map(str::trim)
        .filter(|secret| !secret.is_empty() && *secret != DEFAULT_SECRET_KEY)
        .map(ToOwned::to_owned)
        .ok_or_else(|| std::io::Error::other(RPC_SECRET_REQUIRED_MESSAGE))
}

/// Stands in for the process-global RPC secrets on one test thread.
#[cfg(test)]
struct TestRpcSecrets {
    /// Signing secret first. An empty list models a failed secret resolution.
    secrets: Vec<String>,
    templates: Option<&'static RpcHmacTemplateSnapshot>,
}

#[cfg(test)]
thread_local! {
    // Lets one process model nodes with different secrets.
    static TEST_RPC_SECRETS: std::cell::RefCell<Option<TestRpcSecrets>> = const { std::cell::RefCell::new(None) };
}

/// Run `operation` as a node whose RPC secrets are `secrets`, signing secret first.
#[cfg(test)]
pub(crate) fn with_test_rpc_secrets<T>(secrets: &[&str], operation: impl FnOnce() -> T) -> T {
    struct Restore(Option<TestRpcSecrets>);
    impl Drop for Restore {
        fn drop(&mut self) {
            TEST_RPC_SECRETS.set(self.0.take());
        }
    }
    let node = TestRpcSecrets {
        secrets: secrets.iter().map(ToString::to_string).collect(),
        // Leaked so the node's templates live as long as the process cell's do.
        templates: RpcHmacTemplateSnapshot::from_secrets(secrets)
            .ok()
            .map(|templates| &*Box::leak(Box::new(templates))),
    };
    let _restore = Restore(TEST_RPC_SECRETS.replace(Some(node)));
    operation()
}

/// The secrets a signature, MAC or proof may verify against: the signing
/// secret first, then the accept-only secret when one is configured.
fn get_verification_secrets() -> std::io::Result<Vec<String>> {
    #[cfg(test)]
    if let Some(secrets) = TEST_RPC_SECRETS.with_borrow(|node| node.as_ref().map(|node| node.secrets.clone())) {
        if secrets.is_empty() {
            return Err(std::io::Error::other(RPC_SECRET_REQUIRED_MESSAGE));
        }
        return Ok(secrets);
    }
    try_get_rpc_verification_tokens().map_err(|err| {
        RPC_SECRET_RESOLUTION_LOG_ONCE.call_once(|| {
            error!("RPC auth secret resolution failed: {}; {}", err, RPC_SECRET_REQUIRED_OPERATOR_MESSAGE);
        });
        err
    })
}

/// The secret every signature, MAC and proof is produced with.
#[cfg(test)]
fn get_shared_secret() -> std::io::Result<String> {
    get_verification_secrets().map(|secrets| secrets[0].clone())
}

/// Pre-keyed domain-separated HMAC-SHA256 states derived once from one RPC secret.
///
/// Cloning an initialized `HmacSha256` copies the pre-keyed AWS-LC `HMAC_CTX` without allocating
/// the secret `String`, re-running key setup (`HMAC_Init_ex`), or re-hashing static domain tags.
struct SharedRpcHmacTemplates {
    base: HmacSha256,
    bg_base: HmacSha256,
    v2_fg: HmacSha256,
    v2_bg: HmacSha256,
    replay_v3_fg: HmacSha256,
    replay_v3_bg: HmacSha256,
    boot_epoch_proof: HmacSha256,
    replay_cache_cap: HmacSha256,
    msgpack_cap: HmacSha256,
    capability_bitset: HmacSha256,
    response_proof: HmacSha256,
    put_file_auth: HmacSha256,
    put_file_cap: HmacSha256,
    /// The cached legacy gRPC stamp is a signature, so it lives with the secret that made it.
    tonic_legacy_stamps: [parking_lot::RwLock<Option<CachedTonicLegacyStamp>>; 2],
}

impl SharedRpcHmacTemplates {
    fn from_secret(secret: &str) -> std::io::Result<Self> {
        let base = <HmacSha256 as KeyInit>::new_from_slice(secret.as_bytes())
            .map_err(|_| std::io::Error::other("Invalid RPC HMAC key"))?;
        let mut bg_base = base.clone();
        bg_base.update(RPC_BACKGROUND_ADMISSION_DOMAIN);

        let with_domain = |seed: &HmacSha256, domain: &[u8]| {
            let mut mac = seed.clone();
            mac.update(domain);
            mac
        };

        Ok(Self {
            v2_fg: with_domain(&base, b"rustfs-rpc-auth-v2|"),
            v2_bg: with_domain(&bg_base, b"rustfs-rpc-auth-v2|"),
            replay_v3_fg: with_domain(&base, RPC_REPLAY_SCOPE_DOMAIN),
            replay_v3_bg: with_domain(&bg_base, RPC_REPLAY_SCOPE_DOMAIN),
            boot_epoch_proof: with_domain(&base, RPC_BOOT_EPOCH_PROOF_DOMAIN),
            replay_cache_cap: with_domain(&base, RPC_REPLAY_CACHE_CAPABILITY_PROOF_DOMAIN),
            msgpack_cap: with_domain(&base, RPC_MSGPACK_MANIFEST_CAPABILITY_PROOF_DOMAIN),
            capability_bitset: with_domain(&base, RPC_CAPABILITY_BITSET_PROOF_DOMAIN),
            response_proof: with_domain(&base, RPC_RESPONSE_PROOF_DOMAIN),
            put_file_auth: with_domain(&base, HTTP_PUT_FILE_AUTH_DOMAIN),
            put_file_cap: with_domain(&base, HTTP_PUT_FILE_CAPABILITY_AUTH_DOMAIN),
            base,
            bg_base,
            tonic_legacy_stamps: Default::default(),
        })
    }

    #[inline]
    fn legacy(&self, background: bool) -> HmacSha256 {
        if background { self.bg_base.clone() } else { self.base.clone() }
    }

    #[inline]
    fn v2(&self, background: bool) -> HmacSha256 {
        if background { self.v2_bg.clone() } else { self.v2_fg.clone() }
    }

    #[inline]
    fn replay_v3(&self, background: bool) -> HmacSha256 {
        if background {
            self.replay_v3_bg.clone()
        } else {
            self.replay_v3_fg.clone()
        }
    }
}

/// The templates of every RPC secret this process accepts, built together from one read of
/// the secrets.
struct RpcHmacTemplateSnapshot {
    /// Signs every outgoing signature, MAC and proof, and is always accepted when verifying.
    signing: SharedRpcHmacTemplates,
    /// Accepted when verifying only; never signs.
    accept_only: Vec<SharedRpcHmacTemplates>,
}

impl RpcHmacTemplateSnapshot {
    /// `secrets` lists the signing secret first; every other entry is accepted only.
    fn from_secrets<S: AsRef<str>>(secrets: &[S]) -> std::io::Result<Self> {
        let [signing, accept_only @ ..] = secrets else {
            return Err(std::io::Error::other("Invalid RPC HMAC key"));
        };
        Ok(Self {
            signing: SharedRpcHmacTemplates::from_secret(signing.as_ref())?,
            accept_only: accept_only
                .iter()
                .map(|secret| SharedRpcHmacTemplates::from_secret(secret.as_ref()))
                .collect::<std::io::Result<_>>()?,
        })
    }

    /// The templates a signature, MAC or proof may verify against, signing secret first.
    fn verification(&self) -> impl Iterator<Item = &SharedRpcHmacTemplates> {
        std::iter::once(&self.signing).chain(&self.accept_only)
    }

    /// Accept what verifies under any secret of this snapshot.
    ///
    /// `verify` checks one secret with a constant-time comparison and must not record replay
    /// state. When no secret matches, the error for the signing secret is returned, so a
    /// rejection looks exactly like a single-secret rejection.
    fn verify<T>(&self, verify: impl Fn(&SharedRpcHmacTemplates) -> std::io::Result<T>) -> std::io::Result<T> {
        let signing_secret_result = verify(&self.signing);
        if signing_secret_result.is_ok() {
            return signing_secret_result;
        }
        self.accept_only
            .iter()
            .find_map(|templates| verify(templates).ok())
            .map_or(signing_secret_result, Ok)
    }
}

static SHARED_RPC_HMAC_TEMPLATES: OnceLock<RpcHmacTemplateSnapshot> = OnceLock::new();

/// The templates a signature, MAC or proof may verify against.
#[inline]
fn accepted_rpc_hmac_templates() -> std::io::Result<&'static RpcHmacTemplateSnapshot> {
    #[cfg(test)]
    if let Some(templates) = TEST_RPC_SECRETS.with_borrow(|node| node.as_ref().map(|node| node.templates)) {
        return templates.ok_or_else(|| std::io::Error::other(RPC_SECRET_REQUIRED_MESSAGE));
    }
    if let Some(templates) = SHARED_RPC_HMAC_TEMPLATES.get() {
        return Ok(templates);
    }
    let built = RpcHmacTemplateSnapshot::from_secrets(&get_verification_secrets()?)?;
    let _ = SHARED_RPC_HMAC_TEMPLATES.set(built);
    SHARED_RPC_HMAC_TEMPLATES
        .get()
        .ok_or_else(|| std::io::Error::other("RPC HMAC template initialization failed"))
}

/// The templates every signature, MAC and proof is produced with.
#[inline]
fn shared_rpc_hmac_templates() -> std::io::Result<&'static SharedRpcHmacTemplates> {
    Ok(&accepted_rpc_hmac_templates()?.signing)
}

#[inline]
fn format_i64_ascii(value: i64, buf: &mut [u8; 24]) -> &str {
    let negative = value < 0;
    let mut mag = value.unsigned_abs();
    let mut pos = buf.len();
    loop {
        pos -= 1;
        buf[pos] = b'0' + u8::try_from(mag % 10).unwrap_or(0);
        mag /= 10;
        if mag == 0 {
            break;
        }
    }
    if negative {
        pos -= 1;
        buf[pos] = b'-';
    }
    std::str::from_utf8(&buf[pos..]).unwrap_or("0")
}

#[inline]
fn encode_hmac_base64_header(mac: HmacSha256) -> std::io::Result<HeaderValue> {
    let tag: [u8; 32] = mac.finalize().into_bytes().into();
    let mut encoded = [0u8; 44];
    let slice = base64_simd::STANDARD.encode(&tag, base64_simd::Out::from_slice(&mut encoded));
    HeaderValue::from_bytes(slice).map_err(|_| std::io::Error::other("Invalid RPC signature header value"))
}

#[inline]
fn decode_hmac_tag_base64(encoded: &str) -> Option<[u8; 32]> {
    let bytes = encoded.as_bytes();
    if bytes.len() != 44 || base64_simd::STANDARD.decoded_length(bytes).ok() != Some(32) {
        return None;
    }
    let mut decoded_buf = [0u8; 32];
    let decoded = base64_simd::STANDARD
        .decode(bytes, base64_simd::Out::from_slice(&mut decoded_buf))
        .ok()?;
    (decoded.len() == 32).then_some(decoded_buf)
}

#[inline]
fn verify_hmac_base64(mac: HmacSha256, encoded: &str) -> bool {
    let Some(decoded) = decode_hmac_tag_base64(encoded) else {
        return false;
    };
    mac.verify_slice(&decoded).is_ok()
}

#[inline]
pub(crate) fn uuid_header_value(id: Uuid) -> std::io::Result<HeaderValue> {
    let mut buf = [0u8; 36];
    let encoded = id.hyphenated().encode_lower(&mut buf);
    HeaderValue::from_bytes(encoded.as_bytes()).map_err(|_| std::io::Error::other("Invalid RPC UUID header value"))
}

static RPC_BOOT_EPOCH_HEADER_VALUE: OnceLock<HeaderValue> = OnceLock::new();

#[inline]
fn boot_epoch_header_value() -> std::io::Result<HeaderValue> {
    if let Some(cached) = RPC_BOOT_EPOCH_HEADER_VALUE.get() {
        return Ok(cached.clone());
    }
    let built = uuid_header_value(tonic_rpc_boot_epoch())?;
    let _ = RPC_BOOT_EPOCH_HEADER_VALUE.set(built.clone());
    Ok(built)
}

fn rpc_response_proof_mac(templates: &SharedRpcHmacTemplates, canonical_body: &[u8]) -> std::io::Result<HmacSha256> {
    let mut mac = templates.response_proof.clone();
    mac.update(
        &u64::try_from(canonical_body.len())
            .map_err(|_| std::io::Error::other("RPC response proof length cannot be represented"))?
            .to_be_bytes(),
    );
    mac.update(canonical_body);
    Ok(mac)
}

pub fn sign_tonic_rpc_response_proof(canonical_body: &[u8]) -> std::io::Result<Vec<u8>> {
    Ok(rpc_response_proof_mac(shared_rpc_hmac_templates()?, canonical_body)?
        .finalize()
        .into_bytes()
        .to_vec())
}

pub fn verify_tonic_rpc_response_proof(canonical_body: &[u8], proof: &[u8]) -> std::io::Result<()> {
    accepted_rpc_hmac_templates()?.verify(|templates| {
        rpc_response_proof_mac(templates, canonical_body)?
            .verify_slice(proof)
            .map_err(|_| std::io::Error::other("Invalid RPC response proof"))
    })
}

fn update_legacy_signature_payload(mac: &mut HmacSha256, url: &str, method: &Method, timestamp_str: &str) -> std::io::Result<()> {
    if url == TONIC_RPC_PREFIX {
        mac.update(TONIC_RPC_PREFIX.as_bytes());
    } else {
        let uri: Uri = url.parse().map_err(|_| std::io::Error::other("Invalid RPC URL"))?;
        let path_and_query = uri.path_and_query().ok_or_else(|| std::io::Error::other("Invalid RPC URL"))?;
        mac.update(path_and_query.as_str().as_bytes());
    }
    mac.update(b"|");
    mac.update(method.as_str().as_bytes());
    mac.update(b"|");
    mac.update(timestamp_str.as_bytes());
    Ok(())
}

fn canonical_path_and_query(url: &str) -> std::io::Result<String> {
    let uri: Uri = url.parse().map_err(|_| std::io::Error::other("Invalid RPC URL"))?;
    uri.path_and_query()
        .map(ToString::to_string)
        .ok_or_else(|| std::io::Error::other("Invalid RPC URL"))
}

fn redacted_rpc_path(url: &str) -> String {
    url.parse::<Uri>()
        .ok()
        .map(|uri| uri.path().to_string())
        .unwrap_or_else(|| "<invalid-rpc-url>".to_string())
}

/// Generate HMAC-SHA256 signature for the given data
#[cfg(test)]
fn generate_signature(secret: &str, url: &str, method: &Method, timestamp: i64, background: bool) -> String {
    let mut ts_buf = [0u8; 24];
    let ts_str = format_i64_ascii(timestamp, &mut ts_buf);
    let mut mac = <HmacSha256 as KeyInit>::new_from_slice(secret.as_bytes()).expect("HMAC can take key of any size");
    bind_background_admission(&mut mac, background);
    update_legacy_signature_payload(&mut mac, url, method, ts_str).expect("Invalid URL");
    let result = mac.finalize();
    base64_simd::STANDARD.encode_to_string(result.into_bytes())
}

#[cfg(test)]
fn verify_signature(secret: &str, url: &str, method: &Method, timestamp: i64, signature: &str, background: bool) -> bool {
    let mut ts_buf = [0u8; 24];
    let ts_str = format_i64_ascii(timestamp, &mut ts_buf);
    let Ok(mut mac) = <HmacSha256 as KeyInit>::new_from_slice(secret.as_bytes()) else {
        return false;
    };
    bind_background_admission(&mut mac, background);
    if update_legacy_signature_payload(&mut mac, url, method, ts_str).is_err() {
        return false;
    }
    verify_hmac_base64(mac, signature)
}

fn verify_legacy_signature_with_templates(
    templates: &SharedRpcHmacTemplates,
    url: &str,
    method: &Method,
    timestamp: i64,
    signature: &str,
    background: bool,
) -> bool {
    let mut ts_buf = [0u8; 24];
    let ts_str = format_i64_ascii(timestamp, &mut ts_buf);
    let mut mac = templates.legacy(background);
    if update_legacy_signature_payload(&mut mac, url, method, ts_str).is_err() {
        return false;
    }
    verify_hmac_base64(mac, signature)
}

fn update_put_file_auth_mac(
    mac: &mut HmacSha256,
    url: &str,
    method: &Method,
    nonce: Uuid,
    body_sha256: &str,
) -> std::io::Result<()> {
    if !valid_content_sha256(body_sha256) || body_sha256 == UNSIGNED_PAYLOAD {
        return Err(std::io::Error::other("Invalid RPC content SHA-256"));
    }
    let path_and_query = canonical_path_and_query(url)?;
    for part in [
        path_and_query.as_bytes(),
        b"|",
        method.as_str().as_bytes(),
        b"|",
        nonce.as_bytes(),
        b"|",
        body_sha256.as_bytes(),
    ] {
        mac.update(part);
    }
    Ok(())
}

fn put_file_auth_mac(url: &str, method: &Method, nonce: Uuid, body_sha256: &str) -> std::io::Result<[u8; 32]> {
    let mut mac = shared_rpc_hmac_templates()?.put_file_auth.clone();
    update_put_file_auth_mac(&mut mac, url, method, nonce, body_sha256)?;
    Ok(mac.finalize().into_bytes().into())
}

fn verify_put_file_auth_mac(url: &str, method: &Method, nonce: Uuid, body_sha256: &str, signature: &[u8]) -> std::io::Result<()> {
    accepted_rpc_hmac_templates()?.verify(|templates| {
        let mut mac = templates.put_file_auth.clone();
        update_put_file_auth_mac(&mut mac, url, method, nonce, body_sha256)?;
        mac.verify_slice(signature)
            .map_err(|_| std::io::Error::other("Invalid put_file auth trailer"))
    })
}

pub fn build_put_file_auth_trailer(url: &str, method: &Method, nonce: Uuid, body_sha256: &str) -> std::io::Result<Vec<u8>> {
    let mac = put_file_auth_mac(url, method, nonce, body_sha256)?;
    let mut trailer = Vec::with_capacity(PUT_FILE_AUTH_TRAILER_LEN);
    trailer.extend_from_slice(PUT_FILE_AUTH_TRAILER_MAGIC);
    trailer.extend_from_slice(body_sha256.as_bytes());
    trailer.extend_from_slice(&mac);
    Ok(trailer)
}

pub fn verify_put_file_auth_trailer(url: &str, method: &Method, nonce: Uuid, trailer: &[u8]) -> std::io::Result<String> {
    if trailer.len() != PUT_FILE_AUTH_TRAILER_LEN {
        return Err(std::io::Error::other("Invalid put_file auth trailer length"));
    }
    if &trailer[..PUT_FILE_AUTH_TRAILER_MAGIC.len()] != PUT_FILE_AUTH_TRAILER_MAGIC {
        return Err(std::io::Error::other("Invalid put_file auth trailer"));
    }
    let digest_start = PUT_FILE_AUTH_TRAILER_MAGIC.len();
    let digest_end = digest_start + PUT_FILE_AUTH_TRAILER_DIGEST_LEN;
    let body_sha256 = std::str::from_utf8(&trailer[digest_start..digest_end])
        .map_err(|_| std::io::Error::other("Invalid RPC content SHA-256"))?;
    if !valid_content_sha256(body_sha256) || body_sha256 == UNSIGNED_PAYLOAD {
        return Err(std::io::Error::other("Invalid RPC content SHA-256"));
    }
    let mac_start = digest_end;
    let mac_end = mac_start + PUT_FILE_AUTH_TRAILER_MAC_LEN;
    verify_put_file_auth_mac(url, method, nonce, body_sha256, &trailer[mac_start..mac_end])?;
    Ok(body_sha256.to_string())
}

/// Cryptographic domain separator for framed internode HTTP response streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamResponseAuthDomain {
    ReadFileStream,
    WalkDir,
}

impl StreamResponseAuthDomain {
    const fn domain_bytes(self) -> &'static [u8] {
        match self {
            Self::ReadFileStream => b"rustfs-http-read-stream-auth-v1\0",
            Self::WalkDir => b"rustfs-http-walk-dir-auth-v1\0",
        }
    }
}

/// Wire version of framed internode HTTP stream response authentication.
///
/// - `V1` (`framed-v1`): EOF frame binds `SHA256(payload_0 || payload_1 || ...)`.
/// - `V2` (`framed-v2`): Each data frame is already authenticated by per-frame HMAC-SHA256;
///   EOF frame binds `SHA256(MAC_0 || MAC_1 || ...)` under a distinct `eof-v2\0` domain,
///   eliminating the redundant second full-payload SHA-256 pass on both sender and receiver
///   while retaining identical 256-bit anti-truncation, anti-reorder, and anti-tamper security.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamAuthVersion {
    V1,
    V2,
}

/// Precomputed per-stream HMAC-SHA256 states for framed internode HTTP response streams.
///
/// Cloning the prefix HMAC state avoids re-parsing the request URL, resolving the shared
/// secret, re-keying HMAC-SHA256, and re-hashing the constant stream prefix on every
/// frame while producing bit-for-bit identical tags to the stateless helpers.
///
/// The states are copied when the template is built, so a stream signs and verifies with the
/// same secrets for its whole lifetime.
#[derive(Clone)]
pub struct StreamAuthMacTemplate {
    data_prefix: HmacSha256,
    eof_prefix: HmacSha256,
    eof_v2_prefix: HmacSha256,
    /// The same states for each accept-only secret: also accepted for the frames this side
    /// reads, never used for the frames it writes.
    accept_only: Vec<StreamAuthMacTemplate>,
}

impl StreamAuthMacTemplate {
    pub fn new(domain: StreamResponseAuthDomain, url: &str, method: &Method, nonce: Uuid) -> std::io::Result<Self> {
        if nonce.is_nil() {
            return Err(std::io::Error::other("Invalid stream response auth nonce"));
        }
        let path_and_query = canonical_path_and_query(url)?;
        let templates = accepted_rpc_hmac_templates()?;
        let for_secret = |templates: &SharedRpcHmacTemplates| Self::for_secret(templates, domain, &path_and_query, method, nonce);
        Ok(Self {
            accept_only: templates.accept_only.iter().map(for_secret).collect(),
            ..for_secret(&templates.signing)
        })
    }

    fn for_secret(
        templates: &SharedRpcHmacTemplates,
        domain: StreamResponseAuthDomain,
        path_and_query: &str,
        method: &Method,
        nonce: Uuid,
    ) -> Self {
        let mut base = templates.base.clone();
        base.update(domain.domain_bytes());

        let mut data_prefix = base.clone();
        data_prefix.update(b"data\0");
        data_prefix.update(path_and_query.as_bytes());
        data_prefix.update(b"|");
        data_prefix.update(method.as_str().as_bytes());
        data_prefix.update(b"|");
        data_prefix.update(nonce.as_bytes());
        data_prefix.update(b"|");

        let mut eof_prefix = base.clone();
        eof_prefix.update(b"eof\0");
        eof_prefix.update(path_and_query.as_bytes());
        eof_prefix.update(b"|");
        eof_prefix.update(method.as_str().as_bytes());
        eof_prefix.update(b"|");
        eof_prefix.update(nonce.as_bytes());
        eof_prefix.update(b"|");

        let mut eof_v2_prefix = base;
        eof_v2_prefix.update(b"eof-v2\0");
        eof_v2_prefix.update(path_and_query.as_bytes());
        eof_v2_prefix.update(b"|");
        eof_v2_prefix.update(method.as_str().as_bytes());
        eof_v2_prefix.update(b"|");
        eof_v2_prefix.update(nonce.as_bytes());
        eof_v2_prefix.update(b"|");

        Self {
            data_prefix,
            eof_prefix,
            eof_v2_prefix,
            accept_only: Vec::new(),
        }
    }

    fn data_frame_mac(&self, seq: u64, payload: &[u8]) -> std::io::Result<HmacSha256> {
        if payload.is_empty() || payload.len() > STREAM_RESPONSE_FRAME_MAX_PAYLOAD {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "stream response auth frame payload size is out of bounds",
            ));
        }
        let payload_len = u32::try_from(payload.len())
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "stream response frame length overflow"))?;
        let mut mac = self.data_prefix.clone();
        mac.update(&seq.to_be_bytes());
        mac.update(&payload_len.to_be_bytes());
        mac.update(payload);
        Ok(mac)
    }

    pub fn encode_data_header(&self, seq: u64, payload: &[u8]) -> std::io::Result<[u8; STREAM_RESPONSE_DATA_HEADER_LEN]> {
        let payload_len = u32::try_from(payload.len())
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "stream response frame length overflow"))?;
        let mac = self.data_frame_mac(seq, payload)?.finalize().into_bytes();
        let mut header = [0u8; STREAM_RESPONSE_DATA_HEADER_LEN];
        header[..8].copy_from_slice(STREAM_RESPONSE_FRAME_MAGIC);
        header[8] = STREAM_RESPONSE_FRAME_KIND_DATA;
        header[9..17].copy_from_slice(&seq.to_be_bytes());
        header[17..21].copy_from_slice(&payload_len.to_be_bytes());
        header[21..53].copy_from_slice(&mac);
        Ok(header)
    }

    /// Verify a data frame whose `payload_len` payload bytes `update_payload` feeds to the MAC.
    ///
    /// The frame is accepted when its MAC matches under the signing secret or under an
    /// accept-only secret. `update_payload` runs once for every secret that is tried, so it
    /// must feed the same bytes each time.
    pub(crate) fn verify_data_frame_payload(
        &self,
        expected_seq: u64,
        header: &[u8; STREAM_RESPONSE_DATA_HEADER_LEN],
        payload_len: usize,
        update_payload: impl Fn(&mut HmacSha256),
    ) -> std::io::Result<()> {
        if &header[..8] != STREAM_RESPONSE_FRAME_MAGIC || header[8] != STREAM_RESPONSE_FRAME_KIND_DATA {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid authenticated internode stream data frame header",
            ));
        }
        let seq = u64::from_be_bytes(
            header[9..17]
                .try_into()
                .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stream frame sequence"))?,
        );
        if seq != expected_seq {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "authenticated internode stream frame sequence mismatch",
            ));
        }
        let declared_len = u32::from_be_bytes(
            header[17..21]
                .try_into()
                .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stream frame length"))?,
        ) as usize;
        if declared_len == 0 || declared_len > STREAM_RESPONSE_FRAME_MAX_PAYLOAD {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "authenticated internode stream frame payload size is out of bounds",
            ));
        }
        if declared_len != payload_len {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "authenticated internode stream frame length mismatch",
            ));
        }
        let accepted = std::iter::once(self).chain(&self.accept_only).any(|template| {
            let mut mac = template.data_prefix.clone();
            mac.update(&expected_seq.to_be_bytes());
            mac.update(&header[17..21]);
            update_payload(&mut mac);
            mac.verify_slice(&header[21..53]).is_ok()
        });
        if !accepted {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "invalid authenticated internode stream data frame MAC",
            ));
        }
        Ok(())
    }

    pub fn verify_data_frame(
        &self,
        expected_seq: u64,
        header: &[u8; STREAM_RESPONSE_DATA_HEADER_LEN],
        payload: &[u8],
    ) -> std::io::Result<()> {
        self.verify_data_frame_payload(expected_seq, header, payload.len(), |mac| mac.update(payload))
    }

    pub fn encode_eof_frame(&self, seq: u64, total_bytes: u64, running_sha256: &[u8; 32]) -> [u8; STREAM_RESPONSE_EOF_FRAME_LEN] {
        self.encode_eof_frame_for_version(StreamAuthVersion::V1, seq, total_bytes, running_sha256)
    }

    pub fn encode_eof_frame_for_version(
        &self,
        version: StreamAuthVersion,
        seq: u64,
        total_bytes: u64,
        running_sha256: &[u8; 32],
    ) -> [u8; STREAM_RESPONSE_EOF_FRAME_LEN] {
        let mut mac = match version {
            StreamAuthVersion::V1 => self.eof_prefix.clone(),
            StreamAuthVersion::V2 => self.eof_v2_prefix.clone(),
        };
        mac.update(&seq.to_be_bytes());
        mac.update(&total_bytes.to_be_bytes());
        mac.update(running_sha256);
        let mac = mac.finalize().into_bytes();
        let mut frame = [0u8; STREAM_RESPONSE_EOF_FRAME_LEN];
        frame[..8].copy_from_slice(STREAM_RESPONSE_FRAME_MAGIC);
        frame[8] = STREAM_RESPONSE_FRAME_KIND_EOF;
        frame[9..17].copy_from_slice(&seq.to_be_bytes());
        frame[17..25].copy_from_slice(&total_bytes.to_be_bytes());
        frame[25..57].copy_from_slice(running_sha256);
        frame[57..89].copy_from_slice(&mac);
        frame
    }

    pub fn verify_eof_frame(
        &self,
        expected_seq: u64,
        expected_total_bytes: u64,
        expected_sha256: &[u8; 32],
        frame: &[u8; STREAM_RESPONSE_EOF_FRAME_LEN],
    ) -> std::io::Result<()> {
        self.verify_eof_frame_for_version(StreamAuthVersion::V1, expected_seq, expected_total_bytes, expected_sha256, frame)
    }

    pub fn verify_eof_frame_for_version(
        &self,
        version: StreamAuthVersion,
        expected_seq: u64,
        expected_total_bytes: u64,
        expected_sha256: &[u8; 32],
        frame: &[u8; STREAM_RESPONSE_EOF_FRAME_LEN],
    ) -> std::io::Result<()> {
        if &frame[..8] != STREAM_RESPONSE_FRAME_MAGIC || frame[8] != STREAM_RESPONSE_FRAME_KIND_EOF {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid authenticated internode stream EOF frame header",
            ));
        }
        let seq = u64::from_be_bytes(
            frame[9..17]
                .try_into()
                .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stream EOF sequence"))?,
        );
        let total_bytes = u64::from_be_bytes(
            frame[17..25]
                .try_into()
                .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stream EOF byte count"))?,
        );
        if seq != expected_seq || total_bytes != expected_total_bytes || &frame[25..57] != expected_sha256 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "authenticated internode stream EOF summary mismatch",
            ));
        }
        let accepted = std::iter::once(self).chain(&self.accept_only).any(|template| {
            let mut mac = match version {
                StreamAuthVersion::V1 => template.eof_prefix.clone(),
                StreamAuthVersion::V2 => template.eof_v2_prefix.clone(),
            };
            mac.update(&expected_seq.to_be_bytes());
            mac.update(&expected_total_bytes.to_be_bytes());
            mac.update(expected_sha256);
            mac.verify_slice(&frame[57..89]).is_ok()
        });
        if !accepted {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "invalid authenticated internode stream EOF frame MAC",
            ));
        }
        Ok(())
    }
}

/// An explicit framed-v2 query from 1.1.0 uses GMAC. A framed-v1 query
/// with an accept header negotiates the HMAC stream, even if the response
/// carries the same version string. The two wire layouts are distinct.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamResponseAuthVersion {
    Hmac(StreamAuthVersion),
    QueryV2,
}

impl StreamResponseAuthVersion {
    #[must_use]
    pub const fn header_value(self) -> &'static str {
        match self {
            Self::Hmac(StreamAuthVersion::V1) => STREAM_RESPONSE_AUTH_V1,
            Self::Hmac(StreamAuthVersion::V2) | Self::QueryV2 => STREAM_RESPONSE_AUTH_V2,
        }
    }

    #[must_use]
    pub const fn magic(self) -> &'static [u8; 8] {
        match self {
            Self::Hmac(_) => STREAM_RESPONSE_FRAME_MAGIC,
            Self::QueryV2 => STREAM_RESPONSE_FRAME_MAGIC_V2,
        }
    }

    #[must_use]
    pub const fn data_header_len(self) -> usize {
        match self {
            Self::Hmac(_) => STREAM_RESPONSE_DATA_HEADER_LEN,
            Self::QueryV2 => STREAM_RESPONSE_V2_DATA_HEADER_LEN,
        }
    }

    #[must_use]
    pub const fn eof_frame_len(self) -> usize {
        match self {
            Self::Hmac(_) => STREAM_RESPONSE_EOF_FRAME_LEN,
            Self::QueryV2 => STREAM_RESPONSE_V2_EOF_FRAME_LEN,
        }
    }
}

fn derive_stream_v2_key(domain: StreamResponseAuthDomain, url: &str, method: &Method, nonce: Uuid) -> std::io::Result<[u8; 32]> {
    if nonce.is_nil() {
        return Err(std::io::Error::other("Invalid stream response auth nonce"));
    }
    let path_and_query = canonical_path_and_query(url)?;
    let mut kdf = shared_rpc_hmac_templates()?.base.clone();
    kdf.update(domain.domain_bytes());
    kdf.update(b"stream-key-v2\0");
    kdf.update(path_and_query.as_bytes());
    kdf.update(b"|");
    kdf.update(method.as_str().as_bytes());
    kdf.update(b"|");
    kdf.update(nonce.as_bytes());
    Ok(kdf.finalize().into_bytes().into())
}

fn stream_v2_eof_mac(
    stream_key: &[u8; 32],
    domain: StreamResponseAuthDomain,
    seq: u64,
    total_bytes: u64,
    tag_chain: &[u8; 32],
) -> std::io::Result<HmacSha256> {
    let mut mac =
        <HmacSha256 as KeyInit>::new_from_slice(stream_key).map_err(|_| std::io::Error::other("Invalid stream EOF HMAC key"))?;
    mac.update(domain.domain_bytes());
    mac.update(b"eof-v2\0");
    mac.update(&seq.to_be_bytes());
    mac.update(&total_bytes.to_be_bytes());
    mac.update(tag_chain);
    Ok(mac)
}

#[inline]
fn stream_v2_data_nonce(seq: u64) -> [u8; 12] {
    let mut nonce = [0u8; 12];
    nonce[3] = STREAM_RESPONSE_FRAME_KIND_DATA;
    nonce[4..12].copy_from_slice(&seq.to_be_bytes());
    nonce
}

/// Per-stream authenticated frame encoder supporting `framed-v1` (HMAC-SHA256) and `framed-v2` (AES-256-GMAC).
pub enum StreamResponseAuthSealer {
    Hmac {
        version: StreamAuthVersion,
        state: Box<StreamAuthMacTemplate>,
        payload_hasher: Sha256Hasher,
    },
    V2 {
        sealer: Aes256GmacSealer,
        stream_key: [u8; 32],
        domain: StreamResponseAuthDomain,
        tag_hasher: Sha256Hasher,
    },
}

impl StreamResponseAuthSealer {
    pub fn new(
        version: StreamResponseAuthVersion,
        domain: StreamResponseAuthDomain,
        url: &str,
        method: &Method,
        nonce: Uuid,
    ) -> std::io::Result<Self> {
        match version {
            StreamResponseAuthVersion::Hmac(version) => Ok(Self::Hmac {
                version,
                state: Box::new(StreamAuthMacTemplate::new(domain, url, method, nonce)?),
                payload_hasher: Sha256Hasher::new(),
            }),
            StreamResponseAuthVersion::QueryV2 => {
                let stream_key = derive_stream_v2_key(domain, url, method, nonce)?;
                let sealer = Aes256GmacSealer::new(&stream_key).map_err(std::io::Error::other)?;
                Ok(Self::V2 {
                    sealer,
                    stream_key,
                    domain,
                    tag_hasher: Sha256Hasher::new(),
                })
            }
        }
    }

    pub fn encode_data_header(
        &mut self,
        seq: u64,
        payload: &[u8],
    ) -> std::io::Result<([u8; STREAM_RESPONSE_DATA_HEADER_LEN], usize)> {
        if payload.is_empty() || payload.len() > STREAM_RESPONSE_FRAME_MAX_PAYLOAD {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "stream response auth frame payload size is out of bounds",
            ));
        }
        let payload_len = u32::try_from(payload.len())
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "stream response frame length overflow"))?;
        match self {
            Self::Hmac {
                version,
                state,
                payload_hasher,
            } => {
                let header = state.encode_data_header(seq, payload)?;
                match version {
                    StreamAuthVersion::V1 => payload_hasher.update(payload),
                    StreamAuthVersion::V2 => payload_hasher.update(&header[21..53]),
                }
                Ok((header, STREAM_RESPONSE_DATA_HEADER_LEN))
            }
            Self::V2 { sealer, tag_hasher, .. } => {
                let tag = sealer
                    .tag(stream_v2_data_nonce(seq), payload)
                    .map_err(std::io::Error::other)?;
                tag_hasher.update(&tag);
                let mut header = [0u8; STREAM_RESPONSE_DATA_HEADER_LEN];
                header[..8].copy_from_slice(STREAM_RESPONSE_FRAME_MAGIC_V2);
                header[8] = STREAM_RESPONSE_FRAME_KIND_DATA;
                header[9..17].copy_from_slice(&seq.to_be_bytes());
                header[17..21].copy_from_slice(&payload_len.to_be_bytes());
                header[21..37].copy_from_slice(&tag);
                Ok((header, STREAM_RESPONSE_V2_DATA_HEADER_LEN))
            }
        }
    }

    pub fn encode_eof_frame(&self, seq: u64, total_bytes: u64) -> std::io::Result<[u8; STREAM_RESPONSE_EOF_FRAME_LEN]> {
        match self {
            Self::Hmac {
                version,
                state,
                payload_hasher,
            } => {
                let digest = payload_hasher.clone().finalize();
                Ok(state.encode_eof_frame_for_version(*version, seq, total_bytes, &digest))
            }
            Self::V2 {
                stream_key,
                domain,
                tag_hasher,
                ..
            } => {
                let tag_chain = tag_hasher.clone().finalize();
                let mac = stream_v2_eof_mac(stream_key, *domain, seq, total_bytes, &tag_chain)?;
                let tag = mac.finalize().into_bytes();
                let mut frame = [0u8; STREAM_RESPONSE_V2_EOF_FRAME_LEN];
                frame[..8].copy_from_slice(STREAM_RESPONSE_FRAME_MAGIC_V2);
                frame[8] = STREAM_RESPONSE_FRAME_KIND_EOF;
                frame[9..17].copy_from_slice(&seq.to_be_bytes());
                frame[17..25].copy_from_slice(&total_bytes.to_be_bytes());
                frame[25..57].copy_from_slice(&tag_chain);
                frame[57..89].copy_from_slice(&tag);
                Ok(frame)
            }
        }
    }
}

#[cfg(test)]
/// Per-stream authenticated frame verifier supporting `framed-v1` (HMAC-SHA256) and `framed-v2` (AES-256-GMAC).
pub enum StreamResponseAuthVerifier {
    Hmac {
        version: StreamAuthVersion,
        state: Box<StreamAuthMacTemplate>,
        payload_hasher: Sha256Hasher,
    },
    V2 {
        opener: Aes256GmacOpener,
        stream_key: [u8; 32],
        domain: StreamResponseAuthDomain,
        tag_hasher: Sha256Hasher,
    },
}

#[cfg(test)]
impl StreamResponseAuthVerifier {
    pub fn new(
        version: StreamResponseAuthVersion,
        domain: StreamResponseAuthDomain,
        url: &str,
        method: &Method,
        nonce: Uuid,
    ) -> std::io::Result<Self> {
        match version {
            StreamResponseAuthVersion::Hmac(version) => Ok(Self::Hmac {
                version,
                state: Box::new(StreamAuthMacTemplate::new(domain, url, method, nonce)?),
                payload_hasher: Sha256Hasher::new(),
            }),
            StreamResponseAuthVersion::QueryV2 => {
                let stream_key = derive_stream_v2_key(domain, url, method, nonce)?;
                let opener = Aes256GmacOpener::new(&stream_key).map_err(std::io::Error::other)?;
                Ok(Self::V2 {
                    opener,
                    stream_key,
                    domain,
                    tag_hasher: Sha256Hasher::new(),
                })
            }
        }
    }

    pub fn verify_data_frame(&mut self, expected_seq: u64, header: &[u8], payload: &[u8]) -> std::io::Result<()> {
        match self {
            Self::Hmac {
                version,
                state,
                payload_hasher,
            } => {
                let hdr: [u8; STREAM_RESPONSE_DATA_HEADER_LEN] = header
                    .try_into()
                    .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stream header"))?;
                state.verify_data_frame(expected_seq, &hdr, payload)?;
                match version {
                    StreamAuthVersion::V1 => payload_hasher.update(payload),
                    StreamAuthVersion::V2 => payload_hasher.update(&hdr[21..53]),
                }
                Ok(())
            }
            Self::V2 { opener, tag_hasher, .. } => {
                if header.len() != STREAM_RESPONSE_V2_DATA_HEADER_LEN
                    || &header[..8] != STREAM_RESPONSE_FRAME_MAGIC_V2
                    || header[8] != STREAM_RESPONSE_FRAME_KIND_DATA
                {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "invalid authenticated internode stream data frame header",
                    ));
                }
                let seq = u64::from_be_bytes(
                    header[9..17]
                        .try_into()
                        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stream frame sequence"))?,
                );
                if seq != expected_seq {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "authenticated internode stream frame sequence mismatch",
                    ));
                }
                let declared_len = u32::from_be_bytes(
                    header[17..21]
                        .try_into()
                        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stream frame length"))?,
                ) as usize;
                if declared_len == 0 || declared_len != payload.len() || declared_len > STREAM_RESPONSE_FRAME_MAX_PAYLOAD {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "authenticated internode stream frame length mismatch",
                    ));
                }
                let tag: [u8; 16] = header[21..37]
                    .try_into()
                    .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stream frame GMAC tag"))?;
                opener
                    .verify(stream_v2_data_nonce(expected_seq), payload, &tag)
                    .map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            "invalid authenticated internode stream data frame MAC",
                        )
                    })?;
                tag_hasher.update(&tag);
                Ok(())
            }
        }
    }

    pub fn verify_eof_frame(
        &self,
        expected_seq: u64,
        expected_total_bytes: u64,
        frame: &[u8; STREAM_RESPONSE_EOF_FRAME_LEN],
    ) -> std::io::Result<()> {
        match self {
            Self::Hmac {
                version,
                state,
                payload_hasher,
            } => {
                let digest = payload_hasher.clone().finalize();
                state.verify_eof_frame_for_version(*version, expected_seq, expected_total_bytes, &digest, frame)
            }
            Self::V2 {
                stream_key,
                domain,
                tag_hasher,
                ..
            } => {
                if &frame[..8] != STREAM_RESPONSE_FRAME_MAGIC_V2 || frame[8] != STREAM_RESPONSE_FRAME_KIND_EOF {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "invalid authenticated internode stream EOF frame header",
                    ));
                }
                let seq = u64::from_be_bytes(
                    frame[9..17]
                        .try_into()
                        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stream EOF sequence"))?,
                );
                let total_bytes = u64::from_be_bytes(
                    frame[17..25]
                        .try_into()
                        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stream EOF byte count"))?,
                );
                let expected_tag_chain = tag_hasher.clone().finalize();
                if seq != expected_seq || total_bytes != expected_total_bytes || frame[25..57] != expected_tag_chain {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "authenticated internode stream EOF summary mismatch",
                    ));
                }
                let mac = stream_v2_eof_mac(stream_key, *domain, expected_seq, expected_total_bytes, &expected_tag_chain)?;
                mac.verify_slice(&frame[57..89]).map_err(|_| {
                    std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "invalid authenticated internode stream EOF frame MAC",
                    )
                })
            }
        }
    }
}

fn stream_auth_data_frame_mac(
    templates: &SharedRpcHmacTemplates,
    domain: StreamResponseAuthDomain,
    url: &str,
    method: &Method,
    nonce: Uuid,
    seq: u64,
    payload: &[u8],
) -> std::io::Result<HmacSha256> {
    if nonce.is_nil() {
        return Err(std::io::Error::other("Invalid stream response auth nonce"));
    }
    if payload.is_empty() || payload.len() > STREAM_RESPONSE_FRAME_MAX_PAYLOAD {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "stream response auth frame payload size is out of bounds",
        ));
    }
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "stream response frame length overflow"))?;
    let path_and_query = canonical_path_and_query(url)?;
    let mut mac = templates.base.clone();
    mac.update(domain.domain_bytes());
    mac.update(b"data\0");
    mac.update(path_and_query.as_bytes());
    mac.update(b"|");
    mac.update(method.as_str().as_bytes());
    mac.update(b"|");
    mac.update(nonce.as_bytes());
    mac.update(b"|");
    mac.update(&seq.to_be_bytes());
    mac.update(&payload_len.to_be_bytes());
    mac.update(payload);
    Ok(mac)
}

pub fn encode_stream_auth_data_frame(
    domain: StreamResponseAuthDomain,
    url: &str,
    method: &Method,
    nonce: Uuid,
    seq: u64,
    payload: &[u8],
) -> std::io::Result<Vec<u8>> {
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "stream response frame length overflow"))?;
    let mac = stream_auth_data_frame_mac(shared_rpc_hmac_templates()?, domain, url, method, nonce, seq, payload)?
        .finalize()
        .into_bytes();
    let mut frame = Vec::with_capacity(STREAM_RESPONSE_DATA_HEADER_LEN + payload.len());
    frame.extend_from_slice(STREAM_RESPONSE_FRAME_MAGIC);
    frame.push(STREAM_RESPONSE_FRAME_KIND_DATA);
    frame.extend_from_slice(&seq.to_be_bytes());
    frame.extend_from_slice(&payload_len.to_be_bytes());
    frame.extend_from_slice(&mac);
    frame.extend_from_slice(payload);
    Ok(frame)
}

pub fn verify_stream_auth_data_frame(
    domain: StreamResponseAuthDomain,
    url: &str,
    method: &Method,
    nonce: Uuid,
    expected_seq: u64,
    header: &[u8; STREAM_RESPONSE_DATA_HEADER_LEN],
    payload: &[u8],
) -> std::io::Result<()> {
    if &header[..8] != STREAM_RESPONSE_FRAME_MAGIC || header[8] != STREAM_RESPONSE_FRAME_KIND_DATA {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid authenticated internode stream data frame header",
        ));
    }
    let seq = u64::from_be_bytes(
        header[9..17]
            .try_into()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stream frame sequence"))?,
    );
    if seq != expected_seq {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "authenticated internode stream frame sequence mismatch",
        ));
    }
    let declared_len = u32::from_be_bytes(
        header[17..21]
            .try_into()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stream frame length"))?,
    ) as usize;
    if declared_len == 0 || declared_len != payload.len() || declared_len > STREAM_RESPONSE_FRAME_MAX_PAYLOAD {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "authenticated internode stream frame length mismatch",
        ));
    }
    accepted_rpc_hmac_templates()?.verify(|templates| {
        stream_auth_data_frame_mac(templates, domain, url, method, nonce, expected_seq, payload)?
            .verify_slice(&header[21..53])
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "invalid authenticated internode stream data frame MAC",
                )
            })
    })
}

#[allow(clippy::too_many_arguments)]
fn stream_auth_eof_frame_mac(
    templates: &SharedRpcHmacTemplates,
    domain: StreamResponseAuthDomain,
    url: &str,
    method: &Method,
    nonce: Uuid,
    seq: u64,
    total_bytes: u64,
    running_sha256: &[u8; 32],
) -> std::io::Result<HmacSha256> {
    if nonce.is_nil() {
        return Err(std::io::Error::other("Invalid stream response auth nonce"));
    }
    let path_and_query = canonical_path_and_query(url)?;
    let mut mac = templates.base.clone();
    mac.update(domain.domain_bytes());
    mac.update(b"eof\0");
    mac.update(path_and_query.as_bytes());
    mac.update(b"|");
    mac.update(method.as_str().as_bytes());
    mac.update(b"|");
    mac.update(nonce.as_bytes());
    mac.update(b"|");
    mac.update(&seq.to_be_bytes());
    mac.update(&total_bytes.to_be_bytes());
    mac.update(running_sha256);
    Ok(mac)
}

pub fn encode_stream_auth_eof_frame(
    domain: StreamResponseAuthDomain,
    url: &str,
    method: &Method,
    nonce: Uuid,
    seq: u64,
    total_bytes: u64,
    running_sha256: &[u8; 32],
) -> std::io::Result<[u8; STREAM_RESPONSE_EOF_FRAME_LEN]> {
    let mac =
        stream_auth_eof_frame_mac(shared_rpc_hmac_templates()?, domain, url, method, nonce, seq, total_bytes, running_sha256)?
            .finalize()
            .into_bytes();
    let mut frame = [0u8; STREAM_RESPONSE_EOF_FRAME_LEN];
    frame[..8].copy_from_slice(STREAM_RESPONSE_FRAME_MAGIC);
    frame[8] = STREAM_RESPONSE_FRAME_KIND_EOF;
    frame[9..17].copy_from_slice(&seq.to_be_bytes());
    frame[17..25].copy_from_slice(&total_bytes.to_be_bytes());
    frame[25..57].copy_from_slice(running_sha256);
    frame[57..89].copy_from_slice(&mac);
    Ok(frame)
}

#[allow(clippy::too_many_arguments)]
pub fn verify_stream_auth_eof_frame(
    domain: StreamResponseAuthDomain,
    url: &str,
    method: &Method,
    nonce: Uuid,
    expected_seq: u64,
    expected_total_bytes: u64,
    expected_sha256: &[u8; 32],
    frame: &[u8; STREAM_RESPONSE_EOF_FRAME_LEN],
) -> std::io::Result<()> {
    if &frame[..8] != STREAM_RESPONSE_FRAME_MAGIC || frame[8] != STREAM_RESPONSE_FRAME_KIND_EOF {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid authenticated internode stream EOF frame header",
        ));
    }
    let seq = u64::from_be_bytes(
        frame[9..17]
            .try_into()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stream EOF sequence"))?,
    );
    let total_bytes = u64::from_be_bytes(
        frame[17..25]
            .try_into()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stream EOF byte count"))?,
    );
    if seq != expected_seq || total_bytes != expected_total_bytes || &frame[25..57] != expected_sha256 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "authenticated internode stream EOF summary mismatch",
        ));
    }
    accepted_rpc_hmac_templates()?.verify(|templates| {
        stream_auth_eof_frame_mac(templates, domain, url, method, nonce, expected_seq, expected_total_bytes, expected_sha256)?
            .verify_slice(&frame[57..89])
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "invalid authenticated internode stream EOF frame MAC",
                )
            })
    })
}

fn update_put_file_capability_mac(mac: &mut HmacSha256, challenge: Uuid, server_epoch: Uuid, version: u16) {
    mac.update(challenge.as_bytes());
    mac.update(server_epoch.as_bytes());
    mac.update(&version.to_be_bytes());
}

fn validate_put_file_capability_scope(challenge: Uuid, server_epoch: Uuid, version: u16) -> std::io::Result<()> {
    if challenge.is_nil() || server_epoch.is_nil() || version != PUT_FILE_CAPABILITY_VERSION {
        return Err(std::io::Error::other("Invalid put_file capability scope"));
    }
    Ok(())
}

fn put_file_capability_mac(templates: &SharedRpcHmacTemplates, challenge: Uuid, server_epoch: Uuid, version: u16) -> HmacSha256 {
    let mut mac = templates.put_file_cap.clone();
    update_put_file_capability_mac(&mut mac, challenge, server_epoch, version);
    mac
}

pub fn sign_put_file_capability(challenge: Uuid, server_epoch: Uuid, version: u16) -> std::io::Result<Vec<u8>> {
    validate_put_file_capability_scope(challenge, server_epoch, version)?;
    Ok(put_file_capability_mac(shared_rpc_hmac_templates()?, challenge, server_epoch, version)
        .finalize()
        .into_bytes()
        .to_vec())
}

pub fn verify_put_file_capability(challenge: Uuid, server_epoch: Uuid, version: u16, proof: &[u8]) -> std::io::Result<()> {
    validate_put_file_capability_scope(challenge, server_epoch, version)?;
    accepted_rpc_hmac_templates()?.verify(|templates| {
        put_file_capability_mac(templates, challenge, server_epoch, version)
            .verify_slice(proof)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::PermissionDenied, "Invalid put_file capability proof"))
    })
}

fn update_ns_scanner_capability_mac(
    mac: &mut HmacSha256,
    challenge: Uuid,
    server_epoch: Uuid,
    supports_tier_registry_generation: bool,
    supports_checkpoint_coverage: bool,
    supports_durable_progress: bool,
    supports_complete_observation: bool,
) {
    mac.update(NS_SCANNER_CAPABILITY_AUTH_DOMAIN);
    mac.update(&NS_SCANNER_PROTOCOL_VERSION.to_be_bytes());
    mac.update(challenge.as_bytes());
    mac.update(server_epoch.as_bytes());
    if supports_tier_registry_generation {
        // The optional response capability is part of the authenticated
        // scope. A proxy cannot turn an old/unsupported peer into a worker
        // that receives generation-fenced scanner work.
        mac.update(NS_SCANNER_TIER_REGISTRY_GENERATION_AUTH_DOMAIN);
    }
    if supports_checkpoint_coverage {
        mac.update(NS_SCANNER_CHECKPOINT_COVERAGE_AUTH_DOMAIN);
    }
    if supports_durable_progress {
        mac.update(NS_SCANNER_DURABLE_PROGRESS_AUTH_DOMAIN);
    }
    if supports_complete_observation {
        mac.update(NS_SCANNER_COMPLETE_OBSERVATION_AUTH_DOMAIN);
    }
}

fn ns_scanner_capability_mac_from_base(
    base: &HmacSha256,
    challenge: Uuid,
    server_epoch: Uuid,
    supports_tier_registry_generation: bool,
    supports_checkpoint_coverage: bool,
    supports_durable_progress: bool,
    supports_complete_observation: bool,
) -> std::io::Result<HmacSha256> {
    if challenge.is_nil() || server_epoch.is_nil() {
        return Err(std::io::Error::other("Invalid namespace scanner capability scope"));
    }
    let mut mac = base.clone();
    update_ns_scanner_capability_mac(
        &mut mac,
        challenge,
        server_epoch,
        supports_tier_registry_generation,
        supports_checkpoint_coverage,
        supports_durable_progress,
        supports_complete_observation,
    );
    Ok(mac)
}

#[cfg(test)]
fn generate_ns_scanner_capability_proof_with_observation(
    secret: &str,
    challenge: Uuid,
    server_epoch: Uuid,
    supports_tier_registry_generation: bool,
    supports_checkpoint_coverage: bool,
    supports_durable_progress: bool,
    supports_complete_observation: bool,
) -> std::io::Result<Vec<u8>> {
    let base =
        <HmacSha256 as KeyInit>::new_from_slice(secret.as_bytes()).map_err(|_| std::io::Error::other("Invalid RPC HMAC key"))?;
    let mac = ns_scanner_capability_mac_from_base(
        &base,
        challenge,
        server_epoch,
        supports_tier_registry_generation,
        supports_checkpoint_coverage,
        supports_durable_progress,
        supports_complete_observation,
    )?;
    Ok(mac.finalize().into_bytes().to_vec())
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn verify_ns_scanner_capability_proof_with_observation(
    secret: &str,
    challenge: Uuid,
    server_epoch: Uuid,
    proof: &[u8],
    supports_tier_registry_generation: bool,
    supports_checkpoint_coverage: bool,
    supports_durable_progress: bool,
    supports_complete_observation: bool,
) -> std::io::Result<()> {
    let base =
        <HmacSha256 as KeyInit>::new_from_slice(secret.as_bytes()).map_err(|_| std::io::Error::other("Invalid RPC HMAC key"))?;
    ns_scanner_capability_mac_from_base(
        &base,
        challenge,
        server_epoch,
        supports_tier_registry_generation,
        supports_checkpoint_coverage,
        supports_durable_progress,
        supports_complete_observation,
    )?
    .verify_slice(proof)
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::PermissionDenied, "Invalid namespace scanner capability proof"))
}

#[cfg(test)]
fn generate_ns_scanner_capability_proof(
    secret: &str,
    challenge: Uuid,
    server_epoch: Uuid,
    tier: bool,
    checkpoint: bool,
    progress: bool,
) -> std::io::Result<Vec<u8>> {
    generate_ns_scanner_capability_proof_with_observation(secret, challenge, server_epoch, tier, checkpoint, progress, false)
}

#[cfg(test)]
fn verify_ns_scanner_capability_proof(
    secret: &str,
    challenge: Uuid,
    server_epoch: Uuid,
    proof: &[u8],
    tier: bool,
    checkpoint: bool,
    progress: bool,
) -> std::io::Result<()> {
    verify_ns_scanner_capability_proof_with_observation(secret, challenge, server_epoch, proof, tier, checkpoint, progress, false)
}

pub fn sign_ns_scanner_capability(challenge: Uuid, server_epoch: Uuid) -> std::io::Result<Vec<u8>> {
    sign_ns_scanner_capability_with_tier_registry_generation(challenge, server_epoch, false)
}

pub fn verify_ns_scanner_capability(challenge: Uuid, server_epoch: Uuid, proof: &[u8]) -> std::io::Result<()> {
    verify_ns_scanner_capability_with_tier_registry_generation(challenge, server_epoch, proof, false)
}

pub fn sign_ns_scanner_capability_with_tier_registry_generation(
    challenge: Uuid,
    server_epoch: Uuid,
    supports_tier_registry_generation: bool,
) -> std::io::Result<Vec<u8>> {
    sign_ns_scanner_capability_with_checkpoint_coverage(challenge, server_epoch, supports_tier_registry_generation, false)
}

pub fn sign_ns_scanner_capability_with_checkpoint_coverage(
    challenge: Uuid,
    server_epoch: Uuid,
    supports_tier_registry_generation: bool,
    supports_checkpoint_coverage: bool,
) -> std::io::Result<Vec<u8>> {
    sign_ns_scanner_capability_with_durable_progress(
        challenge,
        server_epoch,
        supports_tier_registry_generation,
        supports_checkpoint_coverage,
        false,
    )
}

pub fn sign_ns_scanner_capability_with_durable_progress(
    challenge: Uuid,
    server_epoch: Uuid,
    supports_tier_registry_generation: bool,
    supports_checkpoint_coverage: bool,
    supports_durable_progress: bool,
) -> std::io::Result<Vec<u8>> {
    sign_ns_scanner_capability_with_usage_capabilities(
        challenge,
        server_epoch,
        supports_tier_registry_generation,
        supports_checkpoint_coverage,
        supports_durable_progress,
        false,
    )
}

pub fn verify_ns_scanner_capability_with_tier_registry_generation(
    challenge: Uuid,
    server_epoch: Uuid,
    proof: &[u8],
    supports_tier_registry_generation: bool,
) -> std::io::Result<()> {
    verify_ns_scanner_capability_with_checkpoint_coverage(
        challenge,
        server_epoch,
        proof,
        supports_tier_registry_generation,
        false,
    )
}

pub fn verify_ns_scanner_capability_with_checkpoint_coverage(
    challenge: Uuid,
    server_epoch: Uuid,
    proof: &[u8],
    supports_tier_registry_generation: bool,
    supports_checkpoint_coverage: bool,
) -> std::io::Result<()> {
    verify_ns_scanner_capability_with_durable_progress(
        challenge,
        server_epoch,
        proof,
        supports_tier_registry_generation,
        supports_checkpoint_coverage,
        false,
    )
}

pub fn verify_ns_scanner_capability_with_durable_progress(
    challenge: Uuid,
    server_epoch: Uuid,
    proof: &[u8],
    supports_tier_registry_generation: bool,
    supports_checkpoint_coverage: bool,
    supports_durable_progress: bool,
) -> std::io::Result<()> {
    verify_ns_scanner_capability_with_usage_capabilities(
        challenge,
        server_epoch,
        proof,
        supports_tier_registry_generation,
        supports_checkpoint_coverage,
        supports_durable_progress,
        false,
    )
}

pub fn sign_ns_scanner_capability_with_usage_capabilities(
    challenge: Uuid,
    server_epoch: Uuid,
    tier: bool,
    checkpoint: bool,
    progress: bool,
    observation: bool,
) -> std::io::Result<Vec<u8>> {
    Ok(ns_scanner_capability_mac_from_base(
        &shared_rpc_hmac_templates()?.base,
        challenge,
        server_epoch,
        tier,
        checkpoint,
        progress,
        observation,
    )?
    .finalize()
    .into_bytes()
    .to_vec())
}
const NS_SCANNER_USAGE_WATCH_CAPABILITY_DOMAIN: &[u8] = b"rustfs-ns-scanner-usage-watch-capability-v1\0";
const NS_SCANNER_TIER_REGISTRY_PREFLIGHT_CAPABILITY_DOMAIN: &[u8] = b"rustfs-ns-scanner-tier-registry-preflight-capability-v1\0";

fn validate_ns_scanner_extension_capability_scope(challenge: Uuid, server_epoch: Uuid) -> std::io::Result<()> {
    if challenge.is_nil() || server_epoch.is_nil() {
        return Err(std::io::Error::other("Invalid namespace scanner capability scope"));
    }
    Ok(())
}

fn ns_scanner_extension_capability_mac(
    templates: &SharedRpcHmacTemplates,
    domain: &[u8],
    challenge: Uuid,
    server_epoch: Uuid,
) -> HmacSha256 {
    let mut mac = templates.base.clone();
    mac.update(domain);
    mac.update(&NS_SCANNER_PROTOCOL_VERSION.to_be_bytes());
    mac.update(challenge.as_bytes());
    mac.update(server_epoch.as_bytes());
    mac
}

fn sign_ns_scanner_extension_capability(domain: &[u8], challenge: Uuid, server_epoch: Uuid) -> std::io::Result<Vec<u8>> {
    validate_ns_scanner_extension_capability_scope(challenge, server_epoch)?;
    Ok(
        ns_scanner_extension_capability_mac(shared_rpc_hmac_templates()?, domain, challenge, server_epoch)
            .finalize()
            .into_bytes()
            .to_vec(),
    )
}

fn verify_ns_scanner_extension_capability(
    domain: &[u8],
    challenge: Uuid,
    server_epoch: Uuid,
    proof: &[u8],
    invalid_proof_message: &'static str,
) -> std::io::Result<()> {
    validate_ns_scanner_extension_capability_scope(challenge, server_epoch)?;
    accepted_rpc_hmac_templates()?.verify(|templates| {
        ns_scanner_extension_capability_mac(templates, domain, challenge, server_epoch)
            .verify_slice(proof)
            .map_err(|_| std::io::Error::other(invalid_proof_message))
    })
}

/// Sign the independent worker capability to validate bucket watches before
/// reusing or durably publishing a complete scanner cache.
pub fn sign_ns_scanner_usage_watch_capability(challenge: Uuid, server_epoch: Uuid) -> std::io::Result<Vec<u8>> {
    sign_ns_scanner_extension_capability(NS_SCANNER_USAGE_WATCH_CAPABILITY_DOMAIN, challenge, server_epoch)
}

pub fn verify_ns_scanner_usage_watch_capability(challenge: Uuid, server_epoch: Uuid, proof: &[u8]) -> std::io::Result<()> {
    verify_ns_scanner_extension_capability(
        NS_SCANNER_USAGE_WATCH_CAPABILITY_DOMAIN,
        challenge,
        server_epoch,
        proof,
        "Invalid namespace scanner usage watch capability proof",
    )
}

/// Sign support for a generation check before a remote worker reads or persists a scanner cache.
pub fn sign_ns_scanner_tier_registry_preflight_capability(challenge: Uuid, server_epoch: Uuid) -> std::io::Result<Vec<u8>> {
    sign_ns_scanner_extension_capability(NS_SCANNER_TIER_REGISTRY_PREFLIGHT_CAPABILITY_DOMAIN, challenge, server_epoch)
}

/// Verify preflight support for this challenge and this peer startup epoch.
pub fn verify_ns_scanner_tier_registry_preflight_capability(
    challenge: Uuid,
    server_epoch: Uuid,
    proof: &[u8],
) -> std::io::Result<()> {
    verify_ns_scanner_extension_capability(
        NS_SCANNER_TIER_REGISTRY_PREFLIGHT_CAPABILITY_DOMAIN,
        challenge,
        server_epoch,
        proof,
        "Invalid namespace scanner tier registry preflight capability proof",
    )
}

pub fn verify_ns_scanner_capability_with_usage_capabilities(
    challenge: Uuid,
    server_epoch: Uuid,
    proof: &[u8],
    tier: bool,
    checkpoint: bool,
    progress: bool,
    observation: bool,
) -> std::io::Result<()> {
    accepted_rpc_hmac_templates()?.verify(|templates| {
        ns_scanner_capability_mac_from_base(&templates.base, challenge, server_epoch, tier, checkpoint, progress, observation)?
            .verify_slice(proof)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::PermissionDenied, "Invalid namespace scanner capability proof"))
    })
}

#[derive(Clone, Copy)]
struct SignatureV2Scope<'a> {
    background: bool,
    audience: &'a str,
    service: &'a str,
    rpc_method: &'a str,
    timestamp: &'a str,
    nonce: &'a str,
    content_sha256: &'a str,
}

fn update_signature_v2_body(mac: &mut HmacSha256, scope: SignatureV2Scope<'_>) {
    for part in [
        scope.audience.as_bytes(),
        b"|/",
        scope.service.as_bytes(),
        b"/",
        scope.rpc_method.as_bytes(),
        b"|POST|",
        scope.timestamp.as_bytes(),
        b"|",
        scope.nonce.as_bytes(),
        b"|",
        scope.content_sha256.as_bytes(),
    ] {
        mac.update(part);
    }
}

fn generate_signature_v2_header(templates: &SharedRpcHmacTemplates, scope: SignatureV2Scope<'_>) -> std::io::Result<HeaderValue> {
    let mut mac = templates.v2(scope.background);
    update_signature_v2_body(&mut mac, scope);
    encode_hmac_base64_header(mac)
}

fn verify_signature_v2_with_templates(templates: &SharedRpcHmacTemplates, scope: SignatureV2Scope<'_>, signature: &str) -> bool {
    let mut mac = templates.v2(scope.background);
    update_signature_v2_body(&mut mac, scope);
    verify_hmac_base64(mac, signature)
}

#[cfg(test)]
fn generate_signature_v2(secret: &str, scope: SignatureV2Scope<'_>) -> std::io::Result<String> {
    let templates = SharedRpcHmacTemplates::from_secret(secret)?;
    let mut mac = templates.v2(scope.background);
    update_signature_v2_body(&mut mac, scope);
    Ok(base64_simd::STANDARD.encode_to_string(mac.finalize().into_bytes()))
}

#[cfg(test)]
fn verify_signature_v2(secret: &str, scope: SignatureV2Scope<'_>, signature: &str) -> bool {
    let Ok(templates) = SharedRpcHmacTemplates::from_secret(secret) else {
        return false;
    };
    verify_signature_v2_with_templates(&templates, scope, signature)
}

#[derive(Clone, Copy)]
struct ReplayScope<'a> {
    background: bool,
    audience: &'a str,
    path: &'a str,
    timestamp: &'a str,
    nonce: Uuid,
    content_sha256: &'a str,
    boot_epoch: Uuid,
}

fn update_replay_scope_body(mac: &mut HmacSha256, scope: ReplayScope<'_>) {
    for part in [
        scope.audience.as_bytes(),
        b"|",
        scope.path.as_bytes(),
        b"|POST|",
        scope.timestamp.as_bytes(),
        b"|",
        scope.nonce.as_bytes(),
        b"|",
        scope.content_sha256.as_bytes(),
        b"|",
        scope.boot_epoch.as_bytes(),
    ] {
        mac.update(part);
    }
}

fn generate_replay_scope_signature_header(
    templates: &SharedRpcHmacTemplates,
    scope: ReplayScope<'_>,
) -> std::io::Result<HeaderValue> {
    let mut mac = templates.replay_v3(scope.background);
    update_replay_scope_body(&mut mac, scope);
    encode_hmac_base64_header(mac)
}

fn verify_replay_scope_signature_with_templates(
    templates: &SharedRpcHmacTemplates,
    scope: ReplayScope<'_>,
    signature: &str,
) -> bool {
    let mut mac = templates.replay_v3(scope.background);
    update_replay_scope_body(&mut mac, scope);
    verify_hmac_base64(mac, signature)
}

#[cfg(test)]
fn generate_replay_scope_signature(secret: &str, scope: ReplayScope<'_>) -> std::io::Result<String> {
    let templates = SharedRpcHmacTemplates::from_secret(secret)?;
    let mut mac = templates.replay_v3(scope.background);
    update_replay_scope_body(&mut mac, scope);
    Ok(base64_simd::STANDARD.encode_to_string(mac.finalize().into_bytes()))
}

fn update_boot_epoch_proof_body(mac: &mut HmacSha256, audience: &str, challenge: Uuid, boot_epoch: Uuid) {
    mac.update(audience.as_bytes());
    mac.update(b"|");
    mac.update(challenge.as_bytes());
    mac.update(boot_epoch.as_bytes());
}

fn generate_boot_epoch_proof_header(
    templates: &SharedRpcHmacTemplates,
    audience: &str,
    challenge: Uuid,
    boot_epoch: Uuid,
) -> std::io::Result<HeaderValue> {
    if audience.is_empty() || challenge.is_nil() || boot_epoch.is_nil() {
        return Err(std::io::Error::other("Invalid RPC boot epoch proof scope"));
    }
    let mut mac = templates.boot_epoch_proof.clone();
    update_boot_epoch_proof_body(&mut mac, audience, challenge, boot_epoch);
    encode_hmac_base64_header(mac)
}

fn verify_boot_epoch_proof_with_templates(
    templates: &SharedRpcHmacTemplates,
    audience: &str,
    challenge: Uuid,
    boot_epoch: Uuid,
    proof: &str,
) -> std::io::Result<()> {
    if audience.is_empty() || challenge.is_nil() || boot_epoch.is_nil() {
        return Err(std::io::Error::other("Invalid RPC boot epoch proof scope"));
    }
    let decoded = decode_hmac_tag_base64(proof).ok_or_else(|| std::io::Error::other("Invalid RPC boot epoch proof"))?;
    let mut mac = templates.boot_epoch_proof.clone();
    update_boot_epoch_proof_body(&mut mac, audience, challenge, boot_epoch);
    mac.verify_slice(&decoded)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::PermissionDenied, "Invalid RPC boot epoch proof"))
}

fn update_replay_cache_capability_proof_body(mac: &mut HmacSha256, audience: &str, challenge: Uuid, boot_epoch: Uuid) {
    for part in [
        audience.as_bytes(),
        b"|",
        challenge.as_bytes(),
        b"|",
        boot_epoch.as_bytes(),
        b"|",
        RPC_REPLAY_CACHE_CAPABILITY_V1.as_bytes(),
    ] {
        mac.update(part);
    }
}

fn generate_replay_cache_capability_proof_header(
    templates: &SharedRpcHmacTemplates,
    audience: &str,
    challenge: Uuid,
    boot_epoch: Uuid,
) -> std::io::Result<HeaderValue> {
    let mut mac = templates.replay_cache_cap.clone();
    update_replay_cache_capability_proof_body(&mut mac, audience, challenge, boot_epoch);
    encode_hmac_base64_header(mac)
}

fn verify_replay_cache_capability_proof_with_templates(
    templates: &SharedRpcHmacTemplates,
    audience: &str,
    challenge: Uuid,
    boot_epoch: Uuid,
    proof: &str,
) -> std::io::Result<()> {
    let decoded =
        decode_hmac_tag_base64(proof).ok_or_else(|| std::io::Error::other("Invalid RPC replay cache capability proof"))?;
    let mut mac = templates.replay_cache_cap.clone();
    update_replay_cache_capability_proof_body(&mut mac, audience, challenge, boot_epoch);
    mac.verify_slice(&decoded)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::PermissionDenied, "Invalid RPC replay cache capability proof"))
}

fn update_msgpack_manifest_capability_proof_body(mac: &mut HmacSha256, audience: &str, challenge: Uuid, boot_epoch: Uuid) {
    for part in [
        audience.as_bytes(),
        b"|",
        challenge.as_bytes(),
        b"|",
        boot_epoch.as_bytes(),
        b"|",
        RPC_MSGPACK_MANIFEST_CAPABILITY_V1.as_bytes(),
    ] {
        mac.update(part);
    }
}

fn generate_msgpack_manifest_capability_proof_header(
    templates: &SharedRpcHmacTemplates,
    audience: &str,
    challenge: Uuid,
    boot_epoch: Uuid,
) -> std::io::Result<HeaderValue> {
    let mut mac = templates.msgpack_cap.clone();
    update_msgpack_manifest_capability_proof_body(&mut mac, audience, challenge, boot_epoch);
    encode_hmac_base64_header(mac)
}

fn verify_msgpack_manifest_capability_proof_with_templates(
    templates: &SharedRpcHmacTemplates,
    audience: &str,
    challenge: Uuid,
    boot_epoch: Uuid,
    proof: &str,
) -> std::io::Result<()> {
    let decoded =
        decode_hmac_tag_base64(proof).ok_or_else(|| std::io::Error::other("Invalid RPC msgpack manifest capability proof"))?;
    let mut mac = templates.msgpack_cap.clone();
    update_msgpack_manifest_capability_proof_body(&mut mac, audience, challenge, boot_epoch);
    mac.verify_slice(&decoded)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::PermissionDenied, "Invalid RPC msgpack manifest capability proof"))
}

/// Versioned capability bitset payload attached to an authenticated `#3201` boot-epoch response.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CapabilityBitsetAdvertisement<'a> {
    pub bitset_version: u32,
    pub supported_reader_bits: CapabilityBits,
    pub active_writer_bits: CapabilityBits,
    pub topology_fingerprint: &'a str,
}

/// Cryptographically verified capability bitset advertised by a peer for one authenticated epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AuthenticatedPeerCapabilityBitset {
    pub boot_epoch: Uuid,
    pub bitset_version: u32,
    pub supported_reader_bits: CapabilityBits,
    pub active_writer_bits: CapabilityBits,
}

/// Result of observe-only peer capability bitset verification on an authenticated `#3201` response.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PeerCapabilityBitsetObservation {
    /// Peer omitted the versioned capability bitset headers (for example a `1.0.x` peer).
    Unsupported { boot_epoch: Uuid },
    /// Peer proved its capability bitset for the expected audience, challenge, boot epoch,
    /// and topology fingerprint.
    Supported(AuthenticatedPeerCapabilityBitset),
}

fn format_capability_bitset_header_value(
    bitset_version: u32,
    supported_reader_bits: CapabilityBits,
    active_writer_bits: CapabilityBits,
) -> std::io::Result<HeaderValue> {
    const _: () = assert!(RPC_CAPABILITY_BITSET_VERSION_V1_TAG.len() == 2);
    if bitset_version != RPC_CAPABILITY_BITSET_VERSION_V1 {
        return Err(std::io::Error::other("Unsupported RPC capability bitset version"));
    }
    let mut buf = [0u8; 36];
    buf[..2].copy_from_slice(RPC_CAPABILITY_BITSET_VERSION_V1_TAG.as_bytes());
    buf[2] = b':';
    let reader_bytes = supported_reader_bits.bits().to_be_bytes();
    let _ = hex_simd::encode(&reader_bytes, hex_simd::Out::from_slice(&mut buf[3..19]), hex_simd::AsciiCase::Lower);
    buf[19] = b':';
    let writer_bytes = active_writer_bits.bits().to_be_bytes();
    let _ = hex_simd::encode(&writer_bytes, hex_simd::Out::from_slice(&mut buf[20..36]), hex_simd::AsciiCase::Lower);
    HeaderValue::from_bytes(&buf).map_err(|_| std::io::Error::other("Invalid RPC capability bitset header value"))
}

fn parse_fixed_lower_hex_u64(raw: &str) -> std::io::Result<u64> {
    if raw.len() != 16 || !raw.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)) {
        return Err(std::io::Error::other("Invalid RPC capability bitset value"));
    }
    u64::from_str_radix(raw, 16).map_err(|_| std::io::Error::other("Invalid RPC capability bitset value"))
}

fn parse_capability_bitset_header(raw: &str) -> std::io::Result<(u32, CapabilityBits, CapabilityBits)> {
    let mut parts = raw.split(':');
    let Some(version) = parts.next() else {
        return Err(std::io::Error::other("Invalid RPC capability bitset value"));
    };
    let Some(reader_hex) = parts.next() else {
        return Err(std::io::Error::other("Invalid RPC capability bitset value"));
    };
    let Some(writer_hex) = parts.next() else {
        return Err(std::io::Error::other("Invalid RPC capability bitset value"));
    };
    if parts.next().is_some() {
        return Err(std::io::Error::other("Invalid RPC capability bitset value"));
    }
    if version != RPC_CAPABILITY_BITSET_VERSION_V1_TAG {
        return Err(std::io::Error::other("Unsupported RPC capability bitset version"));
    }
    let supported_reader_bits = CapabilityBits::from_raw(parse_fixed_lower_hex_u64(reader_hex)?);
    let active_writer_bits = CapabilityBits::from_raw(parse_fixed_lower_hex_u64(writer_hex)?);
    Ok((RPC_CAPABILITY_BITSET_VERSION_V1, supported_reader_bits, active_writer_bits))
}

#[allow(clippy::too_many_arguments)]
fn update_capability_bitset_proof_body(
    mac: &mut HmacSha256,
    audience: &str,
    challenge: Uuid,
    boot_epoch: Uuid,
    bitset_version: u32,
    supported_reader_bits: CapabilityBits,
    active_writer_bits: CapabilityBits,
    topology_fingerprint: &str,
) -> std::io::Result<()> {
    if audience.trim().is_empty()
        || challenge.is_nil()
        || boot_epoch.is_nil()
        || bitset_version != RPC_CAPABILITY_BITSET_VERSION_V1
        || topology_fingerprint.trim().is_empty()
    {
        return Err(std::io::Error::other("Invalid RPC capability bitset proof scope"));
    }
    let audience_len =
        u64::try_from(audience.len()).map_err(|_| std::io::Error::other("Invalid RPC capability bitset proof scope"))?;
    let topology_len = u64::try_from(topology_fingerprint.len())
        .map_err(|_| std::io::Error::other("Invalid RPC capability bitset proof scope"))?;
    mac.update(&audience_len.to_be_bytes());
    mac.update(audience.as_bytes());
    mac.update(b"|");
    mac.update(challenge.as_bytes());
    mac.update(b"|");
    mac.update(boot_epoch.as_bytes());
    mac.update(b"|");
    mac.update(&bitset_version.to_be_bytes());
    mac.update(b"|");
    mac.update(&supported_reader_bits.bits().to_be_bytes());
    mac.update(b"|");
    mac.update(&active_writer_bits.bits().to_be_bytes());
    mac.update(b"|");
    mac.update(&topology_len.to_be_bytes());
    mac.update(topology_fingerprint.as_bytes());
    Ok(())
}

fn generate_capability_bitset_proof_header(
    templates: &SharedRpcHmacTemplates,
    audience: &str,
    challenge: Uuid,
    boot_epoch: Uuid,
    advertisement: CapabilityBitsetAdvertisement<'_>,
) -> std::io::Result<HeaderValue> {
    let mut mac = templates.capability_bitset.clone();
    update_capability_bitset_proof_body(
        &mut mac,
        audience,
        challenge,
        boot_epoch,
        advertisement.bitset_version,
        advertisement.supported_reader_bits,
        advertisement.active_writer_bits,
        advertisement.topology_fingerprint,
    )?;
    encode_hmac_base64_header(mac)
}

#[allow(clippy::too_many_arguments)]
fn verify_capability_bitset_proof_with_templates(
    templates: &SharedRpcHmacTemplates,
    audience: &str,
    challenge: Uuid,
    boot_epoch: Uuid,
    bitset_version: u32,
    supported_reader_bits: CapabilityBits,
    active_writer_bits: CapabilityBits,
    topology_fingerprint: &str,
    proof: &str,
) -> std::io::Result<()> {
    let decoded = decode_hmac_tag_base64(proof).ok_or_else(|| std::io::Error::other("Invalid RPC capability bitset proof"))?;
    let mut mac = templates.capability_bitset.clone();
    update_capability_bitset_proof_body(
        &mut mac,
        audience,
        challenge,
        boot_epoch,
        bitset_version,
        supported_reader_bits,
        active_writer_bits,
        topology_fingerprint,
    )?;
    mac.verify_slice(&decoded)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::PermissionDenied, "Invalid RPC capability bitset proof"))
}

fn non_nil_uuid(value: &str, name: &str) -> std::io::Result<Uuid> {
    let value = Uuid::parse_str(value).map_err(|_| std::io::Error::other(format!("Invalid {name}")))?;
    (!value.is_nil())
        .then_some(value)
        .ok_or_else(|| std::io::Error::other(format!("Invalid {name}")))
}

fn parse_tonic_rpc_path(path: &str) -> std::io::Result<(&str, &str)> {
    path.strip_prefix('/')
        .and_then(|path| path.split_once('/'))
        .filter(|(service, rpc_method)| !service.is_empty() && !rpc_method.is_empty() && !rpc_method.contains('/'))
        .ok_or_else(|| std::io::Error::other("Invalid RPC request path"))
}

/// The process-unique epoch included in every replay-scoped server verification.
///
/// A fresh process gets a fresh value, so a signature captured before a server restart cannot be
/// admitted even though the bounded in-memory nonce cache necessarily starts empty again.
pub fn tonic_rpc_boot_epoch() -> Uuid {
    *RPC_BOOT_EPOCH
}

/// Build the additive replay-scope headers for a request that already carries rolling-upgrade-safe
/// v1/v2 metadata. `timestamp` and `content_sha256` are deliberately reused from the v2 scope so
/// old servers can continue validating the same request unchanged.
pub fn gen_tonic_replay_scope_headers(
    audience: &str,
    path: &str,
    timestamp: &str,
    content_sha256: &str,
    boot_epoch: Uuid,
) -> std::io::Result<HeaderMap> {
    gen_tonic_replay_scope_headers_with_admission(
        audience,
        path,
        timestamp,
        content_sha256,
        boot_epoch,
        current_rpc_background_request(),
    )
}

pub(crate) fn append_tonic_replay_scope_headers_with_admission(
    headers: &mut HeaderMap,
    audience: &str,
    path: &str,
    timestamp: &str,
    content_sha256: &str,
    boot_epoch: Uuid,
    background: bool,
) -> std::io::Result<()> {
    if audience.is_empty() || !path.starts_with('/') || !valid_content_sha256(content_sha256) || boot_epoch.is_nil() {
        return Err(std::io::Error::other("Invalid replay-scoped RPC signing scope"));
    }
    parse_tonic_rpc_path(path)?;
    timestamp
        .parse::<i64>()
        .map_err(|_| std::io::Error::other("Invalid timestamp format"))?;

    let templates = shared_rpc_hmac_templates()?;
    let nonce = Uuid::new_v4();
    let signature = generate_replay_scope_signature_header(
        templates,
        ReplayScope {
            background,
            audience,
            path,
            timestamp,
            nonce,
            content_sha256,
            boot_epoch,
        },
    )?;
    let nonce_header = uuid_header_value(nonce)?;
    let boot_epoch_header = if boot_epoch == tonic_rpc_boot_epoch() {
        boot_epoch_header_value()?
    } else {
        uuid_header_value(boot_epoch)?
    };
    insert_background_admission(headers, background);
    headers.insert(
        RPC_REPLAY_SCOPE_VERSION_HEADER_NAME,
        HeaderValue::from_static(RPC_REPLAY_SCOPE_VERSION_V3),
    );
    headers.insert(RPC_REPLAY_SCOPE_SIGNATURE_HEADER_NAME, signature);
    headers.insert(RPC_REPLAY_SCOPE_NONCE_HEADER_NAME, nonce_header);
    headers.insert(RPC_BOOT_EPOCH_HEADER_NAME, boot_epoch_header);
    Ok(())
}

#[cfg(test)]
pub(crate) fn gen_tonic_replay_scope_headers_with_admission(
    audience: &str,
    path: &str,
    timestamp: &str,
    content_sha256: &str,
    boot_epoch: Uuid,
    background: bool,
) -> std::io::Result<HeaderMap> {
    let mut headers = HeaderMap::with_capacity(5);
    append_tonic_replay_scope_headers_with_admission(
        &mut headers,
        audience,
        path,
        timestamp,
        content_sha256,
        boot_epoch,
        background,
    )?;
    Ok(headers)
}

#[cfg(not(test))]
fn gen_tonic_replay_scope_headers_with_admission(
    audience: &str,
    path: &str,
    timestamp: &str,
    content_sha256: &str,
    boot_epoch: Uuid,
    background: bool,
) -> std::io::Result<HeaderMap> {
    let mut headers = HeaderMap::with_capacity(5);
    append_tonic_replay_scope_headers_with_admission(
        &mut headers,
        audience,
        path,
        timestamp,
        content_sha256,
        boot_epoch,
        background,
    )?;
    Ok(headers)
}

/// Parse the optional client challenge used to authenticate a server boot-epoch advertisement.
pub fn tonic_boot_epoch_challenge(headers: &HeaderMap) -> std::io::Result<Option<Uuid>> {
    headers
        .get(&RPC_BOOT_EPOCH_CHALLENGE_HEADER_NAME)
        .map(|value| {
            value
                .to_str()
                .map_err(|_| std::io::Error::other("Invalid RPC boot epoch challenge"))
                .and_then(|value| non_nil_uuid(value, "RPC boot epoch challenge"))
        })
        .transpose()
}

/// Whether the request opts into the optional msgpack manifest capability proof.
pub fn tonic_msgpack_manifest_capability_requested(headers: &HeaderMap) -> bool {
    headers
        .get(&RPC_MSGPACK_MANIFEST_CAPABILITY_REQUEST_HEADER_NAME)
        .is_some_and(|value| value == RPC_MSGPACK_MANIFEST_CAPABILITY_V1)
}

/// Build the authenticated response headers for a client boot-epoch challenge.
pub fn tonic_boot_epoch_response_headers(audience: &str, challenge: Uuid) -> std::io::Result<HeaderMap> {
    tonic_boot_epoch_response_headers_with_msgpack_capability(audience, challenge, false)
}

/// Build authenticated boot-epoch headers and, when requested, the msgpack manifest capability.
pub fn tonic_boot_epoch_response_headers_with_msgpack_capability(
    audience: &str,
    challenge: Uuid,
    include_msgpack_manifest: bool,
) -> std::io::Result<HeaderMap> {
    tonic_boot_epoch_response_headers_with_capabilities(audience, challenge, include_msgpack_manifest, None)
}

/// Build authenticated boot-epoch response headers together with optional msgpack manifest and
/// versioned fleet capability bitset proofs.
///
/// # Errors
///
/// Returns an error if the shared RPC secret is unavailable or if any capability proof input
/// (such as an empty audience/topology fingerprint or unsupported bitset version) is invalid.
pub fn tonic_boot_epoch_response_headers_with_capabilities(
    audience: &str,
    challenge: Uuid,
    include_msgpack_manifest: bool,
    capability_bitset: Option<CapabilityBitsetAdvertisement<'_>>,
) -> std::io::Result<HeaderMap> {
    let boot_epoch = tonic_rpc_boot_epoch();
    let templates = shared_rpc_hmac_templates()?;
    let proof = generate_boot_epoch_proof_header(templates, audience, challenge, boot_epoch)?;
    let capability_proof = generate_replay_cache_capability_proof_header(templates, audience, challenge, boot_epoch)?;
    let boot_epoch_header = boot_epoch_header_value()?;
    let mut headers = HeaderMap::with_capacity(8);
    headers.insert(RPC_BOOT_EPOCH_HEADER_NAME, boot_epoch_header);
    headers.insert(RPC_BOOT_EPOCH_PROOF_HEADER_NAME, proof);
    headers.insert(
        RPC_REPLAY_CACHE_CAPABILITY_HEADER_NAME,
        HeaderValue::from_static(RPC_REPLAY_CACHE_CAPABILITY_V1),
    );
    headers.insert(RPC_REPLAY_CACHE_CAPABILITY_PROOF_HEADER_NAME, capability_proof);
    if include_msgpack_manifest {
        let msgpack_capability_proof =
            generate_msgpack_manifest_capability_proof_header(templates, audience, challenge, boot_epoch)?;
        headers.insert(
            RPC_MSGPACK_MANIFEST_CAPABILITY_HEADER_NAME,
            HeaderValue::from_static(RPC_MSGPACK_MANIFEST_CAPABILITY_V1),
        );
        headers.insert(RPC_MSGPACK_MANIFEST_CAPABILITY_PROOF_HEADER_NAME, msgpack_capability_proof);
    }
    if let Some(advertisement) = capability_bitset {
        let encoded_bitset = format_capability_bitset_header_value(
            advertisement.bitset_version,
            advertisement.supported_reader_bits,
            advertisement.active_writer_bits,
        )?;
        let bitset_proof = generate_capability_bitset_proof_header(templates, audience, challenge, boot_epoch, advertisement)?;
        headers.insert(RPC_CAPABILITY_BITSET_HEADER_NAME, encoded_bitset);
        headers.insert(RPC_CAPABILITY_BITSET_PROOF_HEADER_NAME, bitset_proof);
    }
    Ok(headers)
}

/// Build authenticated boot-epoch response headers using this node's configured fleet topology
/// fingerprint and lock-free runtime capability snapshot.
///
/// When no unconflicted fleet topology fingerprint is configured, the capability bitset headers
/// are omitted fail-closed while existing `#3201` boot-epoch, replay-cache, and msgpack headers
/// remain unaffected.
pub fn tonic_boot_epoch_response_headers_with_local_fleet_capabilities(
    audience: &str,
    challenge: Uuid,
    include_msgpack_manifest: bool,
) -> std::io::Result<HeaderMap> {
    let topology_fingerprint = crate::services::notification_sys::configured_fleet_topology_fingerprint_shared();
    let capability_bitset = topology_fingerprint
        .as_deref()
        .map(String::as_str)
        .filter(|fingerprint| !fingerprint.trim().is_empty())
        .map(|fingerprint| CapabilityBitsetAdvertisement {
            bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
            supported_reader_bits: FleetCapabilityRuntime::local_supported_reader_bits(),
            active_writer_bits: fleet_capability_runtime().load(),
            topology_fingerprint: fingerprint,
        });
    tonic_boot_epoch_response_headers_with_capabilities(audience, challenge, include_msgpack_manifest, capability_bitset)
}

/// Verify the server boot-epoch response for a challenge generated by this client.
pub fn verify_tonic_boot_epoch_response(audience: &str, challenge: Uuid, headers: &HeaderMap) -> std::io::Result<Uuid> {
    verify_tonic_boot_epoch_response_with_templates(accepted_rpc_hmac_templates()?, audience, challenge, headers)
}

fn verify_tonic_boot_epoch_response_with_templates(
    templates: &RpcHmacTemplateSnapshot,
    audience: &str,
    challenge: Uuid,
    headers: &HeaderMap,
) -> std::io::Result<Uuid> {
    let boot_epoch = headers
        .get(&RPC_BOOT_EPOCH_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC boot epoch"))
        .and_then(|value| non_nil_uuid(value, "RPC boot epoch"))?;
    let proof = headers
        .get(&RPC_BOOT_EPOCH_PROOF_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC boot epoch proof"))?;
    templates.verify(|templates| verify_boot_epoch_proof_with_templates(templates, audience, challenge, boot_epoch, proof))?;
    Ok(boot_epoch)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AuthenticatedPeerReplayCapabilities {
    pub(crate) boot_epoch: Uuid,
    pub(crate) dynamic_replay_cache: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AuthenticatedPeerMsgpackCapabilities {
    pub(crate) boot_epoch: Uuid,
    pub(crate) msgpack_compat_manifest: bool,
}

pub(crate) fn verify_tonic_peer_replay_capabilities_response(
    audience: &str,
    challenge: Uuid,
    headers: &HeaderMap,
) -> std::io::Result<AuthenticatedPeerReplayCapabilities> {
    let templates = accepted_rpc_hmac_templates()?;
    let boot_epoch = verify_tonic_boot_epoch_response_with_templates(templates, audience, challenge, headers)?;
    let capability = headers.get(&RPC_REPLAY_CACHE_CAPABILITY_HEADER_NAME);
    let proof = headers.get(&RPC_REPLAY_CACHE_CAPABILITY_PROOF_HEADER_NAME);
    if capability.is_none() && proof.is_none() {
        return Ok(AuthenticatedPeerReplayCapabilities {
            boot_epoch,
            dynamic_replay_cache: false,
        });
    }
    let capability = capability
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC replay cache capability"))?;
    if capability != RPC_REPLAY_CACHE_CAPABILITY_V1 {
        return Err(std::io::Error::other("Unsupported RPC replay cache capability"));
    }
    let proof = proof
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC replay cache capability proof"))?;
    templates.verify(|templates| {
        verify_replay_cache_capability_proof_with_templates(templates, audience, challenge, boot_epoch, proof)
    })?;
    Ok(AuthenticatedPeerReplayCapabilities {
        boot_epoch,
        dynamic_replay_cache: true,
    })
}

#[cfg(test)]
pub(crate) fn verify_tonic_peer_msgpack_capabilities_response(
    audience: &str,
    challenge: Uuid,
    headers: &HeaderMap,
) -> std::io::Result<AuthenticatedPeerMsgpackCapabilities> {
    let templates = accepted_rpc_hmac_templates()?;
    let boot_epoch = verify_tonic_boot_epoch_response_with_templates(templates, audience, challenge, headers)?;
    verify_tonic_peer_msgpack_capability_for_epoch_with_templates(templates, audience, challenge, boot_epoch, headers)
}

pub(crate) fn verify_tonic_peer_msgpack_capability_for_authenticated_epoch(
    audience: &str,
    challenge: Uuid,
    boot_epoch: Uuid,
    headers: &HeaderMap,
) -> std::io::Result<AuthenticatedPeerMsgpackCapabilities> {
    verify_tonic_peer_msgpack_capability_for_epoch_with_templates(
        accepted_rpc_hmac_templates()?,
        audience,
        challenge,
        boot_epoch,
        headers,
    )
}

fn verify_tonic_peer_msgpack_capability_for_epoch_with_templates(
    templates: &RpcHmacTemplateSnapshot,
    audience: &str,
    challenge: Uuid,
    boot_epoch: Uuid,
    headers: &HeaderMap,
) -> std::io::Result<AuthenticatedPeerMsgpackCapabilities> {
    let capability = headers.get(&RPC_MSGPACK_MANIFEST_CAPABILITY_HEADER_NAME);
    let proof = headers.get(&RPC_MSGPACK_MANIFEST_CAPABILITY_PROOF_HEADER_NAME);
    if capability.is_none() && proof.is_none() {
        return Ok(AuthenticatedPeerMsgpackCapabilities {
            boot_epoch,
            msgpack_compat_manifest: false,
        });
    }
    let capability = capability
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC msgpack manifest capability"))?;
    if capability != RPC_MSGPACK_MANIFEST_CAPABILITY_V1 {
        return Err(std::io::Error::other("Unsupported RPC msgpack manifest capability"));
    }
    let proof = proof
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC msgpack manifest capability proof"))?;
    templates.verify(|templates| {
        verify_msgpack_manifest_capability_proof_with_templates(templates, audience, challenge, boot_epoch, proof)
    })?;
    Ok(AuthenticatedPeerMsgpackCapabilities {
        boot_epoch,
        msgpack_compat_manifest: true,
    })
}

fn single_optional_header_str<'a>(
    headers: &'a HeaderMap,
    name: &HeaderName,
    invalid_message: &'static str,
) -> std::io::Result<Option<&'a str>> {
    let mut values = headers.get_all(name).iter();
    match (values.next(), values.next()) {
        (None, None) => Ok(None),
        (Some(value), None) => value.to_str().map(Some).map_err(|_| std::io::Error::other(invalid_message)),
        _ => Err(std::io::Error::other(invalid_message)),
    }
}

/// Verify the server boot epoch and optional versioned capability bitset proof in observe-only mode.
///
/// Missing capability bitset headers return [`PeerCapabilityBitsetObservation::Unsupported`]
/// without error so `1.0.x` peers remain 100% compatible. Present, partial, malformed, unknown-version,
/// or tampered bitset headers fail closed with an error.
///
/// # Errors
///
/// Returns an error if the boot-epoch proof fails verification, the expected topology fingerprint
/// is empty, or capability bitset headers are malformed, incomplete, unknown-version, or fail HMAC
/// verification.
pub fn verify_tonic_peer_capability_bitset_response(
    audience: &str,
    challenge: Uuid,
    expected_topology_fingerprint: &str,
    headers: &HeaderMap,
) -> std::io::Result<PeerCapabilityBitsetObservation> {
    let templates = accepted_rpc_hmac_templates()?;
    let boot_epoch = verify_tonic_boot_epoch_response_with_templates(templates, audience, challenge, headers)?;
    verify_tonic_peer_capability_bitset_for_epoch_with_templates(
        templates,
        audience,
        challenge,
        boot_epoch,
        expected_topology_fingerprint,
        headers,
    )
}

/// Verify an optional versioned capability bitset proof for an already-authenticated boot epoch.
///
/// # Errors
///
/// Returns an error if the expected scope is invalid or if the capability bitset headers are
/// partial, duplicated, malformed, unknown-version, or fail HMAC verification.
pub fn verify_tonic_peer_capability_bitset_for_authenticated_epoch(
    audience: &str,
    challenge: Uuid,
    boot_epoch: Uuid,
    expected_topology_fingerprint: &str,
    headers: &HeaderMap,
) -> std::io::Result<PeerCapabilityBitsetObservation> {
    verify_tonic_peer_capability_bitset_for_epoch_with_templates(
        accepted_rpc_hmac_templates()?,
        audience,
        challenge,
        boot_epoch,
        expected_topology_fingerprint,
        headers,
    )
}

fn verify_tonic_peer_capability_bitset_for_epoch_with_templates(
    templates: &RpcHmacTemplateSnapshot,
    audience: &str,
    challenge: Uuid,
    boot_epoch: Uuid,
    expected_topology_fingerprint: &str,
    headers: &HeaderMap,
) -> std::io::Result<PeerCapabilityBitsetObservation> {
    if audience.trim().is_empty() || challenge.is_nil() || boot_epoch.is_nil() || expected_topology_fingerprint.trim().is_empty()
    {
        return Err(std::io::Error::other("Invalid RPC capability bitset proof scope"));
    }
    let bitset = single_optional_header_str(headers, &RPC_CAPABILITY_BITSET_HEADER_NAME, "Invalid RPC capability bitset value")?;
    let proof =
        single_optional_header_str(headers, &RPC_CAPABILITY_BITSET_PROOF_HEADER_NAME, "Invalid RPC capability bitset proof")?;
    match (bitset, proof) {
        (None, None) => Ok(PeerCapabilityBitsetObservation::Unsupported { boot_epoch }),
        (Some(_), None) => Err(std::io::Error::other("Missing RPC capability bitset proof")),
        (None, Some(_)) => Err(std::io::Error::other("Missing RPC capability bitset value")),
        (Some(bitset), Some(proof)) => {
            let (bitset_version, supported_reader_bits, active_writer_bits) = parse_capability_bitset_header(bitset)?;
            templates.verify(|templates| {
                verify_capability_bitset_proof_with_templates(
                    templates,
                    audience,
                    challenge,
                    boot_epoch,
                    bitset_version,
                    supported_reader_bits,
                    active_writer_bits,
                    expected_topology_fingerprint,
                    proof,
                )
            })?;
            Ok(PeerCapabilityBitsetObservation::Supported(AuthenticatedPeerCapabilityBitset {
                boot_epoch,
                bitset_version,
                supported_reader_bits,
                active_writer_bits,
            }))
        }
    }
}

#[cfg(feature = "fuzzing")]
pub fn fuzz_parse_capability_bitset_header(raw: &str) -> std::io::Result<(u32, CapabilityBits, CapabilityBits)> {
    parse_capability_bitset_header(raw)
}

#[cfg(feature = "fuzzing")]
pub fn fuzz_generate_capability_bitset_headers(
    secret: &str,
    audience: &str,
    challenge: Uuid,
    boot_epoch: Uuid,
    advertisement: CapabilityBitsetAdvertisement<'_>,
) -> std::io::Result<HeaderMap> {
    let templates = SharedRpcHmacTemplates::from_secret(secret)?;
    let encoded_bitset = format_capability_bitset_header_value(
        advertisement.bitset_version,
        advertisement.supported_reader_bits,
        advertisement.active_writer_bits,
    )?;
    let bitset_proof = generate_capability_bitset_proof_header(&templates, audience, challenge, boot_epoch, advertisement)?;
    let mut headers = HeaderMap::with_capacity(2);
    headers.insert(RPC_CAPABILITY_BITSET_HEADER_NAME, encoded_bitset);
    headers.insert(RPC_CAPABILITY_BITSET_PROOF_HEADER_NAME, bitset_proof);
    Ok(headers)
}

#[cfg(feature = "fuzzing")]
pub fn fuzz_verify_capability_bitset_headers(
    secret: &str,
    audience: &str,
    challenge: Uuid,
    boot_epoch: Uuid,
    expected_topology_fingerprint: &str,
    headers: &HeaderMap,
) -> std::io::Result<PeerCapabilityBitsetObservation> {
    let templates = RpcHmacTemplateSnapshot::from_secrets(&[secret])?;
    verify_tonic_peer_capability_bitset_for_epoch_with_templates(
        &templates,
        audience,
        challenge,
        boot_epoch,
        expected_topology_fingerprint,
        headers,
    )
}

fn valid_content_sha256(value: &str) -> bool {
    value == UNSIGNED_PAYLOAD
        || (value.len() == 64
            && value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)))
}

pub fn normalize_tonic_rpc_audience(value: &str) -> std::io::Result<String> {
    let authority = value
        .parse::<Authority>()
        .map_err(|_| std::io::Error::other("Invalid gRPC peer authority"))?;
    Ok(authority.as_str().to_ascii_lowercase())
}

fn check_timestamp(timestamp: i64) -> std::io::Result<()> {
    let current_time = OffsetDateTime::now_utc().unix_timestamp();
    if current_time.saturating_sub(timestamp) > SIGNATURE_VALID_DURATION
        || timestamp.saturating_sub(current_time) > SIGNATURE_VALID_DURATION
    {
        return Err(std::io::Error::other("Request timestamp expired"));
    }
    Ok(())
}

fn tonic_rpc_metric_operation(path: &str) -> &'static str {
    match parse_tonic_rpc_path(path).ok().map(|(_, rpc_method)| rpc_method) {
        Some("ReadAll") => INTERNODE_OPERATION_GRPC_READ_ALL,
        Some("ReadMultiple") => INTERNODE_OPERATION_GRPC_READ_MULTIPLE,
        Some("ReadVersion") => INTERNODE_OPERATION_GRPC_READ_VERSION,
        Some("BatchReadVersion") => INTERNODE_OPERATION_GRPC_BATCH_READ_VERSION,
        Some("WriteAll" | "WriteFormatControl") => INTERNODE_OPERATION_GRPC_WRITE_ALL,
        Some("CompareAndUpdateFile") => INTERNODE_OPERATION_GRPC_COMPARE_AND_UPDATE_FILE,
        Some("Lock") => INTERNODE_OPERATION_GRPC_LOCK,
        Some("UnLock") => INTERNODE_OPERATION_GRPC_UNLOCK,
        Some("LockBatch") => INTERNODE_OPERATION_GRPC_LOCK_BATCH,
        Some("UnLockBatch") => INTERNODE_OPERATION_GRPC_UNLOCK_BATCH,
        Some("Refresh") => INTERNODE_OPERATION_GRPC_REFRESH,
        Some("ForceUnLock") => INTERNODE_OPERATION_GRPC_FORCE_UNLOCK,
        _ => INTERNODE_OPERATION_GRPC_OTHER,
    }
}

fn check_and_record_nonce_with_scope(
    nonce: Uuid,
    compatibility_nonce: Option<Uuid>,
    signed_at: i64,
    rpc_path: &str,
    operation: &'static str,
    backend: &'static str,
    peer: Option<IpAddr>,
) -> std::io::Result<()> {
    let (result, metrics) = {
        let mut cache = LOCAL_RPC_NONCE_CACHE
            .lock()
            .map_err(|_| std::io::Error::other("RPC replay cache unavailable"))?;
        cache.check_and_record(RpcNonceRecord {
            nonce,
            compatibility_nonce,
            signed_at,
            now: Instant::now(),
            wall_time: OffsetDateTime::now_utc().unix_timestamp(),
            capacity: REPLAY_CACHE_CAPACITY.capacity,
            memory_budget_bytes: REPLAY_CACHE_CAPACITY.memory_budget_bytes,
            peer,
            metric_scope: RpcReplayCacheMetricScope {
                operation,
                backend,
                rpc_path,
            },
        })
    };
    publish_nonce_cache_metrics(metrics);
    result
}

fn check_and_record_tonic_nonce(
    nonce: Uuid,
    compatibility_nonce: Option<Uuid>,
    signed_at: i64,
    rpc_path: &str,
    peer: Option<IpAddr>,
) -> std::io::Result<()> {
    check_and_record_nonce_with_scope(
        nonce,
        compatibility_nonce,
        signed_at,
        rpc_path,
        tonic_rpc_metric_operation(rpc_path),
        INTERNODE_TRANSPORT_BACKEND_GRPC,
        peer,
    )
}

pub fn check_and_record_signed_rpc_nonce(
    headers: &HeaderMap,
    nonce: Uuid,
    rpc_path: &str,
    operation: &'static str,
    backend: &'static str,
) -> std::io::Result<()> {
    check_and_record_signed_rpc_nonce_for_peer(headers, nonce, rpc_path, operation, backend, None)
}

pub fn check_and_record_signed_rpc_nonce_for_peer(
    headers: &HeaderMap,
    nonce: Uuid,
    rpc_path: &str,
    operation: &'static str,
    backend: &'static str,
    peer: Option<IpAddr>,
) -> std::io::Result<()> {
    if nonce.is_nil() {
        return Err(std::io::Error::other("Invalid RPC nonce"));
    }
    let timestamp_header = headers
        .get(&TIMESTAMP_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing timestamp header"))?;
    let timestamp = timestamp_header
        .parse::<i64>()
        .map_err(|_| std::io::Error::other("Invalid timestamp format"))?;
    check_timestamp(timestamp)?;
    check_and_record_nonce_with_scope(nonce, None, timestamp, rpc_path, operation, backend, peer)
}

/// Build headers with authentication signature
pub fn build_auth_headers(url: &str, method: &Method, headers: &mut HeaderMap) -> std::io::Result<()> {
    append_signature_headers(url, method, headers)?;
    inject_trace_context_into_http_headers(headers);
    inject_request_id_into_http_headers(headers);
    Ok(())
}

/// Signs only external stream controls targeting members of this instance's topology.
#[cfg(feature = "internode-transport")]
#[derive(Clone)]
pub struct ExternalStreamAuth {
    peers: std::sync::Arc<std::collections::HashSet<url::Origin>>,
}

#[cfg(feature = "internode-transport")]
impl ExternalStreamAuth {
    /// The authenticated HTTP route used by peer stream controls.
    pub const PATH: &'static str = "/rustfs/rpc/external_stream";

    /// Capture the topology already configured for this host; a missing topology has no peers.
    pub fn new(instance: &crate::runtime::instance::InstanceContext) -> Self {
        let mut peers = std::collections::HashSet::new();
        if let Some(topology) = instance.endpoints() {
            for pool in topology.0 {
                for endpoint in pool.endpoints.as_ref() {
                    if matches!(endpoint.url.scheme(), "http" | "https") {
                        peers.insert(endpoint.url.origin());
                    }
                }
            }
        }
        Self {
            peers: std::sync::Arc::new(peers),
        }
    }

    /// Sign a fresh POST for one configured origin, request body digest and replay nonce.
    /// The caller must send it to the returned URL without redirects or resubmission.
    pub fn sign_control(&self, endpoint: &str, digest: &[u8; 32]) -> std::io::Result<(String, HeaderMap)> {
        let mut url = url::Url::parse(endpoint).map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
        if !url.username().is_empty()
            || url.password().is_some()
            || !self.peers.contains(&url.origin())
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "invalid internode control endpoint",
            ));
        }
        url.set_path(Self::PATH);
        url.query_pairs_mut()
            .append_pair("body_sha256", &hex_simd::encode_to_string(digest, hex_simd::AsciiCase::Lower))
            .append_pair("request_nonce", &Uuid::new_v4().to_string());
        let url = url.to_string();
        let mut headers = HeaderMap::new();
        headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
        build_auth_headers(&url, &Method::POST, &mut headers)?;
        Ok((url, headers))
    }

    /// Derive the operation key for this stream protocol and exact request digest.
    /// The shared RPC signing credential is never exposed to the stream provider.
    pub fn transfer_key(&self, request_digest: &[u8; 32]) -> std::io::Result<[u8; 32]> {
        let mut mac = shared_rpc_hmac_templates()?.base.clone();
        mac.update(b"rustfs-external-stream-key-v1\0");
        mac.update(request_digest);
        Ok(mac.finalize().into_bytes().into())
    }
}

pub(crate) fn append_signature_headers(url: &str, method: &Method, headers: &mut HeaderMap) -> std::io::Result<()> {
    let templates = shared_rpc_hmac_templates()?;
    let timestamp = OffsetDateTime::now_utc().unix_timestamp();
    let background = current_rpc_background_request();

    let mut ts_buf = [0u8; 24];
    let ts_str = format_i64_ascii(timestamp, &mut ts_buf);
    let mut mac = templates.legacy(background);
    update_legacy_signature_payload(&mut mac, url, method, ts_str)?;
    let signature_header = encode_hmac_base64_header(mac)?;
    let timestamp_header =
        HeaderValue::from_bytes(ts_str.as_bytes()).map_err(|_| std::io::Error::other("Invalid timestamp header value"))?;

    insert_background_admission(headers, background);
    headers.insert(SIGNATURE_HEADER_NAME, signature_header);
    headers.insert(TIMESTAMP_HEADER_NAME, timestamp_header);
    Ok(())
}

pub fn gen_signature_headers(url: &str, method: &Method) -> std::io::Result<HeaderMap> {
    let mut headers = HeaderMap::with_capacity(3);
    append_signature_headers(url, method, &mut headers)?;
    Ok(headers)
}

struct CachedTonicLegacyStamp {
    timestamp: i64,
    timestamp_header: HeaderValue,
    legacy_signature_header: HeaderValue,
}

fn tonic_legacy_stamp(
    templates: &SharedRpcHmacTemplates,
    timestamp: i64,
    background: bool,
) -> std::io::Result<(HeaderValue, HeaderValue)> {
    let slot = &templates.tonic_legacy_stamps[usize::from(background)];
    {
        let guard = slot.read();
        if let Some(cached) = guard.as_ref()
            && cached.timestamp == timestamp
        {
            return Ok((cached.timestamp_header.clone(), cached.legacy_signature_header.clone()));
        }
    }

    let mut ts_buf = [0u8; 24];
    let ts_str = format_i64_ascii(timestamp, &mut ts_buf);
    let timestamp_header =
        HeaderValue::from_bytes(ts_str.as_bytes()).map_err(|_| std::io::Error::other("Invalid timestamp header value"))?;
    let mut legacy_mac = templates.legacy(background);
    update_legacy_signature_payload(&mut legacy_mac, TONIC_RPC_PREFIX, &Method::GET, ts_str)?;
    let legacy_signature_header = encode_hmac_base64_header(legacy_mac)?;

    *slot.write() = Some(CachedTonicLegacyStamp {
        timestamp,
        timestamp_header: timestamp_header.clone(),
        legacy_signature_header: legacy_signature_header.clone(),
    });

    Ok((timestamp_header, legacy_signature_header))
}

pub(crate) fn append_tonic_signature_headers(
    headers: &mut HeaderMap,
    audience: &str,
    service: &str,
    rpc_method: &str,
    content_sha256: Option<&str>,
) -> std::io::Result<()> {
    if audience.is_empty() || service.is_empty() || rpc_method.is_empty() || service.contains('/') || rpc_method.contains('/') {
        return Err(std::io::Error::other("Invalid RPC v2 signing scope"));
    }
    let content_sha256 = content_sha256.unwrap_or(UNSIGNED_PAYLOAD);
    if !valid_content_sha256(content_sha256) {
        return Err(std::io::Error::other("Invalid RPC content SHA-256"));
    }

    let templates = shared_rpc_hmac_templates()?;
    let timestamp = OffsetDateTime::now_utc().unix_timestamp();
    let background = current_rpc_background_request();
    let omit_legacy = current_rpc_omit_legacy_signature();

    let (timestamp_header, legacy_sig_opt) = if omit_legacy {
        let mut ts_buf = [0u8; 24];
        let ts_str = format_i64_ascii(timestamp, &mut ts_buf);
        let ts_header =
            HeaderValue::from_bytes(ts_str.as_bytes()).map_err(|_| std::io::Error::other("Invalid timestamp header value"))?;
        (ts_header, None)
    } else {
        let (ts_header, legacy_header) = tonic_legacy_stamp(templates, timestamp, background)?;
        (ts_header, Some(legacy_header))
    };

    let mut nonce_buf = [0u8; 36];
    let (nonce_str, nonce_header, sha_header) = if content_sha256 == UNSIGNED_PAYLOAD {
        (
            UNSIGNED_PAYLOAD_NONCE,
            HeaderValue::from_static(UNSIGNED_PAYLOAD_NONCE),
            HeaderValue::from_static(UNSIGNED_PAYLOAD),
        )
    } else {
        let encoded_nonce = Uuid::new_v4().hyphenated().encode_lower(&mut nonce_buf);
        let nonce_hv = HeaderValue::from_bytes(encoded_nonce.as_bytes())
            .map_err(|_| std::io::Error::other("Invalid RPC nonce header value"))?;
        let sha_hv = HeaderValue::from_bytes(content_sha256.as_bytes())
            .map_err(|_| std::io::Error::other("Invalid RPC content SHA-256 header value"))?;
        (&*encoded_nonce, nonce_hv, sha_hv)
    };

    let timestamp_str = timestamp_header
        .to_str()
        .map_err(|_| std::io::Error::other("Invalid timestamp header value"))?;

    let signature_v2 = generate_signature_v2_header(
        templates,
        SignatureV2Scope {
            background,
            audience,
            service,
            rpc_method,
            timestamp: timestamp_str,
            nonce: nonce_str,
            content_sha256,
        },
    )?;

    insert_background_admission(headers, background);
    if let Some(legacy_signature) = legacy_sig_opt {
        headers.insert(SIGNATURE_HEADER_NAME, legacy_signature);
    }
    headers.insert(TIMESTAMP_HEADER_NAME, timestamp_header);
    headers.insert(RPC_AUTH_VERSION_HEADER_NAME, HeaderValue::from_static(RPC_AUTH_VERSION_V2));
    headers.insert(RPC_SIGNATURE_V2_HEADER_NAME, signature_v2);
    headers.insert(RPC_NONCE_HEADER_NAME, nonce_header);
    headers.insert(RPC_CONTENT_SHA256_HEADER_NAME, sha_header);
    Ok(())
}

/// Generate rolling-upgrade-safe gRPC auth metadata.
///
/// The legacy signature remains present for old servers. New servers prefer the
/// v2 signature and bind it to the destination authority and exact generated
/// gRPC method. A versioned canonical mutation payload can opt into the
/// additional body-digest capability.
pub fn gen_tonic_signature_headers(
    audience: &str,
    service: &str,
    rpc_method: &str,
    content_sha256: Option<&str>,
) -> std::io::Result<HeaderMap> {
    let mut headers = HeaderMap::with_capacity(7);
    append_tonic_signature_headers(&mut headers, audience, service, rpc_method, content_sha256)?;
    Ok(headers)
}

// Bind the operation to the TLS session's server-issued nonce. The ordinary
// batch canonical form covers disk identities, item order and FileInfo bytes.
fn rename_stream_digest(
    frame: &rustfs_protos::proto_gen::node_service::RenameStreamRequest,
    session: Uuid,
) -> std::io::Result<String> {
    use rustfs_protos::CanonicalBodySink;
    let batch = frame
        .batch
        .as_ref()
        .ok_or_else(|| std::io::Error::other("missing rename batch"))?;
    if session.is_nil() || frame.request_id == 0 || !(1..=16).contains(&batch.items.len()) {
        return Err(std::io::Error::other("invalid rename frame"));
    }
    let digest = hash_canonical_body(|sink| {
        sink.update(b"rustfs-rename-stream-frame-v1\0");
        sink.update(session.as_bytes());
        sink.update(&frame.request_id.to_be_bytes());
        sink.update(&frame.expires_at_ms.to_be_bytes());
        rustfs_protos::write_canonical_rename_data_batch_request_body(batch, sink)
    })
    .map_err(std::io::Error::other)?;
    Ok(hex_simd::encode_to_string(digest, hex_simd::AsciiCase::Lower))
}

pub(super) fn sign_rename_stream_frame(
    frame: &mut rustfs_protos::proto_gen::node_service::RenameStreamRequest,
    session: Uuid,
    audience: &str,
    epoch: Uuid,
) -> std::io::Result<()> {
    if audience.is_empty() || epoch.is_nil() || current_rpc_background_request() {
        return Err(std::io::Error::other("Invalid foreground rename signing scope"));
    }
    let digest = rename_stream_digest(frame, session)?;
    let path = rustfs_protos::RENAME_STREAM_PATH;
    let (service, rpc_method) = parse_tonic_rpc_path(path)?;
    let templates = shared_rpc_hmac_templates()?;
    let timestamp = OffsetDateTime::now_utc().unix_timestamp().to_string();
    let nonce = Uuid::new_v4().to_string();
    let replay_nonce = Uuid::new_v4();

    // Frames carry only the foreground v2 and replay proofs. Reuse the
    // canonical MAC inputs without constructing legacy HTTP metadata.
    let mut signature = templates.v2(false);
    update_signature_v2_body(
        &mut signature,
        SignatureV2Scope {
            background: false,
            audience,
            service,
            rpc_method,
            timestamp: &timestamp,
            nonce: &nonce,
            content_sha256: &digest,
        },
    );
    let mut replay = templates.replay_v3(false);
    update_replay_scope_body(
        &mut replay,
        ReplayScope {
            background: false,
            audience,
            path,
            timestamp: &timestamp,
            nonce: replay_nonce,
            content_sha256: &digest,
            boot_epoch: epoch,
        },
    );
    frame.timestamp = timestamp;
    frame.nonce = nonce;
    frame.signature = base64_simd::STANDARD.encode_to_string(signature.finalize().into_bytes());
    frame.replay_nonce = replay_nonce.to_string();
    frame.replay_signature = base64_simd::STANDARD.encode_to_string(replay.finalize().into_bytes());
    Ok(())
}

/// Recompute the session-bound digest and consume the ordinary v2 and v3
/// nonce pair before the receiver may enqueue any disk operation.
pub fn verify_rename_stream_frame(
    frame: &rustfs_protos::proto_gen::node_service::RenameStreamRequest,
    session: Uuid,
    audience: &str,
    peer: Option<IpAddr>,
) -> std::io::Result<()> {
    let digest = rename_stream_digest(frame, session)?;
    let mut headers = HeaderMap::with_capacity(9);
    for (name, value) in [
        (TIMESTAMP_HEADER_NAME, &frame.timestamp),
        (RPC_NONCE_HEADER_NAME, &frame.nonce),
        (RPC_SIGNATURE_V2_HEADER_NAME, &frame.signature),
        (RPC_REPLAY_SCOPE_NONCE_HEADER_NAME, &frame.replay_nonce),
        (RPC_REPLAY_SCOPE_SIGNATURE_HEADER_NAME, &frame.replay_signature),
        (RPC_CONTENT_SHA256_HEADER_NAME, &digest),
    ] {
        headers.insert(name, HeaderValue::from_bytes(value.as_bytes()).map_err(std::io::Error::other)?);
    }
    headers.insert(RPC_AUTH_VERSION_HEADER_NAME, HeaderValue::from_static(RPC_AUTH_VERSION_V2));
    headers.insert(
        RPC_REPLAY_SCOPE_VERSION_HEADER_NAME,
        HeaderValue::from_static(RPC_REPLAY_SCOPE_VERSION_V3),
    );
    headers.insert(RPC_BOOT_EPOCH_HEADER_NAME, boot_epoch_header_value()?);
    verify_tonic_replay_scope_signature(audience, rustfs_protos::RENAME_STREAM_PATH, &headers, peer)
}

/// Streaming SHA-256 sink for canonical RPC request bodies, eliminating intermediate `Vec<u8>`
/// allocations and copies on hot-path mutations such as `rename_data` and `delete_version`.
#[derive(Default)]
pub struct CanonicalSha256Sink(Sha256Hasher);

impl CanonicalSha256Sink {
    pub fn new() -> Self {
        Self(Sha256Hasher::new())
    }

    pub fn finalize(self) -> [u8; 32] {
        self.0.finalize()
    }
}

impl rustfs_protos::CanonicalBodySink for CanonicalSha256Sink {
    #[inline]
    fn update(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }
}

pub fn hash_canonical_body<F>(write: F) -> Result<[u8; 32], std::num::TryFromIntError>
where
    F: FnOnce(&mut CanonicalSha256Sink) -> Result<(), std::num::TryFromIntError>,
{
    let mut sink = CanonicalSha256Sink::new();
    write(&mut sink)?;
    Ok(sink.finalize())
}

pub fn set_tonic_canonical_body_sha256<T>(request: &mut tonic::Request<T>, sha256: [u8; 32]) -> std::io::Result<()> {
    let mut hex_buf = [0u8; 64];
    let digest = hex_simd::encode_as_str(&sha256, hex_simd::Out::from_slice(&mut hex_buf), hex_simd::AsciiCase::Lower);
    let value = HeaderValue::from_bytes(digest.as_bytes())
        .map_err(|_| std::io::Error::other("Invalid RPC content SHA-256 header value"))?;
    request.metadata_mut().as_mut().insert(RPC_CONTENT_SHA256_HEADER_NAME, value);
    Ok(())
}

pub fn set_tonic_rolling_canonical_body_sha256<T>(request: &mut tonic::Request<T>, sha256: [u8; 32]) -> std::io::Result<()> {
    set_tonic_canonical_body_sha256(request, sha256)?;
    request.extensions_mut().insert(RollingMutationBodyDigest);
    Ok(())
}

/// Bind a mutation to a versioned, deterministic canonical payload.
///
/// Do not pass a protobuf re-encoding here: unknown fields and map ordering are
/// not a stable mixed-version contract.
pub fn set_tonic_canonical_body_digest<T>(request: &mut tonic::Request<T>, canonical_body: &[u8]) -> std::io::Result<()> {
    set_tonic_canonical_body_sha256(request, sha256(canonical_body))
}

pub fn set_tonic_mutation_body_digest<T: rustfs_protos::CanonicalMutationBody>(
    request: &mut tonic::Request<T>,
) -> std::io::Result<()> {
    let canonical_body = request
        .get_ref()
        .canonical_body()
        .map_err(|_| std::io::Error::other("RPC mutation body length cannot be represented"))?;
    set_tonic_canonical_body_digest(request, &canonical_body)
}

pub fn set_tonic_rolling_mutation_body_digest<T: rustfs_protos::CanonicalMutationBody>(
    request: &mut tonic::Request<T>,
) -> std::io::Result<()> {
    set_tonic_mutation_body_digest(request)?;
    request.extensions_mut().insert(RollingMutationBodyDigest);
    Ok(())
}

pub fn set_tonic_rolling_canonical_body_digest<T>(request: &mut tonic::Request<T>, canonical_body: &[u8]) -> std::io::Result<()> {
    set_tonic_canonical_body_digest(request, canonical_body)?;
    request.extensions_mut().insert(RollingMutationBodyDigest);
    Ok(())
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct RollingMutationBodyDigest;

pub fn verify_tonic_canonical_body_sha256<T>(request: &tonic::Request<T>, sha256: [u8; 32]) -> std::io::Result<()> {
    let headers = request.metadata().as_ref();
    let version = headers
        .get(&RPC_AUTH_VERSION_HEADER_NAME)
        .and_then(|value| value.to_str().ok());
    if version != Some(RPC_AUTH_VERSION_V2) {
        return Err(std::io::Error::other("RPC mutation requires v2 authentication"));
    }
    let expected = headers
        .get(&RPC_CONTENT_SHA256_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC content SHA-256"))?;
    if expected == UNSIGNED_PAYLOAD || !valid_content_sha256(expected) {
        return Err(std::io::Error::other("RPC body is not bound to the signature"));
    }
    let mut hex_buf = [0u8; 64];
    let actual = hex_simd::encode_as_str(&sha256, hex_simd::Out::from_slice(&mut hex_buf), hex_simd::AsciiCase::Lower);
    if actual != expected {
        return Err(std::io::Error::other("RPC content SHA-256 mismatch"));
    }
    Ok(())
}

pub fn verify_tonic_canonical_body_digest<T>(request: &tonic::Request<T>, canonical_body: &[u8]) -> std::io::Result<()> {
    verify_tonic_canonical_body_sha256(request, sha256(canonical_body))
}

pub fn verify_tonic_mutation_body_sha256<T>(request: &tonic::Request<T>, sha256: [u8; 32]) -> std::io::Result<()> {
    let digest = request
        .metadata()
        .as_ref()
        .get(&RPC_CONTENT_SHA256_HEADER_NAME)
        .and_then(|value| value.to_str().ok());
    match digest {
        Some(digest) if digest != UNSIGNED_PAYLOAD => verify_tonic_canonical_body_sha256(request, sha256),
        _ => {
            if internode_rpc_body_digest_strict() {
                return Err(std::io::Error::other("RPC mutation requires a body-bound v2 signature"));
            }
            global_internode_metrics().record_body_digest_fallback();
            Ok(())
        }
    }
}

/// Verify a mutating RPC's canonical body digest with a rolling-upgrade fallback.
///
/// When the request carries a real (non-`UNSIGNED-PAYLOAD`) content SHA-256 it is verified exactly
/// like [`verify_tonic_canonical_body_digest`]. The digest value is a member of the signed v2
/// scope, so within the v2 lane it cannot be stripped or altered without invalidating the signature
/// `check_auth` already enforced. When the request carries no digest — a peer that predates
/// body-digest signing, or an attacker who downgraded the request to the legacy signature by
/// dropping every v2 header — the request is accepted and counted on the body-digest fallback
/// counter unless `RUSTFS_INTERNODE_RPC_BODY_DIGEST_STRICT` is enabled. That switch is what actually
/// closes on-path body tampering for covered handlers: it rejects every digestless mutation,
/// including v1-downgraded ones. It converges independently of the signature-strict switch
/// (<https://github.com/rustfs/backlog/issues/1327>).
pub fn verify_tonic_mutation_body_digest<T>(request: &tonic::Request<T>, canonical_body: &[u8]) -> std::io::Result<()> {
    verify_tonic_mutation_body_digest_with_strictness(request, canonical_body, internode_rpc_body_digest_strict())
}

/// Verify a non-disk mutation without accepting a newly-generated unsigned v2 body.
///
/// The disk mutation lane has a rolling-upgrade exception for `UNSIGNED-PAYLOAD`
/// while peer replay-cache capability is being discovered. Historical v2 peers
/// used the fixed `unsigned` nonce before body-digest rollout; preserve that
/// exact marker for mixed-version compatibility, but reject unsigned v2
/// requests that omit it or present a different nonce.
pub fn verify_tonic_mutation_body_digest_reject_unsigned<T>(
    request: &tonic::Request<T>,
    canonical_body: &[u8],
) -> std::io::Result<()> {
    let headers = request.metadata().as_ref();
    let version = headers
        .get(&RPC_AUTH_VERSION_HEADER_NAME)
        .and_then(|value| value.to_str().ok());
    let digest = headers
        .get(&RPC_CONTENT_SHA256_HEADER_NAME)
        .and_then(|value| value.to_str().ok());
    let nonce = headers.get(&RPC_NONCE_HEADER_NAME).and_then(|value| value.to_str().ok());
    if version == Some(RPC_AUTH_VERSION_V2) && digest == Some(UNSIGNED_PAYLOAD) && nonce != Some("unsigned") {
        return Err(std::io::Error::other("RPC mutation requires a body-bound v2 signature"));
    }
    verify_tonic_mutation_body_digest(request, canonical_body)
}

/// [`verify_tonic_mutation_body_digest`] with the strict gate injected as a parameter, so both
/// rollout postures are unit-testable without racing on process-global environment variables.
fn verify_tonic_mutation_body_digest_with_strictness<T>(
    request: &tonic::Request<T>,
    canonical_body: &[u8],
    strict: bool,
) -> std::io::Result<()> {
    let digest = request
        .metadata()
        .as_ref()
        .get(&RPC_CONTENT_SHA256_HEADER_NAME)
        .and_then(|value| value.to_str().ok());
    match digest {
        Some(digest) if digest != UNSIGNED_PAYLOAD => verify_tonic_canonical_body_digest(request, canonical_body),
        _ => {
            // RUSTFS_COMPAT_TODO(disk-mutation-body-digest): accept digestless peers during rolling upgrades. Remove after the
            // minimum supported RustFS peer version body-binds every mutating RPC.
            if strict {
                return Err(std::io::Error::other("RPC mutation requires a body-bound v2 signature"));
            }
            // Count only ACCEPTED digestless mutations: this counter is the convergence gate that
            // must read zero fleet-wide across a release window before
            // `RUSTFS_INTERNODE_RPC_BODY_DIGEST_STRICT` may be enabled.
            global_internode_metrics().record_body_digest_fallback();
            Ok(())
        }
    }
}

fn has_v2_auth_headers(headers: &HeaderMap) -> bool {
    headers.contains_key(&RPC_AUTH_VERSION_HEADER_NAME)
        || headers.contains_key(&RPC_SIGNATURE_V2_HEADER_NAME)
        || headers.contains_key(&RPC_NONCE_HEADER_NAME)
        || headers.contains_key(&RPC_CONTENT_SHA256_HEADER_NAME)
}

fn has_replay_scope_headers(headers: &HeaderMap) -> bool {
    headers.contains_key(&RPC_REPLAY_SCOPE_VERSION_HEADER_NAME)
        || headers.contains_key(&RPC_REPLAY_SCOPE_SIGNATURE_HEADER_NAME)
        || headers.contains_key(&RPC_REPLAY_SCOPE_NONCE_HEADER_NAME)
        || headers.contains_key(&RPC_BOOT_EPOCH_HEADER_NAME)
}

/// Whether the server requires target-bound v2 authentication on every internode gRPC request,
/// rejecting the legacy constant-target fallback instead of accepting it. Default-off rollout
/// lever gated on the v1-fallback counter reading zero fleet-wide; see
/// [`rustfs_config::ENV_INTERNODE_RPC_SIGNATURE_STRICT`] and
/// <https://github.com/rustfs/backlog/issues/1327>.
fn internode_rpc_signature_strict() -> bool {
    *INTERNODE_RPC_SIGNATURE_STRICT
}

fn internode_rpc_replay_scope_strict() -> bool {
    *INTERNODE_RPC_REPLAY_SCOPE_STRICT
}

fn verify_tonic_replay_scope_signature(
    audience: &str,
    path: &str,
    headers: &HeaderMap,
    peer: Option<IpAddr>,
) -> std::io::Result<()> {
    if audience.is_empty() {
        return Err(std::io::Error::other("Missing RPC audience"));
    }
    parse_tonic_rpc_path(path)?;

    let version = headers
        .get(&RPC_REPLAY_SCOPE_VERSION_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC replay scope version"))?;
    if version != RPC_REPLAY_SCOPE_VERSION_V3 {
        return Err(std::io::Error::other("Unsupported RPC replay scope version"));
    }
    let signature = headers
        .get(&RPC_REPLAY_SCOPE_SIGNATURE_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC replay scope signature"))?;
    let timestamp = headers
        .get(&TIMESTAMP_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing timestamp header"))?;
    let signed_at = timestamp
        .parse::<i64>()
        .map_err(|_| std::io::Error::other("Invalid timestamp format"))?;
    check_timestamp(signed_at)?;
    let nonce = headers
        .get(&RPC_REPLAY_SCOPE_NONCE_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC replay scope nonce"))
        .and_then(|value| non_nil_uuid(value, "RPC replay scope nonce"))?;
    let content_sha256 = headers
        .get(&RPC_CONTENT_SHA256_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC content SHA-256"))?;
    if !valid_content_sha256(content_sha256) {
        return Err(std::io::Error::other("Invalid RPC content SHA-256"));
    }
    let boot_epoch = headers
        .get(&RPC_BOOT_EPOCH_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC boot epoch"))
        .and_then(|value| non_nil_uuid(value, "RPC boot epoch"))?;
    let templates = accepted_rpc_hmac_templates()?;
    let scope = ReplayScope {
        background: rpc_background_admission(headers)?,
        audience,
        path,
        timestamp,
        nonce,
        content_sha256,
        boot_epoch,
    };
    // No candidate secret records the nonce; it is reserved once, below, after
    // every signature on the request has verified.
    if !templates
        .verification()
        .any(|templates| verify_replay_scope_signature_with_templates(templates, scope, signature))
    {
        return Err(std::io::Error::other("Invalid RPC replay scope signature"));
    }
    if boot_epoch != tonic_rpc_boot_epoch() {
        return Err(std::io::Error::other("RPC boot epoch is stale"));
    }
    // Verify both usable authorizations before reserving either identity. A
    // resource or signature failure must not leave a partially admitted RPC.
    let compatibility_nonce = if content_sha256 != UNSIGNED_PAYLOAD {
        Some(
            verified_tonic_rpc_nonce(audience, path, headers, true)?
                .ok_or_else(|| std::io::Error::other("Invalid RPC nonce"))?
                .0,
        )
    } else {
        None
    };
    check_and_record_tonic_nonce(nonce, compatibility_nonce, signed_at, path, peer)
}

/// Verify gRPC authentication, preferring v2 without downgrade on malformed v2 metadata.
pub fn verify_tonic_rpc_signature(audience: &str, path: &str, headers: &HeaderMap) -> std::io::Result<()> {
    verify_tonic_rpc_signature_with_policy_and_peer(
        audience,
        path,
        headers,
        internode_rpc_signature_strict(),
        internode_rpc_replay_scope_strict(),
        false,
        None,
    )
}

/// Verify gRPC authentication while allowing the narrowly scoped v2 `Ping` bootstrap used to
/// obtain an authenticated server boot epoch when replay-scope strictness is enabled.
pub fn verify_tonic_rpc_signature_with_bootstrap(
    audience: &str,
    path: &str,
    headers: &HeaderMap,
    allow_replay_scope_bootstrap: bool,
) -> std::io::Result<()> {
    verify_tonic_rpc_signature_with_bootstrap_and_peer(audience, path, headers, allow_replay_scope_bootstrap, None)
}

/// Verify gRPC authentication while isolating replay-cache quota per peer address.
pub fn verify_tonic_rpc_signature_with_bootstrap_and_peer(
    audience: &str,
    path: &str,
    headers: &HeaderMap,
    allow_replay_scope_bootstrap: bool,
    peer: Option<IpAddr>,
) -> std::io::Result<()> {
    verify_tonic_rpc_signature_with_policy_and_peer(
        audience,
        path,
        headers,
        internode_rpc_signature_strict(),
        internode_rpc_replay_scope_strict(),
        allow_replay_scope_bootstrap,
        peer,
    )
}

pub fn tonic_rpc_auth_failure_reason(error: &std::io::Error) -> &'static str {
    if error.kind() == std::io::ErrorKind::OutOfMemory {
        return "replay_cache_allocation";
    }
    match error.to_string().as_str() {
        "Missing RPC audience" => "missing_audience",
        "Invalid RPC request path" => "invalid_request_path",
        "RPC replay-scoped authentication required" => "replay_scope_required",
        "Missing RPC replay scope version" => "missing_replay_scope_version",
        "Unsupported RPC replay scope version" => "unsupported_replay_scope_version",
        "Missing RPC replay scope signature" => "missing_replay_scope_signature",
        "Missing RPC replay scope nonce" => "missing_replay_scope_nonce",
        "Invalid RPC replay scope nonce" => "invalid_replay_scope_nonce",
        "Missing RPC boot epoch" => "missing_boot_epoch",
        "Invalid RPC boot epoch" => "invalid_boot_epoch",
        "Invalid RPC replay scope signature" => "invalid_replay_scope_signature",
        "RPC boot epoch is stale" => "stale_boot_epoch",
        "RPC request replay detected" => "replay_detected",
        "RPC replay cache capacity exceeded" => "replay_cache_capacity",
        "RPC replay cache memory budget exceeded" => "replay_cache_memory",
        "RPC replay cache peer quota exceeded" => "replay_cache_peer_quota",
        "RPC replay cache unavailable" => "replay_cache_unavailable",
        "RPC replay expiry overflow" => "replay_expiry_overflow",
        "RPC request timestamp expired after clock regression" => "timestamp_expired_after_clock_regression",
        "RPC v2 authentication required" => "v2_required",
        "Missing RPC auth version" => "missing_v2_auth_version",
        "Unsupported RPC auth version" => "unsupported_v2_auth_version",
        "Missing RPC v2 signature" => "missing_v2_signature",
        "Invalid RPC v2 signature" => "invalid_v2_signature",
        "Missing timestamp header" => "missing_timestamp",
        "Invalid timestamp format" => "invalid_timestamp",
        "Request timestamp expired" => "timestamp_expired",
        "Missing RPC nonce" => "missing_v2_nonce",
        "Invalid RPC nonce" => "invalid_v2_nonce",
        "Invalid unsigned RPC nonce" => "invalid_unsigned_v2_nonce",
        "Missing RPC content SHA-256" => "missing_content_sha256",
        "Invalid RPC content SHA-256" => "invalid_content_sha256",
        "Invalid put_file auth trailer length" => "invalid_put_file_auth_trailer_length",
        "Invalid put_file auth trailer" => "invalid_put_file_auth_trailer",
        "Missing signature header" => "missing_v1_signature",
        "Invalid signature" => "invalid_v1_signature",
        "Invalid RPC HMAC key" => "invalid_hmac_key",
        message if message.contains(RPC_SECRET_REQUIRED_OPERATOR_MESSAGE) => "missing_rpc_secret",
        _ => "unknown",
    }
}

#[cfg(test)]
fn verify_tonic_rpc_signature_with_policy(
    audience: &str,
    path: &str,
    headers: &HeaderMap,
    signature_strict: bool,
    replay_scope_strict: bool,
    allow_replay_scope_bootstrap: bool,
) -> std::io::Result<()> {
    verify_tonic_rpc_signature_with_policy_and_peer(
        audience,
        path,
        headers,
        signature_strict,
        replay_scope_strict,
        allow_replay_scope_bootstrap,
        None,
    )
}

fn verify_tonic_rpc_signature_with_policy_and_peer(
    audience: &str,
    path: &str,
    headers: &HeaderMap,
    signature_strict: bool,
    replay_scope_strict: bool,
    allow_replay_scope_bootstrap: bool,
    peer: Option<IpAddr>,
) -> std::io::Result<()> {
    if has_replay_scope_headers(headers) {
        return verify_tonic_replay_scope_signature(audience, path, headers, peer);
    }

    // Only a method-bound v2 Ping with a syntactically valid challenge may bootstrap a strict
    // client after its peer restarts. Legacy metadata never gets this exception.
    let bootstrap = allow_replay_scope_bootstrap
        && has_v2_auth_headers(headers)
        && tonic_boot_epoch_challenge(headers).is_ok_and(|challenge| challenge.is_some());
    if replay_scope_strict && !bootstrap {
        // The server answers this rejection with its boot-epoch proof so a signed peer can retry
        // with a replay scope. Verify the method-bound v2 HMAC first so unsigned, legacy-only, or
        // forged callers are rejected for the signature itself without consuming replay-cache slots.
        verified_tonic_rpc_nonce(audience, path, headers, true)?;
        return Err(std::io::Error::other("RPC replay-scoped authentication required"));
    }

    verify_tonic_rpc_signature_with_strictness_and_peer(audience, path, headers, signature_strict, peer)?;
    global_internode_metrics().record_replay_scope_fallback();
    Ok(())
}

/// [`verify_tonic_rpc_signature`] with the strict gate injected as a parameter, so both rollout
/// postures are unit-testable without racing on process-global environment variables.
#[cfg(test)]
fn verify_tonic_rpc_signature_with_strictness(
    audience: &str,
    path: &str,
    headers: &HeaderMap,
    strict: bool,
) -> std::io::Result<()> {
    verify_tonic_rpc_signature_with_strictness_and_peer(audience, path, headers, strict, None)
}

fn verify_tonic_rpc_signature_with_strictness_and_peer(
    audience: &str,
    path: &str,
    headers: &HeaderMap,
    strict: bool,
    peer: Option<IpAddr>,
) -> std::io::Result<()> {
    if let Some((nonce, signed_at)) = verified_tonic_rpc_nonce(audience, path, headers, strict)? {
        check_and_record_tonic_nonce(nonce, None, signed_at, path, peer)?;
    }
    Ok(())
}

fn verified_tonic_rpc_nonce(
    audience: &str,
    path: &str,
    headers: &HeaderMap,
    strict: bool,
) -> std::io::Result<Option<(Uuid, i64)>> {
    if !has_v2_auth_headers(headers) {
        if rpc_background_admission(headers)? {
            return Err(std::io::Error::other("RPC background admission requires v2 authentication"));
        }
        // RUSTFS_COMPAT_TODO(heal-rpc-auth-v2): accept old peers during rolling upgrades. Remove after the minimum
        // supported RustFS peer version sends v2 authentication on every internode gRPC request.
        if strict {
            return Err(std::io::Error::other("RPC v2 authentication required"));
        }
        verify_rpc_signature(TONIC_RPC_PREFIX, &Method::GET, headers)?;
        // Count only ACCEPTED legacy-only requests: this counter is the convergence gate that must
        // read zero fleet-wide across a release window before
        // `RUSTFS_INTERNODE_RPC_SIGNATURE_STRICT` may be enabled.
        global_internode_metrics().record_signature_v1_fallback();
        return Ok(None);
    }

    let path = path
        .strip_prefix('/')
        .ok_or_else(|| std::io::Error::other("Invalid RPC request path"))?;
    let (service, rpc_method) = path
        .split_once('/')
        .filter(|(service, rpc_method)| !service.is_empty() && !rpc_method.is_empty() && !rpc_method.contains('/'))
        .ok_or_else(|| std::io::Error::other("Invalid RPC request path"))?;
    if audience.is_empty() {
        return Err(std::io::Error::other("Missing RPC audience"));
    }

    let version = headers
        .get(&RPC_AUTH_VERSION_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC auth version"))?;
    if version != RPC_AUTH_VERSION_V2 {
        return Err(std::io::Error::other("Unsupported RPC auth version"));
    }
    let signature = headers
        .get(&RPC_SIGNATURE_V2_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC v2 signature"))?;
    let timestamp_header = headers
        .get(&TIMESTAMP_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing timestamp header"))?;
    let timestamp = timestamp_header
        .parse::<i64>()
        .map_err(|_| std::io::Error::other("Invalid timestamp format"))?;
    check_timestamp(timestamp)?;
    let nonce = headers
        .get(&RPC_NONCE_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC nonce"))?;
    let content_sha256 = headers
        .get(&RPC_CONTENT_SHA256_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing RPC content SHA-256"))?;
    if !valid_content_sha256(content_sha256) {
        return Err(std::io::Error::other("Invalid RPC content SHA-256"));
    }
    let parsed_nonce = if content_sha256 == UNSIGNED_PAYLOAD {
        if nonce != UNSIGNED_PAYLOAD_NONCE {
            return Err(std::io::Error::other("Invalid unsigned RPC nonce"));
        }
        None
    } else {
        let parsed_nonce = Uuid::parse_str(nonce).map_err(|_| std::io::Error::other("Invalid RPC nonce"))?;
        if parsed_nonce.is_nil() {
            return Err(std::io::Error::other("Invalid RPC nonce"));
        }
        Some(parsed_nonce)
    };

    let templates = accepted_rpc_hmac_templates()?;
    let scope = SignatureV2Scope {
        background: rpc_background_admission(headers)?,
        audience,
        service,
        rpc_method,
        timestamp: timestamp_header,
        nonce,
        content_sha256,
    };
    // The caller records the returned nonce, so trying candidates here never
    // touches the replay cache.
    if !templates
        .verification()
        .any(|templates| verify_signature_v2_with_templates(templates, scope, signature))
    {
        return Err(std::io::Error::other("Invalid RPC v2 signature"));
    }
    Ok(parsed_nonce.map(|nonce| (nonce, timestamp)))
}

/// Verify the request signature for RPC requests
pub fn verify_rpc_signature(url: &str, method: &Method, headers: &HeaderMap) -> std::io::Result<()> {
    // Get signature from header
    let signature = headers
        .get(&SIGNATURE_HEADER_NAME)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing signature header"))?;

    // Get timestamp from header
    let timestamp_str = headers
        .get(&TIMESTAMP_HEADER_NAME)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| std::io::Error::other("Missing timestamp header"))?;

    let timestamp: i64 = timestamp_str
        .parse()
        .map_err(|_| std::io::Error::other("Invalid timestamp format"))?;

    check_timestamp(timestamp)?;

    // Verify signature with constant-time HMAC comparison.
    let templates = accepted_rpc_hmac_templates()?;
    let background = rpc_background_admission(headers)?;

    if !templates
        .verification()
        .any(|templates| verify_legacy_signature_with_templates(templates, url, method, timestamp, signature, background))
    {
        let rpc_path = redacted_rpc_path(url);
        error!(
            rpc_path = %rpc_path,
            method = %method,
            timestamp,
            signature_len = signature.len(),
            "verify_rpc_signature: Invalid signature"
        );

        return Err(std::io::Error::other("Invalid signature"));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::rpc::context_propagation::REQUEST_ID_HEADER;
    use crate::runtime::sources as runtime_sources;
    use http::{HeaderMap, Method};
    use rustfs_protos::{
        CanonicalMutationBody as _, PEER_RESTDRY_RUN, PEER_RESTSIGNAL, PEER_RESTSUB_SYS,
        proto_gen::node_service::{Mss, SignalServiceRequest},
    };
    use std::collections::HashMap;
    use std::io::{self, Write};
    use std::sync::{Arc, Mutex};
    use time::OffsetDateTime;
    use tracing_subscriber::fmt::MakeWriter;

    fn signal_service_request(signal: &str, sub_system: &str, dry_run: &str) -> SignalServiceRequest {
        SignalServiceRequest {
            vars: Some(Mss {
                value: HashMap::from([
                    (PEER_RESTSIGNAL.to_string(), signal.to_string()),
                    (PEER_RESTSUB_SYS.to_string(), sub_system.to_string()),
                    (PEER_RESTDRY_RUN.to_string(), dry_run.to_string()),
                ]),
            }),
        }
    }

    #[derive(Clone, Default)]
    struct CapturedLogs {
        buffer: Arc<Mutex<Vec<u8>>>,
    }

    struct CapturedLogWriter {
        buffer: Arc<Mutex<Vec<u8>>>,
    }

    impl CapturedLogs {
        fn contents(&self) -> String {
            let buffer = self
                .buffer
                .lock()
                .expect("captured logs mutex should not be poisoned")
                .clone();
            String::from_utf8(buffer).expect("captured logs should be valid UTF-8")
        }
    }

    impl Write for CapturedLogWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.buffer
                .lock()
                .expect("captured logs mutex should not be poisoned")
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for CapturedLogs {
        type Writer = CapturedLogWriter;

        fn make_writer(&'a self) -> Self::Writer {
            CapturedLogWriter {
                buffer: Arc::clone(&self.buffer),
            }
        }
    }

    fn ensure_test_rpc_secret() {
        runtime_sources::ensure_test_rpc_secret();
    }

    #[tokio::test]
    async fn background_admission_is_bound_in_http_and_both_tonic_signature_lanes() {
        ensure_test_rpc_secret();
        let secret = get_shared_secret().expect("RPC secret");
        let path = "/node_service.NodeService/ReadAll";
        for background in [false, true] {
            let (http, tonic) = with_rpc_background_request(background, async {
                (
                    gen_signature_headers("/rustfs/rpc/read?disk=a", &Method::GET).expect("HTTP signature"),
                    gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "ReadAll", None)
                        .expect("gRPC signature"),
                )
            })
            .await;
            assert_eq!(rpc_background_admission(&http).expect("HTTP class"), background);
            assert_eq!(rpc_background_admission(&tonic).expect("gRPC class"), background);
            verify_rpc_signature("/rustfs/rpc/read?disk=a", &Method::GET, &http).expect("HTTP authentication");
            verify_tonic_rpc_signature_with_strictness("node-a:9000", path, &tonic, true).expect("v2 authentication");

            let timestamp = tonic[TIMESTAMP_HEADER].to_str().expect("timestamp");
            let content = tonic[RPC_CONTENT_SHA256_HEADER].to_str().expect("content digest");
            assert_eq!(
                verify_signature_v2(
                    &secret,
                    SignatureV2Scope {
                        background: false,
                        audience: "node-a:9000",
                        service: "node_service.NodeService",
                        rpc_method: "ReadAll",
                        timestamp,
                        nonce: tonic[RPC_NONCE_HEADER].to_str().expect("nonce"),
                        content_sha256: content,
                    },
                    tonic[RPC_SIGNATURE_V2_HEADER].to_str().expect("signature"),
                ),
                !background,
                "an old peer cannot authenticate a background request as foreground"
            );

            let mut replay = tonic.clone();
            // The channel can run outside the caller's task-local scope.
            replay.extend(
                gen_tonic_replay_scope_headers_with_admission(
                    "node-a:9000",
                    path,
                    timestamp,
                    content,
                    tonic_rpc_boot_epoch(),
                    background,
                )
                .expect("v3 signature"),
            );
            for mutation in ["strip-or-add", "unknown", "duplicate"] {
                let alter = |headers: &HeaderMap| {
                    let mut changed = headers.clone();
                    match mutation {
                        "strip-or-add" if background => {
                            changed.remove(RPC_BACKGROUND_ADMISSION_HEADER);
                        }
                        "strip-or-add" => insert_background_admission(&mut changed, true),
                        "unknown" => {
                            changed.insert(RPC_BACKGROUND_ADMISSION_HEADER, HeaderValue::from_static("v2"));
                        }
                        _ => {
                            insert_background_admission(&mut changed, true);
                            changed.append(RPC_BACKGROUND_ADMISSION_HEADER, HeaderValue::from_static("v1"));
                        }
                    }
                    changed
                };
                assert!(verify_rpc_signature("/rustfs/rpc/read?disk=a", &Method::GET, &alter(&http)).is_err());
                assert!(verify_tonic_rpc_signature_with_strictness("node-a:9000", path, &alter(&tonic), true).is_err());
                assert!(verify_tonic_replay_scope_signature("node-a:9000", path, &alter(&replay), None).is_err());
            }
            verify_tonic_replay_scope_signature("node-a:9000", path, &replay, None).expect("v3 authentication");
            assert!(
                verify_tonic_replay_scope_signature("node-a:9000", path, &replay, None).is_err(),
                "replay rejected"
            );

            if background {
                let mut downgraded = HeaderMap::new();
                for name in [SIGNATURE_HEADER, TIMESTAMP_HEADER, RPC_BACKGROUND_ADMISSION_HEADER] {
                    downgraded.insert(name, tonic[name].clone());
                }
                assert!(verify_tonic_rpc_signature_with_strictness("node-a:9000", path, &downgraded, false).is_err());
                downgraded.remove(RPC_BACKGROUND_ADMISSION_HEADER);
                assert!(verify_tonic_rpc_signature_with_strictness("node-a:9000", path, &downgraded, false).is_err());
            }
        }
    }

    #[test]
    fn namespace_scanner_capability_proof_binds_challenge_and_server_epoch() {
        let secret = "test-scanner-capability-secret";
        let challenge = Uuid::new_v4();
        let server_epoch = Uuid::new_v4();
        let proof = generate_ns_scanner_capability_proof(secret, challenge, server_epoch, false, false, false)
            .expect("capability proof should be generated");

        assert!(verify_ns_scanner_capability_proof(secret, challenge, server_epoch, &proof, false, false, false).is_ok());
        assert!(verify_ns_scanner_capability_proof(secret, Uuid::new_v4(), server_epoch, &proof, false, false, false).is_err());
        assert!(verify_ns_scanner_capability_proof(secret, challenge, Uuid::new_v4(), &proof, false, false, false).is_err());
        assert!(
            verify_ns_scanner_capability_proof("different-secret", challenge, server_epoch, &proof, false, false, false).is_err()
        );
    }

    #[test]
    fn namespace_scanner_tier_registry_preflight_binds_challenge_epoch_and_domain() {
        crate::runtime::sources::ensure_test_rpc_secret();
        let challenge = Uuid::new_v4();
        let epoch = Uuid::new_v4();
        let proof = sign_ns_scanner_tier_registry_preflight_capability(challenge, epoch).expect("preflight proof");
        verify_ns_scanner_tier_registry_preflight_capability(challenge, epoch, &proof).expect("exact preflight scope");
        assert!(verify_ns_scanner_tier_registry_preflight_capability(Uuid::new_v4(), epoch, &proof).is_err());
        assert!(verify_ns_scanner_tier_registry_preflight_capability(challenge, Uuid::new_v4(), &proof).is_err());
        assert!(verify_ns_scanner_usage_watch_capability(challenge, epoch, &proof).is_err());
        let watch = sign_ns_scanner_usage_watch_capability(challenge, epoch).expect("watch proof");
        assert!(verify_ns_scanner_tier_registry_preflight_capability(challenge, epoch, &watch).is_err());
    }

    #[test]
    fn namespace_scanner_watch_capability_is_independent_and_rejects_replay() {
        let _ = rustfs_credentials::set_global_rpc_secret("usage-watch-capability-test-secret".into());
        let challenge = Uuid::new_v4();
        let epoch = Uuid::new_v4();
        let proof = sign_ns_scanner_usage_watch_capability(challenge, epoch).expect("watch capability");
        verify_ns_scanner_usage_watch_capability(challenge, epoch, &proof).expect("exact watch capability scope");
        assert!(verify_ns_scanner_usage_watch_capability(Uuid::new_v4(), epoch, &proof).is_err());
        assert!(verify_ns_scanner_usage_watch_capability(challenge, Uuid::new_v4(), &proof).is_err());
        for progress in [false, true] {
            for observation in [false, true] {
                let other =
                    sign_ns_scanner_capability_with_usage_capabilities(challenge, epoch, true, true, progress, observation)
                        .expect("independent older capabilities");
                assert!(verify_ns_scanner_usage_watch_capability(challenge, epoch, &other).is_err());
                assert!(
                    verify_ns_scanner_capability_with_usage_capabilities(
                        challenge,
                        epoch,
                        &proof,
                        true,
                        true,
                        progress,
                        observation
                    )
                    .is_err()
                );
            }
        }
    }

    #[test]
    fn namespace_scanner_observation_and_progress_scopes_are_independent() {
        let challenge = Uuid::new_v4();
        let epoch = Uuid::new_v4();
        let secret = "independent-usage-capabilities";
        for progress in [false, true] {
            for observation in [false, true] {
                let proof = generate_ns_scanner_capability_proof_with_observation(
                    secret,
                    challenge,
                    epoch,
                    true,
                    true,
                    progress,
                    observation,
                )
                .expect("proof");
                assert!(
                    verify_ns_scanner_capability_proof_with_observation(
                        secret,
                        challenge,
                        epoch,
                        &proof,
                        true,
                        true,
                        progress,
                        observation
                    )
                    .is_ok()
                );
                assert!(
                    verify_ns_scanner_capability_proof_with_observation(
                        secret,
                        challenge,
                        epoch,
                        &proof,
                        true,
                        true,
                        !progress,
                        observation
                    )
                    .is_err()
                );
                assert!(
                    verify_ns_scanner_capability_proof_with_observation(
                        secret,
                        challenge,
                        epoch,
                        &proof,
                        true,
                        true,
                        progress,
                        !observation
                    )
                    .is_err()
                );
            }
        }
    }

    #[test]
    fn namespace_scanner_capability_proof_binds_durable_progress_independently() {
        let challenge = Uuid::new_v4();
        let epoch = Uuid::new_v4();
        let secret = "durable-progress-test";
        for supported in [false, true] {
            let proof = generate_ns_scanner_capability_proof(secret, challenge, epoch, true, true, supported).expect("proof");
            assert!(verify_ns_scanner_capability_proof(secret, challenge, epoch, &proof, true, true, supported).is_ok());
            assert!(verify_ns_scanner_capability_proof(secret, challenge, epoch, &proof, true, true, !supported).is_err());
            assert!(verify_ns_scanner_capability_proof(secret, Uuid::new_v4(), epoch, &proof, true, true, supported).is_err());
        }
    }

    #[test]
    fn namespace_scanner_capability_proof_binds_checkpoint_coverage_support() {
        let secret = "checkpoint-capability-test-secret";
        let challenge = Uuid::new_v4();
        let server_epoch = Uuid::new_v4();
        let proof = generate_ns_scanner_capability_proof(secret, challenge, server_epoch, true, true, false)
            .expect("checkpoint capability proof");
        assert!(verify_ns_scanner_capability_proof(secret, challenge, server_epoch, &proof, true, true, false).is_ok());
        assert!(verify_ns_scanner_capability_proof(secret, challenge, server_epoch, &proof, true, false, false).is_err());
        assert!(verify_ns_scanner_capability_proof(secret, challenge, server_epoch, &proof, false, true, false).is_err());
        let legacy = generate_ns_scanner_capability_proof(secret, challenge, server_epoch, true, false, false)
            .expect("legacy generation capability proof");
        assert!(verify_ns_scanner_capability_proof(secret, challenge, server_epoch, &legacy, true, true, false).is_err());
        assert!(verify_ns_scanner_capability_proof(secret, challenge, server_epoch, &[], true, true, false).is_err());
        assert!(verify_ns_scanner_capability_proof(secret, Uuid::new_v4(), server_epoch, &proof, true, true, false).is_err());
    }

    #[test]
    fn namespace_scanner_capability_proof_binds_tier_registry_generation_support() {
        let secret = "test-scanner-capability-secret";
        let challenge = Uuid::new_v4();
        let server_epoch = Uuid::new_v4();
        let proof = generate_ns_scanner_capability_proof(secret, challenge, server_epoch, true, false, false)
            .expect("generation capability proof should be generated");

        assert!(verify_ns_scanner_capability_proof(secret, challenge, server_epoch, &proof, true, false, false).is_ok());
        assert!(verify_ns_scanner_capability_proof(secret, challenge, server_epoch, &proof, false, false, false).is_err());
        let legacy = generate_ns_scanner_capability_proof(secret, challenge, server_epoch, false, false, false)
            .expect("legacy capability proof should be generated");
        assert!(verify_ns_scanner_capability_proof(secret, challenge, server_epoch, &legacy, true, false, false).is_err());
    }

    /// Security regression for GHSA-r5qv-rc46-hv8q (internode RPC fail-closed,
    /// fixed in rustfs/rustfs#4402): secret resolution must never silently fall
    /// back to a default/empty shared secret. Missing and default secrets both
    /// resolve to an error, so a misconfigured node cannot come up with a
    /// predictable, attacker-known RPC key.
    #[test]
    fn ghsa_r5qv_resolve_shared_secret_rejects_default_fallback() {
        let err = resolve_shared_secret(None, None).expect_err("default fallback must be rejected");
        assert_eq!(err.to_string(), RPC_SECRET_REQUIRED_MESSAGE);

        let err = resolve_shared_secret(None, Some(DEFAULT_SECRET_KEY)).expect_err("default global secret must be rejected");
        assert_eq!(err.to_string(), RPC_SECRET_REQUIRED_MESSAGE);

        let err = resolve_shared_secret(Some(DEFAULT_SECRET_KEY), None).expect_err("default env secret must be rejected");
        assert_eq!(err.to_string(), RPC_SECRET_REQUIRED_MESSAGE);

        let err = resolve_shared_secret(Some("   "), Some("   ")).expect_err("blank secrets must be rejected");
        assert_eq!(err.to_string(), RPC_SECRET_REQUIRED_MESSAGE);
    }

    /// Security regression for GHSA-r5qv-rc46-hv8q: `verify_rpc_signature` must
    /// fail closed for every shape of missing or malformed authentication.
    /// Consolidates the advisory's exact scenario (no valid signature/timestamp
    /// pair => rejected, never silently allowed) into one named test so the
    /// advisory maps to a discoverable regression.
    #[test]
    fn ghsa_r5qv_verify_rpc_signature_fails_closed_on_missing_or_invalid_auth() {
        ensure_test_rpc_secret();
        let url = "http://example.com/api/test";
        let method = Method::GET;

        // No auth headers at all.
        let empty = HeaderMap::new();
        assert!(
            verify_rpc_signature(url, &method, &empty).is_err(),
            "request with no auth headers must be rejected"
        );

        // Signature header present but garbage; timestamp is current.
        let mut forged = HeaderMap::new();
        let now = OffsetDateTime::now_utc().unix_timestamp();
        forged.insert(SIGNATURE_HEADER, HeaderValue::from_static("not-a-real-signature"));
        forged.insert(TIMESTAMP_HEADER, HeaderValue::from_str(&now.to_string()).unwrap());
        assert!(
            verify_rpc_signature(url, &method, &forged).is_err(),
            "request with a forged signature must be rejected"
        );

        // A validly signed request for a *different* URL must not authorize this one.
        let mut cross = HeaderMap::new();
        build_auth_headers("http://example.com/api/other", &method, &mut cross).expect("auth headers should build");
        assert!(
            verify_rpc_signature(url, &method, &cross).is_err(),
            "a signature bound to a different URL must not authorize this request"
        );

        // Control: a correctly signed request for this URL still succeeds, so the
        // gate is fail-closed rather than fail-everything.
        let mut valid = HeaderMap::new();
        build_auth_headers(url, &method, &mut valid).expect("auth headers should build");
        assert!(
            verify_rpc_signature(url, &method, &valid).is_ok(),
            "a correctly signed request must be accepted"
        );
    }

    #[test]
    fn test_get_shared_secret() {
        ensure_test_rpc_secret();
        let secret = get_shared_secret().expect("test RPC secret should resolve");
        assert!(!secret.is_empty(), "Secret should not be empty");

        let url = "http://node1:7000/rustfs/rpc/read_file_stream?disk=http%3A%2F%2Fnode1%3A7000%2Fdata%2Frustfs3&volume=.rustfs.sys&path=pool.bin%2Fdd0fd773-a962-4265-b543-783ce83953e9%2Fpart.1&offset=0&length=44";
        let method = Method::GET;
        let mut headers = HeaderMap::new();

        build_auth_headers(url, &method, &mut headers).expect("auth headers should build");

        let url = "/rustfs/rpc/read_file_stream?disk=http%3A%2F%2Fnode1%3A7000%2Fdata%2Frustfs3&volume=.rustfs.sys&path=pool.bin%2Fdd0fd773-a962-4265-b543-783ce83953e9%2Fpart.1&offset=0&length=44";

        let result = verify_rpc_signature(url, &method, &headers);
        assert!(result.is_ok(), "Valid signature should pass verification");
    }

    #[test]
    fn test_generate_signature_deterministic() {
        let secret = "test-secret";
        let url = "http://example.com/api/test";
        let method = Method::GET;
        let timestamp = 1640995200; // Fixed timestamp

        let signature1 = generate_signature(secret, url, &method, timestamp, false);
        let signature2 = generate_signature(secret, url, &method, timestamp, false);

        assert_eq!(signature1, signature2, "Same inputs should produce same signature");
        assert!(!signature1.is_empty(), "Signature should not be empty");
    }

    #[test]
    fn test_generate_signature_different_inputs() {
        let secret = "test-secret";
        let url = "http://example.com/api/test";
        let method = Method::GET;
        let timestamp = 1640995200;

        let signature1 = generate_signature(secret, url, &method, timestamp, false);
        let signature2 = generate_signature(secret, "http://different.com/api/test2", &method, timestamp, false);
        let signature3 = generate_signature(secret, url, &Method::POST, timestamp, false);
        let signature4 = generate_signature(secret, url, &method, timestamp + 1, false);

        assert_ne!(signature1, signature2, "Different URLs should produce different signatures");
        assert_ne!(signature1, signature3, "Different methods should produce different signatures");
        assert_ne!(signature1, signature4, "Different timestamps should produce different signatures");
    }

    #[test]
    fn test_build_auth_headers() {
        ensure_test_rpc_secret();
        let url = "http://example.com/api/test";
        let method = Method::POST;
        let mut headers = HeaderMap::new();

        build_auth_headers(url, &method, &mut headers).expect("auth headers should build");

        // Verify headers are present
        assert!(headers.contains_key(SIGNATURE_HEADER), "Should contain signature header");
        assert!(headers.contains_key(TIMESTAMP_HEADER), "Should contain timestamp header");

        // Verify header values are not empty
        let signature = headers.get(SIGNATURE_HEADER).unwrap().to_str().unwrap();
        let timestamp_str = headers.get(TIMESTAMP_HEADER).unwrap().to_str().unwrap();

        assert!(!signature.is_empty(), "Signature should not be empty");
        assert!(!timestamp_str.is_empty(), "Timestamp should not be empty");

        // Verify timestamp is a valid integer
        let timestamp: i64 = timestamp_str.parse().expect("Timestamp should be valid integer");
        let current_time = OffsetDateTime::now_utc().unix_timestamp();

        // Should be within a reasonable range (within 1 second of current time)
        assert!((current_time - timestamp).abs() <= 1, "Timestamp should be close to current time");
    }

    #[test]
    fn test_build_auth_headers_preserves_existing_request_id() {
        ensure_test_rpc_secret();
        let url = "http://example.com/api/test";
        let method = Method::GET;
        let mut headers = HeaderMap::new();
        headers.insert(REQUEST_ID_HEADER, HeaderValue::from_static("req-upstream-123"));

        build_auth_headers(url, &method, &mut headers).expect("auth headers should build");

        assert_eq!(headers.get(REQUEST_ID_HEADER).and_then(|v| v.to_str().ok()), Some("req-upstream-123"));
    }

    #[test]
    fn test_build_auth_headers_may_set_request_id_from_trace_id() {
        ensure_test_rpc_secret();
        let url = "http://example.com/api/test";
        let method = Method::GET;
        let mut headers = HeaderMap::new();

        let span = tracing::info_span!("rpc-test-span");
        let _guard = span.enter();
        build_auth_headers(url, &method, &mut headers).expect("auth headers should build");

        if let Some(value) = headers.get(REQUEST_ID_HEADER).and_then(|v| v.to_str().ok()) {
            assert!(!value.is_empty(), "request id should not be empty");
        }
    }

    #[test]
    fn test_verify_rpc_signature_success() {
        ensure_test_rpc_secret();
        let url = "http://example.com/api/test";
        let method = Method::GET;
        let mut headers = HeaderMap::new();

        // Build headers with valid signature
        build_auth_headers(url, &method, &mut headers).expect("auth headers should build");

        // Verify should succeed
        let result = verify_rpc_signature(url, &method, &headers);
        assert!(result.is_ok(), "Valid signature should pass verification");
    }

    #[test]
    fn test_verify_rpc_signature_invalid_signature() {
        ensure_test_rpc_secret();
        let url = "http://example.com/api/test";
        let method = Method::GET;
        let mut headers = HeaderMap::new();

        // Build headers with valid signature first
        build_auth_headers(url, &method, &mut headers).expect("auth headers should build");

        // Tamper with the signature
        headers.insert(SIGNATURE_HEADER, HeaderValue::from_str("invalid-signature").unwrap());

        // Verify should fail
        let result = verify_rpc_signature(url, &method, &headers);
        assert!(result.is_err(), "Invalid signature should fail verification");

        let error = result.unwrap_err();
        assert_eq!(error.to_string(), "Invalid signature");
    }

    #[test]
    fn test_verify_signature_uses_hmac_verification() {
        let secret = "test-secret";
        let url = "http://example.com/api/test";
        let method = Method::GET;
        let timestamp = 1640995200;
        let signature = generate_signature(secret, url, &method, timestamp, false);
        let mut tampered = base64_simd::STANDARD.decode_to_vec(&signature).unwrap();
        tampered[0] ^= 1;
        let tampered_signature = base64_simd::STANDARD.encode_to_string(tampered);

        assert!(verify_signature(secret, url, &method, timestamp, &signature, false));
        assert!(!verify_signature(secret, url, &method, timestamp, &tampered_signature, false));
        assert!(!verify_signature(secret, url, &method, timestamp, "invalid-signature", false));
    }

    #[test]
    fn walk_dir_capability_is_covered_by_the_signature() {
        let secret = "test-secret";
        let signed_url = concat!(
            "http://node1:9000/rustfs/rpc/walk_dir?disk=disk-a&walk_dir_stream_completion=error-v1",
            "&walk_dir_body_sha256=e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        let downgraded_url = "http://node1:9000/rustfs/rpc/walk_dir?disk=disk-a";
        let tampered_body_digest = concat!(
            "http://node1:9000/rustfs/rpc/walk_dir?disk=disk-a&walk_dir_stream_completion=error-v1",
            "&walk_dir_body_sha256=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        );
        let method = Method::GET;
        let timestamp = 1_640_995_200;
        let signature = generate_signature(secret, signed_url, &method, timestamp, false);

        assert!(verify_signature(secret, signed_url, &method, timestamp, &signature, false));
        assert!(!verify_signature(secret, downgraded_url, &method, timestamp, &signature, false));
        assert!(!verify_signature(secret, tampered_body_digest, &method, timestamp, &signature, false));
    }

    #[test]
    fn test_invalid_signature_log_contract_excludes_secrets() {
        ensure_test_rpc_secret();
        let url = "http://example.com/api/test?disk=/sensitive/path&token=private";
        let method = Method::GET;
        let timestamp = OffsetDateTime::now_utc().unix_timestamp();
        let secret = get_shared_secret().expect("test RPC secret should resolve");
        let expected_signature = generate_signature(&secret, url, &method, timestamp, false);
        let invalid_signature = "invalid-signature";
        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::ERROR)
            .with_writer(logs.clone())
            .with_ansi(false)
            .without_time()
            .finish();

        let mut headers = HeaderMap::new();
        headers.insert(SIGNATURE_HEADER, HeaderValue::from_str(invalid_signature).unwrap());
        headers.insert(TIMESTAMP_HEADER, HeaderValue::from_str(&timestamp.to_string()).unwrap());

        tracing::subscriber::with_default(subscriber, || {
            let result = verify_rpc_signature(url, &method, &headers);
            assert!(result.is_err(), "Invalid signature should fail verification");
        });

        let captured = logs.contents();
        assert!(captured.contains("Invalid signature"));
        assert!(!captured.contains(&secret));
        assert!(!captured.contains(&expected_signature));
        assert!(!captured.contains(invalid_signature));
        assert!(!captured.contains("sensitive"));
        assert!(!captured.contains("private"));
    }

    #[test]
    fn test_verify_rpc_signature_expired_timestamp() {
        ensure_test_rpc_secret();
        let url = "http://example.com/api/test";
        let method = Method::GET;
        let mut headers = HeaderMap::new();

        // Set expired timestamp (older than SIGNATURE_VALID_DURATION)
        let expired_timestamp = OffsetDateTime::now_utc().unix_timestamp() - SIGNATURE_VALID_DURATION - 10;
        let secret = get_shared_secret().expect("test RPC secret should resolve");
        let signature = generate_signature(&secret, url, &method, expired_timestamp, false);

        headers.insert(SIGNATURE_HEADER, HeaderValue::from_str(&signature).unwrap());
        headers.insert(TIMESTAMP_HEADER, HeaderValue::from_str(&expired_timestamp.to_string()).unwrap());

        // Verify should fail due to expired timestamp
        let result = verify_rpc_signature(url, &method, &headers);
        assert!(result.is_err(), "Expired timestamp should fail verification");

        let error = result.unwrap_err();
        assert_eq!(error.to_string(), "Request timestamp expired");
    }

    #[test]
    fn test_verify_rpc_signature_future_timestamp_outside_window() {
        ensure_test_rpc_secret();
        let url = "http://example.com/api/test";
        let method = Method::GET;
        let mut headers = HeaderMap::new();

        let future_timestamp = OffsetDateTime::now_utc().unix_timestamp() + SIGNATURE_VALID_DURATION + 10;
        let secret = get_shared_secret().expect("test RPC secret should resolve");
        let signature = generate_signature(&secret, url, &method, future_timestamp, false);

        headers.insert(SIGNATURE_HEADER, HeaderValue::from_str(&signature).unwrap());
        headers.insert(TIMESTAMP_HEADER, HeaderValue::from_str(&future_timestamp.to_string()).unwrap());

        let result = verify_rpc_signature(url, &method, &headers);
        assert!(result.is_err(), "Future timestamp outside valid window should fail verification");

        let error = result.unwrap_err();
        assert_eq!(error.to_string(), "Request timestamp expired");
    }

    #[test]
    fn test_verify_rpc_signature_missing_signature_header() {
        let url = "http://example.com/api/test";
        let method = Method::GET;
        let mut headers = HeaderMap::new();

        // Add only timestamp header, missing signature
        let timestamp = OffsetDateTime::now_utc().unix_timestamp();
        headers.insert(TIMESTAMP_HEADER, HeaderValue::from_str(&timestamp.to_string()).unwrap());

        // Verify should fail
        let result = verify_rpc_signature(url, &method, &headers);
        assert!(result.is_err(), "Missing signature header should fail verification");

        let error = result.unwrap_err();
        assert_eq!(error.to_string(), "Missing signature header");
    }

    #[test]
    fn test_verify_rpc_signature_missing_timestamp_header() {
        let url = "http://example.com/api/test";
        let method = Method::GET;
        let mut headers = HeaderMap::new();

        // Add only signature header, missing timestamp
        headers.insert(SIGNATURE_HEADER, HeaderValue::from_str("some-signature").unwrap());

        // Verify should fail
        let result = verify_rpc_signature(url, &method, &headers);
        assert!(result.is_err(), "Missing timestamp header should fail verification");

        let error = result.unwrap_err();
        assert_eq!(error.to_string(), "Missing timestamp header");
    }

    #[test]
    fn test_verify_rpc_signature_invalid_timestamp_format() {
        let url = "http://example.com/api/test";
        let method = Method::GET;
        let mut headers = HeaderMap::new();

        headers.insert(SIGNATURE_HEADER, HeaderValue::from_str("some-signature").unwrap());
        headers.insert(TIMESTAMP_HEADER, HeaderValue::from_str("invalid-timestamp").unwrap());

        // Verify should fail
        let result = verify_rpc_signature(url, &method, &headers);
        assert!(result.is_err(), "Invalid timestamp format should fail verification");

        let error = result.unwrap_err();
        assert_eq!(error.to_string(), "Invalid timestamp format");
    }

    #[test]
    fn test_verify_rpc_signature_url_mismatch() {
        ensure_test_rpc_secret();
        let original_url = "http://example.com/api/test";
        let different_url = "http://example.com/api/different";
        let method = Method::GET;
        let mut headers = HeaderMap::new();

        // Build headers for one URL
        build_auth_headers(original_url, &method, &mut headers).expect("auth headers should build");

        // Try to verify with a different URL
        let result = verify_rpc_signature(different_url, &method, &headers);
        assert!(result.is_err(), "URL mismatch should fail verification");

        let error = result.unwrap_err();
        assert_eq!(error.to_string(), "Invalid signature");
    }

    #[test]
    fn test_verify_rpc_signature_method_mismatch() {
        ensure_test_rpc_secret();
        let url = "http://example.com/api/test";
        let original_method = Method::GET;
        let different_method = Method::POST;
        let mut headers = HeaderMap::new();

        // Build headers for one method
        build_auth_headers(url, &original_method, &mut headers).expect("auth headers should build");

        // Try to verify with a different method
        let result = verify_rpc_signature(url, &different_method, &headers);
        assert!(result.is_err(), "Method mismatch should fail verification");

        let error = result.unwrap_err();
        assert_eq!(error.to_string(), "Invalid signature");
    }

    #[test]
    fn test_signature_valid_duration_boundary() {
        ensure_test_rpc_secret();
        let url = "http://example.com/api/test";
        let method = Method::GET;
        let secret = get_shared_secret().expect("test RPC secret should resolve");

        let mut headers = HeaderMap::new();
        let current_time = OffsetDateTime::now_utc().unix_timestamp();
        // Test timestamp just within valid duration
        let valid_timestamp = current_time - SIGNATURE_VALID_DURATION + 1;

        let signature = generate_signature(&secret, url, &method, valid_timestamp, false);

        headers.insert(SIGNATURE_HEADER, HeaderValue::from_str(&signature).unwrap());
        headers.insert(TIMESTAMP_HEADER, HeaderValue::from_str(&valid_timestamp.to_string()).unwrap());

        let result = verify_rpc_signature(url, &method, &headers);
        assert!(result.is_ok(), "Timestamp within valid duration should pass");

        // Test timestamp just outside valid duration
        let mut headers = HeaderMap::new();
        let invalid_timestamp = current_time - SIGNATURE_VALID_DURATION - 15;
        let signature = generate_signature(&secret, url, &method, invalid_timestamp, false);

        headers.insert(SIGNATURE_HEADER, HeaderValue::from_str(&signature).unwrap());
        headers.insert(TIMESTAMP_HEADER, HeaderValue::from_str(&invalid_timestamp.to_string()).unwrap());

        let result = verify_rpc_signature(url, &method, &headers);
        assert!(result.is_err(), "Timestamp outside valid duration should fail");
    }

    #[test]
    fn test_round_trip_authentication() {
        ensure_test_rpc_secret();
        let test_cases = vec![
            ("http://example.com/api/test", Method::GET),
            ("https://api.rustfs.com/v1/bucket", Method::POST),
            ("http://localhost:9000/admin/info", Method::PUT),
            ("https://storage.example.com/path/to/object?query=param", Method::DELETE),
        ];

        for (url, method) in test_cases {
            let mut headers = HeaderMap::new();

            // Build authentication headers
            build_auth_headers(url, &method, &mut headers).expect("auth headers should build");

            // Verify the signature should succeed
            let result = verify_rpc_signature(url, &method, &headers);
            assert!(result.is_ok(), "Round-trip test failed for {method} {url}");
        }
    }

    #[test]
    fn tonic_v2_signature_is_bound_to_exact_method() {
        ensure_test_rpc_secret();
        let headers = gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "Ping", None)
            .expect("tonic auth headers should build");

        assert!(verify_tonic_rpc_signature("node-a:9000", "/node_service.NodeService/Ping", &headers).is_ok());
        let error = verify_tonic_rpc_signature("node-a:9000", "/node_service.NodeService/SignalService", &headers)
            .expect_err("signature replayed to a different method must fail");
        assert_eq!(error.to_string(), "Invalid RPC v2 signature");
    }

    #[test]
    fn tonic_v2_signature_is_bound_to_exact_service() {
        ensure_test_rpc_secret();
        let headers = gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "Ping", None)
            .expect("tonic auth headers should build");

        let error = verify_tonic_rpc_signature("node-a:9000", "/other.NodeService/Ping", &headers)
            .expect_err("signature replayed to a different service must fail");
        assert_eq!(error.to_string(), "Invalid RPC v2 signature");
    }

    #[test]
    fn tonic_v2_signature_is_bound_to_destination_audience() {
        ensure_test_rpc_secret();
        let headers = gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "Ping", None)
            .expect("tonic auth headers should build");

        let error = verify_tonic_rpc_signature("node-b:9000", "/node_service.NodeService/Ping", &headers)
            .expect_err("signature replayed to a different node must fail");
        assert_eq!(error.to_string(), "Invalid RPC v2 signature");
    }

    #[test]
    fn replay_scope_binds_path_epoch_and_random_nonce() {
        ensure_test_rpc_secret();
        let path = "/node_service.NodeService/Ping";
        let mut headers = gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "Ping", None)
            .expect("v2 compatibility headers should build");
        let timestamp = headers
            .get(TIMESTAMP_HEADER)
            .and_then(|value| value.to_str().ok())
            .expect("v2 timestamp")
            .to_string();
        let content_sha256 = headers
            .get(RPC_CONTENT_SHA256_HEADER)
            .and_then(|value| value.to_str().ok())
            .expect("v2 content digest")
            .to_string();
        headers.extend(
            gen_tonic_replay_scope_headers("node-a:9000", path, &timestamp, &content_sha256, tonic_rpc_boot_epoch())
                .expect("replay-scope headers should build"),
        );

        assert!(
            verify_tonic_rpc_signature_with_policy("node-a:9000", path, &headers, false, false, false).is_ok(),
            "the first replay-scoped request must be accepted"
        );
        let replay = verify_tonic_rpc_signature_with_policy("node-a:9000", path, &headers, false, false, false)
            .expect_err("the random replay-scope nonce must be single-use");
        assert_eq!(replay.to_string(), "RPC request replay detected");

        let path_error =
            verify_tonic_replay_scope_signature("node-a:9000", "/node_service.NodeService/SignalService", &headers, None)
                .expect_err("a replay-scoped signature must not move to another method");
        assert_eq!(path_error.to_string(), "Invalid RPC replay scope signature");
    }

    #[test]
    fn replay_scope_consumes_the_body_bound_v2_nonce() {
        ensure_test_rpc_secret();
        let audience = "node-a:9000";
        let path = "/node_service.NodeService/RecoverDeleteTransaction";
        let digest = "a".repeat(64);
        for v3_first in [true, false] {
            let mut headers =
                gen_tonic_signature_headers(audience, "node_service.NodeService", "RecoverDeleteTransaction", Some(&digest))
                    .expect("body-bound v2 headers should build");
            let timestamp = headers[TIMESTAMP_HEADER].to_str().expect("timestamp").to_string();
            headers.extend(
                gen_tonic_replay_scope_headers(audience, path, &timestamp, &digest, tonic_rpc_boot_epoch())
                    .expect("replay-scope headers should build"),
            );
            let mut downgraded = headers.clone();
            for header in [
                RPC_REPLAY_SCOPE_VERSION_HEADER,
                RPC_REPLAY_SCOPE_SIGNATURE_HEADER,
                RPC_REPLAY_SCOPE_NONCE_HEADER,
                RPC_BOOT_EPOCH_HEADER,
            ] {
                downgraded.remove(header);
            }
            let (first, replay) = if v3_first {
                (&headers, &downgraded)
            } else {
                (&downgraded, &headers)
            };
            verify_tonic_rpc_signature_with_policy(audience, path, first, true, false, false)
                .expect("the first delivery must be accepted");
            let error = verify_tonic_rpc_signature_with_policy(audience, path, replay, true, false, false)
                .expect_err("a mutation cannot replay through the other signature generation");
            assert_eq!(error.to_string(), "RPC request replay detected");
        }
    }

    #[test]
    fn replay_scope_rejects_partial_metadata_and_stale_epoch_without_fallback() {
        ensure_test_rpc_secret();
        let path = "/node_service.NodeService/Ping";
        let mut partial = gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "Ping", None)
            .expect("v2 compatibility headers should build");
        partial.insert(RPC_REPLAY_SCOPE_VERSION_HEADER, HeaderValue::from_static(RPC_REPLAY_SCOPE_VERSION_V3));
        let error = verify_tonic_rpc_signature_with_policy("node-a:9000", path, &partial, false, false, false)
            .expect_err("partial replay-scope metadata must never downgrade to v2");
        assert_eq!(error.to_string(), "Missing RPC replay scope signature");

        let timestamp = partial
            .get(TIMESTAMP_HEADER)
            .and_then(|value| value.to_str().ok())
            .expect("v2 timestamp")
            .to_string();
        let content_sha256 = partial
            .get(RPC_CONTENT_SHA256_HEADER)
            .and_then(|value| value.to_str().ok())
            .expect("v2 content digest")
            .to_string();
        let stale_epoch = Uuid::new_v4();
        partial.extend(
            gen_tonic_replay_scope_headers("node-a:9000", path, &timestamp, &content_sha256, stale_epoch)
                .expect("replay-scope headers should build"),
        );
        let stale = verify_tonic_rpc_signature_with_policy("node-a:9000", path, &partial, false, false, false)
            .expect_err("a signature from a prior server boot epoch must be rejected");
        assert_eq!(stale.to_string(), "RPC boot epoch is stale");
    }

    #[test]
    fn replay_scope_strictness_allows_only_authenticated_ping_bootstrap() {
        ensure_test_rpc_secret();
        let mut headers = gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "Ping", None)
            .expect("v2 compatibility headers should build");
        let rejected =
            verify_tonic_rpc_signature_with_policy("node-a:9000", "/node_service.NodeService/Ping", &headers, false, true, false)
                .expect_err("strict replay scope must reject stripped new metadata");
        assert_eq!(rejected.to_string(), "RPC replay-scoped authentication required");

        headers.insert(
            RPC_BOOT_EPOCH_CHALLENGE_HEADER,
            HeaderValue::from_str(&Uuid::new_v4().to_string()).expect("UUID header"),
        );
        assert!(
            verify_tonic_rpc_signature_with_policy("node-a:9000", "/node_service.NodeService/Ping", &headers, false, true, true,)
                .is_ok(),
            "only the signed Ping bootstrap may obtain a new server epoch in strict mode"
        );
    }

    #[test]
    fn replay_scope_strictness_reports_missing_scope_only_to_signed_callers() {
        ensure_test_rpc_secret();
        let path = "/node_service.NodeService/ReadVersion";
        let mut headers = gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "ReadVersion", None)
            .expect("v2 compatibility headers should build");
        let signed = verify_tonic_rpc_signature_with_policy("node-a:9000", path, &headers, false, true, false)
            .expect_err("strict replay scope must reject a signed v2-only request");
        assert_eq!(signed.to_string(), "RPC replay-scoped authentication required");
        assert_eq!(tonic_rpc_auth_failure_reason(&signed), "replay_scope_required");

        // A body-digested v2-only mutation must also verify its v2 HMAC before reporting
        // `replay_scope_required`, without inserting its nonce into the replay cache for a
        // request that is rejected prior to execution.
        let digest = hex_simd::encode_to_string(Sha256::digest(b"strict-body"), hex_simd::AsciiCase::Lower);
        let mutation_path = "/node_service.NodeService/WriteAll";
        let mutation_headers = gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "WriteAll", Some(&digest))
            .expect("body-digested v2 headers should build");
        let mutation_nonce = Uuid::parse_str(
            mutation_headers[RPC_NONCE_HEADER]
                .to_str()
                .expect("v2 nonce header must be ASCII"),
        )
        .expect("body-digested v2 nonce must be a UUID");
        let mutation_rejected =
            verify_tonic_rpc_signature_with_policy("node-a:9000", mutation_path, &mutation_headers, false, true, false)
                .expect_err("strict replay scope must reject a signed body-digested v2-only request");
        assert_eq!(mutation_rejected.to_string(), "RPC replay-scoped authentication required");
        assert!(
            !LOCAL_RPC_NONCE_CACHE
                .lock()
                .expect("nonce cache lock")
                .contains_nonce(&mutation_nonce),
            "rejected replay_scope_required requests must not consume replay-cache slots"
        );

        let cross_method =
            verify_tonic_rpc_signature_with_policy("node-a:9000", "/node_service.NodeService/Ping", &headers, false, true, false)
                .expect_err("a v2 signature bound to another method must not report replay_scope_required");
        assert_eq!(cross_method.to_string(), "Invalid RPC v2 signature");

        let wrong_audience = verify_tonic_rpc_signature_with_policy("node-b:9000", path, &headers, false, true, false)
            .expect_err("a v2 signature bound to another audience must not report replay_scope_required");
        assert_eq!(wrong_audience.to_string(), "Invalid RPC v2 signature");

        headers.insert(RPC_SIGNATURE_V2_HEADER, HeaderValue::from_static("invalid"));
        let forged = verify_tonic_rpc_signature_with_policy("node-a:9000", path, &headers, false, true, false)
            .expect_err("a forged v2 signature must be rejected as invalid_v2_signature");
        assert_eq!(forged.to_string(), "Invalid RPC v2 signature");

        let legacy = gen_signature_headers(TONIC_RPC_PREFIX, &Method::GET).expect("legacy auth headers should build");
        for unsigned_or_legacy in [legacy, HeaderMap::new()] {
            let error = verify_tonic_rpc_signature_with_policy("node-a:9000", path, &unsigned_or_legacy, false, true, false)
                .expect_err("a request without v2 metadata must be rejected as v2_required");
            assert_eq!(error.to_string(), "RPC v2 authentication required");
        }
    }

    #[test]
    fn boot_epoch_response_proof_binds_audience_challenge_and_epoch() {
        ensure_test_rpc_secret();
        let challenge = Uuid::new_v4();
        let headers = tonic_boot_epoch_response_headers("node-a:9000", challenge).expect("proof headers should build");
        let epoch =
            verify_tonic_boot_epoch_response("node-a:9000", challenge, &headers).expect("matching proof headers should verify");
        assert_eq!(epoch, tonic_rpc_boot_epoch());
        assert!(verify_tonic_boot_epoch_response("node-b:9000", challenge, &headers).is_err());
        assert!(verify_tonic_boot_epoch_response("node-a:9000", Uuid::new_v4(), &headers).is_err());
    }

    #[test]
    fn replay_cache_capability_proof_binds_audience_challenge_epoch_and_value() {
        ensure_test_rpc_secret();
        let challenge = Uuid::new_v4();
        let headers = tonic_boot_epoch_response_headers("node-a:9000", challenge).expect("capability headers should build");
        let capabilities = verify_tonic_peer_replay_capabilities_response("node-a:9000", challenge, &headers)
            .expect("matching capability proof should verify");
        assert_eq!(capabilities.boot_epoch, tonic_rpc_boot_epoch());
        assert!(capabilities.dynamic_replay_cache);
        assert!(verify_tonic_peer_replay_capabilities_response("node-b:9000", challenge, &headers).is_err());
        assert!(verify_tonic_peer_replay_capabilities_response("node-a:9000", Uuid::new_v4(), &headers).is_err());

        let mut changed_capability = headers;
        changed_capability.insert(RPC_REPLAY_CACHE_CAPABILITY_HEADER, HeaderValue::from_static("dynamic-replay-cache-v2"));
        assert!(verify_tonic_peer_replay_capabilities_response("node-a:9000", challenge, &changed_capability).is_err());
    }

    #[test]
    fn msgpack_manifest_capability_is_requested_explicitly_and_proved_for_one_epoch() {
        ensure_test_rpc_secret();
        let challenge = Uuid::new_v4();
        let mut request_headers = HeaderMap::new();
        assert!(!tonic_msgpack_manifest_capability_requested(&request_headers));
        request_headers.insert(
            RPC_MSGPACK_MANIFEST_CAPABILITY_REQUEST_HEADER,
            HeaderValue::from_static(RPC_MSGPACK_MANIFEST_CAPABILITY_V1),
        );
        assert!(tonic_msgpack_manifest_capability_requested(&request_headers));
        request_headers.insert(
            RPC_MSGPACK_MANIFEST_CAPABILITY_REQUEST_HEADER,
            HeaderValue::from_static("msgpack-compat-manifest-v2"),
        );
        assert!(!tonic_msgpack_manifest_capability_requested(&request_headers));

        let legacy_headers = tonic_boot_epoch_response_headers("node-a:9000", challenge).expect("legacy capability headers");
        let legacy = verify_tonic_peer_msgpack_capabilities_response("node-a:9000", challenge, &legacy_headers)
            .expect("authenticated response without msgpack capability");
        assert_eq!(legacy.boot_epoch, tonic_rpc_boot_epoch());
        assert!(!legacy.msgpack_compat_manifest);

        let headers = tonic_boot_epoch_response_headers_with_msgpack_capability("node-a:9000", challenge, true)
            .expect("msgpack capability headers");
        let capability = verify_tonic_peer_msgpack_capabilities_response("node-a:9000", challenge, &headers)
            .expect("matching msgpack capability proof");
        assert_eq!(capability.boot_epoch, tonic_rpc_boot_epoch());
        assert!(capability.msgpack_compat_manifest);
        assert!(verify_tonic_peer_msgpack_capabilities_response("node-b:9000", challenge, &headers).is_err());
        assert!(verify_tonic_peer_msgpack_capabilities_response("node-a:9000", Uuid::new_v4(), &headers).is_err());

        let mut changed_capability = headers.clone();
        changed_capability.insert(
            RPC_MSGPACK_MANIFEST_CAPABILITY_HEADER,
            HeaderValue::from_static("msgpack-compat-manifest-v2"),
        );
        assert!(verify_tonic_peer_msgpack_capabilities_response("node-a:9000", challenge, &changed_capability).is_err());
        let mut forged_proof = headers;
        forged_proof.insert(RPC_MSGPACK_MANIFEST_CAPABILITY_PROOF_HEADER, HeaderValue::from_static("forged"));
        assert!(verify_tonic_peer_msgpack_capabilities_response("node-a:9000", challenge, &forged_proof).is_err());
        let mut missing_proof = forged_proof.clone();
        missing_proof.remove(RPC_MSGPACK_MANIFEST_CAPABILITY_PROOF_HEADER);
        assert!(verify_tonic_peer_msgpack_capabilities_response("node-a:9000", challenge, &missing_proof).is_err());
        let mut missing_value = forged_proof;
        missing_value.remove(RPC_MSGPACK_MANIFEST_CAPABILITY_HEADER);
        assert!(verify_tonic_peer_msgpack_capabilities_response("node-a:9000", challenge, &missing_value).is_err());
    }

    #[test]
    fn tonic_rpc_auth_failure_reason_maps_security_relevant_errors() {
        for (message, reason) in [
            ("Invalid RPC v2 signature", "invalid_v2_signature"),
            ("RPC replay-scoped authentication required", "replay_scope_required"),
            ("Missing RPC replay scope signature", "missing_replay_scope_signature"),
            ("RPC boot epoch is stale", "stale_boot_epoch"),
            ("RPC request replay detected", "replay_detected"),
            ("Request timestamp expired", "timestamp_expired"),
            ("Missing RPC content SHA-256", "missing_content_sha256"),
            ("Invalid RPC content SHA-256", "invalid_content_sha256"),
            ("Invalid put_file auth trailer length", "invalid_put_file_auth_trailer_length"),
            ("Invalid put_file auth trailer", "invalid_put_file_auth_trailer"),
        ] {
            assert_eq!(
                tonic_rpc_auth_failure_reason(&std::io::Error::other(message)),
                reason,
                "message {message:?} should map to a stable low-cardinality reason"
            );
        }
    }

    #[test]
    fn tonic_rpc_auth_failure_reason_falls_back_for_unclassified_errors() {
        assert_eq!(tonic_rpc_auth_failure_reason(&std::io::Error::other("opaque failure")), "unknown");
    }

    #[test]
    fn malformed_v2_auth_does_not_downgrade_to_valid_legacy_signature() {
        ensure_test_rpc_secret();
        let mut headers = gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "Ping", None)
            .expect("tonic auth headers should build");
        headers.insert(RPC_SIGNATURE_V2_HEADER, HeaderValue::from_static("invalid"));

        assert!(
            verify_rpc_signature(TONIC_RPC_PREFIX, &Method::GET, &headers).is_ok(),
            "the compatibility signature should remain valid for old servers"
        );
        let error = verify_tonic_rpc_signature("node-a:9000", "/node_service.NodeService/Ping", &headers)
            .expect_err("new servers must not downgrade malformed v2 auth");
        assert_eq!(error.to_string(), "Invalid RPC v2 signature");
    }

    // The `rpc_v1_fallback_counter` serial group covers every test that drives (or asserts on) the
    // process-global v1-fallback counter, so exact-delta assertions cannot race with each other.
    #[test]
    #[serial_test::serial(rpc_v1_fallback_counter)]
    fn legacy_tonic_signature_remains_accepted_during_rolling_upgrade() {
        ensure_test_rpc_secret();
        let headers = gen_signature_headers(TONIC_RPC_PREFIX, &Method::GET).expect("legacy auth headers should build");

        assert!(verify_tonic_rpc_signature("node-a:9000", "/node_service.NodeService/Ping", &headers).is_ok());
    }

    #[test]
    #[serial_test::serial(rpc_v1_fallback_counter)]
    fn accepted_legacy_fallback_increments_v1_fallback_counter() {
        ensure_test_rpc_secret();
        let headers = gen_signature_headers(TONIC_RPC_PREFIX, &Method::GET).expect("legacy auth headers should build");
        let before = global_internode_metrics().snapshot().signature_v1_fallback_total;

        assert!(
            verify_tonic_rpc_signature_with_strictness("node-a:9000", "/node_service.NodeService/Ping", &headers, false).is_ok(),
            "a legacy-only peer must keep authenticating while the strict gate is off"
        );

        let after = global_internode_metrics().snapshot().signature_v1_fallback_total;
        assert_eq!(
            after,
            before + 1,
            "an accepted legacy-only request must increment the v1 fallback counter exactly once"
        );
    }

    #[test]
    #[serial_test::serial(rpc_v1_fallback_counter)]
    fn rejected_legacy_fallback_does_not_count_as_v1_fallback() {
        ensure_test_rpc_secret();
        // Legacy-shaped headers with a forged signature: the fallback path runs but must reject,
        // and a rejected request is not a rollout-convergence signal.
        let mut headers = HeaderMap::new();
        let now = OffsetDateTime::now_utc().unix_timestamp();
        headers.insert(SIGNATURE_HEADER, HeaderValue::from_static("not-a-real-signature"));
        headers.insert(TIMESTAMP_HEADER, HeaderValue::from_str(&now.to_string()).unwrap());
        let before = global_internode_metrics().snapshot().signature_v1_fallback_total;

        assert!(
            verify_tonic_rpc_signature_with_strictness("node-a:9000", "/node_service.NodeService/Ping", &headers, false).is_err(),
            "a forged legacy signature must still be rejected"
        );

        let after = global_internode_metrics().snapshot().signature_v1_fallback_total;
        assert_eq!(after, before, "a rejected legacy request must not count as an accepted fallback");
    }

    #[test]
    #[serial_test::serial(rpc_v1_fallback_counter)]
    fn strict_gate_rejects_legacy_only_auth_but_keeps_v2() {
        ensure_test_rpc_secret();
        let legacy = gen_signature_headers(TONIC_RPC_PREFIX, &Method::GET).expect("legacy auth headers should build");
        let before = global_internode_metrics().snapshot().signature_v1_fallback_total;
        let error = verify_tonic_rpc_signature_with_strictness("node-a:9000", "/node_service.NodeService/Ping", &legacy, true)
            .expect_err("strict mode must reject legacy-only authentication");
        assert_eq!(error.to_string(), "RPC v2 authentication required");

        let v2 = gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "Ping", None)
            .expect("tonic auth headers should build");
        assert!(
            verify_tonic_rpc_signature_with_strictness("node-a:9000", "/node_service.NodeService/Ping", &v2, true).is_ok(),
            "strict mode must keep accepting v2-authenticated peers"
        );
        let after = global_internode_metrics().snapshot().signature_v1_fallback_total;
        assert_eq!(after, before, "neither a strict rejection nor a v2 acceptance is a legacy fallback");
    }

    #[test]
    #[serial_test::serial(rpc_v1_fallback_counter)]
    fn strict_gate_default_posture_is_fail_open_legacy_accept() {
        ensure_test_rpc_secret();
        // The public entry point resolves strictness from the environment, whose compile-time
        // default is pinned to false in `rustfs_config`. A legacy-only peer therefore keeps
        // authenticating through the default build with no configuration at all.
        let headers = gen_signature_headers(TONIC_RPC_PREFIX, &Method::GET).expect("legacy auth headers should build");
        assert!(
            verify_tonic_rpc_signature_with_strictness(
                "node-a:9000",
                "/node_service.NodeService/Ping",
                &headers,
                rustfs_config::DEFAULT_INTERNODE_RPC_SIGNATURE_STRICT,
            )
            .is_ok(),
            "the default strict posture must accept legacy-only peers"
        );
    }

    #[test]
    fn body_bound_tonic_request_rejects_replay_and_body_tampering() {
        ensure_test_rpc_secret();
        let body = b"heal-control-request";
        let mut request = tonic::Request::new(());
        set_tonic_canonical_body_digest(&mut request, body).expect("canonical body digest should be attached");
        let content_sha256 = request
            .metadata()
            .get(RPC_CONTENT_SHA256_HEADER)
            .and_then(|value| value.to_str().ok());
        let headers =
            gen_tonic_signature_headers("node-a:9000", "node_service.HealControlService", "HealControl", content_sha256)
                .expect("body-bound auth headers should build");
        request.metadata_mut().as_mut().extend(headers.clone());

        assert!(verify_tonic_rpc_signature("node-a:9000", "/node_service.HealControlService/HealControl", &headers).is_ok());
        let replay = verify_tonic_rpc_signature("node-a:9000", "/node_service.HealControlService/HealControl", &headers)
            .expect_err("reusing a body-bound nonce must fail");
        assert_eq!(replay.to_string(), "RPC request replay detected");
        assert!(verify_tonic_canonical_body_digest(&request, body).is_ok());
        let tampered = verify_tonic_canonical_body_digest(&request, b"different-body")
            .expect_err("a different canonical request body must fail");
        assert_eq!(tampered.to_string(), "RPC content SHA-256 mismatch");
    }

    #[test]
    fn put_file_auth_trailer_binds_url_nonce_and_body_digest() {
        ensure_test_rpc_secret();
        let url = concat!(
            "/rustfs/rpc/put_file_stream?disk=disk-a&volume=bucket&path=object%2Fpart.1",
            "&append=false&size=11&put_file_auth=digest-trailer-v1&put_file_nonce=11111111-2222-4333-8444-555555555555"
        );
        let nonce = Uuid::parse_str("11111111-2222-4333-8444-555555555555").expect("nonce");
        let body_sha256 = hex_simd::encode_to_string(Sha256::digest(b"hello world"), hex_simd::AsciiCase::Lower);
        let trailer = build_put_file_auth_trailer(url, &Method::PUT, nonce, &body_sha256).expect("trailer should build");

        assert_eq!(trailer.len(), PUT_FILE_AUTH_TRAILER_LEN);
        let verified = verify_put_file_auth_trailer(url, &Method::PUT, nonce, &trailer).expect("trailer should verify");
        assert_eq!(verified, body_sha256);

        let different_url = url.replace("size=11", "size=12");
        let err = verify_put_file_auth_trailer(&different_url, &Method::PUT, nonce, &trailer)
            .expect_err("trailer must bind the signed URL");
        assert_eq!(err.to_string(), "Invalid put_file auth trailer");

        let err =
            verify_put_file_auth_trailer(url, &Method::PUT, Uuid::new_v4(), &trailer).expect_err("trailer must bind the nonce");
        assert_eq!(err.to_string(), "Invalid put_file auth trailer");

        let mut tampered = trailer;
        tampered[PUT_FILE_AUTH_TRAILER_MAGIC.len()] = b'0';
        let err =
            verify_put_file_auth_trailer(url, &Method::PUT, nonce, &tampered).expect_err("trailer must bind the digest bytes");
        assert_eq!(err.to_string(), "Invalid put_file auth trailer");
    }

    #[test]
    fn put_file_capability_proof_binds_challenge_epoch_and_version() {
        ensure_test_rpc_secret();
        let challenge = Uuid::parse_str("11111111-2222-4333-8444-555555555555").expect("challenge");
        let server_epoch = Uuid::parse_str("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee").expect("server epoch");
        let proof = sign_put_file_capability(challenge, server_epoch, PUT_FILE_CAPABILITY_VERSION)
            .expect("capability proof should build");

        assert!(verify_put_file_capability(challenge, server_epoch, PUT_FILE_CAPABILITY_VERSION, &proof).is_ok());
        assert!(verify_put_file_capability(Uuid::new_v4(), server_epoch, PUT_FILE_CAPABILITY_VERSION, &proof).is_err());
        assert!(verify_put_file_capability(challenge, Uuid::new_v4(), PUT_FILE_CAPABILITY_VERSION, &proof).is_err());
        assert!(verify_put_file_capability(challenge, server_epoch, PUT_FILE_CAPABILITY_VERSION + 1, &proof).is_err());
    }

    #[test]
    fn tier_mutation_rpc_contract_requires_method_bound_v2_body_digest() {
        ensure_test_rpc_secret();
        let mutation_id = uuid::uuid!("12345678-1234-5678-9abc-def012345678");
        let body = rustfs_protos::canonical_tier_mutation_rpc_body(
            rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION,
            rustfs_protos::TierMutationRpcPhase::Prepare,
            mutation_id,
            b"canonical-tier-mutation-prepare",
        )
        .expect("small tier mutation body should encode");
        let mut request = tonic::Request::new(());
        set_tonic_canonical_body_digest(&mut request, &body).expect("canonical body digest should be attached");
        let content_sha256 = request
            .metadata()
            .get(RPC_CONTENT_SHA256_HEADER)
            .and_then(|value| value.to_str().ok());
        let headers = gen_tonic_signature_headers(
            "node-a:9000",
            "node_service.TierMutationControlService",
            "PrepareTierMutation",
            content_sha256,
        )
        .expect("body-bound tier mutation auth headers should build");
        request.metadata_mut().as_mut().extend(headers.clone());

        assert!(
            verify_tonic_rpc_signature("node-a:9000", "/node_service.TierMutationControlService/PrepareTierMutation", &headers)
                .is_ok(),
            "tier mutation RPC signature must bind destination, service, method, nonce, and body digest"
        );
        let method_replay =
            verify_tonic_rpc_signature("node-a:9000", "/node_service.TierMutationControlService/CommitTierMutation", &headers)
                .expect_err("prepare auth must not replay to commit");
        assert_eq!(method_replay.to_string(), "Invalid RPC v2 signature");
        let service_replay = verify_tonic_rpc_signature("node-a:9000", "/node_service.NodeService/PrepareTierMutation", &headers)
            .expect_err("tier mutation auth must not replay to the legacy node service path");
        assert_eq!(service_replay.to_string(), "Invalid RPC v2 signature");
        let tampered_body = rustfs_protos::canonical_tier_mutation_rpc_body(
            rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION,
            rustfs_protos::TierMutationRpcPhase::Commit,
            mutation_id,
            b"canonical-tier-mutation-prepare",
        )
        .expect("small tier mutation body should encode");
        let tampered =
            verify_tonic_canonical_body_digest(&request, &tampered_body).expect_err("commit body must not match prepare digest");
        assert_eq!(tampered.to_string(), "RPC content SHA-256 mismatch");
    }

    #[test]
    fn partial_v2_metadata_fails_closed() {
        ensure_test_rpc_secret();
        let mut headers = gen_signature_headers(TONIC_RPC_PREFIX, &Method::GET).expect("legacy auth headers should build");
        headers.insert(RPC_AUTH_VERSION_HEADER, HeaderValue::from_static(RPC_AUTH_VERSION_V2));

        let error = verify_tonic_rpc_signature("node-a:9000", "/node_service.NodeService/Ping", &headers)
            .expect_err("partial v2 metadata must not fall back to legacy auth");
        assert_eq!(error.to_string(), "Missing RPC v2 signature");
    }

    #[test]
    fn canonical_mutation_digest_rejects_legacy_only_auth() {
        let mut request = tonic::Request::new(());
        set_tonic_canonical_body_digest(&mut request, b"heal-control-v1\0start").expect("canonical digest should be attached");

        let error = verify_tonic_canonical_body_digest(&request, b"heal-control-v1\0start")
            .expect_err("mutation body verification must also require v2 auth");
        assert_eq!(error.to_string(), "RPC mutation requires v2 authentication");
    }

    #[test]
    fn tonic_rpc_metric_operation_classifies_get_hot_path_methods() {
        assert_eq!(
            tonic_rpc_metric_operation("/node_service.NodeService/ReadAll"),
            INTERNODE_OPERATION_GRPC_READ_ALL
        );
        assert_eq!(
            tonic_rpc_metric_operation("/node_service.NodeService/ReadMultiple"),
            INTERNODE_OPERATION_GRPC_READ_MULTIPLE
        );
        assert_eq!(
            tonic_rpc_metric_operation("/node_service.NodeService/ReadVersion"),
            INTERNODE_OPERATION_GRPC_READ_VERSION
        );
        assert_eq!(
            tonic_rpc_metric_operation("/node_service.NodeService/BatchReadVersion"),
            INTERNODE_OPERATION_GRPC_BATCH_READ_VERSION
        );
        assert_eq!(
            tonic_rpc_metric_operation("/node_service.NodeService/WriteAll"),
            INTERNODE_OPERATION_GRPC_WRITE_ALL
        );
        assert_eq!(
            tonic_rpc_metric_operation("/node_service.NodeService/WriteFormatControl"),
            INTERNODE_OPERATION_GRPC_WRITE_ALL
        );
        assert_eq!(
            tonic_rpc_metric_operation("/node_service.NodeService/CompareAndUpdateFile"),
            INTERNODE_OPERATION_GRPC_COMPARE_AND_UPDATE_FILE
        );
        assert_eq!(
            tonic_rpc_metric_operation("/node_service.NodeService/Lock"),
            INTERNODE_OPERATION_GRPC_LOCK
        );
        assert_eq!(
            tonic_rpc_metric_operation("/node_service.NodeService/UnLock"),
            INTERNODE_OPERATION_GRPC_UNLOCK
        );
        assert_eq!(
            tonic_rpc_metric_operation("/node_service.NodeService/LockBatch"),
            INTERNODE_OPERATION_GRPC_LOCK_BATCH
        );
        assert_eq!(
            tonic_rpc_metric_operation("/node_service.NodeService/UnLockBatch"),
            INTERNODE_OPERATION_GRPC_UNLOCK_BATCH
        );
        assert_eq!(
            tonic_rpc_metric_operation("/node_service.NodeService/Refresh"),
            INTERNODE_OPERATION_GRPC_REFRESH
        );
        assert_eq!(
            tonic_rpc_metric_operation("/node_service.NodeService/ForceUnLock"),
            INTERNODE_OPERATION_GRPC_FORCE_UNLOCK
        );
        assert_eq!(
            tonic_rpc_metric_operation("/node_service.NodeService/SignalService"),
            INTERNODE_OPERATION_GRPC_OTHER
        );
        assert_eq!(tonic_rpc_metric_operation("not-a-grpc-path"), INTERNODE_OPERATION_GRPC_OTHER);
    }

    #[test]
    fn replay_cache_preserves_explicit_count_compatibility_without_an_auto_budget() {
        for capacity in [1, 16_777_216, usize::MAX] {
            let decision = replay_cache_capacity_decision(
                rustfs_utils::EnvParseOutcome::Parsed(capacity),
                2,
                Some(512 * 1024 * 1024),
                Some(MemoryBasis::Cgroup),
            );
            let default = rustfs_config::DEFAULT_INTERNODE_RPC_REPLAY_CACHE_CAPACITY;
            assert_eq!(decision.capacity, capacity.max(default));
            assert_eq!(
                decision.source,
                if capacity < default {
                    ReplayCacheCapacitySource::EnvClampedToDefault
                } else {
                    ReplayCacheCapacitySource::Env
                }
            );
            assert_eq!(decision.memory_budget_bytes, None);
        }
        let zero = replay_cache_capacity_decision(rustfs_utils::EnvParseOutcome::Parsed(0), 2, None, None);
        assert_eq!(zero.capacity, rustfs_config::DEFAULT_INTERNODE_RPC_REPLAY_CACHE_CAPACITY);
        assert_eq!(zero.source, ReplayCacheCapacitySource::EnvClampedToDefault);
    }

    #[test]
    fn replay_cache_auto_admission_uses_memory_without_cpu_or_32m_limits() {
        for memory in [128_u64, 512, 2800, 8192, 32_768, 524_288] {
            let memory = memory * 1024 * 1024;
            let a =
                replay_cache_capacity_decision(rustfs_utils::EnvParseOutcome::Absent, 1, Some(memory), Some(MemoryBasis::Cgroup));
            let b = replay_cache_capacity_decision(
                rustfs_utils::EnvParseOutcome::Absent,
                128,
                Some(memory),
                Some(MemoryBasis::Cgroup),
            );
            assert_eq!(a.capacity, b.capacity);
            assert_eq!(a.memory_budget_bytes, Some(replay_cache_memory_budget(memory)));
            assert_eq!(
                u64::try_from(a.capacity).expect("capacity") * 16,
                replay_cache_memory_budget(memory).saturating_sub(REPLAY_CACHE_METADATA_BYTES) / 16 * 16
            );
            assert_eq!(a.source, ReplayCacheCapacitySource::Auto);
        }
        let tiny = replay_cache_capacity_decision(
            rustfs_utils::EnvParseOutcome::Absent,
            128,
            Some(16 * 1024 * 1024),
            Some(MemoryBasis::Cgroup),
        );
        assert!(
            tiny.capacity < rustfs_config::DEFAULT_INTERNODE_RPC_REPLAY_CACHE_CAPACITY,
            "a historical floor must not exceed the detected memory budget"
        );
        let large = replay_cache_capacity_decision(
            rustfs_utils::EnvParseOutcome::Absent,
            1,
            Some(512 * 1024_u64.pow(3)),
            Some(MemoryBasis::Cgroup),
        );
        assert!(large.capacity > 33_554_432, "a fixed historical count is not a memory limit");
    }

    #[test]
    fn replay_cache_unknown_memory_retains_a_bounded_fallback() {
        let decision = replay_cache_capacity_decision(rustfs_utils::EnvParseOutcome::Invalid, 128, None, None);
        assert_eq!(decision.capacity, rustfs_config::DEFAULT_INTERNODE_RPC_REPLAY_CACHE_CAPACITY);
        assert_eq!(decision.source, ReplayCacheCapacitySource::AutoInvalidEnv);
        assert_eq!(decision.memory_budget_bytes, None);
        assert_eq!(replay_cache_memory_budget(u64::MAX), u64::MAX / 100 * 13 + u64::MAX % 100 * 13 / 100);
    }

    fn check_test_nonce_record(cache: &mut RpcNonceCache, record: RpcNonceRecord<'_>) -> std::io::Result<()> {
        let (result, metrics) = cache.check_and_record(record);
        publish_nonce_cache_metrics(metrics);
        result
    }

    fn check_test_nonce_record_with_metrics<'a>(
        cache: &mut RpcNonceCache,
        record: RpcNonceRecord<'a>,
    ) -> (std::io::Result<()>, Option<RpcNonceCacheMetrics<'a>>) {
        cache.check_and_record(record)
    }

    fn test_nonce_record(
        nonce: Uuid,
        signed_at: i64,
        now: Instant,
        wall_time: i64,
        _expires_at: Instant,
        capacity: usize,
    ) -> RpcNonceRecord<'static> {
        RpcNonceRecord {
            nonce,
            compatibility_nonce: None,
            signed_at,
            wall_time,
            now,
            capacity,
            memory_budget_bytes: None,
            peer: None,
            metric_scope: RpcReplayCacheMetricScope {
                operation: INTERNODE_OPERATION_GRPC_READ_ALL,
                backend: INTERNODE_TRANSPORT_BACKEND_GRPC,
                rpc_path: "/node_service.NodeService/ReadAll",
            },
        }
    }

    #[test]
    fn nonce_pair_count_admission_is_atomic_and_recovers_after_expiration() {
        let now = Instant::now();
        let mut cache = RpcNonceCache::default();
        cache
            .check_and_record(test_nonce_record(Uuid::from_u128(1), 1000, now, 1000, now, 2))
            .0
            .expect("existing identity");
        let mut pair = test_nonce_record(Uuid::from_u128(2), 1000, now, 1000, now, 2);
        pair.compatibility_nonce = Some(Uuid::from_u128(3));
        let (result, metrics) = cache.check_and_record(pair);
        assert!(rpc_auth_is_resource_exhausted(
            &result.expect_err("one remaining slot cannot admit a pair")
        ));
        assert_eq!(cache.entries, 1);
        assert!(!cache.contains_nonce(&pair.nonce));
        assert!(!cache.contains_nonce(&pair.compatibility_nonce.expect("alias")));
        assert_eq!(metrics.expect("rejection metrics").recorded, 0);
        pair.signed_at = 1301;
        pair.wall_time = 1301;
        pair.now += REPLAY_CACHE_RETENTION;
        let (result, metrics) = cache.check_and_record(pair);
        result.expect("expired history releases both required slots");
        assert_eq!(cache.entries, 2);
        assert_eq!(metrics.expect("success metrics").recorded, 2);
        assert!(cache.contains_nonce(&pair.nonce));
        assert!(cache.contains_nonce(&pair.compatibility_nonce.expect("alias")));
    }

    #[test]
    fn nonce_pair_reserves_the_growth_peak_before_consuming_either_identity() {
        let now = Instant::now();
        let mut cache = RpcNonceCache::default();
        for nonce in 1..=2 {
            let mut record = test_nonce_record(Uuid::from_u128(nonce), 1000, now, 1000, now, 10);
            record.memory_budget_bytes = Some(REPLAY_CACHE_METADATA_BYTES + 1000);
            cache.check_and_record(record).0.expect("small table");
        }
        let bytes = cache.table_bytes;
        let mut pair = test_nonce_record(Uuid::from_u128(3), 1000, now, 1000, now, 10);
        pair.compatibility_nonce = Some(Uuid::from_u128(4));
        pair.memory_budget_bytes = Some(REPLAY_CACHE_METADATA_BYTES + 1000);
        let error = cache
            .check_and_record(pair)
            .0
            .expect_err("the first identity fits the old table but the complete pair needs growth");
        assert_eq!(tonic_rpc_auth_failure_reason(&error), "replay_cache_memory");
        assert_eq!(cache.entries, 2);
        assert_eq!(cache.table_bytes, bytes);
        assert!(!cache.contains_nonce(&pair.nonce));
        assert!(!cache.contains_nonce(&pair.compatibility_nonce.expect("alias")));
    }

    #[test]
    fn nonce_pair_replay_or_duplicate_does_not_consume_a_fresh_identity() {
        let now = Instant::now();
        let mut cache = RpcNonceCache::default();
        let mut pair = test_nonce_record(Uuid::from_u128(1), 1000, now, 1000, now, 10);
        pair.compatibility_nonce = Some(pair.nonce);
        assert_eq!(
            cache
                .check_and_record(pair)
                .0
                .expect_err("duplicate aliases are not a valid pair")
                .to_string(),
            "RPC request replay detected"
        );
        assert!(cache.signed_times.is_empty());
        pair.compatibility_nonce = Some(Uuid::from_u128(2));
        cache.check_and_record(pair).0.expect("first complete pair");
        pair.nonce = Uuid::from_u128(3);
        assert_eq!(
            cache
                .check_and_record(pair)
                .0
                .expect_err("a consumed v2 alias must reject the whole new pair")
                .to_string(),
            "RPC request replay detected"
        );
        assert_eq!(cache.entries, 2);
        assert!(!cache.contains_nonce(&pair.nonce));
    }

    #[test]
    fn concurrent_nonce_pairs_admit_one_complete_request_without_partial_reservations() {
        let now = Instant::now();
        let cache = std::sync::Mutex::new(RpcNonceCache::default());
        let outcomes = std::thread::scope(|scope| {
            let mut joins = Vec::new();
            for index in 0..16 {
                let cache = &cache;
                joins.push(scope.spawn(move || {
                    let mut pair = test_nonce_record(Uuid::from_u128(100 + index * 2), 1000, now, 1000, now, 2);
                    pair.compatibility_nonce = Some(Uuid::from_u128(101 + index * 2));
                    let accepted = cache.lock().expect("cache lock").check_and_record(pair).0.is_ok();
                    (pair, accepted)
                }));
            }
            joins
                .into_iter()
                .map(|join| join.join().expect("admission task"))
                .collect::<Vec<_>>()
        });
        assert_eq!(outcomes.iter().filter(|(_, accepted)| *accepted).count(), 1);
        let cache = cache.lock().expect("final cache state");
        assert_eq!(cache.entries, 2);
        for (pair, accepted) in outcomes {
            assert_eq!(cache.contains_nonce(&pair.nonce), accepted);
            assert_eq!(cache.contains_nonce(&pair.compatibility_nonce.expect("alias")), accepted);
        }
    }

    #[test]
    fn malformed_compatibility_signature_does_not_consume_valid_replay_scope() {
        ensure_test_rpc_secret();
        let audience = "atomic-admission-test:9000";
        let path = "/node_service.NodeService/ReadAll";
        let body = "cd".repeat(32);
        let mut headers = gen_tonic_signature_headers(audience, "node_service.NodeService", "ReadAll", Some(&body))
            .expect("body-bound v2 authorization");
        let timestamp = headers[TIMESTAMP_HEADER].to_str().expect("timestamp").to_owned();
        headers.extend(
            gen_tonic_replay_scope_headers(audience, path, &timestamp, &body, tonic_rpc_boot_epoch()).expect("v3 authorization"),
        );
        let mut malformed = headers.clone();
        malformed.insert(RPC_SIGNATURE_V2_HEADER, HeaderValue::from_static("invalid"));
        assert_eq!(
            verify_tonic_rpc_signature(audience, path, &malformed)
                .expect_err("malformed alias must be rejected")
                .to_string(),
            "Invalid RPC v2 signature"
        );
        verify_tonic_rpc_signature(audience, path, &headers)
            .expect("a failed signature check must not consume either valid authorization");
        assert_eq!(
            verify_tonic_rpc_signature(audience, path, &headers)
                .expect_err("the valid request remains single-use")
                .to_string(),
            "RPC request replay detected"
        );
    }

    #[test]
    fn timestamp_bucket_identity_requires_a_fresh_valid_signature() {
        ensure_test_rpc_secret();
        let audience = "time-bucket-test:9000";
        let service = "node_service.NodeService";
        let method = "ReadAll";
        let path = "/node_service.NodeService/ReadAll";
        let body = "ab".repeat(32);
        for replay_scoped in [false, true] {
            let mut headers = gen_tonic_signature_headers(audience, service, method, Some(&body)).expect("body-bound v2 headers");
            let first_time = headers[TIMESTAMP_HEADER].to_str().expect("time").to_owned();
            if replay_scoped {
                headers.extend(
                    gen_tonic_replay_scope_headers(audience, path, &first_time, &body, tonic_rpc_boot_epoch())
                        .expect("v3 headers"),
                );
            }
            verify_tonic_rpc_signature(audience, path, &headers).expect("first authorization");
            let second_time = (first_time.parse::<i64>().expect("numeric time") + 1).to_string();
            headers.insert(TIMESTAMP_HEADER, HeaderValue::from_str(&second_time).expect("new time header"));
            assert!(
                verify_tonic_rpc_signature(audience, path, &headers).is_err(),
                "a captured authorization cannot be moved to another bucket without signing it again"
            );
            let secret = get_shared_secret().expect("test signing key");
            let signature = generate_signature_v2(
                &secret,
                SignatureV2Scope {
                    background: false,
                    audience,
                    service,
                    rpc_method: method,
                    timestamp: &second_time,
                    nonce: headers[RPC_NONCE_HEADER].to_str().expect("nonce"),
                    content_sha256: &body,
                },
            )
            .expect("fresh v2 authorization");
            headers.insert(RPC_SIGNATURE_V2_HEADER, HeaderValue::from_str(&signature).expect("new v2 MAC"));
            if replay_scoped {
                let nonce = headers[RPC_REPLAY_SCOPE_NONCE_HEADER]
                    .to_str()
                    .expect("v3 nonce")
                    .parse()
                    .expect("UUID");
                let signature = generate_replay_scope_signature(
                    &secret,
                    ReplayScope {
                        background: false,
                        audience,
                        path,
                        timestamp: &second_time,
                        nonce,
                        content_sha256: &body,
                        boot_epoch: tonic_rpc_boot_epoch(),
                    },
                )
                .expect("fresh v3 authorization");
                headers.insert(RPC_REPLAY_SCOPE_SIGNATURE_HEADER, HeaderValue::from_str(&signature).expect("new v3 MAC"));
            }
            verify_tonic_rpc_signature(audience, path, &headers).expect("independently signed time is a new authorization");
            assert_eq!(
                verify_tonic_rpc_signature(audience, path, &headers)
                    .expect_err("new authorization remains single-use")
                    .to_string(),
                "RPC request replay detected"
            );
            if replay_scoped {
                headers.remove(RPC_REPLAY_SCOPE_VERSION_HEADER);
                headers.remove(RPC_REPLAY_SCOPE_SIGNATURE_HEADER);
                headers.remove(RPC_REPLAY_SCOPE_NONCE_HEADER);
                headers.remove(RPC_BOOT_EPOCH_HEADER);
                assert_eq!(
                    verify_tonic_rpc_signature(audience, path, &headers)
                        .expect_err("stripping v3 must not resurrect its consumed v2 alias")
                        .to_string(),
                    "RPC request replay detected"
                );
            }
        }
    }

    #[test]
    fn replay_resource_classification_preserves_identity_failures() {
        for source in [
            RpcReplayCacheAdmissionError::Capacity,
            RpcReplayCacheAdmissionError::MemoryBudget,
        ] {
            assert!(rpc_auth_is_resource_exhausted(&std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                source
            )));
        }
        assert!(rpc_auth_is_resource_exhausted(&std::io::Error::new(
            std::io::ErrorKind::OutOfMemory,
            hashbrown::TryReserveError::CapacityOverflow
        )));
        for error in [
            std::io::Error::other("RPC request replay detected"),
            std::io::Error::new(std::io::ErrorKind::WouldBlock, "unrelated failure"),
            std::io::Error::new(std::io::ErrorKind::OutOfMemory, "unrelated failure"),
        ] {
            assert!(!rpc_auth_is_resource_exhausted(&error));
        }
    }

    #[test]
    fn nonce_cache_releases_expired_timestamp_capacity_without_allowing_clock_rollback_replay() {
        let now = Instant::now();
        let expiry = now + REPLAY_CACHE_RETENTION;
        let later = now + Duration::from_secs(302);
        let nonce = Uuid::new_v4();
        let replacement = Uuid::new_v4();
        let mut cache = RpcNonceCache::default();
        cache
            .check_and_record(test_nonce_record(nonce, 1_000, now, 1_000, expiry, 1))
            .0
            .expect("record initial nonce");

        let boundary = cache
            .check_and_record(test_nonce_record(nonce, 1_000, later, 1_300, later + REPLAY_CACHE_RETENTION, 1))
            .0
            .expect_err("a signature at the inclusive freshness boundary must remain protected");
        assert_eq!(boundary.to_string(), "RPC request replay detected");
        cache
            .check_and_record(test_nonce_record(replacement, 1_302, later, 1_302, later + REPLAY_CACHE_RETENTION, 1))
            .0
            .expect("an expired signature must release bounded cache capacity");
        assert!(!cache.contains_nonce(&nonce));
        assert!(cache.contains_nonce(&replacement));

        let rollback = cache
            .check_and_record(test_nonce_record(nonce, 1_000, later, 1_000, later + REPLAY_CACHE_RETENTION, 1))
            .0
            .expect_err("clock rollback must not resurrect an evicted signature");
        assert_eq!(rollback.to_string(), "RPC request timestamp expired after clock regression");
    }

    #[test]
    fn nonce_cache_keeps_future_timestamp_reserved_until_its_full_validity_window_closes() {
        let now = Instant::now();
        let expiry = now + REPLAY_CACHE_RETENTION;
        let later = now + Duration::from_secs(302);
        let nonce = Uuid::new_v4();
        let mut cache = RpcNonceCache::default();
        cache
            .check_and_record(test_nonce_record(nonce, 1_300, now, 1_000, expiry, 1))
            .0
            .expect("record nonce signed at maximum allowed forward skew");
        let replay = cache
            .check_and_record(test_nonce_record(nonce, 1_300, later, 1_302, later + REPLAY_CACHE_RETENTION, 1))
            .0
            .expect_err("monotonic expiry must not remove a still-valid future signature");
        assert_eq!(replay.to_string(), "RPC request replay detected");
        let full = cache
            .check_and_record(test_nonce_record(Uuid::new_v4(), 1_302, later, 1_302, later + REPLAY_CACHE_RETENTION, 1))
            .0
            .expect_err("a still-valid nonce must continue consuming capacity");
        assert_eq!(full.to_string(), "RPC replay cache capacity exceeded");
        let expired = now + Duration::from_secs(602);
        cache
            .check_and_record(test_nonce_record(
                Uuid::new_v4(),
                1_602,
                expired,
                1_602,
                expired + REPLAY_CACHE_RETENTION,
                1,
            ))
            .0
            .expect("release capacity only once future timestamp validity has closed");
    }

    #[test]
    fn future_signed_nonce_does_not_block_expired_ordinary_capacity() {
        let start = Instant::now();
        let mut cache = RpcNonceCache::default();
        let future = Uuid::from_u128(1);
        let ordinary = Uuid::from_u128(2);
        cache
            .check_and_record(test_nonce_record(future, 1300, start, 1000, start + REPLAY_CACHE_RETENTION, 2))
            .0
            .expect("accepted forward timestamp");
        let next = start + Duration::from_secs(1);
        cache
            .check_and_record(test_nonce_record(ordinary, 1001, next, 1001, next + REPLAY_CACHE_RETENTION, 2))
            .0
            .expect("ordinary timestamp");
        let later = start + Duration::from_secs(303);
        cache
            .check_and_record(test_nonce_record(
                Uuid::from_u128(3),
                1303,
                later,
                1303,
                later + REPLAY_CACHE_RETENTION,
                2,
            ))
            .0
            .expect("the expired ordinary signature must release capacity despite the future signature");
        assert!(cache.contains_nonce(&future), "the future signature is still replay-protected");
        assert!(!cache.contains_nonce(&ordinary));
        let replay = cache
            .check_and_record(test_nonce_record(future, 1300, later, 1303, later + REPLAY_CACHE_RETENTION, 2))
            .0
            .expect_err("the future signature cannot be reused");
        assert_eq!(replay.to_string(), "RPC request replay detected");
    }

    #[test]
    fn nonce_cache_byte_budget_stays_bounded_during_expiry_churn() {
        let start = Instant::now();
        let budget = REPLAY_CACHE_METADATA_BYTES + 600_000;
        let mut cache = RpcNonceCache::default();
        for n in 0_u32..32_768 {
            let signed = 1000 + i64::from(n / 13);
            let mut record = test_nonce_record(
                Uuid::from_u128(u128::from(n + 1)),
                signed,
                start + Duration::from_secs(u64::from(n / 13)),
                signed,
                start,
                4096,
            );
            record.memory_budget_bytes = Some(budget);
            cache.check_and_record(record).0.expect("bounded live window should fit");
            assert!(cache.table_bytes + REPLAY_CACHE_METADATA_BYTES <= budget);
            assert!(cache.entries <= 4096);
            assert!(cache.signed_times.len() <= REPLAY_CACHE_CAPACITY_WINDOW_SECS);
        }
        let remaining = cache.entries;
        assert_eq!(cache.remove_expired(10_000), remaining);
        assert_eq!(cache.entries, 0);
        assert_eq!(cache.table_bytes, 0);
    }

    #[test]
    fn explicit_expiration_keeps_the_clock_rollback_fence() {
        let now = Instant::now();
        let mut cache = RpcNonceCache::default();
        let nonce = Uuid::from_u128(1);
        cache
            .check_and_record(test_nonce_record(nonce, 1000, now, 1000, now, 1))
            .0
            .expect("initial signature");
        assert_eq!(cache.remove_expired(1301), 1);
        let error = cache
            .check_and_record(test_nonce_record(nonce, 1000, now, 1000, now, 1))
            .0
            .expect_err("cleanup must preserve the admission fence when the wall clock rolls back");
        assert_eq!(error.to_string(), "RPC request timestamp expired after clock regression");
    }

    #[test]
    fn nonce_cache_large_logical_capacity_does_not_eagerly_allocate_it() {
        let now = Instant::now();
        let mut cache = RpcNonceCache::default();
        cache
            .check_and_record(test_nonce_record(Uuid::from_u128(1), 1000, now, 1000, now, usize::MAX))
            .0
            .expect("one nonce under a large operator ceiling");
        assert_eq!(cache.entries, 1);
        assert!(cache.table_bytes < 4096);
        assert!(replay_cache_table_growth_bytes(usize::MAX).is_none());
    }

    #[test]
    fn nonce_cache_checks_old_and_new_table_peak_before_growth() {
        let now = Instant::now();
        let mut cache = RpcNonceCache::default();
        for nonce in 1..=3 {
            let mut record = test_nonce_record(Uuid::from_u128(nonce), 1000, now, 1000, now, 4096);
            record.memory_budget_bytes = Some(REPLAY_CACHE_METADATA_BYTES + 1000);
            cache.check_and_record(record).0.expect("small table fits");
        }
        let retained = cache.table_bytes;
        let mut fourth = test_nonce_record(Uuid::from_u128(4), 1000, now, 1000, now, 4096);
        fourth.memory_budget_bytes = Some(REPLAY_CACHE_METADATA_BYTES + 1000);
        let error = cache
            .check_and_record(fourth)
            .0
            .expect_err("old plus new table exceeds budget even though the replacement alone fits");
        assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
        assert_eq!(tonic_rpc_auth_failure_reason(&error), "replay_cache_memory");
        assert!(rpc_auth_is_resource_exhausted(&error));
        assert_eq!(cache.entries, 3);
        assert_eq!(cache.table_bytes, retained);
        assert!(!cache.contains_nonce(&fourth.nonce));
        let mut replay = fourth;
        replay.nonce = Uuid::from_u128(1);
        assert_eq!(
            cache
                .check_and_record(replay)
                .0
                .expect_err("budget rejection must preserve earlier replay identities")
                .to_string(),
            "RPC request replay detected"
        );
        fourth.signed_at = 1301;
        fourth.wall_time = 1301;
        fourth.now += REPLAY_CACHE_RETENTION;
        cache
            .check_and_record(fourth)
            .0
            .expect("natural expiration releases budget without evicting valid identities");
        assert_eq!(cache.entries, 1);
    }

    #[test]
    fn replay_cache_empty_budget_rejects_without_allocating_or_consuming_a_nonce() {
        let now = Instant::now();
        let mut cache = RpcNonceCache::default();
        let mut record = test_nonce_record(Uuid::from_u128(1), 1000, now, 1000, now, 4096);
        record.memory_budget_bytes = Some(REPLAY_CACHE_METADATA_BYTES);
        assert_eq!(
            cache.check_and_record(record).0.expect_err("no payload budget").kind(),
            std::io::ErrorKind::WouldBlock
        );
        assert!(cache.signed_times.is_empty());
        assert_eq!(cache.table_bytes, 0);
        assert_eq!(cache.entries, 0);
        record.memory_budget_bytes = None;
        cache
            .check_and_record(record)
            .0
            .expect("rejected record must not burn its identity");
    }

    #[test]
    fn nonce_cache_same_uuid_with_new_authenticated_time_is_a_new_authorization() {
        let now = Instant::now();
        let mut cache = RpcNonceCache::default();
        let nonce = Uuid::from_u128(1);
        for signed in [1000, 1001] {
            let record = test_nonce_record(nonce, signed, now, 1000, now, 2);
            cache
                .check_and_record(record)
                .0
                .expect("freshly signed time creates a distinct authorization");
            assert_eq!(
                cache
                    .check_and_record(record)
                    .0
                    .expect_err("each authorization is one-use")
                    .to_string(),
                "RPC request replay detected"
            );
        }
        assert_eq!(cache.entries, 2);
    }

    #[test]
    fn nonce_cache_rechecks_forward_skew_when_recording_after_clock_rollback() {
        let now = Instant::now();
        let mut cache = RpcNonceCache::default();
        let nonce = Uuid::from_u128(1);
        // A timestamp checked at wall time 1000 can reach the cache after a
        // rollback. It must not create an expiry bucket beyond the bounded window.
        let error = cache
            .check_and_record(test_nonce_record(nonce, 1300, now, 600, now, 2))
            .0
            .expect_err("recording must recheck the forward validity bound");
        assert_eq!(error.to_string(), "Request timestamp expired");
        assert_eq!(cache.entries, 0);
        assert!(cache.signed_times.is_empty());
        cache
            .check_and_record(test_nonce_record(nonce, 900, now, 600, now, 2))
            .0
            .expect("maximum valid forward skew must remain accepted");
    }

    #[test]
    fn replay_cache_growth_estimate_covers_hashbrown_layouts() {
        for entries in [1, 3, 4, 7, 8, 14, 15, 1024, 1_048_576, 3_670_016, 3_670_017, 7_340_032] {
            let mut set: HashSet<Uuid, RandomState> = HashSet::with_hasher(RandomState::new());
            set.try_reserve(entries).expect("test table allocation");
            let actual = replay_cache_table_charge(u64::try_from(set.allocation_size()).expect("layout bytes"))
                .expect("allocator allowance");
            assert!(replay_cache_table_growth_bytes(entries).expect("growth estimate") >= actual);
        }
    }

    #[test]
    fn nonce_cache_signed_time_extremes_keep_inclusive_validity() {
        let now = Instant::now();
        for time in [i64::MIN, i64::MIN + 300, -1000, 0, i64::MAX - 300, i64::MAX] {
            let mut cache = RpcNonceCache::default();
            let record = test_nonce_record(Uuid::from_u128(1), time, now, time, now, 1);
            cache.check_and_record(record).0.expect("valid extreme signed timestamp");
            assert_eq!(
                cache
                    .check_and_record(record)
                    .0
                    .expect_err("repeat extreme timestamp")
                    .to_string(),
                "RPC request replay detected"
            );
        }
    }

    #[test]
    fn disjoint_windows_fail_closed_at_real_resource_limits() {
        let now = Instant::now();
        let mut cache = RpcNonceCache::default();
        let record = |id, wall| test_nonce_record(Uuid::from_u128(id), wall, now, wall, now, 3);
        cache.check_and_record(record(1, 1000)).0.expect("baseline");
        let peak = record(2, 87400);
        cache.check_and_record(peak).0.expect("peak");
        let mut fresh = record(3, 1001);
        fresh.capacity = 2;
        assert_eq!(
            cache.check_and_record(fresh).0.expect_err("entry limit").to_string(),
            "RPC replay cache capacity exceeded"
        );
        fresh.capacity = 3;
        fresh.memory_budget_bytes = Some(REPLAY_CACHE_METADATA_BYTES + cache.table_bytes);
        let err = cache.check_and_record(fresh).0.expect_err("byte limit");
        assert!(rpc_auth_is_resource_exhausted(&err));
        assert_eq!(cache.signed_times.len(), 2);
        assert_eq!(
            cache.check_and_record(peak).0.expect_err("peak retained").to_string(),
            "RPC request replay detected"
        );
    }

    #[test]
    fn disjoint_clock_windows_share_entry_and_memory_limits() {
        let start = Instant::now();
        let mut cache = RpcNonceCache::default();
        let peak = 87400;
        let mut admit = |id: u64, signed, wall, elapsed| {
            let now = start + Duration::from_secs(elapsed);
            let mut record = test_nonce_record(Uuid::from_u128(id.into()), signed, now, wall, now, 524288);
            record.memory_budget_bytes = Some(4 * 1024 * 1024);
            cache.check_and_record(record).0
        };
        admit(1, 1000, 1000, 0).expect("baseline");
        for i in 0..=600 {
            admit(i + 2, peak - 300 + i64::try_from(i).expect("offset"), peak, 1).expect("future window");
        }
        for elapsed in 2..=1202 {
            let wall = 1000 + i64::try_from(elapsed).expect("elapsed");
            admit(1000 + elapsed, wall, wall, elapsed).expect("steady traffic after correction");
        }
        assert_eq!(
            admit(302, peak, peak + 300, 86700).expect_err("peak replay").to_string(),
            "RPC request replay detected"
        );
        admit(4000, peak + 601, peak + 601, 87001).expect("expired future window");
        assert_eq!(cache.entries, 1);
        assert_eq!(cache.signed_times.len(), 1);
    }

    #[test]
    fn nonce_cache_retains_all_601_signed_seconds_and_expires_only_invalid_buckets() {
        let now = Instant::now();
        let mut cache = RpcNonceCache::default();
        for n in 0..601 {
            cache
                .check_and_record(test_nonce_record(
                    Uuid::from_u128(u128::try_from(n + 1).expect("nonce")),
                    700 + i64::from(n),
                    now,
                    1000,
                    now,
                    601,
                ))
                .0
                .expect("entire signed validity window");
        }
        assert_eq!(cache.signed_times.len(), 601);
        assert_eq!(cache.remove_expired(1000), 0);
        assert_eq!(cache.remove_expired(1001), 1);
        assert_eq!(cache.entries, 600);
        assert_eq!(cache.remove_expired(1601), 600);
        assert!(cache.signed_times.is_empty());
        assert_eq!(cache.table_bytes, 0);
    }

    #[test]
    fn nonce_cache_expires_by_signed_validity_and_fails_closed_at_capacity() {
        let now = Instant::now();
        let expiry = now.checked_add(REPLAY_CACHE_RETENTION).expect("test expiry should fit");
        let after_expiry = expiry.checked_add(Duration::from_secs(1)).expect("test expiry should fit");
        let nonce_a = Uuid::new_v4();
        let nonce_b = Uuid::new_v4();
        let mut cache = RpcNonceCache::default();

        check_test_nonce_record(&mut cache, test_nonce_record(nonce_a, 100, now, 100, expiry, 1))
            .expect("first nonce should be recorded");
        let capacity = check_test_nonce_record(&mut cache, test_nonce_record(nonce_b, 100, now, 100, expiry, 1))
            .expect_err("a full replay cache must fail closed");
        assert_eq!(capacity.to_string(), "RPC replay cache capacity exceeded");
        check_test_nonce_record(&mut cache, test_nonce_record(nonce_b, 702, after_expiry, 702, after_expiry, 1))
            .expect("expired nonce should release capacity");
        assert!(!cache.contains_nonce(&nonce_a));
        assert!(cache.contains_nonce(&nonce_b));
    }

    #[test]
    fn nonce_cache_releases_expiration_storage_after_a_burst() {
        let start = Instant::now();
        let expiry = start + REPLAY_CACHE_RETENTION;
        let mut cache = RpcNonceCache::default();

        for nonce in 1..=4_096 {
            let record = test_nonce_record(Uuid::from_u128(nonce), 100, start, 100, expiry, 4_096);
            cache.check_and_record(record).0.expect("first use of nonce");
        }
        assert_eq!(cache.entries, 4_096);
        assert!(cache.table_bytes > 0);
        assert_eq!(cache.remove_expired(400), 0, "inclusive signed validity stays protected");
        assert_eq!(cache.remove_expired(401), 4_096, "invalid signatures release capacity immediately");
        assert_eq!(cache.entries, 0);
        assert!(cache.signed_times.is_empty());
        assert_eq!(cache.table_bytes, 0, "expired entries must release their expiration storage");
    }

    #[test]
    fn nonce_cache_releases_expired_bucket_without_touching_future_identities() {
        let now = Instant::now();
        let mut cache = RpcNonceCache::default();
        for n in 1..=2048 {
            let signed = if n % 2 == 0 { 1300 } else { 1000 };
            cache
                .check_and_record(test_nonce_record(Uuid::from_u128(n), signed, now, 1000, now, 4096))
                .0
                .expect("two validity buckets");
        }
        let before = cache.table_bytes;
        assert_eq!(cache.remove_expired(1301), 1024);
        assert!(cache.table_bytes < before);
        for n in 2049..=3072 {
            cache
                .check_and_record(test_nonce_record(Uuid::from_u128(n), 1301, now, 1301, now, 4096))
                .0
                .expect("new time bucket");
        }
        for n in 1..=3072 {
            assert_eq!(cache.contains_nonce(&Uuid::from_u128(n)), n > 2048 || n % 2 == 0);
        }
        assert_eq!(cache.entries, 2048);
    }

    #[test]
    fn replay_cache_field_budget_is_not_a_promise_of_fixed_entry_throughput() {
        let memory = 31_u64 * 1024 * 1024 * 1024 / 4;
        let decision =
            replay_cache_capacity_decision(rustfs_utils::EnvParseOutcome::Absent, 4, Some(memory), Some(MemoryBasis::Cgroup));
        assert_eq!(decision.memory_budget_bytes, Some(replay_cache_memory_budget(memory)));
        assert!(decision.capacity >= 40_000 * 301);
        assert_eq!(decision.capacity, decision.memory_based_capacity);
    }

    #[test]
    fn nonce_cache_metrics_mark_successful_records_only() {
        let now = Instant::now();
        let expiry = now.checked_add(REPLAY_CACHE_RETENTION).expect("test expiry should fit");
        let nonce_a = Uuid::new_v4();
        let nonce_b = Uuid::new_v4();
        let mut cache = RpcNonceCache::default();

        let (recorded, metrics) =
            check_test_nonce_record_with_metrics(&mut cache, test_nonce_record(nonce_a, 100, now, 100, expiry, 1));
        recorded.expect("first nonce should be recorded");
        let metrics = metrics.expect("successful nonce should publish metrics");
        let record_scope = metrics.record_scope.expect("successful nonce should carry record scope");
        assert_eq!(record_scope.operation, INTERNODE_OPERATION_GRPC_READ_ALL);
        assert_eq!(record_scope.backend, INTERNODE_TRANSPORT_BACKEND_GRPC);
        assert_eq!(record_scope.rpc_path, "/node_service.NodeService/ReadAll");
        assert!(metrics.overflow_scope.is_none());

        let (replay, metrics) =
            check_test_nonce_record_with_metrics(&mut cache, test_nonce_record(nonce_a, 100, now, 100, expiry, 1));
        assert_eq!(
            replay.expect_err("duplicate nonce must fail closed").to_string(),
            "RPC request replay detected"
        );
        let metrics = metrics.expect("replay rejection should still publish cache state");
        assert!(metrics.record_scope.is_none());
        assert!(metrics.overflow_scope.is_none());

        let (overflow, metrics) =
            check_test_nonce_record_with_metrics(&mut cache, test_nonce_record(nonce_b, 100, now, 100, expiry, 1));
        assert_eq!(
            overflow.expect_err("full cache must fail closed").to_string(),
            "RPC replay cache capacity exceeded"
        );
        let metrics = metrics.expect("overflow should publish cache state");
        assert!(metrics.record_scope.is_none());
        let overflow_scope = metrics.overflow_scope.expect("overflow should keep diagnostic scope");
        assert_eq!(overflow_scope.operation, INTERNODE_OPERATION_GRPC_READ_ALL);
        assert_eq!(overflow_scope.backend, INTERNODE_TRANSPORT_BACKEND_GRPC);
        assert_eq!(overflow_scope.rpc_path, "/node_service.NodeService/ReadAll");
    }

    // The `rpc_body_digest_fallback_counter` serial group covers every test that drives (or
    // asserts on) the process-global body-digest fallback counter, so exact-delta assertions
    // cannot race with each other.
    #[test]
    #[serial_test::serial(rpc_body_digest_fallback_counter)]
    fn digestless_mutation_is_accepted_and_counted_while_strict_gate_is_off() {
        let request = tonic::Request::new(());
        let before = global_internode_metrics().snapshot().body_digest_fallback_total;

        assert!(
            verify_tonic_mutation_body_digest_with_strictness(&request, b"canonical-mutation-body", false).is_ok(),
            "a digestless peer must keep mutating while the strict gate is off"
        );

        let after = global_internode_metrics().snapshot().body_digest_fallback_total;
        assert_eq!(
            after,
            before + 1,
            "an accepted digestless mutation must increment the body-digest fallback counter exactly once"
        );
    }

    #[test]
    #[serial_test::serial(rpc_body_digest_fallback_counter)]
    fn strict_mutation_gate_rejects_digestless_but_keeps_body_bound() {
        let before = global_internode_metrics().snapshot().body_digest_fallback_total;

        let digestless = tonic::Request::new(());
        let error = verify_tonic_mutation_body_digest_with_strictness(&digestless, b"body", true)
            .expect_err("strict mode must reject a mutation without a body digest");
        assert_eq!(error.to_string(), "RPC mutation requires a body-bound v2 signature");

        let mut unsigned = tonic::Request::new(());
        unsigned
            .metadata_mut()
            .as_mut()
            .insert(RPC_CONTENT_SHA256_HEADER, HeaderValue::from_static(UNSIGNED_PAYLOAD));
        let error = verify_tonic_mutation_body_digest_with_strictness(&unsigned, b"body", true)
            .expect_err("strict mode must reject an explicitly unsigned mutation payload");
        assert_eq!(error.to_string(), "RPC mutation requires a body-bound v2 signature");

        let mut bound = tonic::Request::new(());
        set_tonic_canonical_body_digest(&mut bound, b"body").expect("digest metadata should encode");
        bound
            .metadata_mut()
            .as_mut()
            .insert(RPC_AUTH_VERSION_HEADER, HeaderValue::from_static(RPC_AUTH_VERSION_V2));
        assert!(
            verify_tonic_mutation_body_digest_with_strictness(&bound, b"body", true).is_ok(),
            "strict mode must keep accepting body-bound mutations"
        );
        let tampered = verify_tonic_mutation_body_digest_with_strictness(&bound, b"tampered-body", true)
            .expect_err("a tampered canonical body must fail even in strict mode");
        assert_eq!(tampered.to_string(), "RPC content SHA-256 mismatch");

        let after = global_internode_metrics().snapshot().body_digest_fallback_total;
        assert_eq!(
            after, before,
            "neither strict rejections nor bound verifications are digestless fallbacks"
        );
    }

    #[test]
    #[serial_test::serial(rpc_body_digest_fallback_counter)]
    fn mutation_digest_default_posture_is_fail_open_digestless_accept() {
        // The public entry point resolves strictness from the environment, whose compile-time
        // default is pinned to false in `rustfs_config`. A digestless peer therefore keeps
        // mutating through the default build with no configuration at all.
        let request = tonic::Request::new(());
        assert!(
            verify_tonic_mutation_body_digest_with_strictness(
                &request,
                b"canonical-mutation-body",
                rustfs_config::DEFAULT_INTERNODE_RPC_BODY_DIGEST_STRICT,
            )
            .is_ok(),
            "the default strict posture must accept digestless mutations"
        );
    }

    #[test]
    fn rename_data_mutation_contract_binds_method_nonce_and_body() {
        ensure_test_rpc_secret();
        let message = rustfs_protos::proto_gen::node_service::RenameDataRequest {
            bucket_incarnation_id: Default::default(),
            disk: "http://node-a:9000/data/rustfs0".to_string(),
            src_volume: ".rustfs.sys/multipart".to_string(),
            src_path: "uploads/object".to_string(),
            file_info: "{\"volume\":\"bucket\"}".to_string(),
            dst_volume: "bucket".to_string(),
            dst_path: "object".to_string(),
            file_info_bin: vec![0x81, 0xA1, 0x76, 0x01].into(),
            scanner_publication_lease_token: Vec::new().into(),
        };
        let body = rustfs_protos::canonical_rename_data_request_body(&message).expect("small request should encode");
        let mut request = tonic::Request::new(());
        set_tonic_canonical_body_digest(&mut request, &body).expect("canonical body digest should be attached");
        let content_sha256 = request
            .metadata()
            .get(RPC_CONTENT_SHA256_HEADER)
            .and_then(|value| value.to_str().ok());
        let headers = gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "RenameData", content_sha256)
            .expect("body-bound auth headers should build");
        request.metadata_mut().as_mut().extend(headers.clone());

        assert!(
            verify_tonic_rpc_signature("node-a:9000", "/node_service.NodeService/RenameData", &headers).is_ok(),
            "the rename_data signature must bind destination, method, nonce, and body digest"
        );
        let replay = verify_tonic_rpc_signature("node-a:9000", "/node_service.NodeService/RenameData", &headers)
            .expect_err("reusing a consumed rename_data nonce must fail");
        assert_eq!(replay.to_string(), "RPC request replay detected");
        let transplant = verify_tonic_rpc_signature("node-a:9000", "/node_service.NodeService/DeleteVersion", &headers)
            .expect_err("a rename_data signature must not authenticate a different method");
        assert_eq!(transplant.to_string(), "Invalid RPC v2 signature");

        assert!(verify_tonic_mutation_body_digest(&request, &body).is_ok());
        let mut tampered = message;
        tampered.file_info_bin = Vec::new().into();
        let tampered_body = rustfs_protos::canonical_rename_data_request_body(&tampered).expect("small request should encode");
        let stripped = verify_tonic_mutation_body_digest(&request, &tampered_body)
            .expect_err("stripping the msgpack payload to force the JSON fallback decode must fail");
        assert_eq!(stripped.to_string(), "RPC content SHA-256 mismatch");
    }

    #[test]
    fn signal_service_mutation_contract_rejects_tampering_and_replay() {
        ensure_test_rpc_secret();
        let body = signal_service_request("2", "scanner", "false")
            .canonical_body()
            .expect("small signal request should encode");
        let mut request = tonic::Request::new(());
        set_tonic_canonical_body_digest(&mut request, &body).expect("canonical body digest should be attached");
        let content_sha256 = request
            .metadata()
            .get(RPC_CONTENT_SHA256_HEADER)
            .and_then(|value| value.to_str().ok());
        let headers = gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "SignalService", content_sha256)
            .expect("body-bound auth headers should build");
        request.metadata_mut().as_mut().extend(headers.clone());

        assert!(
            verify_tonic_rpc_signature("node-a:9000", "/node_service.NodeService/SignalService", &headers).is_ok(),
            "the first body-bound signal request must authenticate"
        );
        assert!(verify_tonic_mutation_body_digest(&request, &body).is_ok());

        let tampered = signal_service_request("1", "scanner", "false")
            .canonical_body()
            .expect("small signal request should encode");
        let error = verify_tonic_mutation_body_digest(&request, &tampered)
            .expect_err("changing the signal must invalidate the signed digest");
        assert_eq!(error.to_string(), "RPC content SHA-256 mismatch");

        let replay = verify_tonic_rpc_signature("node-a:9000", "/node_service.NodeService/SignalService", &headers)
            .expect_err("reusing the signal nonce must fail");
        assert_eq!(replay.to_string(), "RPC request replay detected");
    }

    #[test]
    #[serial_test::serial(rpc_body_digest_fallback_counter)]
    fn signal_service_mutation_contract_preserves_rollout_fallback_and_strictness() {
        let body = signal_service_request("2", "scanner", "false")
            .canonical_body()
            .expect("small signal request should encode");
        let before = global_internode_metrics().snapshot().body_digest_fallback_total;
        let digestless = tonic::Request::new(());

        assert!(
            verify_tonic_mutation_body_digest_with_strictness(&digestless, &body, false).is_ok(),
            "old peers must remain compatible while the rollout gate is open"
        );
        assert_eq!(
            global_internode_metrics().snapshot().body_digest_fallback_total,
            before + 1,
            "accepted digestless signal requests must be visible in the fallback metric"
        );

        let error = verify_tonic_mutation_body_digest_with_strictness(&digestless, &body, true)
            .expect_err("strict mode must reject a digestless signal request");
        assert_eq!(error.to_string(), "RPC mutation requires a body-bound v2 signature");

        let mut bound = tonic::Request::new(());
        set_tonic_canonical_body_digest(&mut bound, &body).expect("canonical body digest should be attached");
        bound
            .metadata_mut()
            .as_mut()
            .insert(RPC_AUTH_VERSION_HEADER, HeaderValue::from_static(RPC_AUTH_VERSION_V2));
        assert!(verify_tonic_mutation_body_digest_with_strictness(&bound, &body, true).is_ok());
    }

    #[test]
    fn transient_clock_step_preserves_replay_history_and_fresh_traffic() {
        let now = Instant::now();
        for delta in [240, 300, 301, 360, 3600, 86400] {
            let mut cache = RpcNonceCache::default();
            let mut admit = |id, wall| {
                cache
                    .check_and_record(test_nonce_record(Uuid::from_u128(id), wall, now, wall, now, 10))
                    .0
            };
            admit(1, 1000).expect("before step");
            admit(2, 1000 + delta).expect("during step");
            admit(3, 1000).expect("fresh after correction");
            for (id, wall) in [(1, 1000), (2, 1000 + delta)] {
                assert_eq!(admit(id, wall).expect_err("duplicate").to_string(), "RPC request replay detected");
            }
        }
    }

    #[test]
    fn separate_spikes_do_not_confirm_each_other_after_partial_correction() {
        let start = Instant::now();
        let mut cache = RpcNonceCache::default();
        for (elapsed, wall) in [(0, 1000), (1, 87401), (2, 1004), (300, 1302), (301, 87701), (302, 1304)] {
            let now = start + Duration::from_secs(elapsed);
            let nonce = Uuid::from_u128(u128::from(elapsed) + 1);
            cache
                .check_and_record(test_nonce_record(nonce, wall, now, wall, now, 10))
                .0
                .expect("fresh request");
        }
    }

    #[test]
    fn backward_glitch_does_not_delay_expiry_after_correction() {
        for (delta, oldest, gap) in [(200, 700, 0), (1000, 700, 0), (200, 702, 5)] {
            let start = Instant::now();
            let mut cache = RpcNonceCache::default();
            let request = |id, wall, elapsed: i64| {
                let now = start + Duration::from_secs(elapsed.unsigned_abs());
                test_nonce_record(Uuid::from_u128(id), wall, now, wall, now, 2)
            };
            cache.check_and_record(request(1, oldest, 0)).0.expect("oldest entry");
            cache
                .check_and_record(request(2, 1000, 1000 - oldest))
                .0
                .expect("fill both slots");
            let glitch = cache
                .check_and_record(request(3, 1000 - delta, 1000 - oldest + gap))
                .0
                .expect_err("full cache or rollback fence");
            assert_eq!(
                glitch.to_string(),
                if delta == 200 {
                    "RPC replay cache capacity exceeded"
                } else {
                    "RPC request timestamp expired after clock regression"
                }
            );
            let (result, metrics) = cache.check_and_record(request(4, 1001 + gap, 1001 - oldest + gap));
            result.expect("corrected wall time must release the expired slot immediately");
            assert_eq!(metrics.expect("admission").expired, 1);
            assert_eq!(cache.entries, 2);
        }
    }

    #[test]
    fn rollback_at_the_window_boundary_restarts_projection_at_the_floor() {
        let start = Instant::now();
        let mut cache = RpcNonceCache::default();
        for (id, wall, elapsed) in [(1, 1000, 0), (2, 800, 600), (3, 4600, 601), (4, 1000, 602)] {
            let now = start + Duration::from_secs(elapsed);
            let record = test_nonce_record(Uuid::from_u128(id), wall, now, wall, now, 8);
            cache.check_and_record(record).0.expect("valid RPC");
        }
        assert_eq!(cache.max_wall_time, 1002);
    }

    #[test]
    fn future_nonce_pair_survives_monotonic_timeout_until_signed_expiry() {
        let start = Instant::now();
        let mut cache = RpcNonceCache::default();
        let peak = 1000 + 86400;
        let request = |id, wall, elapsed| {
            let now = start + Duration::from_secs(elapsed);
            test_nonce_record(Uuid::from_u128(id), wall, now, wall, now, 8)
        };
        cache.check_and_record(request(1, 1000, 0)).0.expect("baseline");
        let mut pair = request(2, peak, 1);
        pair.compatibility_nonce = Some(Uuid::from_u128(3));
        cache.check_and_record(pair).0.expect("spike");
        cache.check_and_record(request(4, 1002, 2)).0.expect("correction");
        cache.check_and_record(request(5, 1303, 303)).0.expect("ordinary expiry");
        for id in [2, 3] {
            let mut replay = request(id, peak + 300, 86700);
            replay.signed_at = peak;
            assert_eq!(
                cache.check_and_record(replay).0.expect_err("retained identity").to_string(),
                "RPC request replay detected"
            );
        }
        let (result, metrics) = cache.check_and_record(request(6, peak + 301, 86701));
        result.expect("past signed validity");
        assert_eq!(metrics.expect("expiry").expired, 2);
        assert_eq!(cache.entries, 1);
    }

    #[test]
    fn stalled_wall_second_reanchors_before_a_transient_jump() {
        let mut cache = RpcNonceCache::default();
        let start = Instant::now();
        for (id, wall, elapsed) in [(1, 1000, 0), (2, 1000, 300), (3, 4600, 300), (4, 1000, 300)] {
            let now = start + Duration::from_secs(elapsed);
            let record = test_nonce_record(Uuid::from_u128(id), wall, now, wall, now, 10);
            cache
                .check_and_record(record)
                .0
                .expect("fresh request despite a stalled wall clock");
        }
        assert_eq!(cache.max_wall_time, 1001);
    }

    #[test]
    fn rejected_timestamp_still_observes_clock_correction() {
        let mut cache = RpcNonceCache::default();
        let start = Instant::now();
        for (id, wall, elapsed) in [(1, 1000, 0), (2, 4600, 0), (3, 1000, 0), (4, 4900, 300), (5, 1300, 300)] {
            let now = start + Duration::from_secs(elapsed);
            let signed = if id == 3 { 700 } else { wall };
            let record = test_nonce_record(Uuid::from_u128(id), signed, now, wall, now, 10);
            let result = cache.check_and_record(record).0;
            if id == 3 {
                // This signature is behind the eviction floor, but its wall sample still cancels the pending jump.
                assert_eq!(
                    result.expect_err("rollback fence").to_string(),
                    "RPC request timestamp expired after clock regression"
                );
            } else {
                result.expect("fresh request after correction");
            }
        }
        assert_eq!(cache.max_wall_time, 1301);
    }

    #[test]
    fn sustained_clock_step_releases_capacity_after_confirmation() {
        let start = Instant::now();
        let mut cache = RpcNonceCache::default();
        for (id, wall, elapsed) in [(1, 1000, 0), (2, 4600, 1), (3, 4900, 301)] {
            let now = start + Duration::from_secs(elapsed);
            cache
                .check_and_record(test_nonce_record(Uuid::from_u128(id), wall, now, wall, now, 2))
                .0
                .expect("bounded admission");
        }
        assert_eq!(cache.entries, 2);
        assert!(!cache.contains_nonce(&Uuid::from_u128(1)));
    }

    #[test]
    fn nonce_cache_rejects_replay_after_wall_clock_regression() {
        let now = Instant::now();
        let expiry = now.checked_add(REPLAY_CACHE_RETENTION).expect("test expiry should fit");
        let after_expiry = expiry.checked_add(Duration::from_secs(1)).expect("test expiry should fit");
        let nonce = Uuid::new_v4();
        let mut cache = RpcNonceCache::default();

        check_test_nonce_record(&mut cache, test_nonce_record(nonce, 1_000, now, 1_000, expiry, 2))
            .expect("first nonce should be recorded");
        let replay = check_test_nonce_record(&mut cache, test_nonce_record(nonce, 1_000, after_expiry, 900, after_expiry, 2))
            .expect_err("wall clock regression must not make an old signature reusable");
        assert_eq!(replay.to_string(), "RPC request replay detected");

        let stale =
            check_test_nonce_record(&mut cache, test_nonce_record(Uuid::new_v4(), 600, after_expiry, 900, after_expiry, 2))
                .expect_err("the monotonic wall-clock high-water mark must fail closed");
        assert_eq!(stale.to_string(), "RPC request timestamp expired after clock regression");
    }

    #[test]
    fn nonce_cache_isolates_noisy_peer_by_entry_and_memory_quota() {
        let now = Instant::now();
        let peer_a: IpAddr = "10.0.0.10".parse().expect("peer a");
        let peer_b: IpAddr = "10.0.0.20".parse().expect("peer b");

        // 1. Entry capacity quota: with capacity=10, a single peer cannot consume more than
        // half the slots (5), leaving headroom for an honest peer.
        let mut cache = RpcNonceCache::default();
        for i in 1..=5_u128 {
            let mut rec = test_nonce_record(Uuid::from_u128(i), 1_000, now, 1_000, now, 10);
            rec.peer = Some(peer_a);
            cache.check_and_record(rec).0.expect("peer A within isolated share");
        }
        let mut overflow = test_nonce_record(Uuid::from_u128(6), 1_000, now, 1_000, now, 10);
        overflow.peer = Some(peer_a);
        let err = cache
            .check_and_record(overflow)
            .0
            .expect_err("peer A must hit PeerQuota before exhausting global capacity");
        assert!(rpc_auth_is_resource_exhausted(&err));
        assert_eq!(tonic_rpc_auth_failure_reason(&err), "replay_cache_peer_quota");

        // IPv4-mapped IPv6 for the same peer shares the canonical peer quota bucket.
        let mut mapped_overflow = test_nonce_record(Uuid::from_u128(100), 1_000, now, 1_000, now, 10);
        mapped_overflow.peer = Some("::ffff:10.0.0.10".parse().expect("mapped peer a"));
        let mapped_err = cache
            .check_and_record(mapped_overflow)
            .0
            .expect_err("IPv4-mapped IPv6 peer must share the canonical IPv4 quota");
        assert_eq!(tonic_rpc_auth_failure_reason(&mapped_err), "replay_cache_peer_quota");

        // Honest peer B must still be admitted into the remaining slots.
        for i in 101..=105_u128 {
            let mut rec = test_nonce_record(Uuid::from_u128(i), 1_000, now, 1_000, now, 10);
            rec.peer = Some(peer_b);
            cache
                .check_and_record(rec)
                .0
                .expect("honest peer B must succeed despite peer A flood");
        }

        // After expiration, peer A's tracked entry count is reclaimed so it can send again.
        let mut after_expiry = test_nonce_record(Uuid::from_u128(200), 1_400, now + Duration::from_secs(400), 1_400, now, 10);
        after_expiry.peer = Some(peer_a);
        cache
            .check_and_record(after_expiry)
            .0
            .expect("expired entries must free peer A quota");
        assert_eq!(cache.peer_entries.get(&peer_a), Some(&1));
        assert!(!cache.peer_entries.contains_key(&peer_b));

        // 2. Memory budget quota: peer A flooding distinct timestamps hits PeerQuota before
        // exhausting the memory budget so peer B can still register its request.
        let mut mem_cache = RpcNonceCache::default();
        let budget = REPLAY_CACHE_METADATA_BYTES + 12_000;
        let mut peer_a_hit_quota = false;
        for ts in 0..64_i64 {
            let mut rec = test_nonce_record(Uuid::from_u128((ts + 1) as u128), 2_000 + ts, now, 2_000 + ts, now, 10_000);
            rec.memory_budget_bytes = Some(budget);
            rec.peer = Some(peer_a);
            match mem_cache.check_and_record(rec).0 {
                Ok(()) => {}
                Err(err) => {
                    assert_eq!(tonic_rpc_auth_failure_reason(&err), "replay_cache_peer_quota");
                    peer_a_hit_quota = true;
                    break;
                }
            }
        }
        assert!(peer_a_hit_quota, "flooding peer must hit per-peer memory quota before global exhaustion");

        let mut honest = test_nonce_record(Uuid::from_u128(9_999), 2_000, now, 2_000, now, 10_000);
        honest.memory_budget_bytes = Some(budget);
        honest.peer = Some(peer_b);
        mem_cache
            .check_and_record(honest)
            .0
            .expect("honest peer must succeed when noisy peer hit memory quota");
    }

    #[test]
    fn nonce_cache_allows_asymmetric_coordinator_above_one_over_n_while_global_cache_under_watermark() {
        let now = Instant::now();
        let coordinator: IpAddr = "10.88.2.100".parse().expect("coordinator");
        let mut cache = RpcNonceCache::default();
        // Simulate a 24-node cluster (23 remote peers): 22 quiet peers each send 1 RPC,
        // while 1 active S3 coordinator drives asymmetric traffic well past 1/23 of capacity
        // and memory budget while total global usage stays under the 50% watermark.
        let capacity = 2_300;
        let usable_budget = 230_000_u64;
        let budget = REPLAY_CACHE_METADATA_BYTES + usable_budget;

        for idx in 1..=22_u8 {
            let idle_peer: IpAddr = format!("10.88.2.{idx}").parse().expect("idle peer");
            let mut rec = test_nonce_record(Uuid::from_u128(idx as u128), 5_000, now, 5_000, now, capacity);
            rec.memory_budget_bytes = Some(budget);
            rec.peer = Some(idle_peer);
            cache.check_and_record(rec).0.expect("idle peer entry must succeed");
        }

        // 1/23 of capacity is 100 entries and 1/23 of usable_budget is 10_000 bytes.
        // Coordinator sends 400 entries across 40 timestamps (4x the old 1/23 entry cap and
        // well above 1/23 of usable_budget) while global usage remains below 50%.
        for i in 0..400_u128 {
            let ts = 5_000 + (i / 10) as i64;
            let mut rec = test_nonce_record(Uuid::from_u128(10_000 + i), ts, now, ts, now, capacity);
            rec.memory_budget_bytes = Some(budget);
            rec.peer = Some(coordinator);
            cache
                .check_and_record(rec)
                .0
                .expect("asymmetric coordinator must not hit PeerQuota while global cache is under 50%");
        }
        assert_eq!(cache.peer_entries.get(&coordinator), Some(&400));
    }

    #[test]
    fn nonce_cache_isolates_noisy_peers_under_global_pressure() {
        let now = Instant::now();
        let noisy_a: IpAddr = "10.88.3.1".parse().expect("noisy a");
        let noisy_b: IpAddr = "10.88.3.2".parse().expect("noisy b");
        let honest: IpAddr = "10.88.3.99".parse().expect("honest");
        let mut cache = RpcNonceCache::default();
        let capacity = 200;

        // Register 8 quiet peers (total 10 active peers once noisy_a + noisy_b arrive).
        for idx in 10..18_u8 {
            let p: IpAddr = format!("10.88.3.{idx}").parse().expect("quiet peer");
            let mut rec = test_nonce_record(Uuid::from_u128(idx as u128), 6_000, now, 6_000, now, capacity);
            rec.peer = Some(p);
            cache.check_and_record(rec).0.expect("quiet peer admitted");
        }

        // Noisy A fills up to 90 entries (global = 98 <= 100 watermark, under 50% single-peer cap).
        for i in 0..90_u128 {
            let mut rec = test_nonce_record(Uuid::from_u128(1_000 + i), 6_000, now, 6_000, now, capacity);
            rec.peer = Some(noisy_a);
            cache.check_and_record(rec).0.expect("noisy_a below watermark");
        }

        // Noisy B pushes global entries past the 50% watermark (100); once above 100,
        // 1/active_peers (= 200/10 = 20) kicks in so noisy_a and noisy_b are isolated.
        let mut noisy_b_rejected = false;
        for i in 0..40_u128 {
            let mut rec = test_nonce_record(Uuid::from_u128(2_000 + i), 6_000, now, 6_000, now, capacity);
            rec.peer = Some(noisy_b);
            if let Err(err) = cache.check_and_record(rec).0 {
                assert_eq!(tonic_rpc_auth_failure_reason(&err), "replay_cache_peer_quota");
                noisy_b_rejected = true;
                break;
            }
        }
        assert!(noisy_b_rejected, "second noisy peer must hit 1/N PeerQuota once global cache crosses 50%");

        let mut noisy_a_over = test_nonce_record(Uuid::from_u128(3_000), 6_000, now, 6_000, now, capacity);
        noisy_a_over.peer = Some(noisy_a);
        let err = cache
            .check_and_record(noisy_a_over)
            .0
            .expect_err("noisy_a must be isolated under global pressure");
        assert_eq!(tonic_rpc_auth_failure_reason(&err), "replay_cache_peer_quota");

        // Honest low-rate peer must still be admitted cleanly under global pressure.
        let mut honest_rec = test_nonce_record(Uuid::from_u128(4_000), 6_000, now, 6_000, now, capacity);
        honest_rec.peer = Some(honest);
        cache
            .check_and_record(honest_rec)
            .0
            .expect("honest peer must remain admitted under global pressure");
    }

    #[test]
    fn stream_auth_frames_verify_and_reject_tamper_reorder_and_cross_domain_replay() {
        crate::runtime::sources::ensure_test_rpc_secret();
        let nonce = Uuid::new_v4();
        let url =
            format!("http://127.0.0.1:9000/rustfs/rpc/read_file_stream?disk=d1&stream_auth=framed-v1&stream_auth_nonce={nonce}");
        let payload = b"erasure-shard-bytes";

        let frame =
            encode_stream_auth_data_frame(StreamResponseAuthDomain::ReadFileStream, &url, &Method::GET, nonce, 0, payload)
                .expect("data frame should encode");
        let header: [u8; STREAM_RESPONSE_DATA_HEADER_LEN] =
            frame[..STREAM_RESPONSE_DATA_HEADER_LEN].try_into().expect("header length");
        verify_stream_auth_data_frame(StreamResponseAuthDomain::ReadFileStream, &url, &Method::GET, nonce, 0, &header, payload)
            .expect("valid data frame must verify");

        // Payload bit flip rejected.
        let mut tampered_payload = payload.to_vec();
        tampered_payload[0] ^= 0x01;
        assert!(
            verify_stream_auth_data_frame(
                StreamResponseAuthDomain::ReadFileStream,
                &url,
                &Method::GET,
                nonce,
                0,
                &header,
                &tampered_payload,
            )
            .is_err()
        );

        // Sequence reorder rejected.
        assert!(
            verify_stream_auth_data_frame(
                StreamResponseAuthDomain::ReadFileStream,
                &url,
                &Method::GET,
                nonce,
                1,
                &header,
                payload,
            )
            .is_err()
        );

        // Cross-domain replay (ReadFileStream frame verified as WalkDir) rejected.
        assert!(
            verify_stream_auth_data_frame(StreamResponseAuthDomain::WalkDir, &url, &Method::GET, nonce, 0, &header, payload,)
                .is_err()
        );

        // Cross-request replay (different nonce) rejected.
        assert!(
            verify_stream_auth_data_frame(
                StreamResponseAuthDomain::ReadFileStream,
                &url,
                &Method::GET,
                Uuid::new_v4(),
                0,
                &header,
                payload,
            )
            .is_err()
        );

        // EOF frame verification and digest/length mismatch rejection.
        let digest: [u8; 32] = Sha256::digest(payload).into();
        let eof = encode_stream_auth_eof_frame(
            StreamResponseAuthDomain::ReadFileStream,
            &url,
            &Method::GET,
            nonce,
            1,
            payload.len() as u64,
            &digest,
        )
        .expect("eof frame should encode");
        verify_stream_auth_eof_frame(
            StreamResponseAuthDomain::ReadFileStream,
            &url,
            &Method::GET,
            nonce,
            1,
            payload.len() as u64,
            &digest,
            &eof,
        )
        .expect("valid EOF frame must verify");

        assert!(
            verify_stream_auth_eof_frame(
                StreamResponseAuthDomain::ReadFileStream,
                &url,
                &Method::GET,
                nonce,
                1,
                payload.len() as u64 + 1,
                &digest,
                &eof,
            )
            .is_err()
        );
    }

    #[test]
    fn capability_bitset_proof_roundtrip_and_negative_security_checks() {
        ensure_test_rpc_secret();
        let audience = "node-a:9000";
        let challenge = Uuid::new_v4();
        let topology = "topology-fingerprint-sha256-a";
        let reader_bits = FleetCapabilityRuntime::local_supported_reader_bits();
        let writer_bits = CapabilityBits::SHARD_INTEGRITY_WRITE_V1 | CapabilityBits::RPC_BODY_DIGEST_STRICT_V1;

        // 1.0.x peer omitting capability bitset headers returns Unsupported with zero error.
        let legacy_headers = tonic_boot_epoch_response_headers(audience, challenge).expect("legacy boot epoch headers");
        let legacy_obs = verify_tonic_peer_capability_bitset_response(audience, challenge, topology, &legacy_headers)
            .expect("missing bitset headers from 1.0.x peer must not fail");
        assert_eq!(
            legacy_obs,
            PeerCapabilityBitsetObservation::Unsupported {
                boot_epoch: tonic_rpc_boot_epoch(),
            }
        );

        // 1.1.0+ peer with both msgpack capability and versioned capability bitset proof.
        let headers = tonic_boot_epoch_response_headers_with_capabilities(
            audience,
            challenge,
            true,
            Some(CapabilityBitsetAdvertisement {
                bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
                supported_reader_bits: reader_bits,
                active_writer_bits: writer_bits,
                topology_fingerprint: topology,
            }),
        )
        .expect("capability bitset headers must build");

        // msgpack-compat-manifest-v1 remains completely independent and valid.
        let msgpack = verify_tonic_peer_msgpack_capabilities_response(audience, challenge, &headers)
            .expect("msgpack capability proof must remain valid alongside bitset proof");
        assert!(msgpack.msgpack_compat_manifest);
        assert_eq!(msgpack.boot_epoch, tonic_rpc_boot_epoch());

        let observed = verify_tonic_peer_capability_bitset_response(audience, challenge, topology, &headers)
            .expect("valid capability bitset proof must verify");
        assert_eq!(
            observed,
            PeerCapabilityBitsetObservation::Supported(AuthenticatedPeerCapabilityBitset {
                boot_epoch: tonic_rpc_boot_epoch(),
                bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
                supported_reader_bits: reader_bits,
                active_writer_bits: writer_bits,
            })
        );

        // Wrong audience rejected.
        assert!(verify_tonic_peer_capability_bitset_response("node-b:9000", challenge, topology, &headers).is_err());

        // Wrong challenge rejected.
        assert!(verify_tonic_peer_capability_bitset_response(audience, Uuid::new_v4(), topology, &headers).is_err());

        // Stale / mismatched boot epoch rejected.
        let stale_epoch = Uuid::from_u128(tonic_rpc_boot_epoch().as_u128() ^ 1);
        assert!(
            verify_tonic_peer_capability_bitset_for_authenticated_epoch(audience, challenge, stale_epoch, topology, &headers)
                .is_err()
        );

        // Wrong topology fingerprint rejected.
        assert!(
            verify_tonic_peer_capability_bitset_response(audience, challenge, "topology-fingerprint-sha256-b", &headers).is_err()
        );

        // Tampered bitset value rejected.
        let mut tampered_bits = headers.clone();
        tampered_bits.insert(
            RPC_CAPABILITY_BITSET_HEADER,
            HeaderValue::from_str(&format!(
                "v1:{:016x}:{:016x}",
                reader_bits.bits(),
                (writer_bits | CapabilityBits::KMS_ENVELOPE_AAD_WRITE_V1).bits()
            ))
            .expect("header value"),
        );
        assert!(verify_tonic_peer_capability_bitset_response(audience, challenge, topology, &tampered_bits).is_err());

        // Unknown bitset version rejected on both parse and build.
        let mut unknown_version = headers.clone();
        unknown_version.insert(
            RPC_CAPABILITY_BITSET_HEADER,
            HeaderValue::from_str(&format!("v2:{:016x}:{:016x}", reader_bits.bits(), writer_bits.bits())).expect("header value"),
        );
        assert!(verify_tonic_peer_capability_bitset_response(audience, challenge, topology, &unknown_version).is_err());
        assert!(
            tonic_boot_epoch_response_headers_with_capabilities(
                audience,
                challenge,
                false,
                Some(CapabilityBitsetAdvertisement {
                    bitset_version: 2,
                    supported_reader_bits: reader_bits,
                    active_writer_bits: writer_bits,
                    topology_fingerprint: topology,
                }),
            )
            .is_err()
        );

        // Tampered proof, missing proof, missing bitset, and duplicate headers all rejected.
        let mut forged_proof = headers.clone();
        forged_proof.insert(RPC_CAPABILITY_BITSET_PROOF_HEADER, HeaderValue::from_static("forged"));
        assert!(verify_tonic_peer_capability_bitset_response(audience, challenge, topology, &forged_proof).is_err());

        let mut missing_proof = headers.clone();
        missing_proof.remove(RPC_CAPABILITY_BITSET_PROOF_HEADER);
        assert!(verify_tonic_peer_capability_bitset_response(audience, challenge, topology, &missing_proof).is_err());

        let mut missing_bitset = headers.clone();
        missing_bitset.remove(RPC_CAPABILITY_BITSET_HEADER);
        assert!(verify_tonic_peer_capability_bitset_response(audience, challenge, topology, &missing_bitset).is_err());

        let mut duplicate_bitset = headers.clone();
        let original = headers
            .get(RPC_CAPABILITY_BITSET_HEADER)
            .expect("bitset header present")
            .clone();
        duplicate_bitset.append(RPC_CAPABILITY_BITSET_HEADER, original);
        assert!(verify_tonic_peer_capability_bitset_response(audience, challenge, topology, &duplicate_bitset).is_err());

        // Empty and whitespace-only topology fingerprints must fail closed on both generation and verification.
        for blank_topology in ["", "   ", "\t\n"] {
            assert!(
                tonic_boot_epoch_response_headers_with_capabilities(
                    audience,
                    challenge,
                    false,
                    Some(CapabilityBitsetAdvertisement {
                        bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
                        supported_reader_bits: reader_bits,
                        active_writer_bits: writer_bits,
                        topology_fingerprint: blank_topology,
                    }),
                )
                .is_err(),
                "blank topology fingerprint {blank_topology:?} must fail proof generation"
            );
            assert!(
                verify_tonic_peer_capability_bitset_response(audience, challenge, blank_topology, &headers).is_err(),
                "blank topology fingerprint {blank_topology:?} must fail proof verification"
            );
        }

        // Malformed hex (uppercase, short width, extra segment) rejected.
        for bad in [
            "v1:0000000000000055:000000000000000A",
            "v1:55:0",
            "v1:0000000000000055:0000000000000000:extra",
            "v1:0000000000000055:0000000000000000 ",
            "",
        ] {
            assert!(parse_capability_bitset_header(bad).is_err(), "malformed header {bad:?} must fail");
        }
    }

    proptest::proptest! {
        #[test]
        fn capability_bitset_header_roundtrips_all_u64_pairs(reader_raw in proptest::prelude::any::<u64>(), writer_raw in proptest::prelude::any::<u64>()) {
            let reader = CapabilityBits::from_raw(reader_raw);
            let writer = CapabilityBits::from_raw(writer_raw);
            let encoded = format_capability_bitset_header_value(RPC_CAPABILITY_BITSET_VERSION_V1, reader, writer)
                .expect("v1 bitset header must encode");
            let (version, decoded_reader, decoded_writer) =
                parse_capability_bitset_header(encoded.to_str().expect("ascii bitset header")).expect("encoded v1 header must decode");
            proptest::prop_assert_eq!(version, RPC_CAPABILITY_BITSET_VERSION_V1);
            proptest::prop_assert_eq!(decoded_reader, reader);
            proptest::prop_assert_eq!(decoded_writer, writer);
        }

        #[test]
        fn capability_bitset_header_parser_never_panics_on_arbitrary_input(raw in ".*") {
            let _ = parse_capability_bitset_header(&raw);
        }
    }

    #[test]
    fn stream_response_auth_v2_gmac_verifies_and_rejects_tamper_reorder_and_replay() {
        crate::runtime::sources::ensure_test_rpc_secret();
        let nonce = Uuid::new_v4();
        let url =
            format!("http://127.0.0.1:9000/rustfs/rpc/read_file_stream?disk=d1&stream_auth=framed-v2&stream_auth_nonce={nonce}");
        let mut sealer = StreamResponseAuthSealer::new(
            StreamResponseAuthVersion::QueryV2,
            StreamResponseAuthDomain::ReadFileStream,
            &url,
            &Method::GET,
            nonce,
        )
        .expect("v2 sealer");
        let mut verifier = StreamResponseAuthVerifier::new(
            StreamResponseAuthVersion::QueryV2,
            StreamResponseAuthDomain::ReadFileStream,
            &url,
            &Method::GET,
            nonce,
        )
        .expect("v2 verifier");

        let p0 = b"chunk-zero-payload";
        let p1 = b"chunk-one-payload-longer";
        let (h0, l0) = sealer.encode_data_header(0, p0).expect("h0");
        let (h1, l1) = sealer.encode_data_header(1, p1).expect("h1");
        assert_eq!(l0, STREAM_RESPONSE_V2_DATA_HEADER_LEN);
        assert_eq!(l1, STREAM_RESPONSE_V2_DATA_HEADER_LEN);
        let eof = sealer.encode_eof_frame(2, (p0.len() + p1.len()) as u64).expect("eof");

        let mut tampered = p0.to_vec();
        tampered[0] ^= 0x01;
        assert_eq!(
            verifier
                .verify_data_frame(0, &h0[..l0], &tampered)
                .expect_err("tamper rejected")
                .kind(),
            std::io::ErrorKind::PermissionDenied
        );
        assert!(verifier.verify_data_frame(0, &h1[..l1], p1).is_err());
        let mut wrong_domain = StreamResponseAuthVerifier::new(
            StreamResponseAuthVersion::QueryV2,
            StreamResponseAuthDomain::WalkDir,
            &url,
            &Method::GET,
            nonce,
        )
        .expect("wrong domain verifier");
        assert_eq!(
            wrong_domain
                .verify_data_frame(0, &h0[..l0], p0)
                .expect_err("cross-domain rejected")
                .kind(),
            std::io::ErrorKind::PermissionDenied
        );

        verifier.verify_data_frame(0, &h0[..l0], p0).expect("frame 0 ok");
        verifier.verify_data_frame(1, &h1[..l1], p1).expect("frame 1 ok");
        verifier
            .verify_eof_frame(2, (p0.len() + p1.len()) as u64, &eof)
            .expect("eof ok");
        assert!(verifier.verify_eof_frame(2, (p0.len() + p1.len() + 1) as u64, &eof).is_err());
    }

    #[test]
    fn stream_auth_mac_template_matches_stateless_helpers_byte_for_byte() {
        crate::runtime::sources::ensure_test_rpc_secret();
        let nonce = Uuid::new_v4();
        let url =
            format!("http://127.0.0.1:9000/rustfs/rpc/read_file_stream?disk=d1&stream_auth=framed-v1&stream_auth_nonce={nonce}");
        let payload = b"erasure-shard-bytes-for-template-check";
        let template = StreamAuthMacTemplate::new(StreamResponseAuthDomain::ReadFileStream, &url, &Method::GET, nonce)
            .expect("template init");

        let legacy_frame =
            encode_stream_auth_data_frame(StreamResponseAuthDomain::ReadFileStream, &url, &Method::GET, nonce, 7, payload)
                .expect("legacy encode");
        let fast_header = template.encode_data_header(7, payload).expect("template encode");
        assert_eq!(&fast_header[..], &legacy_frame[..STREAM_RESPONSE_DATA_HEADER_LEN]);
        template.verify_data_frame(7, &fast_header, payload).expect("template verify");
        verify_stream_auth_data_frame(
            StreamResponseAuthDomain::ReadFileStream,
            &url,
            &Method::GET,
            nonce,
            7,
            &fast_header,
            payload,
        )
        .expect("legacy verify");

        let digest: [u8; 32] = Sha256::digest(payload).into();
        let legacy_eof = encode_stream_auth_eof_frame(
            StreamResponseAuthDomain::ReadFileStream,
            &url,
            &Method::GET,
            nonce,
            8,
            payload.len() as u64,
            &digest,
        )
        .expect("legacy eof");
        let fast_eof = template.encode_eof_frame(8, payload.len() as u64, &digest);
        assert_eq!(fast_eof, legacy_eof);
        template
            .verify_eof_frame(8, payload.len() as u64, &digest, &fast_eof)
            .expect("template eof verify");
    }

    #[test]
    fn delete_recovery_streaming_digest_matches_buffered_body() {
        let request = rustfs_protos::proto_gen::node_service::RecoverDeleteTransactionRequest {
            disk: "/data/1".into(),
            volume: "bucket".into(),
            protocol_version: 2,
            operation: vec![0x81; 256 * 1024].into(),
        };
        let bytes = rustfs_protos::canonical_recover_delete_transaction_request_body(&request).expect("canonical body");
        let expected: [u8; 32] = Sha256::digest(&bytes).into();
        let streaming =
            hash_canonical_body(|sink| rustfs_protos::write_canonical_recover_delete_transaction_request_body(&request, sink))
                .expect("streaming digest");
        assert_eq!(streaming, expected);
    }

    #[test]
    fn hash_canonical_body_matches_vec_builder_sha256() {
        let req = rustfs_protos::proto_gen::node_service::RenameDataRequest {
            disk: "/data/1".to_string(),
            src_volume: ".rustfs.sys".to_string(),
            src_path: "tmp/abc".to_string(),
            file_info: "{\"volume\":\"b\"}".to_string(),
            dst_volume: "b".to_string(),
            dst_path: "obj".to_string(),
            file_info_bin: bytes::Bytes::from_static(b"\x81\xa1a\x01"),
            scanner_publication_lease_token: bytes::Bytes::from_static(b"lease-1"),
            bucket_incarnation_id: bytes::Bytes::from_static(b"0123456789abcdef"),
        };
        let legacy_bytes = rustfs_protos::canonical_rename_data_request_body(&req).expect("legacy body");
        let legacy_sha: [u8; 32] = Sha256::digest(&legacy_bytes).into();
        let streaming_sha = hash_canonical_body(|sink| rustfs_protos::write_canonical_rename_data_request_body(&req, sink))
            .expect("streaming sha");
        assert_eq!(streaming_sha, legacy_sha);
    }

    #[tokio::test]
    async fn in_place_tonic_auth_and_stack_formatters_match_canonical_verification() {
        ensure_test_rpc_secret();

        // Exhaustive boundary checks on stack integer formatting.
        for sample in [0_i64, -1, 1, -1_700_000_000, 1_797_241_100, i64::MIN, i64::MAX] {
            let mut buf = [0u8; 24];
            assert_eq!(format_i64_ascii(sample, &mut buf), sample.to_string());
        }

        // Stack base64 verifier must reject non-44-char, 31-byte `==`-padded, 33-byte unpadded 44-char,
        // and 48+ char inputs without panicking across all 5 HMAC and peer-proof verifiers.
        let templates = shared_rpc_hmac_templates().expect("shared HMAC templates");
        let mut mac = templates.base.clone();
        mac.update(b"sample");
        let valid_hv = encode_hmac_base64_header(mac).expect("valid signature header");
        let valid_str = valid_hv.to_str().expect("ascii base64");
        let mut check_mac = templates.base.clone();
        check_mac.update(b"sample");
        assert!(verify_hmac_base64(check_mac, valid_str));

        let thirty_one_bytes_b64 = base64_simd::STANDARD.encode_to_string([0u8; 31]);
        assert_eq!(thirty_one_bytes_b64.len(), 44);
        let unpadded_44_as = "A".repeat(44); // decodes to 33 bytes if unguarded!
        let oversized_48_as = "A".repeat(48);
        let oversized_1k = "A".repeat(1024);
        let non_eq_44 = format!("{}B", &valid_str[..43]);
        let challenge = Uuid::new_v4();
        let epoch = tonic_rpc_boot_epoch();
        let now_str = OffsetDateTime::now_utc().unix_timestamp().to_string();

        for malformed in [
            "",
            &valid_str[..43],
            &thirty_one_bytes_b64,
            &unpadded_44_as,
            &oversized_48_as,
            &oversized_1k,
            &non_eq_44,
        ] {
            let mut m = templates.base.clone();
            m.update(b"sample");
            assert!(
                !verify_hmac_base64(m, malformed),
                "verify_hmac_base64 must reject len={}",
                malformed.len()
            );
            assert!(verify_boot_epoch_proof_with_templates(templates, "node-a:9000", challenge, epoch, malformed).is_err());
            assert!(
                verify_replay_cache_capability_proof_with_templates(templates, "node-a:9000", challenge, epoch, malformed)
                    .is_err()
            );
            assert!(
                verify_msgpack_manifest_capability_proof_with_templates(templates, "node-a:9000", challenge, epoch, malformed)
                    .is_err()
            );
            assert!(
                verify_capability_bitset_proof_with_templates(
                    templates,
                    "node-a:9000",
                    challenge,
                    epoch,
                    RPC_CAPABILITY_BITSET_VERSION_V1,
                    CapabilityBits::EMPTY,
                    CapabilityBits::EMPTY,
                    "topo-fp",
                    malformed,
                )
                .is_err()
            );

            if let Ok(bad_hv) = HeaderValue::from_str(malformed) {
                let mut legacy_hdrs = HeaderMap::new();
                legacy_hdrs.insert(TIMESTAMP_HEADER_NAME, HeaderValue::from_str(&now_str).expect("ts"));
                legacy_hdrs.insert(SIGNATURE_HEADER_NAME, bad_hv.clone());
                assert!(verify_rpc_signature("/rustfs/rpc/read_file_stream", &Method::GET, &legacy_hdrs).is_err());

                let mut v2_hdrs =
                    gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "Ping", None).expect("valid v2 base");
                v2_hdrs.insert(RPC_SIGNATURE_V2_HEADER_NAME, bad_hv);
                assert!(verify_tonic_rpc_signature("node-a:9000", "/node_service.NodeService/Ping", &v2_hdrs).is_err());
            }
        }

        // Positive test for 1-second TONIC_LEGACY_STAMP_CACHE foreground/background slot isolation.
        let fg_hdrs = with_rpc_background_request(false, async {
            gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "Ping", None).expect("fg headers")
        })
        .await;
        let bg_hdrs = with_rpc_background_request(true, async {
            gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "Ping", None).expect("bg headers")
        })
        .await;
        let mut fg_legacy_only = HeaderMap::new();
        fg_legacy_only.insert(TIMESTAMP_HEADER_NAME, fg_hdrs.get(&TIMESTAMP_HEADER_NAME).expect("fg ts").clone());
        fg_legacy_only.insert(SIGNATURE_HEADER_NAME, fg_hdrs.get(&SIGNATURE_HEADER_NAME).expect("fg sig").clone());
        verify_rpc_signature(TONIC_RPC_PREFIX, &Method::GET, &fg_legacy_only).expect("fg legacy stamp must verify as fg");
        let mut fg_marked_bg = fg_legacy_only.clone();
        fg_marked_bg.insert(
            RPC_BACKGROUND_ADMISSION_HEADER_NAME,
            HeaderValue::from_static(RPC_BACKGROUND_ADMISSION_V1),
        );
        assert!(
            verify_rpc_signature(TONIC_RPC_PREFIX, &Method::GET, &fg_marked_bg).is_err(),
            "fg cached legacy stamp must fail when claimed as background"
        );

        let mut bg_legacy_only = HeaderMap::new();
        bg_legacy_only.insert(TIMESTAMP_HEADER_NAME, bg_hdrs.get(&TIMESTAMP_HEADER_NAME).expect("bg ts").clone());
        bg_legacy_only.insert(SIGNATURE_HEADER_NAME, bg_hdrs.get(&SIGNATURE_HEADER_NAME).expect("bg sig").clone());
        assert!(
            verify_rpc_signature(TONIC_RPC_PREFIX, &Method::GET, &bg_legacy_only).is_err(),
            "bg cached legacy stamp must fail when background header is stripped"
        );
        bg_legacy_only.insert(
            RPC_BACKGROUND_ADMISSION_HEADER_NAME,
            HeaderValue::from_static(RPC_BACKGROUND_ADMISSION_V1),
        );
        verify_rpc_signature(TONIC_RPC_PREFIX, &Method::GET, &bg_legacy_only).expect("bg legacy stamp must verify as bg");

        // Foreground + background + v2-only + body-bound in-place HeaderMap writers must verify cleanly.
        let digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        for background in [false, true] {
            with_rpc_background_request(background, async {
                let mut headers = HeaderMap::new();
                append_tonic_signature_headers(&mut headers, "node-a:9000", "node_service.NodeService", "WriteAll", Some(digest))
                    .expect("append v2 headers");
                let ts = headers
                    .get(&TIMESTAMP_HEADER_NAME)
                    .and_then(|v| v.to_str().ok())
                    .expect("timestamp")
                    .to_owned();
                append_tonic_replay_scope_headers_with_admission(
                    &mut headers,
                    "node-a:9000",
                    "/node_service.NodeService/WriteAll",
                    &ts,
                    digest,
                    tonic_rpc_boot_epoch(),
                    background,
                )
                .expect("append v3 headers");
                verify_tonic_rpc_signature("node-a:9000", "/node_service.NodeService/WriteAll", &headers)
                    .expect("in-place v2+v3 headers must verify");
            })
            .await;
        }

        with_v2_only_rpc_signing(async {
            let mut headers = HeaderMap::new();
            append_tonic_signature_headers(&mut headers, "node-a:9000", "node_service.NodeService", "Ping", None)
                .expect("append v2-only headers");
            assert!(!headers.contains_key(&SIGNATURE_HEADER_NAME));
            verify_tonic_rpc_signature("node-a:9000", "/node_service.NodeService/Ping", &headers)
                .expect("v2-only in-place headers must verify");
        })
        .await;
    }

    #[tokio::test]
    async fn independent_rfc2104_hmac_oracle_matches_all_wire_domains() {
        ensure_test_rpc_secret();
        let secret = get_shared_secret().expect("configured RPC secret");
        let rfc2104_hmac_sha256 = |parts: &[&[u8]]| -> [u8; 32] {
            let mut key_block = [0u8; 64];
            if secret.len() > 64 {
                let hashed = Sha256::digest(secret.as_bytes());
                key_block[..32].copy_from_slice(&hashed);
            } else {
                key_block[..secret.len()].copy_from_slice(secret.as_bytes());
            }
            let mut ipad = [0x36_u8; 64];
            let mut opad = [0x5c_u8; 64];
            for idx in 0..64 {
                ipad[idx] ^= key_block[idx];
                opad[idx] ^= key_block[idx];
            }
            let mut inner = Sha256::new();
            inner.update(ipad);
            for part in parts {
                inner.update(part);
            }
            let inner_digest = inner.finalize();
            let mut outer = Sha256::new();
            outer.update(opad);
            outer.update(inner_digest);
            outer.finalize().into()
        };
        let oracle_b64 = |parts: &[&[u8]]| -> String { base64_simd::STANDARD.encode_to_string(rfc2104_hmac_sha256(parts)) };
        let oracle_vec = |parts: &[&[u8]]| -> Vec<u8> { rfc2104_hmac_sha256(parts).to_vec() };

        let digest = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
        let peer_epoch = Uuid::new_v4();
        for background in [false, true] {
            let bg_prefix: &[u8] = if background {
                b"rustfs-rpc-background-admission-v1\0"
            } else {
                b""
            };
            with_rpc_background_request(background, async {
                // 1. HTTP v1 signature.
                let http_hdrs = gen_signature_headers("http://127.0.0.1:9000/rustfs/rpc/read_file_stream?disk=d1", &Method::GET)
                    .expect("http sig headers");
                let http_ts = http_hdrs.get(&TIMESTAMP_HEADER_NAME).expect("ts").to_str().expect("str");
                let expected_http_sig = oracle_b64(&[
                    bg_prefix,
                    b"/rustfs/rpc/read_file_stream?disk=d1|",
                    b"GET|",
                    http_ts.as_bytes(),
                ]);
                assert_eq!(
                    http_hdrs.get(&SIGNATURE_HEADER_NAME).expect("sig").to_str().expect("str"),
                    expected_http_sig
                );

                // 2. Tonic v1 + v2 + v3 signatures.
                let mut tonic_hdrs =
                    gen_tonic_signature_headers("node-a:9000", "node_service.NodeService", "WriteAll", Some(digest))
                        .expect("tonic v2 headers");
                let ts = tonic_hdrs
                    .get(&TIMESTAMP_HEADER_NAME)
                    .expect("ts")
                    .to_str()
                    .expect("str")
                    .to_owned();
                let nonce = tonic_hdrs
                    .get(&RPC_NONCE_HEADER_NAME)
                    .expect("nonce")
                    .to_str()
                    .expect("str")
                    .to_owned();
                let expected_legacy = oracle_b64(&[bg_prefix, b"/node_service.NodeService|", b"GET|", ts.as_bytes()]);
                assert_eq!(
                    tonic_hdrs.get(&SIGNATURE_HEADER_NAME).expect("legacy").to_str().expect("str"),
                    expected_legacy
                );
                let expected_v2 = oracle_b64(&[
                    bg_prefix,
                    b"rustfs-rpc-auth-v2|",
                    b"node-a:9000|",
                    b"/node_service.NodeService/WriteAll|POST|",
                    ts.as_bytes(),
                    b"|",
                    nonce.as_bytes(),
                    b"|",
                    digest.as_bytes(),
                ]);
                assert_eq!(
                    tonic_hdrs
                        .get(&RPC_SIGNATURE_V2_HEADER_NAME)
                        .expect("v2")
                        .to_str()
                        .expect("str"),
                    expected_v2
                );

                append_tonic_replay_scope_headers_with_admission(
                    &mut tonic_hdrs,
                    "node-a:9000",
                    "/node_service.NodeService/WriteAll",
                    &ts,
                    digest,
                    peer_epoch,
                    background,
                )
                .expect("tonic v3 headers");
                let v3_nonce_str = tonic_hdrs
                    .get(&RPC_REPLAY_SCOPE_NONCE_HEADER_NAME)
                    .expect("v3 nonce")
                    .to_str()
                    .expect("str");
                let v3_nonce = Uuid::parse_str(v3_nonce_str).expect("valid v3 uuid");
                let expected_v3 = oracle_b64(&[
                    bg_prefix,
                    b"rustfs-rpc-replay-scope-v3\0",
                    b"node-a:9000|",
                    b"/node_service.NodeService/WriteAll|POST|",
                    ts.as_bytes(),
                    b"|",
                    v3_nonce.as_bytes(),
                    b"|",
                    digest.as_bytes(),
                    b"|",
                    peer_epoch.as_bytes(),
                ]);
                assert_eq!(
                    tonic_hdrs
                        .get(&RPC_REPLAY_SCOPE_SIGNATURE_HEADER_NAME)
                        .expect("v3")
                        .to_str()
                        .expect("str"),
                    expected_v3
                );
            })
            .await;
        }

        // 3. Boot-epoch, replay-cache, msgpack, and capability-bitset response proofs.
        let challenge = Uuid::new_v4();
        let local_epoch = tonic_rpc_boot_epoch();
        let reader_bits = CapabilityBits::from_raw(0x1122_3344_5566_7788);
        let writer_bits = CapabilityBits::from_raw(0x0000_0000_0000_0005);
        let audience = "node-a:9000";
        let topology = "topo-sha256-xyz";
        let resp_hdrs = tonic_boot_epoch_response_headers_with_capabilities(
            audience,
            challenge,
            true,
            Some(CapabilityBitsetAdvertisement {
                bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
                supported_reader_bits: reader_bits,
                active_writer_bits: writer_bits,
                topology_fingerprint: topology,
            }),
        )
        .expect("response capability headers");

        assert_eq!(
            resp_hdrs
                .get(&RPC_BOOT_EPOCH_PROOF_HEADER_NAME)
                .expect("boot proof")
                .to_str()
                .expect("str"),
            oracle_b64(&[
                b"rustfs-rpc-boot-epoch-proof-v1\0",
                b"node-a:9000|",
                challenge.as_bytes(),
                local_epoch.as_bytes(),
            ])
        );
        assert_eq!(
            resp_hdrs
                .get(&RPC_REPLAY_CACHE_CAPABILITY_PROOF_HEADER_NAME)
                .expect("replay cap proof")
                .to_str()
                .expect("str"),
            oracle_b64(&[
                b"rustfs-rpc-replay-cache-capability-proof-v1\0",
                b"node-a:9000|",
                challenge.as_bytes(),
                b"|",
                local_epoch.as_bytes(),
                b"|dynamic-replay-cache-v1",
            ])
        );
        assert_eq!(
            resp_hdrs
                .get(&RPC_MSGPACK_MANIFEST_CAPABILITY_PROOF_HEADER_NAME)
                .expect("msgpack cap proof")
                .to_str()
                .expect("str"),
            oracle_b64(&[
                b"rustfs-rpc-msgpack-manifest-capability-proof-v1\0",
                b"node-a:9000|",
                challenge.as_bytes(),
                b"|",
                local_epoch.as_bytes(),
                b"|msgpack-compat-manifest-v1",
            ])
        );
        assert_eq!(
            resp_hdrs
                .get(&RPC_CAPABILITY_BITSET_PROOF_HEADER_NAME)
                .expect("bitset proof")
                .to_str()
                .expect("str"),
            oracle_b64(&[
                b"rustfs-rpc-capability-bitset-proof-v1\0",
                &(audience.len() as u64).to_be_bytes(),
                audience.as_bytes(),
                b"|",
                challenge.as_bytes(),
                b"|",
                local_epoch.as_bytes(),
                b"|",
                &1_u32.to_be_bytes(),
                b"|",
                &reader_bits.bits().to_be_bytes(),
                b"|",
                &writer_bits.bits().to_be_bytes(),
                b"|",
                &(topology.len() as u64).to_be_bytes(),
                topology.as_bytes(),
            ])
        );

        // 4. Tonic response proof, put_file auth trailer + capability, and ns_scanner capability proofs.
        let resp_body = b"resp-body";
        let resp_proof = sign_tonic_rpc_response_proof(resp_body).expect("response proof");
        assert_eq!(
            resp_proof,
            oracle_vec(&[
                b"rustfs-rpc-response-proof-v1\0",
                &(resp_body.len() as u64).to_be_bytes(),
                resp_body,
            ])
        );

        let trailer =
            build_put_file_auth_trailer("http://127.0.0.1:9000/rustfs/rpc/put_file?disk=d1", &Method::PUT, challenge, digest)
                .expect("put_file auth trailer");
        let trailer_mac_offset = PUT_FILE_AUTH_TRAILER_MAGIC.len() + PUT_FILE_AUTH_TRAILER_DIGEST_LEN;
        assert_eq!(
            &trailer[trailer_mac_offset..],
            oracle_vec(&[
                b"rustfs-http-put-file-auth-v1\0",
                b"/rustfs/rpc/put_file?disk=d1|PUT|",
                challenge.as_bytes(),
                b"|",
                digest.as_bytes(),
            ])
            .as_slice()
        );

        let put_cap = sign_put_file_capability(challenge, local_epoch, PUT_FILE_CAPABILITY_VERSION).expect("put_file cap");
        assert_eq!(
            put_cap,
            oracle_vec(&[
                b"rustfs-http-put-file-capability-v1\0",
                challenge.as_bytes(),
                local_epoch.as_bytes(),
                &PUT_FILE_CAPABILITY_VERSION.to_be_bytes(),
            ])
        );
        let scanner_cap =
            sign_ns_scanner_capability_with_usage_capabilities(challenge, local_epoch, true, true, true, true).expect("scanner");
        assert_eq!(
            scanner_cap,
            oracle_vec(&[
                b"rustfs-ns-scanner-capability-v3",
                &NS_SCANNER_PROTOCOL_VERSION.to_be_bytes(),
                challenge.as_bytes(),
                local_epoch.as_bytes(),
                b"rustfs-ns-scanner-tier-registry-generation-v1",
                b"rustfs-ns-scanner-checkpoint-coverage-v1",
                b"rustfs-ns-scanner-durable-progress-v1",
                b"rustfs-ns-scanner-complete-observation-v1",
            ])
        );
    }

    proptest::proptest! {
        #[test]
        fn malformed_base64_tags_never_panic_any_verifier(raw in ".*") {
            ensure_test_rpc_secret();
            let templates = shared_rpc_hmac_templates().expect("shared HMAC templates");
            let challenge = Uuid::from_u128(1);
            let epoch = Uuid::from_u128(2);
            let _ = decode_hmac_tag_base64(&raw);
            let _ = verify_hmac_base64(templates.base.clone(), &raw);
            let _ = verify_boot_epoch_proof_with_templates(templates, "node-a:9000", challenge, epoch, &raw);
            let _ = verify_replay_cache_capability_proof_with_templates(templates, "node-a:9000", challenge, epoch, &raw);
            let _ = verify_msgpack_manifest_capability_proof_with_templates(templates, "node-a:9000", challenge, epoch, &raw);
            let _ = verify_capability_bitset_proof_with_templates(
                templates,
                "node-a:9000",
                challenge,
                epoch,
                RPC_CAPABILITY_BITSET_VERSION_V1,
                CapabilityBits::EMPTY,
                CapabilityBits::EMPTY,
                "topo",
                &raw,
            );
        }
    }

    /// A node signs with one RPC secret and accepts two, so the secret can be
    /// rotated without downtime. Every verifier is driven through the same
    /// cases with the sender and the receiver modeled as nodes whose secrets
    /// differ.
    mod accept_only_secret {
        use super::*;
        use std::cell::RefCell;
        use std::io::ErrorKind;

        const SIGNING: &str = "rotation-signing-secret";
        const ACCEPT_ONLY: &str = "rotation-accept-only-secret";
        const UNRELATED: &str = "rotation-unrelated-secret";
        const AUDIENCE: &str = "node-a:9000";
        const SERVICE: &str = "node_service.NodeService";
        const PING_PATH: &str = "/node_service.NodeService/Ping";
        const TOPOLOGY: &str = "topology-fingerprint-sha256-a";
        const STREAM_DOMAIN: StreamResponseAuthDomain = StreamResponseAuthDomain::ReadFileStream;
        const STREAM_URL: &str = "http://node-a:9000/rustfs/rpc/read_file_stream?disk=disk-a&volume=bucket&path=object";

        /// `sign` runs as the sending node and `verify` as the receiving node.
        /// Every case signs afresh, so a single-use artifact is never verified
        /// twice. `rejection` is the single-secret error for a wrong secret.
        fn assert_accepts_signing_and_accept_only_secrets<A>(
            sign: impl Fn() -> A,
            verify: impl Fn(&A) -> std::io::Result<()>,
            rejection: (ErrorKind, &str),
        ) {
            let rotating = [SIGNING, ACCEPT_ONLY];
            let sign_as = |secret: &str| with_test_rpc_secrets(&[secret], &sign);
            let verify_as = |secrets: &[&str], artifact: &A| with_test_rpc_secrets(secrets, || verify(artifact));
            let assert_rejected = |result: std::io::Result<()>, case: &str| {
                let err = result.expect_err(case);
                assert_eq!((err.kind(), err.to_string().as_str()), rejection, "{case}");
            };

            verify_as(&rotating, &sign_as(SIGNING)).expect("the verifier's signing secret must be accepted");
            verify_as(&rotating, &sign_as(ACCEPT_ONLY)).expect("the verifier's accept-only secret must be accepted");
            assert_rejected(verify_as(&rotating, &sign_as(UNRELATED)), "a third secret must be rejected");

            verify_as(&[SIGNING], &sign_as(SIGNING)).expect("a single-secret verifier must accept its own secret");
            assert_rejected(
                verify_as(&[SIGNING], &sign_as(ACCEPT_ONLY)),
                "without an accept-only secret a different secret must be rejected",
            );

            verify_as(&[SIGNING], &with_test_rpc_secrets(&rotating, &sign)).expect("a node must sign with its signing secret");
            assert_rejected(
                verify_as(&[ACCEPT_ONLY], &with_test_rpc_secrets(&rotating, &sign)),
                "a node must never sign with its accept-only secret",
            );

            let unresolved = verify_as(&[], &sign_as(SIGNING)).expect_err("verification must fail closed without a secret");
            assert_eq!(unresolved.to_string(), RPC_SECRET_REQUIRED_MESSAGE);
        }

        fn legacy_only(mut headers: HeaderMap) -> HeaderMap {
            for name in [
                RPC_AUTH_VERSION_HEADER,
                RPC_SIGNATURE_V2_HEADER,
                RPC_NONCE_HEADER,
                RPC_CONTENT_SHA256_HEADER,
            ] {
                headers.remove(name);
            }
            headers
        }

        fn replay_scoped_headers(content_sha256: Option<&str>) -> HeaderMap {
            let mut headers =
                gen_tonic_signature_headers(AUDIENCE, SERVICE, "Ping", content_sha256).expect("v2 headers should build");
            let timestamp = headers[TIMESTAMP_HEADER].to_str().expect("timestamp").to_string();
            let content_sha256 = headers[RPC_CONTENT_SHA256_HEADER]
                .to_str()
                .expect("content digest")
                .to_string();
            headers.extend(
                gen_tonic_replay_scope_headers(AUDIENCE, PING_PATH, &timestamp, &content_sha256, tonic_rpc_boot_epoch())
                    .expect("replay-scope headers should build"),
            );
            headers
        }

        fn header<'a>(headers: &'a HeaderMap, name: &str) -> &'a str {
            headers[name].to_str().expect("header should be text")
        }

        fn stream_template(nonce: Uuid) -> std::io::Result<StreamAuthMacTemplate> {
            StreamAuthMacTemplate::new(STREAM_DOMAIN, STREAM_URL, &Method::GET, nonce)
        }

        fn capability_bitset() -> CapabilityBitsetAdvertisement<'static> {
            CapabilityBitsetAdvertisement {
                bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
                supported_reader_bits: FleetCapabilityRuntime::local_supported_reader_bits(),
                active_writer_bits: CapabilityBits::SHARD_INTEGRITY_WRITE_V1,
                topology_fingerprint: TOPOLOGY,
            }
        }

        #[test]
        fn snapshot_tries_the_signing_secret_first_and_reports_its_error() {
            let snapshot = RpcHmacTemplateSnapshot::from_secrets(&[SIGNING, ACCEPT_ONLY, UNRELATED]).expect("snapshot");
            let tried = RefCell::new(Vec::new());
            let try_secrets = |accepted: Option<usize>| {
                tried.borrow_mut().clear();
                snapshot.verify(|templates| {
                    let secret = snapshot
                        .verification()
                        .position(|candidate| std::ptr::eq(candidate, templates))
                        .expect("templates of the snapshot");
                    tried.borrow_mut().push(secret);
                    if Some(secret) == accepted {
                        return Ok(secret);
                    }
                    Err(std::io::Error::other(format!("rejected by secret {secret}")))
                })
            };

            assert_eq!(try_secrets(Some(0)).expect("signing secret should match"), 0);
            assert_eq!(*tried.borrow(), [0]);
            assert_eq!(try_secrets(Some(1)).expect("accept-only secret should match"), 1);
            assert_eq!(*tried.borrow(), [0, 1]);
            let err = try_secrets(None).expect_err("no secret matches");
            assert_eq!(err.to_string(), "rejected by secret 0");
            assert_eq!(*tried.borrow(), [0, 1, 2]);

            let no_secret: [&str; 0] = [];
            assert!(
                RpcHmacTemplateSnapshot::from_secrets(&no_secret).is_err(),
                "an empty secret list must fail closed"
            );
        }

        #[test]
        fn test_secrets_list_the_signing_secret_first() {
            with_test_rpc_secrets(&[SIGNING, ACCEPT_ONLY], || {
                assert_eq!(get_shared_secret().expect("signing secret"), SIGNING);
                assert_eq!(get_verification_secrets().expect("verification secrets"), [SIGNING, ACCEPT_ONLY]);
                assert_eq!(accepted_rpc_hmac_templates().expect("templates").accept_only.len(), 1);
            });
            with_test_rpc_secrets(&[SIGNING], || {
                assert!(accepted_rpc_hmac_templates().expect("templates").accept_only.is_empty());
            });
            with_test_rpc_secrets(&[], || {
                assert!(get_shared_secret().is_err());
                assert!(get_verification_secrets().is_err());
                assert!(accepted_rpc_hmac_templates().is_err());
                assert!(shared_rpc_hmac_templates().is_err());
            });
        }

        #[test]
        fn process_templates_are_one_snapshot_that_test_secrets_do_not_replace() {
            ensure_test_rpc_secret();
            let process = accepted_rpc_hmac_templates().expect("process templates");
            assert!(std::ptr::eq(process, accepted_rpc_hmac_templates().expect("process templates")));
            assert!(std::ptr::eq(&process.signing, shared_rpc_hmac_templates().expect("signing templates")));
            assert!(process.accept_only.is_empty(), "an explicitly set secret has no accept-only secret");

            with_test_rpc_secrets(&[SIGNING, ACCEPT_ONLY], || {
                let node = accepted_rpc_hmac_templates().expect("test node templates");
                assert!(!std::ptr::eq(process, node));
                assert!(std::ptr::eq(&node.signing, shared_rpc_hmac_templates().expect("signing templates")));
            });
            assert!(std::ptr::eq(process, accepted_rpc_hmac_templates().expect("process templates")));
        }

        #[test]
        fn cached_legacy_grpc_stamp_belongs_to_the_secret_that_signed_it() {
            let timestamp = 1_700_000_000;
            let signing = SharedRpcHmacTemplates::from_secret(SIGNING).expect("templates");
            let (_, signature) = tonic_legacy_stamp(&signing, timestamp, false).expect("stamp");
            assert_eq!(
                signature,
                generate_signature(SIGNING, TONIC_RPC_PREFIX, &Method::GET, timestamp, false).as_str()
            );
            assert!(signing.tonic_legacy_stamps[0].read().is_some(), "the stamp is cached with its secret");
            assert_eq!(tonic_legacy_stamp(&signing, timestamp, false).expect("cached stamp").1, signature);

            // Another secret in the same second never serves that signature.
            let other = SharedRpcHmacTemplates::from_secret(ACCEPT_ONLY).expect("templates");
            let (_, other_signature) = tonic_legacy_stamp(&other, timestamp, false).expect("stamp");
            assert_eq!(
                other_signature,
                generate_signature(ACCEPT_ONLY, TONIC_RPC_PREFIX, &Method::GET, timestamp, false).as_str()
            );
        }

        #[test]
        fn http_request_signature_accepts_signing_and_accept_only_secrets() {
            let url = "http://node-a:9000/rustfs/rpc/read_file_stream?disk=disk-a&volume=bucket&path=object";
            assert_accepts_signing_and_accept_only_secrets(
                || gen_signature_headers(url, &Method::GET).expect("signature headers should build"),
                |headers| verify_rpc_signature(url, &Method::GET, headers),
                (ErrorKind::Other, "Invalid signature"),
            );
        }

        #[test]
        #[serial_test::serial(rpc_v1_fallback_counter)]
        fn tonic_legacy_signature_accepts_signing_and_accept_only_secrets() {
            let verify =
                |headers: &HeaderMap| verify_tonic_rpc_signature_with_policy(AUDIENCE, PING_PATH, headers, false, false, false);
            assert_accepts_signing_and_accept_only_secrets(
                || legacy_only(gen_tonic_signature_headers(AUDIENCE, SERVICE, "Ping", None).expect("headers should build")),
                verify,
                (ErrorKind::Other, "Invalid signature"),
            );

            let fallbacks = || global_internode_metrics().snapshot().signature_v1_fallback_total;
            let sign_as = |secret: &str| {
                with_test_rpc_secrets(&[secret], || {
                    legacy_only(gen_tonic_signature_headers(AUDIENCE, SERVICE, "Ping", None).expect("headers should build"))
                })
            };
            let before = fallbacks();
            with_test_rpc_secrets(&[SIGNING, ACCEPT_ONLY], || verify(&sign_as(ACCEPT_ONLY)))
                .expect("accept-only legacy signature should verify");
            assert_eq!(
                fallbacks(),
                before + 1,
                "an accepted legacy request counts once, whichever secret matched"
            );
            with_test_rpc_secrets(&[SIGNING, ACCEPT_ONLY], || verify(&sign_as(UNRELATED)))
                .expect_err("unrelated legacy signature must be rejected");
            assert_eq!(fallbacks(), before + 1, "a rejected legacy request must not count as a fallback");
        }

        #[test]
        fn tonic_v2_signature_accepts_signing_and_accept_only_secrets() {
            for content_sha256 in [None, Some("a".repeat(64))] {
                assert_accepts_signing_and_accept_only_secrets(
                    || {
                        gen_tonic_signature_headers(AUDIENCE, SERVICE, "Ping", content_sha256.as_deref())
                            .expect("v2 headers should build")
                    },
                    |headers| verify_tonic_rpc_signature_with_policy(AUDIENCE, PING_PATH, headers, true, false, false),
                    (ErrorKind::Other, "Invalid RPC v2 signature"),
                );
            }
        }

        #[test]
        fn tonic_replay_scope_signature_accepts_signing_and_accept_only_secrets() {
            for content_sha256 in [None, Some("b".repeat(64))] {
                assert_accepts_signing_and_accept_only_secrets(
                    || replay_scoped_headers(content_sha256.as_deref()),
                    |headers| verify_tonic_rpc_signature_with_policy(AUDIENCE, PING_PATH, headers, true, true, false),
                    (ErrorKind::Other, "Invalid RPC replay scope signature"),
                );
            }
        }

        #[test]
        fn accept_only_v2_signature_is_single_use_and_a_rejected_secret_reserves_no_nonce() {
            let digest = "c".repeat(64);
            let verify = |headers: &HeaderMap| {
                with_test_rpc_secrets(&[SIGNING, ACCEPT_ONLY], || {
                    verify_tonic_rpc_signature_with_policy(AUDIENCE, PING_PATH, headers, true, false, false)
                })
            };
            let headers = with_test_rpc_secrets(&[ACCEPT_ONLY], || {
                gen_tonic_signature_headers(AUDIENCE, SERVICE, "Ping", Some(&digest)).expect("v2 headers should build")
            });

            // The same nonce under a secret that no candidate matches.
            let mut forged = headers.clone();
            let forged_signature = generate_signature_v2(
                UNRELATED,
                SignatureV2Scope {
                    background: false,
                    audience: AUDIENCE,
                    service: SERVICE,
                    rpc_method: "Ping",
                    timestamp: header(&headers, TIMESTAMP_HEADER),
                    nonce: header(&headers, RPC_NONCE_HEADER),
                    content_sha256: &digest,
                },
            )
            .expect("forged signature should build");
            forged.insert(RPC_SIGNATURE_V2_HEADER, HeaderValue::from_str(&forged_signature).expect("header value"));
            let rejected = verify(&forged).expect_err("a third secret must be rejected");
            assert_eq!(rejected.to_string(), "Invalid RPC v2 signature");

            verify(&headers).expect("the rejected attempt must not have reserved the nonce");
            let replay = verify(&headers).expect_err("an accept-only signature must be single-use");
            assert_eq!(replay.to_string(), "RPC request replay detected");
        }

        #[test]
        fn accept_only_replay_scope_signature_is_single_use_and_a_rejected_secret_reserves_no_nonce() {
            let digest = "d".repeat(64);
            let verify = |headers: &HeaderMap| {
                with_test_rpc_secrets(&[SIGNING, ACCEPT_ONLY], || {
                    verify_tonic_rpc_signature_with_policy(AUDIENCE, PING_PATH, headers, true, true, false)
                })
            };
            let headers = with_test_rpc_secrets(&[ACCEPT_ONLY], || replay_scoped_headers(Some(&digest)));

            // The same replay-scope and compatibility nonces under a secret that no candidate matches.
            let mut forged = headers.clone();
            let forged_signature = generate_replay_scope_signature(
                UNRELATED,
                ReplayScope {
                    background: false,
                    audience: AUDIENCE,
                    path: PING_PATH,
                    timestamp: header(&headers, TIMESTAMP_HEADER),
                    nonce: Uuid::parse_str(header(&headers, RPC_REPLAY_SCOPE_NONCE_HEADER)).expect("replay-scope nonce"),
                    content_sha256: &digest,
                    boot_epoch: tonic_rpc_boot_epoch(),
                },
            )
            .expect("forged signature should build");
            forged.insert(
                RPC_REPLAY_SCOPE_SIGNATURE_HEADER,
                HeaderValue::from_str(&forged_signature).expect("header value"),
            );
            let rejected = verify(&forged).expect_err("a third secret must be rejected");
            assert_eq!(rejected.to_string(), "Invalid RPC replay scope signature");

            verify(&headers).expect("the rejected attempt must not have reserved either nonce");
            let replay = verify(&headers).expect_err("an accept-only signature must be single-use");
            assert_eq!(replay.to_string(), "RPC request replay detected");

            // The body-bound v2 nonce was consumed with the replay-scope nonce.
            let mut downgraded = headers;
            for name in [
                RPC_REPLAY_SCOPE_VERSION_HEADER,
                RPC_REPLAY_SCOPE_SIGNATURE_HEADER,
                RPC_REPLAY_SCOPE_NONCE_HEADER,
                RPC_BOOT_EPOCH_HEADER,
            ] {
                downgraded.remove(name);
            }
            let downgraded_replay = with_test_rpc_secrets(&[SIGNING, ACCEPT_ONLY], || {
                verify_tonic_rpc_signature_with_policy(AUDIENCE, PING_PATH, &downgraded, true, false, false)
            })
            .expect_err("the compatibility nonce must be single-use too");
            assert_eq!(downgraded_replay.to_string(), "RPC request replay detected");
        }

        #[test]
        fn rejected_signature_is_logged_at_most_once_without_any_secret() {
            let url = "http://node-a:9000/rustfs/rpc/read_file_stream?disk=disk-a";
            let headers = with_test_rpc_secrets(&[UNRELATED], || {
                gen_signature_headers(url, &Method::GET).expect("signature headers should build")
            });
            let logs = CapturedLogs::default();
            let subscriber = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::ERROR)
                .with_writer(logs.clone())
                .with_ansi(false)
                .without_time()
                .finish();

            tracing::subscriber::with_default(subscriber, || {
                with_test_rpc_secrets(&[SIGNING, ACCEPT_ONLY], || verify_rpc_signature(url, &Method::GET, &headers))
                    .expect_err("a third secret must be rejected");
            });

            // `test_invalid_signature_log_contract_excludes_secrets` asserts that
            // the rejection is logged; here it must not be logged per candidate.
            let captured = logs.contents();
            assert!(captured.matches("verify_rpc_signature: Invalid signature").count() <= 1);
            for secret in [SIGNING, ACCEPT_ONLY, UNRELATED] {
                assert!(!captured.contains(secret));
            }
        }

        #[test]
        fn response_proof_accepts_signing_and_accept_only_secrets() {
            let body = b"canonical-response-body";
            assert_accepts_signing_and_accept_only_secrets(
                || sign_tonic_rpc_response_proof(body).expect("response proof should sign"),
                |proof| verify_tonic_rpc_response_proof(body, proof),
                (ErrorKind::Other, "Invalid RPC response proof"),
            );
        }

        #[test]
        fn boot_epoch_response_accepts_signing_and_accept_only_secrets() {
            let challenge = Uuid::new_v4();
            let sign = || tonic_boot_epoch_response_headers(AUDIENCE, challenge).expect("boot epoch response should sign");
            let rejection = (ErrorKind::PermissionDenied, "Invalid RPC boot epoch proof");
            assert_accepts_signing_and_accept_only_secrets(
                sign,
                |headers| {
                    let boot_epoch = verify_tonic_boot_epoch_response(AUDIENCE, challenge, headers)?;
                    assert_eq!(boot_epoch, tonic_rpc_boot_epoch());
                    Ok(())
                },
                rejection,
            );
            assert_accepts_signing_and_accept_only_secrets(
                sign,
                |headers| {
                    let peer = verify_tonic_peer_replay_capabilities_response(AUDIENCE, challenge, headers)?;
                    assert_eq!(
                        peer,
                        AuthenticatedPeerReplayCapabilities {
                            boot_epoch: tonic_rpc_boot_epoch(),
                            dynamic_replay_cache: true,
                        }
                    );
                    Ok(())
                },
                rejection,
            );
        }

        #[test]
        fn replay_cache_capability_proof_accepts_signing_and_accept_only_secrets() {
            let challenge = Uuid::new_v4();
            let boot_epoch = Uuid::new_v4();
            // The boot-epoch proof and the capability proof are checked one
            // after the other; sign them apart to reach the second check.
            let response = |boot_epoch_secret: &str, capability_secret: &str| {
                let boot_epoch_templates = SharedRpcHmacTemplates::from_secret(boot_epoch_secret).expect("templates");
                let capability_templates = SharedRpcHmacTemplates::from_secret(capability_secret).expect("templates");
                let mut headers = HeaderMap::new();
                headers.insert(RPC_BOOT_EPOCH_HEADER, uuid_header_value(boot_epoch).expect("header value"));
                headers.insert(
                    RPC_BOOT_EPOCH_PROOF_HEADER,
                    generate_boot_epoch_proof_header(&boot_epoch_templates, AUDIENCE, challenge, boot_epoch)
                        .expect("boot epoch proof"),
                );
                headers.insert(
                    RPC_REPLAY_CACHE_CAPABILITY_HEADER,
                    HeaderValue::from_static(RPC_REPLAY_CACHE_CAPABILITY_V1),
                );
                headers.insert(
                    RPC_REPLAY_CACHE_CAPABILITY_PROOF_HEADER,
                    generate_replay_cache_capability_proof_header(&capability_templates, AUDIENCE, challenge, boot_epoch)
                        .expect("capability proof"),
                );
                headers
            };
            let verify = |secrets: &[&str], headers: &HeaderMap| {
                with_test_rpc_secrets(secrets, || verify_tonic_peer_replay_capabilities_response(AUDIENCE, challenge, headers))
            };
            let authenticated = AuthenticatedPeerReplayCapabilities {
                boot_epoch,
                dynamic_replay_cache: true,
            };
            let rotating = [SIGNING, ACCEPT_ONLY];

            assert_eq!(verify(&rotating, &response(SIGNING, SIGNING)).expect("signing secret"), authenticated);
            assert_eq!(
                verify(&rotating, &response(SIGNING, ACCEPT_ONLY)).expect("accept-only secret"),
                authenticated
            );
            assert_eq!(
                verify(&rotating, &response(ACCEPT_ONLY, ACCEPT_ONLY)).expect("accept-only secret for both proofs"),
                authenticated
            );
            for (secrets, headers) in [
                (&rotating[..], response(SIGNING, UNRELATED)),
                (&[SIGNING][..], response(SIGNING, ACCEPT_ONLY)),
            ] {
                let err = verify(secrets, &headers).expect_err("capability proof under an unaccepted secret must be rejected");
                assert_eq!(err.kind(), ErrorKind::PermissionDenied);
                assert_eq!(err.to_string(), "Invalid RPC replay cache capability proof");
            }
        }

        #[test]
        fn msgpack_manifest_capability_proof_accepts_signing_and_accept_only_secrets() {
            let challenge = Uuid::new_v4();
            let sign = || {
                tonic_boot_epoch_response_headers_with_msgpack_capability(AUDIENCE, challenge, true)
                    .expect("msgpack capability response should sign")
            };
            let authenticated = AuthenticatedPeerMsgpackCapabilities {
                boot_epoch: tonic_rpc_boot_epoch(),
                msgpack_compat_manifest: true,
            };
            assert_accepts_signing_and_accept_only_secrets(
                sign,
                |headers| {
                    let peer = verify_tonic_peer_msgpack_capability_for_authenticated_epoch(
                        AUDIENCE,
                        challenge,
                        tonic_rpc_boot_epoch(),
                        headers,
                    )?;
                    assert_eq!(peer, authenticated);
                    Ok(())
                },
                (ErrorKind::PermissionDenied, "Invalid RPC msgpack manifest capability proof"),
            );
            assert_accepts_signing_and_accept_only_secrets(
                sign,
                |headers| {
                    assert_eq!(
                        verify_tonic_peer_msgpack_capabilities_response(AUDIENCE, challenge, headers)?,
                        authenticated
                    );
                    Ok(())
                },
                (ErrorKind::PermissionDenied, "Invalid RPC boot epoch proof"),
            );
        }

        #[test]
        fn capability_bitset_proof_accepts_signing_and_accept_only_secrets() {
            let challenge = Uuid::new_v4();
            let sign = || {
                tonic_boot_epoch_response_headers_with_capabilities(AUDIENCE, challenge, false, Some(capability_bitset()))
                    .expect("capability bitset response should sign")
            };
            let advertised = capability_bitset();
            let authenticated = PeerCapabilityBitsetObservation::Supported(AuthenticatedPeerCapabilityBitset {
                boot_epoch: tonic_rpc_boot_epoch(),
                bitset_version: advertised.bitset_version,
                supported_reader_bits: advertised.supported_reader_bits,
                active_writer_bits: advertised.active_writer_bits,
            });
            assert_accepts_signing_and_accept_only_secrets(
                sign,
                |headers| {
                    let peer = verify_tonic_peer_capability_bitset_for_authenticated_epoch(
                        AUDIENCE,
                        challenge,
                        tonic_rpc_boot_epoch(),
                        TOPOLOGY,
                        headers,
                    )?;
                    assert_eq!(peer, authenticated);
                    Ok(())
                },
                (ErrorKind::PermissionDenied, "Invalid RPC capability bitset proof"),
            );
            assert_accepts_signing_and_accept_only_secrets(
                sign,
                |headers| {
                    let peer = verify_tonic_peer_capability_bitset_response(AUDIENCE, challenge, TOPOLOGY, headers)?;
                    assert_eq!(peer, authenticated);
                    Ok(())
                },
                (ErrorKind::PermissionDenied, "Invalid RPC boot epoch proof"),
            );
        }

        #[test]
        fn put_file_auth_trailer_accepts_signing_and_accept_only_secrets() {
            let nonce = Uuid::new_v4();
            let url = format!("/rustfs/rpc/put_file_stream?disk=disk-a&volume=bucket&path=object&put_file_nonce={nonce}");
            let body_sha256 = hex_simd::encode_to_string(Sha256::digest(b"hello world"), hex_simd::AsciiCase::Lower);
            assert_accepts_signing_and_accept_only_secrets(
                || build_put_file_auth_trailer(&url, &Method::PUT, nonce, &body_sha256).expect("trailer should build"),
                |trailer| {
                    assert_eq!(verify_put_file_auth_trailer(&url, &Method::PUT, nonce, trailer)?, body_sha256);
                    Ok(())
                },
                (ErrorKind::Other, "Invalid put_file auth trailer"),
            );
        }

        #[test]
        fn put_file_capability_accepts_signing_and_accept_only_secrets() {
            let challenge = Uuid::new_v4();
            let server_epoch = Uuid::new_v4();
            assert_accepts_signing_and_accept_only_secrets(
                || sign_put_file_capability(challenge, server_epoch, PUT_FILE_CAPABILITY_VERSION).expect("proof should sign"),
                |proof| verify_put_file_capability(challenge, server_epoch, PUT_FILE_CAPABILITY_VERSION, proof),
                (ErrorKind::PermissionDenied, "Invalid put_file capability proof"),
            );
        }

        #[test]
        fn namespace_scanner_capability_accepts_signing_and_accept_only_secrets() {
            let challenge = Uuid::new_v4();
            let server_epoch = Uuid::new_v4();
            let rejection = (ErrorKind::PermissionDenied, "Invalid namespace scanner capability proof");
            assert_accepts_signing_and_accept_only_secrets(
                || sign_ns_scanner_capability(challenge, server_epoch).expect("proof should sign"),
                |proof| verify_ns_scanner_capability(challenge, server_epoch, proof),
                rejection,
            );
            assert_accepts_signing_and_accept_only_secrets(
                || sign_ns_scanner_capability_with_tier_registry_generation(challenge, server_epoch, true).expect("proof"),
                |proof| verify_ns_scanner_capability_with_tier_registry_generation(challenge, server_epoch, proof, true),
                rejection,
            );
            assert_accepts_signing_and_accept_only_secrets(
                || sign_ns_scanner_capability_with_checkpoint_coverage(challenge, server_epoch, true, true).expect("proof"),
                |proof| verify_ns_scanner_capability_with_checkpoint_coverage(challenge, server_epoch, proof, true, true),
                rejection,
            );
            assert_accepts_signing_and_accept_only_secrets(
                || sign_ns_scanner_capability_with_durable_progress(challenge, server_epoch, true, true, true).expect("proof"),
                |proof| verify_ns_scanner_capability_with_durable_progress(challenge, server_epoch, proof, true, true, true),
                rejection,
            );
            assert_accepts_signing_and_accept_only_secrets(
                || {
                    sign_ns_scanner_capability_with_usage_capabilities(challenge, server_epoch, true, true, true, true)
                        .expect("proof should sign")
                },
                |proof| {
                    verify_ns_scanner_capability_with_usage_capabilities(challenge, server_epoch, proof, true, true, true, true)
                },
                rejection,
            );
        }

        #[test]
        fn namespace_scanner_extension_capabilities_accept_signing_and_accept_only_secrets() {
            let challenge = Uuid::new_v4();
            let server_epoch = Uuid::new_v4();
            assert_accepts_signing_and_accept_only_secrets(
                || sign_ns_scanner_usage_watch_capability(challenge, server_epoch).expect("proof should sign"),
                |proof| verify_ns_scanner_usage_watch_capability(challenge, server_epoch, proof),
                (ErrorKind::Other, "Invalid namespace scanner usage watch capability proof"),
            );
            assert_accepts_signing_and_accept_only_secrets(
                || sign_ns_scanner_tier_registry_preflight_capability(challenge, server_epoch).expect("proof should sign"),
                |proof| verify_ns_scanner_tier_registry_preflight_capability(challenge, server_epoch, proof),
                (ErrorKind::Other, "Invalid namespace scanner tier registry preflight capability proof"),
            );
        }

        #[test]
        fn stream_template_frames_accept_signing_and_accept_only_secrets() {
            let nonce = Uuid::new_v4();
            let payload = b"erasure-shard-bytes";
            let digest = [7u8; 32];
            let data_header = || {
                stream_template(nonce)
                    .and_then(|template| template.encode_data_header(3, payload))
                    .expect("data header should sign")
            };
            let data_rejection = (ErrorKind::PermissionDenied, "invalid authenticated internode stream data frame MAC");
            let eof_rejection = (ErrorKind::PermissionDenied, "invalid authenticated internode stream EOF frame MAC");

            assert_accepts_signing_and_accept_only_secrets(
                data_header,
                |header| stream_template(nonce)?.verify_data_frame(3, header, payload),
                data_rejection,
            );
            // A chunked transport feeds the payload piece by piece, once per secret that is tried.
            assert_accepts_signing_and_accept_only_secrets(
                data_header,
                |header| {
                    stream_template(nonce)?.verify_data_frame_payload(3, header, payload.len(), |mac| {
                        for piece in payload.chunks(5) {
                            mac.update(piece);
                        }
                    })
                },
                data_rejection,
            );
            assert_accepts_signing_and_accept_only_secrets(
                || {
                    stream_template(nonce)
                        .expect("template should build")
                        .encode_eof_frame(4, 19, &digest)
                },
                |frame| stream_template(nonce)?.verify_eof_frame(4, 19, &digest, frame),
                eof_rejection,
            );
            for version in [StreamAuthVersion::V1, StreamAuthVersion::V2] {
                assert_accepts_signing_and_accept_only_secrets(
                    || {
                        stream_template(nonce)
                            .expect("template should build")
                            .encode_eof_frame_for_version(version, 4, 19, &digest)
                    },
                    |frame| stream_template(nonce)?.verify_eof_frame_for_version(version, 4, 19, &digest, frame),
                    eof_rejection,
                );
            }
        }

        #[test]
        fn stream_template_keeps_the_secrets_it_was_built_with() {
            let nonce = Uuid::new_v4();
            let payload = b"erasure-shard-bytes";
            let template_of = |secrets: &[&str]| with_test_rpc_secrets(secrets, || stream_template(nonce)).expect("template");
            let open_stream = template_of(&[SIGNING, ACCEPT_ONLY]);
            let received = template_of(&[ACCEPT_ONLY]).encode_data_header(0, payload).expect("header");

            // The secrets of the node no longer matter to a template that is already built.
            with_test_rpc_secrets(&[UNRELATED], || {
                open_stream
                    .verify_data_frame(0, &received, payload)
                    .expect("frames verify with the secrets copied when the template was built");
                let sent = open_stream.encode_data_header(1, payload).expect("header");
                template_of(&[SIGNING])
                    .verify_data_frame(1, &sent, payload)
                    .expect("frames are signed with the signing secret copied when the template was built");
            });
        }

        #[test]
        fn stateless_stream_frames_accept_signing_and_accept_only_secrets() {
            let nonce = Uuid::new_v4();
            let payload = b"erasure-shard-bytes";
            let digest = [9u8; 32];
            assert_accepts_signing_and_accept_only_secrets(
                || encode_stream_auth_data_frame(STREAM_DOMAIN, STREAM_URL, &Method::GET, nonce, 5, payload).expect("frame"),
                |frame| {
                    let (header, body) = frame.split_at(STREAM_RESPONSE_DATA_HEADER_LEN);
                    let header = header.try_into().expect("data frame header");
                    verify_stream_auth_data_frame(STREAM_DOMAIN, STREAM_URL, &Method::GET, nonce, 5, header, body)
                },
                (ErrorKind::PermissionDenied, "invalid authenticated internode stream data frame MAC"),
            );
            assert_accepts_signing_and_accept_only_secrets(
                || {
                    encode_stream_auth_eof_frame(STREAM_DOMAIN, STREAM_URL, &Method::GET, nonce, 6, 19, &digest)
                        .expect("EOF frame")
                },
                |frame| verify_stream_auth_eof_frame(STREAM_DOMAIN, STREAM_URL, &Method::GET, nonce, 6, 19, &digest, frame),
                (ErrorKind::PermissionDenied, "invalid authenticated internode stream EOF frame MAC"),
            );
        }

        #[test]
        fn sealed_hmac_stream_accepts_signing_and_accept_only_secrets() {
            let nonce = Uuid::new_v4();
            let payload = b"erasure-shard-bytes";
            for version in [StreamAuthVersion::V1, StreamAuthVersion::V2] {
                let version = StreamResponseAuthVersion::Hmac(version);
                assert_accepts_signing_and_accept_only_secrets(
                    || {
                        let mut sealer = StreamResponseAuthSealer::new(version, STREAM_DOMAIN, STREAM_URL, &Method::GET, nonce)
                            .expect("sealer should build");
                        let (header, _) = sealer.encode_data_header(0, payload).expect("data header");
                        let eof = sealer.encode_eof_frame(1, payload.len() as u64).expect("EOF frame");
                        (header, eof)
                    },
                    |(header, eof)| {
                        let mut verifier =
                            StreamResponseAuthVerifier::new(version, STREAM_DOMAIN, STREAM_URL, &Method::GET, nonce)?;
                        verifier.verify_data_frame(0, header, payload)?;
                        verifier.verify_eof_frame(1, payload.len() as u64, eof)
                    },
                    (ErrorKind::PermissionDenied, "invalid authenticated internode stream data frame MAC"),
                );
            }
        }

        // There is no production verifier for the GMAC stream: the sealer serves peers of an
        // earlier release, which hold one secret. Its key must come from the signing secret.
        #[test]
        fn derived_stream_keys_use_the_signing_secret_only() {
            let nonce = Uuid::new_v4();
            let gmac_key = |secrets: &[&str]| {
                with_test_rpc_secrets(secrets, || derive_stream_v2_key(STREAM_DOMAIN, STREAM_URL, &Method::GET, nonce))
                    .expect("stream key")
            };
            assert_eq!(gmac_key(&[SIGNING, ACCEPT_ONLY]), gmac_key(&[SIGNING]));
            assert_ne!(gmac_key(&[SIGNING, ACCEPT_ONLY]), gmac_key(&[ACCEPT_ONLY]));

            #[cfg(feature = "internode-transport")]
            {
                let auth = ExternalStreamAuth { peers: Arc::default() };
                let transfer_key =
                    |secrets: &[&str]| with_test_rpc_secrets(secrets, || auth.transfer_key(&[1; 32])).expect("transfer key");
                assert_eq!(transfer_key(&[SIGNING, ACCEPT_ONLY]), transfer_key(&[SIGNING]));
                assert_ne!(transfer_key(&[SIGNING, ACCEPT_ONLY]), transfer_key(&[ACCEPT_ONLY]));
            }
        }

        #[test]
        fn scope_is_rejected_before_any_secret_is_resolved() {
            let epoch = Uuid::new_v4();
            with_test_rpc_secrets(&[], || {
                for err in [
                    verify_put_file_capability(Uuid::nil(), epoch, PUT_FILE_CAPABILITY_VERSION, &[0; 32]).expect_err("scope"),
                    sign_put_file_capability(Uuid::nil(), epoch, PUT_FILE_CAPABILITY_VERSION).expect_err("scope"),
                ] {
                    assert_eq!(err.to_string(), "Invalid put_file capability scope");
                }
                for err in [
                    verify_ns_scanner_usage_watch_capability(Uuid::nil(), epoch, &[0; 32]).expect_err("scope"),
                    sign_ns_scanner_usage_watch_capability(Uuid::nil(), epoch).expect_err("scope"),
                    verify_ns_scanner_tier_registry_preflight_capability(epoch, Uuid::nil(), &[0; 32]).expect_err("scope"),
                    sign_ns_scanner_tier_registry_preflight_capability(epoch, Uuid::nil()).expect_err("scope"),
                ] {
                    assert_eq!(err.to_string(), "Invalid namespace scanner capability scope");
                }

                let err = stream_template(Uuid::nil()).map(drop).expect_err("scope");
                assert_eq!(err.to_string(), "Invalid stream response auth nonce");
            });
        }
    }
}
