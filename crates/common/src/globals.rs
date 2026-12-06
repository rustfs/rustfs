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

use arc_swap::ArcSwap;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Weak};
use tokio::sync::{RwLock, watch};
use tonic::transport::Channel;

pub static GLOBAL_LOCAL_NODE_NAME: LazyLock<RwLock<String>> = LazyLock::new(|| RwLock::new("".to_string()));
pub static GLOBAL_RUSTFS_HOST: LazyLock<RwLock<String>> = LazyLock::new(|| RwLock::new("".to_string()));
pub static GLOBAL_RUSTFS_PORT: LazyLock<RwLock<String>> = LazyLock::new(|| RwLock::new("9000".to_string()));
pub static GLOBAL_RUSTFS_ADDR: LazyLock<RwLock<String>> = LazyLock::new(|| RwLock::new("".to_string()));
static NEXT_GRPC_CHANNEL_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_GRPC_CONNECTION_GENERATION: AtomicU64 = AtomicU64::new(1);

#[derive(Debug)]
struct GrpcConnectionStateInner {
    channel_id: u64,
    generation: AtomicU64,
}

/// Lock-free identity and physical-connection generation shared by every clone of one gRPC channel.
#[derive(Clone, Debug)]
pub struct GrpcConnectionState(Arc<GrpcConnectionStateInner>);

/// A point-in-time identity for the physical connection currently used by a gRPC channel.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct GrpcConnectionSnapshot {
    pub channel_id: u64,
    pub generation: u64,
}

impl GrpcConnectionState {
    pub fn new() -> Self {
        Self(Arc::new(GrpcConnectionStateInner {
            channel_id: next_nonzero_id(&NEXT_GRPC_CHANNEL_ID),
            generation: AtomicU64::new(0),
        }))
    }

    /// Publish a successfully opened physical transport before tonic makes it request-ready.
    pub fn record_connected(&self) -> GrpcConnectionSnapshot {
        let generation = next_nonzero_id(&NEXT_GRPC_CONNECTION_GENERATION);
        self.0.generation.store(generation, Ordering::Release);
        GrpcConnectionSnapshot {
            channel_id: self.0.channel_id,
            generation,
        }
    }

    /// Return `None` until the first physical transport has connected successfully.
    pub fn snapshot(&self) -> Option<GrpcConnectionSnapshot> {
        let generation = self.0.generation.load(Ordering::Acquire);
        (generation != 0).then_some(GrpcConnectionSnapshot {
            channel_id: self.0.channel_id,
            generation,
        })
    }
}

impl Default for GrpcConnectionState {
    fn default() -> Self {
        Self::new()
    }
}

fn next_nonzero_id(counter: &AtomicU64) -> u64 {
    loop {
        let id = counter.fetch_add(1, Ordering::Relaxed);
        if id != 0 {
            return id;
        }
    }
}

pub static GLOBAL_CONN_MAP: LazyLock<RwLock<HashMap<String, Channel>>> = LazyLock::new(|| RwLock::new(HashMap::new()));

#[derive(Clone)]
struct TrackedGrpcConnection {
    channel: Channel,
    connection_state: GrpcConnectionState,
}

static GLOBAL_TRACKED_CONN_MAP: LazyLock<RwLock<HashMap<String, TrackedGrpcConnection>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));
static GLOBAL_CONN_CACHE_WRITER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
pub static GLOBAL_ROOT_CERT: LazyLock<RwLock<Option<Vec<u8>>>> = LazyLock::new(|| RwLock::new(None));
pub static GLOBAL_MTLS_IDENTITY: LazyLock<RwLock<Option<MtlsIdentityPem>>> = LazyLock::new(|| RwLock::new(None));
pub static GLOBAL_OUTBOUND_TLS_GENERATION: LazyLock<AtomicU64> = LazyLock::new(|| AtomicU64::new(0));

#[derive(Clone, Default)]
pub struct OutboundTlsSnapshot {
    pub generation: u64,
    pub root_ca_pem: Option<Vec<u8>>,
    pub mtls_identity: Option<MtlsIdentityPem>,
}

static GLOBAL_OUTBOUND_TLS_STATE: LazyLock<ArcSwap<OutboundTlsSnapshot>> =
    LazyLock::new(|| ArcSwap::from_pointee(OutboundTlsSnapshot::default()));

pub fn get_global_outbound_tls_snapshot() -> Arc<OutboundTlsSnapshot> {
    GLOBAL_OUTBOUND_TLS_STATE.load_full()
}

/// Publish identity, trust and generation together; the individual globals are legacy views.
pub async fn publish_global_outbound_tls_snapshot(snapshot: OutboundTlsSnapshot) -> u64 {
    GLOBAL_OUTBOUND_TLS_STATE.rcu(|current| {
        if current.generation != 0
            && current.root_ca_pem == snapshot.root_ca_pem
            && current.mtls_identity == snapshot.mtls_identity
        {
            return Arc::clone(current);
        }
        Arc::new(OutboundTlsSnapshot {
            generation: snapshot.generation.max(current.generation.saturating_add(1)),
            root_ca_pem: snapshot.root_ca_pem.clone(),
            mtls_identity: snapshot.mtls_identity.clone(),
        })
    });
    let accepted = get_global_outbound_tls_snapshot();
    *GLOBAL_ROOT_CERT.write().await = accepted.root_ca_pem.clone();
    *GLOBAL_MTLS_IDENTITY.write().await = accepted.mtls_identity.clone();
    GLOBAL_OUTBOUND_TLS_GENERATION.store(accepted.generation, Ordering::Relaxed);
    accepted.generation
}

/// Log level to use when reporting cached gRPC connection eviction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectionEvictionLogLevel {
    Warn,
    Info,
    Debug,
}

/// Set the global local node name.
///
/// # Arguments
/// * `name` - A string slice representing the local node name.
pub async fn set_global_local_node_name(name: &str) {
    *GLOBAL_LOCAL_NODE_NAME.write().await = name.to_string();
}

/// Get the global local node name.
///
/// # Returns
/// * `String` - The local node name.
pub async fn get_global_local_node_name() -> String {
    GLOBAL_LOCAL_NODE_NAME.read().await.clone()
}

/// Read the local node name without waiting for initialization or a writer.
pub fn try_get_global_local_node_name() -> Option<String> {
    GLOBAL_LOCAL_NODE_NAME
        .try_read()
        .ok()
        .map(|name| name.clone())
        .filter(|name| !name.is_empty())
}

/// Run a synchronous test callback while publishing a name under its writer lock.
/// Call from a blocking worker; returning or unwinding releases the writer.
#[cfg(any(test, feature = "test-util"))]
#[doc(hidden)]
pub fn with_local_node_name_write_lock_for_test<T>(name: &str, work: impl FnOnce() -> T) -> T {
    let mut writer = GLOBAL_LOCAL_NODE_NAME.blocking_write();
    *writer = name.to_string();
    let result = work();
    drop(writer);
    result
}

#[cfg(test)]
mod node_identity_tests {
    use super::*;

    #[tokio::test]
    async fn local_node_name_nonblocking_read_recovers_after_writer_release() {
        let previous = get_global_local_node_name().await;
        let (unavailable, published, panicked) = tokio::task::spawn_blocking(|| {
            let unavailable = with_local_node_name_write_lock_for_test("published-node", try_get_global_local_node_name);
            let published = try_get_global_local_node_name();
            let panicked = std::panic::catch_unwind(|| {
                with_local_node_name_write_lock_for_test("unwound-node", || panic!("identity callback failed"));
            });
            (unavailable, published, panicked)
        })
        .await
        .expect("identity writer worker must complete");
        let after_unwind = try_get_global_local_node_name();
        set_global_local_node_name(&previous).await;

        assert!(unavailable.is_none(), "a held writer must make the nonblocking getter unavailable");
        assert_eq!(published.as_deref(), Some("published-node"));
        assert!(panicked.is_err(), "the callback panic must propagate after releasing the lock");
        assert_eq!(after_unwind.as_deref(), Some("unwound-node"));
    }
}

/// Set the global RustFS address used for gRPC connections.
///
/// # Arguments
/// * `addr` - A string slice representing the RustFS address (e.g., "https://node1:9000").
pub async fn set_global_addr(addr: &str) {
    *GLOBAL_RUSTFS_ADDR.write().await = addr.to_string();
}

/// Get the global RustFS host.
pub async fn get_global_rustfs_host() -> String {
    GLOBAL_RUSTFS_HOST.read().await.clone()
}

/// Get the global RustFS address used for gRPC connections.
pub async fn get_global_addr() -> String {
    GLOBAL_RUSTFS_ADDR.read().await.clone()
}

/// Set the global root CA certificate for outbound gRPC clients.
/// This certificate is used to validate server TLS certificates.
/// When set to None, clients use the system default root CAs.
///
/// # Arguments
/// * `cert` - A vector of bytes representing the PEM-encoded root CA certificate.
pub async fn set_global_root_cert(cert: Vec<u8>) {
    GLOBAL_OUTBOUND_TLS_STATE.rcu(|current| {
        let mut next = (**current).clone();
        next.root_ca_pem = Some(cert.clone());
        Arc::new(next)
    });
    *GLOBAL_ROOT_CERT.write().await = Some(cert);
}

/// Clear the global root CA certificate for outbound gRPC clients.
pub async fn clear_global_root_cert() {
    GLOBAL_OUTBOUND_TLS_STATE.rcu(|current| {
        let mut next = (**current).clone();
        next.root_ca_pem = None;
        Arc::new(next)
    });
    *GLOBAL_ROOT_CERT.write().await = None;
}

/// Get the global root CA certificate for outbound gRPC clients.
pub async fn get_global_root_cert() -> Option<Vec<u8>> {
    get_global_outbound_tls_snapshot().root_ca_pem.clone()
}

/// Set the global mTLS identity (cert+key PEM) for outbound gRPC clients.
/// When set, clients will present this identity to servers requesting/requiring mTLS.
/// When None, clients proceed with standard server-authenticated TLS.
///
/// # Arguments
/// * `identity` - An optional MtlsIdentityPem struct containing the cert and key PEM.
pub async fn set_global_mtls_identity(identity: Option<MtlsIdentityPem>) {
    GLOBAL_OUTBOUND_TLS_STATE.rcu(|current| {
        let mut next = (**current).clone();
        next.mtls_identity = identity.clone();
        Arc::new(next)
    });
    *GLOBAL_MTLS_IDENTITY.write().await = identity;
}

/// Get the global mTLS identity for outbound gRPC clients.
pub async fn get_global_mtls_identity() -> Option<MtlsIdentityPem> {
    get_global_outbound_tls_snapshot().mtls_identity.clone()
}

/// Set the global outbound TLS generation.
pub fn set_global_outbound_tls_generation(generation: u64) {
    GLOBAL_OUTBOUND_TLS_STATE.rcu(|current| {
        let mut next = (**current).clone();
        next.generation = generation;
        Arc::new(next)
    });
    GLOBAL_OUTBOUND_TLS_GENERATION.store(generation, Ordering::Relaxed);
}

/// Get the global outbound TLS generation.
pub fn get_global_outbound_tls_generation() -> u64 {
    get_global_outbound_tls_snapshot().generation
}

/// Evict a stale/dead connection from the global connection cache.
/// This is critical for cluster recovery when a node dies unexpectedly (e.g., power-off).
/// By removing the cached connection, subsequent requests will establish a fresh connection.
///
/// # Arguments
/// * `addr` - The address of the connection to evict.
pub async fn evict_connection(addr: &str) {
    evict_connection_with_log_level(addr, ConnectionEvictionLogLevel::Info).await;
}

/// Evict a stale/dead connection from the global connection cache with an explicit log level.
pub async fn evict_connection_with_log_level(addr: &str, log_level: ConnectionEvictionLogLevel) {
    let _ = remove_connection_with_log_level(addr, log_level).await;
}

/// Remove a cached connection and report whether it existed. Transport owners use this to
/// attach a rebuild reason only to real cache transitions.
pub async fn remove_connection_with_log_level(addr: &str, log_level: ConnectionEvictionLogLevel) -> bool {
    // Writes are rare and serialized so the optimized tracked cache and public compatibility map
    // cannot publish different channel clones for one key.
    let _writer = GLOBAL_CONN_CACHE_WRITER.lock().await;
    GLOBAL_TRACKED_CONN_MAP.write().await.remove(addr);
    let removed = GLOBAL_CONN_MAP.write().await.remove(addr);
    if removed.is_some() {
        match log_level {
            ConnectionEvictionLogLevel::Warn => {
                tracing::warn!(
                    addr = %addr,
                    "Removed cached gRPC connection so future RPCs will attempt to establish a fresh channel"
                );
            }
            ConnectionEvictionLogLevel::Info => {
                tracing::info!(
                    addr = %addr,
                    "Removed cached gRPC connection so future RPCs will attempt to establish a fresh channel"
                );
            }
            ConnectionEvictionLogLevel::Debug => {
                tracing::debug!(
                    addr = %addr,
                    "Removed cached gRPC connection so future RPCs will attempt to establish a fresh channel"
                );
            }
        }
    }
    removed.is_some()
}

/// Get a cached gRPC connection for the given address.
pub async fn cached_connection(addr: &str) -> Option<Channel> {
    GLOBAL_CONN_MAP.read().await.get(addr).cloned()
}

/// Get a cached channel together with its shared physical-connection state, when tracked.
pub async fn cached_connection_with_state(addr: &str) -> Option<(Channel, Option<GrpcConnectionState>)> {
    if let Some(cached) = GLOBAL_TRACKED_CONN_MAP.read().await.get(addr).cloned() {
        return Some((cached.channel, Some(cached.connection_state)));
    }
    // A miss may race a low-frequency publish/evict. Serialize only this fallback, recheck the
    // tracked map, then consult legacy entries injected through the compatibility API.
    let _writer = GLOBAL_CONN_CACHE_WRITER.lock().await;
    if let Some(cached) = GLOBAL_TRACKED_CONN_MAP.read().await.get(addr).cloned() {
        return Some((cached.channel, Some(cached.connection_state)));
    }
    cached_connection(addr).await.map(|channel| (channel, None))
}

/// Cache a gRPC connection for the given address.
pub async fn cache_connection(addr: String, channel: Channel) {
    let _writer = GLOBAL_CONN_CACHE_WRITER.lock().await;
    GLOBAL_TRACKED_CONN_MAP.write().await.remove(&addr);
    GLOBAL_CONN_MAP.write().await.insert(addr, channel);
}

/// Cache a gRPC channel and its physical-connection state as one coherent entry.
pub async fn cache_connection_with_state(addr: String, channel: Channel, connection_state: GrpcConnectionState) {
    let _writer = GLOBAL_CONN_CACHE_WRITER.lock().await;
    GLOBAL_TRACKED_CONN_MAP.write().await.insert(
        addr.clone(),
        TrackedGrpcConnection {
            channel: channel.clone(),
            connection_state,
        },
    );
    GLOBAL_CONN_MAP.write().await.insert(addr, channel);
}

/// Check if a connection exists in the cache for the given address.
///
/// # Arguments
/// * `addr` - The address to check.
///
/// # Returns
/// * `bool` - True if a cached connection exists, false otherwise.
pub async fn has_cached_connection(addr: &str) -> bool {
    GLOBAL_CONN_MAP.read().await.contains_key(addr)
}

/// Clear all cached connections. Useful for full cluster reset/recovery.
pub async fn clear_all_connections() {
    let _writer = GLOBAL_CONN_CACHE_WRITER.lock().await;
    GLOBAL_TRACKED_CONN_MAP.write().await.clear();
    let mut map = GLOBAL_CONN_MAP.write().await;
    let count = map.len();
    map.clear();
    if count > 0 {
        tracing::warn!("Cleared {} cached connections from global map", count);
    }
}
/// Optional client identity (cert+key PEM) for outbound mTLS.
///
/// When present, gRPC clients will present this identity to servers requesting/requiring mTLS.
/// When absent, clients proceed with standard server-authenticated TLS.
#[derive(Clone, PartialEq, Eq)]
pub struct MtlsIdentityPem {
    pub cert_pem: Vec<u8>,
    pub key_pem: Vec<u8>,
}

impl std::fmt::Debug for MtlsIdentityPem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MtlsIdentityPem")
            .field("cert_bytes", &self.cert_pem.len())
            .field("key_pem", &"[REDACTED]")
            .finish()
    }
}

/// Environment variable configuring the startup HTTP readiness hold budget in milliseconds.
pub const ENV_STARTUP_READINESS_HOLD_MS: &str = "RUSTFS_STARTUP_READINESS_HOLD_MS";
/// Default startup HTTP readiness hold window (30 seconds) so S3 clients hitting a restarting
/// node wait for `FullReady` instead of receiving transient HTTP `503` responses.
pub const DEFAULT_STARTUP_READINESS_HOLD_MS: u64 = 30_000;

struct StartupReadinessHoldEntry {
    weak: Weak<crate::GlobalReadiness>,
    ptr: usize,
    deadline: tokio::time::Instant,
    disarmed_tx: watch::Sender<bool>,
}

static ACTIVE_STARTUP_READINESS_HOLDS: AtomicUsize = AtomicUsize::new(0);
static STARTUP_READINESS_HOLDS: LazyLock<std::sync::Mutex<Vec<StartupReadinessHoldEntry>>> =
    LazyLock::new(|| std::sync::Mutex::new(Vec::new()));

/// Resolve the startup HTTP readiness hold duration from `RUSTFS_STARTUP_READINESS_HOLD_MS`.
pub fn default_startup_readiness_hold_duration() -> std::time::Duration {
    let ms = std::env::var(ENV_STARTUP_READINESS_HOLD_MS)
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_STARTUP_READINESS_HOLD_MS);
    std::time::Duration::from_millis(ms)
}

/// Disarm all active startup readiness holds across the process (used during shutdown).
pub fn disarm_all_startup_readiness_holds() {
    let drained = {
        let mut holds = STARTUP_READINESS_HOLDS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let drained = std::mem::take(&mut *holds);
        ACTIVE_STARTUP_READINESS_HOLDS.store(0, Ordering::Release);
        drained
    };
    for entry in drained {
        let _ = entry.disarmed_tx.send(true);
    }
}

impl crate::GlobalReadiness {
    /// Arm a bounded startup hold window for non-probe HTTP requests until `FullReady`
    /// is reached, `disarm_startup_hold` is called, or `duration` elapses.
    ///
    /// Standalone `GlobalReadiness::new()` instances remain unarmed by default.
    pub fn arm_startup_hold(self: &Arc<Self>, duration: std::time::Duration) {
        if duration.is_zero() || self.is_ready() {
            self.disarm_startup_hold();
            return;
        }
        let now = tokio::time::Instant::now();
        let deadline = now.checked_add(duration).unwrap_or(now);
        let ptr = Arc::as_ptr(self) as usize;
        let weak = Arc::downgrade(self);
        let (disarmed_tx, _) = watch::channel(false);
        let mut replaced = Vec::new();
        {
            let mut holds = STARTUP_READINESS_HOLDS
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            holds.retain(|entry| {
                let alive = entry.weak.strong_count() > 0;
                let same = alive && entry.ptr == ptr && Weak::ptr_eq(&entry.weak, &weak);
                if !alive || same {
                    replaced.push(entry.disarmed_tx.clone());
                    false
                } else {
                    true
                }
            });
            holds.push(StartupReadinessHoldEntry {
                weak,
                ptr,
                deadline,
                disarmed_tx,
            });
            ACTIVE_STARTUP_READINESS_HOLDS.store(holds.len(), Ordering::Release);
        }
        for tx in replaced {
            let _ = tx.send(true);
        }
    }

    /// Disarm any active startup hold for this `GlobalReadiness` instance and wake waiters.
    pub fn disarm_startup_hold(&self) {
        if ACTIVE_STARTUP_READINESS_HOLDS.load(Ordering::Acquire) == 0 {
            return;
        }
        let ptr = std::ptr::from_ref(self) as usize;
        let mut removed = Vec::new();
        {
            let mut holds = STARTUP_READINESS_HOLDS
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            holds.retain(|entry| {
                let Some(upgraded) = entry.weak.upgrade() else {
                    removed.push(entry.disarmed_tx.clone());
                    return false;
                };
                if entry.ptr == ptr && std::ptr::eq(upgraded.as_ref(), self) {
                    removed.push(entry.disarmed_tx.clone());
                    false
                } else {
                    true
                }
            });
            ACTIVE_STARTUP_READINESS_HOLDS.store(holds.len(), Ordering::Release);
        }
        for tx in removed {
            let _ = tx.send(true);
        }
    }

    /// If a startup hold is armed for this instance, wait until `FullReady` is reached,
    /// the hold is disarmed, or its deadline expires. Returns immediately if unarmed.
    pub async fn wait_until_ready_or_disarmed(&self) {
        if self.is_ready() || ACTIVE_STARTUP_READINESS_HOLDS.load(Ordering::Acquire) == 0 {
            return;
        }
        let ptr = std::ptr::from_ref(self) as usize;
        let armed = {
            let mut holds = STARTUP_READINESS_HOLDS
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut found = None;
            holds.retain(|entry| {
                let Some(upgraded) = entry.weak.upgrade() else {
                    return false;
                };
                if entry.ptr == ptr && std::ptr::eq(upgraded.as_ref(), self) {
                    found = Some((entry.disarmed_tx.subscribe(), entry.deadline));
                }
                true
            });
            ACTIVE_STARTUP_READINESS_HOLDS.store(holds.len(), Ordering::Release);
            found
        };
        let Some((mut rx, deadline)) = armed else {
            return;
        };
        loop {
            let now = tokio::time::Instant::now();
            if self.is_ready() || *rx.borrow_and_update() || now >= deadline {
                self.disarm_startup_hold();
                return;
            }
            let tick = now
                .checked_add(std::time::Duration::from_millis(10))
                .unwrap_or(deadline)
                .min(deadline);
            tokio::select! {
                biased;
                changed = rx.changed() => {
                    if changed.is_err() || *rx.borrow_and_update() || self.is_ready() {
                        self.disarm_startup_hold();
                        return;
                    }
                }
                _ = tokio::time::sleep_until(tick) => {}
            }
        }
    }
}

#[cfg(test)]
mod tls_snapshot_tests {
    use super::*;

    #[tokio::test]
    async fn outbound_snapshot_publication_is_coherent_and_skips_unchanged_material() {
        let start = get_global_outbound_tls_generation().saturating_add(1);
        let snapshot = OutboundTlsSnapshot {
            generation: start,
            root_ca_pem: Some(vec![1]),
            mtls_identity: Some(MtlsIdentityPem {
                cert_pem: vec![1],
                key_pem: vec![1],
            }),
        };
        let first = publish_global_outbound_tls_snapshot(snapshot.clone()).await;
        assert_eq!(
            publish_global_outbound_tls_snapshot(OutboundTlsSnapshot {
                generation: first.saturating_add(1),
                ..snapshot
            })
            .await,
            first
        );
        let writer = tokio::spawn(async move {
            for tag in 2_u8..=255 {
                publish_global_outbound_tls_snapshot(OutboundTlsSnapshot {
                    generation: start.saturating_add(u64::from(tag)),
                    root_ca_pem: Some(vec![tag]),
                    mtls_identity: Some(MtlsIdentityPem {
                        cert_pem: vec![tag],
                        key_pem: vec![tag],
                    }),
                })
                .await;
                tokio::task::yield_now().await;
            }
        });
        while !writer.is_finished() {
            let state = get_global_outbound_tls_snapshot();
            let identity = state.mtls_identity.as_ref().expect("identity in complete snapshot");
            assert_eq!(state.root_ca_pem.as_ref().expect("roots in complete snapshot"), &identity.cert_pem);
            assert_eq!(identity.cert_pem, identity.key_pem);
            tokio::task::yield_now().await;
        }
        writer.await.expect("writer completes");
    }

    #[test]
    fn mtls_identity_debug_redacts_private_key() {
        let identity = MtlsIdentityPem {
            cert_pem: b"public certificate".to_vec(),
            key_pem: b"PRIVATE-KEY-MARKER".to_vec(),
        };
        let debug = format!("{identity:?}");
        assert!(!debug.contains("PRIVATE-KEY-MARKER"));
        assert!(debug.contains("[REDACTED]"));
    }

    #[tokio::test]
    async fn conditional_connection_removal_preserves_legacy_evict_api() {
        let key = "http://conditional-eviction-test.invalid";
        cache_connection(
            key.to_owned(),
            tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy(),
        )
        .await;
        assert!(remove_connection_with_log_level(key, ConnectionEvictionLogLevel::Debug).await);
        assert!(!remove_connection_with_log_level(key, ConnectionEvictionLogLevel::Debug).await);
        let _: () = evict_connection_with_log_level(key, ConnectionEvictionLogLevel::Debug).await;
    }

    #[tokio::test]
    async fn cached_connection_keeps_channel_and_transport_state_coherent() {
        let key = "http://tracked-connection-test.invalid";
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let state = GrpcConnectionState::new();
        assert!(state.snapshot().is_none());
        let first = state.record_connected();
        cache_connection_with_state(key.to_owned(), channel, state.clone()).await;

        let (_, cached_state) = cached_connection_with_state(key).await.expect("tracked cache entry");
        let cached_state = cached_state.expect("tracked cache state");
        assert_eq!(cached_state.snapshot(), Some(first));
        let second = state.record_connected();
        assert_eq!(cached_state.snapshot(), Some(second));
        assert_eq!(first.channel_id, second.channel_id);
        assert_ne!(first.generation, second.generation);

        cache_connection(
            key.to_owned(),
            tonic::transport::Endpoint::from_static("http://127.0.0.1:2").connect_lazy(),
        )
        .await;
        let (_, replacement_state) = cached_connection_with_state(key).await.expect("legacy replacement entry");
        assert!(replacement_state.is_none(), "legacy replacement must remove stale tracked state");

        assert!(remove_connection_with_log_level(key, ConnectionEvictionLogLevel::Debug).await);
        assert!(cached_connection_with_state(key).await.is_none());
    }

    #[tokio::test]
    async fn startup_readiness_hold_stays_unarmed_by_default_and_wakes_on_ready_or_disarm() {
        let unarmed = Arc::new(crate::GlobalReadiness::new());
        let started = tokio::time::Instant::now();
        unarmed.wait_until_ready_or_disarmed().await;
        assert!(started.elapsed() < std::time::Duration::from_millis(20));

        let armed = Arc::new(crate::GlobalReadiness::new());
        armed.arm_startup_hold(std::time::Duration::from_secs(5));
        let waiter_readiness = Arc::clone(&armed);
        let waiter = tokio::spawn(async move {
            waiter_readiness.wait_until_ready_or_disarmed().await;
            waiter_readiness.is_ready()
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(!waiter.is_finished(), "armed hold should keep waiter pending before FullReady");
        armed.mark_stage(crate::SystemStage::FullReady);
        armed.disarm_startup_hold();
        assert!(waiter.await.expect("waiter completes"));

        let shutdown_armed = Arc::new(crate::GlobalReadiness::new());
        shutdown_armed.arm_startup_hold(std::time::Duration::from_secs(5));
        let shutdown_waiter_ref = Arc::clone(&shutdown_armed);
        let shutdown_waiter = tokio::spawn(async move {
            shutdown_waiter_ref.wait_until_ready_or_disarmed().await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        disarm_all_startup_readiness_holds();
        tokio::time::timeout(std::time::Duration::from_millis(200), shutdown_waiter)
            .await
            .expect("disarm_all_startup_readiness_holds must wake waiters promptly")
            .expect("shutdown waiter task succeeds");
    }
}
