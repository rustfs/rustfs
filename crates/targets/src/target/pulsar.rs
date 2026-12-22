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

use crate::plugin::PluginEvent;
use crate::{
    StoreError, Target,
    arn::TargetID,
    error::TargetError,
    runtime::tls::{
        ReloadableTargetTls, TargetTlsGeneration, TargetTlsInputSet, TlsReloadAdapter, config::ReloadApplyMode,
        validate_tls_material,
    },
    store::{Key, Store},
    target::{
        ChannelTargetType, EntityTarget, QueuedPayload, QueuedPayloadMeta, TargetDeliveryCounters, TargetDeliverySnapshot,
        TargetTlsState, TargetType, build_queued_payload_with_records, build_target_tls_fingerprint, is_connectivity_error,
        open_target_queue_store, persist_queued_payload_to_store, redacted_secret, sanitize_queue_dir_component,
        with_delivery_deadline,
    },
};
use async_trait::async_trait;
// Use parking_lot's Mutex for the synchronous client/TLS state guards: it does
// not poison on panic, so a panic while a guard is held cannot cascade into
// `.unwrap()` panics on every later access (backlog#983).
use parking_lot::Mutex;
use pulsar::error::{AuthenticationError, ConnectionError, ConsumerError, ProducerError, ServiceDiscoveryError};
use pulsar::proto::ServerError;
use pulsar::{Authentication, Producer, Pulsar, TokioExecutor};
use rustfs_tls_runtime::load_cert_bundle_der_bytes;
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use tracing::{info, instrument, warn};
use url::Url;
use uuid::Uuid;

const PULSAR_DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);
const PULSAR_FAILED_DELIVERY_CLEANUP_TIMEOUT: Duration = Duration::from_secs(1);
const PULSAR_STATE_RETRY_ATTEMPTS: usize = 3;

#[derive(Clone)]
pub struct PulsarArgs {
    pub enable: bool,
    pub broker: String,
    pub topic: String,
    pub auth_token: String,
    pub username: String,
    pub password: String,
    pub tls_ca: String,
    pub tls_allow_insecure: bool,
    pub tls_hostname_verification: bool,
    pub queue_dir: String,
    pub queue_limit: u64,
    pub target_type: TargetType,
}

impl fmt::Debug for PulsarArgs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PulsarArgs")
            .field("enable", &self.enable)
            .field("broker", &self.broker)
            .field("topic", &self.topic)
            .field("auth_token", &redacted_secret(&self.auth_token))
            .field("username", &self.username)
            .field("password", &redacted_secret(&self.password))
            .field("tls_ca", &self.tls_ca)
            .field("tls_allow_insecure", &self.tls_allow_insecure)
            .field("tls_hostname_verification", &self.tls_hostname_verification)
            .field("queue_dir", &self.queue_dir)
            .field("queue_limit", &self.queue_limit)
            .field("target_type", &self.target_type)
            .finish()
    }
}

impl PulsarArgs {
    pub fn validate(&self) -> Result<(), TargetError> {
        if !self.enable {
            return Ok(());
        }

        let parsed = validate_pulsar_broker(&self.broker)?;

        if self.topic.trim().is_empty() {
            return Err(TargetError::Configuration("Pulsar topic cannot be empty".to_string()));
        }

        if !self.auth_token.is_empty() && (!self.username.is_empty() || !self.password.is_empty()) {
            return Err(TargetError::Configuration(
                "Pulsar supports either auth_token or username/password auth, not both".to_string(),
            ));
        }

        if self.username.is_empty() != self.password.is_empty() {
            return Err(TargetError::Configuration(
                "Pulsar username and password must be specified together".to_string(),
            ));
        }

        if !self.tls_ca.is_empty() && !Path::new(&self.tls_ca).is_absolute() {
            return Err(TargetError::Configuration("Pulsar tls_ca must be an absolute path".to_string()));
        }

        if !self.queue_dir.is_empty() && !Path::new(&self.queue_dir).is_absolute() {
            return Err(TargetError::Configuration("Pulsar queue directory must be an absolute path".to_string()));
        }

        let tls_enabled = parsed.scheme() == "pulsar+ssl";
        // A CA bundle is TLS trust material a plaintext `pulsar://` broker
        // silently ignores, so treat it as a genuine misconfiguration. The
        // `tls_allow_insecure` / `tls_hostname_verification` toggles, however,
        // are inert on a non-TLS broker (they only take effect for
        // `pulsar+ssl`); rejecting non-default values would leave a persisted
        // target permanently offline after a restart even though the flags do
        // nothing — see issue #4796.
        if !tls_enabled && !self.tls_ca.is_empty() {
            return Err(TargetError::Configuration(
                "Pulsar tls_ca is only allowed with pulsar+ssl brokers".to_string(),
            ));
        }

        Ok(())
    }
}

pub fn validate_pulsar_broker(broker: &str) -> Result<Url, TargetError> {
    let url = Url::parse(broker)
        .map_err(|e| TargetError::Configuration(format!("Invalid Pulsar broker URL: {e} (value: '{broker}')")))?;

    match url.scheme() {
        "pulsar" | "pulsar+ssl" => {}
        _ => {
            return Err(TargetError::Configuration(
                "Pulsar broker must use pulsar:// or pulsar+ssl://".to_string(),
            ));
        }
    }

    if !url.username().is_empty() || url.password().is_some() {
        return Err(TargetError::Configuration(
            "Pulsar broker URL must not embed username or password".to_string(),
        ));
    }

    if url.host_str().is_none() {
        return Err(TargetError::Configuration("Pulsar broker is missing host".to_string()));
    }

    Ok(url)
}

fn pulsar_producer_name(target_id: &TargetID, target_type: TargetType, nonce: Uuid) -> String {
    let target_type = match target_type {
        TargetType::NotifyEvent => "notify",
        TargetType::AuditLog => "audit",
    };

    format!("rustfs-{target_type}-pulsar-{}-{nonce}", sanitize_queue_dir_component(&target_id.id))
}

pub async fn connect_pulsar(args: &PulsarArgs) -> Result<Pulsar<TokioExecutor>, TargetError> {
    args.validate()?;
    #[cfg(feature = "fips")]
    if Url::parse(&args.broker).is_ok_and(|url| url.scheme() == "pulsar+ssl") {
        super::ensure_rustls_provider_installed()?;
    }

    let mut builder = Pulsar::builder(args.broker.clone(), TokioExecutor);

    if !args.auth_token.is_empty() {
        builder = builder.with_auth(Authentication {
            name: "token".to_string(),
            data: args.auth_token.clone().into_bytes(),
        });
    } else if !args.username.is_empty() {
        builder =
            builder.with_auth_provider(pulsar::authentication::basic::BasicAuthentication::new(&args.username, &args.password));
    }

    if !args.tls_ca.is_empty() {
        let certs = load_cert_bundle_der_bytes(&args.tls_ca)
            .map_err(|e| TargetError::Configuration(format!("Failed to parse Pulsar tls_ca: {e}")))?;
        if certs.is_empty() {
            return Err(TargetError::Configuration(
                "Pulsar tls_ca did not contain any parsable certificates".to_string(),
            ));
        }
        builder = builder
            .with_certificate_chain_file(&args.tls_ca)
            .map_err(|e| TargetError::Configuration(format!("Failed to load Pulsar tls_ca: {e}")))?;
    }

    builder = builder
        .with_allow_insecure_connection(args.tls_allow_insecure)
        .with_tls_hostname_verification_enabled(args.tls_hostname_verification);

    builder
        .build()
        .await
        .map_err(|e| TargetError::Network(format!("Failed to connect to Pulsar broker: {e}")))
}

/// Returns whether a broker error code represents a transient server-side condition
/// that is safe to retry. Broker rejections (authentication, authorization, schema,
/// terminated/invalid topics, unknown codes, ...) are permanent and return `false`.
fn is_retryable_pulsar_server_error(err: &ServerError) -> bool {
    matches!(
        err,
        ServerError::ServiceNotReady
            | ServerError::MetadataError
            | ServerError::TooManyRequests
            | ServerError::ConsumerBusy
            | ServerError::ProducerBusy
            | ServerError::ProducerBlockedQuotaExceededError
            | ServerError::ProducerBlockedQuotaExceededException
            | ServerError::ProducerFenced
            | ServerError::TransactionConflict
    )
}

fn is_retryable_pulsar_connection_error(err: &ConnectionError) -> bool {
    match err {
        ConnectionError::Io(_)
        | ConnectionError::SlowDown
        | ConnectionError::Disconnected
        | ConnectionError::NotFound
        | ConnectionError::Canceled
        | ConnectionError::Shutdown => true,
        ConnectionError::PulsarError(Some(server_error), _) => is_retryable_pulsar_server_error(server_error),
        ConnectionError::Authentication(AuthenticationError::Retriable(_)) => true,
        // Permanent failures: broker rejections (AuthenticationError, AuthorizationError,
        // TopicTerminatedError, IncompatibleSchema, ...), AuthenticationError::Custom,
        // client Encoding/Decoding errors, protocol mismatches, and TLS/address
        // configuration failures.
        _ => false,
    }
}

fn is_retryable_pulsar_service_discovery_error(err: &ServiceDiscoveryError) -> bool {
    match err {
        ServiceDiscoveryError::Connection(inner) => is_retryable_pulsar_connection_error(inner),
        ServiceDiscoveryError::Query(Some(server_error), _) => is_retryable_pulsar_server_error(server_error),
        ServiceDiscoveryError::DnsLookupError | ServiceDiscoveryError::Canceled | ServiceDiscoveryError::Shutdown => true,
        ServiceDiscoveryError::Query(None, _) | ServiceDiscoveryError::NotFound | ServiceDiscoveryError::Dummy => false,
    }
}

fn is_retryable_pulsar_consumer_error(err: &ConsumerError) -> bool {
    match err {
        ConsumerError::Connection(inner) => is_retryable_pulsar_connection_error(inner),
        ConsumerError::ChannelFull | ConsumerError::Closed => true,
        ConsumerError::MissingPayload(_) | ConsumerError::Io(_) | ConsumerError::BuildError => false,
    }
}

fn is_retryable_pulsar_producer_error(err: &ProducerError) -> bool {
    match err {
        ProducerError::Connection(inner) => is_retryable_pulsar_connection_error(inner),
        ProducerError::Batch(inner) => is_retryable_pulsar_error(inner.as_ref()),
        ProducerError::PartialSend(results) => {
            let mut saw_failure = false;
            for result in results {
                if let Err(inner) = result {
                    saw_failure = true;
                    if !is_retryable_pulsar_error(inner) {
                        return false;
                    }
                }
            }
            saw_failure
        }
        ProducerError::Closed | ProducerError::Fenced => true,
        // 6.9.0 constructs this Custom variant when the receipt oneshot is dropped
        // ("producer unexpectedly disconnected") or the batch loop channel closes.
        // Both require rebuilding the producer; other Custom errors are permanent.
        ProducerError::Custom(message) => message.contains("unexpectedly disconnected") || message.contains("batch_process_loop"),
        // ProducerError::Io is a payload compression failure, not socket I/O.
        ProducerError::Io(_) => false,
    }
}

fn is_retryable_pulsar_error(err: &pulsar::Error) -> bool {
    match err {
        pulsar::Error::Connection(inner) => is_retryable_pulsar_connection_error(inner),
        pulsar::Error::Producer(inner) => is_retryable_pulsar_producer_error(inner),
        pulsar::Error::ServiceDiscovery(inner) => is_retryable_pulsar_service_discovery_error(inner),
        pulsar::Error::Consumer(inner) => is_retryable_pulsar_consumer_error(inner),
        pulsar::Error::Authentication(inner) => matches!(inner, AuthenticationError::Retriable(_)),
        pulsar::Error::Executor => true,
        // Custom errors and any feature-gated variants are permanent.
        _ => false,
    }
}

/// Classifies a Pulsar send or receipt failure as retryable connectivity when the
/// broker connection, service discovery, or producer transport failed, and as a
/// request-level failure otherwise.
fn classify_pulsar_delivery_error(err: &pulsar::Error, operation: &str) -> TargetError {
    if is_retryable_pulsar_error(err) {
        TargetError::NotConnected
    } else {
        TargetError::Request(format!("{operation}: {err}"))
    }
}

/// A cached Pulsar client together with the TLS generation it was built from and
/// a monotonic epoch bumped on every client rotation or invalidation.
struct CachedPulsarClient<C> {
    client: Option<C>,
    tls_generation: TargetTlsGeneration,
    epoch: u64,
}

impl<C> Default for CachedPulsarClient<C> {
    fn default() -> Self {
        Self {
            client: None,
            tls_generation: TargetTlsGeneration::default(),
            epoch: 0,
        }
    }
}

impl<C> CachedPulsarClient<C> {
    fn bump_epoch(&mut self) {
        self.epoch = self.epoch.saturating_add(1);
    }

    fn clear(&mut self) {
        self.client = None;
        self.tls_generation = TargetTlsGeneration::default();
        self.bump_epoch();
    }

    fn replace(&mut self, client: C, generation: TargetTlsGeneration) {
        self.client = Some(client);
        self.tls_generation = generation;
        self.bump_epoch();
    }

    fn install_rotated(&mut self, client: C, generation: TargetTlsGeneration) -> bool {
        if generation < self.tls_generation {
            return false;
        }
        self.replace(client, generation);
        true
    }
}

/// Returns whether the adapter-managed client must be (re)seeded from published
/// material. A cached client with a newer generation than the published state was
/// applied by `apply_tls_material` before publication and must be kept.
fn adapter_client_needs_refresh(
    has_cached_client: bool,
    cached_generation: TargetTlsGeneration,
    published_generation: TargetTlsGeneration,
) -> bool {
    !has_cached_client || cached_generation < published_generation
}

pub struct PulsarTarget<E>
where
    E: PluginEvent,
{
    id: TargetID,
    args: PulsarArgs,
    /// Lock ordering: the async `producer` lock is always acquired before this
    /// synchronous `client` cache lock, and the `producer` guard is held across
    /// both producer clearing and any `client` epoch bump/clear so a concurrent
    /// `init_producer` cannot install a producer built against a retired epoch
    /// between the two. `tls_state` is a leaf lock: callers drop the `producer`
    /// and `client` guards before updating it. These handles are shared across
    /// clones.
    client: Arc<Mutex<CachedPulsarClient<Pulsar<TokioExecutor>>>>,
    tls_state: Arc<Mutex<TargetTlsState>>,
    /// When set, the coordinator drives TLS reload; inline fingerprint check is skipped.
    tls_adapter: Option<TlsReloadAdapter<Pulsar<TokioExecutor>>>,
    producer: Arc<AsyncMutex<Option<Producer<TokioExecutor>>>>,
    /// Serializes inline fingerprint rotations so concurrent sends cannot overwrite
    /// a newer fingerprint with a stale one.
    inline_tls_refresh_lock: Arc<AsyncMutex<()>>,
    store: Option<Box<dyn Store<QueuedPayload, Error = StoreError, Key = Key> + Send + Sync>>,
    connected: AtomicBool,
    delivery_counters: Arc<TargetDeliveryCounters>,
    /// Lets unit tests emulate an already-cached producer without a live Pulsar broker.
    #[cfg(test)]
    producer_cached_for_test: Arc<AtomicBool>,
    _phantom: std::marker::PhantomData<E>,
}

impl<E> PulsarTarget<E>
where
    E: PluginEvent,
{
    pub fn clone_box(&self) -> Box<dyn Target<E> + Send + Sync> {
        Box::new(PulsarTarget::<E> {
            id: self.id.clone(),
            args: self.args.clone(),
            client: Arc::clone(&self.client),
            tls_state: Arc::clone(&self.tls_state),
            tls_adapter: self.tls_adapter.clone(),
            producer: Arc::clone(&self.producer),
            inline_tls_refresh_lock: Arc::clone(&self.inline_tls_refresh_lock),
            store: self.store.as_ref().map(|s| s.boxed_clone()),
            connected: AtomicBool::new(self.connected.load(Ordering::SeqCst)),
            delivery_counters: Arc::clone(&self.delivery_counters),
            #[cfg(test)]
            producer_cached_for_test: Arc::clone(&self.producer_cached_for_test),
            _phantom: std::marker::PhantomData,
        })
    }

    #[instrument(skip(args), fields(target_id_as_string = %id))]
    pub fn new(id: String, args: PulsarArgs) -> Result<Self, TargetError> {
        args.validate()?;
        let target_id = TargetID::new(id, ChannelTargetType::Pulsar.as_str().to_string());
        let queue_store = open_target_queue_store(
            &args.queue_dir,
            args.queue_limit,
            args.target_type,
            ChannelTargetType::Pulsar.as_str(),
            &target_id,
            "Failed to open store for Pulsar target",
        )?;

        Ok(Self {
            id: target_id,
            args,
            client: Arc::new(Mutex::new(CachedPulsarClient::default())),
            tls_state: Arc::new(Mutex::new(TargetTlsState::default())),
            tls_adapter: None,
            producer: Arc::new(AsyncMutex::new(None)),
            inline_tls_refresh_lock: Arc::new(AsyncMutex::new(())),
            store: queue_store,
            connected: AtomicBool::new(false),
            delivery_counters: Arc::new(TargetDeliveryCounters::default()),
            #[cfg(test)]
            producer_cached_for_test: Arc::new(AtomicBool::new(false)),
            _phantom: std::marker::PhantomData,
        })
    }

    #[cfg(test)]
    fn with_test_adapter(mut self, adapter: TlsReloadAdapter<Pulsar<TokioExecutor>>) -> Self {
        self.tls_adapter = Some(adapter);
        self
    }

    fn client_epoch_is_current(&self, epoch: u64) -> bool {
        self.client.lock().epoch == epoch
    }

    fn clear_cached_client_connection(&self) {
        self.client.lock().clear();
    }

    /// Clears the cached producer and runs `clear_client` while still holding the
    /// producer guard. Holding the guard across the client-cache mutation stops a
    /// concurrent `init_producer` from passing its epoch check and installing a
    /// producer built against the old or failed client between the two updates.
    /// The caller must update `tls_state` only after this returns, once both the
    /// producer and client guards have been dropped.
    ///
    /// Returns `false` without running `clear_client` when the producer lock
    /// cannot be acquired within the cleanup timeout, so a busy producer lock
    /// cannot advance the epoch or clear the client cache on its own.
    async fn clear_cached_producer_with<F>(&self, clear_client: F) -> bool
    where
        F: FnOnce(&Self),
    {
        match tokio::time::timeout(PULSAR_FAILED_DELIVERY_CLEANUP_TIMEOUT, self.producer.lock()).await {
            Ok(mut producer) => {
                producer.take();
                #[cfg(test)]
                self.producer_cached_for_test.store(false, Ordering::SeqCst);
                clear_client(self);
                drop(producer);
                true
            }
            Err(_) => {
                warn!(
                    target_id = %self.id,
                    reason = "producer_cleanup_lock_timeout",
                    "Timed out clearing the cached Pulsar producer"
                );
                false
            }
        }
    }

    async fn has_cached_producer(&self) -> bool {
        #[cfg(test)]
        if self.producer_cached_for_test.load(Ordering::SeqCst) {
            return true;
        }
        self.producer.lock().await.is_some()
    }

    async fn clear_failed_delivery_state(&self) {
        let adapter_managed = self.tls_adapter.is_some();
        let cleared = self
            .clear_cached_producer_with(|target| {
                if adapter_managed {
                    // The coordinator owns the adapter-backed client, and may have
                    // installed a newer generation before publication. Keep that client
                    // cached and only advance the epoch so in-flight producer builds from
                    // the failed state cannot be installed.
                    target.client.lock().bump_epoch();
                } else {
                    target.clear_cached_client_connection();
                }
            })
            .await;
        if cleared && !adapter_managed {
            // Reset TLS fingerprint state only after the producer and client guards
            // have been released.
            self.tls_state.lock().reset();
        }
        self.connected.store(false, Ordering::SeqCst);
    }

    async fn refresh_inline_tls(&self) -> Result<(), TargetError> {
        if self.tls_adapter.is_some() {
            return Ok(());
        }
        let _refresh_guard = self.inline_tls_refresh_lock.lock().await;
        let next_fingerprint = build_target_tls_fingerprint(&self.args.tls_ca, "", "").await?;
        let tls_changed = {
            let tls_state_guard = self.tls_state.lock();
            tls_state_guard.needs_update(&next_fingerprint)
        };
        if !tls_changed {
            return Ok(());
        }
        // The producer is bound to the old client, so clear it with the client
        // before rebuilding on the next send. When clearing the producer times
        // out, leave the fingerprint stale so the next call retries the rotation
        // instead of declaring the old producer rotated.
        if !self
            .clear_cached_producer_with(|target| target.clear_cached_client_connection())
            .await
        {
            return Ok(());
        }
        // The producer and client guards are released by the helper; advance the
        // fingerprint only after the producer and client cache were cleared together.
        self.tls_state.lock().refresh(next_fingerprint);
        Ok(())
    }

    /// Keeps the adapter-backed client cache in step with the latest published
    /// generation. If a cached client lags behind, any producer bound to it is
    /// cleared before installing the published material.
    async fn sync_adapter_client_generation(&self) {
        let Some(adapter) = &self.tls_adapter else {
            return;
        };
        let published_generation = TargetTlsGeneration(adapter.generation());
        let needs_sync = {
            let cache = self.client.lock();
            adapter_client_needs_refresh(cache.client.is_some(), cache.tls_generation, published_generation)
        };
        if !needs_sync {
            return;
        }

        let mut producer = self.producer.lock().await;
        let published = adapter.runtime_state().current.load_full();
        let mut cache = self.client.lock();
        if adapter_client_needs_refresh(cache.client.is_some(), cache.tls_generation, published.generation) {
            cache.replace((*published.material).clone(), published.generation);
            *producer = None;
            #[cfg(test)]
            self.producer_cached_for_test.store(false, Ordering::SeqCst);
        }
    }

    async fn get_or_connect_client(&self) -> Result<(Pulsar<TokioExecutor>, u64), TargetError> {
        // When a TLS reload adapter is attached, it installs rotated clients in
        // apply_tls_material before publishing the new material. Serve the cached
        // client only if it is at least as new as the published generation, and
        // otherwise seed from published material so a failed-delivery cleanup
        // that raced pre-publication cannot pin a retired client.
        if self.tls_adapter.is_some() {
            // Refresh through the producer-ordered sync path so replacing the
            // client clears any producer bound to the retired client atomically.
            self.sync_adapter_client_generation().await;
            let cache = self.client.lock();
            let epoch = cache.epoch;
            let client = cache.client.clone().ok_or(TargetError::NotConnected)?;
            return Ok((client, epoch));
        }

        // Inline path: reconnect lazily while fencing against concurrent TLS
        // rotations or failed-delivery invalidations.
        for _ in 0..PULSAR_STATE_RETRY_ATTEMPTS {
            let (cached, epoch) = {
                let cache = self.client.lock();
                (cache.client.clone(), cache.epoch)
            };
            if let Some(client) = cached {
                return Ok((client, epoch));
            }

            let client = connect_pulsar(&self.args).await?;
            let generation = self.tls_state.lock().generation;
            let mut cache = self.client.lock();
            if cache.epoch != epoch {
                // A rotation or invalidation happened while connecting; drop this
                // client and re-evaluate the cache instead of installing it over
                // the newer state.
                continue;
            }
            if let Some(existing) = cache.client.as_ref() {
                return Ok((existing.clone(), cache.epoch));
            }
            cache.replace(client.clone(), generation);
            let installed_epoch = cache.epoch;
            self.connected.store(true, Ordering::SeqCst);
            return Ok((client, installed_epoch));
        }
        Err(TargetError::NotConnected)
    }

    async fn init_producer(&self) -> Result<(), TargetError> {
        for _ in 0..PULSAR_STATE_RETRY_ATTEMPTS {
            // Inline TLS rotation must run before the cached-producer check: a cached
            // producer is bound to the old client, so returning early would ignore the
            // rotated CA indefinitely.
            self.refresh_inline_tls().await?;
            self.sync_adapter_client_generation().await;
            if self.has_cached_producer().await {
                return Ok(());
            }

            let (client, build_epoch) = self.get_or_connect_client().await?;
            let build_result = client
                .producer()
                .with_topic(self.args.topic.clone())
                .with_name(pulsar_producer_name(&self.id, self.args.target_type, Uuid::new_v4()))
                .build()
                .await;
            if !self.client_epoch_is_current(build_epoch) {
                // A client rotation or invalidation happened while building;
                // discard this producer (or error) and rebuild on current state.
                continue;
            }
            let producer = build_result.map_err(|e| classify_pulsar_delivery_error(&e, "Failed to create Pulsar producer"))?;

            let mut guard = self.producer.lock().await;
            if !self.client_epoch_is_current(build_epoch) {
                drop(guard);
                continue;
            }
            if guard.is_none() {
                *guard = Some(producer);
            }
            return Ok(());
        }
        Err(TargetError::NotConnected)
    }

    /// Acquires the cached producer after initialization. A rotation or close that
    /// clears the producer between `init_producer` and re-locking is retried, and a
    /// still-empty slot is a retryable `NotConnected` rather than a permanent
    /// configuration error.
    async fn acquire_producer(&self) -> Result<OwnedMutexGuard<Option<Producer<TokioExecutor>>>, TargetError> {
        for _ in 0..PULSAR_STATE_RETRY_ATTEMPTS {
            self.init_producer().await?;
            let guard = Arc::clone(&self.producer).lock_owned().await;
            if guard.is_some() {
                return Ok(guard);
            }
        }
        Err(TargetError::NotConnected)
    }

    fn build_queued_payload(&self, event: &EntityTarget<E>) -> Result<QueuedPayload, TargetError> {
        build_queued_payload_with_records(event, vec![event.clone()])
    }

    async fn send_body(&self, body: Vec<u8>) -> Result<(), TargetError> {
        let result = with_delivery_deadline(PULSAR_DELIVERY_TIMEOUT, "Pulsar delivery", async {
            let mut guard = self.acquire_producer().await?;
            let producer = guard.as_mut().ok_or(TargetError::NotConnected)?;
            let receipt = producer
                .send_non_blocking(body)
                .await
                .map_err(|e| classify_pulsar_delivery_error(&e, "Failed to send Pulsar message"))?;
            receipt
                .await
                .map_err(|e| classify_pulsar_delivery_error(&e, "Failed to receive Pulsar receipt"))?;
            self.delivery_counters.record_success();
            Ok(())
        })
        .await;

        if let Err(err) = &result
            && is_connectivity_error(err)
        {
            self.clear_failed_delivery_state().await;
        }
        result
    }
}

/// Coordinated TLS hot-reload implementation for Pulsar targets.
///
/// Pulsar only uses a CA certificate (no client cert/key).
/// The coordinator calls these methods on a background poll loop to detect
/// TLS file changes and rebuild the client without restarting.
#[async_trait]
impl<E> ReloadableTargetTls for PulsarTarget<E>
where
    E: PluginEvent,
{
    type Material = Pulsar<TokioExecutor>;

    fn tls_input_set(&self) -> TargetTlsInputSet {
        TargetTlsInputSet {
            ca_path: self.args.tls_ca.clone(),
            client_cert_path: String::new(),
            client_key_path: String::new(),
            target_label: format!("pulsar:{}", self.id.id),
        }
    }

    async fn build_tls_material(&self) -> Result<Self::Material, TargetError> {
        connect_pulsar(&self.args).await
    }

    async fn apply_tls_material(
        &self,
        generation: TargetTlsGeneration,
        material: Arc<Self::Material>,
        _mode: ReloadApplyMode,
    ) -> Result<(), TargetError> {
        // Producer is bound to the old client; clear it before installing the
        // rotated client so a concurrent send cannot build a producer on the new
        // client while the old producer is still cached. The epoch bump fences
        // any producer build racing with this rotation.
        let mut producer = self.producer.lock().await;
        let applied = {
            let mut cache = self.client.lock();
            cache.install_rotated((*material).clone(), generation)
        };
        if !applied {
            // A newer generation is already installed; keep its producer intact.
            return Ok(());
        }
        *producer = None;
        #[cfg(test)]
        self.producer_cached_for_test.store(false, Ordering::SeqCst);
        Ok(())
    }

    async fn validate_tls_files(&self) -> Result<(), TargetError> {
        // Pulsar only uses CA, no client cert/key.
        validate_tls_material(&self.args.tls_ca, "", "")
    }
}

#[async_trait]
impl<E> Target<E> for PulsarTarget<E>
where
    E: PluginEvent,
{
    fn replays_queued_payload(&self) -> bool {
        true
    }

    fn id(&self) -> TargetID {
        self.id.clone()
    }

    async fn is_active(&self) -> Result<bool, TargetError> {
        let guard = self.acquire_producer().await?;
        let producer = guard.as_ref().ok_or(TargetError::NotConnected)?;
        producer
            .check_connection()
            .await
            .map_err(|e| classify_pulsar_delivery_error(&e, "Pulsar health check failed"))?;
        Ok(true)
    }

    async fn save(&self, event: Arc<EntityTarget<E>>) -> Result<(), TargetError> {
        let queued = match self.build_queued_payload(&event) {
            Ok(queued) => queued,
            Err(err) => {
                self.delivery_counters.record_final_failure();
                return Err(err);
            }
        };

        if let Some(store) = &self.store {
            if let Err(e) = persist_queued_payload_to_store(store.as_ref(), &queued) {
                self.delivery_counters.record_final_failure();
                return Err(e);
            }
            Ok(())
        } else {
            if let Err(err) = self.send_body(queued.body).await {
                self.delivery_counters.record_final_failure();
                return Err(err);
            }
            Ok(())
        }
    }

    async fn send_raw_from_store(&self, _key: Key, body: Vec<u8>, _meta: QueuedPayloadMeta) -> Result<(), TargetError> {
        self.send_body(body).await
    }

    async fn close(&self) -> Result<(), TargetError> {
        let mut producer = self.producer.lock().await;
        if let Some(producer) = producer.as_mut() {
            producer
                .close()
                .await
                .map_err(|e| TargetError::Network(format!("Failed to close Pulsar producer: {e}")))?;
        }
        *producer = None;
        #[cfg(test)]
        self.producer_cached_for_test.store(false, Ordering::SeqCst);
        self.clear_cached_client_connection();
        drop(producer);
        self.tls_state.lock().reset();
        self.connected.store(false, Ordering::SeqCst);
        // If a TLS reload adapter is attached, reset its error tracking
        // so that a future re-init does not inherit stale failure state.
        if let Some(adapter) = &self.tls_adapter {
            *adapter.runtime_state().last_error.write() = None;
        }
        info!(target_id = %self.id, "Pulsar target closed");
        Ok(())
    }

    fn store(&self) -> Option<&(dyn Store<QueuedPayload, Error = StoreError, Key = Key> + Send + Sync)> {
        self.store.as_deref()
    }

    fn clone_dyn(&self) -> Box<dyn Target<E> + Send + Sync> {
        self.clone_box()
    }

    async fn init(&self) -> Result<(), TargetError> {
        if !self.is_enabled() {
            return Ok(());
        }
        self.init_producer().await
    }

    fn is_enabled(&self) -> bool {
        self.args.enable
    }

    fn delivery_snapshot(&self) -> TargetDeliverySnapshot {
        self.delivery_counters.snapshot(
            self.store.as_deref().map_or(0, |store| store.len() as u64),
            // Pulsar targets record no terminal failures and keep no failed store.
            0,
        )
    }

    fn record_final_failure(&self) {
        self.delivery_counters.record_final_failure();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::target::REDACTED_SECRET;

    fn base_args() -> PulsarArgs {
        PulsarArgs {
            enable: true,
            broker: "pulsar://127.0.0.1:6650".to_string(),
            topic: "persistent://public/default/rustfs-events".to_string(),
            auth_token: String::new(),
            username: String::new(),
            password: String::new(),
            tls_ca: String::new(),
            tls_allow_insecure: false,
            tls_hostname_verification: true,
            queue_dir: String::new(),
            queue_limit: 0,
            target_type: TargetType::NotifyEvent,
        }
    }

    #[test]
    fn pulsar_connectivity_errors_are_retryable() {
        let cases = [
            pulsar::Error::Connection(ConnectionError::Io(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset"))),
            pulsar::Error::Connection(ConnectionError::Disconnected),
            pulsar::Error::Connection(ConnectionError::SlowDown),
            pulsar::Error::Connection(ConnectionError::NotFound),
            pulsar::Error::Connection(ConnectionError::Canceled),
            pulsar::Error::Connection(ConnectionError::Shutdown),
            pulsar::Error::Connection(ConnectionError::Authentication(AuthenticationError::Retriable(
                "token endpoint unavailable".into(),
            ))),
            pulsar::Error::Connection(ConnectionError::PulsarError(Some(ServerError::ServiceNotReady), None)),
            pulsar::Error::Connection(ConnectionError::PulsarError(Some(ServerError::MetadataError), None)),
            pulsar::Error::Connection(ConnectionError::PulsarError(Some(ServerError::TooManyRequests), None)),
            pulsar::Error::Connection(ConnectionError::PulsarError(Some(ServerError::ConsumerBusy), None)),
            pulsar::Error::Connection(ConnectionError::PulsarError(Some(ServerError::ProducerBusy), None)),
            pulsar::Error::Connection(ConnectionError::PulsarError(Some(ServerError::ProducerBlockedQuotaExceededError), None)),
            pulsar::Error::Connection(ConnectionError::PulsarError(
                Some(ServerError::ProducerBlockedQuotaExceededException),
                None,
            )),
            pulsar::Error::Connection(ConnectionError::PulsarError(Some(ServerError::ProducerFenced), None)),
            pulsar::Error::Connection(ConnectionError::PulsarError(Some(ServerError::TransactionConflict), None)),
            pulsar::Error::ServiceDiscovery(ServiceDiscoveryError::Connection(ConnectionError::Shutdown)),
            pulsar::Error::ServiceDiscovery(ServiceDiscoveryError::DnsLookupError),
            pulsar::Error::ServiceDiscovery(ServiceDiscoveryError::Query(Some(ServerError::ServiceNotReady), None)),
            pulsar::Error::Executor,
            pulsar::Error::Authentication(AuthenticationError::Retriable("temporary auth failure".into())),
            pulsar::Error::Consumer(ConsumerError::Connection(ConnectionError::Disconnected)),
            pulsar::Error::Consumer(ConsumerError::ChannelFull),
            pulsar::Error::Consumer(ConsumerError::Closed),
            pulsar::Error::Producer(ProducerError::Connection(ConnectionError::Disconnected)),
            pulsar::Error::Producer(ProducerError::Closed),
            pulsar::Error::Producer(ProducerError::Fenced),
            pulsar::Error::Producer(ProducerError::Custom("producer unexpectedly disconnected".into())),
            pulsar::Error::Producer(ProducerError::Custom("failed to send message to batch_process_loop: closed".into())),
            pulsar::Error::Producer(ProducerError::Batch(Arc::new(pulsar::Error::Connection(ConnectionError::Disconnected)))),
            pulsar::Error::Producer(ProducerError::PartialSend(vec![Err::<pulsar::producer::SendFuture, _>(
                pulsar::Error::Connection(ConnectionError::Disconnected),
            )])),
        ];
        for err in cases {
            let classified = classify_pulsar_delivery_error(&err, "Failed to send Pulsar message");
            assert!(
                matches!(classified, TargetError::NotConnected),
                "{err:?} must stay retryable, got {classified:?}"
            );
        }
    }

    #[test]
    fn pulsar_service_discovery_shutdown_and_canceled_are_retryable() {
        let cases = [
            pulsar::Error::ServiceDiscovery(ServiceDiscoveryError::Shutdown),
            pulsar::Error::ServiceDiscovery(ServiceDiscoveryError::Canceled),
            pulsar::Error::ServiceDiscovery(ServiceDiscoveryError::Connection(ConnectionError::Shutdown)),
            pulsar::Error::ServiceDiscovery(ServiceDiscoveryError::Connection(ConnectionError::Canceled)),
        ];
        for err in cases {
            let classified = classify_pulsar_delivery_error(&err, "Failed to send Pulsar message");
            assert!(
                matches!(classified, TargetError::NotConnected),
                "{err:?} must stay retryable, got {classified:?}"
            );
        }
    }

    #[test]
    fn pulsar_non_connectivity_errors_stay_permanent() {
        use pulsar::producer::SendFuture;

        let permanent_server_errors = [
            ServerError::AuthenticationError,
            ServerError::AuthorizationError,
            ServerError::TopicTerminatedError,
            ServerError::IncompatibleSchema,
            ServerError::InvalidTopicName,
            ServerError::TopicNotFound,
            ServerError::NotAllowedError,
            ServerError::UnsupportedVersionError,
            ServerError::PersistenceError,
            ServerError::UnknownError,
        ];
        for server_error in permanent_server_errors {
            let cases = [
                pulsar::Error::Connection(ConnectionError::PulsarError(Some(server_error), Some("rejected".into()))),
                pulsar::Error::Producer(ProducerError::Connection(ConnectionError::PulsarError(Some(server_error), None))),
                pulsar::Error::ServiceDiscovery(ServiceDiscoveryError::Query(Some(server_error), None)),
            ];
            for err in cases {
                let classified = classify_pulsar_delivery_error(&err, "Failed to send Pulsar message");
                assert!(
                    matches!(classified, TargetError::Request(_)),
                    "{err:?} must stay a permanent request error, got {classified:?}"
                );
            }
        }

        let cases = [
            pulsar::Error::Authentication(AuthenticationError::Custom("bad credentials".into())),
            pulsar::Error::Connection(ConnectionError::Authentication(AuthenticationError::Custom("bad credentials".into()))),
            pulsar::Error::Connection(ConnectionError::PulsarError(None, Some("unknown server error".into()))),
            pulsar::Error::Connection(ConnectionError::Encoding("cannot encode".into())),
            pulsar::Error::Connection(ConnectionError::Decoding("cannot decode".into())),
            pulsar::Error::Connection(ConnectionError::Unexpected("unexpected command".into())),
            pulsar::Error::Connection(ConnectionError::UnexpectedResponse("bad response".into())),
            pulsar::Error::ServiceDiscovery(ServiceDiscoveryError::NotFound),
            pulsar::Error::ServiceDiscovery(ServiceDiscoveryError::Query(None, Some("lookup failed".into()))),
            pulsar::Error::ServiceDiscovery(ServiceDiscoveryError::Dummy),
            pulsar::Error::Consumer(ConsumerError::MissingPayload("missing".into())),
            pulsar::Error::Consumer(ConsumerError::Io(std::io::Error::other("decompression failed"))),
            pulsar::Error::Consumer(ConsumerError::BuildError),
            pulsar::Error::Producer(ProducerError::Io(std::io::Error::other("payload compression failed"))),
            pulsar::Error::Producer(ProducerError::Custom("not a batching producer".into())),
            pulsar::Error::Producer(ProducerError::PartialSend(Vec::new())),
            pulsar::Error::Producer(ProducerError::Batch(Arc::new(pulsar::Error::Connection(ConnectionError::PulsarError(
                Some(ServerError::AuthorizationError),
                None,
            ))))),
            pulsar::Error::Producer(ProducerError::PartialSend(vec![
                Err::<SendFuture, _>(pulsar::Error::Connection(ConnectionError::Encoding("cannot encode".into()))),
                Err::<SendFuture, _>(pulsar::Error::Connection(ConnectionError::Disconnected)),
            ])),
        ];
        for err in cases {
            let classified = classify_pulsar_delivery_error(&err, "Failed to send Pulsar message");
            assert!(
                matches!(
                    &classified,
                    TargetError::Request(detail) if detail.contains("Failed to send Pulsar message")
                ),
                "{err:?} must stay a permanent request error, got {classified:?}"
            );
        }
    }

    #[test]
    fn adapter_client_refresh_tracks_generation_and_keeps_pre_publish_client() {
        assert!(adapter_client_needs_refresh(false, TargetTlsGeneration(0), TargetTlsGeneration(1)));
        assert!(adapter_client_needs_refresh(true, TargetTlsGeneration(1), TargetTlsGeneration(2)));
        assert!(!adapter_client_needs_refresh(true, TargetTlsGeneration(2), TargetTlsGeneration(2)));
        assert!(
            !adapter_client_needs_refresh(true, TargetTlsGeneration(2), TargetTlsGeneration(1)),
            "a client installed before publication must not be replaced by older published material"
        );
    }

    #[test]
    fn cached_client_rotation_rejects_older_generation_and_keeps_epoch_monotonic() {
        let mut cache = CachedPulsarClient::<()>::default();
        cache.replace((), TargetTlsGeneration(2));
        let epoch = cache.epoch;
        assert_eq!(cache.tls_generation, TargetTlsGeneration(2));

        assert!(!cache.install_rotated((), TargetTlsGeneration(1)));
        assert_eq!(cache.epoch, epoch, "a stale generation must not bump the epoch");
        assert_eq!(cache.tls_generation, TargetTlsGeneration(2));

        assert!(cache.install_rotated((), TargetTlsGeneration(3)));
        assert_eq!(cache.tls_generation, TargetTlsGeneration(3));
        assert_eq!(cache.epoch, epoch + 1);

        cache.clear();
        assert!(cache.client.is_none());
        assert_eq!(cache.tls_generation, TargetTlsGeneration(0));
        assert_eq!(cache.epoch, epoch + 2);
    }

    #[test]
    fn clone_box_shares_client_tls_producer_and_refresh_handles() {
        let target = PulsarTarget::<String>::new("pulsar:clone-test".to_string(), base_args()).expect("target should build");
        let client_before = Arc::strong_count(&target.client);
        let tls_before = Arc::strong_count(&target.tls_state);
        let producer_before = Arc::strong_count(&target.producer);
        let refresh_before = Arc::strong_count(&target.inline_tls_refresh_lock);

        let clone = target.clone_box();

        assert_eq!(Arc::strong_count(&target.client), client_before + 1, "client cache must be shared");
        assert_eq!(Arc::strong_count(&target.tls_state), tls_before + 1, "TLS state must be shared");
        assert_eq!(Arc::strong_count(&target.producer), producer_before + 1, "producer slot must be shared");
        assert_eq!(
            Arc::strong_count(&target.inline_tls_refresh_lock),
            refresh_before + 1,
            "inline refresh lock must be shared"
        );
        drop(clone);
        assert_eq!(Arc::strong_count(&target.client), client_before);
    }

    #[tokio::test]
    async fn concurrent_rotation_fences_producer_builds_from_the_old_epoch() {
        let target =
            Arc::new(PulsarTarget::<String>::new("pulsar:epoch-test".to_string(), base_args()).expect("target should build"));
        let build_epoch = target.client.lock().epoch;
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let rotating = Arc::clone(&target);
        let rotation_barrier = Arc::clone(&barrier);
        let rotation = tokio::spawn(async move {
            rotation_barrier.wait().await;
            rotating.clear_failed_delivery_state().await;
        });
        barrier.wait().await;
        rotation.await.expect("rotation task joins");

        assert!(
            !target.client_epoch_is_current(build_epoch),
            "rotation while a producer build is in flight must fence the stale install"
        );
        let next_epoch = target.client.lock().epoch;
        assert_ne!(next_epoch, build_epoch);
        assert!(target.client_epoch_is_current(next_epoch));
    }

    async fn prime_inline_tls_state(target: &PulsarTarget<String>) {
        let fingerprint = build_target_tls_fingerprint(&target.args.tls_ca, "", "")
            .await
            .expect("fingerprint builds");
        target.tls_state.lock().refresh(fingerprint);
    }

    #[tokio::test]
    async fn send_body_treats_producer_cleared_after_init_as_retryable() {
        let target = PulsarTarget::<String>::new("pulsar:send-race".to_string(), base_args()).expect("target should build");
        prime_inline_tls_state(&target).await;
        // init_producer observes a cached producer, then rotation clears the slot
        // before send re-locks it.
        target.producer_cached_for_test.store(true, Ordering::SeqCst);

        let err = tokio::time::timeout(Duration::from_secs(2), target.send_body(vec![1, 2, 3]))
            .await
            .expect("send_body returns promptly")
            .expect_err("missing producer must fail");

        assert!(
            matches!(err, TargetError::NotConnected),
            "a producer cleared between init and send must be retryable, got {err:?}"
        );
    }

    #[tokio::test]
    async fn is_active_treats_producer_cleared_after_init_as_retryable() {
        let target = PulsarTarget::<String>::new("pulsar:active-race".to_string(), base_args()).expect("target should build");
        prime_inline_tls_state(&target).await;
        target.producer_cached_for_test.store(true, Ordering::SeqCst);

        let err = tokio::time::timeout(Duration::from_secs(2), target.is_active())
            .await
            .expect("is_active returns promptly")
            .expect_err("missing producer must fail");

        assert!(
            matches!(err, TargetError::NotConnected),
            "a producer cleared between init and is_active must be retryable, got {err:?}"
        );
    }

    fn tls_args_with_ca(ca_path: &Path) -> PulsarArgs {
        PulsarArgs {
            broker: "pulsar+ssl://127.0.0.1:1".to_string(),
            tls_ca: ca_path.to_string_lossy().into_owned(),
            ..base_args()
        }
    }

    #[tokio::test]
    async fn cached_producer_is_cleared_before_inline_ca_rotation_rebuild() {
        let dir = tempfile::tempdir().expect("temp dir");
        let ca_path = dir.path().join("ca.pem");
        std::fs::write(&ca_path, b"original-ca").expect("write original CA");
        let target =
            PulsarTarget::<String>::new("pulsar:tls-test".to_string(), tls_args_with_ca(&ca_path)).expect("target should build");
        let original_fingerprint = build_target_tls_fingerprint(&target.args.tls_ca, "", "")
            .await
            .expect("fingerprint builds");
        target.tls_state.lock().refresh(original_fingerprint);
        target.producer_cached_for_test.store(true, Ordering::SeqCst);
        let epoch_before = target.client.lock().epoch;

        // Replace the CA with bytes that parse as a changed fingerprint but fail connect_pulsar
        // before any network I/O, so the test exercises the rotation path without a broker.
        std::fs::write(&ca_path, b"rotated-invalid-ca").expect("write rotated CA");
        let rotated_fingerprint = build_target_tls_fingerprint(&target.args.tls_ca, "", "")
            .await
            .expect("rotated fingerprint builds");
        let result = tokio::time::timeout(Duration::from_secs(2), target.init_producer())
            .await
            .expect("init_producer fails promptly on the invalid rotated CA");

        assert!(result.is_err(), "the cached producer was cleared and the reconnect attempted");
        assert!(
            !target.producer_cached_for_test.load(Ordering::SeqCst),
            "the already-cached producer is cleared when the inline CA rotates"
        );
        assert_eq!(
            target.client.lock().epoch,
            epoch_before + 1,
            "the inline rotation clears the client connection in the same critical section"
        );
        assert!(
            !target.tls_state.lock().needs_update(&rotated_fingerprint),
            "the rotation advances the fingerprint only after the producer was cleared"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn inline_tls_rotation_keeps_fingerprint_stale_when_producer_clear_times_out() {
        let dir = tempfile::tempdir().expect("temp dir");
        let ca_path = dir.path().join("ca.pem");
        std::fs::write(&ca_path, b"original-ca").expect("write original CA");
        let target = Arc::new(
            PulsarTarget::<String>::new("pulsar:tls-timeout-test".to_string(), tls_args_with_ca(&ca_path))
                .expect("target should build"),
        );
        let original_fingerprint = build_target_tls_fingerprint(&target.args.tls_ca, "", "")
            .await
            .expect("fingerprint builds");
        target.tls_state.lock().refresh(original_fingerprint);
        target.producer_cached_for_test.store(true, Ordering::SeqCst);
        std::fs::write(&ca_path, b"rotated-ca").expect("write rotated CA");
        let rotated_fingerprint = build_target_tls_fingerprint(&target.args.tls_ca, "", "")
            .await
            .expect("rotated fingerprint builds");

        let epoch_before = target.client.lock().epoch;
        let generation_before = target.client.lock().tls_generation;
        let producer_guard = target.producer.lock().await;
        let refresh_target = Arc::clone(&target);
        let refresh = tokio::spawn(async move { refresh_target.refresh_inline_tls().await });
        refresh
            .await
            .expect("refresh task joins")
            .expect("refresh returns after the cleanup timeout");
        assert!(
            target.tls_state.lock().needs_update(&rotated_fingerprint),
            "a timed-out producer clear must not mark the rotated CA as applied"
        );
        assert!(
            target.producer_cached_for_test.load(Ordering::SeqCst),
            "the cached producer is still pending"
        );
        assert_eq!(
            target.client.lock().epoch,
            epoch_before,
            "a timed-out producer clear must not invalidate the client cache"
        );
        assert_eq!(
            target.client.lock().tls_generation,
            generation_before,
            "a timed-out producer clear must not reset the cached TLS generation"
        );
        drop(producer_guard);

        target.refresh_inline_tls().await.expect("the retry clears the producer");
        assert!(
            !target.producer_cached_for_test.load(Ordering::SeqCst),
            "the retry clears the cached producer"
        );
        assert_eq!(
            target.client.lock().epoch,
            epoch_before + 1,
            "the retry clears the client connection atomically with the producer"
        );
        assert!(
            !target.tls_state.lock().needs_update(&rotated_fingerprint),
            "the fingerprint advances only after the producer is cleared"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn failed_delivery_cleanup_is_bounded_when_the_producer_lock_is_busy() {
        let target = Arc::new(PulsarTarget::<String>::new("pulsar:test".to_string(), base_args()).expect("target should build"));
        target.connected.store(true, Ordering::SeqCst);
        let epoch_before = target.client.lock().epoch;
        let producer_guard = target.producer.lock().await;
        let cleanup = {
            let target = Arc::clone(&target);
            tokio::spawn(async move { target.clear_failed_delivery_state().await })
        };

        cleanup.await.expect("cleanup task should not panic");

        assert!(!target.connected.load(Ordering::SeqCst));
        assert_eq!(
            target.client.lock().epoch,
            epoch_before,
            "a timed-out producer clear must not clear or bump the client cache"
        );
        drop(producer_guard);

        target.clear_failed_delivery_state().await;
        assert_eq!(
            target.client.lock().epoch,
            epoch_before + 1,
            "cleanup clears the client cache only after acquiring the producer guard"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn producer_clear_holds_producer_guard_while_mutating_client_cache() {
        let target = Arc::new(
            PulsarTarget::<String>::new("pulsar:atomic-clear-test".to_string(), base_args()).expect("target should build"),
        );
        let epoch_before = target.client.lock().epoch;
        let guard_held = Arc::new(AtomicBool::new(false));
        let probe = Arc::clone(&guard_held);
        let cleared = target
            .clear_cached_producer_with(move |target| {
                probe.store(target.producer.try_lock().is_err(), Ordering::SeqCst);
                target.client.lock().bump_epoch();
            })
            .await;

        assert!(cleared, "the unlocked producer slot clears");
        assert!(
            guard_held.load(Ordering::SeqCst),
            "the producer guard must stay held while the client epoch advances"
        );
        assert_eq!(
            target.client.lock().epoch,
            epoch_before + 1,
            "the client cache advances exactly once inside the producer critical section"
        );
    }

    struct FakePulsarMaterialSource {
        args: PulsarArgs,
        label: String,
    }

    #[async_trait]
    impl ReloadableTargetTls for FakePulsarMaterialSource {
        type Material = Pulsar<TokioExecutor>;

        fn tls_input_set(&self) -> TargetTlsInputSet {
            TargetTlsInputSet {
                ca_path: String::new(),
                client_cert_path: String::new(),
                client_key_path: String::new(),
                target_label: self.label.clone(),
            }
        }

        async fn build_tls_material(&self) -> Result<Self::Material, TargetError> {
            connect_pulsar(&self.args).await
        }

        async fn apply_tls_material(
            &self,
            _generation: TargetTlsGeneration,
            _material: Arc<Self::Material>,
            _mode: ReloadApplyMode,
        ) -> Result<(), TargetError> {
            Ok(())
        }
    }

    /// Minimal Pulsar handshake responder: reads the CONNECT frame and replies
    /// with a CONNECTED command so `connect_pulsar` yields a real client without
    /// an external broker.
    async fn spawn_fake_pulsar_broker() -> (String, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind fake broker");
        let addr = listener.local_addr().expect("fake broker address");
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let Ok(total_size) = stream.read_u32().await else {
                        return;
                    };
                    let mut request = vec![0u8; total_size as usize];
                    if stream.read_exact(&mut request).await.is_err() {
                        return;
                    }
                    // BaseCommand { r#type: Connected(3), connected: CommandConnected {
                    // server_version: "test", protocol_version: 12 } }.
                    const CONNECTED: [u8; 12] = [0x08, 0x03, 0x1a, 0x08, 0x0a, 0x04, b't', b'e', b's', b't', 0x10, 0x0c];
                    let mut response = Vec::with_capacity(8 + CONNECTED.len());
                    response.extend_from_slice(&((CONNECTED.len() as u32) + 4).to_be_bytes());
                    response.extend_from_slice(&(CONNECTED.len() as u32).to_be_bytes());
                    response.extend_from_slice(&CONNECTED);
                    if stream.write_all(&response).await.is_err() {
                        return;
                    }
                    let mut sink = [0u8; 1024];
                    while matches!(stream.read(&mut sink).await, Ok(n) if n > 0) {}
                });
            }
        });
        (format!("pulsar://{addr}"), handle)
    }

    #[tokio::test]
    async fn adapter_client_refresh_is_producer_ordered_and_clears_retired_producer() {
        use crate::runtime::tls::{TargetTlsPublishedState, config::TlsReloadOptions};

        let (broker, broker_handle) = spawn_fake_pulsar_broker().await;
        let args = PulsarArgs {
            broker: broker.clone(),
            ..base_args()
        };
        let coordinator = crate::runtime::tls::TargetTlsReloadCoordinator::new();
        let source = Arc::new(FakePulsarMaterialSource {
            args: args.clone(),
            label: "pulsar:adapter-refresh-test".to_string(),
        });
        let adapter = TlsReloadAdapter::try_register(source, TlsReloadOptions::default(), &coordinator)
            .await
            .expect("fake Pulsar handshake registers a TLS adapter");

        let target = Arc::new(
            PulsarTarget::<String>::new("pulsar:adapter-refresh".to_string(), args.clone())
                .expect("target should build")
                .with_test_adapter(adapter.clone()),
        );
        let (_, epoch_gen1) = target
            .get_or_connect_client()
            .await
            .expect("initial adapter client is cached");
        assert_eq!(target.client.lock().tls_generation, TargetTlsGeneration(1));
        target.producer_cached_for_test.store(true, Ordering::SeqCst);

        let next_material = connect_pulsar(&args).await.expect("second client connects");
        let published = adapter.runtime_state().current.load_full();
        adapter.runtime_state().current.store(Arc::new(TargetTlsPublishedState {
            generation: TargetTlsGeneration(2),
            fingerprint: published.fingerprint.clone(),
            material: Arc::new(next_material),
            loaded_at_unix_ms: published.loaded_at_unix_ms,
        }));

        let producer_guard = target.producer.lock().await;
        let refresh = {
            let target = Arc::clone(&target);
            tokio::spawn(async move { target.get_or_connect_client().await })
        };
        let mut refresh = refresh;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut refresh).await.is_err(),
            "adapter refresh must wait for the producer lock before advancing the client cache"
        );
        {
            let cache = target.client.lock();
            assert_eq!(
                cache.tls_generation,
                TargetTlsGeneration(1),
                "cache must stay on the producer's generation while the producer lock is held"
            );
            assert!(target.producer_cached_for_test.load(Ordering::SeqCst));
        }

        drop(producer_guard);
        let (_, epoch_gen2) = refresh.await.expect("refresh task joins").expect("refresh succeeds");
        assert!(epoch_gen2 > epoch_gen1, "replacing the client advances the epoch");
        assert_eq!(target.client.lock().tls_generation, TargetTlsGeneration(2));
        assert!(
            !target.producer_cached_for_test.load(Ordering::SeqCst),
            "the producer bound to the retired client must be cleared with the client replacement"
        );

        coordinator.shutdown().await;
        broker_handle.abort();
    }

    #[test]
    fn debug_redacts_pulsar_secret_fields() {
        let args = PulsarArgs {
            auth_token: "pulsar-token".to_string(),
            password: "pulsar-password".to_string(),
            ..base_args()
        };

        let rendered = format!("{args:?}");

        assert!(!rendered.contains("pulsar-token"));
        assert!(!rendered.contains("pulsar-password"));
        assert!(rendered.contains(REDACTED_SECRET));
        assert!(rendered.contains("persistent://public/default/rustfs-events"));
    }

    #[test]
    fn validate_pulsar_rejects_mixed_auth_methods() {
        let args = PulsarArgs {
            auth_token: "token".to_string(),
            username: "user".to_string(),
            password: "pass".to_string(),
            ..base_args()
        };
        assert!(args.validate().is_err());
    }

    #[test]
    fn validate_pulsar_rejects_relative_queue_dir() {
        let args = PulsarArgs {
            queue_dir: "relative/path".to_string(),
            ..base_args()
        };
        assert!(args.validate().is_err());
    }

    #[test]
    fn validate_pulsar_accepts_inert_tls_toggles_on_plaintext_broker() {
        // `tls_allow_insecure` / `tls_hostname_verification` are no-ops on a
        // `pulsar://` broker, so a target persisted with these non-default
        // values must still validate — otherwise it stays offline after a
        // restart (issue #4796).
        let args = PulsarArgs {
            tls_allow_insecure: true,
            tls_hostname_verification: false,
            ..base_args()
        };
        args.validate().expect("inert TLS toggles must not fail a plaintext broker");
    }

    #[test]
    fn validate_pulsar_rejects_tls_ca_on_plaintext_broker() {
        let args = PulsarArgs {
            tls_ca: std::env::temp_dir().join("ca.pem").to_string_lossy().into_owned(),
            ..base_args()
        };
        let err = args.validate().expect_err("a CA bundle should require pulsar+ssl");
        assert!(err.to_string().contains("only allowed with pulsar+ssl"));
    }

    #[test]
    fn pulsar_producer_name_keeps_target_context_and_unique_suffix() {
        let id = TargetID::new("test2".to_string(), ChannelTargetType::Pulsar.as_str().to_string());
        let nonce = Uuid::from_u128(0x12345678_90ab_cdef_1234_567890abcdef);

        let name = pulsar_producer_name(&id, TargetType::NotifyEvent, nonce);

        assert_eq!(name, "rustfs-notify-pulsar-test2-12345678-90ab-cdef-1234-567890abcdef");
    }

    #[test]
    fn pulsar_producer_name_includes_target_type() {
        let id = TargetID::new("audit-target".to_string(), ChannelTargetType::Pulsar.as_str().to_string());
        let nonce = Uuid::from_u128(0x12345678_90ab_cdef_1234_567890abcdef);

        let name = pulsar_producer_name(&id, TargetType::AuditLog, nonce);

        assert_eq!(name, "rustfs-audit-pulsar-audit-target-12345678-90ab-cdef-1234-567890abcdef");
    }

    #[test]
    fn pulsar_producer_name_sanitizes_target_id() {
        let raw_target_id = "tenant:alpha/beta";
        let id = TargetID::new(raw_target_id.to_string(), ChannelTargetType::Pulsar.as_str().to_string());
        let nonce = Uuid::from_u128(0x12345678_90ab_cdef_1234_567890abcdef);

        let name = pulsar_producer_name(&id, TargetType::NotifyEvent, nonce);

        assert!(!name.contains(':'));
        assert!(!name.contains('/'));
        assert_eq!(
            name,
            format!(
                "rustfs-notify-pulsar-{}-12345678-90ab-cdef-1234-567890abcdef",
                sanitize_queue_dir_component(raw_target_id)
            )
        );
    }

    #[test]
    fn pulsar_producer_name_changes_for_each_producer_generation() {
        let id = TargetID::new("test".to_string(), ChannelTargetType::Pulsar.as_str().to_string());
        let first = Uuid::from_u128(0x12345678_90ab_cdef_1234_567890abcdef);
        let second = Uuid::from_u128(0xfedcba09_8765_4321_fedc_ba0987654321);

        assert_ne!(
            pulsar_producer_name(&id, TargetType::NotifyEvent, first),
            pulsar_producer_name(&id, TargetType::NotifyEvent, second)
        );
    }

    #[test]
    fn init_producer_uses_generated_unique_producer_name_contract() {
        fn without_ascii_whitespace(value: &str) -> String {
            let mut compacted = String::with_capacity(value.len());
            compacted.extend(value.bytes().filter(|byte| !byte.is_ascii_whitespace()).map(char::from));
            compacted
        }

        let source = without_ascii_whitespace(include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/target/pulsar.rs")));
        let expected_name_call = [
            ".with_name(",
            "pulsar_producer_name(&self.id, self.args.target_type, Uuid::new_v4())",
            ")",
        ]
        .concat();
        let forbidden_target_id_call = [".with_name(", "self.id.id.clone()", ")"].concat();

        assert!(source.contains(&without_ascii_whitespace(&expected_name_call)));
        assert!(!source.contains(&without_ascii_whitespace(&forbidden_target_id_call)));
    }
}
