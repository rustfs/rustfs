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

use super::metadata::{
    BUCKET_ACCELERATE_CONFIG, BUCKET_CORS_CONFIG, BUCKET_LIFECYCLE_CONFIG, BUCKET_LOGGING_CONFIG, BUCKET_NOTIFICATION_CONFIG,
    BUCKET_REQUEST_PAYMENT_CONFIG, BUCKET_TAGGING_CONFIG, BUCKET_TARGETS_FILE, BUCKET_WEBSITE_CONFIG, BucketMetadata,
    ConfigState, load_bucket_incarnation, load_bucket_metadata, save_bucket_incarnation, unreadable_config_error,
};
use super::quota::BucketQuota;
use super::target::BucketTargets;
use crate::bucket::bucket_target_sys::BucketTargetSys;
use crate::bucket::metadata::{load_bucket_metadata_parse, load_bucket_metadata_parse_with_presence};
use crate::bucket::utils::is_meta_bucketname;
use crate::diagnostics::object_lock::ObjectLockAttempt;
use crate::disk::RUSTFS_META_BUCKET;
use crate::error::{Error, Result, is_err_bucket_not_found, is_err_strict_volume_not_found};
use crate::object_api::ObjectOptions;
use crate::runtime::sources as runtime_sources;
use crate::storage_api_contracts::heal::HealOperations as _;
use crate::storage_api_contracts::namespace::NamespaceLocking as _;
use crate::store::{ECStore, await_bucket_namespace_operation};
use futures::future::{BoxFuture, join_all};
use futures::{FutureExt as _, StreamExt, stream::FuturesUnordered};
use rustfs_gateway_types::cors_tagging::{
    PersistedCorsConfiguration as CORSConfiguration, PersistedTag as Tag, PersistedTagging as Tagging,
};
use rustfs_gateway_types::persistence::{
    PersistedAccelerateConfiguration as AccelerateConfiguration,
    PersistedBucketEncryptionConfiguration as ServerSideEncryptionConfiguration,
    PersistedBucketLoggingStatus as BucketLoggingStatus, PersistedLifecycleConfiguration,
    PersistedNotificationConfiguration as NotificationConfiguration, PersistedObjectLockConfiguration as ObjectLockConfiguration,
    PersistedPublicAccessBlockConfiguration as PublicAccessBlockConfiguration, PersistedReplicationConfiguration,
    PersistedRequestPaymentConfiguration as RequestPaymentConfiguration,
    PersistedVersioningConfiguration as VersioningConfiguration, PersistedWebsiteConfiguration as WebsiteConfiguration,
};
use rustfs_heal_contracts::heal_channel::HealOpts;
use rustfs_policy::policy::BucketPolicy;
use std::collections::HashSet;
use std::time::Duration;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex as StdMutex, Weak},
};
use time::OffsetDateTime;
use tokio::sync::{Mutex, RwLock};
use tokio::time::{Instant, sleep};
use tokio_util::sync::CancellationToken;
use tracing::{error, warn};
use uuid::Uuid;

mod hourly_lifecycle;
mod metadata_import;
pub use metadata_import::ImportedMetadata;
mod quota_migration;

pub(crate) use hourly_lifecycle::{HOURLY_LIFECYCLE_CONFIG_PREFIX, get_hourly_lifecycle_config_in};
pub use hourly_lifecycle::{
    MAX_HOURLY_LIFECYCLE_CONFIG_BYTES, get_hourly_lifecycle_config, read_hourly_lifecycle_config, replace_hourly_lifecycle_config,
};

/// Opaque bucket configuration notifications for application-owned services.
/// `None` withdraws a configuration; consumers validate nonempty bytes.
pub type BucketConfigPublishHook = Box<BucketConfigHookFn>;

/// Callback signature shared by every bucket config subscriber: bucket, config
/// entry name, and the stored bytes with their timestamp and bucket incarnation.
pub type BucketConfigHookFn = dyn Fn(&str, &str, Option<(&[u8], OffsetDateTime, Uuid)>) + Send + Sync;

struct BucketConfigSubscriber {
    name: &'static str,
    config_file: &'static str,
    hook: Arc<BucketConfigHookFn>,
}

/// Application-owned services that observe bucket configuration entries.
static BUCKET_CONFIG_SUBSCRIBERS: std::sync::RwLock<Vec<BucketConfigSubscriber>> = std::sync::RwLock::new(Vec::new());

/// Subscribes `hook` to the application-owned bucket configuration entry
/// `config_file`. The hook runs on every path that installs bucket metadata
/// into the cache (set, initial load, peer reload, refresh loop, lazy load) and
/// with `None` when the entry or the bucket leaves the cache. Returns `false`
/// when a subscriber with the same `name` is already registered.
pub fn register_bucket_config_subscriber(name: &'static str, config_file: &'static str, hook: BucketConfigPublishHook) -> bool {
    let mut subscribers = BUCKET_CONFIG_SUBSCRIBERS
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if subscribers.iter().any(|subscriber| subscriber.name == name) {
        return false;
    }
    subscribers.push(BucketConfigSubscriber {
        name,
        config_file,
        hook: Arc::from(hook),
    });
    true
}

fn publish_bucket_config(bucket: &str, config_file: &str, stored: Option<(&[u8], OffsetDateTime, Uuid)>) {
    // Hooks run outside the lock so a subscriber cannot block registration or other publishers.
    let hooks: Vec<_> = BUCKET_CONFIG_SUBSCRIBERS
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .filter(|subscriber| subscriber.config_file == config_file)
        .map(|subscriber| Arc::clone(&subscriber.hook))
        .collect();
    for hook in hooks {
        hook(bucket, config_file, stored);
    }
}

const BUCKET_METADATA_REFRESH_INTERVAL: Duration = Duration::from_secs(15 * 60);
const BUCKET_METADATA_REFRESH_WIDE_CLUSTER_MIN_DRIVES: usize = 256;
const BUCKET_METADATA_REFRESH_WIDE_CLUSTER_MAX_JITTER_SECS: u64 = 180;
const BUCKET_METADATA_REFRESH_MAX_CONCURRENT_BUCKETS: usize = 32;

fn bucket_metadata_refresh_wait_duration(total_drives: usize, jitter_seed: u64) -> Duration {
    if total_drives >= BUCKET_METADATA_REFRESH_WIDE_CLUSTER_MIN_DRIVES {
        let jitter = jitter_seed % (BUCKET_METADATA_REFRESH_WIDE_CLUSTER_MAX_JITTER_SECS + 1);
        BUCKET_METADATA_REFRESH_INTERVAL + Duration::from_secs(jitter)
    } else {
        BUCKET_METADATA_REFRESH_INTERVAL
    }
}
const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_BUCKET_METADATA: &str = "bucket_metadata";
const EVENT_BUCKET_METADATA_LOAD_FAILED: &str = "bucket_metadata_load_failed";

fn log_bucket_metadata_load_failure(bucket: &str, err: &Error) {
    if crate::cluster::rpc::peer_s3_client::is_transient_startup_heal_bucket_storage_err(err) {
        warn!(
            event = EVENT_BUCKET_METADATA_LOAD_FAILED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_BUCKET_METADATA,
            result = "retry_pending",
            bucket = %bucket,
            error_code = ?err.code(),
            "Unable to load bucket metadata while peer initializes; retry scheduled"
        );
    } else {
        error!(
            event = EVENT_BUCKET_METADATA_LOAD_FAILED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_BUCKET_METADATA,
            result = "retry_pending",
            bucket = %bucket,
            error_code = ?err.code(),
            "Unable to load bucket metadata; retry scheduled"
        );
    }
}

#[cfg(any(test, feature = "test-util"))]
struct ConfigWriteLockProbeState {
    bucket: String,
    arrived: tokio::sync::Notify,
}

#[cfg(any(test, feature = "test-util"))]
static CONFIG_WRITE_LOCK_PROBES: std::sync::OnceLock<StdMutex<Vec<Arc<ConfigWriteLockProbeState>>>> = std::sync::OnceLock::new();

#[cfg(any(test, feature = "test-util"))]
#[allow(dead_code, reason = "installed by tests behind `--features test-util` (backlog#1823)")]
pub struct ConfigWriteLockProbe {
    state: Arc<ConfigWriteLockProbeState>,
}

#[cfg(any(test, feature = "test-util"))]
impl ConfigWriteLockProbe {
    #[allow(dead_code, reason = "installed by tests behind `--features test-util` (backlog#1823)")]
    pub fn install(bucket: &str) -> Self {
        let state = Arc::new(ConfigWriteLockProbeState {
            bucket: bucket.to_string(),
            arrived: tokio::sync::Notify::new(),
        });
        let mut probes = CONFIG_WRITE_LOCK_PROBES
            .get_or_init(|| StdMutex::new(Vec::new()))
            .lock()
            .expect("config write lock probe mutex should not poison");
        assert!(
            !probes.iter().any(|current| current.bucket == state.bucket),
            "config write lock probe must be unique for a bucket"
        );
        probes.push(Arc::clone(&state));
        drop(probes);
        Self { state }
    }

    #[allow(dead_code, reason = "installed by tests behind `--features test-util` (backlog#1823)")]
    pub async fn wait_until_attempted(&self) {
        tokio::time::timeout(Duration::from_secs(30), self.state.arrived.notified())
            .await
            .expect("bucket config update should attempt the transaction lock");
    }
}

#[cfg(any(test, feature = "test-util"))]
impl Drop for ConfigWriteLockProbe {
    fn drop(&mut self) {
        let mut probes = CONFIG_WRITE_LOCK_PROBES
            .get_or_init(|| StdMutex::new(Vec::new()))
            .lock()
            .expect("config write lock probe mutex should not poison");
        probes.retain(|state| !Arc::ptr_eq(state, &self.state));
    }
}

#[cfg(any(test, feature = "test-util"))]
fn notify_config_write_lock_attempt(bucket: &str) {
    let probe = CONFIG_WRITE_LOCK_PROBES
        .get_or_init(|| StdMutex::new(Vec::new()))
        .lock()
        .expect("config write lock probe mutex should not poison")
        .iter()
        .find(|probe| probe.bucket == bucket)
        .cloned();
    if let Some(probe) = probe {
        probe.arrived.notify_one();
    }
}

#[derive(Clone, Copy)]
enum MetadataLoadMode {
    Initial,
    Refresh,
}

#[derive(Debug, Clone)]
pub enum ObjectLockConfigState {
    Configured {
        config: ObjectLockConfiguration,
        updated_at: OffsetDateTime,
    },
    ConfirmedAbsent,
    Fabricated,
}

// Only namespace probes can name the requested bucket. Internal metadata
// storage errors must not be mistaken for absence of that bucket.
fn bucket_namespace_error(bucket: &str, error: Error) -> Error {
    match error {
        Error::VolumeNotFound => Error::BucketNotFound(bucket.to_owned()),
        error => error,
    }
}

enum BucketMetadataAuthority {
    Authoritative(Arc<BucketMetadata>),
    Fabricated,
    MissingBucket,
}

pub(crate) fn object_lock_config_state_from_authoritative_metadata(bm: &BucketMetadata) -> Result<ObjectLockConfigState> {
    if let Some(raw_len) = bm.xml_config_unreadable_len(super::metadata::OBJECT_LOCK_CONFIG) {
        return Err(unreadable_config_error(&bm.name, super::metadata::OBJECT_LOCK_CONFIG, raw_len));
    }

    if let Some(config) = bm.object_lock_config.clone() {
        validate_authoritative_object_lock_config(&config)?;
        return Ok(ObjectLockConfigState::Configured {
            config,
            updated_at: bm.object_lock_config_updated_at,
        });
    }

    if bm.lock_enabled {
        return Ok(ObjectLockConfigState::Configured {
            config: ObjectLockConfiguration {
                object_lock_enabled: Some("Enabled".to_owned()),
                rule: None,
            },
            updated_at: bm.object_lock_config_updated_at,
        });
    }

    Ok(ObjectLockConfigState::ConfirmedAbsent)
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CachedQuotaMetadataSnapshot {
    pub(crate) quota: Option<BucketQuota>,
    pub(crate) bucket_incarnation: Uuid,
    pub(crate) quota_revision: OffsetDateTime,
}

/// Convert the persisted serving-layer configuration into the storage-level
/// [`DefaultRetention`](crate::bucket::object_lock::types::DefaultRetention)
/// the WORM evaluation code consumes (rustfs/backlog#1842). A rule without a
/// usable GOVERNANCE/COMPLIANCE mode converts to `None`, exactly like the
/// evaluation code has always ignored such rules; days/years are passed
/// through untouched so an invalid period still fails closed at evaluation.
pub(crate) fn default_retention_from_object_lock_config(
    config: &ObjectLockConfiguration,
) -> Option<crate::bucket::object_lock::types::DefaultRetention> {
    let default_retention = config.rule.as_ref()?.default_retention.as_ref()?;
    let mode = crate::bucket::object_lock::types::RetentionMode::parse(default_retention.mode.as_ref()?.as_str())?;
    Some(crate::bucket::object_lock::types::DefaultRetention {
        mode,
        days: default_retention.days,
        years: default_retention.years,
    })
}

/// Test-only builder for a `Configured` Object Lock state carrying a default
/// retention, so storage-side tests do not have to name serving-layer DTOs.
#[cfg(test)]
pub(crate) fn configured_object_lock_state_for_tests(
    mode: crate::bucket::object_lock::types::RetentionMode,
    days: i32,
) -> ObjectLockConfigState {
    ObjectLockConfigState::Configured {
        config: ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: Some(rustfs_gateway_types::persistence::PersistedObjectLockRule {
                default_retention: Some(rustfs_gateway_types::persistence::PersistedDefaultRetention {
                    mode: Some(mode.as_str().to_owned()),
                    days: Some(days),
                    years: None,
                }),
            }),
        },
        updated_at: OffsetDateTime::now_utc(),
    }
}

fn validate_authoritative_object_lock_config(config: &ObjectLockConfiguration) -> Result<()> {
    if config.object_lock_enabled.as_deref() != Some("Enabled") {
        return Err(Error::other("persisted bucket Object Lock enabled state is invalid"));
    }

    let Some(rule) = config.rule.as_ref() else {
        return Ok(());
    };
    let Some(retention) = rule.default_retention.as_ref() else {
        return Err(Error::other("persisted bucket Object Lock rule has no default retention"));
    };
    if !retention
        .mode
        .as_ref()
        .is_some_and(|mode| matches!(mode.as_str(), "COMPLIANCE" | "GOVERNANCE"))
    {
        return Err(Error::other("persisted bucket Object Lock retention mode is invalid"));
    }
    match (retention.days, retention.years) {
        (Some(days), None) if (1..=36_500).contains(&days) => Ok(()),
        (None, Some(years)) if (1..=100).contains(&years) => Ok(()),
        _ => Err(Error::other("persisted bucket Object Lock retention period is invalid")),
    }
}

pub fn init_bucket_metadata_sys(api: Arc<ECStore>, buckets: Vec<String>) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        // The metadata system is inherently per-store, so it lives on the store's
        // own instance context (backlog#1052 S3). It resolves the store through a
        // weak handle so the context cache cannot keep the store and disks alive.
        let instance_ctx = api.ctx.clone();
        let is_dist_erasure = instance_ctx.is_dist_erasure().await;

        let mut sys = BucketMetadataSys::new(api);
        sys.init(buckets).await;
        let store_cell = sys.store_handle();

        let sys = Arc::new(RwLock::new(sys));

        instance_ctx.init_bucket_metadata_sys_with_store_cell(sys, store_cell);

        if is_dist_erasure {
            ensure_refresh_buckets_metadata_loop_started(&instance_ctx);
        }
    })
}

/// Start the distributed bucket-metadata refresh loop for `instance_ctx` if it
/// has not already been spawned. Used both at `DistErasure` boot and when a
/// single-node deployment transitions to `DistErasure` via live hot-reload.
pub(crate) fn ensure_refresh_buckets_metadata_loop_started(instance_ctx: &crate::runtime::instance::InstanceContext) {
    let Some(sys) = instance_ctx.bucket_metadata_sys() else {
        return;
    };
    if instance_ctx.claim_bucket_metadata_refresh_loop() {
        start_refresh_buckets_metadata_loop(sys);
    }
}

/// The current instance's bucket metadata system (legacy free-function
/// facade: resolves the published store's context, or the bootstrap one).
pub fn get_global_bucket_metadata_sys() -> Option<Arc<RwLock<BucketMetadataSys>>> {
    crate::runtime::global::current_ctx().bucket_metadata_sys()
}

pub(super) fn get_bucket_metadata_sys() -> Result<Arc<RwLock<BucketMetadataSys>>> {
    if let Some(sys) = get_global_bucket_metadata_sys() {
        Ok(sys)
    } else {
        Err(Error::other("bucket metadata sys not initialized for this instance"))
    }
}

pub fn set_bucket_metadata(bucket: String, bm: BucketMetadata) -> BoxFuture<'static, Result<()>> {
    Box::pin(async move {
        let sys = get_bucket_metadata_sys()?;
        let lock = sys.write().await;
        lock.set(bucket, Arc::new(bm)).await;
        Ok(())
    })
}

pub fn reload_bucket_metadata(api: Arc<ECStore>, bucket: &str) -> BoxFuture<'_, Result<()>> {
    Box::pin(async move {
        if is_meta_bucketname(bucket) {
            return Err(Error::other("errInvalidArgument"));
        }
        // On large clusters (>= 16 nodes), avoid an O(N^2) distributed lock + O(N*D)
        // all-set stat_volume storm when peers that have never cached `bucket` receive
        // a broadcast reload (e.g. CreateBucket): clear negative/validation caches so
        // the peer lazily loads authoritative metadata on its first request for `bucket`,
        // while reading the persisted metadata blob directly to sync local write-path
        // overrides (durability / ETag) without populating `metadata_map`.
        if api.endpoints().get_nodes().len() >= 16 {
            let sys = bucket_metadata_sys_of(&api.ctx)?;
            let sys = sys.read().await.clone();
            // A lazy load in flight may have read the metadata before this reload's change, so
            // wait for it: once it has published, the authoritative reload below replaces it.
            // Released before the uncached read, which a later load need not wait for.
            let load_guard = sys.lazy_load_lock(bucket).lock_owned().await;
            let is_cached = sys.metadata_map.read().await.contains_key(bucket);
            if !is_cached {
                let reload_epoch = sys.advance_override_publish_epoch(bucket);
                sys.revoke_pending_bucket_creation(bucket).await;
                sys.missing_buckets.invalidate(bucket).await;
                sys.fabricated_metadata.write().await.remove(bucket);
                api.ctx.bucket_validation_caches.invalidate(bucket);
                drop(load_guard);
                let (metadata, persisted) = load_bucket_metadata_parse_with_presence(Arc::clone(&api), bucket, false).await?;
                #[cfg(test)]
                sys.maybe_pause_uncached_reload_before_publish(bucket, reload_epoch).await;
                let publish_lock = sys.metadata_publish_lock(bucket);
                let _publish_guard = publish_lock.lock().await;
                if sys.override_publish_epoch(bucket) != Some(reload_epoch) {
                    // A newer reload, cached publish, or bucket removal superseded this read.
                    return Ok(());
                }
                if !sys.metadata_map.read().await.contains_key(bucket) {
                    if persisted {
                        sync_bucket_overrides(bucket, &metadata);
                    } else {
                        clear_bucket_overrides(bucket);
                    }
                    return Ok(());
                }
            }
        }
        let namespace_lock = api.new_ns_lock(bucket, bucket).await?;
        let namespace_guard = namespace_lock
            .get_read_lock(crate::set_disk::get_lock_acquire_timeout())
            .await?;
        let sys = bucket_metadata_sys_of(&api.ctx)?;
        let sys = sys.read().await.clone();
        sys.reload_from_store_under_namespace(bucket, &namespace_guard, false).await
    })
}

/// Drop a bucket's cached metadata from the in-memory map.
///
/// This is the counterpart to [`set_bucket_metadata`] and is invoked when a
/// bucket is deleted so peers stop serving stale cached configuration for it.
/// Returns `true` if an entry was present.
pub fn remove_bucket_metadata(bucket: &str) -> BoxFuture<'_, Result<bool>> {
    Box::pin(async move {
        let sys = get_bucket_metadata_sys()?;
        let lock = sys.read().await;
        Ok(lock.remove(bucket).await)
    })
}

/// Remove a peer's cached metadata only when the bucket is absent under the
/// namespace read fence. A delayed delete notification must not withdraw the
/// metadata of a same-name bucket that has already been recreated.
pub fn remove_bucket_metadata_if_absent(api: Arc<ECStore>, bucket: &str) -> BoxFuture<'_, Result<bool>> {
    Box::pin(async move {
        if is_meta_bucketname(bucket) {
            return Ok(false);
        }
        // Lock order: bucket namespace read -> metadata system read (released)
        // -> metadata publish, matching peer reloads.
        let namespace_lock = api.new_ns_lock(bucket, bucket).await?;
        let namespace_guard = namespace_lock
            .get_read_lock(crate::set_disk::get_lock_acquire_timeout())
            .await?;
        let sys = bucket_metadata_sys_of(&api.ctx)?;
        let sys = sys.read().await.clone();
        if sys
            .bucket_exists(bucket, &namespace_guard, "peer bucket metadata removal existence check")
            .await?
        {
            return Ok(false);
        }
        await_bucket_namespace_operation(Some(&namespace_guard), bucket, "peer bucket metadata removal", async {
            api.ctx.bucket_validation_caches.invalidate(bucket);
            Ok(sys.remove(bucket).await)
        })
        .await
    })
}

fn start_refresh_buckets_metadata_loop(sys: Arc<RwLock<BucketMetadataSys>>) {
    let Some(cancel_token) = runtime_sources::background_services_cancel_token() else {
        warn!("bucket metadata refresh loop skipped because background cancellation token is not initialized");
        return;
    };
    let sys = Arc::downgrade(&sys);

    tokio::spawn(async move {
        refresh_buckets_metadata_loop(sys, cancel_token).await;
    });
}

async fn refresh_buckets_metadata_loop(sys: Weak<RwLock<BucketMetadataSys>>, cancel_token: CancellationToken) {
    loop {
        let total_drives = if let Some(strong) = sys.upgrade() {
            strong
                .read()
                .await
                .object_store_if_live()
                .and_then(|store| store.active_topology_node_and_drive_counts().map(|(_, drives)| drives))
                .unwrap_or(0)
        } else {
            break;
        };
        let wait_interval = bucket_metadata_refresh_wait_duration(total_drives, rand::random::<u64>());
        if !wait_refresh_interval_or_cancel(&cancel_token, wait_interval).await {
            break;
        }
        let Some(sys) = sys.upgrade() else {
            break;
        };
        refresh_buckets_metadata_once(sys).await;
    }
}

async fn wait_refresh_interval_or_cancel(cancel_token: &CancellationToken, interval: Duration) -> bool {
    tokio::select! {
        _ = cancel_token.cancelled() => false,
        _ = sleep(interval) => true,
    }
}

async fn refresh_buckets_metadata_once(sys: Arc<RwLock<BucketMetadataSys>>) {
    let buckets = {
        let sys = sys.read().await;
        sys.bucket_names().await
    };
    if buckets.is_empty() {
        return;
    }

    let count = runtime_sources::endpoint_erasure_set_count()
        .map(|count| count * 10)
        .unwrap_or(10)
        .clamp(1, BUCKET_METADATA_REFRESH_MAX_CONCURRENT_BUCKETS);
    let mut failed_buckets = HashSet::new();

    for chunk in buckets.chunks(count) {
        BucketMetadataSys::concurrent_refresh_load(Arc::clone(&sys), chunk, &mut failed_buckets).await;
    }

    if !failed_buckets.is_empty() {
        warn!(
            failed_bucket_count = failed_buckets.len(),
            "bucket metadata refresh loop left buckets queued for retry"
        );
    }
}

async fn sync_bucket_target_sys(bucket: &str, bm: &BucketMetadata) {
    if bm.bucket_targets_unreadable() {
        // "The configuration cannot be read" is not "no targets configured".
        // Publishing an empty snapshot here is what silently stopped
        // replication (rustfs/backlog#2282): mark the bucket instead, so every
        // targets reader gets a typed error, and leave any snapshot from an
        // earlier readable load in place rather than withdrawing it.
        BucketTargetSys::get().mark_targets_unreadable(bucket).await;
        return;
    }

    BucketTargetSys::get()
        .update_all_targets(bucket, bm.bucket_target_config.as_ref())
        .await;
}

/// Publish the bucket's durability override (or its absence) to the disk
/// layer registry consulted by `effective_durability`.
///
/// Called from every path that installs a bucket's metadata into the cache
/// (initial load, config update, peer reload notification, refresh loop,
/// lazy load), so the override propagates with exactly the bucket-metadata
/// cache invalidation semantics and never through a channel of its own.
fn sync_bucket_durability(bucket: &str, bm: &BucketMetadata) {
    let mode = bm
        .durability_config()
        .and_then(|cfg| cfg.normalized_mode())
        .and_then(|mode| crate::disk::local::DurabilityMode::parse(&mode));
    crate::disk::local::bucket_durability::set(bucket, mode);
}

/// Drop a bucket's durability override when its metadata leaves the cache.
fn clear_bucket_durability(bucket: &str) {
    crate::disk::local::bucket_durability::set(bucket, None);
}

/// Publish the bucket's ETag algorithm to the registry the write path consults.
fn sync_bucket_etag(bucket: &str, bm: &BucketMetadata) {
    let xxh3 = bm.etag_config().is_some_and(|cfg| cfg.uses_xxh3());
    crate::bucket::etag::set_bucket_xxh3_etag(bucket, xxh3);
}

/// Publish every per-bucket override kept outside the metadata cache
/// (durability tier, ETag algorithm) on each install path.
fn sync_bucket_overrides(bucket: &str, bm: &BucketMetadata) {
    sync_bucket_durability(bucket, bm);
    sync_bucket_etag(bucket, bm);
}

/// Drop every per-bucket override when the bucket's metadata leaves the cache.
fn clear_bucket_overrides(bucket: &str) {
    clear_bucket_durability(bucket);
    crate::bucket::etag::set_bucket_xxh3_etag(bucket, false);
}

/// Publish application-owned bytes on every cache install path.
fn sync_application_configs(bucket: &str, bm: &BucketMetadata) {
    publish_bucket_config(
        bucket,
        super::metadata::BUCKET_ON_DEMAND_MIGRATION_CONFIG,
        bm.on_demand_migration_config()
            .map(|(bytes, stamp)| (bytes, stamp, bm.bucket_incarnation_id)),
    );
    publish_bucket_config(
        bucket,
        super::metadata::BUCKET_ENGINE_CONFIG,
        bm.engine_config()
            .map(|(bytes, stamp)| (bytes, stamp, bm.bucket_incarnation_id)),
    );
}

/// Withdraw every application-owned configuration when the bucket leaves the cache.
fn clear_application_configs(bucket: &str) {
    publish_bucket_config(bucket, super::metadata::BUCKET_ON_DEMAND_MIGRATION_CONFIG, None);
    publish_bucket_config(bucket, super::metadata::BUCKET_ENGINE_CONFIG, None);
}

pub async fn get(bucket: &str) -> Result<Arc<BucketMetadata>> {
    let sys = get_bucket_metadata_sys()?;
    let lock = sys.read().await;
    lock.get(bucket).await
}

// ---- Instance-scoped variants (backlog#1052 S7) ----
//
// A store's own bucket operations resolve the metadata system of *their*
// instance context so two servers in one process stay isolated; when the
// instance cell is not initialized yet (early startup) they fall back to the
// ambient default — the single-instance legacy behavior.

pub(crate) fn bucket_metadata_sys_of(ctx: &crate::runtime::instance::InstanceContext) -> Result<Arc<RwLock<BucketMetadataSys>>> {
    if let Some(sys) = ctx.bucket_metadata_sys() {
        return Ok(sys);
    }
    get_bucket_metadata_sys()
}

pub(crate) fn require_bucket_metadata_sys_in(
    ctx: &crate::runtime::instance::InstanceContext,
) -> Result<Arc<RwLock<BucketMetadataSys>>> {
    ctx.bucket_metadata_sys()
        .ok_or_else(|| Error::other("bucket metadata sys not initialized for this instance"))
}

pub(crate) async fn object_store_in(ctx: &crate::runtime::instance::InstanceContext) -> Result<Arc<ECStore>> {
    object_store_if_initialized_in(ctx)
        .await
        .ok_or_else(|| Error::other("bucket metadata sys not initialized for this instance"))
}

pub(crate) async fn object_store_if_initialized_in(ctx: &crate::runtime::instance::InstanceContext) -> Option<Arc<ECStore>> {
    let sys = ctx.bucket_metadata_sys().or_else(get_global_bucket_metadata_sys)?;
    sys.read().await.object_store_if_live()
}

pub(crate) async fn get_in(ctx: &crate::runtime::instance::InstanceContext, bucket: &str) -> Result<Arc<BucketMetadata>> {
    let sys = bucket_metadata_sys_of(ctx)?;
    let lock = sys.read().await;
    lock.get(bucket).await
}

pub(crate) async fn created_at_in(ctx: &crate::runtime::instance::InstanceContext, bucket: &str) -> Result<OffsetDateTime> {
    let sys = bucket_metadata_sys_of(ctx)?;
    let lock = sys.read().await;
    lock.created_at(bucket).await
}

pub(crate) fn get_config_from_disk_with_presence_in<'a>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    bucket: &'a str,
) -> BoxFuture<'a, Result<(BucketMetadata, bool)>> {
    Box::pin(async move {
        let sys = bucket_metadata_sys_of(ctx)?;
        let api = sys.read().await.object_store();
        load_bucket_metadata_parse_with_presence(api, bucket, true).await
    })
}

pub(crate) fn get_bucket_incarnation_id_in<'a>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    bucket: &'a str,
) -> BoxFuture<'a, Result<Uuid>> {
    Box::pin(async move {
        let sys = bucket_metadata_sys_of(ctx)?;
        let sys = sys.read().await.clone();
        sys.get_bucket_incarnation_id_from_disk(bucket).await
    })
}

pub(crate) fn find_bucket_incarnation_id_in<'a>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    bucket: &'a str,
) -> BoxFuture<'a, Result<Option<Uuid>>> {
    Box::pin(async move {
        let sys = bucket_metadata_sys_of(ctx)?;
        let sys = sys.read().await.clone();
        sys.find_bucket_incarnation_id_from_disk(bucket).await
    })
}

pub(crate) fn find_live_bucket_incarnation_id_in<'a>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    bucket: &'a str,
) -> BoxFuture<'a, Result<Option<Uuid>>> {
    Box::pin(async move {
        let sys = bucket_metadata_sys_of(ctx)?;
        let sys = sys.read().await.clone();
        sys.find_live_bucket_incarnation_id_from_disk(bucket).await
    })
}

#[derive(Debug, Default)]
pub(crate) struct DataMovementBucketConfigs {
    pub(crate) bucket_incarnation_id: Option<Uuid>,
    pub(crate) lifecycle_config: Option<PersistedLifecycleConfiguration>,
    pub(crate) object_lock_config: Option<ObjectLockConfiguration>,
    pub(crate) replication_config: Option<(PersistedReplicationConfiguration, OffsetDateTime)>,
}

#[derive(Clone, Copy)]
enum BucketMutationPurpose {
    Incarnation,
    PoolMovement,
    PoolMovementVerification,
}

struct BucketMutationSnapshot {
    metadata: BucketMetadata,
    active_hourly_rules: bool,
}

/// Admit a bucket to pool movement with its durable identity and configuration
/// from a single fenced snapshot.
pub(crate) async fn load_data_movement_bucket_configs(api: &ECStore, bucket: &str) -> Result<DataMovementBucketConfigs> {
    if bucket == RUSTFS_META_BUCKET {
        return Ok(DataMovementBucketConfigs::default());
    }
    let snapshot = load_current_bucket_mutation_snapshot(api, bucket, BucketMutationPurpose::PoolMovement).await?;
    BucketMetadataSys::data_movement_bucket_configs(snapshot.metadata, snapshot.active_hourly_rules)
}

/// Verify completion against the fenced on-disk bucket snapshot. Admission
/// owns legacy initialization; verification must not create bucket authority.
pub(crate) async fn verify_data_movement_bucket_configs(api: &ECStore, bucket: &str) -> Result<DataMovementBucketConfigs> {
    if bucket == RUSTFS_META_BUCKET {
        return Ok(DataMovementBucketConfigs::default());
    }
    let snapshot = load_current_bucket_mutation_snapshot(api, bucket, BucketMutationPurpose::PoolMovementVerification).await?;
    BucketMetadataSys::data_movement_bucket_configs(snapshot.metadata, snapshot.active_hourly_rules)
}

pub(crate) async fn admit_bucket_incarnation_for_mutation(api: &ECStore, bucket: &str) -> Result<Uuid> {
    if bucket == RUSTFS_META_BUCKET {
        return Err(Error::PreconditionFailed);
    }
    let snapshot = load_current_bucket_mutation_snapshot(api, bucket, BucketMutationPurpose::Incarnation).await?;
    Ok(snapshot.metadata.bucket_incarnation_id)
}

async fn load_current_bucket_mutation_snapshot(
    api: &ECStore,
    bucket: &str,
    purpose: BucketMutationPurpose,
) -> Result<BucketMutationSnapshot> {
    // Hot topology cutover rebinds the metadata system's store. A worker
    // admitted against the previous store cannot initialize the new one.
    let topology = api.ctx.bucket_topology_gate();
    let _topology_guard = topology.read().await;
    let sys = require_bucket_metadata_sys_in(&api.ctx)?.read().await.clone();
    if !std::ptr::eq(api, sys.object_store().as_ref()) {
        return Err(Error::PreconditionFailed);
    }
    Box::pin(sys.load_bucket_mutation_snapshot(bucket, purpose)).await
}

/// Directory loss is recoverable only for a committed, non-retired generation.
/// The caller retains the bucket lifecycle fence through the ensuing reconstruction.
pub(crate) fn validate_bucket_reconstruction_in<'a>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    bucket: &'a str,
    expected: Uuid,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        let api = bucket_metadata_sys_of(ctx)?.read().await.object_store();
        let lock = api
            .new_ns_lock(RUSTFS_META_BUCKET, &bucket_metadata_transaction_lock_key(bucket))
            .await?;
        let guard = lock.get_read_lock(crate::set_disk::get_lock_acquire_timeout()).await?;
        let (metadata, persisted) = load_bucket_metadata_parse_with_presence(api.clone(), bucket, true).await?;
        if !persisted
            || !metadata.bucket_incarnation_sidecar
            || expected.is_nil()
            || metadata.bucket_incarnation_id != expected
            || !metadata.bucket_creation_committed
        {
            return Err(Error::PreconditionFailed);
        }
        if crate::bucket::retirement::is_retired(api, bucket, expected).await? {
            return Err(Error::BucketNotFound(bucket.to_owned()));
        }
        if guard.is_lock_lost() {
            return Err(Error::PreconditionFailed);
        }
        Ok(())
    })
}

/// Resolve the authoritative bucket incarnation id for `opts`:
/// 1. When namespace locking is enabled and `opts.object_lock_config_snapshot` is
///    present, validate and return the snapshot's incarnation under its held
///    lifecycle and metadata-transaction fences.
/// 2. When namespace locking is enabled and `opts.bucket_lifecycle_lock_fence` is
///    present and not lost, reuse the store's `BucketFenceRegistry` memo if a
///    registered lifecycle read guard is currently held without lock loss.
/// 3. Otherwise, acquire the bucket metadata transaction read lock (unless
///    already held on `opts`) and read the incarnation from disk.
pub(crate) async fn get_bucket_incarnation_id_for_options_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
    opts: &ObjectOptions,
) -> Result<Uuid> {
    if !ctx.lock_manager().is_disabled() {
        if let Some(snapshot) = opts.object_lock_config_snapshot.as_ref() {
            let store = object_store_in(ctx).await?;
            return snapshot
                .validated_bucket_incarnation_for(store.id, bucket, opts.expected_bucket_incarnation_id)
                .ok_or_else(|| {
                    Error::other("Object Lock snapshot does not hold a valid metadata transaction fence for this bucket")
                });
        }
        if opts
            .bucket_lifecycle_lock_fence
            .as_ref()
            .is_some_and(|fence| !fence.is_lock_lost())
            && let Some(store) = object_store_if_initialized_in(ctx).await
            && let Some(incarnation) = store.bucket_fence_registry.validated_incarnation(bucket)
        {
            return Ok(incarnation);
        }
    }
    let sys = bucket_metadata_sys_of(ctx)?;
    let sys = sys.read().await.clone();
    let guard =
        acquire_bucket_metadata_transaction_read_lock_for_options_in(ctx, bucket, opts, "bucket_incarnation_options_read")
            .await?;
    sys.get_bucket_incarnation_id_for_options_under_guard(bucket, &guard).await
}

pub(crate) async fn get_cached_bucket_incarnation_id_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
) -> Result<Uuid> {
    let sys = bucket_metadata_sys_of(ctx)?;
    let sys = sys.read().await.clone();
    sys.get_bucket_incarnation_id(bucket).await
}

pub(crate) fn set_bucket_metadata_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bm: BucketMetadata,
) -> BoxFuture<'_, Result<()>> {
    Box::pin(async move {
        let sys = bucket_metadata_sys_of(ctx)?;
        let lock = sys.read().await;
        lock.persist_and_set(bm).await
    })
}

pub(crate) fn set_new_bucket_metadata_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bm: BucketMetadata,
) -> BoxFuture<'_, Result<()>> {
    Box::pin(async move {
        let sys = bucket_metadata_sys_of(ctx)?;
        let lock = sys.read().await;
        lock.persist_new_and_set(bm).await
    })
}

pub(crate) fn set_new_bucket_metadata_intent_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bm: BucketMetadata,
) -> BoxFuture<'_, Result<()>> {
    Box::pin(async move {
        let sys = bucket_metadata_sys_of(ctx)?;
        let lock = sys.read().await;
        lock.persist_new_bucket_metadata_intent(bm).await
    })
}

pub(crate) fn commit_bucket_metadata_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bm: BucketMetadata,
) -> BoxFuture<'_, Result<()>> {
    Box::pin(async move {
        let sys = bucket_metadata_sys_of(ctx)?;
        let lock = sys.read().await;
        lock.commit_bucket_metadata(bm).await
    })
}

pub(crate) fn set_vector_bucket_retiring_state_in<'a>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    expected_store_id: Uuid,
    identity: &'a crate::storage_api_contracts::bucket::BucketHandle,
    retiring: bool,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        let sys = bucket_metadata_sys_of(ctx)?;
        let lock = sys.read().await.clone();
        lock.set_vector_bucket_retiring_state(expected_store_id, identity, retiring)
            .await
    })
}

pub(crate) fn remove_bucket_metadata_in<'a>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    bucket: &'a str,
) -> BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let sys = bucket_metadata_sys_of(ctx)?;
        let lock = sys.read().await;
        Ok(lock.remove(bucket).await)
    })
}

#[cfg(test)]
pub(crate) async fn inject_object_lock_disk_read_error_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
) -> Result<()> {
    let sys = bucket_metadata_sys_of(ctx)?;
    let sys = sys.read().await.clone();
    sys.object_lock_disk_read_errors.write().await.insert(bucket.to_string());
    Ok(())
}

/// Rewrite one config file of a bucket's metadata, serialized cluster-wide.
///
/// See [`acquire_bucket_metadata_transaction_lock`] for why every config
/// write — not just the replication-targets one — has to hold that lock.
pub fn update<'a>(bucket: &'a str, config_file: &'a str, data: Vec<u8>) -> BoxFuture<'a, Result<OffsetDateTime>> {
    Box::pin(async move { update_with_sys(get_bucket_metadata_sys()?, bucket, config_file, data).await })
}

pub(crate) fn update_in<'a>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    bucket: &'a str,
    config_file: &'a str,
    data: Vec<u8>,
) -> BoxFuture<'a, Result<OffsetDateTime>> {
    Box::pin(async move { update_with_sys(require_bucket_metadata_sys_in(ctx)?, bucket, config_file, data).await })
}

/// Validate a caller's fence after acquiring the lifecycle and metadata
/// transaction locks, before changing the configuration.
pub(crate) fn update_validated_in<'a, F>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    bucket: &'a str,
    config_file: &'a str,
    data: Vec<u8>,
    expected_incarnation_id: Option<Uuid>,
    validate: F,
) -> BoxFuture<'a, Result<OffsetDateTime>>
where
    F: FnOnce() -> Result<()> + Send + 'a,
{
    Box::pin(async move {
        let sys = require_bucket_metadata_sys_in(ctx)?;
        let guard = acquire_config_write_guard_for_incarnation(sys.clone(), bucket, expected_incarnation_id).await?;
        validate()?;
        update_under_config_write_guard(sys, &guard, config_file, data, None).await
    })
}

pub fn delete<'a>(bucket: &'a str, config_file: &'a str) -> BoxFuture<'a, Result<OffsetDateTime>> {
    Box::pin(async move { delete_with_sys(get_bucket_metadata_sys()?, bucket, config_file).await })
}

pub fn update_if_incarnation<'a>(
    bucket: &'a str,
    config_file: &'a str,
    data: Vec<u8>,
    expected_incarnation_id: Uuid,
) -> BoxFuture<'a, Result<OffsetDateTime>> {
    // Boxed for the same reason as [`update`]: this is the path an authorized
    // bucket-config mutation actually takes once it carries an incarnation, so
    // leaving it inlined puts the whole resolve/load/save chain back on the
    // caller's stack (rustfs#5648).
    Box::pin(async move {
        update_with_sys_expected(get_bucket_metadata_sys()?, bucket, config_file, data, Some(expected_incarnation_id), None).await
    })
}

/// [`update_if_incarnation`] stamping the config with `updated_at` instead of
/// the local clock.
///
/// For a site-replication receiver the edit's source time is the peer's
/// `updated_at`; persisting it keeps the stored `*_config_updated_at` on the
/// source clock so the next item's staleness is judged source-time against
/// source-time (backlog#2292). See [`BucketMetadata::update_config_at`].
pub fn update_if_incarnation_at<'a>(
    bucket: &'a str,
    config_file: &'a str,
    data: Vec<u8>,
    expected_incarnation_id: Uuid,
    updated_at: OffsetDateTime,
) -> BoxFuture<'a, Result<OffsetDateTime>> {
    Box::pin(async move {
        update_with_sys_expected(
            get_bucket_metadata_sys()?,
            bucket,
            config_file,
            data,
            Some(expected_incarnation_id),
            Some(updated_at),
        )
        .await
    })
}

pub fn delete_if_incarnation<'a>(
    bucket: &'a str,
    config_file: &'a str,
    expected_incarnation_id: Uuid,
) -> BoxFuture<'a, Result<OffsetDateTime>> {
    Box::pin(async move {
        delete_with_sys_expected(get_bucket_metadata_sys()?, bucket, config_file, Some(expected_incarnation_id), None).await
    })
}

/// [`delete_if_incarnation`] stamping the cleared config with `updated_at`
/// (a replicated deletion's source time) instead of the local clock.
///
/// The stamp survives the deletion as the config's `*_config_updated_at`, and
/// that is what the next incoming item is judged against: a local stamp on
/// the delete would reject a newer source re-create that was merely delivered
/// later (backlog#2292). See [`update_if_incarnation_at`].
pub fn delete_if_incarnation_at<'a>(
    bucket: &'a str,
    config_file: &'a str,
    expected_incarnation_id: Uuid,
    updated_at: OffsetDateTime,
) -> BoxFuture<'a, Result<OffsetDateTime>> {
    Box::pin(async move {
        delete_with_sys_expected(
            get_bucket_metadata_sys()?,
            bucket,
            config_file,
            Some(expected_incarnation_id),
            Some(updated_at),
        )
        .await
    })
}

pub(crate) async fn prepare_quota_migration_metadata(
    sys: Arc<RwLock<BucketMetadataSys>>,
    bucket: &str,
) -> Result<Arc<BucketMetadata>> {
    let guard = acquire_config_write_guard(sys.clone(), bucket).await?;
    let metadata_sys = sys.read().await.clone();
    let authority = metadata_sys
        .read_authoritative_metadata_from_disk_under_transaction_lock(bucket)
        .await?;
    guard.ensure_valid(bucket)?;
    match authority {
        BucketMetadataAuthority::Authoritative(metadata)
            if metadata.bucket_incarnation_sidecar && metadata.bucket_incarnation_id == guard.incarnation_id =>
        {
            Ok(metadata)
        }
        _ => Err(Error::BucketNotFound(bucket.to_owned())),
    }
}

pub fn capture_bucket_metadata_incarnation(bucket: &str) -> BoxFuture<'_, Result<Uuid>> {
    Box::pin(async move {
        let guard = acquire_config_write_guard(get_bucket_metadata_sys()?, bucket).await?;
        Ok(guard.incarnation_id)
    })
}

/// [`update`] against an explicitly supplied metadata system.
///
/// The free functions resolve the instance's own system; this variant takes
/// it as an argument so a test can drive two independent systems over one
/// backing store — the in-process stand-in for two nodes, which is the only
/// configuration where the transaction lock is what does the serializing.
async fn update_with_sys(
    sys: Arc<RwLock<BucketMetadataSys>>,
    bucket: &str,
    config_file: &str,
    data: Vec<u8>,
) -> Result<OffsetDateTime> {
    update_with_sys_expected(sys, bucket, config_file, data, None, None).await
}

/// `updated_at` is the stamp persisted on the config; `None` uses the local
/// clock (the edit originates here), `Some` carries a replicated edit's
/// source time (backlog#2292).
async fn update_with_sys_expected(
    sys: Arc<RwLock<BucketMetadataSys>>,
    bucket: &str,
    config_file: &str,
    data: Vec<u8>,
    expected_incarnation_id: Option<Uuid>,
    updated_at: Option<OffsetDateTime>,
) -> Result<OffsetDateTime> {
    let guard = acquire_config_write_guard_for_incarnation(sys.clone(), bucket, expected_incarnation_id)
        .boxed()
        .await?;
    update_under_config_write_guard(sys, &guard, config_file, data, updated_at)
        .boxed()
        .await
}

/// [`delete`] against an explicitly supplied metadata system. See
/// [`update_with_sys`].
async fn delete_with_sys(sys: Arc<RwLock<BucketMetadataSys>>, bucket: &str, config_file: &str) -> Result<OffsetDateTime> {
    delete_with_sys_expected(sys, bucket, config_file, None, None).await
}

/// `updated_at`: `None` stamps the local clock; `Some` persists a replicated
/// deletion's source time (backlog#2292).
async fn delete_with_sys_expected(
    sys: Arc<RwLock<BucketMetadataSys>>,
    bucket: &str,
    config_file: &str,
    expected_incarnation_id: Option<Uuid>,
    updated_at: Option<OffsetDateTime>,
) -> Result<OffsetDateTime> {
    let guard = acquire_config_write_guard_for_incarnation(sys.clone(), bucket, expected_incarnation_id).await?;
    delete_under_config_write_guard(sys, &guard, config_file, updated_at).await
}

/// Owns the complete bucket-config mutation fence.
///
/// Lock order: bucket lifecycle sentinel (read), then metadata transaction
/// (write). The immutable incarnation is checked before any persisted
/// metadata can be rewritten.
pub struct BucketMetadataMutationGuard {
    bucket: String,
    incarnation_id: Uuid,
    lifecycle_guard: rustfs_lock::NamespaceLockGuard,
    transaction_guard: rustfs_lock::NamespaceLockGuard,
}

impl BucketMetadataMutationGuard {
    /// Returns the storage-verified identity while both incarnation fences remain valid.
    pub fn checked_bucket_incarnation(&self) -> Result<(&str, Uuid)> {
        self.ensure_valid(&self.bucket)?;
        Ok((&self.bucket, self.incarnation_id))
    }

    fn ensure_valid(&self, bucket: &str) -> Result<()> {
        if self.bucket != bucket {
            return Err(Error::other("bucket metadata mutation guard does not match bucket"));
        }
        if self.lifecycle_guard.is_lock_lost() || self.transaction_guard.is_lock_lost() {
            return Err(Error::other(format!("bucket metadata mutation lock was lost: {bucket}")));
        }
        Ok(())
    }
}

/// Read-only scanner authority for one bucket incarnation.
///
/// Lock order is bucket lifecycle (read), then metadata transaction (read).
/// This guard cannot authorize a configuration mutation or scanner ACK write.
pub struct ScannerBucketIncarnationReadGuard {
    bucket: String,
    incarnation_id: Uuid,
    lifecycle_guard: rustfs_lock::NamespaceLockGuard,
    transaction_guard: rustfs_lock::NamespaceLockGuard,
}

impl ScannerBucketIncarnationReadGuard {
    /// Returns the verified identity while both read fences remain valid.
    ///
    /// # Errors
    /// Returns an error if either lock has lost its lease.
    pub fn checked_bucket_incarnation(&self) -> Result<(&str, Uuid)> {
        if self.lifecycle_guard.is_lock_lost() || self.transaction_guard.is_lock_lost() {
            return Err(Error::other("scanner bucket incarnation read lock was lost"));
        }
        Ok((&self.bucket, self.incarnation_id))
    }
}

async fn acquire_config_write_guard(sys: Arc<RwLock<BucketMetadataSys>>, bucket: &str) -> Result<BucketMetadataMutationGuard> {
    acquire_config_write_guard_for_incarnation(sys, bucket, None).await
}

async fn acquire_config_write_guard_for_incarnation(
    sys: Arc<RwLock<BucketMetadataSys>>,
    bucket: &str,
    expected_incarnation_id: Option<Uuid>,
) -> Result<BucketMetadataMutationGuard> {
    acquire_config_write_guard_with_migration(sys, bucket, expected_incarnation_id, true).await
}

/// Scanner probes must not create an incarnation to make a capability available.
pub fn acquire_scanner_bucket_incarnation_fence(
    bucket: &str,
    expected_incarnation_id: Uuid,
    expected_owner_id: Uuid,
) -> BoxFuture<'_, Result<BucketMetadataMutationGuard>> {
    Box::pin(async move {
        super::utils::check_valid_bucket_name(bucket)?;
        let sys = get_bucket_metadata_sys()?;
        if expected_owner_id.is_nil()
            || sys.read().await.object_store().id != expected_owner_id
            || expected_incarnation_id.is_nil()
        {
            return Err(Error::other("scanner bucket incarnation owner does not match"));
        }
        acquire_config_write_guard_with_migration(sys, bucket, Some(expected_incarnation_id), false).await
    })
}

/// Validate scanner read authority without serializing compatible metadata readers.
///
/// The returned guard retains both read locks. It never migrates metadata or
/// creates an incarnation; mutation callers must use the exclusive scanner fence.
///
/// # Errors
/// Returns an error for invalid bucket/owner identities, unavailable locks or
/// storage, absent incarnation metadata, or a deleted/recreated bucket.
pub fn acquire_scanner_bucket_incarnation_read_fence(
    bucket: &str,
    expected_incarnation_id: Uuid,
    expected_owner_id: Uuid,
) -> BoxFuture<'_, Result<ScannerBucketIncarnationReadGuard>> {
    Box::pin(async move {
        acquire_scanner_bucket_incarnation_read_fence_with_sys(
            get_bucket_metadata_sys()?,
            bucket,
            expected_incarnation_id,
            expected_owner_id,
        )
        .await
    })
}

async fn acquire_scanner_bucket_incarnation_read_fence_with_sys(
    sys: Arc<RwLock<BucketMetadataSys>>,
    bucket: &str,
    expected_incarnation_id: Uuid,
    expected_owner_id: Uuid,
) -> Result<ScannerBucketIncarnationReadGuard> {
    super::utils::check_valid_bucket_name(bucket)?;
    let metadata_sys = sys.read().await.clone();
    if expected_owner_id.is_nil() || metadata_sys.object_store().id != expected_owner_id || expected_incarnation_id.is_nil() {
        return Err(Error::other("scanner bucket incarnation owner does not match"));
    }
    let lifecycle_guard = metadata_sys.object_store().acquire_bucket_lifecycle_read_lock(bucket).await?;
    let transaction_guard = await_bucket_namespace_operation(
        Some(&lifecycle_guard),
        bucket,
        "scanner incarnation read transaction lock acquisition",
        acquire_metadata_transaction_guard(
            metadata_sys.object_store(),
            bucket,
            "scanner_incarnation_probe",
            rustfs_lock::LockType::Shared,
        ),
    )
    .await?;
    let incarnation_id = validate_bucket_metadata_guard_incarnation(
        &metadata_sys,
        bucket,
        Some(expected_incarnation_id),
        &lifecycle_guard,
        &transaction_guard,
    )
    .await?;
    Ok(ScannerBucketIncarnationReadGuard {
        bucket: bucket.to_owned(),
        incarnation_id,
        lifecycle_guard,
        transaction_guard,
    })
}

async fn acquire_config_write_guard_with_migration(
    sys: Arc<RwLock<BucketMetadataSys>>,
    bucket: &str,
    expected_incarnation_id: Option<Uuid>,
    migrate: bool,
) -> Result<BucketMetadataMutationGuard> {
    let metadata_sys = sys.read().await.clone();
    let lifecycle_guard = metadata_sys.object_store().acquire_bucket_lifecycle_read_lock(bucket).await?;

    // Legacy buckets are migrated while the lifecycle fence prevents a
    // same-name replacement. The second read under the write transaction is
    // the CAS source of truth for the actual rewrite.
    if migrate {
        await_bucket_namespace_operation(
            Some(&lifecycle_guard),
            bucket,
            "bucket config incarnation migration",
            metadata_sys.get_bucket_incarnation_id(bucket),
        )
        .await?;
    }
    let transaction_guard = await_bucket_namespace_operation(
        Some(&lifecycle_guard),
        bucket,
        "bucket config transaction lock acquisition",
        acquire_transaction_lock_with_sys_for_purpose(
            &sys,
            bucket,
            if migrate {
                "bucket_config_update"
            } else {
                "scanner_incarnation_validation"
            },
        ),
    )
    .await?;
    let current_incarnation_id = validate_bucket_metadata_guard_incarnation(
        &metadata_sys,
        bucket,
        expected_incarnation_id,
        &lifecycle_guard,
        &transaction_guard,
    )
    .await?;

    Ok(BucketMetadataMutationGuard {
        bucket: bucket.to_string(),
        incarnation_id: current_incarnation_id,
        lifecycle_guard,
        transaction_guard,
    })
}

async fn validate_bucket_metadata_guard_incarnation(
    metadata_sys: &BucketMetadataSys,
    bucket: &str,
    expected_incarnation_id: Option<Uuid>,
    lifecycle_guard: &rustfs_lock::NamespaceLockGuard,
    transaction_guard: &rustfs_lock::NamespaceLockGuard,
) -> Result<Uuid> {
    await_bucket_namespace_operation(
        Some(lifecycle_guard),
        bucket,
        "bucket config existence validation",
        await_bucket_namespace_operation(
            Some(transaction_guard),
            bucket,
            "bucket config existence transaction validation",
            async {
                match metadata_sys
                    .object_store()
                    .get_bucket_info_from_sets(bucket, &crate::storage_api_contracts::bucket::BucketOptions::default())
                    .await
                {
                    Ok(_) => Ok(()),
                    Err(err) if is_err_strict_volume_not_found(&err) => Err(Error::BucketNotFound(bucket.to_string())),
                    Err(err) => Err(err),
                }
            },
        ),
    )
    .await?;
    let current_incarnation_id = await_bucket_namespace_operation(
        Some(lifecycle_guard),
        bucket,
        "bucket config incarnation validation",
        await_bucket_namespace_operation(
            Some(transaction_guard),
            bucket,
            "bucket config incarnation transaction validation",
            load_bucket_incarnation(metadata_sys.object_store(), bucket),
        ),
    )
    .await?
    .filter(|incarnation_id| !incarnation_id.is_nil())
    .ok_or_else(|| Error::other(format!("bucket incarnation metadata is not authoritative: {bucket}")))?;
    if expected_incarnation_id.is_some_and(|expected| expected != current_incarnation_id) {
        return Err(Error::BucketNotFound(bucket.to_string()));
    }

    Ok(current_incarnation_id)
}

/// Rewrite one config file while the caller already holds this bucket's
/// transaction lock.
///
/// [`update`] would deadlock here: the lock is not reentrant, so a holder
/// that called it would block until its own guard timed out.
pub fn update_under_transaction_lock<'a>(
    guard: &'a BucketMetadataMutationGuard,
    bucket: &'a str,
    config_file: &'a str,
    data: Vec<u8>,
) -> BoxFuture<'a, Result<OffsetDateTime>> {
    Box::pin(async move {
        guard.ensure_valid(bucket)?;
        update_under_config_write_guard(get_bucket_metadata_sys()?, guard, config_file, data, None).await
    })
}

/// [`update_under_transaction_lock`] stamping the config with `updated_at`
/// (a replicated edit's source time) instead of the local clock; see
/// [`update_if_incarnation_at`] (backlog#2292).
pub fn update_under_transaction_lock_at<'a>(
    guard: &'a BucketMetadataMutationGuard,
    bucket: &'a str,
    config_file: &'a str,
    data: Vec<u8>,
    updated_at: OffsetDateTime,
) -> BoxFuture<'a, Result<OffsetDateTime>> {
    Box::pin(async move {
        guard.ensure_valid(bucket)?;
        update_under_config_write_guard(get_bucket_metadata_sys()?, guard, config_file, data, Some(updated_at)).await
    })
}

/// Clear one config file while the caller holds this bucket's transaction lock.
pub fn delete_under_transaction_lock<'a>(
    guard: &'a BucketMetadataMutationGuard,
    bucket: &'a str,
    config_file: &'a str,
) -> BoxFuture<'a, Result<OffsetDateTime>> {
    Box::pin(async move {
        guard.ensure_valid(bucket)?;
        delete_under_config_write_guard(get_bucket_metadata_sys()?, guard, config_file, None).await
    })
}

/// [`delete_under_transaction_lock`] for a replicated removal, which keeps the time of its source.
pub fn delete_under_transaction_lock_at<'a>(
    guard: &'a BucketMetadataMutationGuard,
    bucket: &'a str,
    config_file: &'a str,
    updated_at: OffsetDateTime,
) -> BoxFuture<'a, Result<OffsetDateTime>> {
    Box::pin(async move {
        guard.ensure_valid(bucket)?;
        delete_under_config_write_guard(get_bucket_metadata_sys()?, guard, config_file, Some(updated_at)).await
    })
}

pub fn update_quota_if_incarnation<'a>(
    bucket: &'a str,
    data: Vec<u8>,
    expected_incarnation_id: Uuid,
    proof: &'a crate::services::notification_sys::CrossPoolFenceFleetProofToken,
) -> BoxFuture<'a, Result<OffsetDateTime>> {
    Box::pin(async move {
        update_quota_if_incarnation_stamped(get_bucket_metadata_sys()?, bucket, data, expected_incarnation_id, proof, None).await
    })
}

pub(crate) async fn set_quota_limit_with_sys_if_incarnation(
    sys: Arc<RwLock<BucketMetadataSys>>,
    bucket: &str,
    limit: u64,
    requested_protocol: Option<u32>,
    default_protocol: u32,
    expected_incarnation_id: Uuid,
    proof: &crate::services::notification_sys::CrossPoolFenceFleetProofToken,
) -> Result<(OffsetDateTime, BucketQuota)> {
    use super::quota::{QUOTA_RESERVATION_PROTOCOL_V1, QUOTA_RESERVATION_PROTOCOL_V2};

    // A preserved on-disk v2 needs no new activation. Only a request
    // that can select v2 as its initial protocol needs to probe.
    if requested_protocol.unwrap_or(default_protocol) == QUOTA_RESERVATION_PROTOCOL_V2 {
        let _ = crate::services::notification_sys::acquire_or_probe_sharded_quota_fleet_proof().await;
    }
    let guard = acquire_config_write_guard_for_incarnation(sys.clone(), bucket, Some(expected_incarnation_id))
        .boxed()
        .await?;
    validate_quota_fleet_proof(bucket, proof)?;
    let (updated, quota) = update_config_with_guard(Arc::clone(&sys), &guard, rustfs_config::QUOTA_CONFIG_FILE, |metadata| {
        let protocol = match requested_protocol {
            Some(protocol) => protocol,
            None if metadata.quota_config_json.is_empty() => default_protocol,
            None => BucketQuota::unmarshal(&metadata.quota_config_json)
                .map_err(Error::other)?
                .reservation_protocol
                .unwrap_or(default_protocol),
        };
        let quota = match protocol {
            QUOTA_RESERVATION_PROTOCOL_V1 => BucketQuota::new(Some(limit)),
            QUOTA_RESERVATION_PROTOCOL_V2 => BucketQuota::new_sharded(limit),
            _ => return Err(Error::PreconditionFailed),
        };
        let data = serde_json::to_vec(&quota).map_err(Error::other)?;
        Ok((data, quota))
    })
    .boxed()
    .await?;
    drop(guard);
    if let Some(store) = sys.read().await.object_store_if_live() {
        super::quota::reservation::bootstrap_v1_quota(&store, bucket, expected_incarnation_id, updated, &quota);
    }
    Ok((updated, quota))
}

/// [`update_quota_if_incarnation`] stamping the quota config with
/// `updated_at` (a replicated edit's source time) instead of the local
/// clock; see [`update_if_incarnation_at`] (backlog#2292).
pub fn update_quota_if_incarnation_at<'a>(
    bucket: &'a str,
    data: Vec<u8>,
    expected_incarnation_id: Uuid,
    proof: &'a crate::services::notification_sys::CrossPoolFenceFleetProofToken,
    updated_at: OffsetDateTime,
) -> BoxFuture<'a, Result<OffsetDateTime>> {
    Box::pin(async move {
        update_quota_if_incarnation_stamped(
            get_bucket_metadata_sys()?,
            bucket,
            data,
            expected_incarnation_id,
            proof,
            Some(updated_at),
        )
        .await
    })
}

pub(super) async fn update_quota_if_incarnation_stamped(
    sys: Arc<RwLock<BucketMetadataSys>>,
    bucket: &str,
    data: Vec<u8>,
    expected_incarnation_id: Uuid,
    proof: &crate::services::notification_sys::CrossPoolFenceFleetProofToken,
    updated_at: Option<OffsetDateTime>,
) -> Result<OffsetDateTime> {
    let quota = BucketQuota::unmarshal(&data).ok();
    if quota
        .as_ref()
        .is_some_and(|quota| quota.reservation_protocol == Some(super::quota::QUOTA_RESERVATION_PROTOCOL_V2))
    {
        let _ = crate::services::notification_sys::acquire_or_probe_sharded_quota_fleet_proof().await;
    }
    let guard = acquire_config_write_guard_for_incarnation(sys.clone(), bucket, Some(expected_incarnation_id))
        .boxed()
        .await?;
    validate_quota_fleet_proof(bucket, proof)?;
    let updated =
        update_under_config_write_guard(Arc::clone(&sys), &guard, rustfs_config::QUOTA_CONFIG_FILE, data, updated_at).await?;
    drop(guard);
    if let Some(quota) = quota
        && let Some(store) = sys.read().await.object_store_if_live()
    {
        super::quota::reservation::bootstrap_v1_quota(&store, bucket, expected_incarnation_id, updated, &quota);
    }
    Ok(updated)
}

fn validate_quota_fleet_proof(
    bucket: &str,
    proof: &crate::services::notification_sys::CrossPoolFenceFleetProofToken,
) -> Result<()> {
    if !crate::services::notification_sys::cross_pool_fence_fleet_proof_matches(proof) {
        return Err(Error::namespace_lock_unavailable(
            "quota_capability",
            bucket,
            rustfs_config::QUOTA_CONFIG_FILE,
        ));
    }
    Ok(())
}

/// Rewrite the quota configuration only while the bucket still carries
/// `expected_incarnation_id` and `expected_quota_revision` (its
/// `quota_config_updated_at`), under the same guards and fleet proof as
/// [`update_quota_if_incarnation`].
///
/// The revision check turns a stale read into a typed
/// [`Error::PreconditionFailed`] instead of a lost update: the reservation
/// protocol migration (rustfs/backlog#2904) rewrites a configuration it read
/// from the cache, and an admin save landing in between must win. The system
/// is passed explicitly so the write publishes into the cache the caller
/// reads from.
pub fn update_quota_with_sys_if_incarnation_and_revision<'a>(
    sys: Arc<RwLock<BucketMetadataSys>>,
    bucket: &'a str,
    data: Vec<u8>,
    expected_incarnation_id: Uuid,
    expected_quota_revision: OffsetDateTime,
    proof: &'a crate::services::notification_sys::CrossPoolFenceFleetProofToken,
) -> BoxFuture<'a, Result<OffsetDateTime>> {
    Box::pin(async move {
        let guard = acquire_config_write_guard_for_incarnation(sys.clone(), bucket, Some(expected_incarnation_id))
            .boxed()
            .await?;
        validate_quota_fleet_proof(bucket, proof)?;
        let metadata_sys = sys.read().await.clone();
        match metadata_sys
            .read_authoritative_metadata_from_disk_under_transaction_lock(bucket)
            .boxed()
            .await?
        {
            BucketMetadataAuthority::Authoritative(current) if current.quota_config_updated_at == expected_quota_revision => {}
            BucketMetadataAuthority::Authoritative(_) => return Err(Error::PreconditionFailed),
            BucketMetadataAuthority::MissingBucket => return Err(Error::BucketNotFound(bucket.to_string())),
            BucketMetadataAuthority::Fabricated => {
                return Err(Error::other("bucket quota metadata is not authoritative"));
            }
        }
        update_under_config_write_guard(sys, &guard, rustfs_config::QUOTA_CONFIG_FILE, data, None).await
    })
}

pub(crate) async fn replace_quota_if_current(
    store: &Arc<ECStore>,
    bucket: &str,
    current: &super::quota::checker::BucketQuotaSnapshot,
    quota: &BucketQuota,
    receipt: Option<(Uuid, &crate::object_api::WriteCommitGuard)>,
) -> Result<OffsetDateTime> {
    let sys = require_bucket_metadata_sys_in(&store.ctx)?;
    if !sys
        .read()
        .await
        .object_store_if_live()
        .is_some_and(|owner| Arc::ptr_eq(store, &owner))
    {
        return Err(Error::other("bucket quota metadata belongs to another store"));
    }
    let proof = if quota.get_quota_limit().is_some() {
        use crate::services::notification_sys as fleet;
        if quota.uses_sharded_reservations() && current.config.reservation_protocol != quota.reservation_protocol {
            let _ = fleet::acquire_or_probe_sharded_quota_fleet_proof().await;
        }
        Some(
            fleet::acquire_or_probe_cross_pool_fence_fleet_proof()
                .await
                .ok_or_else(|| Error::namespace_lock_unavailable("quota_capability", bucket, rustfs_config::QUOTA_CONFIG_FILE))?,
        )
    } else {
        None
    };
    // Acquire the bucket lifecycle fence before the metadata transaction lock.
    let guard = acquire_config_write_guard_with_migration(sys.clone(), bucket, Some(current.bucket_incarnation), false)
        .boxed()
        .await?;
    let (updated, ()) = update_config_with_guard(sys, &guard, rustfs_config::QUOTA_CONFIG_FILE, |metadata| {
        if metadata.quota_config_updated_at != current.quota_revision
            || metadata.quota_config.as_ref().unwrap_or(&BucketQuota::default()) != &current.config
            || (!metadata.quota_config_json.is_empty() && metadata.quota_config.is_none())
        {
            return Err(Error::PreconditionFailed);
        }
        if let Some(proof) = &proof {
            validate_quota_fleet_proof(bucket, proof)?;
        }
        let bytes = match receipt {
            Some((marker, attempt)) => {
                if marker.is_nil() || attempt.is_lock_lost() {
                    return Err(Error::PreconditionFailed);
                }
                serde_json::to_vec(&MarkedQuota {
                    quota,
                    rustfs_quota_commit: marker,
                })
            }
            None => serde_json::to_vec(quota),
        };
        Ok((bytes.map_err(Error::other)?, ()))
    })
    .boxed()
    .await?;
    drop(guard);
    super::quota::reservation::bootstrap_v1_quota(store, bucket, current.bucket_incarnation, updated, quota);
    Ok(updated)
}

// Readers decode the ordinary quota fields. Only a recovering writer needs
// the random marker, which carries no request, principal or credential data.
#[derive(serde::Serialize)]
struct MarkedQuota<'a> {
    #[serde(flatten)]
    quota: &'a BucketQuota,
    rustfs_quota_commit: Uuid,
}

#[derive(serde::Deserialize)]
struct QuotaMarker {
    rustfs_quota_commit: Option<Uuid>,
}

pub(crate) async fn quota_matches_receipt(
    store: &Arc<ECStore>,
    bucket: &str,
    snapshot: &super::quota::checker::BucketQuotaSnapshot,
    marker: Uuid,
) -> Result<bool> {
    let BucketMetadataAuthority::Authoritative(metadata) = read_scoped_authority(store, bucket, "bucket_quota_read").await?
    else {
        return Ok(false);
    };
    Ok(!marker.is_nil()
        && metadata.bucket_incarnation_sidecar
        && metadata.bucket_incarnation_id == snapshot.bucket_incarnation
        && metadata.quota_config_updated_at == snapshot.quota_revision
        && metadata.quota_config.as_ref() == Some(&snapshot.config)
        && serde_json::from_slice::<QuotaMarker>(&metadata.quota_config_json)
            .is_ok_and(|record| record.rustfs_quota_commit == Some(marker)))
}

/// Store a replication configuration in which only the rules changed that this site derives from its peers. Empty data
/// removes it.
///
/// It keeps its time. Sites order the rules of the operator by it, and those were not edited: with a new time they would
/// win over a newer edit of another site.
pub fn update_derived_replication_under_transaction_lock<'a>(
    guard: &'a BucketMetadataMutationGuard,
    bucket: &'a str,
    data: Vec<u8>,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        guard.ensure_valid(bucket)?;
        edit_with_guard(get_bucket_metadata_sys()?, guard, |metadata| {
            let edited_at = metadata.replication_config_updated_at;
            metadata.update_config_at(super::metadata::BUCKET_REPLICATION_CONFIG, data, edited_at)?;
            Ok(())
        })
        .boxed()
        .await
    })
}

/// Replace the lifecycle configuration by one that was edited here at `now`. Returns it as it is stored, with the time of the
/// edit, see [`BucketMetadata::update_lifecycle_config`].
pub fn update_lifecycle_config(
    bucket: &str,
    config: PersistedLifecycleConfiguration,
    expected_incarnation_id: Option<Uuid>,
    now: OffsetDateTime,
) -> BoxFuture<'_, Result<(PersistedLifecycleConfiguration, OffsetDateTime)>> {
    Box::pin(async move {
        let sys = get_bucket_metadata_sys()?;
        let guard = acquire_config_write_guard_for_incarnation(sys.clone(), bucket, expected_incarnation_id)
            .boxed()
            .await?;
        edit_with_guard(sys, &guard, |metadata| metadata.update_lifecycle_config(config, true, now))
            .boxed()
            .await
    })
}

pub fn update_bucket_targets_under_transaction_lock<'a>(
    guard: &'a BucketMetadataMutationGuard,
    bucket: &'a str,
    data: Vec<u8>,
) -> BoxFuture<'a, Result<OffsetDateTime>> {
    update_under_transaction_lock(guard, bucket, BUCKET_TARGETS_FILE, data)
}

async fn update_under_config_write_guard(
    sys: Arc<RwLock<BucketMetadataSys>>,
    guard: &BucketMetadataMutationGuard,
    config_file: &str,
    data: Vec<u8>,
    updated_at: Option<OffsetDateTime>,
) -> Result<OffsetDateTime> {
    guard.ensure_valid(&guard.bucket)?;
    let metadata_sys = sys.read().await.clone();
    let updated = await_bucket_namespace_operation(
        Some(&guard.lifecycle_guard),
        &guard.bucket,
        "bucket config mutation",
        await_bucket_namespace_operation(
            Some(&guard.transaction_guard),
            &guard.bucket,
            "bucket config transaction",
            metadata_sys.update_checked(&guard.bucket, config_file, data, true, guard.incarnation_id, updated_at),
        ),
    )
    .await?;
    guard.ensure_valid(&guard.bucket)?;
    Ok(updated)
}

async fn delete_under_config_write_guard(
    sys: Arc<RwLock<BucketMetadataSys>>,
    guard: &BucketMetadataMutationGuard,
    config_file: &str,
    updated_at: Option<OffsetDateTime>,
) -> Result<OffsetDateTime> {
    guard.ensure_valid(&guard.bucket)?;
    let metadata_sys = sys.read().await.clone();
    let updated = await_bucket_namespace_operation(
        Some(&guard.lifecycle_guard),
        &guard.bucket,
        "bucket config deletion",
        await_bucket_namespace_operation(
            Some(&guard.transaction_guard),
            &guard.bucket,
            "bucket config deletion transaction",
            metadata_sys.update_checked(&guard.bucket, config_file, Vec::new(), false, guard.incarnation_id, updated_at),
        ),
    )
    .await?;
    guard.ensure_valid(&guard.bucket)?;
    Ok(updated)
}

/// Read-modify-write one bucket config file under both guards a config
/// write takes.
///
/// `mutate` sees the freshly loaded on-disk metadata and returns the
/// replacement payload for `config_file` (empty clears it, like
/// [`delete`]). Both the read and the persisted write happen inside the
/// same guards [`update`] takes, so the rewrite can neither clobber a
/// concurrent update to another config file nor lose a concurrent write to
/// the same one — unlike caching a mutated clone of previously read
/// metadata.
///
/// That exclusion is cluster-wide, not merely process-local: the transaction
/// lock is now taken for every config file rather than only the replication
/// targets one, so a writer on another node cannot land a whole-file save in
/// the middle of this read-modify-write.
pub fn update_config_with<'a, F>(bucket: &'a str, config_file: &'a str, mutate: F) -> BoxFuture<'a, Result<OffsetDateTime>>
where
    F: FnOnce(&BucketMetadata) -> Result<Vec<u8>> + Send + 'a,
{
    Box::pin(async move { update_config_with_expected(bucket, config_file, None, mutate).await })
}

/// Write a replication configuration while versioning is still enabled.
///
/// # Errors
/// Returns `ConfigNotFound` if versioning is no longer enabled, or the storage
/// error from reading or writing the bucket generation.
pub async fn update_versioned_bucket_replication(
    bucket: &str,
    data: Vec<u8>,
    expected_incarnation: Option<Uuid>,
) -> Result<OffsetDateTime> {
    use super::metadata::{BUCKET_REPLICATION_CONFIG, BUCKET_VERSIONING_CONFIG};

    update_config_with_expected(bucket, BUCKET_REPLICATION_CONFIG, expected_incarnation, |current| {
        if let Some(raw_len) = current.xml_config_unreadable_len(BUCKET_VERSIONING_CONFIG) {
            return Err(unreadable_config_error(bucket, BUCKET_VERSIONING_CONFIG, raw_len));
        }
        if !current
            .versioning_config
            .as_ref()
            .is_some_and(|config| config.status.as_deref() == Some("Enabled"))
        {
            return Err(Error::ConfigNotFound);
        }
        Ok(data)
    })
    .await
}

#[cfg(test)]
pub(crate) async fn mutate_managed_bucket_config_in(
    ctx: &crate::runtime::instance::InstanceContext,
    expected_store_id: Uuid,
    identity: &crate::storage_api_contracts::bucket::BucketHandle,
    mutation: crate::storage_api_contracts::bucket::ManagedBucketConfigMutation,
) -> Result<OffsetDateTime> {
    match mutate_managed_bucket_config_in_with_precheck(ctx, expected_store_id, identity, mutation, |_| async {
        Ok::<(), std::convert::Infallible>(())
    })
    .await
    {
        Ok(updated) => Ok(updated),
        Err(crate::storage_api_contracts::bucket::ManagedBucketPrecheckError::Precheck(never)) => match never {},
        Err(crate::storage_api_contracts::bucket::ManagedBucketPrecheckError::Storage(error)) => Err(error),
    }
}

pub(crate) fn mutate_managed_bucket_config_in_with_precheck<'a, P, PFut, E>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    expected_store_id: Uuid,
    identity: &'a crate::storage_api_contracts::bucket::BucketHandle,
    mutation: crate::storage_api_contracts::bucket::ManagedBucketConfigMutation,
    precheck: P,
) -> BoxFuture<'a, std::result::Result<OffsetDateTime, crate::storage_api_contracts::bucket::ManagedBucketPrecheckError<E, Error>>>
where
    P: FnOnce(&BucketMetadata) -> PFut + Send + 'a,
    PFut: Future<Output = std::result::Result<(), E>> + Send + 'a,
    E: Send + 'a,
{
    Box::pin(async move {
        use crate::storage_api_contracts::bucket::{BucketKind, ManagedBucketPrecheckError};

        let sys = require_bucket_metadata_sys_in(ctx).map_err(ManagedBucketPrecheckError::Storage)?;
        let metadata_sys = sys.read().await.clone();
        let store = metadata_sys
            .object_store_if_live()
            .ok_or(ManagedBucketPrecheckError::Storage(Error::PreconditionFailed))?;
        if expected_store_id.is_nil() || store.id != expected_store_id || identity.kind() != BucketKind::Vector {
            return Err(ManagedBucketPrecheckError::Storage(Error::PreconditionFailed));
        }
        let bucket = identity.storage_bucket_id().as_str();
        // Lock order: lifecycle read, metadata transaction write, then metadata namespace.
        // Pin this instance through every acquisition and the complete metadata save.
        let lifecycle_guard = store
            .acquire_bucket_lifecycle_read_lock(bucket)
            .await
            .map_err(ManagedBucketPrecheckError::Storage)?;
        let transaction_guard = await_bucket_namespace_operation(
            Some(&lifecycle_guard),
            bucket,
            "managed bucket config transaction acquisition",
            acquire_transaction_lock_for_store(store.clone(), bucket, "managed_bucket_config_update"),
        )
        .await
        .map_err(ManagedBucketPrecheckError::Storage)?;
        let incarnation_id = validate_bucket_metadata_guard_incarnation(
            &metadata_sys,
            bucket,
            Some(identity.incarnation().as_uuid()),
            &lifecycle_guard,
            &transaction_guard,
        )
        .await
        .map_err(ManagedBucketPrecheckError::Storage)?;
        let guard = BucketMetadataMutationGuard {
            bucket: bucket.to_owned(),
            incarnation_id,
            lifecycle_guard,
            transaction_guard,
        };
        let current_store = sys
            .read()
            .await
            .object_store_if_live()
            .ok_or(ManagedBucketPrecheckError::Storage(Error::PreconditionFailed))?;
        if current_store.id != expected_store_id {
            return Err(ManagedBucketPrecheckError::Storage(Error::PreconditionFailed));
        }
        mutate_managed_bucket_config_under_guard_with_precheck(&metadata_sys, &guard, identity, mutation, precheck).await
    })
}

#[cfg(test)]
async fn mutate_managed_bucket_config_under_guard(
    metadata_sys: &BucketMetadataSys,
    guard: &BucketMetadataMutationGuard,
    identity: &crate::storage_api_contracts::bucket::BucketHandle,
    mutation: crate::storage_api_contracts::bucket::ManagedBucketConfigMutation,
) -> Result<OffsetDateTime> {
    match mutate_managed_bucket_config_under_guard_with_precheck(metadata_sys, guard, identity, mutation, |_| async {
        Ok::<(), std::convert::Infallible>(())
    })
    .await
    {
        Ok(updated) => Ok(updated),
        Err(crate::storage_api_contracts::bucket::ManagedBucketPrecheckError::Precheck(never)) => match never {},
        Err(crate::storage_api_contracts::bucket::ManagedBucketPrecheckError::Storage(error)) => Err(error),
    }
}

async fn mutate_managed_bucket_config_under_guard_with_precheck<P, PFut, E>(
    metadata_sys: &BucketMetadataSys,
    guard: &BucketMetadataMutationGuard,
    identity: &crate::storage_api_contracts::bucket::BucketHandle,
    mutation: crate::storage_api_contracts::bucket::ManagedBucketConfigMutation,
    precheck: P,
) -> std::result::Result<OffsetDateTime, crate::storage_api_contracts::bucket::ManagedBucketPrecheckError<E, Error>>
where
    P: FnOnce(&BucketMetadata) -> PFut + Send,
    PFut: Future<Output = std::result::Result<(), E>> + Send,
    E: Send,
{
    use crate::storage_api_contracts::bucket::{ManagedBucketConfigMutation, ManagedBucketPrecheckError};

    let bucket = identity.storage_bucket_id().as_str();
    guard.ensure_valid(bucket).map_err(ManagedBucketPrecheckError::Storage)?;
    let config_file = match &mutation {
        ManagedBucketConfigMutation::PutPolicy { .. } | ManagedBucketConfigMutation::DeletePolicy => {
            super::metadata::BUCKET_POLICY_CONFIG
        }
        ManagedBucketConfigMutation::Tag { .. } | ManagedBucketConfigMutation::Untag { .. } => BUCKET_TAGGING_CONFIG,
    };
    let expected_incarnation_id = guard.incarnation_id;
    let outcome = await_bucket_namespace_operation(
        Some(&guard.lifecycle_guard),
        bucket,
        "managed bucket config mutation",
        await_bucket_namespace_operation(
            Some(&guard.transaction_guard),
            bucket,
            "managed bucket config mutation transaction",
            async {
                let mut bm = BucketMetadataSys::load_bucket_metadata_for_update(metadata_sys.object_store(), bucket, true)
                    .boxed()
                    .await?;
                if !bm.bucket_incarnation_sidecar || bm.bucket_incarnation_id != expected_incarnation_id {
                    return Err(Error::BucketNotFound(bucket.to_string()));
                }
                if let Some(raw_len) = bm.xml_config_unreadable_len(config_file) {
                    return Err(unreadable_config_error(bucket, config_file, raw_len));
                }
                bm.validate_managed_authoritative_configs()?;
                bm.validate_bucket_handle(identity)?;

                if let Err(error) = precheck(&bm).await {
                    return Ok(Err(error));
                }

                let data = bm.managed_config_mutation_data(mutation)?;
                let updated = bm.update_config(config_file, data)?;
                metadata_sys.save(bm).boxed().await?;
                Ok(Ok(updated))
            }
            .boxed(),
        ),
    )
    .await
    .map_err(ManagedBucketPrecheckError::Storage)?;
    guard.ensure_valid(bucket).map_err(ManagedBucketPrecheckError::Storage)?;
    outcome.map_err(ManagedBucketPrecheckError::Precheck)
}

async fn update_config_with_expected<F>(
    bucket: &str,
    config_file: &str,
    expected_incarnation_id: Option<Uuid>,
    mutate: F,
) -> Result<OffsetDateTime>
where
    F: FnOnce(&BucketMetadata) -> Result<Vec<u8>> + Send,
{
    let sys = get_bucket_metadata_sys()?;
    let guard = acquire_config_write_guard_for_incarnation(sys.clone(), bucket, expected_incarnation_id)
        .boxed()
        .await?;
    let (updated, ()) = update_config_with_guard(sys, &guard, config_file, |metadata| Ok((mutate(metadata)?, ())))
        .boxed()
        .await?;
    Ok(updated)
}

async fn update_config_with_guard<F, T>(
    sys: Arc<RwLock<BucketMetadataSys>>,
    guard: &BucketMetadataMutationGuard,
    config_file: &str,
    mutate: F,
) -> Result<(OffsetDateTime, T)>
where
    F: FnOnce(&BucketMetadata) -> Result<(Vec<u8>, T)> + Send,
    T: Send,
{
    let (updated, _quota_activation) =
        edit_with_guard(sys, guard, |metadata| edit_config(metadata, &guard.bucket, config_file, mutate))
            .boxed()
            .await?;
    Ok(updated)
}

/// Load the metadata, let `edit` change it, and store it, all under `guard`. Nothing is stored if `edit` fails.
async fn edit_with_guard<F, T>(sys: Arc<RwLock<BucketMetadataSys>>, guard: &BucketMetadataMutationGuard, edit: F) -> Result<T>
where
    F: FnOnce(&mut BucketMetadata) -> Result<T> + Send,
    T: Send,
{
    let bucket = &guard.bucket;
    guard.ensure_valid(bucket)?;
    let metadata_sys = sys.read().await.clone();
    let updated = await_bucket_namespace_operation(
        Some(&guard.lifecycle_guard),
        bucket,
        "bucket config read-modify-write",
        await_bucket_namespace_operation(
            Some(&guard.transaction_guard),
            bucket,
            "bucket config read-modify-write transaction",
            metadata_sys.edit_checked(bucket, edit, guard.incarnation_id).boxed(),
        ),
    )
    .await?;
    guard.ensure_valid(bucket)?;
    Ok(updated)
}

fn swift_manages_bucket_tags(tagging: &Tagging) -> bool {
    tagging
        .tag_set
        .iter()
        .any(|tag| tag.key.as_deref() == Some(super::metadata::SWIFT_TAGGING_MARKER) && tag.value.as_deref() == Some("1"))
}

/// Read the S3 tag set while keeping Swift's internal tags private.
pub async fn get_s3_tagging_config(bucket: &str) -> Result<(Tagging, OffsetDateTime)> {
    let (tagging, updated) = get_tagging_config(bucket).await?;
    Ok((s3_tagging(tagging), updated))
}

fn s3_tagging(mut tagging: Tagging) -> Tagging {
    if swift_manages_bucket_tags(&tagging) {
        tagging.tag_set.retain(|tag| {
            !tag.key
                .as_deref()
                .is_some_and(super::metadata::is_swift_bucket_metadata_tag_key)
        });
    }
    tagging
}

/// Replace or clear S3 tags atomically while retaining Swift metadata.
///
/// The expected incarnation, when present, is checked under the bucket
/// lifecycle and metadata guards. A failed write leaves the previous config
/// intact. Repeated writes replace the same S3 set.
pub fn update_s3_tagging_config(
    bucket: &str,
    tagging: Option<Tagging>,
    expected_incarnation_id: Option<Uuid>,
) -> BoxFuture<'_, Result<OffsetDateTime>> {
    Box::pin(async move {
        let tags = validated_s3_tags(bucket, tagging)?;
        update_config_with_expected(bucket, BUCKET_TAGGING_CONFIG, expected_incarnation_id, |metadata| {
            merge_s3_tags(metadata, tags)
        })
        .await
    })
}

/// Replace one config by what `mutate` makes of the loaded metadata. The activation has to live until that is stored.
fn edit_config<F, T>(
    metadata: &mut BucketMetadata,
    bucket: &str,
    config_file: &str,
    mutate: F,
) -> Result<((OffsetDateTime, T), Option<crate::services::notification_sys::ShardedQuotaActivation>)>
where
    F: FnOnce(&BucketMetadata) -> Result<(Vec<u8>, T)>,
{
    // `mutate` would see an unreadable config as absent and rebuild it
    // from nothing; persisting that destroys the only copy of the stored
    // bytes. Only the rewritten config is checked: `update_config` carries
    // every other raw config through unchanged.
    if let Some(raw_len) = metadata.xml_config_unreadable_len(config_file) {
        return Err(unreadable_config_error(bucket, config_file, raw_len));
    }

    let (data, result) = mutate(metadata)?;
    let quota_activation = BucketMetadataSys::validate_quota_protocol_update(metadata, bucket, config_file, &data)?;
    let updated = metadata.update_config(config_file, data)?;
    Ok(((updated, result), quota_activation))
}

/// The time of the stored config if that stays although another site sends `data` with the time `updated_at`.
///
/// Two sites can give different edits the same time, see [`super::metadata::local_edit_stamp`]. Each of them then receives the
/// edit of the other one, so the content decides, by a rule that has the same result on every site.
fn overruling_config_stamp(
    metadata: &BucketMetadata,
    config_file: &str,
    data: &[u8],
    updated_at: OffsetDateTime,
) -> Option<OffsetDateTime> {
    use std::cmp::Ordering;

    let (stored, stored_at) = metadata.replicated_config(config_file)?;
    let stored_stays = match updated_at.cmp(&stored_at) {
        // A config that was never set carries the time of the bucket.
        Ordering::Less => stored_at != metadata.created,
        Ordering::Equal => replicated_config_rank(config_file, stored) > replicated_config_rank(config_file, data),
        Ordering::Greater => false,
    };
    stored_stays.then_some(stored_at)
}

/// The order of configs that have the same time. What cannot be read comes first, so that a readable config repairs it, then a
/// removed config, then the others by their content.
///
/// The stored bytes of one edit differ between sites: a policy stays as its author wrote it, but it is parsed on its way to the
/// peers, and the Swift tags of a bucket stay on their site.
fn replicated_config_rank(config_file: &str, data: &[u8]) -> (u8, Vec<u8>) {
    use super::metadata::{
        BUCKET_POLICY_CONFIG, BUCKET_QUOTA_CONFIG_FILE, BUCKET_SSECONFIG, BUCKET_VERSIONING_CONFIG, OBJECT_LOCK_CONFIG,
    };
    use super::utils::{BucketConfigXml, deserialize, serialize};

    fn xml<T: BucketConfigXml>(data: &[u8]) -> Option<Vec<u8>> {
        serialize(&deserialize::<T>(data).ok()?).ok()
    }

    let content = match config_file {
        _ if data.is_empty() => Some(Vec::new()),
        BUCKET_POLICY_CONFIG => BucketPolicy::from_stored_json(data)
            .and_then(|_| serde_json::from_slice(data))
            .map(|mut document| {
                BucketPolicy::normalize_cors_actions(&mut document);
                rustfs_policy::policy::canonical_policy_json(document)
            })
            .ok(),
        BUCKET_QUOTA_CONFIG_FILE => BucketQuota::unmarshal(data).and_then(|quota| quota.marshal_msg()).ok(),
        BUCKET_TAGGING_CONFIG => deserialize::<Tagging>(data).ok().and_then(|tagging| {
            let tagging = s3_tagging(tagging);
            if tagging.tag_set.is_empty() {
                Some(Vec::new())
            } else {
                serialize(&tagging).ok()
            }
        }),
        BUCKET_VERSIONING_CONFIG => xml::<VersioningConfiguration>(data),
        OBJECT_LOCK_CONFIG => xml::<ObjectLockConfiguration>(data),
        BUCKET_SSECONFIG => xml::<ServerSideEncryptionConfiguration>(data),
        BUCKET_CORS_CONFIG => xml::<CORSConfiguration>(data),
        _ => Some(data.to_vec()),
    };
    match content {
        None => (0, data.to_vec()),
        Some(content) if content.is_empty() => (1, content),
        Some(content) => (2, content),
    }
}

fn validated_s3_tags(bucket: &str, tagging: Option<Tagging>) -> Result<Vec<Tag>> {
    let tags = tagging.map(|tagging| tagging.tag_set).unwrap_or_default();
    let invalid = |message: &str| Error::InvalidArgument(bucket.to_owned(), String::new(), message.to_owned());
    if tags.len() > super::metadata::MAX_BUCKET_TAGS {
        return Err(invalid("Cannot have more than 50 tags per bucket"));
    }
    super::metadata::validate_tag_set_entries(&tags).map_err(invalid)?;
    Ok(tags)
}

fn merge_s3_tags(metadata: &BucketMetadata, tags: Vec<Tag>) -> Result<Vec<u8>> {
    let mut merged = metadata.tagging_config.clone().unwrap_or_default();
    if swift_manages_bucket_tags(&merged) {
        if tags.iter().any(|tag| {
            tag.key
                .as_deref()
                .is_some_and(super::metadata::is_swift_bucket_metadata_tag_key)
        }) {
            return Err(Error::InvalidArgument(
                metadata.name.clone(),
                String::new(),
                "Tag key is reserved for Swift metadata on this bucket".to_owned(),
            ));
        }
        merged.tag_set.retain(|tag| {
            tag.key
                .as_deref()
                .is_some_and(super::metadata::is_swift_bucket_metadata_tag_key)
        });
    } else {
        merged.tag_set.clear();
    }
    merged.tag_set.extend(tags);
    if merged.tag_set.is_empty() {
        Ok(Vec::new())
    } else {
        super::utils::serialize(&merged).map_err(Error::other)
    }
}

/// Acquire a bucket's metadata transaction lock, held across a whole
/// read-modify-write of its metadata file.
///
/// Every config write loads the entire [`BucketMetadata`] blob, replaces one
/// field, and saves the whole thing back. The namespace locks inside
/// `read_config`/`save_config` are taken and released separately, so they do
/// not span that cycle: two nodes updating *different* config files of one
/// bucket both load the same blob, each set their own field, and the later
/// save drops the other's — with both clients already told 2xx. This is not
/// last-writer-wins on one document; an orthogonal config silently vanishes.
///
/// So the lock is per bucket, not per config file: a per-file key would let
/// exactly that pair run concurrently.
///
/// Callers that hold this guard must use [`update_under_transaction_lock`]
/// rather than [`update`] — see that function.
pub fn acquire_bucket_metadata_transaction_lock(bucket: &str) -> BoxFuture<'_, Result<BucketMetadataMutationGuard>> {
    Box::pin(async move { acquire_config_write_guard(get_bucket_metadata_sys()?, bucket).await })
}

/// Acquire the bucket transaction lock only if its incarnation still matches.
pub fn acquire_bucket_metadata_transaction_lock_for_incarnation(
    bucket: &str,
    expected_incarnation_id: Uuid,
) -> BoxFuture<'_, Result<BucketMetadataMutationGuard>> {
    Box::pin(async move {
        acquire_config_write_guard_for_incarnation(get_bucket_metadata_sys()?, bucket, Some(expected_incarnation_id)).await
    })
}

pub(crate) fn acquire_bucket_metadata_transaction_lock_in<'a>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    bucket: &'a str,
) -> BoxFuture<'a, Result<rustfs_lock::NamespaceLockGuard>> {
    Box::pin(async move { acquire_transaction_lock_with_sys(&bucket_metadata_sys_of(ctx)?, bucket).await })
}

pub(crate) fn acquire_bucket_metadata_transaction_read_lock_in<'a>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    bucket: &'a str,
) -> BoxFuture<'a, Result<rustfs_lock::NamespaceLockGuard>> {
    acquire_bucket_metadata_transaction_read_lock_in_for_purpose(ctx, bucket, "bucket_metadata_read")
}

pub(crate) fn acquire_bucket_metadata_transaction_read_lock_in_for_purpose<'a>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    bucket: &'a str,
    op: &'static str,
) -> BoxFuture<'a, Result<rustfs_lock::NamespaceLockGuard>> {
    Box::pin(async move {
        let sys = bucket_metadata_sys_of(ctx)?;
        let api = sys.read().await.object_store();
        acquire_metadata_transaction_guard(api, bucket, op, rustfs_lock::LockType::Shared).await
    })
}

/// Readers already holding an Object Lock snapshot must share its guard:
/// a fresh read acquisition can queue behind a writer waiting for that snapshot.
pub(crate) async fn acquire_bucket_metadata_transaction_read_lock_for_options_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
    opts: &ObjectOptions,
    op: &'static str,
) -> Result<Arc<rustfs_lock::NamespaceLockGuard>> {
    if let Some(snapshot) = opts.object_lock_config_snapshot.as_ref() {
        let store = object_store_in(ctx).await?;
        return snapshot
            .metadata_transaction_guard_for(store.id, bucket, opts.expected_bucket_incarnation_id)
            .ok_or_else(|| {
                Error::other("Object Lock snapshot does not hold a valid metadata transaction fence for this bucket")
            });
    }
    Ok(Arc::new(
        acquire_bucket_metadata_transaction_read_lock_in_for_purpose(ctx, bucket, op).await?,
    ))
}

async fn acquire_transaction_lock_with_sys(
    sys: &Arc<RwLock<BucketMetadataSys>>,
    bucket: &str,
) -> Result<rustfs_lock::NamespaceLockGuard> {
    acquire_transaction_lock_with_sys_for_purpose(sys, bucket, "bucket_metadata_transaction_write").await
}

async fn acquire_transaction_lock_with_sys_for_purpose(
    sys: &Arc<RwLock<BucketMetadataSys>>,
    bucket: &str,
    op: &'static str,
) -> Result<rustfs_lock::NamespaceLockGuard> {
    // Resolve the store under a short-lived read guard: this runs before the
    // write guard in `acquire_config_write_guards`, and must not still hold a
    // read guard when the namespace lock is awaited.
    let api = sys.read().await.object_store();
    acquire_transaction_lock_for_store(api, bucket, op).await
}

pub(crate) fn acquire_transaction_lock_for_store<'a>(
    api: Arc<ECStore>,
    bucket: &'a str,
    op: &'static str,
) -> BoxFuture<'a, Result<rustfs_lock::NamespaceLockGuard>> {
    Box::pin(async move {
        let lock = api
            .new_ns_lock(RUSTFS_META_BUCKET, &bucket_metadata_transaction_lock_key(bucket))
            .await?;
        let timeout = crate::set_disk::get_lock_acquire_timeout();
        let mut attempt = ObjectLockAttempt::start(
            op,
            RUSTFS_META_BUCKET,
            &bucket_metadata_transaction_lock_key(bucket),
            None,
            &lock,
            "write",
            timeout,
        );
        let acquire = lock.get_write_lock(timeout);
        #[cfg(any(test, feature = "test-util"))]
        {
            tokio::pin!(acquire);
            let mut notified = false;
            let result = futures::future::poll_fn(|cx| match std::future::Future::poll(acquire.as_mut(), cx) {
                std::task::Poll::Pending => {
                    if !notified {
                        notify_config_write_lock_attempt(bucket);
                        notified = true;
                    }
                    std::task::Poll::Pending
                }
                std::task::Poll::Ready(result) => std::task::Poll::Ready(result),
            })
            .await;
            attempt.observe_acquisition(&result);
            Ok(result?)
        }
        #[cfg(not(any(test, feature = "test-util")))]
        {
            let result = acquire.await;
            attempt.observe_acquisition(&result);
            Ok(result?)
        }
    })
}

pub(crate) fn acquire_metadata_transaction_guard<'a>(
    api: Arc<ECStore>,
    bucket: &'a str,
    op: &'static str,
    lock_type: rustfs_lock::LockType,
) -> BoxFuture<'a, Result<rustfs_lock::NamespaceLockGuard>> {
    Box::pin(async move {
        let object = bucket_metadata_transaction_lock_key(bucket);
        let lock = api.new_ns_lock(RUSTFS_META_BUCKET, &object).await?;
        let timeout = crate::set_disk::get_lock_acquire_timeout();
        let mode = match lock_type {
            rustfs_lock::LockType::Shared => "read",
            rustfs_lock::LockType::Exclusive => "write",
        };
        let mut attempt = ObjectLockAttempt::start(op, RUSTFS_META_BUCKET, &object, None, &lock, mode, timeout);
        let result = match lock_type {
            // The proof lets an authoritative read be reused while no config
            // writer took the write lock (see `BucketAuthorityFence`).
            rustfs_lock::LockType::Shared if bucket_metadata_distributed_cache_enabled() => {
                lock.get_read_lock_with_cache_fence(timeout).await
            }
            rustfs_lock::LockType::Shared => lock.get_read_lock(timeout).await,
            rustfs_lock::LockType::Exclusive => lock.get_write_lock(timeout).await,
        };
        attempt.observe_acquisition(&result);
        Ok(result?)
    })
}

/// The lock resource name is deliberately still the `bucket-targets` one it
/// had when only replication-target writes took it. The key is what nodes
/// agree on, so renaming it would leave a mixed-version cluster with two
/// disjoint keys — and old and new nodes would stop excluding each other on
/// the very writes that are serialized today.
pub(crate) fn bucket_metadata_transaction_lock_key(bucket: &str) -> String {
    format!("bucket-targets/{bucket}/transaction.lock")
}

/// Lightweight authorization snapshot derived from a single authoritative bucket metadata lookup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BucketAuthzSnapshot {
    pub has_policy: bool,
    pub table_bucket_enabled: bool,
}

pub async fn get_bucket_policy(bucket: &str) -> Result<(BucketPolicy, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await.clone();

    bucket_meta_sys.get_bucket_policy(bucket).await
}

/// Returns the raw JSON string of the bucket policy as originally stored.
/// This preserves the exact format of the policy document as it was PUT.
pub async fn get_bucket_policy_raw(bucket: &str) -> Result<(String, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await.clone();

    bucket_meta_sys.get_bucket_policy_raw(bucket).await
}

#[allow(
    dead_code,
    reason = "global wrapper for BucketMetadataSys::get_bucket_acl_config (backlog#1823)"
)]
pub async fn get_bucket_acl_config(bucket: &str) -> Result<(String, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_bucket_acl_config(bucket).await
}

/// The bucket's durability override config (if any) with its update time.
///
/// `Ok((None, ..))` means the bucket has no override and follows the global
/// durability mode.
pub async fn get_durability_config(
    bucket: &str,
) -> Result<(Option<crate::bucket::durability::BucketDurabilityConfig>, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    let (bm, _) = bucket_meta_sys.get_config(bucket).await?;
    Ok((bm.durability_config(), bm.durability_config_updated_at))
}

/// The bucket's ETag algorithm config with its update time. `Ok((None, ..))`
/// means the bucket keeps MD5 ETags.
pub async fn get_etag_config(bucket: &str) -> Result<(Option<crate::bucket::etag::BucketEtagConfig>, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    let (bm, _) = bucket_meta_sys.get_config(bucket).await?;
    Ok((bm.etag_config(), bm.etag_config_updated_at))
}

/// The bucket's on-demand migration config with its update time, or
/// `Ok(None)` when the bucket has none. Bytes are opaque to the metadata owner.
pub async fn get_on_demand_migration_config(bucket: &str) -> Result<Option<(Vec<u8>, OffsetDateTime)>> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_on_demand_migration_config(bucket).await
}

/// Resolve opaque configuration from the store's own metadata system.
pub async fn get_on_demand_migration_config_in(api: &ECStore, bucket: &str) -> Result<Option<(Vec<u8>, OffsetDateTime)>> {
    let sys = bucket_metadata_sys_of(&api.ctx)?;
    let lock = sys.read().await;
    lock.get_on_demand_migration_config(bucket).await
}

pub async fn get_quota_config(bucket: &str) -> Result<(BucketQuota, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_quota_config(bucket).await
}

pub async fn get_bucket_targets_config(bucket: &str) -> Result<BucketTargets> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_bucket_targets_config(bucket).await
}

pub async fn get_cors_config(bucket: &str) -> Result<(CORSConfiguration, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_cors_config(bucket).await
}

pub async fn get_tagging_config(bucket: &str) -> Result<(Tagging, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_tagging_config(bucket).await
}

/// Resolve a bucket's tagging config with authoritative lazy loading.
///
/// Returns `Ok(None)` only when authoritative bucket metadata proves the bucket
/// has no tagging config. Missing/fabricated metadata and unreadable persisted
/// tagging return an error so callers can fail closed instead of treating the
/// bucket as untagged.
pub async fn get_authoritative_tagging_config(bucket: &str) -> Result<Option<Tagging>> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await.clone();

    bucket_meta_sys.get_authoritative_tagging_config(bucket).await
}

pub async fn get_public_access_block_config(bucket: &str) -> Result<(PublicAccessBlockConfiguration, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_public_access_block_config(bucket).await
}

pub async fn get_lifecycle_config(bucket: &str) -> Result<(PersistedLifecycleConfiguration, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_lifecycle_config(bucket).await
}

/// Resolves non-empty standard and hourly lifecycle rules for object expiration prediction in one
/// bucket-metadata lookup, avoiding `ConfigNotFound` error construction and duplicate `RwLock`
/// reads when no lifecycle policy is configured.
///
/// Absent or reserved bucket metadata resolves to `Ok((None, None))`. Unreadable or invalid
/// persisted standard lifecycle XML propagates `Err`, while hourly sidecar read failures degrade
/// to `None`.
pub async fn get_expiration_lifecycle_configs(
    bucket: &str,
) -> Result<(
    Option<PersistedLifecycleConfiguration>,
    Option<Arc<rustfs_lifecycle::HourlyLifecycleConfiguration>>,
)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_expiration_lifecycle_configs(bucket).await
}

pub async fn get_sse_config(bucket: &str) -> Result<(ServerSideEncryptionConfiguration, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_sse_config(bucket).await
}

pub async fn get_object_lock_config(bucket: &str) -> Result<(ObjectLockConfiguration, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await.clone();

    bucket_meta_sys.get_object_lock_config(bucket).await
}

pub async fn get_object_lock_config_state(bucket: &str) -> Result<ObjectLockConfigState> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await.clone();

    bucket_meta_sys.get_object_lock_config_state(bucket).await
}

/// Read Object Lock state from authoritative bucket metadata.
///
/// `Ok(None)` means the bucket is confirmed missing. An existing bucket with
/// no Object Lock configuration returns `Some(ConfirmedAbsent)`.
///
/// # Errors
///
/// Returns storage, migration, or validation errors when the state cannot be read.
pub async fn find_object_lock_config_state(bucket: &str) -> Result<Option<ObjectLockConfigState>> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await.clone();

    match bucket_meta_sys.find_object_lock_config_state(bucket).await {
        Err(Error::BucketNotFound(name)) if name == bucket => Ok(None),
        result => result,
    }
}

pub(crate) async fn get_object_lock_config_state_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
) -> Result<ObjectLockConfigState> {
    let bucket_meta_sys_lock = bucket_metadata_sys_of(ctx)?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await.clone();

    bucket_meta_sys.get_object_lock_config_state(bucket).await
}

/// Re-read the Object Lock state and bucket incarnation from the same
/// authoritative metadata blob while the caller holds the transaction lock.
#[cfg(all(test, feature = "test-util"))]
pub(crate) async fn get_object_lock_config_and_incarnation_from_disk_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
) -> Result<(ObjectLockConfigState, Uuid, OffsetDateTime)> {
    get_object_lock_config_and_incarnation_from_disk_with_guard_in(ctx, bucket, None, None).await
}

/// Bucket deletion already owns the namespace/lifecycle fences. Reuse its
/// live guard rather than recursively acquiring the bucket namespace lock.
/// The caller must also hold the metadata transaction read lock. On a
/// distributed deployment, `fence` lets the read reuse an earlier one made
/// under the same lock proofs.
pub(crate) async fn get_object_lock_config_and_incarnation_from_disk_with_guard_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
    guard: Option<&rustfs_lock::NamespaceLockGuard>,
    fence: Option<&BucketAuthorityFence>,
) -> Result<(ObjectLockConfigState, Uuid, OffsetDateTime)> {
    get_delete_config_from_disk_in(ctx, bucket, guard, fence, None).await
}

#[allow(clippy::type_complexity)]
pub(crate) async fn get_object_lock_and_quota_config_from_disk_with_guard_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
    guard: Option<&rustfs_lock::NamespaceLockGuard>,
    fence: Option<&BucketAuthorityFence>,
) -> Result<(
    ObjectLockConfigState,
    Uuid,
    OffsetDateTime,
    std::result::Result<(Option<BucketQuota>, Uuid, OffsetDateTime), String>,
)> {
    let (state, incarnation_id, updated_at, quota_res) =
        get_delete_and_quota_config_from_disk_in(ctx, bucket, guard, fence, None, true).await?;
    Ok((
        state,
        incarnation_id,
        updated_at,
        quota_res.unwrap_or(Ok((None, incarnation_id, updated_at))),
    ))
}

/// Validate queued expiration against the same fresh metadata used for Object
/// Lock admission. The caller holds the transaction read lock through commit,
/// so a successful lifecycle update cannot be followed by an old-policy delete.
pub(crate) async fn get_delete_config_from_disk_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
    guard: Option<&rustfs_lock::NamespaceLockGuard>,
    fence: Option<&BucketAuthorityFence>,
    expiry_policy: Option<&rustfs_lifecycle::ExpiryPolicySnapshot>,
) -> Result<(ObjectLockConfigState, Uuid, OffsetDateTime)> {
    let (state, incarnation_id, updated_at, _) =
        get_delete_and_quota_config_from_disk_in(ctx, bucket, guard, fence, expiry_policy, false).await?;
    Ok((state, incarnation_id, updated_at))
}

#[allow(clippy::type_complexity)]
async fn get_delete_and_quota_config_from_disk_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
    guard: Option<&rustfs_lock::NamespaceLockGuard>,
    fence: Option<&BucketAuthorityFence>,
    expiry_policy: Option<&rustfs_lifecycle::ExpiryPolicySnapshot>,
    include_quota: bool,
) -> Result<(
    ObjectLockConfigState,
    Uuid,
    OffsetDateTime,
    Option<std::result::Result<(Option<BucketQuota>, Uuid, OffsetDateTime), String>>,
)> {
    let bucket_meta_sys_lock = bucket_metadata_sys_of(ctx)?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await.clone();

    let authority = match guard {
        Some(guard) => {
            bucket_meta_sys
                .read_authoritative_metadata_from_disk_under_guard(bucket, guard, fence)
                .await?
        }
        None => {
            bucket_meta_sys
                .read_authoritative_metadata_from_disk_under_transaction_lock(bucket)
                .await?
        }
    };
    match &authority {
        BucketMetadataAuthority::Authoritative(metadata)
            if metadata.bucket_incarnation_sidecar && !metadata.bucket_incarnation_id.is_nil() =>
        {
            if let Some(expected) = expiry_policy {
                // Validate the policy that authorized this event. The scanner
                // skips unrelated standard policies when it walks an hourly prefix.
                if let Some(revision) = expected.hourly_revision() {
                    let current =
                        hourly_lifecycle::read_config(bucket_meta_sys.object_store(), bucket, metadata.bucket_incarnation_id)
                            .await?;
                    if current.revision != revision {
                        return Err(Error::PreconditionFailed);
                    }
                } else {
                    let raw = &metadata.lifecycle_config_xml;
                    let current = (!raw.is_empty())
                        .then(|| super::utils::deserialize::<PersistedLifecycleConfiguration>(raw))
                        .transpose()
                        .map_err(|_| unreadable_config_error(bucket, BUCKET_LIFECYCLE_CONFIG, raw.len()))?;
                    if !expected.matches_configuration(current.as_ref()) {
                        return Err(Error::PreconditionFailed);
                    }
                }
            }
            let object_lock_config_updated_at = metadata.object_lock_config_updated_at;
            let state = object_lock_config_state_from_authoritative_metadata(metadata)?;
            let incarnation_id = metadata.bucket_incarnation_id;
            let quota_res = include_quota
                .then(|| quota_config_and_incarnation_from_authority(bucket, authority).map_err(|err| err.to_string()));
            Ok((state, incarnation_id, object_lock_config_updated_at, quota_res))
        }
        BucketMetadataAuthority::Authoritative(_) => {
            Err(Error::other(format!("bucket incarnation metadata is not authoritative: {bucket}")))
        }
        BucketMetadataAuthority::MissingBucket => Err(Error::BucketNotFound(bucket.to_string())),
        BucketMetadataAuthority::Fabricated => {
            Err(Error::other(format!("bucket Object Lock metadata is not authoritative: {bucket}")))
        }
    }
}

/// Inspect all migration-relevant settings while the caller holds an Object Lock
/// snapshot's lifecycle and metadata transaction guards. Cached settings are not
/// sufficient to authorize a direct storage writer that cannot apply S3 defaults.
pub(crate) fn integrity_migration_metadata_in<'a>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    bucket: &'a str,
) -> BoxFuture<'a, Result<Arc<BucketMetadata>>> {
    Box::pin(async move {
        let sys = bucket_metadata_sys_of(ctx)?.read().await.clone();
        match sys
            .read_authoritative_metadata_from_disk_under_transaction_lock(bucket)
            .await?
        {
            BucketMetadataAuthority::Authoritative(metadata)
                if metadata.bucket_incarnation_sidecar && !metadata.bucket_incarnation_id.is_nil() =>
            {
                let mut metadata = Arc::unwrap_or_clone(metadata);
                metadata.parse_all_configs()?;
                Ok(Arc::new(metadata))
            }
            BucketMetadataAuthority::MissingBucket => Err(Error::BucketNotFound(bucket.to_string())),
            _ => Err(Error::other("migration requires authoritative bucket metadata")),
        }
    })
}

#[derive(Clone, Copy)]
enum UncommittedBucket {
    Reject,
    OmitFromListing,
}

fn read_scoped_authority<'a>(
    store: &'a Arc<ECStore>,
    bucket: &'a str,
    operation: &'static str,
) -> BoxFuture<'a, Result<BucketMetadataAuthority>> {
    read_scoped_authority_with(store, bucket, operation, UncommittedBucket::Reject)
}

/// Admin snapshots must never fall back to another instance's process store.
fn read_scoped_authority_with<'a>(
    store: &'a Arc<ECStore>,
    bucket: &'a str,
    operation: &'static str,
    uncommitted: UncommittedBucket,
) -> BoxFuture<'a, Result<BucketMetadataAuthority>> {
    Box::pin(async move {
        // Keep the metadata store binding stable across a live topology cutover.
        let _topology_guard = store.ctx.bucket_topology_gate().read_owned().await;
        let sys = require_bucket_metadata_sys_in(&store.ctx)?.read().await.clone();
        let owner = sys.object_store_if_live().ok_or(Error::PreconditionFailed)?;
        if !Arc::ptr_eq(store, &owner) {
            return Err(Error::PreconditionFailed);
        }
        let transaction = acquire_metadata_transaction_guard(owner, bucket, operation, rustfs_lock::LockType::Shared).await?;
        let authority = sys.read_under_transaction_lock(bucket, uncommitted).await?;
        BucketMetadataSys::ensure_transaction_lock_held(bucket, &transaction)?;
        Ok(authority)
    })
}

pub(crate) fn read_scoped_quota_snapshot<'a>(
    store: &'a Arc<ECStore>,
    bucket: &'a str,
) -> BoxFuture<'a, Result<(Option<BucketQuota>, Uuid, OffsetDateTime)>> {
    Box::pin(async move {
        let authority = read_scoped_authority(store, bucket, "bucket_quota_read").await?;
        quota_config_and_incarnation_from_authority(bucket, authority)
    })
}

// The caller has decoded the persisted document. Edit the Status element in
// place so even fields the persistence decoder skips survive the write.
fn replace_versioning_xml_status(raw: &[u8], status: &str) -> Option<Vec<u8>> {
    use quick_xml::events::Event;

    let status_element = |root: &str| {
        let prefix = root.strip_suffix("VersioningConfiguration")?.as_bytes();
        Some([b"<", prefix, b"Status>", status.as_bytes(), b"</", prefix, b"Status>"].concat())
    };
    let mut reader = quick_xml::Reader::from_reader(raw);
    let mut depth = 0usize;
    loop {
        let offset = usize::try_from(reader.buffer_position()).ok()?;
        match reader.read_event().ok()? {
            Event::Empty(element) if depth == 0 => {
                let end = usize::try_from(reader.buffer_position()).ok()?;
                let name = element.name();
                let root = name.as_ref();
                return Some(
                    [
                        raw.get(..end.checked_sub(2)?)?,
                        b">",
                        &status_element(root)?,
                        b"</",
                        root.as_bytes(),
                        b">",
                        raw.get(end..)?,
                    ]
                    .concat(),
                );
            }
            Event::Start(element) if depth == 1 && element.local_name().as_ref() == "Status" => {
                let span = reader.read_to_end(element.name()).ok()?;
                let start = usize::try_from(span.start).ok()?;
                let end = usize::try_from(span.end).ok()?;
                return Some([raw.get(..start)?, status.as_bytes(), raw.get(end..)?].concat());
            }
            Event::Start(_) => depth += 1,
            Event::End(element) if depth == 1 => {
                return Some(
                    [
                        raw.get(..offset)?,
                        &status_element(element.name().as_ref())?,
                        raw.get(offset..)?,
                    ]
                    .concat(),
                );
            }
            Event::End(_) => depth = depth.checked_sub(1)?,
            Event::Eof => return None,
            _ => {}
        }
    }
}

/// One immutable settings revision. A confirmed missing bucket is retained so
/// its existence is disclosed only after the same bucket-level IAM decision.
pub struct BucketSettingsSnapshot {
    store: Arc<ECStore>,
    bucket: String,
    metadata: Option<Arc<BucketMetadata>>,
    policy: std::sync::OnceLock<std::result::Result<BucketPolicy, ()>>,
}

/// Durable evidence that a particular Admin v5 request committed its replication change.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicationRuleCommit {
    pub request: ReplicationRuleRequest,
    pub rule_id: String,
    pub target_arn: String,
    pub revision: OffsetDateTime,
}

/// Identifies a replication rule change within its authenticated caller's request namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicationRuleRequest {
    pub id: Uuid,
    pub caller_digest: [u8; 32],
}

const REPLICATION_RULE_COMMIT_KEY: &str = "x-rustfs-admin-v5-replication-rule-commit";

fn replication_targets_metadata(data: &[u8]) -> Result<serde_json::Map<String, serde_json::Value>> {
    if data.is_empty() {
        return Ok(serde_json::Map::new());
    }
    serde_json::from_slice(data).map_err(Error::other)
}

fn set_replication_rule_commit(metadata: &mut BucketMetadata, commit: &ReplicationRuleCommit) -> Result<()> {
    // Released writers round-trip this legacy JSON field, including when they
    // rewrite the rules or other bucket settings after a downgrade.
    let mut target_metadata = replication_targets_metadata(&metadata.bucket_targets_config_meta_json)?;
    let encoded = serde_json::to_string(commit).map_err(Error::other)?;
    target_metadata.insert(REPLICATION_RULE_COMMIT_KEY.to_owned(), serde_json::Value::String(encoded));
    metadata.bucket_targets_config_meta_json = serde_json::to_vec(&target_metadata).map_err(Error::other)?;
    Ok(())
}

/// Holds a bucket incarnation and its settings revision through a local commit.
pub struct BucketSettingsRevisionFence {
    transaction: rustfs_lock::NamespaceLockGuard,
    lifecycle: crate::store::BucketIncarnationFenceGuard,
    _topology: tokio::sync::OwnedRwLockReadGuard<()>,
}

/// Compatibility name for the migration checkpoint fence.
pub type BucketMigrationRevisionFence = BucketSettingsRevisionFence;

impl BucketSettingsRevisionFence {
    /// Check the held locks again after scheduling a blocking engine write.
    pub fn is_current(&self, store: &ECStore, bucket: &str) -> bool {
        !store.is_retired()
            && store.validate_bucket_incarnation_fence(&self.lifecycle, bucket).is_ok()
            && BucketMetadataSys::ensure_transaction_lock_held(bucket, &self.transaction).is_ok()
    }

    /// Propagate loss of either namespace lock into the checkpoint commit checks.
    pub fn attach_to_object_options(&self, opts: &mut ObjectOptions) {
        self.lifecycle.attach_to_object_options(opts);
        opts.add_namespace_lock_guard(&self.transaction);
    }
}

impl BucketSettingsSnapshot {
    /// Read without repairing or creating missing identity records.
    ///
    /// # Errors
    /// Refuses unverifiable identities and stores that no longer own the metadata.
    pub async fn read(store: Arc<ECStore>, bucket: &str) -> Result<Self> {
        let metadata = Self::settings_metadata(bucket, read_scoped_authority(&store, bucket, "bucket_settings_read").await?)?;
        Ok(Self::from_metadata(store, bucket, metadata))
    }

    /// Read a committed engine candidate without migrating legacy identities.
    /// A directory can disappear or still be awaiting creation when the scan reaches it.
    ///
    /// # Errors
    /// Propagates lost store ownership, lock and read failures and mismatched names.
    pub async fn read_for_engine_listing(store: Arc<ECStore>, bucket: &str) -> Result<Self> {
        let authority =
            read_scoped_authority_with(&store, bucket, "bucket_settings_read", UncommittedBucket::OmitFromListing).await?;
        let metadata = Self::listing_metadata(bucket, authority)?;
        Ok(Self::from_metadata(store, bucket, metadata))
    }

    fn from_metadata(store: Arc<ECStore>, bucket: &str, metadata: Option<Arc<BucketMetadata>>) -> Self {
        Self {
            store,
            bucket: bucket.to_owned(),
            metadata,
            policy: std::sync::OnceLock::new(),
        }
    }

    /// Pin the current ODM revision until the caller's backfill checkpoint commit drains.
    ///
    /// # Errors
    /// Rejects a changed bucket, store or configuration revision and propagates storage or lock failures.
    pub async fn fence_migration_revision(
        store: &Arc<ECStore>,
        bucket: &str,
        incarnation: Uuid,
        revision: OffsetDateTime,
    ) -> Result<BucketMigrationRevisionFence> {
        let (fence, metadata) = Self::settings_fence(store, bucket, incarnation, "odm_backfill_cancel").await?;
        if metadata
            .on_demand_migration_config()
            .is_none_or(|(_, updated)| updated != revision)
        {
            return Err(Error::PreconditionFailed);
        }
        Ok(fence)
    }

    /// Fence a local engine mutation against rebinding and bucket recreation.
    ///
    /// # Errors
    /// Refuses a stale store, identity or binding, including an identical binding
    /// republished with a newer revision.
    pub async fn fence_engine_revision(
        store: &Arc<ECStore>,
        bucket: &str,
        observed: &BucketEngineSnapshot,
    ) -> Result<BucketSettingsRevisionFence> {
        let (fence, metadata) = Self::settings_fence(store, bucket, observed.bucket_incarnation, "engine_entry_delete").await?;
        if metadata
            .engine_config()
            .is_none_or(|(binding, updated)| binding != observed.binding.as_slice() || updated != observed.updated_at)
        {
            return Err(Error::PreconditionFailed);
        }
        Ok(fence)
    }

    async fn settings_fence(
        store: &Arc<ECStore>,
        bucket: &str,
        incarnation: Uuid,
        purpose: &'static str,
    ) -> Result<(BucketSettingsRevisionFence, Arc<BucketMetadata>)> {
        // Match bucket settings writes: topology, bucket lifecycle, then metadata transaction.
        let topology = store.ctx.bucket_topology_gate().read_owned().await;
        let sys = require_bucket_metadata_sys_in(&store.ctx)?.read().await.clone();
        let owner = sys.object_store_if_live().filter(|owner| Arc::ptr_eq(owner, store));
        let owner = owner.ok_or(Error::PreconditionFailed)?;
        let lifecycle = store.acquire_bucket_incarnation_fence(bucket, incarnation).await?;
        let transaction = acquire_metadata_transaction_guard(owner, bucket, purpose, rustfs_lock::LockType::Shared).await?;
        let authority = sys
            .read_authoritative_metadata_from_disk_under_transaction_lock(bucket)
            .await?;
        BucketMetadataSys::ensure_transaction_lock_held(bucket, &transaction)?;
        store.validate_bucket_incarnation_fence(&lifecycle, bucket)?;
        let metadata = Self::settings_metadata(bucket, authority)?.ok_or(Error::PreconditionFailed)?;
        if metadata.bucket_incarnation_id != incarnation {
            return Err(Error::PreconditionFailed);
        }
        Ok((
            BucketSettingsRevisionFence {
                lifecycle,
                transaction,
                _topology: topology,
            },
            metadata,
        ))
    }

    fn settings_metadata(bucket: &str, authority: BucketMetadataAuthority) -> Result<Option<Arc<BucketMetadata>>> {
        if matches!(authority, BucketMetadataAuthority::MissingBucket) {
            return Ok(None);
        }
        Self::listing_metadata(bucket, authority)?
            .map(Some)
            .ok_or(Error::PreconditionFailed)
    }

    fn listing_metadata(bucket: &str, authority: BucketMetadataAuthority) -> Result<Option<Arc<BucketMetadata>>> {
        match authority {
            BucketMetadataAuthority::Authoritative(row) if row.name != bucket => Err(Error::PreconditionFailed),
            BucketMetadataAuthority::Authoritative(row)
                if row.bucket_incarnation_sidecar
                    && !row.bucket_incarnation_id.is_nil()
                    && !row.bucket_retirement_committed
                    && !row.is_uncommitted_creation_intent()
                    && !row.needs_bucket_creation_commit() =>
            {
                Ok(Some(row))
            }
            _ => Ok(None),
        }
    }

    pub fn metadata(&self) -> Option<&BucketMetadata> {
        self.metadata.as_deref()
    }

    /// Decode the replication sections from the same authoritative snapshot used for authorization.
    /// Raw bytes are retained so callers can distinguish unreadable configurations from absent ones.
    pub fn with_replication_configs(mut self) -> Self {
        if let Some(metadata) = self.metadata.as_mut()
            && (!metadata.replication_config_xml.is_empty() || !metadata.bucket_targets_config_json.is_empty())
        {
            let row = Arc::make_mut(metadata);
            row.replication_config = super::utils::deserialize(&row.replication_config_xml).ok();
            row.bucket_target_config = serde_json::from_slice(&row.bucket_targets_config_json).ok();
        }
        self
    }

    /// Read the replication commit that still needs to be recoverable from this bucket.
    ///
    /// # Errors
    /// Returns an error if the stored commit record is malformed.
    pub fn replication_rule_commit(&self) -> Result<Option<ReplicationRuleCommit>> {
        let Some(row) = self.metadata() else {
            return Ok(None);
        };
        let targets_metadata = replication_targets_metadata(&row.bucket_targets_config_meta_json)?;
        let Some(encoded) = targets_metadata.get(REPLICATION_RULE_COMMIT_KEY) else {
            return Ok(None);
        };
        let encoded = encoded
            .as_str()
            .ok_or_else(|| Error::other("invalid replication commit record"))?;
        let commit: ReplicationRuleCommit = serde_json::from_str(encoded).map_err(Error::other)?;
        if commit.request.id.is_nil() || commit.rule_id.is_empty() || commit.target_arn.is_empty() {
            return Err(Error::other("invalid replication commit record"));
        }
        Ok(Some(commit))
    }

    /// Resolve the policy once, only for a request on this exact store and bucket.
    ///
    /// # Errors
    /// An unreadable policy must never grant the permissions of an absent policy.
    pub fn policy_for_authorization(&self, store: &Arc<ECStore>, bucket: &str) -> Result<Option<&BucketPolicy>> {
        use rustfs_policy::policy::Validator as _;
        if !Arc::ptr_eq(store, &self.store) || bucket != self.bucket {
            return Err(Error::PreconditionFailed);
        }
        let Some(row) = self.metadata().filter(|row| !row.policy_config_json.is_empty()) else {
            return Ok(None);
        };
        self.policy
            .get_or_init(|| {
                let policy = BucketPolicy::from_stored_json(&row.policy_config_json).map_err(|_| ())?;
                policy.is_valid().map_err(|_| ())?;
                Ok(policy)
            })
            .as_ref()
            .map(Some)
            .map_err(|_| unreadable_config_error(bucket, super::metadata::BUCKET_POLICY_CONFIG, row.policy_config_json.len()))
    }

    /// Load OPA's bucket tag facts from the same revision as the settings or write precondition.
    ///
    /// # Errors
    /// Rejects malformed persisted tags.
    pub fn tags_for_authorization(&self) -> Result<HashMap<String, String>> {
        self.metadata()
            .map_or_else(|| Ok(HashMap::new()), |row| row.tags_for_policy(&self.bucket))
    }

    /// Load OPA tags from the revision used for engine discovery.
    ///
    /// # Errors
    /// Rejects malformed persisted tags, including duplicate keys.
    pub fn tags_for_engine_discovery(&self) -> Result<HashMap<String, String>> {
        let Some(row) = self
            .metadata()
            .filter(|row| row.tagging_config.is_none() && !row.tagging_config_xml.is_empty())
        else {
            return self.tags_for_authorization();
        };
        // Authoritative reads eagerly decode only admission settings. OPA
        // needs all persisted tags, including those hidden from the S3 view.
        let config = super::utils::deserialize::<Tagging>(&row.tagging_config_xml).ok();
        row.checked_policy_tags(&self.bucket, &config)
    }

    /// Replace or clear the S3 tag set if the authorized snapshot is still current.
    ///
    /// Swift metadata is preserved. The returned revision identifies the committed
    /// tag set for readback and replication.
    ///
    /// # Errors
    /// Returns `PreconditionFailed` when tags, policy, engine binding or bucket
    /// identity changed. Returns the underlying validation or storage error otherwise.
    pub async fn replace_s3_tags(&self, tagging: Option<Tagging>) -> Result<OffsetDateTime> {
        let tags = validated_s3_tags(&self.bucket, tagging)?;
        self.replace_config(BUCKET_TAGGING_CONFIG, |current, expected| {
            if current.tagging_config_updated_at != expected.tagging_config_updated_at
                || current.tagging_config_xml != expected.tagging_config_xml
            {
                return Err(Error::PreconditionFailed);
            }
            merge_s3_tags(current, tags)
        })
        .await
    }

    /// Commit a locally reserved migration revision. The caller holds the backfill
    /// lease before taking the bucket lifecycle and metadata transaction locks.
    ///
    /// # Errors
    /// Reject a changed bucket, configuration, source constraints or lost request
    /// lock. An empty configuration clears the source, preserving its revision.
    pub async fn replace_migration_config(
        &self,
        data: Vec<u8>,
        revision: OffsetDateTime,
        attempt: Option<&crate::object_api::WriteCommitGuard>,
    ) -> Result<()> {
        let expected = self.metadata().ok_or(Error::PreconditionFailed)?;
        let (_topology, sys, guard) = self.lock_for_replace(expected).await?;
        let metadata_sys = sys.read().await.clone();
        let bucket = &self.bucket;
        let mut current = BucketMetadataSys::load_bucket_metadata_for_update(metadata_sys.object_store(), bucket, true)
            .boxed()
            .await?;
        guard.ensure_valid(bucket)?;
        if !current.bucket_incarnation_sidecar
            || current.bucket_incarnation_id != guard.incarnation_id
            || revision <= current.on_demand_migration_config_updated_at
            || current.on_demand_migration_config_updated_at != expected.on_demand_migration_config_updated_at
            || current.on_demand_migration_config_json != expected.on_demand_migration_config_json
            || current.bucket_targets_config_json != expected.bucket_targets_config_json
            || current.bucket_targets_config_updated_at != expected.bucket_targets_config_updated_at
            || !Self::same_authorization_inputs(&current, expected)
            || attempt.is_some_and(crate::object_api::WriteCommitGuard::is_lock_lost)
        {
            return Err(Error::PreconditionFailed);
        }
        // The durable request claim reserves this exact local timestamp so a
        // lost reply can be reconciled without reapplying the configuration.
        current.update_config_at(super::metadata::BUCKET_ON_DEMAND_MIGRATION_CONFIG, data, revision)?;
        let mut options = ObjectOptions {
            max_parity: true,
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            ..Default::default()
        };
        options.add_namespace_lock_guard(&guard.lifecycle_guard);
        options.add_namespace_lock_guard(&guard.transaction_guard);
        if let Some(signal) = attempt.and_then(crate::object_api::WriteCommitGuard::lock_lost_signal) {
            options.add_namespace_lock_lost_signal(signal);
        }
        metadata_sys.revoke_pending_bucket_creation(bucket).await;
        current
            .save_with_store_options(metadata_sys.object_store(), &options)
            .boxed()
            .await?;
        guard.ensure_valid(bucket)?;
        metadata_sys.set(bucket.to_owned(), Arc::new(current)).await;
        Ok(())
    }

    /// Replace or clear CORS only while the authorized settings snapshot is current.
    ///
    /// # Errors
    /// Returns `PreconditionFailed` when CORS, policy, tags, engine binding or
    /// bucket identity changed. Returns underlying storage or validation errors.
    pub async fn replace_cors(&self, data: Vec<u8>) -> Result<OffsetDateTime> {
        self.replace_config(BUCKET_CORS_CONFIG, |current, expected| {
            if current.cors_config_updated_at != expected.cors_config_updated_at
                || current.cors_config_xml != expected.cors_config_xml
                || current.tagging_config_xml != expected.tagging_config_xml
            {
                return Err(Error::PreconditionFailed);
            }
            Ok(data)
        })
        .await
    }

    /// Replace or clear default encryption only while the authorized snapshot is current.
    /// # Errors
    /// Returns `PreconditionFailed` when encryption, policy, tags, engine binding or
    /// bucket identity changed. Returns underlying storage or validation errors.
    pub async fn replace_encryption(&self, data: Vec<u8>) -> Result<OffsetDateTime> {
        self.replace_config(super::metadata::BUCKET_SSECONFIG, |current, expected| {
            if current.encryption_config_updated_at != expected.encryption_config_updated_at
                || current.encryption_config_xml != expected.encryption_config_xml
                || current.tagging_config_xml != expected.tagging_config_xml
            {
                return Err(Error::PreconditionFailed);
            }
            Ok(data)
        })
        .await
    }

    /// Resolve a durability override against the same process policy used at disk commit.
    pub fn effective_durability(&self, configured: Option<&str>) -> &'static str {
        crate::disk::local::resolve_volume_durability(&self.bucket, || {
            configured.and_then(crate::disk::local::DurabilityMode::parse)
        })
        .as_str()
    }

    /// Conditionally replace a durability or ETag override. The two revisions
    /// are independent, including when the previous selection was inherited.
    ///
    /// # Errors
    /// Returns `PreconditionFailed` if the bucket, authorization inputs, selected
    /// revision or request claim changed. Propagates validation and storage errors.
    pub async fn replace_write_mode(
        &self,
        config_file: &str,
        data: Vec<u8>,
        attempt: Option<&crate::object_api::WriteCommitGuard>,
    ) -> Result<OffsetDateTime> {
        self.replace_config(config_file, |current, expected| {
            let unchanged = match config_file {
                super::metadata::BUCKET_DURABILITY_CONFIG => {
                    current.durability_config_updated_at == expected.durability_config_updated_at
                        && current.durability_config_json == expected.durability_config_json
                }
                super::metadata::BUCKET_ETAG_CONFIG => {
                    current.etag_config_updated_at == expected.etag_config_updated_at
                        && current.etag_config_json == expected.etag_config_json
                }
                _ => false,
            };
            if !unchanged
                || current.tagging_config_xml != expected.tagging_config_xml
                || attempt.is_some_and(|guard| guard.is_lock_lost())
            {
                return Err(Error::PreconditionFailed);
            }
            Ok(data)
        })
        .await
    }

    /// Reports whether the authoritative bucket configuration blocks a public policy.
    /// # Errors
    /// Returns an error for missing bucket metadata or an unreadable configuration.
    pub fn blocks_public_policy(&self) -> Result<bool> {
        let row = self.metadata().ok_or(Error::PreconditionFailed)?;
        if row.public_access_block_config_xml.is_empty() {
            return Ok(false);
        }
        let config: PublicAccessBlockConfiguration =
            super::utils::deserialize(&row.public_access_block_config_xml).map_err(|_| {
                unreadable_config_error(
                    &self.bucket,
                    super::metadata::BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG,
                    row.public_access_block_config_xml.len(),
                )
            })?;
        Ok(config.block_public_policy.unwrap_or(false))
    }

    /// Replace or clear the policy while the authorized snapshot is current.
    /// # Errors
    /// Returns `PreconditionFailed` if the policy, OPA tags, public access block,
    /// engine binding or bucket identity changed. Returns storage errors otherwise.
    pub async fn replace_policy(&self, data: Vec<u8>) -> Result<OffsetDateTime> {
        self.replace_config(super::metadata::BUCKET_POLICY_CONFIG, |current, expected| {
            if current.policy_config_updated_at != expected.policy_config_updated_at
                || current.tagging_config_xml != expected.tagging_config_xml
                || current.public_access_block_config_xml != expected.public_access_block_config_xml
            {
                return Err(Error::PreconditionFailed);
            }
            Ok(data)
        })
        .await
    }

    /// Changes only the bucket versioning status from the authorized snapshot.
    ///
    /// # Errors
    /// Returns `ConfigNotFound` for an incompatible bucket, `PreconditionFailed`
    /// if the revision changed, or a storage error if the setting cannot be read or written.
    pub async fn replace_versioning_status(&self, status: &str) -> Result<(OffsetDateTime, String)> {
        use super::metadata::{BUCKET_REPLICATION_CONFIG, BUCKET_VERSIONING_CONFIG};

        let row = self.metadata().ok_or(Error::PreconditionFailed)?;
        if !matches!(status, "Enabled" | "Suspended") {
            return Err(Error::other("invalid versioning status"));
        }
        let versioning = versioning_from_metadata_xml(row)?;
        let suspended = status == "Suspended";
        let has_replication = suspended && !row.replication_config_xml.is_empty();
        if has_replication {
            let raw = &row.replication_config_xml;
            super::utils::deserialize::<PersistedReplicationConfiguration>(raw)
                .map_err(|_| unreadable_config_error(&self.bucket, BUCKET_REPLICATION_CONFIG, raw.len()))?;
        }
        let excludes_keys = versioning.is_some_and(|versioning| {
            versioning.exclude_folders.unwrap_or(false)
                || versioning
                    .excluded_prefixes
                    .as_ref()
                    .is_some_and(|prefixes| !prefixes.is_empty())
        });
        if row.engine_config().is_some() || has_replication || ((suspended || excludes_keys) && self.object_lock()?.is_some()) {
            return Err(Error::ConfigNotFound);
        }

        let data = if row.versioning_config_xml.is_empty() {
            super::utils::serialize(&VersioningConfiguration {
                status: Some(status.to_owned()),
                ..Default::default()
            })
            .map_err(Error::other)?
        } else {
            replace_versioning_xml_status(&row.versioning_config_xml, status)
                .ok_or_else(|| unreadable_config_error(&self.bucket, BUCKET_VERSIONING_CONFIG, row.versioning_config_xml.len()))?
        };
        let xml = std::str::from_utf8(&data).map_err(Error::other)?.to_owned();
        let updated = self
            .replace_config(BUCKET_VERSIONING_CONFIG, |current, expected| {
                if current.versioning_config_updated_at != expected.versioning_config_updated_at
                    || current.versioning_config_xml != expected.versioning_config_xml
                    || current.tagging_config_xml != expected.tagging_config_xml
                    || current.object_lock_config_xml != expected.object_lock_config_xml
                    || current.lock_enabled != expected.lock_enabled
                    || (suspended && current.replication_config_xml != expected.replication_config_xml)
                {
                    return Err(Error::PreconditionFailed);
                }
                Ok(data)
            })
            .await?;
        Ok((updated, xml))
    }

    /// Replaces the default retention of a bucket with active Object Lock and versioning.
    /// # Errors
    /// Returns `ConfigNotFound` if the bucket does not support this edit, `PreconditionFailed`
    /// if the authorized snapshot changed, or a storage error if the write cannot be confirmed.
    pub async fn replace_object_lock_retention(&self, config: &ObjectLockConfiguration) -> Result<(OffsetDateTime, String)> {
        let row = self.metadata().ok_or(Error::PreconditionFailed)?;
        let versioning = versioning_from_metadata_xml(row)?;
        if row.engine_config().is_some()
            || self.object_lock()?.is_none()
            || !versioning.is_some_and(|versioning| {
                versioning.status.as_deref() == Some("Enabled")
                    && !versioning.exclude_folders.unwrap_or(false)
                    && versioning.excluded_prefixes.as_ref().is_none_or(Vec::is_empty)
            })
        {
            return Err(Error::ConfigNotFound);
        }
        validate_authoritative_object_lock_config(config)?;
        let data = super::utils::serialize(config).map_err(Error::other)?;
        let xml = std::str::from_utf8(&data).map_err(Error::other)?.to_owned();
        let updated = self
            .replace_config(super::metadata::OBJECT_LOCK_CONFIG, |current, expected| {
                if current.object_lock_config_updated_at != expected.object_lock_config_updated_at
                    || current.object_lock_config_xml != expected.object_lock_config_xml
                    || current.lock_enabled != expected.lock_enabled
                    || current.versioning_config_xml != expected.versioning_config_xml
                    || current.tagging_config_xml != expected.tagging_config_xml
                {
                    return Err(Error::PreconditionFailed);
                }
                Ok(data)
            })
            .await?;
        Ok((updated, xml))
    }

    /// Replace the standard lifecycle document by one that was edited at `now`. Returns it as it is stored, with the time of
    /// the edit, see [`BucketMetadata::update_lifecycle_config`].
    /// The hourly sidecar is independent of this metadata field.
    ///
    /// # Errors
    /// Returns `PreconditionFailed` when the bucket, authorization inputs,
    /// standard lifecycle revision, or Object Lock configuration has changed.
    /// Returns storage errors when the write cannot be confirmed.
    pub async fn replace_standard_lifecycle(
        &self,
        config: PersistedLifecycleConfiguration,
        replaces_expiry: bool,
        now: OffsetDateTime,
    ) -> Result<(PersistedLifecycleConfiguration, OffsetDateTime)> {
        let expected = self.metadata().ok_or(Error::PreconditionFailed)?;
        let (_topology, sys, guard) = self.lock_for_replace(expected).await?;
        edit_with_guard(sys, &guard, |current| {
            Self::check_standard_lifecycle(current, expected)?;
            current.update_lifecycle_config(config, replaces_expiry, now)
        })
        .boxed()
        .await
    }

    /// Clear the standard lifecycle document.
    ///
    /// # Errors
    /// Returns the same errors as [`Self::replace_standard_lifecycle`].
    pub async fn clear_standard_lifecycle(&self) -> Result<OffsetDateTime> {
        self.replace_config(BUCKET_LIFECYCLE_CONFIG, |current, expected| {
            Self::check_standard_lifecycle(current, expected)?;
            Ok(Vec::new())
        })
        .await
    }

    fn check_standard_lifecycle(current: &BucketMetadata, expected: &BucketMetadata) -> Result<()> {
        if !Self::same_authorization_inputs(current, expected)
            || current.lifecycle_config_updated_at != expected.lifecycle_config_updated_at
            || current.lifecycle_config_xml != expected.lifecycle_config_xml
            || current.object_lock_config_xml != expected.object_lock_config_xml
            || current.lock_enabled != expected.lock_enabled
        {
            return Err(Error::PreconditionFailed);
        }
        // An edit of one rule keeps the others, so it has to know them.
        match current.xml_config_unreadable_len(BUCKET_LIFECYCLE_CONFIG) {
            Some(raw_len) => Err(unreadable_config_error(&current.name, BUCKET_LIFECYCLE_CONFIG, raw_len)),
            None => Ok(()),
        }
    }

    /// Replace the notification document if the bucket and authorized revision still match.
    ///
    /// # Errors
    /// Returns `PreconditionFailed` if the bucket, authorization inputs or notification
    /// revision changed. Returns the underlying error if the commit cannot be confirmed.
    pub async fn replace_notification(&self, data: Vec<u8>) -> Result<OffsetDateTime> {
        self.replace_config(BUCKET_NOTIFICATION_CONFIG, |current, expected| {
            if current.notification_config_updated_at != expected.notification_config_updated_at
                || current.notification_config_xml != expected.notification_config_xml
                || current.tagging_config_xml != expected.tagging_config_xml
            {
                return Err(Error::PreconditionFailed);
            }
            Ok(data)
        })
        .await
    }

    /// Replace or clear the replication rules without changing the target configuration.
    ///
    /// # Errors
    /// Returns `PreconditionFailed` if the bucket, authorization inputs, or
    /// replication revision changes. Returns storage errors when the write cannot be confirmed.
    pub async fn replace_replication(&self, data: Vec<u8>) -> Result<OffsetDateTime> {
        self.replace_config(super::metadata::BUCKET_REPLICATION_CONFIG, |current, expected| {
            if current.replication_config_updated_at != expected.replication_config_updated_at
                || current.replication_config_xml != expected.replication_config_xml
                || current.tagging_config_xml != expected.tagging_config_xml
            {
                return Err(Error::PreconditionFailed);
            }
            Ok(data)
        })
        .await
    }

    /// Commit a replication rule document, optional target update and recovery record together.
    ///
    /// The caller validates that the rule destinations refer to the proposed targets.
    /// Before replacing a previous recovery record, the caller saves its result to the
    /// durable operation receipt. The snapshot pins that record through this commit.
    /// A supplied operation lock keeps a retried request fenced through the write.
    ///
    /// # Errors
    /// Returns `PreconditionFailed` if the bucket, authorization inputs, rules, or targets
    /// changed. Returns `ConfigNotFound` when versioning is disabled, or a storage error
    /// if the current configuration cannot be read or the commit cannot be confirmed.
    pub async fn replace_replication_with_targets(
        &self,
        rules: Vec<u8>,
        targets: Option<BucketTargets>,
        request: ReplicationRuleRequest,
        rule_id: String,
        target_arn: String,
        attempt: Option<&crate::object_api::WriteCommitGuard>,
    ) -> Result<ReplicationRuleCommit> {
        use super::metadata::BUCKET_REPLICATION_CONFIG;

        if request.id.is_nil() || rule_id.is_empty() || target_arn.is_empty() {
            return Err(Error::other("invalid replication commit record"));
        }
        if self
            .replication_rule_commit()?
            .is_some_and(|previous| previous.request == request)
        {
            return Err(Error::PreconditionFailed);
        }
        let targets = targets
            .map(|targets| serde_json::to_vec(&targets))
            .transpose()
            .map_err(Error::other)?;
        self.commit_replication_change(targets.is_some(), attempt, move |current| {
            if let Some(targets) = targets {
                current.update_config(BUCKET_TARGETS_FILE, targets)?;
            }
            let revision = current.update_config(BUCKET_REPLICATION_CONFIG, rules)?;
            let commit = ReplicationRuleCommit {
                request,
                rule_id,
                target_arn,
                revision,
            };
            set_replication_rule_commit(current, &commit)?;
            Ok(commit)
        })
        .await
    }

    /// Change only the targets, preserving the rule document and its pending operation receipt.
    ///
    /// # Errors
    /// Rejects stale admission, unreadable configuration, disabled versioning and failed commits.
    pub async fn replace_replication_targets(
        &self,
        targets: &BucketTargets,
        attempt: Option<&crate::object_api::WriteCommitGuard>,
    ) -> Result<OffsetDateTime> {
        let targets = serde_json::to_vec(targets).map_err(Error::other)?;
        self.commit_replication_change(true, attempt, move |current| current.update_config(BUCKET_TARGETS_FILE, targets))
            .await
    }

    async fn commit_replication_change<T: Send>(
        &self,
        changes_targets: bool,
        attempt: Option<&crate::object_api::WriteCommitGuard>,
        apply: impl FnOnce(&mut BucketMetadata) -> Result<T> + Send,
    ) -> Result<T> {
        use super::metadata::BUCKET_REPLICATION_CONFIG;

        let expected = self.metadata().ok_or(Error::PreconditionFailed)?;
        let (_topology, sys, guard) = self.lock_for_replace(expected).await?;
        let metadata_sys = sys.read().await.clone();
        let bucket = &self.bucket;
        let commit = await_bucket_namespace_operation(
            Some(&guard.lifecycle_guard),
            bucket,
            "replication configuration mutation",
            await_bucket_namespace_operation(
                Some(&guard.transaction_guard),
                bucket,
                "replication configuration transaction",
                async {
                    let mut current =
                        BucketMetadataSys::load_bucket_metadata_for_update(metadata_sys.object_store(), bucket, true)
                            .boxed()
                            .await?;
                    if attempt.is_some_and(crate::object_api::WriteCommitGuard::is_lock_lost)
                        || !current.bucket_incarnation_sidecar
                        || current.bucket_incarnation_id != guard.incarnation_id
                        || !Self::same_authorization_inputs(&current, expected)
                        || current.tagging_config_xml != expected.tagging_config_xml
                        || current.replication_config_updated_at != expected.replication_config_updated_at
                        || current.replication_config_xml != expected.replication_config_xml
                        || current.bucket_targets_config_meta_json != expected.bucket_targets_config_meta_json
                        || current.bucket_targets_config_updated_at != expected.bucket_targets_config_updated_at
                        || current.bucket_targets_config_json != expected.bucket_targets_config_json
                        || (changes_targets
                            && (current.versioning_config_xml != expected.versioning_config_xml
                                || current.lock_enabled != expected.lock_enabled
                                || current.object_lock_config_xml != expected.object_lock_config_xml))
                    {
                        return Err(Error::PreconditionFailed);
                    }
                    if let Some(raw_len) = current.xml_config_unreadable_len(BUCKET_REPLICATION_CONFIG) {
                        return Err(unreadable_config_error(bucket, BUCKET_REPLICATION_CONFIG, raw_len));
                    }
                    if current.bucket_targets_unreadable() {
                        return Err(unreadable_config_error(
                            bucket,
                            BUCKET_TARGETS_FILE,
                            current.bucket_targets_config_json.len(),
                        ));
                    }
                    if !versioning_from_metadata_xml(&current)?.is_some_and(|config| config.status.as_deref() == Some("Enabled"))
                    {
                        return Err(Error::ConfigNotFound);
                    }
                    let commit = apply(&mut current)?;
                    let mut options = ObjectOptions {
                        max_parity: true,
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        ..Default::default()
                    };
                    options.add_namespace_lock_guard(&guard.lifecycle_guard);
                    options.add_namespace_lock_guard(&guard.transaction_guard);
                    if let Some(signal) = attempt.and_then(crate::object_api::WriteCommitGuard::lock_lost_signal) {
                        options.add_namespace_lock_lost_signal(signal);
                    }
                    metadata_sys.revoke_pending_bucket_creation(bucket).await;
                    current
                        .save_with_store_options(metadata_sys.object_store(), &options)
                        .boxed()
                        .await?;
                    guard.ensure_valid(bucket)?;
                    metadata_sys.set(bucket.to_owned(), Arc::new(current)).await;
                    Ok(commit)
                }
                .boxed(),
            ),
        )
        .await?;
        guard.ensure_valid(bucket)?;
        Ok(commit)
    }

    async fn replace_config<F>(&self, config_file: &str, prepare: F) -> Result<OffsetDateTime>
    where
        F: FnOnce(&BucketMetadata, &BucketMetadata) -> Result<Vec<u8>> + Send,
    {
        let expected = self.metadata().ok_or(Error::PreconditionFailed)?;
        let (_topology, sys, guard) = self.lock_for_replace(expected).await?;
        let (updated, ()) = update_config_with_guard(sys, &guard, config_file, |current| {
            if !Self::same_authorization_inputs(current, expected) {
                return Err(Error::PreconditionFailed);
            }
            Ok((prepare(current, expected)?, ()))
        })
        .boxed()
        .await?;
        Ok(updated)
    }

    async fn lock_for_replace(
        &self,
        expected: &BucketMetadata,
    ) -> Result<(
        tokio::sync::OwnedRwLockReadGuard<()>,
        Arc<RwLock<BucketMetadataSys>>,
        BucketMetadataMutationGuard,
    )> {
        // Lock order: topology, bucket lifecycle, then metadata transaction.
        let topology = self.store.ctx.bucket_topology_gate().read_owned().await;
        let sys = require_bucket_metadata_sys_in(&self.store.ctx)?;
        if !sys
            .read()
            .await
            .object_store_if_live()
            .is_some_and(|owner| Arc::ptr_eq(&self.store, &owner))
        {
            return Err(Error::PreconditionFailed);
        }
        let guard =
            acquire_config_write_guard_with_migration(sys.clone(), &self.bucket, Some(expected.bucket_incarnation_id), false)
                .boxed()
                .await?;
        Ok((topology, sys, guard))
    }

    fn same_authorization_inputs(current: &BucketMetadata, expected: &BucketMetadata) -> bool {
        current.policy_config_json == expected.policy_config_json
            && current.engine_config_updated_at == expected.engine_config_updated_at
            && current.engine_config_json == expected.engine_config_json
    }

    /// # Errors
    /// Returns an error if the stored tags cannot be decoded.
    pub fn s3_tags(&self) -> Result<Tagging> {
        let row = self.metadata().ok_or(Error::PreconditionFailed)?;
        let unreadable = || unreadable_config_error(&self.bucket, BUCKET_TAGGING_CONFIG, row.tagging_config_xml.len());
        let tags = super::utils::deserialize(&row.tagging_config_xml)
            .map(s3_tagging)
            .map_err(|_| unreadable())?;
        super::metadata::validate_tag_set_entries(&tags.tag_set).map_err(|_| unreadable())?;
        Ok(tags)
    }

    /// # Errors
    /// Rejects unreadable retention rules using the storage admission validator.
    pub fn object_lock(&self) -> Result<Option<ObjectLockConfiguration>> {
        let row = self.metadata().ok_or(Error::PreconditionFailed)?;
        match object_lock_config_state_from_authoritative_metadata(row)? {
            ObjectLockConfigState::Configured { config, .. } => Ok(Some(config)),
            ObjectLockConfigState::ConfirmedAbsent => Ok(None),
            ObjectLockConfigState::Fabricated => Err(Error::PreconditionFailed),
        }
    }

    /// Sample usage only after authorization and after releasing metadata locks.
    ///
    /// # Errors
    /// Returns an error for a missing bucket or invalid persisted quota.
    pub async fn quota(&self) -> Result<(super::quota::checker::BucketQuotaSnapshot, Option<std::time::SystemTime>)> {
        let row = self.metadata.as_ref().ok_or(Error::PreconditionFailed)?;
        let config =
            quota_config_and_incarnation_from_authority(&self.bucket, BucketMetadataAuthority::Authoritative(Arc::clone(row)))?;
        Ok(super::quota::checker::BucketQuotaSnapshot::from_settings(Arc::clone(&self.store), &self.bucket, config).await)
    }
}

/// Identity and authorized versioning projection for an ordinary object listing.
pub struct BucketListingSnapshot {
    pub bucket_incarnation: Uuid,
    pub versioning: Result<Option<VersioningConfiguration>>,
}

fn versioning_from_metadata_xml(metadata: &BucketMetadata) -> Result<Option<VersioningConfiguration>> {
    // Admission reads retain the raw versioning XML without decoding it.
    let raw = &metadata.versioning_config_xml;
    (!raw.is_empty())
        .then(|| super::utils::deserialize(raw))
        .transpose()
        .map_err(|_| unreadable_config_error(&metadata.name, super::metadata::BUCKET_VERSIONING_CONFIG, raw.len()))
}

fn listing_snapshot(metadata: &BucketMetadata, include_versioning: bool) -> Result<BucketListingSnapshot> {
    if !metadata.bucket_incarnation_sidecar || metadata.bucket_incarnation_id.is_nil() || metadata.engine_config().is_some() {
        return Err(Error::PreconditionFailed);
    }
    let versioning = if include_versioning {
        versioning_from_metadata_xml(metadata)
    } else {
        Ok(None)
    };
    Ok(BucketListingSnapshot {
        bucket_incarnation: metadata.bucket_incarnation_id,
        versioning,
    })
}

/// Read one metadata revision. An unreadable optional versioning section never becomes an unversioned bucket.
///
/// # Errors
/// Returns an error for a missing, engine-bound or unverified bucket or an unavailable authoritative store.
pub fn read_scoped_listing_snapshot<'a>(
    store: &'a Arc<ECStore>,
    bucket: &'a str,
    include_versioning: bool,
) -> BoxFuture<'a, Result<BucketListingSnapshot>> {
    Box::pin(async move {
        match read_scoped_authority(store, bucket, "bucket_listing_read").await? {
            BucketMetadataAuthority::Authoritative(metadata) => listing_snapshot(&metadata, include_versioning),
            BucketMetadataAuthority::MissingBucket => Err(Error::BucketNotFound(bucket.to_owned())),
            BucketMetadataAuthority::Fabricated => Err(Error::PreconditionFailed),
        }
    })
}

/// A persisted binding and its identity from a single bucket metadata revision.
#[derive(PartialEq, Eq)]
pub struct BucketEngineSnapshot {
    pub binding: Vec<u8>,
    pub bucket_incarnation: Uuid,
    pub updated_at: OffsetDateTime,
}

/// Read a bucket engine binding without upgrading legacy metadata or attaching an engine.
///
/// # Errors
/// Returns a storage error if the bucket is missing, its identity cannot be verified,
/// or the request's store no longer owns the authoritative metadata.
pub fn read_scoped_engine_snapshot<'a>(
    store: &'a Arc<ECStore>,
    bucket: &'a str,
) -> BoxFuture<'a, Result<Option<BucketEngineSnapshot>>> {
    Box::pin(async move {
        match read_scoped_authority(store, bucket, "bucket_engine_read").await? {
            BucketMetadataAuthority::Authoritative(metadata)
                if metadata.bucket_incarnation_sidecar && !metadata.bucket_incarnation_id.is_nil() =>
            {
                Ok(metadata.engine_config().map(|(binding, updated_at)| BucketEngineSnapshot {
                    binding: binding.to_vec(),
                    bucket_incarnation: metadata.bucket_incarnation_id,
                    updated_at,
                }))
            }
            BucketMetadataAuthority::MissingBucket => Err(Error::BucketNotFound(bucket.to_owned())),
            _ => Err(Error::PreconditionFailed),
        }
    })
}

/// Re-read the quota configuration and bucket incarnation from the same
/// authoritative metadata blob while the caller holds the bucket metadata
/// transaction read lock.
pub(crate) fn get_quota_config_and_incarnation_from_disk_in<'a>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    bucket: &'a str,
) -> BoxFuture<'a, Result<(Option<BucketQuota>, Uuid, OffsetDateTime)>> {
    Box::pin(async move {
        let bucket_meta_sys_lock = bucket_metadata_sys_of(ctx)?;
        let bucket_meta_sys = bucket_meta_sys_lock.read().await.clone();

        quota_config_and_incarnation_from_authority(
            bucket,
            bucket_meta_sys
                .read_authoritative_metadata_from_disk_under_transaction_lock(bucket)
                .await?,
        )
    })
}

pub(crate) async fn get_quota_config_and_incarnation_from_disk_for_options_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
    opts: &ObjectOptions,
    transaction_guard: &Arc<rustfs_lock::NamespaceLockGuard>,
) -> Result<(Option<BucketQuota>, Uuid, OffsetDateTime)> {
    let Some(snapshot) = opts.object_lock_config_snapshot.as_ref() else {
        return get_quota_config_and_incarnation_from_disk_in(ctx, bucket).await;
    };
    let sys = bucket_metadata_sys_of(ctx)?.read().await.clone();
    let store = sys.object_store();
    let snapshot_guard = snapshot
        .metadata_transaction_guard_for(store.id, bucket, opts.expected_bucket_incarnation_id)
        .filter(|guard| Arc::ptr_eq(guard, transaction_guard))
        .ok_or_else(|| Error::other("quota snapshot does not hold this bucket's metadata transaction fence"))?;
    if snapshot_guard.is_released() {
        return Err(Error::other("quota snapshot metadata transaction fence was released"));
    }

    #[cfg(test)]
    let has_injected_error = sys.object_lock_disk_read_errors.read().await.contains(bucket);
    #[cfg(not(test))]
    let has_injected_error = false;
    if !ctx.lock_manager().is_disabled()
        && !has_injected_error
        && let Some(fresh_quota) = snapshot.take_fresh_put_quota()
    {
        if snapshot_guard.is_lock_lost()
            || snapshot_guard.is_released()
            || snapshot
                .validated_bucket_incarnation_for(store.id, bucket, opts.expected_bucket_incarnation_id)
                .is_none()
        {
            return Err(Error::other("quota snapshot fence or bucket incarnation changed during the disk read"));
        }
        return fresh_quota.map_err(Error::other);
    }

    // The snapshot carries the caller's lifecycle fence, excluding deletion.
    // Its transaction guard excludes config writes, so a same-name object
    // owner need not recursively acquire the bucket namespace here.
    let authority = sys
        .read_authoritative_metadata_from_disk_under_guard(bucket, transaction_guard, None)
        .await?;
    if snapshot_guard.is_lock_lost()
        || snapshot_guard.is_released()
        || matches!(&authority, BucketMetadataAuthority::Authoritative(metadata)
            if !snapshot.is_valid_for_destructive_put(store.id, bucket, metadata.bucket_incarnation_id))
    {
        return Err(Error::other("quota snapshot fence or bucket incarnation changed during the disk read"));
    }
    quota_config_and_incarnation_from_authority(bucket, authority)
}

fn quota_config_and_incarnation_from_authority(
    bucket: &str,
    authority: BucketMetadataAuthority,
) -> Result<(Option<BucketQuota>, Uuid, OffsetDateTime)> {
    match authority {
        BucketMetadataAuthority::Authoritative(metadata)
            if metadata.bucket_incarnation_sidecar && !metadata.bucket_incarnation_id.is_nil() =>
        {
            if !metadata.quota_config_json.is_empty() && metadata.quota_config.is_none() {
                return Err(Error::other("persisted bucket quota configuration is invalid"));
            }
            Ok((
                metadata.quota_config.clone(),
                metadata.bucket_incarnation_id,
                metadata.quota_config_updated_at,
            ))
        }
        BucketMetadataAuthority::Authoritative(_) => {
            Err(Error::other(format!("bucket incarnation metadata is not authoritative: {bucket}")))
        }
        BucketMetadataAuthority::MissingBucket => Err(Error::BucketNotFound(bucket.to_string())),
        BucketMetadataAuthority::Fabricated => Err(Error::other(format!("bucket quota metadata is not authoritative: {bucket}"))),
    }
}

pub(crate) async fn get_cached_quota_config_and_incarnation_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
) -> Result<Option<CachedQuotaMetadataSnapshot>> {
    let bucket_meta_sys_lock = bucket_metadata_sys_of(ctx)?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await.clone();
    bucket_meta_sys.cached_quota_config_and_incarnation(bucket).await
}

/// Returns whether a commit-time write path will consult bucket metadata in
/// `reservation::begin` and therefore needs a pre-captured Object Lock / quota
/// snapshot before acquiring the object namespace write lock.
pub(crate) fn needs_commit_metadata_snapshot(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
    opts: &ObjectOptions,
) -> bool {
    let base_required = opts.object_lock_config_snapshot.is_none()
        && !is_meta_bucketname(bucket)
        && !(opts.is_lockless_cache_write() && opts.quota_admission.is_none());
    #[cfg(test)]
    let base_required = base_required && opts.quota_admission.is_none();
    #[cfg(any(test, feature = "test-util", feature = "dst"))]
    let base_required = base_required && ctx.bucket_metadata_sys().is_some();
    #[cfg(not(any(test, feature = "test-util", feature = "dst")))]
    let _ = ctx;
    base_required
}

/// Capture an authoritative Object Lock / quota metadata snapshot using an
/// already-held bucket lifecycle read fence. Acquires only the bucket metadata
/// transaction read lock (preserving `lifecycle -> transaction -> object` order
/// without touching `new_ns_lock(bucket, bucket)`).
pub(crate) async fn capture_object_lock_config_snapshot_under_lifecycle_fence_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
    lifecycle_fence: &crate::object_api::NamespaceLockFence,
) -> Result<Arc<crate::object_api::ObjectLockConfigSnapshot>> {
    if lifecycle_fence.is_lock_lost() {
        return Err(Error::other("bucket lifecycle lock was lost before loading the Object Lock snapshot"));
    }
    let store = object_store_in(ctx).await?;
    let metadata_guard =
        acquire_bucket_metadata_transaction_read_lock_in_for_purpose(ctx, bucket, "object_lock_completion_metadata_read").await?;
    let (state, bucket_incarnation_id, config_revision) =
        get_object_lock_config_and_incarnation_from_disk_with_guard_in(ctx, bucket, Some(&metadata_guard), None).await?;
    if lifecycle_fence.is_lock_lost() || metadata_guard.is_lock_lost() {
        return Err(Error::other("bucket lock was lost while loading the Object Lock snapshot"));
    }
    Ok(Arc::new(
        crate::object_api::ObjectLockConfigSnapshot::for_store_bucket_under_lifecycle_fence(
            store.id,
            bucket,
            bucket_incarnation_id,
            config_revision,
            state,
            lifecycle_fence.clone(),
            Arc::new(metadata_guard),
        ),
    ))
}

/// Attach a commit-time metadata snapshot captured strictly
/// before acquiring the object namespace write lock. Reuses an already-held
/// bucket lifecycle fence when present, otherwise acquires both lifecycle and
/// metadata-transaction read locks without touching `new_ns_lock(bucket, bucket)`.
pub(crate) async fn capture_commit_metadata_snapshot_for_options_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
    expected_incarnation_id: Option<Uuid>,
    mut commit_opts: ObjectOptions,
) -> Result<ObjectOptions> {
    let store = object_store_in(ctx).await?;
    let snapshot = if let Some(lifecycle_fence) = commit_opts.bucket_lifecycle_lock_fence.as_ref() {
        capture_object_lock_config_snapshot_under_lifecycle_fence_in(ctx, bucket, lifecycle_fence).await?
    } else {
        store.object_lock_config_snapshot_for_single_put(bucket).await?
    };
    if let Some(expected) = expected_incarnation_id {
        if snapshot
            .validated_bucket_incarnation_for(store.id, bucket, Some(expected))
            .is_none()
        {
            return Err(Error::BucketNotFound(bucket.to_string()));
        }
    } else if snapshot.validated_bucket_incarnation_for(store.id, bucket, None).is_none() {
        return Err(Error::other("bucket generation or configuration changed before commit"));
    }
    snapshot.add_lock_fences(&mut commit_opts);
    commit_opts.object_lock_config_snapshot = Some(snapshot);
    Ok(commit_opts)
}

/// Resolve the bucket's hard quota limit (if configured) and bucket incarnation
/// for multipart staging admission. Uses the warm metadata cache on the hot path
/// and falls back to loading bucket metadata on a cold cache; unsupported quota
/// reservation protocols fail closed.
pub(crate) async fn get_bucket_quota_limit_and_incarnation_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
) -> Result<Option<(u64, Option<Uuid>)>> {
    #[cfg(any(test, feature = "test-util", feature = "dst"))]
    if ctx.bucket_metadata_sys().is_none() {
        return Ok(None);
    }

    let bucket_meta_sys_lock = bucket_metadata_sys_of(ctx)?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await.clone();
    if let Some(snapshot) = bucket_meta_sys.cached_quota_config_and_incarnation(bucket).await? {
        let Some(quota) = snapshot.quota else {
            return Ok(None);
        };
        if quota.has_unsupported_reservation_protocol() {
            return Err(Error::PartMissingOrCorrupt);
        }
        return Ok(quota
            .get_quota_limit()
            .map(|limit| (limit, (!snapshot.bucket_incarnation.is_nil()).then_some(snapshot.bucket_incarnation))));
    }

    let (bm, _) = bucket_meta_sys.get_config(bucket).await?;
    if !bm.quota_config_json.is_empty() && bm.quota_config.is_none() {
        return Err(Error::other("persisted bucket quota configuration is invalid"));
    }
    let Some(quota) = &bm.quota_config else {
        return Ok(None);
    };
    if quota.has_unsupported_reservation_protocol() {
        return Err(Error::PartMissingOrCorrupt);
    }
    Ok(quota
        .get_quota_limit()
        .map(|limit| (limit, (!bm.bucket_incarnation_id.is_nil()).then_some(bm.bucket_incarnation_id))))
}

pub async fn get_replication_config(bucket: &str) -> Result<(PersistedReplicationConfiguration, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_replication_config(bucket).await
}

pub async fn get_notification_config(bucket: &str) -> Result<Option<NotificationConfiguration>> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_notification_config(bucket).await
}

pub async fn get_versioning_config(bucket: &str) -> Result<(VersioningConfiguration, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_versioning_config(bucket).await
}

pub(crate) async fn has_authoritative_never_versioned_state(bucket: &str) -> Result<bool> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await.clone();

    bucket_meta_sys.has_authoritative_never_versioned_state(bucket).await
}

/// Hold the shared bucket config transaction through an operator's inspection and
/// discard. Read the authoritative disk snapshot under that lock without migrating
/// historical metadata or accepting a stale notification cache.
pub(crate) async fn legacy_discard_config_guard_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
    incarnation: Uuid,
) -> Result<(rustfs_lock::NamespaceLockGuard, bool)> {
    let sys = require_bucket_metadata_sys_in(ctx)?.read().await.clone();
    let guard =
        acquire_metadata_transaction_guard(sys.object_store(), bucket, "delete_residue_config", rustfs_lock::LockType::Shared)
            .await?;
    // The caller already holds the bucket lifecycle fence. The config transaction
    // guard excludes writers while this scoped read and the eventual discard run.
    let authority = sys
        .read_authoritative_metadata_from_disk_under_guard(bucket, &guard, None)
        .await?;
    let eligible = match authority {
        BucketMetadataAuthority::Authoritative(metadata) => metadata_allows_legacy_discard(&metadata, incarnation),
        BucketMetadataAuthority::Fabricated | BucketMetadataAuthority::MissingBucket => false,
    };
    if guard.is_lock_lost() {
        return Err(Error::PreconditionFailed);
    }
    Ok((guard, eligible))
}

// Admission snapshots parse Object Lock but deliberately leave versioning XML
// undecoded. Any persisted versioning configuration (including suspended or
// malformed XML) rules out discard without making diagnostics unavailable.
fn metadata_allows_legacy_discard(metadata: &BucketMetadata, incarnation: Uuid) -> bool {
    metadata.bucket_incarnation_sidecar
        && metadata.bucket_incarnation_id == incarnation
        && metadata.versioning_config.is_none()
        && metadata.versioning_config_xml.is_empty()
        && matches!(
            object_lock_config_state_from_authoritative_metadata(metadata),
            Ok(ObjectLockConfigState::ConfirmedAbsent)
        )
}

/// Recheck versioning under the same lifecycle and metadata fences as the
/// foreground delete. Reacquiring the bucket namespace here could deadlock
/// when the object name is the bucket name.
pub(crate) async fn historical_delete_incarnation_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
    opts: &ObjectOptions,
) -> Option<Uuid> {
    let sys = bucket_metadata_sys_of(ctx).ok()?.read().await.clone();
    let store = sys.object_store_if_live()?;
    let snapshot = opts.object_lock_config_snapshot.as_ref()?;
    if ctx.lock_manager().is_disabled()
        || !store.single_pool()
        || !matches!(snapshot.state(), ObjectLockConfigState::ConfirmedAbsent)
    {
        return None;
    }
    let expected = opts.expected_bucket_incarnation_id?;
    let guard = snapshot.metadata_transaction_guard_for(store.id, bucket, Some(expected))?;
    if guard.is_released() {
        return None;
    }
    let BucketMetadataAuthority::Authoritative(metadata) = sys
        .read_authoritative_metadata_from_disk_under_guard(bucket, &guard, None)
        .await
        .ok()?
    else {
        return None;
    };
    metadata_allows_legacy_discard(&metadata, expected)
        .then(|| snapshot.validated_bucket_incarnation_for(store.id, bucket, Some(expected)))?
}

pub(crate) async fn has_authoritative_never_versioned_state_in(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
) -> Result<bool> {
    let bucket_meta_sys_lock = bucket_metadata_sys_of(ctx)?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await.clone();

    bucket_meta_sys.has_authoritative_never_versioned_state(bucket).await
}

pub async fn get_website_config(bucket: &str) -> Result<(WebsiteConfiguration, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_website_config(bucket).await
}

pub async fn get_logging_config(bucket: &str) -> Result<(BucketLoggingStatus, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_logging_config(bucket).await
}

pub async fn get_accelerate_config(bucket: &str) -> Result<(AccelerateConfiguration, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_accelerate_config(bucket).await
}

pub async fn get_request_payment_config(bucket: &str) -> Result<(RequestPaymentConfiguration, OffsetDateTime)> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_request_payment_config(bucket).await
}

pub fn get_config_from_disk(bucket: &str) -> BoxFuture<'_, Result<BucketMetadata>> {
    Box::pin(async move {
        let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
        let bucket_meta_sys = bucket_meta_sys_lock.read().await;

        bucket_meta_sys.get_config_from_disk(bucket).await
    })
}

#[allow(
    dead_code,
    reason = "global wrapper for the instance-scoped created_at_in lookup (backlog#1823)"
)]
pub async fn created_at(bucket: &str) -> Result<OffsetDateTime> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.created_at(bucket).await
}

pub async fn list_bucket_targets(bucket: &str) -> Result<BucketTargets> {
    let bucket_meta_sys_lock = get_bucket_metadata_sys()?;
    let bucket_meta_sys = bucket_meta_sys_lock.read().await;

    bucket_meta_sys.get_bucket_targets_config(bucket).await
}

/// Bound and lifetime of the negative cache for physically missing buckets.
/// Existing legacy buckets without metadata use a separate lifetime marker so
/// auth checks do not repeat erasure reads every TTL.
const MISSING_BUCKET_TTL: Duration = Duration::from_secs(30);
const MISSING_BUCKET_MAX_ENTRIES: u64 = 10_000;
const PEER_METADATA_NOT_PERSISTED: &str = "no persisted bucket metadata readable; peer cache left unchanged";
#[derive(Debug)]
struct MetadataPublishLockRegistry {
    locks: StdMutex<HashMap<String, Weak<Mutex<MetadataPublishLockState>>>>,
}

#[derive(Debug)]
struct MetadataPublishLockState {
    bucket: String,
    registry: Weak<MetadataPublishLockRegistry>,
    lock: Weak<Mutex<MetadataPublishLockState>>,
}

impl Drop for MetadataPublishLockState {
    fn drop(&mut self) {
        let Some(registry) = self.registry.upgrade() else {
            return;
        };
        let mut locks = registry.locks.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if locks.get(&self.bucket).is_some_and(|current| current.ptr_eq(&self.lock)) {
            locks.remove(&self.bucket);
        }
    }
}

#[derive(Debug)]
struct MetadataPublishGuard {
    _guard: tokio::sync::OwnedMutexGuard<MetadataPublishLockState>,
}

static LOCAL_META_MUTATION_GEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

pub(crate) fn bump_local_meta_mutation_gen() {
    LOCAL_META_MUTATION_GEN.fetch_add(1, std::sync::atomic::Ordering::Release);
}

/// Bumps `LOCAL_META_MUTATION_GEN` for mutations in `RUSTFS_META_BUCKET` except
/// known non-authority scanner, data-usage, and shutdown-marker paths.
///
/// Only exact paths for `unclean-shutdown`, scanner summaries, usage caches,
/// paged usage-cache blocks, bucket scan progress and scanner replay records skip the generation bump.
/// Transaction cleanup can target `/<uuid>` or its `xl.meta.bkp` rollback file.
/// All bucket authority files (`.metadata.bin`, `.bucket-incarnation`), bucket
/// metadata directories (including names ending in `.usage-cache.bin`), and any
/// other `.rustfs.sys` paths bump `LOCAL_META_MUTATION_GEN`.
pub(crate) fn maybe_bump_local_meta_mutation_gen_for_path(volume: &str, path: &str) {
    if volume != crate::disk::RUSTFS_META_BUCKET {
        return;
    }
    if !is_non_authority_meta_bucket_path(path) {
        bump_local_meta_mutation_gen();
    }
}

fn is_usage_cache_page_bundle(bundle: &str) -> bool {
    Uuid::parse_str(bundle).is_ok_and(|id| !id.is_nil() && id.hyphenated().to_string() == bundle)
}

fn is_usage_cache_page_path(name: &str) -> bool {
    let Some(rest) = name
        .strip_prefix(crate::data_usage::DATA_USAGE_CACHE_NAME)
        .map(|rest| rest.strip_prefix(".bkp").unwrap_or(rest))
        .and_then(|rest| rest.strip_prefix(".pages/"))
    else {
        return false;
    };
    match rest.split_once('/') {
        None => is_usage_cache_page_bundle(rest),
        Some((bundle, leaf)) => {
            !leaf.contains('/')
                && is_usage_cache_page_bundle(bundle)
                && (rustfs_utils::crypto::is_sha256_checksum(leaf) || leaf == "staging")
        }
    }
}

fn is_usage_cache_page_meta_path(rest: &str) -> bool {
    if is_usage_cache_page_path(rest) {
        return true;
    }
    let Some((bucket, name)) = rest.split_once('/') else {
        return false;
    };
    !bucket.is_empty()
        && !bucket.contains('/')
        && bucket != "."
        && bucket != ".."
        && is_usage_cache_page_path(name)
        && !crate::store::utils::is_reserved_or_invalid_bucket(bucket, false)
}

pub(crate) fn is_non_authority_meta_bucket_path(path: &str) -> bool {
    let trimmed = path.trim_matches('/');
    if trimmed.is_empty() {
        return false;
    }
    // Reclaim deletes a bundle directory directly without a block leaf; check it
    // before transaction-UUID normalization strips the bundle name.
    if let Some(rest) = trimmed
        .strip_prefix(crate::disk::BUCKET_META_PREFIX)
        .and_then(|rest| rest.strip_prefix('/'))
        && is_usage_cache_page_meta_path(rest)
    {
        return true;
    }
    // Only unwrap a rollback file together with its transaction directory.
    // A bare backup name is not an alias for the object it follows.
    let transaction = trimmed
        .strip_suffix(crate::disk::STORAGE_FORMAT_FILE_BACKUP)
        .and_then(|parent| parent.strip_suffix('/'))
        .unwrap_or(trimmed);
    let normalized = match transaction.rsplit_once('/') {
        Some((prefix, tail)) if !prefix.is_empty() && Uuid::parse_str(tail).is_ok() => prefix,
        _ => trimmed,
    };
    if normalized == crate::disk::UNCLEAN_SHUTDOWN_MARKER_PATH {
        return true;
    }
    if let Some(owner) = normalized
        .strip_prefix(rustfs_data_usage::DURABLE_DIRTY_USAGE_REPLAY_PREFIX)
        .and_then(|path| path.strip_prefix('/'))
        .and_then(|file| file.strip_suffix(".json"))
    {
        return rustfs_utils::crypto::is_sha256_checksum(owner);
    }
    let Some(rest) = normalized
        .strip_prefix(crate::disk::BUCKET_META_PREFIX)
        .and_then(|rest| rest.strip_prefix('/'))
    else {
        return false;
    };
    if rest.is_empty() {
        return false;
    }
    if is_usage_cache_page_meta_path(rest) {
        return true;
    }
    match rest.split_once('/') {
        None => {
            let base = rest.strip_suffix(".bkp").unwrap_or(rest);
            base == crate::data_usage::DATA_USAGE_CACHE_NAME
                || matches!(
                    rest,
                    ".usage.v2.json"
                        | ".usage.v2.json.bkp"
                        | ".usage.v2.json.recovery-pending.json"
                        | ".usage.observed.json"
                        | ".usage.json"
                        | ".usage.json.bkp"
                        | ".bloomcycle.bin"
                        | ".compression.json"
                        | ".background-heal.json"
                )
        }
        Some((bucket, rustfs_data_usage::BUCKET_SCAN_PROGRESS_OBJECT_NAME)) => {
            !crate::store::utils::is_reserved_or_invalid_bucket(bucket, false)
        }
        Some((bucket, name)) => {
            !bucket.is_empty()
                && !bucket.contains('/')
                && bucket != "."
                && bucket != ".."
                && if is_usage_cache_page_path(name) {
                    !crate::store::utils::is_reserved_or_invalid_bucket(bucket, false)
                } else {
                    !name.contains('/') && name.strip_suffix(".bkp").unwrap_or(name) == crate::data_usage::DATA_USAGE_CACHE_NAME
                }
        }
    }
}

pub(crate) fn current_local_meta_mutation_gen() -> u64 {
    LOCAL_META_MUTATION_GEN.load(std::sync::atomic::Ordering::Acquire)
}

type LocalAuthorityCache = Arc<StdMutex<HashMap<String, (u64, Arc<BucketMetadata>)>>>;
type LocalIncarnationCache = Arc<StdMutex<HashMap<String, (u64, Uuid)>>>;
type DistributedAuthorityCache = Arc<StdMutex<DistributedAuthorityCacheState>>;

#[derive(Debug, Default)]
struct DistributedAuthorityCacheState {
    next_epoch: u64,
    last_gc_at: Option<Instant>,
    buckets: HashMap<String, DistributedAuthorityBucketEntry>,
}

#[derive(Debug, Default)]
struct DistributedAuthorityBucketEntry {
    last_invalidated_epoch: u64,
    invalidated_at: Option<Instant>,
    latest: Option<LatestDistributedAuthority>,
    lifecycle_fences: VecDeque<(rustfs_lock::CacheFenceProof, Instant)>,
    transaction_fences: VecDeque<(rustfs_lock::CacheFenceProof, Instant)>,
}

#[derive(Debug)]
struct LatestDistributedAuthority {
    metadata: Arc<BucketMetadata>,
    read_started_at: Instant,
}

/// Distinct per-lock read-quorum cohorts remembered per bucket. Tracking
/// lifecycle and transaction voter cohorts independently avoids Cartesian
/// `O(2^N * 2^N)` cohort explosion across multi-node fleets while requiring
/// both independent quorum proofs to have been recorded at or before
/// `latest.read_started_at`.
const DISTRIBUTED_AUTHORITY_FENCES_PER_BUCKET: usize = 32;

/// Upper bound on how long a fenced read is reused. The fence covers every
/// writer that is granted one of the two locks; this bounds what it cannot
/// see, such as heal completing a partial metadata write or a write that
/// lands after its writer lost the lock.
const DISTRIBUTED_AUTHORITY_TTL: Duration = Duration::from_secs(5);

const ENV_BUCKET_METADATA_DISTRIBUTED_CACHE_ENABLE: &str = "RUSTFS_BUCKET_METADATA_DISTRIBUTED_CACHE_ENABLE";

static BUCKET_METADATA_DISTRIBUTED_CACHE_ENABLED: std::sync::LazyLock<bool> =
    std::sync::LazyLock::new(|| rustfs_utils::get_env_bool(ENV_BUCKET_METADATA_DISTRIBUTED_CACHE_ENABLE, true));

/// Whether bucket read locks request cache-fence proofs and distributed
/// deployments reuse authoritative bucket metadata reads under them.
pub(crate) fn bucket_metadata_distributed_cache_enabled() -> bool {
    *BUCKET_METADATA_DISTRIBUTED_CACHE_ENABLED
}

/// Returns `true` when `recorded` and `current` carry the identical canonical
/// read-quorum voter stamp slice (`voter_boot_id`, `shard_index`, `generation`).
pub(crate) fn cache_fence_proof_covers(recorded: &rustfs_lock::CacheFenceProof, current: &rustfs_lock::CacheFenceProof) -> bool {
    !current.stamps().is_empty() && recorded == current
}

pub(crate) fn cache_fence_proof_supersedes(newer: &rustfs_lock::CacheFenceProof, older: &rustfs_lock::CacheFenceProof) -> bool {
    newer.stamps().iter().any(|stamp| {
        older.stamps().iter().any(|old| {
            old.voter_boot_id() == stamp.voter_boot_id()
                && old.shard_index() == stamp.shard_index()
                && old.generation() < stamp.generation()
        })
    })
}

/// Lock cache-fence proofs under which an authoritative bucket metadata read
/// may be reused on a distributed deployment.
///
/// Every write of a bucket's authoritative metadata holds the exclusive
/// metadata transaction lock, and bucket creation and deletion hold the
/// exclusive bucket lifecycle lock. Each capable voter advances a generation
/// on every exclusive grant of a key's shard, and an exclusive quorum always
/// shares a voter with a shared quorum. So when both read guards present
/// read-quorum proofs covered by proofs recorded at or before the latest
/// authoritative read, no writer was granted either lock in between, and the
/// read is still current.
#[derive(Clone, Debug)]
pub(crate) struct BucketAuthorityFence {
    lifecycle: rustfs_lock::CacheFenceProof,
    transaction: rustfs_lock::CacheFenceProof,
    lifecycle_lost: Option<Arc<rustfs_lock::distributed_lock::LockLostSignal>>,
    transaction_lost: Option<Arc<rustfs_lock::distributed_lock::LockLostSignal>>,
    #[cfg(test)]
    forced_lost: bool,
}

impl PartialEq for BucketAuthorityFence {
    fn eq(&self, other: &Self) -> bool {
        self.lifecycle == other.lifecycle && self.transaction == other.transaction
    }
}

impl Eq for BucketAuthorityFence {}

impl BucketAuthorityFence {
    /// `None` unless `lifecycle` is a bucket lifecycle read guard and
    /// `transaction` a metadata transaction read guard of `bucket`, both live
    /// and both carrying a complete read-quorum proof. Local fast locks and
    /// cohorts short of capable voters carry none.
    pub(crate) fn from_guards(
        bucket: &str,
        lifecycle: &rustfs_lock::NamespaceLockGuard,
        transaction: &rustfs_lock::NamespaceLockGuard,
    ) -> Option<Self> {
        if lifecycle.is_lock_lost() || transaction.is_lock_lost() {
            return None;
        }
        let lifecycle_proof = lifecycle.cache_fence_proof()?;
        let transaction_proof = transaction.cache_fence_proof()?;
        let fences_keys = lifecycle_proof.fences(&rustfs_lock::ObjectKey::new(
            bucket,
            crate::storage_api_contracts::bucket::BUCKET_LIFECYCLE_LOCK_OBJECT,
        )) && transaction_proof.fences(&rustfs_lock::ObjectKey::new(
            RUSTFS_META_BUCKET,
            bucket_metadata_transaction_lock_key(bucket),
        ));
        fences_keys.then(|| Self {
            lifecycle: lifecycle_proof.clone(),
            transaction: transaction_proof.clone(),
            lifecycle_lost: lifecycle.lock_lost_signal(),
            transaction_lost: transaction.lock_lost_signal(),
            #[cfg(test)]
            forced_lost: false,
        })
    }

    fn is_live(&self) -> bool {
        #[cfg(test)]
        if self.forced_lost {
            return false;
        }
        !self
            .lifecycle_lost
            .as_deref()
            .is_some_and(rustfs_lock::distributed_lock::LockLostSignal::is_lost)
            && !self
                .transaction_lost
                .as_deref()
                .is_some_and(rustfs_lock::distributed_lock::LockLostSignal::is_lost)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct PendingBucketCreationProof {
    pub(crate) generation: Uuid,
    pub(crate) intent: Vec<u8>,
    pub(crate) versioning_requested: bool,
    pub(crate) witnesses: Vec<crate::disk::os::NativeBucketCreationWitness>,
}

impl PendingBucketCreationProof {
    pub(crate) fn matches_metadata(&self, metadata: &BucketMetadata) -> Result<bool> {
        Ok(!metadata.bucket_creation_committed
            && metadata.bucket_incarnation_sidecar
            && metadata.bucket_incarnation_id == self.generation
            && metadata.marshal_msg()? == self.intent)
    }
}

#[cfg(test)]
#[derive(Debug)]
struct UncachedReloadPause {
    bucket: String,
    epoch: u64,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

/// Read-only fields from a published bucket generation. The backing metadata
/// stays private so a summary cannot accidentally serialize other configuration.
pub struct CachedBucketSummary(Arc<BucketMetadata>);

impl CachedBucketSummary {
    fn published(name: &str, row: &BucketMetadata) -> bool {
        row.bucket_incarnation_sidecar && !row.bucket_incarnation_id.is_nil() && Self::committed(name, row)
    }

    fn committed(name: &str, row: &BucketMetadata) -> bool {
        row.name == name
            && !row.is_uncommitted_creation_intent()
            && !row.needs_bucket_creation_commit()
            && !row.bucket_retirement_committed
    }

    /// Resolve the stored family, including legacy table markers.
    ///
    /// # Errors
    /// Rejects inconsistent identity records and family markers.
    pub fn bucket_kind(&self) -> Result<crate::storage_api_contracts::bucket::BucketKind> {
        self.0.bucket_kind()
    }

    pub fn incarnation(&self) -> Uuid {
        self.0.bucket_incarnation_id
    }

    pub fn created(&self) -> Option<OffsetDateTime> {
        (self.0.created != OffsetDateTime::UNIX_EPOCH).then_some(self.0.created)
    }

    /// # Errors
    /// A stored but undecodable policy is not equivalent to an absent one.
    pub fn policy(&self) -> Result<Option<&BucketPolicy>> {
        ConfigState::of(&self.0.policy_config_json, &self.0.policy_config)
            .require(&self.0.name, super::metadata::BUCKET_POLICY_CONFIG)
    }

    pub fn table_bucket_enabled(&self) -> bool {
        self.0.table_bucket_enabled()
    }
}

#[derive(Debug, Clone)]
pub struct BucketMetadataSys {
    metadata_map: Arc<RwLock<HashMap<String, Arc<BucketMetadata>>>>,
    pending_bucket_creations: Arc<RwLock<HashMap<String, PendingBucketCreationProof>>>,
    local_authority_cache: LocalAuthorityCache,
    local_incarnation_cache: LocalIncarnationCache,
    /// Authoritative reads reused on distributed deployments; see
    /// [`BucketAuthorityFence`].
    distributed_authority_cache: DistributedAuthorityCache,
    /// Serializes metadata-map commits and their derived cache updates for one
    /// bucket. Namespace locks, when present, are acquired before this lock.
    metadata_publish_locks: Arc<MetadataPublishLockRegistry>,
    /// Monotonic publication fence per bucket so delayed uncached reloads on
    /// 16+ node clusters cannot overwrite newer durability/ETag overrides or
    /// resurrect overrides cleared by a concurrent bucket deletion.
    next_override_publish_epoch: Arc<std::sync::atomic::AtomicU64>,
    override_publish_epochs: Arc<StdMutex<HashMap<String, u64>>>,
    #[cfg(test)]
    uncached_reload_pause: Arc<StdMutex<Option<UncachedReloadPause>>>,
    /// Deduplicates concurrent lazy loads of one bucket's metadata, so N
    /// simultaneous cache misses issue a single disk read instead of N.
    ///
    /// This is the `singleflight` that upstream applies to its own lazy
    /// `GetConfig`. Without it the namespace *read* lock the load holds is no
    /// help: read locks are shared, so it excludes concurrent config writers
    /// but not concurrent readers, and every caller still pays a full
    /// erasure-set metadata fanout. A separate registry from
    /// `metadata_publish_locks`, reusing the same per-bucket lock machinery.
    ///
    /// Lock order: this lock, then the namespace lock, then the publish lock,
    /// then the metadata map. It is only ever taken as the first of those, so
    /// it cannot invert against a path that already holds one of the others.
    lazy_load_locks: Arc<MetadataPublishLockRegistry>,
    /// Deduplicates concurrent cold-cache loads in
    /// [`Self::read_authoritative_metadata_from_disk_under_guard`] when
    /// `can_use_local_authority_cache` is true.
    ///
    /// Lock order: caller's bucket lifecycle / metadata-transaction guard ->
    /// `authority_load_locks` -> disk reads. Separate from `lazy_load_locks`
    /// (which is acquired before the bucket namespace lock); holders of
    /// `authority_load_locks` never acquire `lazy_load_locks`,
    /// `metadata_publish_locks`, or `metadata_map`. If the leader errors or the
    /// generation moves during the load, queued followers serialize and retry
    /// under their own held guard.
    authority_load_locks: Arc<MetadataPublishLockRegistry>,
    #[cfg(test)]
    authority_disk_loads: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    lazy_load_lock_probe: Arc<std::sync::atomic::AtomicBool>,
    /// Counts disk loads taken by the lazy `get_config` path, so a test can
    /// prove concurrent misses collapse into one.
    #[cfg(test)]
    lazy_disk_loads: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    legacy_migration_write_error: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(test)]
    legacy_migration_lock_probe: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(test)]
    object_lock_disk_read_errors: Arc<RwLock<HashSet<String>>>,
    #[cfg(test)]
    quota_migration_reload_timeouts: Arc<RwLock<HashSet<String>>>,
    /// Existing buckets confirmed to have no persisted metadata. These entries
    /// are non-authoritative and never enter `metadata_map`; config publish,
    /// peer reload, refresh, and bucket deletion fence their invalidation.
    fabricated_metadata: Arc<RwLock<HashSet<String>>>,
    /// Physically missing names are TTL-bounded to limit memory under bogus
    /// name floods while avoiding repeated namespace and erasure reads.
    missing_buckets: moka::future::Cache<String, ()>,
    hourly_lifecycle_cache: hourly_lifecycle::HourlyLifecycleCache,
    api: Arc<std::sync::RwLock<Weak<ECStore>>>,
}

impl BucketMetadataSys {
    pub fn new(api: Arc<ECStore>) -> Self {
        Self {
            metadata_map: Arc::new(RwLock::new(HashMap::new())),
            pending_bucket_creations: Arc::new(RwLock::new(HashMap::new())),
            local_authority_cache: Arc::new(StdMutex::new(HashMap::new())),
            local_incarnation_cache: Arc::new(StdMutex::new(HashMap::new())),
            distributed_authority_cache: Arc::new(StdMutex::new(DistributedAuthorityCacheState::default())),
            metadata_publish_locks: Arc::new(MetadataPublishLockRegistry {
                locks: StdMutex::new(HashMap::new()),
            }),
            next_override_publish_epoch: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            override_publish_epochs: Arc::new(StdMutex::new(HashMap::new())),
            #[cfg(test)]
            uncached_reload_pause: Arc::new(StdMutex::new(None)),
            lazy_load_locks: Arc::new(MetadataPublishLockRegistry {
                locks: StdMutex::new(HashMap::new()),
            }),
            authority_load_locks: Arc::new(MetadataPublishLockRegistry {
                locks: StdMutex::new(HashMap::new()),
            }),
            #[cfg(test)]
            authority_disk_loads: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            #[cfg(test)]
            lazy_load_lock_probe: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            #[cfg(test)]
            lazy_disk_loads: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            #[cfg(test)]
            legacy_migration_write_error: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            #[cfg(test)]
            legacy_migration_lock_probe: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            #[cfg(test)]
            object_lock_disk_read_errors: Arc::new(RwLock::new(HashSet::new())),
            #[cfg(test)]
            quota_migration_reload_timeouts: Arc::new(RwLock::new(HashSet::new())),
            fabricated_metadata: Arc::new(RwLock::new(HashSet::new())),
            missing_buckets: moka::future::Cache::builder()
                .max_capacity(MISSING_BUCKET_MAX_ENTRIES)
                .time_to_live(MISSING_BUCKET_TTL)
                .build(),
            hourly_lifecycle_cache: moka::future::Cache::builder()
                .max_capacity(1024)
                .time_to_live(Duration::from_secs(30))
                .build(),
            api: Arc::new(std::sync::RwLock::new(Arc::downgrade(&api))),
        }
    }

    pub(crate) fn object_store(&self) -> Arc<ECStore> {
        self.object_store_if_live()
            .expect("bucket metadata object store should still be live")
    }

    fn advance_override_publish_epoch(&self, bucket: &str) -> u64 {
        let epoch = self
            .next_override_publish_epoch
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
            + 1;
        let mut epochs = self
            .override_publish_epochs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        epochs.insert(bucket.to_owned(), epoch);
        epoch
    }

    fn clear_override_publish_epoch(&self, bucket: &str) -> bool {
        let mut epochs = self
            .override_publish_epochs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        epochs.remove(bucket).is_some()
    }

    fn override_publish_epoch(&self, bucket: &str) -> Option<u64> {
        let epochs = self
            .override_publish_epochs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        epochs.get(bucket).copied()
    }

    #[cfg(test)]
    async fn maybe_pause_uncached_reload_before_publish(&self, bucket: &str, epoch: u64) {
        let latch = {
            let mut guard = self
                .uncached_reload_pause
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if guard
                .as_ref()
                .is_some_and(|pause| pause.bucket == bucket && pause.epoch == epoch)
            {
                guard.take().map(|pause| (pause.entered, pause.release))
            } else {
                None
            }
        };
        if let Some((entered, release)) = latch {
            entered.notify_one();
            release.notified().await;
        }
    }

    pub(crate) async fn pending_bucket_creation(&self, bucket: &str) -> Option<PendingBucketCreationProof> {
        self.pending_bucket_creations.read().await.get(bucket).cloned()
    }

    pub(crate) async fn grant_pending_bucket_creation(&self, bucket: &str, proof: PendingBucketCreationProof) {
        self.pending_bucket_creations.write().await.insert(bucket.to_owned(), proof);
    }

    pub(crate) async fn revoke_pending_bucket_creation(&self, bucket: &str) {
        self.pending_bucket_creations.write().await.remove(bucket);
    }

    pub(crate) async fn consume_pending_bucket_creation(
        &self,
        bucket: &str,
        metadata: &BucketMetadata,
        witnesses: &[crate::disk::os::NativeBucketCreationWitness],
    ) -> Result<bool> {
        let mut pending = self.pending_bucket_creations.write().await;
        let Some(proof) = pending.get(bucket) else {
            return Ok(false);
        };
        if !proof.matches_metadata(metadata)?
            || proof.witnesses.len() != witnesses.len()
            || !proof
                .witnesses
                .iter()
                .zip(witnesses)
                .all(|(old, current)| old.matches(current))
            || !crate::disk::os::consume_native_creation_witnesses(witnesses)
        {
            return Ok(false);
        }
        pending.remove(bucket);
        Ok(true)
    }

    #[cfg(test)]
    pub(crate) async fn refresh_bucket_for_test(&self, bucket: &str) -> Result<()> {
        let expected = self.metadata_map.read().await.get(bucket).cloned();
        let lock = self.object_store().new_ns_lock(bucket, bucket).await?;
        let guard = lock.get_read_lock(crate::set_disk::get_lock_acquire_timeout()).await?;
        self.load_bucket_under_namespace(bucket, MetadataLoadMode::Refresh, expected.as_ref(), &guard)
            .await
    }

    #[cfg(test)]
    pub(crate) async fn publish_persisted_metadata_for_test(&self, bucket: &str) -> Result<()> {
        let expected = self.metadata_map.read().await.get(bucket).cloned();
        let lock = self.object_store().new_ns_lock(bucket, bucket).await?;
        let guard = lock.get_read_lock(crate::set_disk::get_lock_acquire_timeout()).await?;
        let (metadata, persisted) = await_bucket_namespace_operation(
            Some(&guard),
            bucket,
            "test cached metadata load",
            load_bucket_metadata_parse_with_presence(self.object_store(), bucket, true),
        )
        .await?;
        self.publish_if_unchanged(bucket, expected.as_ref(), metadata, persisted, &guard)
            .await
            .map(|_| ())
    }

    #[cfg(test)]
    pub(crate) async fn migrate_bucket_creation_commit_for_test(&self, bucket: &str) -> Result<()> {
        self.migrate_bucket_creation_commit(bucket).await.map(|_| ())
    }

    #[cfg(test)]
    pub(crate) async fn legacy_migration_reports_missing_bucket_for_test(&self, bucket: &str) -> Result<bool> {
        Ok(matches!(
            self.migrate_legacy_metadata(bucket).await?,
            BucketMetadataAuthority::MissingBucket
        ))
    }

    pub(crate) fn object_store_if_live(&self) -> Option<Arc<ECStore>> {
        self.api.read().unwrap_or_else(|poisoned| poisoned.into_inner()).upgrade()
    }

    pub(crate) fn store_handle(&self) -> Arc<std::sync::RwLock<Weak<ECStore>>> {
        Arc::clone(&self.api)
    }

    /// Whether the backing `ECStore` has been dropped.
    ///
    /// Used by `InstanceContext::clear_bucket_metadata_sys_if_stale` during
    /// `ECStore::drop` so a shared bootstrap context does not retain a
    /// `BucketMetadataSys` whose weak handle is dangling.
    pub(crate) fn is_store_stale(&self) -> bool {
        self.object_store_if_live().is_none()
    }

    /// Rebind this metadata system to a newly hot-reloaded `ECStore` generation
    /// without blocking on outer async `BucketMetadataSys` read/write locks.
    pub(crate) fn rebind_store(&self, api: Arc<ECStore>) {
        *self.api.write().unwrap_or_else(|poisoned| poisoned.into_inner()) = Arc::downgrade(&api);
    }

    fn metadata_publish_lock(&self, bucket: &str) -> Arc<Mutex<MetadataPublishLockState>> {
        Self::bucket_lock_in(&self.metadata_publish_locks, bucket)
    }

    /// Per-bucket gate for the lazy `get_config` disk load. See
    /// [`Self::lazy_load_locks`].
    fn lazy_load_lock(&self, bucket: &str) -> Arc<Mutex<MetadataPublishLockState>> {
        Self::bucket_lock_in(&self.lazy_load_locks, bucket)
    }

    /// Per-bucket gate for cold `local_authority_cache` loads. See
    /// [`Self::authority_load_locks`].
    fn authority_load_lock(&self, bucket: &str) -> Arc<Mutex<MetadataPublishLockState>> {
        Self::bucket_lock_in(&self.authority_load_locks, bucket)
    }

    fn bucket_lock_in(registry: &Arc<MetadataPublishLockRegistry>, bucket: &str) -> Arc<Mutex<MetadataPublishLockState>> {
        let mut locks = registry.locks.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        locks.get(bucket).and_then(Weak::upgrade).unwrap_or_else(|| {
            let lock = Arc::new_cyclic(|lock| {
                Mutex::new(MetadataPublishLockState {
                    bucket: bucket.to_string(),
                    registry: Arc::downgrade(registry),
                    lock: lock.clone(),
                })
            });
            locks.insert(bucket.to_string(), Arc::downgrade(&lock));
            lock
        })
    }

    async fn lock_metadata_publish(
        &self,
        bucket: &str,
        namespace_guard: &rustfs_lock::NamespaceLockGuard,
        operation: &'static str,
    ) -> Result<MetadataPublishGuard> {
        let lock = self.metadata_publish_lock(bucket);
        let guard = await_bucket_namespace_operation(Some(namespace_guard), bucket, operation, async {
            Ok(MetadataPublishGuard {
                _guard: lock.lock_owned().await,
            })
        })
        .await?;
        if namespace_guard.is_lock_lost() {
            return Err(Error::other(format!("bucket namespace lock was lost before {operation}: {bucket}")));
        }
        Ok(guard)
    }

    async fn bucket_exists(
        &self,
        bucket: &str,
        namespace_guard: &rustfs_lock::NamespaceLockGuard,
        operation: &'static str,
    ) -> Result<bool> {
        await_bucket_namespace_operation(Some(namespace_guard), bucket, operation, async {
            match self
                .object_store()
                .get_bucket_info_from_sets(bucket, &crate::storage_api_contracts::bucket::BucketOptions::default())
                .await
            {
                Ok(_) => Ok(true),
                Err(Error::VolumeNotFound) => Ok(false),
                Err(err) => Err(err),
            }
        })
        .await
    }

    pub fn init(&mut self, buckets: Vec<String>) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.init_internal(buckets).await;
        })
    }
    async fn init_internal(&self, buckets: Vec<String>) -> Result<()> {
        let count = self
            .object_store()
            .pools
            .iter()
            .map(|pool| pool.disk_set.len())
            .sum::<usize>()
            .checked_mul(10)
            .filter(|count| *count != 0)
            .ok_or_else(|| Error::other("bucket metadata store has no erasure sets"))?;

        let mut failed_buckets: HashSet<String> = HashSet::new();
        let mut buckets = buckets.as_slice();

        loop {
            if buckets.len() < count {
                self.concurrent_load(buckets, &mut failed_buckets, MetadataLoadMode::Initial)
                    .await;
                break;
            }

            self.concurrent_load(&buckets[..count], &mut failed_buckets, MetadataLoadMode::Initial)
                .await;

            buckets = &buckets[count..]
        }

        Ok(())
    }

    async fn concurrent_load(&self, buckets: &[String], failed_buckets: &mut HashSet<String>, mode: MetadataLoadMode) {
        let mut futures = Vec::new();

        for bucket in buckets.iter() {
            let api = self.object_store();
            let bucket = bucket.clone();
            futures.push(async move {
                sleep(Duration::from_millis(30)).await;
                let expected = match mode {
                    MetadataLoadMode::Initial => None,
                    MetadataLoadMode::Refresh => self.metadata_map.read().await.get(&bucket).cloned(),
                };
                let namespace_lock = api.new_ns_lock(&bucket, &bucket).await?;
                let namespace_guard = namespace_lock
                    .get_read_lock(crate::set_disk::get_lock_acquire_timeout())
                    .await?;
                self.load_bucket_under_namespace(&bucket, mode, expected.as_ref(), &namespace_guard)
                    .await
            });
        }

        let results = join_all(futures).await;

        for (bucket, res) in buckets.iter().zip(results) {
            match res {
                Ok(()) => {}
                Err(e) => {
                    if failed_buckets.insert(bucket.clone()) {
                        log_bucket_metadata_load_failure(bucket, &e);
                    }
                }
            }
        }
    }

    async fn concurrent_refresh_load(sys: Arc<RwLock<Self>>, buckets: &[String], failed_buckets: &mut HashSet<String>) {
        let mut futures = Vec::with_capacity(buckets.len());
        for bucket in buckets {
            let sys = Arc::clone(&sys);
            let bucket = bucket.clone();
            futures.push(async move {
                sleep(Duration::from_millis(30)).await;
                let Some(api) = sys.read().await.object_store_if_live() else {
                    return Ok(());
                };
                let namespace_lock = api.new_ns_lock(&bucket, &bucket).await?;
                let namespace_guard = namespace_lock
                    .get_read_lock(crate::set_disk::get_lock_acquire_timeout())
                    .await?;
                let metadata_sys = sys.read().await;
                let expected = metadata_sys.metadata_map.read().await.get(&bucket).cloned();
                metadata_sys
                    .load_bucket_under_namespace(&bucket, MetadataLoadMode::Refresh, expected.as_ref(), &namespace_guard)
                    .await
            });
        }
        let results = join_all(futures).await;
        for (bucket, result) in buckets.iter().zip(results) {
            if let Err(err) = result
                && failed_buckets.insert(bucket.clone())
            {
                log_bucket_metadata_load_failure(bucket, &err);
            }
        }
    }

    async fn load_bucket_under_namespace(
        &self,
        bucket: &str,
        mode: MetadataLoadMode,
        expected: Option<&Arc<BucketMetadata>>,
        namespace_guard: &rustfs_lock::NamespaceLockGuard,
    ) -> Result<()> {
        self.revoke_pending_bucket_creation(bucket).await;
        if !await_bucket_namespace_operation(
            Some(namespace_guard),
            bucket,
            "bucket metadata heal existence check",
            self.object_store().bucket_exists_for_heal(bucket),
        )
        .await?
        {
            if matches!(mode, MetadataLoadMode::Refresh) {
                let _publish_guard = self
                    .lock_metadata_publish(bucket, namespace_guard, "stale bucket metadata removal")
                    .await?;
                let had_override_epoch = self.clear_override_publish_epoch(bucket);
                let removed = self.metadata_map.write().await.remove(bucket).is_some();
                self.fabricated_metadata.write().await.remove(bucket);
                self.missing_buckets.insert(bucket.to_string(), ()).await;
                if removed || had_override_epoch {
                    BucketTargetSys::get().delete(bucket).await;
                    clear_bucket_overrides(bucket);
                    clear_application_configs(bucket);
                }
            }
            return Ok(());
        }

        await_bucket_namespace_operation(
            Some(namespace_guard),
            bucket,
            "bucket metadata heal",
            self.object_store().heal_bucket(
                bucket,
                &HealOpts {
                    recreate: true,
                    ..Default::default()
                },
            ),
        )
        .await?;

        let (bm, persisted) = await_bucket_namespace_operation(
            Some(namespace_guard),
            bucket,
            "bucket metadata load",
            load_bucket_metadata_parse_with_presence(self.object_store(), bucket, true),
        )
        .await?;
        match mode {
            MetadataLoadMode::Initial if persisted => {
                let bm = Arc::new(bm);
                let _publish_guard = self
                    .lock_metadata_publish(bucket, namespace_guard, "initial bucket metadata publish")
                    .await?;
                self.advance_override_publish_epoch(bucket);
                self.metadata_map.write().await.insert(bucket.to_string(), Arc::clone(&bm));
                self.fabricated_metadata.write().await.remove(bucket);
                self.missing_buckets.invalidate(bucket).await;
                sync_bucket_target_sys(bucket, &bm).await;
                sync_bucket_overrides(bucket, &bm);
                sync_application_configs(bucket, &bm);
            }
            MetadataLoadMode::Initial => {
                let _publish_guard = self
                    .lock_metadata_publish(bucket, namespace_guard, "initial bucket metadata absence publish")
                    .await?;
                if !self.metadata_map.read().await.contains_key(bucket) {
                    self.fabricated_metadata.write().await.insert(bucket.to_string());
                    self.missing_buckets.invalidate(bucket).await;
                }
            }
            MetadataLoadMode::Refresh => {
                self.publish_if_unchanged(bucket, expected, bm, persisted, namespace_guard)
                    .await?;
            }
        }
        Ok(())
    }

    async fn publish_if_unchanged(
        &self,
        bucket: &str,
        expected: Option<&Arc<BucketMetadata>>,
        metadata: BucketMetadata,
        persisted: bool,
        namespace_guard: &rustfs_lock::NamespaceLockGuard,
    ) -> Result<bool> {
        self.revoke_pending_bucket_creation(bucket).await;
        if !persisted {
            let _publish_guard = self
                .lock_metadata_publish(bucket, namespace_guard, "refreshed bucket metadata absence publish")
                .await?;
            let mut map = self.metadata_map.write().await;
            let unchanged = match (expected, map.get(bucket)) {
                (None, None) => true,
                (Some(expected), Some(current)) => Arc::ptr_eq(expected, current),
                _ => false,
            };
            if !unchanged {
                return Ok(false);
            }
            let had_override_epoch = self.clear_override_publish_epoch(bucket);
            let removed = map.remove(bucket).is_some();
            drop(map);
            self.fabricated_metadata.write().await.insert(bucket.to_string());
            self.missing_buckets.invalidate(bucket).await;
            if removed || had_override_epoch {
                BucketTargetSys::get().delete(bucket).await;
                clear_bucket_overrides(bucket);
                clear_application_configs(bucket);
            }
            return Ok(true);
        }
        let _publish_guard = self
            .lock_metadata_publish(bucket, namespace_guard, "refreshed bucket metadata publish")
            .await?;
        let metadata = Arc::new(metadata);
        let mut map = self.metadata_map.write().await;
        let unchanged = match (expected, map.get(bucket)) {
            (None, None) => true,
            (Some(expected), Some(current)) => Arc::ptr_eq(expected, current),
            _ => false,
        };
        if !unchanged {
            return Ok(false);
        }
        self.advance_override_publish_epoch(bucket);
        map.insert(bucket.to_string(), Arc::clone(&metadata));
        drop(map);
        self.fabricated_metadata.write().await.remove(bucket);
        self.missing_buckets.invalidate(bucket).await;
        sync_bucket_target_sys(bucket, &metadata).await;
        sync_bucket_overrides(bucket, &metadata);
        sync_application_configs(bucket, &metadata);
        Ok(true)
    }

    pub async fn get(&self, bucket: &str) -> Result<Arc<BucketMetadata>> {
        if is_meta_bucketname(bucket) {
            return Err(Error::ConfigNotFound);
        }

        let map = self.metadata_map.read().await;
        if let Some(bm) = map.get(bucket) {
            Ok(bm.clone())
        } else {
            Err(Error::ConfigNotFound)
        }
    }

    pub(crate) async fn cached_metadata(&self) -> Vec<Arc<BucketMetadata>> {
        self.metadata_map.read().await.values().cloned().collect()
    }

    /// A peer may still have the previous incarnation cached after a remote
    /// replacement. Only a local, online instance can fence a whole page
    /// against in-process metadata mutations without per-bucket disk reads.
    pub fn summary_generation(&self, store: &Arc<ECStore>) -> Option<u64> {
        (store.all_disks_local_and_online()
            && self
                .object_store_if_live()
                .is_some_and(|current| Arc::ptr_eq(&current, store)))
        .then(current_local_meta_mutation_gen)
    }

    /// Resolve only the sort keys for an authorized, filtered namespace.
    /// If any key is missing there is no reliable creation-time ordering.
    pub async fn cached_bucket_creation_times(&self, store: &Arc<ECStore>, names: &[&str]) -> Option<Vec<OffsetDateTime>> {
        self.summary_generation(store)?;
        let index = self.metadata_map.read().await;
        names
            .iter()
            .map(|&name| {
                let row = index.get(name)?;
                (CachedBucketSummary::published(name, row) && row.created != OffsetDateTime::UNIX_EPOCH).then_some(row.created)
            })
            .collect()
    }

    /// Read a discovery row using the same peer-reloaded metadata as ListTableBuckets.
    /// Cache misses use a read-only authority check and never migrate metadata.
    /// A discovery row alone cannot certify a distributed policy, usage or ETag.
    ///
    /// # Errors
    /// Rejects invalid metadata or a change of serving store.
    pub async fn read_bucket_summary(&self, store: &Arc<ECStore>, bucket: &str) -> Result<Option<CachedBucketSummary>> {
        if !self.object_store_if_live().is_some_and(|owner| Arc::ptr_eq(&owner, store)) {
            return Err(Error::PreconditionFailed);
        }
        if let Ok(row) = self.get(bucket).await
            && CachedBucketSummary::published(bucket, &row)
        {
            return Ok(Some(CachedBucketSummary(row)));
        }
        match read_scoped_authority(store, bucket, "bucket_summary_read").await? {
            BucketMetadataAuthority::MissingBucket => Ok(None),
            // A volume confirmed at read quorum can predate bucket metadata.
            // It has no family marker or certified incarnation until migration.
            BucketMetadataAuthority::Fabricated => Ok(Some(CachedBucketSummary(Arc::new(BucketMetadata {
                name: bucket.to_owned(),
                ..Default::default()
            })))),
            BucketMetadataAuthority::Authoritative(row)
                if CachedBucketSummary::committed(bucket, &row)
                    && row.bucket_incarnation_sidecar != row.bucket_incarnation_id.is_nil() =>
            {
                Ok(Some(CachedBucketSummary(row)))
            }
            _ => Err(Error::PreconditionFailed),
        }
    }

    /// Project only this page from the serving instance's published index.
    /// Missing or uncommitted rows stay unknown. No lazy loads or migrations.
    ///
    /// # Errors
    /// Returns an error if the index no longer belongs to the requested store.
    pub async fn cached_bucket_summaries(
        &self,
        store: &Arc<ECStore>,
        names: &[String],
    ) -> Result<HashMap<String, CachedBucketSummary>> {
        if !self
            .object_store_if_live()
            .is_some_and(|current| Arc::ptr_eq(&current, store))
        {
            return Err(Error::other("bucket metadata index does not belong to the serving store"));
        }
        if !store.all_disks_local_and_online() {
            return Ok(HashMap::new());
        }
        let index = self.metadata_map.read().await;
        Ok(names
            .iter()
            .filter_map(|name| {
                let row = index.get(name)?;
                CachedBucketSummary::published(name, row).then(|| (name.clone(), CachedBucketSummary(row.clone())))
            })
            .collect())
    }

    pub fn set(&self, bucket: String, bm: Arc<BucketMetadata>) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.revoke_pending_bucket_creation(&bucket).await;
            bump_local_meta_mutation_gen();
            if !is_meta_bucketname(&bucket) {
                let publish_lock = self.metadata_publish_lock(&bucket);
                let _publish_guard = publish_lock.lock().await;
                self.advance_override_publish_epoch(&bucket);
                let mut map = self.metadata_map.write().await;
                map.insert(bucket.clone(), bm.clone());
                drop(map);
                self.fabricated_metadata.write().await.remove(&bucket);
                self.missing_buckets.invalidate(&bucket).await;
                sync_bucket_target_sys(&bucket, &bm).await;
                sync_bucket_overrides(&bucket, &bm);
                sync_application_configs(&bucket, &bm);
            }
        })
    }

    /// Remove a bucket's cached metadata from the in-memory map.
    ///
    /// Returns `true` if an entry was present. Reserved meta buckets are ignored.
    pub fn remove<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            bump_local_meta_mutation_gen();
            if is_meta_bucketname(bucket) {
                return false;
            }
            self.invalidate_distributed_authority(bucket);
            self.revoke_pending_bucket_creation(bucket).await;
            let publish_lock = self.metadata_publish_lock(bucket);
            let _publish_guard = publish_lock.lock().await;
            let had_override_epoch = self.clear_override_publish_epoch(bucket);
            let mut map = self.metadata_map.write().await;
            let removed = map.remove(bucket).is_some();
            drop(map);
            let removed_fabricated = self.fabricated_metadata.write().await.remove(bucket);
            self.missing_buckets.insert(bucket.to_string(), ()).await;
            super::config_parse_mode::forget_bucket_config_parse_state(bucket);
            if removed || had_override_epoch {
                BucketTargetSys::get().delete(bucket).await;
                clear_bucket_overrides(bucket);
                clear_application_configs(bucket);
            }
            removed || removed_fabricated
        })
    }

    async fn _reset(&mut self) {
        self.pending_bucket_creations.write().await.clear();
        bump_local_meta_mutation_gen();
        let mut map = self.metadata_map.write().await;
        map.clear();
        drop(map);
        self.fabricated_metadata.write().await.clear();
        self.missing_buckets.invalidate_all();
    }

    /// The `Box::pin`s here and in [`Self::update_checked`] are load-bearing, not
    /// style. A bucket-config write nests incarnation resolution (which can drive
    /// legacy migration and a peer fan-out), a full metadata load, and `save`,
    /// which is itself an object PUT that pulls in the whole erasure write path —
    /// and every request that mutates bucket config is already several futures
    /// deep. Inlining all of that into one state machine overflows the worker
    /// stack in debug builds (rustfs#5648: `SIGABRT`, ~780KiB consumed between
    /// `update` and the config read alone). Keep these boxed.
    pub fn update<'a>(&'a self, bucket: &'a str, config_file: &'a str, data: Vec<u8>) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move {
            let incarnation_id = self.get_bucket_incarnation_id(bucket).boxed().await?;
            self.update_checked(bucket, config_file, data, true, incarnation_id, None)
                .boxed()
                .await
        })
    }

    pub fn delete<'a>(&'a self, bucket: &'a str, config_file: &'a str) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move {
            let incarnation_id = self.get_bucket_incarnation_id(bucket).boxed().await?;
            self.update_checked(bucket, config_file, Vec::new(), false, incarnation_id, None)
                .boxed()
                .await
        })
    }

    /// `updated_at`: `None` stamps the local clock; `Some` persists a
    /// replicated edit's source time (backlog#2292).
    async fn update_checked(
        &self,
        bucket: &str,
        config_file: &str,
        data: Vec<u8>,
        parse: bool,
        expected_incarnation_id: Uuid,
        updated_at: Option<OffsetDateTime>,
    ) -> Result<OffsetDateTime> {
        // Load through this system's own store, the one `save` persists to
        // (backlog#1052 S7). Reading from the ambient handle instead made the
        // read and the write of a single read-modify-write able to target
        // different instances.
        let mut bm = Self::load_bucket_metadata_for_update(self.object_store(), bucket, parse)
            .boxed()
            .await?;
        if !bm.bucket_incarnation_sidecar || bm.bucket_incarnation_id != expected_incarnation_id {
            return Err(Error::BucketNotFound(bucket.to_string()));
        }

        // The caller judged a replicated edit before it had the lock. A newer
        // edit may have been stored since, and this one must not undo it.
        if let Some(updated_at) = updated_at
            && let Some(stored) = overruling_config_stamp(&bm, config_file, &data, updated_at)
        {
            return Ok(stored);
        }

        let _quota_activation = Self::validate_quota_protocol_update(&bm, bucket, config_file, &data)?;
        let updated = match updated_at {
            Some(updated_at) => bm.update_config_at(config_file, data, updated_at)?,
            None => bm.update_config(config_file, data)?,
        };

        self.save(bm).boxed().await?;

        Ok(updated)
    }

    /// See the free [`update_config_with`]: same load-mutate-persist cycle as
    /// [`Self::update`], with the payload computed from the loaded metadata
    /// instead of supplied up front. Loads through this system's own store so
    /// the read and the persisted write target the same instance.
    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    async fn update_config_with<F>(&self, bucket: &str, config_file: &str, mutate: F) -> Result<OffsetDateTime>
    where
        F: FnOnce(&BucketMetadata) -> Result<Vec<u8>> + Send,
    {
        let incarnation_id = self.get_bucket_incarnation_id(bucket).await?;
        let ((updated, ()), _quota_activation) = self
            .edit_checked(
                bucket,
                |metadata| edit_config(metadata, bucket, config_file, |metadata| Ok((mutate(metadata)?, ()))),
                incarnation_id,
            )
            .await?;
        Ok(updated)
    }

    async fn edit_checked<F, T>(&self, bucket: &str, edit: F, expected_incarnation_id: Uuid) -> Result<T>
    where
        F: FnOnce(&mut BucketMetadata) -> Result<T> + Send,
        T: Send,
    {
        let mut bm = Self::load_bucket_metadata_for_update(self.object_store(), bucket, true)
            .boxed()
            .await?;
        if !bm.bucket_incarnation_sidecar || bm.bucket_incarnation_id != expected_incarnation_id {
            return Err(Error::BucketNotFound(bucket.to_string()));
        }

        let result = edit(&mut bm)?;

        self.save(bm).boxed().await?;

        Ok(result)
    }

    fn validate_quota_protocol_update(
        metadata: &BucketMetadata,
        bucket: &str,
        config_file: &str,
        data: &[u8],
    ) -> Result<Option<crate::services::notification_sys::ShardedQuotaActivation>> {
        if config_file != rustfs_config::QUOTA_CONFIG_FILE || data.is_empty() {
            return Ok(None);
        }
        let next = BucketQuota::unmarshal(data).map_err(Error::other)?;
        let previous = metadata.quota_config.as_ref();

        let sharded_protocol = super::quota::QUOTA_RESERVATION_PROTOCOL_V2;
        let was_sharded = previous.and_then(|quota| quota.reservation_protocol) == Some(sharded_protocol);
        let selects_sharded = next.reservation_protocol == Some(sharded_protocol);
        if was_sharded && (next.quota.is_some() || next.reservation_protocol.is_some()) && !selects_sharded {
            return Err(Error::PreconditionFailed);
        }
        if selects_sharded && !was_sharded {
            return crate::services::notification_sys::acquire_sharded_quota_activation()
                .map(Some)
                .ok_or_else(|| Error::namespace_lock_unavailable("quota_sharded_capability", bucket, config_file));
        }
        Ok(None)
    }

    /// Load a bucket's on-disk metadata as the base of a config rewrite.
    /// Outside erasure setups a missing metadata file degrades to a fresh
    /// default (legacy buckets without one); erasure setups fail instead of
    /// fabricating state that a quorum may still hold.
    async fn load_bucket_metadata_for_update(store: Arc<ECStore>, bucket: &str, parse: bool) -> Result<BucketMetadata> {
        if is_meta_bucketname(bucket) {
            return Err(Error::other("errInvalidArgument"));
        }

        match load_bucket_metadata_parse(store, bucket, parse).await {
            Ok(res) => Ok(res),
            Err(err) => {
                if !runtime_sources::setup_is_erasure().await
                    && !runtime_sources::setup_is_dist_erasure().await
                    && is_err_bucket_not_found(&err)
                {
                    Ok(BucketMetadata::new(bucket))
                } else {
                    error!("load bucket metadata failed: {}", err);
                    Err(err)
                }
            }
        }
    }

    async fn save(&self, bm: BucketMetadata) -> Result<()> {
        if is_meta_bucketname(&bm.name) {
            return Err(Error::other("errInvalidArgument"));
        }

        self.persist_and_set(bm).await
    }

    /// Persist metadata through this system's own store and cache it here
    /// (backlog#1052 S7). The store-scoped bucket path uses this so a second
    /// server's metadata never leaks into the ambient (first) instance.
    pub(crate) async fn persist_and_set(&self, bm: BucketMetadata) -> Result<()> {
        let mut bm = bm;
        self.revoke_pending_bucket_creation(&bm.name).await;
        bm.save_with_store(self.object_store()).await?;

        self.set(bm.name.clone(), Arc::new(bm)).await;

        Ok(())
    }

    async fn persist_new_and_set(&self, mut bm: BucketMetadata) -> Result<()> {
        self.revoke_pending_bucket_creation(&bm.name).await;
        bm.bucket_creation_committed = true;
        bm.bucket_creation_commit_record_present = true;
        save_bucket_incarnation(self.object_store(), &bm.name, bm.bucket_incarnation_id).await?;
        bm.bucket_incarnation_sidecar = true;
        bm.save_with_store_committed(self.object_store()).await?;
        self.set(bm.name.clone(), Arc::new(bm)).await;
        Ok(())
    }

    async fn persist_new_bucket_metadata_intent(&self, mut bm: BucketMetadata) -> Result<()> {
        self.revoke_pending_bucket_creation(&bm.name).await;
        bm.bucket_creation_committed = false;
        bm.bucket_creation_commit_record_present = true;
        save_bucket_incarnation(self.object_store(), &bm.name, bm.bucket_incarnation_id).await?;
        bm.bucket_incarnation_sidecar = true;
        bm.save_with_store(self.object_store()).await?;
        // A pending creation intent must not enter the authoritative cache. The
        // caller publishes it only after physical creation and commit-marker write.
        Ok(())
    }

    async fn commit_bucket_metadata(&self, mut bm: BucketMetadata) -> Result<()> {
        self.revoke_pending_bucket_creation(&bm.name).await;
        bm.parse_all_configs()?;
        bm.bucket_incarnation_sidecar = true;
        // The caller holds the full bucket creation fence (lifecycle, metadata
        // transaction, and namespace write) and physical creation already
        // returned, so this generation is committed.
        bm.bucket_creation_committed = true;
        bm.bucket_creation_commit_record_present = true;
        bm.save_with_store_committed(self.object_store()).await?;
        self.set(bm.name.clone(), Arc::new(bm)).await;
        Ok(())
    }

    async fn set_vector_bucket_retiring_state(
        &self,
        expected_store_id: Uuid,
        identity: &crate::storage_api_contracts::bucket::BucketHandle,
        retiring: bool,
    ) -> Result<()> {
        if identity.kind() != crate::storage_api_contracts::bucket::BucketKind::Vector {
            return Err(Error::PreconditionFailed);
        }
        let store = self.object_store_if_live().ok_or(Error::PreconditionFailed)?;
        if store.id != expected_store_id {
            return Err(Error::PreconditionFailed);
        }
        let bucket = identity.storage_bucket_id().as_str();
        let (mut bm, persisted) = super::metadata::load_bucket_metadata_parse_with_presence(store.clone(), bucket, true).await?;
        if !persisted {
            if retiring && super::retirement::is_retired(store.clone(), bucket, identity.incarnation().as_uuid()).await? {
                return Ok(());
            }
            return if retiring { Err(Error::ConfigNotFound) } else { Ok(()) };
        }
        bm.validate_managed_bucket_delete_identity(identity)?;
        bm.validate_managed_authoritative_configs()?;
        let desired_committed = !retiring;
        if bm.bucket_retirement_committed == retiring
            && bm.bucket_creation_committed == desired_committed
            && bm.bucket_creation_commit_record_present
        {
            return Ok(());
        }
        self.revoke_pending_bucket_creation(bucket).await;
        bm.bucket_retirement_committed = retiring;
        bm.bucket_creation_committed = desired_committed;
        bm.bucket_creation_commit_record_present = true;
        bm.bucket_incarnation_sidecar = true;
        bm.save_with_store_committed(store).await?;
        self.set(bm.name.clone(), Arc::new(bm)).await;
        Ok(())
    }

    async fn bucket_names(&self) -> Vec<String> {
        let mut names = self.metadata_map.read().await.keys().cloned().collect::<HashSet<_>>();
        names.extend(self.fabricated_metadata.read().await.iter().cloned());
        names.into_iter().collect()
    }

    pub fn get_config_from_disk<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<BucketMetadata>> {
        Box::pin(async move {
            if is_meta_bucketname(bucket) {
                return Err(Error::other("errInvalidArgument"));
            }

            load_bucket_metadata(self.object_store(), bucket).await
        })
    }

    #[cfg(test)]
    pub(crate) fn reload_from_store<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<()>> {
        self.reload_under_bucket_read_lock(bucket, false)
    }

    /// Converge a stale quota cache after a guarded migration saw a peer edit.
    /// A confirmed absence clears the stale entry under the same namespace fence.
    pub(crate) async fn reload_after_quota_migration(&self, bucket: &str) -> Result<()> {
        #[cfg(test)]
        if self.quota_migration_reload_timeouts.write().await.remove(bucket) {
            return Err(Error::Timeout);
        }
        self.reload_under_bucket_read_lock(bucket, true).await
    }

    #[cfg(test)]
    pub(crate) async fn inject_quota_migration_reload_timeout(&self, bucket: &str) {
        self.quota_migration_reload_timeouts.write().await.insert(bucket.to_owned());
    }

    fn reload_under_bucket_read_lock<'a>(&'a self, bucket: &'a str, allow_missing_bucket: bool) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if is_meta_bucketname(bucket) {
                return Err(Error::other("errInvalidArgument"));
            }

            let namespace_lock = self.object_store().new_ns_lock(bucket, bucket).await?;
            let namespace_guard = namespace_lock
                .get_read_lock(crate::set_disk::get_lock_acquire_timeout())
                .await?;
            self.reload_from_store_under_namespace(bucket, &namespace_guard, allow_missing_bucket)
                .await
        })
    }

    async fn reload_from_store_under_namespace(
        &self,
        bucket: &str,
        namespace_guard: &rustfs_lock::NamespaceLockGuard,
        allow_missing_bucket: bool,
    ) -> Result<()> {
        self.revoke_pending_bucket_creation(bucket).await;
        if !self
            .bucket_exists(bucket, namespace_guard, "bucket metadata reload existence check")
            .await?
        {
            if !allow_missing_bucket {
                return Err(Error::other(PEER_METADATA_NOT_PERSISTED));
            }
            return await_bucket_namespace_operation(Some(namespace_guard), bucket, "missing quota metadata publish", async {
                self.remove(bucket).await;
                Ok(())
            })
            .await;
        }
        // A concurrent publication can reject the snapshot we read. Re-read
        // from storage so a newer committed config does not lose its reload to
        // an older one that happened to publish first.
        for _ in 0..3 {
            let expected = self.metadata_map.read().await.get(bucket).cloned();
            let (metadata, persisted) = await_bucket_namespace_operation(
                Some(namespace_guard),
                bucket,
                "bucket metadata reload",
                load_bucket_metadata_parse_with_presence(self.object_store(), bucket, true),
            )
            .await?;
            if !persisted {
                return Err(Error::other(PEER_METADATA_NOT_PERSISTED));
            }
            let incarnation = metadata.bucket_incarnation_id;
            if self
                .publish_if_unchanged(bucket, expected.as_ref(), metadata, true, namespace_guard)
                .await?
            {
                self.hourly_lifecycle_cache
                    .invalidate(&(bucket.to_owned(), incarnation))
                    .await;
                return Ok(());
            }
        }
        Err(Error::other("bucket metadata changed repeatedly during reload"))
    }

    pub(crate) async fn is_missing_bucket(&self, bucket: &str) -> bool {
        self.missing_buckets.get(bucket).await.is_some()
            || (!self.metadata_map.read().await.contains_key(bucket) && !self.fabricated_metadata.read().await.contains(bucket))
    }

    pub async fn get_config(&self, bucket: &str) -> Result<(Arc<BucketMetadata>, bool)> {
        if is_meta_bucketname(bucket) {
            return Err(Error::ConfigNotFound);
        }

        let has_bm = {
            let map = self.metadata_map.read().await;
            map.get(bucket).cloned()
        };

        if let Some(bm) = has_bm {
            Ok((bm, false))
        } else {
            self.load_config_from_disk(bucket).await
        }
    }

    fn load_config_from_disk<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<(Arc<BucketMetadata>, bool)>> {
        Box::pin(async move {
            if self.fabricated_metadata.read().await.contains(bucket) || self.missing_buckets.get(bucket).await.is_some() {
                let mut bm = BucketMetadata::new(bucket);
                bm.default_timestamps();
                return Ok((Arc::new(bm), true));
            }

            // Collapse concurrent misses for this bucket into one disk load.
            // Taken before the namespace lock — see `lazy_load_locks` for the
            // ordering rule.
            let load_lock = self.lazy_load_lock(bucket);
            let _load_guard = load_lock.lock_owned().await;

            // Re-check every state: whoever held the gate before us may have
            // already answered this exact question.
            if let Some(bm) = self.metadata_map.read().await.get(bucket).cloned() {
                return Ok((bm, true));
            }
            if self.fabricated_metadata.read().await.contains(bucket) || self.missing_buckets.get(bucket).await.is_some() {
                let mut bm = BucketMetadata::new(bucket);
                bm.default_timestamps();
                return Ok((Arc::new(bm), true));
            }

            #[cfg(test)]
            self.lazy_disk_loads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

            self.revoke_pending_bucket_creation(bucket).await;
            let lock = self.object_store().new_ns_lock(bucket, bucket).await?;
            let guard = lock.get_read_lock(crate::set_disk::get_lock_acquire_timeout()).await?;
            #[cfg(test)]
            if self.lazy_load_lock_probe.load(std::sync::atomic::Ordering::Relaxed) {
                let competing = self.object_store().new_ns_lock(bucket, bucket).await?;
                assert!(
                    competing.get_write_lock(Duration::from_millis(20)).await.is_err(),
                    "lazy metadata IO must start while the bucket namespace read lock is held"
                );
            }
            let (bm, persisted) = await_bucket_namespace_operation(
                Some(&guard),
                bucket,
                "lazy bucket metadata load",
                load_bucket_metadata_parse_with_presence(self.object_store(), bucket, true).boxed(),
            )
            .await?;

            if persisted {
                // Object Lock metadata is persisted before physical bucket creation as a
                // creation intent. The commit marker distinguishes a committed bucket
                // from an intent left behind by an interrupted create.
                let require_write_quorum = bm.needs_bucket_creation_commit();

                await_bucket_namespace_operation(
                    Some(&guard),
                    bucket,
                    "lazy bucket metadata existence check",
                    async {
                        let store = self.object_store();
                        let options = crate::storage_api_contracts::bucket::BucketOptions::default();
                        if require_write_quorum {
                            store.get_bucket_info_from_sets(bucket, &options).await.map(|_| ())
                        } else {
                            store.check_bucket_presence_at_read_quorum(bucket).await
                        }
                    }
                    .boxed(),
                )
                .await
                .map_err(|err| bucket_namespace_error(bucket, err))?;
                if guard.is_lock_lost() {
                    return Err(Error::other(format!(
                        "bucket namespace lock was lost before lazy bucket metadata publish: {bucket}"
                    )));
                }
                let bm = Arc::new(bm);
                let _publish_guard = self
                    .lock_metadata_publish(bucket, &guard, "lazy bucket metadata publish")
                    .await?;
                let mut map = self.metadata_map.write().await;
                if let Some(current) = map.get(bucket) {
                    return Ok((Arc::clone(current), true));
                }
                self.advance_override_publish_epoch(bucket);
                map.insert(bucket.to_string(), bm.clone());
                drop(map);
                self.fabricated_metadata.write().await.remove(bucket);
                self.missing_buckets.invalidate(bucket).await;
                sync_bucket_target_sys(bucket, &bm).await;
                sync_bucket_overrides(bucket, &bm);
                sync_application_configs(bucket, &bm);
                return Ok((bm, true));
            } else {
                let exists = self
                    .bucket_exists(bucket, &guard, "lazy bucket metadata existence check")
                    .await?;
                let _publish_guard = self
                    .lock_metadata_publish(bucket, &guard, "lazy bucket metadata absence publish")
                    .await?;
                if let Some(current) = self.metadata_map.read().await.get(bucket).cloned() {
                    return Ok((current, true));
                }
                if exists {
                    self.advance_override_publish_epoch(bucket);
                    self.fabricated_metadata.write().await.insert(bucket.to_string());
                    self.missing_buckets.invalidate(bucket).await;
                } else {
                    if self.clear_override_publish_epoch(bucket) {
                        clear_bucket_overrides(bucket);
                    }
                    self.fabricated_metadata.write().await.remove(bucket);
                    self.missing_buckets.insert(bucket.to_string(), ()).await;
                }
            }

            Ok((Arc::new(bm), true))
        })
    }

    pub async fn get_versioning_config(&self, bucket: &str) -> Result<(VersioningConfiguration, OffsetDateTime)> {
        let bm = match self.get_config(bucket).await {
            Ok((res, _)) => res,
            Err(err) => {
                return if err == Error::ConfigNotFound {
                    Ok((VersioningConfiguration::default(), OffsetDateTime::UNIX_EPOCH))
                } else {
                    Err(err)
                };
            }
        };

        match ConfigState::of(&bm.versioning_config_xml, &bm.versioning_config)
            .require(bucket, super::metadata::BUCKET_VERSIONING_CONFIG)?
        {
            Some(config) => Ok((config.clone(), bm.versioning_config_updated_at)),
            None => Ok((VersioningConfiguration::default(), bm.versioning_config_updated_at)),
        }
    }

    async fn has_authoritative_never_versioned_state(&self, bucket: &str) -> Result<bool> {
        let BucketMetadataAuthority::Authoritative(metadata) = self.get_metadata_authority(bucket).await? else {
            return Ok(false);
        };

        if let Some(raw_len) = metadata.xml_config_unreadable_len(super::metadata::BUCKET_VERSIONING_CONFIG) {
            return Err(unreadable_config_error(bucket, super::metadata::BUCKET_VERSIONING_CONFIG, raw_len));
        }

        Ok(metadata.versioning_config.is_none() && metadata.versioning_config_xml.is_empty())
    }

    async fn get_authoritative_policy_metadata(&self, bucket: &str) -> Result<Arc<BucketMetadata>> {
        match self.get_metadata_authority(bucket).await? {
            BucketMetadataAuthority::Authoritative(bm) => Ok(bm),
            BucketMetadataAuthority::Fabricated => match self.migrate_legacy_metadata(bucket).await? {
                BucketMetadataAuthority::Authoritative(bm) => Ok(bm),
                BucketMetadataAuthority::Fabricated => {
                    Err(Error::other(format!("bucket policy metadata is not authoritative: {bucket}")))
                }
                BucketMetadataAuthority::MissingBucket => Err(Error::ConfigNotFound),
            },
            BucketMetadataAuthority::MissingBucket => Err(Error::ConfigNotFound),
        }
    }

    pub async fn get_bucket_policy(&self, bucket: &str) -> Result<(BucketPolicy, OffsetDateTime)> {
        let bm = self.get_authoritative_policy_metadata(bucket).await?;

        if let Some(config) = &bm.policy_config {
            Ok((config.clone(), bm.policy_config_updated_at))
        } else if !bm.policy_config_json.is_empty() {
            Ok((BucketPolicy::from_stored_json(&bm.policy_config_json)?, bm.policy_config_updated_at))
        } else {
            Err(Error::ConfigNotFound)
        }
    }

    /// Reads both the bucket policy presence and table-bucket marker from a single
    /// authoritative metadata lookup so authorization avoids repeated cache acquisitions.
    pub async fn get_bucket_authz_snapshot(&self, bucket: &str) -> Result<BucketAuthzSnapshot> {
        let bm = self.get_authoritative_policy_metadata(bucket).await?;
        let has_policy = bm.policy_config.is_some() || !bm.policy_config_json.is_empty();
        Ok(BucketAuthzSnapshot {
            has_policy,
            table_bucket_enabled: bm.table_bucket_enabled(),
        })
    }

    /// Returns the raw JSON string of the bucket policy as originally stored.
    /// This preserves the exact format of the policy document as it was PUT.
    pub async fn get_bucket_policy_raw(&self, bucket: &str) -> Result<(String, OffsetDateTime)> {
        let bm = match self.get_metadata_authority(bucket).await? {
            BucketMetadataAuthority::Authoritative(bm) => bm,
            BucketMetadataAuthority::Fabricated => {
                return Err(Error::other(format!("bucket policy metadata is not authoritative: {bucket}")));
            }
            BucketMetadataAuthority::MissingBucket => return Err(Error::ConfigNotFound),
        };

        if bm.policy_config_json.is_empty() {
            Err(Error::ConfigNotFound)
        } else {
            let policy_str = String::from_utf8(bm.policy_config_json.clone())
                .map_err(|e| Error::other(format!("invalid UTF-8 in policy JSON: {}", e)))?;
            Ok((policy_str, bm.policy_config_updated_at))
        }
    }

    pub async fn get_bucket_acl_config(&self, bucket: &str) -> Result<(String, OffsetDateTime)> {
        let (bm, _) = self.get_config(bucket).await?;

        if let Some(config) = &bm.bucket_acl_config {
            Ok((config.clone(), bm.bucket_acl_config_updated_at))
        } else {
            Err(Error::ConfigNotFound)
        }
    }

    pub async fn get_tagging_config(&self, bucket: &str) -> Result<(Tagging, OffsetDateTime)> {
        let (bm, _) = self.get_config(bucket).await?;

        match ConfigState::of(&bm.tagging_config_xml, &bm.tagging_config).require(bucket, BUCKET_TAGGING_CONFIG)? {
            Some(config) => Ok((config.clone(), bm.tagging_config_updated_at)),
            None => Err(Error::ConfigNotFound),
        }
    }

    pub async fn get_authoritative_tagging_config(&self, bucket: &str) -> Result<Option<Tagging>> {
        // Read disk authority under a namespace read lock rather than trusting
        // a peer's possibly stale metadata_map cache: peer tagging updates are
        // notified asynchronously, and treating a stale cached absence as truth
        // lets expiration discovery scan a newly enabled archive container.
        let bm = match self
            .read_authoritative_metadata_from_disk_under_transaction_lock(bucket)
            .await?
        {
            BucketMetadataAuthority::Authoritative(bm) => bm,
            BucketMetadataAuthority::Fabricated => return Err(Error::other("bucket tagging metadata is not authoritative")),
            BucketMetadataAuthority::MissingBucket => return Err(Error::ConfigNotFound),
        };
        let tagging_config = match bm.tagging_config.as_ref() {
            Some(config) => Some(config.clone()),
            None if !bm.tagging_config_xml.is_empty() => super::utils::deserialize::<Tagging>(&bm.tagging_config_xml).ok(),
            None => None,
        };

        match ConfigState::of(&bm.tagging_config_xml, &tagging_config).require(bucket, BUCKET_TAGGING_CONFIG)? {
            Some(config) => Ok(Some(config.clone())),
            None => Ok(None),
        }
    }

    pub async fn get_public_access_block_config(&self, bucket: &str) -> Result<(PublicAccessBlockConfiguration, OffsetDateTime)> {
        let (bm, _) = self.get_config(bucket).await?;

        match ConfigState::of(&bm.public_access_block_config_xml, &bm.public_access_block_config)
            .require(bucket, super::metadata::BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG)?
        {
            Some(config) => Ok((config.clone(), bm.public_access_block_config_updated_at)),
            None => Err(Error::ConfigNotFound),
        }
    }

    pub async fn get_object_lock_config(&self, bucket: &str) -> Result<(ObjectLockConfiguration, OffsetDateTime)> {
        match self.get_object_lock_config_state(bucket).await? {
            ObjectLockConfigState::Configured { config, updated_at } => Ok((config, updated_at)),
            ObjectLockConfigState::ConfirmedAbsent => Err(Error::ConfigNotFound),
            ObjectLockConfigState::Fabricated => {
                Err(Error::other(format!("bucket Object Lock metadata is not authoritative: {bucket}")))
            }
        }
    }

    pub async fn get_object_lock_config_state(&self, bucket: &str) -> Result<ObjectLockConfigState> {
        self.find_object_lock_config_state(bucket).await?.ok_or(Error::ConfigNotFound)
    }

    /// Read authoritative Object Lock state from this metadata system.
    /// A confirmed missing bucket returns `None`.
    /// # Errors
    /// Returns storage, migration, or validation errors when the state cannot be read.
    pub async fn find_object_lock_config_state(&self, bucket: &str) -> Result<Option<ObjectLockConfigState>> {
        let authority = match self.get_metadata_authority(bucket).await? {
            BucketMetadataAuthority::Fabricated => self.migrate_legacy_metadata(bucket).await?,
            authority => authority,
        };
        match authority {
            BucketMetadataAuthority::Authoritative(bm) => object_lock_config_state_from_authoritative_metadata(&bm).map(Some),
            BucketMetadataAuthority::Fabricated => Ok(Some(ObjectLockConfigState::Fabricated)),
            BucketMetadataAuthority::MissingBucket => Ok(None),
        }
    }

    async fn get_bucket_incarnation_id(&self, bucket: &str) -> Result<Uuid> {
        if is_meta_bucketname(bucket) {
            return Err(Error::BucketNotFound(bucket.to_string()));
        }

        let authority = self.get_metadata_authority(bucket).await?;
        if let BucketMetadataAuthority::Authoritative(metadata) = &authority
            && metadata.bucket_incarnation_sidecar
            && !metadata.bucket_incarnation_id.is_nil()
        {
            return Ok(metadata.bucket_incarnation_id);
        }

        match authority {
            BucketMetadataAuthority::Authoritative(_) | BucketMetadataAuthority::Fabricated => {
                match self.migrate_legacy_metadata(bucket).await? {
                    BucketMetadataAuthority::Authoritative(metadata)
                        if metadata.bucket_incarnation_sidecar && !metadata.bucket_incarnation_id.is_nil() =>
                    {
                        Ok(metadata.bucket_incarnation_id)
                    }
                    BucketMetadataAuthority::Authoritative(_) | BucketMetadataAuthority::Fabricated => {
                        Err(Error::other(format!("bucket incarnation metadata is not authoritative: {bucket}")))
                    }
                    BucketMetadataAuthority::MissingBucket => Err(Error::BucketNotFound(bucket.to_string())),
                }
            }
            BucketMetadataAuthority::MissingBucket => Err(Error::BucketNotFound(bucket.to_string())),
        }
    }

    async fn get_bucket_incarnation_id_from_disk(&self, bucket: &str) -> Result<Uuid> {
        if is_meta_bucketname(bucket) {
            return Err(Error::BucketNotFound(bucket.to_string()));
        }
        let incarnation_id = self.find_bucket_incarnation_id_from_disk(bucket).await?;
        Self::require_bucket_incarnation_id(bucket, incarnation_id)
    }

    fn find_bucket_incarnation_id_from_disk<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<Option<Uuid>>> {
        Box::pin(async move {
            if is_meta_bucketname(bucket) {
                return Ok(None);
            }
            let _transaction_guard = acquire_metadata_transaction_guard(
                self.object_store(),
                bucket,
                "bucket_incarnation_disk_read",
                rustfs_lock::LockType::Shared,
            )
            .await?;
            self.find_bucket_incarnation_id_under_transaction_lock(bucket, &_transaction_guard)
                .await
        })
    }

    fn find_live_bucket_incarnation_id_from_disk<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<Option<Uuid>>> {
        Box::pin(async move {
            if is_meta_bucketname(bucket) {
                return Err(Error::BucketNotFound(bucket.to_string()));
            }
            let transaction_guard = acquire_metadata_transaction_guard(
                self.object_store(),
                bucket,
                "bucket_incarnation_disk_read",
                rustfs_lock::LockType::Shared,
            )
            .await?;
            await_bucket_namespace_operation(Some(&transaction_guard), bucket, "bucket live existence disk read", async {
                match self
                    .object_store()
                    .get_bucket_info_from_sets(bucket, &crate::storage_api_contracts::bucket::BucketOptions::default())
                    .await
                {
                    Ok(_) => Ok(()),
                    Err(err) if is_err_strict_volume_not_found(&err) => Err(Error::BucketNotFound(bucket.to_string())),
                    Err(err) => Err(err),
                }
            })
            .await?;
            self.find_bucket_incarnation_id_under_transaction_lock(bucket, &transaction_guard)
                .await
        })
    }

    fn get_bucket_incarnation_id_under_transaction_lock<'a>(
        &'a self,
        bucket: &'a str,
        transaction_guard: &'a rustfs_lock::NamespaceLockGuard,
    ) -> BoxFuture<'a, Result<Uuid>> {
        Box::pin(async move {
            let incarnation_id = self
                .find_bucket_incarnation_id_under_transaction_lock(bucket, transaction_guard)
                .await?;
            Self::require_bucket_incarnation_id(bucket, incarnation_id)
        })
    }

    async fn get_bucket_incarnation_id_for_options_under_guard(
        &self,
        bucket: &str,
        transaction_guard: &rustfs_lock::NamespaceLockGuard,
    ) -> Result<Uuid> {
        let store = self.object_store();
        let can_use_local_cache = !store.ctx.lock_manager().is_disabled() && store.all_disks_local_and_online();
        let gen_before = current_local_meta_mutation_gen();
        if can_use_local_cache {
            // Drop each cache mutex guard before acquiring the other so the two
            // cache locks are never nested.
            let from_incarnation_cache = self
                .local_incarnation_cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(bucket)
                .filter(|(cached_gen, _)| *cached_gen == gen_before)
                .map(|(_, id)| *id);
            let cached_id = from_incarnation_cache.or_else(|| {
                self.local_authority_cache
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(bucket)
                    .filter(|(cached_gen, bm)| {
                        *cached_gen == gen_before && bm.bucket_incarnation_sidecar && !bm.bucket_incarnation_id.is_nil()
                    })
                    .map(|(_, bm)| bm.bucket_incarnation_id)
            });
            if let Some(incarnation_id) = cached_id {
                Self::ensure_transaction_lock_held(bucket, transaction_guard)?;
                if current_local_meta_mutation_gen() == gen_before && store.all_disks_local_and_online() {
                    return Ok(incarnation_id);
                }
            }
        }
        let incarnation_id = self
            .get_bucket_incarnation_id_under_transaction_lock(bucket, transaction_guard)
            .await?;
        if can_use_local_cache
            && !incarnation_id.is_nil()
            && current_local_meta_mutation_gen() == gen_before
            && store.all_disks_local_and_online()
        {
            self.local_incarnation_cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(bucket.to_string(), (gen_before, incarnation_id));
        }
        Ok(incarnation_id)
    }

    fn require_bucket_incarnation_id(bucket: &str, incarnation_id: Option<Uuid>) -> Result<Uuid> {
        incarnation_id.ok_or_else(|| Error::other(format!("bucket incarnation metadata is not authoritative: {bucket}")))
    }

    fn ensure_transaction_lock_held(bucket: &str, transaction_guard: &rustfs_lock::NamespaceLockGuard) -> Result<()> {
        if transaction_guard.is_lock_lost() {
            return Err(Error::other(format!("bucket incarnation metadata transaction lock was lost: {bucket}")));
        }
        Ok(())
    }

    async fn find_bucket_incarnation_id_under_transaction_lock(
        &self,
        bucket: &str,
        transaction_guard: &rustfs_lock::NamespaceLockGuard,
    ) -> Result<Option<Uuid>> {
        let incarnation_id = load_bucket_incarnation(self.object_store(), bucket).await?;
        Self::ensure_transaction_lock_held(bucket, transaction_guard)?;
        Ok(incarnation_id)
    }

    async fn get_metadata_authority(&self, bucket: &str) -> Result<BucketMetadataAuthority> {
        if is_meta_bucketname(bucket) {
            return Ok(BucketMetadataAuthority::MissingBucket);
        }

        // Bind before matching: holding the map guard across the migration would
        // deadlock on the publish write.
        let cached = self.metadata_map.read().await.get(bucket).cloned();
        if let Some(bm) = cached {
            if bm.needs_bucket_creation_commit() {
                return self.migrate_bucket_creation_commit(bucket).await;
            }
            return Ok(BucketMetadataAuthority::Authoritative(bm));
        }
        if self.fabricated_metadata.read().await.contains(bucket) {
            return Ok(BucketMetadataAuthority::Fabricated);
        }
        if self.missing_buckets.get(bucket).await.is_some() {
            return Ok(BucketMetadataAuthority::MissingBucket);
        }

        self.get_config(bucket).await?;

        let loaded = self.metadata_map.read().await.get(bucket).cloned();
        if let Some(bm) = loaded {
            if bm.needs_bucket_creation_commit() {
                self.migrate_bucket_creation_commit(bucket).await
            } else {
                Ok(BucketMetadataAuthority::Authoritative(bm))
            }
        } else if self.fabricated_metadata.read().await.contains(bucket) {
            Ok(BucketMetadataAuthority::Fabricated)
        } else if self.missing_buckets.get(bucket).await.is_some() {
            Ok(BucketMetadataAuthority::MissingBucket)
        } else {
            Err(Error::other(format!("bucket metadata authority was not classified: {bucket}")))
        }
    }

    /// Persist the creation-commit proof for an Object Lock bucket created
    /// before this field existed.
    ///
    /// Lock order matches the established config-write order: metadata
    /// transaction (write), then bucket namespace (read). The authoritative
    /// metadata is re-read under both fences and the physical namespace is
    /// revalidated at write quorum, so a stale snapshot can neither revert an
    /// acknowledged configuration update nor outlive a delete/recreate.
    fn migrate_bucket_creation_commit<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<BucketMetadataAuthority>> {
        Box::pin(async move {
            self.revoke_pending_bucket_creation(bucket).await;
            let transaction_guard = acquire_metadata_transaction_guard(
                self.object_store(),
                bucket,
                "bucket_creation_commit_migration",
                rustfs_lock::LockType::Exclusive,
            )
            .await?;
            let namespace_lock = self.object_store().new_ns_lock(bucket, bucket).await?;
            let namespace_guard = namespace_lock
                .get_read_lock(crate::set_disk::get_lock_acquire_timeout())
                .await?;

            // Write quorum must still prove that the physical namespace committed.
            await_bucket_namespace_operation(
                Some(&namespace_guard),
                bucket,
                "bucket creation commitment existence check",
                self.object_store()
                    .get_bucket_info_from_sets(bucket, &crate::storage_api_contracts::bucket::BucketOptions::default()),
            )
            .await
            .map_err(|err| bucket_namespace_error(bucket, err))?;

            let (mut metadata, persisted) = await_bucket_namespace_operation(
                Some(&namespace_guard),
                bucket,
                "bucket creation commitment metadata reload",
                load_bucket_metadata_parse_with_presence(self.object_store(), bucket, true),
            )
            .await?;
            if !persisted {
                return Ok(BucketMetadataAuthority::Fabricated);
            }
            if metadata.needs_bucket_creation_commit() {
                // Managed identities are published only by their original creation commit.
                // Physical directories do not prove that the managed configuration was committed.
                if metadata.bucket_kind()? == crate::storage_api_contracts::bucket::BucketKind::Vector {
                    return Err(Error::PreconditionFailed);
                }
                metadata.bucket_creation_committed = true;
                metadata.save_with_store_committed(self.object_store()).await?;
            }

            if transaction_guard.is_lock_lost() || namespace_guard.is_lock_lost() {
                // Stable message: formatted per-bucket detail would split quorum
                // error buckets (backlog#1845).
                return Err(Error::other("bucket creation commitment fence was lost before publish"));
            }
            let metadata = Arc::new(metadata);
            let _publish_guard = self
                .lock_metadata_publish(bucket, &namespace_guard, "bucket creation commitment publish")
                .await?;
            self.metadata_map
                .write()
                .await
                .insert(bucket.to_string(), Arc::clone(&metadata));
            self.fabricated_metadata.write().await.remove(bucket);
            self.missing_buckets.invalidate(bucket).await;
            Ok(BucketMetadataAuthority::Authoritative(metadata))
        })
    }

    fn migrate_legacy_metadata<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<BucketMetadataAuthority>> {
        Box::pin(async move {
            if is_meta_bucketname(bucket) {
                return Ok(BucketMetadataAuthority::MissingBucket);
            }
            let _transaction_guard = acquire_metadata_transaction_guard(
                self.object_store(),
                bucket,
                "bucket_metadata_legacy_migration",
                rustfs_lock::LockType::Exclusive,
            )
            .await?;

            let authority = self
                .load_authoritative_metadata_from_disk_under_transaction_lock(bucket)
                .await?;
            if _transaction_guard.is_lock_lost() {
                return Err(Error::other(format!("legacy bucket metadata transaction lock was lost: {bucket}")));
            }
            Ok(authority)
        })
    }

    async fn load_bucket_mutation_snapshot(
        &self,
        bucket: &str,
        purpose: BucketMutationPurpose,
    ) -> Result<BucketMutationSnapshot> {
        // Match bucket creation and deletion: lifecycle, metadata transaction,
        // then bucket namespace. Keep the lifecycle fence across the read-to-
        // write handoff to the existing legacy initialization transaction.
        let lifecycle_guard = self.object_store().acquire_bucket_lifecycle_read_lock(bucket).await?;
        if let Some(snapshot) = Box::pin(self.read_bucket_mutation_snapshot(bucket, &lifecycle_guard, purpose)).await? {
            return Ok(snapshot);
        }
        if matches!(purpose, BucketMutationPurpose::PoolMovementVerification) {
            return Err(Error::PreconditionFailed);
        }

        let authority = await_bucket_namespace_operation(
            Some(&lifecycle_guard),
            bucket,
            "initialize legacy bucket metadata for mutation",
            Box::pin(self.migrate_legacy_metadata(bucket)),
        )
        .await?;
        match authority {
            BucketMetadataAuthority::Authoritative(metadata) if metadata.needs_bucket_creation_commit() => {
                await_bucket_namespace_operation(
                    Some(&lifecycle_guard),
                    bucket,
                    "confirm legacy bucket creation for mutation",
                    Box::pin(self.migrate_bucket_creation_commit(bucket)),
                )
                .await?;
            }
            BucketMetadataAuthority::Authoritative(_) => {}
            BucketMetadataAuthority::Fabricated => return Err(Error::PreconditionFailed),
            BucketMetadataAuthority::MissingBucket => return Err(Error::BucketNotFound(bucket.to_owned())),
        }

        Box::pin(self.read_bucket_mutation_snapshot(bucket, &lifecycle_guard, purpose))
            .await?
            .ok_or(Error::PreconditionFailed)
    }

    async fn read_bucket_mutation_snapshot(
        &self,
        bucket: &str,
        lifecycle_guard: &rustfs_lock::NamespaceLockGuard,
        purpose: BucketMutationPurpose,
    ) -> Result<Option<BucketMutationSnapshot>> {
        let store = self.object_store();
        let for_pool_movement = matches!(
            purpose,
            BucketMutationPurpose::PoolMovement | BucketMutationPurpose::PoolMovementVerification
        );
        let transaction_guard = acquire_metadata_transaction_guard(
            store.clone(),
            bucket,
            "bucket_mutation_snapshot_read",
            rustfs_lock::LockType::Shared,
        )
        .await?;
        let namespace_lock = store.new_ns_lock(bucket, bucket).await?;
        let namespace_guard = namespace_lock
            .get_read_lock(crate::set_disk::get_lock_acquire_timeout())
            .await?;
        let present = Box::pin(Self::read_present_bucket_metadata_under_guard(
            &store,
            bucket,
            &namespace_guard,
            for_pool_movement,
        ))
        .await;
        // The guarded read can return early on lease loss. Preserve the same
        // typed failure as a fence lost after the metadata read.
        if namespace_guard.is_lock_lost() {
            return Err(Error::PreconditionFailed);
        }
        let Some((metadata, persisted)) = present? else {
            return Err(Error::BucketNotFound(bucket.to_owned()));
        };
        if for_pool_movement {
            for config in [
                super::metadata::BUCKET_VERSIONING_CONFIG,
                BUCKET_LIFECYCLE_CONFIG,
                super::metadata::BUCKET_REPLICATION_CONFIG,
            ] {
                if let Some(raw_len) = metadata.xml_config_unreadable_len(config) {
                    return Err(unreadable_config_error(bucket, config, raw_len));
                }
            }
        }

        let incarnation = if metadata.bucket_incarnation_sidecar {
            Some(metadata.bucket_incarnation_id)
        } else if !persisted {
            // The sidecar may be the only completed write of an interrupted
            // migration. Keep it fenced and distinguish a retired identity.
            if super::metadata::is_canonical_vector_storage_bucket_id(bucket) {
                return Err(Error::PreconditionFailed);
            }
            load_bucket_incarnation(store.clone(), bucket).await?
        } else {
            None
        };
        if let Some(incarnation) = incarnation
            && super::retirement::is_retired(store.clone(), bucket, incarnation).await?
        {
            return Err(Error::BucketNotFound(bucket.to_owned()));
        }

        let snapshot = if metadata.bucket_incarnation_sidecar && !metadata.needs_bucket_creation_commit() {
            let active_hourly_rules = for_pool_movement
                && hourly_lifecycle::read_config(store, bucket, metadata.bucket_incarnation_id)
                    .await?
                    .has_active_rules("");
            Some(BucketMutationSnapshot {
                metadata,
                active_hourly_rules,
            })
        } else {
            None
        };
        if [lifecycle_guard, &transaction_guard, &namespace_guard]
            .iter()
            .any(|guard| guard.is_lock_lost())
        {
            return Err(Error::PreconditionFailed);
        }
        Ok(snapshot)
    }

    fn data_movement_bucket_configs(
        mut metadata: BucketMetadata,
        active_hourly_rules: bool,
    ) -> Result<DataMovementBucketConfigs> {
        let lifecycle_config = metadata.lifecycle_config.take().filter(|config| !config.rules.is_empty());
        let object_lock_config = if lifecycle_config.is_some() || active_hourly_rules {
            match object_lock_config_state_from_authoritative_metadata(&metadata)? {
                ObjectLockConfigState::Configured { config, .. } => Some(config),
                ObjectLockConfigState::ConfirmedAbsent => None,
                ObjectLockConfigState::Fabricated => return Err(Error::PreconditionFailed),
            }
        } else {
            None
        };
        Ok(DataMovementBucketConfigs {
            bucket_incarnation_id: Some(metadata.bucket_incarnation_id),
            lifecycle_config,
            object_lock_config,
            replication_config: metadata
                .replication_config
                .map(|config| (config, metadata.replication_config_updated_at)),
        })
    }

    async fn load_authoritative_metadata_from_disk_under_transaction_lock(
        &self,
        bucket: &str,
    ) -> Result<BucketMetadataAuthority> {
        self.revoke_pending_bucket_creation(bucket).await;
        #[cfg(test)]
        if self.object_lock_disk_read_errors.write().await.remove(bucket) {
            return Err(Error::other(format!("injected Object Lock metadata disk read failure: {bucket}")));
        }

        let namespace_lock = self.object_store().new_ns_lock(bucket, bucket).await?;
        let namespace_guard = namespace_lock
            .get_read_lock(crate::set_disk::get_lock_acquire_timeout())
            .await?;

        let bucket_info = match await_bucket_namespace_operation(
            Some(&namespace_guard),
            bucket,
            "legacy bucket metadata existence check",
            async {
                self.object_store()
                    .get_bucket_info_from_sets(bucket, &crate::storage_api_contracts::bucket::BucketOptions::default())
                    .await
            },
        )
        .await
        {
            Ok(info) => info,
            Err(Error::VolumeNotFound) => {
                let _publish_guard = self
                    .lock_metadata_publish(bucket, &namespace_guard, "missing legacy bucket metadata publish")
                    .await?;
                self.metadata_map.write().await.remove(bucket);
                self.fabricated_metadata.write().await.remove(bucket);
                self.missing_buckets.insert(bucket.to_string(), ()).await;
                return Ok(BucketMetadataAuthority::MissingBucket);
            }
            Err(err) => return Err(err),
        };

        let (mut metadata, persisted) = await_bucket_namespace_operation(
            Some(&namespace_guard),
            bucket,
            "legacy bucket metadata confirmation",
            load_bucket_metadata_parse_with_presence(self.object_store(), bucket, true),
        )
        .await?;
        if persisted && !metadata.bucket_incarnation_sidecar && !metadata.bucket_incarnation_id.is_nil() {
            return Err(Error::other(format!(
                "bucket incarnation sidecar is missing for new-format metadata: {bucket}"
            )));
        }
        let needs_migration = !persisted || !metadata.bucket_incarnation_sidecar;
        if !persisted {
            metadata = BucketMetadata::new(bucket);
            metadata.created = bucket_info.created.unwrap_or(OffsetDateTime::UNIX_EPOCH);
            // An interrupted migration may already have published this
            // bucket's incarnation; re-read it under the transaction lock so
            // the retry never replaces an identity other nodes fenced on. A
            // retired incarnation is residue of a deleted bucket and must not
            // come back, or heal would reclaim the bucket's new objects.
            if let Some(stored) = load_bucket_incarnation(self.object_store(), bucket).await?
                && !crate::bucket::retirement::is_retired(self.object_store(), bucket, stored).await?
            {
                metadata.bucket_incarnation_id = stored;
            }
        } else if metadata.bucket_incarnation_id.is_nil() {
            metadata.bucket_incarnation_id = Uuid::new_v4();
        }
        if needs_migration {
            #[cfg(test)]
            if self.legacy_migration_write_error.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(Error::other("injected legacy metadata migration write failure"));
            }
            #[cfg(test)]
            if self.legacy_migration_lock_probe.load(std::sync::atomic::Ordering::Relaxed) {
                let competing = self.object_store().new_ns_lock(bucket, bucket).await?;
                assert!(
                    competing.get_write_lock(Duration::from_millis(20)).await.is_err(),
                    "bucket delete/recreate must not cross the legacy metadata migration fence"
                );
            }
            save_bucket_incarnation(self.object_store(), bucket, metadata.bucket_incarnation_id).await?;
            metadata.bucket_incarnation_sidecar = true;
            if !persisted {
                await_bucket_namespace_operation(
                    Some(&namespace_guard),
                    bucket,
                    "legacy bucket metadata migration",
                    metadata.save_with_store(self.object_store()),
                )
                .await?;
            }
        }
        if namespace_guard.is_lock_lost() {
            return Err(Error::other(format!(
                "bucket namespace lock was lost before legacy metadata publish: {bucket}"
            )));
        }
        let metadata = Arc::new(metadata);
        let _publish_guard = self
            .lock_metadata_publish(bucket, &namespace_guard, "legacy bucket metadata publish")
            .await?;
        self.advance_override_publish_epoch(bucket);
        self.metadata_map
            .write()
            .await
            .insert(bucket.to_string(), Arc::clone(&metadata));
        self.fabricated_metadata.write().await.remove(bucket);
        self.missing_buckets.invalidate(bucket).await;
        sync_bucket_target_sys(bucket, &metadata).await;
        sync_bucket_overrides(bucket, &metadata);
        sync_application_configs(bucket, &metadata);
        Ok(BucketMetadataAuthority::Authoritative(metadata))
    }

    async fn read_authoritative_metadata_from_disk_under_transaction_lock(
        &self,
        bucket: &str,
    ) -> Result<BucketMetadataAuthority> {
        self.read_under_transaction_lock(bucket, UncommittedBucket::Reject).await
    }

    async fn read_under_transaction_lock(&self, bucket: &str, uncommitted: UncommittedBucket) -> Result<BucketMetadataAuthority> {
        let namespace_lock = self.object_store().new_ns_lock(bucket, bucket).await?;
        let namespace_guard = namespace_lock
            .get_read_lock(crate::set_disk::get_lock_acquire_timeout())
            .await?;
        self.read_under_namespace_lock(bucket, &namespace_guard, None, uncommitted)
            .await
    }

    async fn read_authoritative_metadata_from_disk_under_guard(
        &self,
        bucket: &str,
        guard: &rustfs_lock::NamespaceLockGuard,
        fence: Option<&BucketAuthorityFence>,
    ) -> Result<BucketMetadataAuthority> {
        self.read_under_namespace_lock(bucket, guard, fence, UncommittedBucket::Reject)
            .await
    }

    async fn read_under_namespace_lock(
        &self,
        bucket: &str,
        guard: &rustfs_lock::NamespaceLockGuard,
        fence: Option<&BucketAuthorityFence>,
        uncommitted: UncommittedBucket,
    ) -> Result<BucketMetadataAuthority> {
        #[cfg(test)]
        if self.object_lock_disk_read_errors.write().await.remove(bucket) {
            return Err(Error::other(format!("injected Object Lock metadata disk read failure: {bucket}")));
        }

        let store = self.object_store();
        let locking = !store.ctx.lock_manager().is_disabled();
        let can_use_local_authority_cache = locking && store.all_disks_local_and_online();
        if locking
            && !can_use_local_authority_cache
            && let Some(fence) = fence
        {
            return self
                .read_authoritative_metadata_from_disk_fenced(bucket, guard, store, fence)
                .await;
        }
        let gen_before = current_local_meta_mutation_gen();
        let cached_authority = can_use_local_authority_cache
            .then(|| {
                self.local_authority_cache
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(bucket)
                    .filter(|(cached_gen, _)| *cached_gen == gen_before)
                    .map(|(_, bm)| Arc::clone(bm))
            })
            .flatten();
        if let Some(cached) = cached_authority {
            await_bucket_namespace_operation(
                Some(guard),
                bucket,
                "bucket metadata authoritative snapshot",
                std::future::ready(Ok::<_, Error>(())),
            )
            .await?;
            if current_local_meta_mutation_gen() == gen_before && store.all_disks_local_and_online() {
                return Ok(BucketMetadataAuthority::Authoritative(cached));
            }
        }

        self.read_authoritative_metadata_from_disk_uncached(
            bucket,
            guard,
            store,
            can_use_local_authority_cache,
            gen_before,
            uncommitted,
        )
        .await
    }

    /// Distributed counterpart of `local_authority_cache`: reuse a read made
    /// under exactly the same [`BucketAuthorityFence`] for at most
    /// [`DISTRIBUTED_AUTHORITY_TTL`]. Every miss reads from disk as before,
    /// without single-flight: concurrent cold reads may hold different fences
    /// and must not queue behind each other.
    async fn read_authoritative_metadata_from_disk_fenced(
        &self,
        bucket: &str,
        guard: &rustfs_lock::NamespaceLockGuard,
        store: Arc<ECStore>,
        fence: &BucketAuthorityFence,
    ) -> Result<BucketMetadataAuthority> {
        if let Some(cached) = self.distributed_authority(bucket, fence) {
            await_bucket_namespace_operation(
                Some(guard),
                bucket,
                "bucket metadata authoritative snapshot",
                std::future::ready(Ok::<_, Error>(())),
            )
            .await?;
            if fence.is_live() {
                return Ok(BucketMetadataAuthority::Authoritative(cached));
            }
        }
        let read_started_at = Instant::now();
        let probe_epoch = self.distributed_authority_epoch();
        let authority = self
            .read_authoritative_metadata_from_disk_uncached(bucket, guard, store, false, 0, UncommittedBucket::Reject)
            .await?;
        if let BucketMetadataAuthority::Authoritative(metadata) = &authority
            && metadata.bucket_incarnation_sidecar
            && !metadata.bucket_incarnation_id.is_nil()
            && !guard.is_lock_lost()
            && fence.is_live()
        {
            self.remember_distributed_authority(bucket, fence, metadata, probe_epoch, read_started_at);
        } else {
            self.invalidate_distributed_authority(bucket);
        }
        Ok(authority)
    }

    fn distributed_authority_epoch(&self) -> u64 {
        self.distributed_authority_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .next_epoch
    }

    fn distributed_authority(&self, bucket: &str, fence: &BucketAuthorityFence) -> Option<Arc<BucketMetadata>> {
        if !fence.is_live() {
            return None;
        }
        let cache = self
            .distributed_authority_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = cache.buckets.get(bucket)?;
        let latest = entry
            .latest
            .as_ref()
            .filter(|latest| latest.read_started_at.elapsed() < DISTRIBUTED_AUTHORITY_TTL)?;
        let cohort_covered = |fences: &VecDeque<(rustfs_lock::CacheFenceProof, Instant)>,
                              current: &rustfs_lock::CacheFenceProof| {
            fences.iter().any(|(recorded, recorded_at)| {
                *recorded_at <= latest.read_started_at
                    && recorded_at.elapsed() < DISTRIBUTED_AUTHORITY_TTL
                    && cache_fence_proof_covers(recorded, current)
            }) && !fences.iter().any(|(newer, _)| cache_fence_proof_supersedes(newer, current))
        };
        (cohort_covered(&entry.lifecycle_fences, &fence.lifecycle)
            && cohort_covered(&entry.transaction_fences, &fence.transaction))
        .then(|| Arc::clone(&latest.metadata))
    }

    fn invalidate_distributed_authority(&self, bucket: &str) {
        let mut cache = self
            .distributed_authority_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        if cache.buckets.len() >= 256
            && cache
                .last_gc_at
                .is_none_or(|at| now.saturating_duration_since(at) >= DISTRIBUTED_AUTHORITY_TTL)
        {
            cache.buckets.retain(|_, existing| {
                existing.latest.is_some()
                    || existing
                        .invalidated_at
                        .is_some_and(|at| now.saturating_duration_since(at) < DISTRIBUTED_AUTHORITY_TTL)
            });
            cache.last_gc_at = Some(now);
        }
        cache.next_epoch = cache.next_epoch.saturating_add(1);
        let invalidated_epoch = cache.next_epoch;
        let entry = cache.buckets.entry(bucket.to_string()).or_default();
        entry.last_invalidated_epoch = invalidated_epoch;
        entry.invalidated_at = Some(now);
        entry.latest = None;
        entry.lifecycle_fences.clear();
        entry.transaction_fences.clear();
    }

    fn remember_distributed_authority(
        &self,
        bucket: &str,
        fence: &BucketAuthorityFence,
        metadata: &Arc<BucketMetadata>,
        probe_epoch: u64,
        read_started_at: Instant,
    ) {
        if read_started_at.elapsed() >= DISTRIBUTED_AUTHORITY_TTL {
            return;
        }
        let mut cache = self
            .distributed_authority_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = cache.buckets.entry(bucket.to_string()).or_default();
        if entry.last_invalidated_epoch > probe_epoch {
            return;
        }
        if entry
            .latest
            .as_ref()
            .is_some_and(|current| read_started_at < current.read_started_at)
        {
            return;
        }
        if entry
            .lifecycle_fences
            .iter()
            .any(|(newer, _)| cache_fence_proof_supersedes(newer, &fence.lifecycle))
            || entry
                .transaction_fences
                .iter()
                .any(|(newer, _)| cache_fence_proof_supersedes(newer, &fence.transaction))
        {
            return;
        }
        fn push_cohort(
            fences: &mut VecDeque<(rustfs_lock::CacheFenceProof, Instant)>,
            proof: &rustfs_lock::CacheFenceProof,
            read_started_at: Instant,
        ) {
            fences.retain(|(existing, at)| {
                existing != proof && !cache_fence_proof_supersedes(proof, existing) && at.elapsed() < DISTRIBUTED_AUTHORITY_TTL
            });
            if fences.len() == DISTRIBUTED_AUTHORITY_FENCES_PER_BUCKET {
                fences.pop_front();
            }
            fences.push_back((proof.clone(), read_started_at));
        }
        push_cohort(&mut entry.lifecycle_fences, &fence.lifecycle, read_started_at);
        push_cohort(&mut entry.transaction_fences, &fence.transaction, read_started_at);
        entry.invalidated_at = None;
        entry.latest = Some(LatestDistributedAuthority {
            metadata: Arc::clone(metadata),
            read_started_at,
        });
    }

    fn read_authoritative_metadata_from_disk_uncached<'a>(
        &'a self,
        bucket: &'a str,
        guard: &'a rustfs_lock::NamespaceLockGuard,
        store: Arc<ECStore>,
        can_use_local_authority_cache: bool,
        gen_before: u64,
        uncommitted: UncommittedBucket,
    ) -> BoxFuture<'a, Result<BucketMetadataAuthority>> {
        Box::pin(async move {
            let mut gen_before = gen_before;
            let _load_guard = if can_use_local_authority_cache {
                let load_lock = self.authority_load_lock(bucket);
                let acquired =
                    await_bucket_namespace_operation(Some(guard), bucket, "bucket metadata authoritative snapshot", async {
                        Ok(load_lock.lock_owned().await)
                    })
                    .boxed()
                    .await?;
                gen_before = current_local_meta_mutation_gen();
                let cached_after_lock = self
                    .local_authority_cache
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(bucket)
                    .filter(|(cached_gen, _)| *cached_gen == gen_before)
                    .map(|(_, bm)| Arc::clone(bm));
                if let Some(cached) = cached_after_lock {
                    await_bucket_namespace_operation(
                        Some(guard),
                        bucket,
                        "bucket metadata authoritative snapshot",
                        std::future::ready(Ok::<_, Error>(())),
                    )
                    .await?;
                    if current_local_meta_mutation_gen() == gen_before && store.all_disks_local_and_online() {
                        return Ok(BucketMetadataAuthority::Authoritative(cached));
                    }
                }
                Some(acquired)
            } else {
                None
            };

            #[cfg(test)]
            self.authority_disk_loads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

            let Some((mut metadata, persisted)) = Self::read_present_bucket_metadata_under_guard(&store, bucket, guard, false)
                .boxed()
                .await?
            else {
                return Ok(BucketMetadataAuthority::MissingBucket);
            };
            if persisted
                && (metadata.lock_enabled || metadata.bucket_kind()? == crate::storage_api_contracts::bucket::BucketKind::Vector)
                && !metadata.bucket_creation_committed
                && !metadata.bucket_retirement_committed
            {
                // Only omit a proven pending creation. A failed quorum read
                // above is still an error for every caller.
                return match uncommitted {
                    UncommittedBucket::Reject => Err(Error::ErasureWriteQuorum),
                    UncommittedBucket::OmitFromListing => Ok(BucketMetadataAuthority::MissingBucket),
                };
            }
            if persisted {
                metadata.parse_admission_configs();
                let metadata = Arc::new(metadata);
                if can_use_local_authority_cache
                    && metadata.bucket_incarnation_sidecar
                    && !metadata.bucket_incarnation_id.is_nil()
                    && current_local_meta_mutation_gen() == gen_before
                    && store.all_disks_local_and_online()
                {
                    self.local_authority_cache
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert(bucket.to_string(), (gen_before, Arc::clone(&metadata)));
                }
                Ok(BucketMetadataAuthority::Authoritative(metadata))
            } else {
                Ok(BucketMetadataAuthority::Fabricated)
            }
        })
    }

    async fn read_present_bucket_metadata_under_guard(
        store: &Arc<ECStore>,
        bucket: &str,
        guard: &rustfs_lock::NamespaceLockGuard,
        parse: bool,
    ) -> Result<Option<(BucketMetadata, bool)>> {
        let (bucket_presence, metadata) = tokio::join!(
            Box::pin(await_bucket_namespace_operation(
                Some(guard),
                bucket,
                "bucket metadata snapshot existence check",
                store.check_bucket_presence_at_read_quorum(bucket),
            )),
            Box::pin(await_bucket_namespace_operation(
                Some(guard),
                bucket,
                "bucket metadata authoritative snapshot",
                load_bucket_metadata_parse_with_presence(Arc::clone(store), bucket, parse),
            )),
        );
        match bucket_presence {
            Ok(()) => metadata.map(Some),
            Err(Error::VolumeNotFound) => Ok(None),
            Err(err) => Err(err),
        }
    }

    pub(crate) async fn get_authoritative_metadata(&self, bucket: &str) -> Result<Arc<BucketMetadata>> {
        match self.get_metadata_authority(bucket).await? {
            BucketMetadataAuthority::Authoritative(bm) => Ok(bm),
            BucketMetadataAuthority::Fabricated => match self.migrate_legacy_metadata(bucket).await? {
                BucketMetadataAuthority::Authoritative(bm) => Ok(bm),
                BucketMetadataAuthority::Fabricated => {
                    Err(Error::other(format!("bucket metadata is not authoritative: {bucket}")))
                }
                BucketMetadataAuthority::MissingBucket => Err(Error::ConfigNotFound),
            },
            BucketMetadataAuthority::MissingBucket => Err(Error::ConfigNotFound),
        }
    }

    pub async fn get_lifecycle_config(&self, bucket: &str) -> Result<(PersistedLifecycleConfiguration, OffsetDateTime)> {
        let (bm, _) = self.get_config(bucket).await?;

        match ConfigState::of(&bm.lifecycle_config_xml, &bm.lifecycle_config).require(bucket, BUCKET_LIFECYCLE_CONFIG)? {
            Some(config) if !config.rules.is_empty() => Ok((config.clone(), bm.lifecycle_config_updated_at)),
            _ => Err(Error::ConfigNotFound),
        }
    }

    /// Returns non-empty standard and hourly lifecycle configs in one bucket-metadata lookup.
    ///
    /// Absent or reserved bucket metadata returns `Ok((None, None))`; corrupt persisted standard
    /// lifecycle XML returns `Err`; hourly sidecar read failures degrade to `None`.
    pub async fn get_expiration_lifecycle_configs(
        &self,
        bucket: &str,
    ) -> Result<(
        Option<PersistedLifecycleConfiguration>,
        Option<Arc<rustfs_lifecycle::HourlyLifecycleConfiguration>>,
    )> {
        let bm = match self.get_config(bucket).await {
            Ok((bm, _)) => bm,
            Err(Error::ConfigNotFound) => return Ok((None, None)),
            Err(err) => return Err(err),
        };
        let standard = ConfigState::of(&bm.lifecycle_config_xml, &bm.lifecycle_config)
            .require(bucket, BUCKET_LIFECYCLE_CONFIG)?
            .filter(|config| !config.rules.is_empty())
            .cloned();
        let hourly = if bm.bucket_incarnation_sidecar && !bm.bucket_incarnation_id.is_nil() {
            self.get_hourly_lifecycle_config_for_metadata(bucket, &bm)
                .await
                .ok()
                .filter(|config| !config.rules.is_empty())
        } else {
            None
        };
        Ok((standard, hourly))
    }

    pub async fn get_notification_config(&self, bucket: &str) -> Result<Option<NotificationConfiguration>> {
        let bm = match self.get_config(bucket).await {
            Ok((bm, _)) => bm,
            Err(Error::ConfigNotFound) => return Ok(None),
            Err(err) => return Err(err),
        };

        // Unreadable must not read as "no notification configured": that
        // would silently drop the bucket's event rules.
        Ok(ConfigState::of(&bm.notification_config_xml, &bm.notification_config)
            .require(bucket, super::metadata::BUCKET_NOTIFICATION_CONFIG)?
            .cloned())
    }

    pub async fn get_sse_config(&self, bucket: &str) -> Result<(ServerSideEncryptionConfiguration, OffsetDateTime)> {
        let (bm, _) = self.get_config(bucket).await?;

        match ConfigState::of(&bm.encryption_config_xml, &bm.sse_config).require(bucket, super::metadata::BUCKET_SSECONFIG)? {
            Some(config) => Ok((config.clone(), bm.encryption_config_updated_at)),
            None => Err(Error::ConfigNotFound),
        }
    }

    pub async fn get_cors_config(&self, bucket: &str) -> Result<(CORSConfiguration, OffsetDateTime)> {
        let (bm, _) = self.get_config(bucket).await?;

        match ConfigState::of(&bm.cors_config_xml, &bm.cors_config).require(bucket, BUCKET_CORS_CONFIG)? {
            Some(config) => Ok((config.clone(), bm.cors_config_updated_at)),
            None => Err(Error::ConfigNotFound),
        }
    }

    pub async fn get_website_config(&self, bucket: &str) -> Result<(WebsiteConfiguration, OffsetDateTime)> {
        let (bm, _) = self.get_config(bucket).await?;

        match ConfigState::of(&bm.website_config_xml, &bm.website_config).require(bucket, BUCKET_WEBSITE_CONFIG)? {
            Some(config) => Ok((config.clone(), bm.website_config_updated_at)),
            None => Err(Error::ConfigNotFound),
        }
    }

    pub async fn get_logging_config(&self, bucket: &str) -> Result<(BucketLoggingStatus, OffsetDateTime)> {
        let (bm, _) = self.get_config(bucket).await?;

        match ConfigState::of(&bm.logging_config_xml, &bm.logging_config).require(bucket, BUCKET_LOGGING_CONFIG)? {
            Some(config) => Ok((config.clone(), bm.logging_config_updated_at)),
            None => Err(Error::ConfigNotFound),
        }
    }

    pub async fn get_accelerate_config(&self, bucket: &str) -> Result<(AccelerateConfiguration, OffsetDateTime)> {
        let (bm, _) = self.get_config(bucket).await?;

        match ConfigState::of(&bm.accelerate_config_xml, &bm.accelerate_config).require(bucket, BUCKET_ACCELERATE_CONFIG)? {
            Some(config) => Ok((config.clone(), bm.accelerate_config_updated_at)),
            None => Err(Error::ConfigNotFound),
        }
    }

    pub async fn get_request_payment_config(&self, bucket: &str) -> Result<(RequestPaymentConfiguration, OffsetDateTime)> {
        let (bm, _) = self.get_config(bucket).await?;

        match ConfigState::of(&bm.request_payment_config_xml, &bm.request_payment_config)
            .require(bucket, BUCKET_REQUEST_PAYMENT_CONFIG)?
        {
            Some(config) => Ok((config.clone(), bm.request_payment_config_updated_at)),
            None => Err(Error::ConfigNotFound),
        }
    }

    pub async fn created_at(&self, bucket: &str) -> Result<OffsetDateTime> {
        let bm = match self.get_config(bucket).await {
            Ok((bm, _)) => bm.created,
            Err(err) => {
                return Err(err);
            }
        };

        Ok(bm)
    }

    pub async fn get_quota_config(&self, bucket: &str) -> Result<(BucketQuota, OffsetDateTime)> {
        let (bm, _) = self.get_config(bucket).await?;

        if !bm.quota_config_json.is_empty() && bm.quota_config.is_none() {
            Err(Error::other("persisted bucket quota configuration is invalid"))
        } else if let Some(config) = &bm.quota_config {
            Ok((config.clone(), bm.quota_config_updated_at))
        } else {
            Err(Error::ConfigNotFound)
        }
    }

    /// Read configured quota limits for observability, in input order.
    ///
    /// An unavailable or unset limit is reported as zero. Cache misses use the
    /// regular metadata lookup, including its namespace and publication fences.
    /// Returns `None` after the observation's deadline. Already admitted reads
    /// finish their metadata publication before the result is discarded.
    pub async fn quota_limits_for_metrics<'a>(
        &self,
        mut buckets: impl ExactSizeIterator<Item = &'a str> + Send,
        deadline: Option<Instant>,
    ) -> Option<Vec<u64>> {
        const CACHE_BATCH_SIZE: usize = 256;
        const MAX_COLD_READS: usize = 4;

        let expired = || deadline.is_some_and(|deadline| Instant::now() >= deadline);
        if expired() {
            return None;
        }
        let mut limits = Vec::with_capacity(buckets.len());
        let mut missing = Vec::new();
        while buckets.len() != 0 {
            // Read only the quota field under the map lock. Release it between
            // batches and before acquiring any lazy-load or namespace locks.
            let cached = self.metadata_map.read().await;
            if expired() {
                return None;
            }
            for bucket in buckets.by_ref().take(CACHE_BATCH_SIZE) {
                let limit = match cached.get(bucket) {
                    Some(metadata) => metadata
                        .quota_config
                        .as_ref()
                        .and_then(BucketQuota::get_quota_limit)
                        .unwrap_or(0),
                    None => {
                        missing.push((limits.len(), bucket));
                        0
                    }
                };
                limits.push(limit);
            }
        }

        let mut missing = missing.into_iter();
        let mut reads = FuturesUnordered::new();
        loop {
            for (index, bucket) in missing.by_ref().take_while(|_| !expired()).take(MAX_COLD_READS - reads.len()) {
                reads.push(async move {
                    let limit = self
                        .get_quota_config(bucket)
                        .await
                        .ok()
                        .and_then(|(quota, _)| quota.get_quota_limit());
                    (index, limit.unwrap_or(0))
                });
            }
            let Some((index, limit)) = reads.next().await else {
                break;
            };
            limits[index] = limit;
        }
        (!expired()).then_some(limits)
    }

    async fn cached_quota_config_and_incarnation(&self, bucket: &str) -> Result<Option<CachedQuotaMetadataSnapshot>> {
        let metadata = {
            let metadata_map = self.metadata_map.read().await;
            metadata_map.get(bucket).cloned()
        };
        let Some(metadata) = metadata else {
            return Ok(None);
        };
        if !metadata.bucket_incarnation_sidecar || metadata.bucket_incarnation_id.is_nil() {
            return Ok(None);
        }
        if !metadata.quota_config_json.is_empty() && metadata.quota_config.is_none() {
            return Err(Error::other("persisted bucket quota configuration is invalid"));
        }
        Ok(Some(CachedQuotaMetadataSnapshot {
            quota: metadata.quota_config.clone(),
            bucket_incarnation: metadata.bucket_incarnation_id,
            quota_revision: metadata.quota_config_updated_at,
        }))
    }

    pub async fn get_replication_config(&self, bucket: &str) -> Result<(PersistedReplicationConfiguration, OffsetDateTime)> {
        let (bm, _) = self.get_config(bucket).await?;

        if !bm.replication_config_xml.is_empty() && bm.replication_config.is_none() {
            Err(Error::other("persisted bucket replication configuration is invalid"))
        } else if let Some(config) = &bm.replication_config {
            Ok((config.clone(), bm.replication_config_updated_at))
        } else {
            Err(Error::ConfigNotFound)
        }
    }

    pub async fn get_bucket_targets_config(&self, bucket: &str) -> Result<BucketTargets> {
        let (bm, _) = self.get_config(bucket).await?;

        if bm.bucket_targets_unreadable() {
            Err(Error::other("persisted bucket replication target configuration is invalid"))
        } else if let Some(config) = &bm.bucket_target_config {
            Ok(config.clone())
        } else {
            Err(Error::ConfigNotFound)
        }
    }

    /// See [`get_on_demand_migration_config`].
    pub async fn get_on_demand_migration_config(&self, bucket: &str) -> Result<Option<(Vec<u8>, OffsetDateTime)>> {
        let (bm, _) = self.get_config(bucket).await?;

        Ok(bm
            .on_demand_migration_config()
            .map(|(bytes, updated_at)| (bytes.to_vec(), updated_at)))
    }
}

/// Test-only fixture shared with sibling modules (e.g. the quota checker
/// tests): a 4-disk `ECStore` on an isolated instance context, so tests
/// exercising the metadata system never touch ambient process state.
#[cfg(any(test, feature = "test-util"))]
pub mod test_support {
    use super::*;
    use crate::disk::endpoint::Endpoint;
    use crate::layout::endpoints::{EndpointServerPools, Endpoints, PoolEndpoints};
    use crate::runtime::instance::InstanceContext;
    use crate::store::init_local_disks_with_instance_ctx;

    pub async fn isolated_store_over_temp_disks() -> (Vec<tempfile::TempDir>, Arc<ECStore>) {
        isolated_store_over_temp_disks_with_count(4).await
    }

    pub async fn isolated_store_over_temp_disks_with_count(disk_count: usize) -> (Vec<tempfile::TempDir>, Arc<ECStore>) {
        assert!(
            matches!(disk_count, 4 | 6 | 8 | 16),
            "isolated store fixture requires a registered logical set geometry"
        );
        let dirs: Vec<_> = (0..disk_count)
            .map(|_| tempfile::tempdir().expect("tempdir should be created"))
            .collect();
        let store = open_store_over_temp_disks(&dirs).await;
        (dirs, store)
    }

    /// Opens the fixture disks in a new store instance for persistence tests.
    pub async fn open_store_over_temp_disks(dirs: &[tempfile::TempDir]) -> Arc<ECStore> {
        let disk_count = dirs.len();
        let mut endpoints = Vec::with_capacity(disk_count);
        for (disk_idx, dir) in dirs.iter().enumerate() {
            let mut endpoint =
                Endpoint::try_from(dir.path().to_str().expect("tempdir path should be utf8")).expect("endpoint should parse");
            endpoint.set_pool_index(0);
            endpoint.set_set_index(0);
            endpoint.set_disk_index(disk_idx);
            endpoints.push(endpoint);
        }
        let endpoint_pools = EndpointServerPools(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: disk_count,
            endpoints: Endpoints::from(endpoints),
            cmd_line: "metadata-sys-cache-test".to_string(),
            platform: "test".to_string(),
        }]);
        let instance_ctx = Arc::new(InstanceContext::new());
        init_local_disks_with_instance_ctx(&instance_ctx, endpoint_pools.clone())
            .await
            .expect("local disks should initialize");
        ECStore::new_with_instance_ctx(
            "127.0.0.1:0".parse().expect("test address"),
            endpoint_pools,
            CancellationToken::new(),
            instance_ctx,
        )
        .await
        .expect("ECStore should initialize")
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    #[serial]
    async fn settings_snapshot_policy_is_pinned_to_the_original_store_bucket_and_revision() {
        let (_one, store) = isolated_store_over_temp_disks().await;
        let (_two, other) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "pinned-settings";
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        let before = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        assert!(before.policy_for_authorization(&store, bucket).unwrap().is_none());
        assert!(before.policy_for_authorization(&other, bucket).is_err());
        assert!(before.policy_for_authorization(&store, "other").is_err());
        store
            .update_bucket_metadata_config(bucket, BUCKET_POLICY_CONFIG, br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec())
            .await
            .unwrap();
        let valid = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        store
            .update_bucket_metadata_config(bucket, BUCKET_POLICY_CONFIG, b"bad".to_vec())
            .await
            .unwrap();
        let unreadable = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        assert!(before.policy_for_authorization(&store, bucket).unwrap().is_none());
        assert!(valid.policy_for_authorization(&store, bucket).unwrap().is_some());
        assert!(unreadable.policy_for_authorization(&store, bucket).is_err());
        assert!(unreadable.policy_for_authorization(&store, bucket).is_err());
    }

    #[tokio::test]
    #[serial]
    async fn bucket_policy_snapshot_rejects_changed_public_access_block() {
        let (_disks, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "conditional-bucket-policy";
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        let snapshot = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        assert!(!snapshot.blocks_public_policy().unwrap());
        store
            .update_bucket_metadata_config(
                bucket,
                crate::bucket::metadata::BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG,
                b"<PublicAccessBlockConfiguration><BlockPublicPolicy>true</BlockPublicPolicy></PublicAccessBlockConfiguration>"
                    .to_vec(),
            )
            .await
            .unwrap();
        let policy = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();
        assert!(matches!(snapshot.replace_policy(policy).await, Err(Error::PreconditionFailed)));
        let current = BucketSettingsSnapshot::read(store, bucket).await.unwrap();
        assert!(current.blocks_public_policy().unwrap());
        assert!(current.metadata().unwrap().policy_config_json.is_empty());
    }

    #[test]
    fn quota_receipt_keeps_legacy_quota_and_reservation_wire_values() {
        for quota in [
            BucketQuota::new(None),
            BucketQuota::new(Some(42)),
            BucketQuota::new_sharded(u64::MAX),
        ] {
            let marker = Uuid::new_v4();
            let bytes = serde_json::to_vec(&MarkedQuota {
                quota: &quota,
                rustfs_quota_commit: marker,
            })
            .unwrap();
            assert_eq!(serde_json::from_slice::<BucketQuota>(&bytes).unwrap(), quota);
            assert_eq!(serde_json::from_slice::<QuotaMarker>(&bytes).unwrap().rustfs_quota_commit, Some(marker));
            let legacy = serde_json::to_vec(&quota).unwrap();
            assert_eq!(serde_json::from_slice::<QuotaMarker>(&legacy).unwrap().rustfs_quota_commit, None);
        }
    }

    proptest::proptest! {
        #[test]
        fn arbitrary_quota_marker_cannot_become_another_commit(value in ".{0,96}") {
            let encoded = serde_json::json!({"rustfs_quota_commit": value});
            if let Ok(marker) = serde_json::from_value::<QuotaMarker>(encoded) {
                proptest::prop_assert_eq!(marker.rustfs_quota_commit, Uuid::try_parse(&value).ok());
            }
        }

        #[test]
        fn versioning_status_edit_preserves_non_status_xml(extension in "[A-Za-z0-9]{1,40}") {
            let xml = format!(
                r#"<v:VersioningConfiguration xmlns:v="versioning" xmlns:f="future"><f:Options><f:Status>{extension}</f:Status></f:Options><v:MfaDelete>Enabled</v:MfaDelete><v:Status>Enabled</v:Status></v:VersioningConfiguration>"#
            );
            let updated = replace_versioning_xml_status(xml.as_bytes(), "Suspended").unwrap();
            let expected = xml.replace("<v:Status>Enabled", "<v:Status>Suspended");
            proptest::prop_assert_eq!(updated.as_slice(), expected.as_bytes());

            let nested_only = xml.replace("<v:Status>Enabled</v:Status>", "");
            let updated = replace_versioning_xml_status(nested_only.as_bytes(), "Suspended").unwrap();
            proptest::prop_assert_eq!(updated.as_slice(), expected.as_bytes());
            let malformed = xml.replace("</v:Status>", "");
            proptest::prop_assert!(replace_versioning_xml_status(malformed.as_bytes(), "Suspended").is_none());
        }
    }

    #[test]
    fn versioning_status_edit_expands_an_empty_document() {
        let xml = br#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>"#;
        let updated = replace_versioning_xml_status(xml, "Enabled").unwrap();
        assert_eq!(
            updated,
            br#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>"#
        );
    }

    #[tokio::test]
    #[serial]
    async fn bucket_versioning_snapshot_preserves_extensions_and_fences_object_lock() {
        let (_disks, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "conditional-versioning";
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        let original = b"<VersioningConfiguration><ExcludeFolders>true</ExcludeFolders><ExcludedPrefixes><Prefix>tmp/</Prefix></ExcludedPrefixes><MfaDelete>Enabled</MfaDelete><Status>Enabled</Status></VersioningConfiguration>";
        store
            .update_bucket_metadata_config(bucket, BUCKET_VERSIONING_CONFIG, original.to_vec())
            .await
            .unwrap();

        let previous = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        let (_, xml) = previous.replace_versioning_status("Suspended").await.unwrap();
        assert_eq!(
            xml,
            std::str::from_utf8(original)
                .unwrap()
                .replace("<Status>Enabled", "<Status>Suspended")
        );
        assert!(matches!(
            previous.replace_versioning_status("Enabled").await,
            Err(Error::PreconditionFailed)
        ));

        let current = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        store
            .update_bucket_metadata_config(
                bucket,
                OBJECT_LOCK_CONFIG,
                b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>".to_vec(),
            )
            .await
            .unwrap();
        assert!(matches!(
            current.replace_versioning_status("Enabled").await,
            Err(Error::PreconditionFailed)
        ));
        let locked = BucketSettingsSnapshot::read(store, bucket).await.unwrap();
        assert!(matches!(locked.replace_versioning_status("Enabled").await, Err(Error::ConfigNotFound)));
        assert!(matches!(locked.replace_versioning_status("Suspended").await, Err(Error::ConfigNotFound)));
    }

    #[tokio::test]
    #[serial]
    async fn bucket_object_lock_retention_snapshot_rejects_changed_versioning() {
        use crate::bucket::metadata::{BUCKET_VERSIONING_CONFIG, OBJECT_LOCK_CONFIG};

        let (_disks, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "conditional-object-lock";
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        let original = b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>";
        store
            .update_bucket_metadata_config(bucket, OBJECT_LOCK_CONFIG, original.to_vec())
            .await
            .unwrap();
        let before = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
        store
            .update_bucket_metadata_config(bucket, BUCKET_VERSIONING_CONFIG, before.to_vec())
            .await
            .unwrap();
        let snapshot = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        let after = b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>";
        store
            .update_bucket_metadata_config(bucket, BUCKET_VERSIONING_CONFIG, after.to_vec())
            .await
            .unwrap();

        let config = super::super::utils::deserialize(original).unwrap();
        let stale_write = snapshot.replace_object_lock_retention(&config).await;
        assert!(matches!(stale_write, Err(Error::PreconditionFailed)), "{stale_write:?}");
        let current = BucketSettingsSnapshot::read(store, bucket).await.unwrap();
        assert_eq!(current.metadata().unwrap().object_lock_config_xml.as_slice(), original.as_slice());
        assert!(matches!(current.replace_object_lock_retention(&config).await, Err(Error::ConfigNotFound)));
    }

    #[tokio::test]
    #[serial]
    async fn write_mode_snapshots_fence_one_section_against_legacy_edits_and_concurrent_writers() {
        use crate::bucket::metadata::{BUCKET_DURABILITY_CONFIG, BUCKET_ETAG_CONFIG};
        let (_disks, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "conditional-write-modes";
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        let initial = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        let legacy = br#"{"mode":"strict","file_sync":true}"#;
        store
            .update_bucket_metadata_config(bucket, BUCKET_DURABILITY_CONFIG, legacy.to_vec())
            .await
            .unwrap();
        assert!(matches!(
            initial.replace_write_mode(BUCKET_DURABILITY_CONFIG, Vec::new(), None).await,
            Err(Error::PreconditionFailed)
        ));
        // A durability edit must not invalidate an unrelated ETag revision.
        let xxh3 = br#"{"algorithm":"xxh3"}"#;
        initial
            .replace_write_mode(BUCKET_ETAG_CONFIG, xxh3.to_vec(), None)
            .await
            .unwrap();
        let current = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        let metadata = current.metadata().unwrap();
        assert_eq!(metadata.durability_config_json.as_slice(), legacy);
        assert_eq!(metadata.etag_config_json.as_slice(), xxh3);
        let (first, second) = tokio::join!(
            current.replace_write_mode(BUCKET_ETAG_CONFIG, Vec::new(), None),
            current.replace_write_mode(BUCKET_ETAG_CONFIG, Vec::new(), None),
        );
        assert!(matches!(
            (first, second),
            (Ok(_), Err(Error::PreconditionFailed)) | (Err(Error::PreconditionFailed), Ok(_))
        ));
        assert!(matches!(
            current.replace_write_mode(BUCKET_VERSIONING_CONFIG, Vec::new(), None).await,
            Err(Error::PreconditionFailed)
        ));
        let latest = BucketSettingsSnapshot::read(store, bucket).await.unwrap();
        assert!(latest.metadata().unwrap().etag_config_json.is_empty());
        assert_eq!(latest.metadata().unwrap().durability_config_json.as_slice(), legacy);
    }

    #[tokio::test]
    #[serial]
    async fn notification_snapshot_rejects_a_competing_legacy_write() {
        let (_disks, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "conditional-notification";
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        let snapshot = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        let legacy = br#"<NotificationConfiguration><QueueConfiguration><Id>legacy</Id><Event>s3:ObjectCreated:Put</Event><Queue>arn:rustfs:sqs::target:webhook</Queue></QueueConfiguration></NotificationConfiguration>"#;
        store
            .update_bucket_metadata_config(bucket, BUCKET_NOTIFICATION_CONFIG, legacy.to_vec())
            .await
            .unwrap();
        let empty = b"<NotificationConfiguration/>".to_vec();
        assert!(matches!(
            snapshot.replace_notification(empty.clone()).await,
            Err(Error::PreconditionFailed)
        ));
        let current = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        assert_eq!(current.metadata().unwrap().notification_config_xml.as_slice(), legacy);
        current.replace_notification(empty.clone()).await.unwrap();
        let updated = BucketSettingsSnapshot::read(store, bucket).await.unwrap();
        assert_eq!(updated.metadata().unwrap().notification_config_xml, empty);
    }

    #[tokio::test]
    #[serial]
    async fn replication_target_snapshot_preserves_rules_and_fences_concurrent_writes_and_recreation() {
        let (_disks, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "conditional-replication-target";
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        let versioning = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
        store
            .update_bucket_metadata_config(bucket, BUCKET_VERSIONING_CONFIG, versioning.to_vec())
            .await
            .unwrap();
        let initial = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        let mut targets = BucketTargets {
            targets: vec![BucketTarget {
                arn: "arn:rustfs:replication::target:replica".to_owned(),
                endpoint: "https://destination.example".to_owned(),
                target_bucket: "replica".to_owned(),
                target_type: BucketTargetType::ReplicationService,
                ..Default::default()
            }],
        };
        let rules = std::str::from_utf8(NEW_WRITER_REPLICATION_XML)
            .unwrap()
            .replace("arn:aws:iam::111122223333:role/replication-role", "")
            .replace("arn:aws:s3:::replica-bucket", &targets.targets[0].arn)
            .into_bytes();
        let commit = initial
            .replace_replication_with_targets(
                rules.clone(),
                Some(targets.clone()),
                ReplicationRuleRequest {
                    id: Uuid::new_v4(),
                    caller_digest: [7; 32],
                },
                "example-rule".to_owned(),
                targets.targets[0].arn.clone(),
                None,
            )
            .await
            .unwrap();
        let observed = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        targets.targets[0].replication_sync = true;
        let revision = observed.replace_replication_targets(&targets, None).await.unwrap();
        assert!(matches!(
            observed.replace_replication_targets(&targets, None).await,
            Err(Error::PreconditionFailed)
        ));
        let changed = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        let row = changed.metadata().unwrap();
        assert_eq!(row.replication_config_xml, rules);
        assert_eq!(row.replication_config_updated_at, commit.revision);
        assert_eq!(changed.replication_rule_commit().unwrap(), Some(commit));
        assert_eq!(row.bucket_targets_config_json, serde_json::to_vec(&targets).unwrap());
        assert_eq!(row.bucket_targets_config_updated_at, revision);

        // An external S3 write does not change the target etag, but it does invalidate admission.
        store
            .update_bucket_metadata_config(
                bucket,
                crate::bucket::metadata::BUCKET_REPLICATION_CONFIG,
                NEW_WRITER_REPLICATION_XML.to_vec(),
            )
            .await
            .unwrap();
        assert!(matches!(
            changed.replace_replication_targets(&BucketTargets::default(), None).await,
            Err(Error::PreconditionFailed)
        ));
        let before_delete = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        assert_eq!(before_delete.metadata().unwrap().bucket_targets_config_updated_at, revision);
        store.delete_bucket(bucket, &DeleteBucketOptions::default()).await.unwrap();
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        store
            .update_bucket_metadata_config(bucket, BUCKET_VERSIONING_CONFIG, versioning.to_vec())
            .await
            .unwrap();
        assert!(matches!(
            before_delete.replace_replication_targets(&targets, None).await,
            Err(Error::PreconditionFailed | Error::BucketNotFound(_))
        ));
        let recreated = BucketSettingsSnapshot::read(store, bucket).await.unwrap();
        assert!(recreated.metadata().unwrap().bucket_targets_config_json.is_empty());
    }

    #[tokio::test]
    #[serial]
    async fn replication_snapshot_commits_rules_and_targets_together() {
        let (_disks, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "atomic-replication-config";
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        store
            .update_bucket_metadata_config(
                bucket,
                BUCKET_VERSIONING_CONFIG,
                b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec(),
            )
            .await
            .unwrap();
        let initial = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        let old_targets = serde_json::to_vec(&BucketTargets::default()).unwrap();
        store
            .update_bucket_metadata_config(bucket, BUCKET_TARGETS_FILE, old_targets.clone())
            .await
            .unwrap();
        let targets = BucketTargets {
            targets: vec![BucketTarget {
                arn: "arn:rustfs:replication::site:destination".to_owned(),
                endpoint: "https://storage.example".to_owned(),
                target_bucket: "replica-bucket".to_owned(),
                target_type: BucketTargetType::ReplicationService,
                ..Default::default()
            }],
        };
        let rules = std::str::from_utf8(NEW_WRITER_REPLICATION_XML)
            .unwrap()
            .replace("arn:aws:iam::111122223333:role/replication-role", "")
            .replace("arn:aws:s3:::replica-bucket", &targets.targets[0].arn)
            .into_bytes();
        let request = ReplicationRuleRequest {
            id: Uuid::new_v4(),
            caller_digest: [1; 32],
        };
        let rule_id = "example-rule".to_owned();
        let arn = targets.targets[0].arn.clone();
        assert!(matches!(
            initial
                .replace_replication_with_targets(
                    rules.clone(),
                    Some(targets.clone()),
                    request,
                    rule_id.clone(),
                    arn.clone(),
                    None
                )
                .await,
            Err(Error::PreconditionFailed)
        ));

        let before_lock = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        store
            .update_bucket_metadata_config(
                bucket,
                OBJECT_LOCK_CONFIG,
                b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>".to_vec(),
            )
            .await
            .unwrap();
        assert!(matches!(
            before_lock
                .replace_replication_with_targets(
                    rules.clone(),
                    Some(targets.clone()),
                    request,
                    rule_id.clone(),
                    arn.clone(),
                    None
                )
                .await,
            Err(Error::PreconditionFailed)
        ));
        let current = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        assert!(
            current
                .replace_replication_with_targets(
                    b"<invalid".to_vec(),
                    Some(targets.clone()),
                    request,
                    rule_id.clone(),
                    arn.clone(),
                    None,
                )
                .await
                .is_err()
        );
        let unchanged = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        let row = unchanged.metadata().unwrap();
        assert!(row.replication_config_xml.is_empty());
        assert_eq!(row.bucket_targets_config_json, old_targets);
        assert_eq!(unchanged.replication_rule_commit().unwrap(), None);
        assert_eq!(
            row.bucket_targets_config_updated_at,
            current.metadata().unwrap().bucket_targets_config_updated_at
        );

        let (left, right) = tokio::join!(
            current.replace_replication_with_targets(
                rules.clone(),
                Some(targets.clone()),
                request,
                rule_id.clone(),
                arn.clone(),
                None
            ),
            current.replace_replication_with_targets(
                rules.clone(),
                Some(targets.clone()),
                request,
                rule_id.clone(),
                arn.clone(),
                None
            ),
        );
        let commit = match (left, right) {
            (Ok(commit), Err(Error::PreconditionFailed)) | (Err(Error::PreconditionFailed), Ok(commit)) => commit,
            results => panic!("expected exactly one commit, got {results:?}"),
        };
        let committed = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        let row = committed.metadata().unwrap();
        assert_eq!(row.replication_config_xml, rules);
        assert_eq!(row.replication_config_updated_at, commit.revision);
        assert_eq!(row.bucket_targets_config_json, serde_json::to_vec(&targets).unwrap());
        let targets_revision = row.bucket_targets_config_updated_at;
        assert_eq!(committed.replication_rule_commit().unwrap().as_ref(), Some(&commit));
        assert!(matches!(
            committed
                .replace_replication_with_targets(rules.clone(), None, request, rule_id.clone(), arn.clone(), None)
                .await,
            Err(Error::PreconditionFailed)
        ));

        store
            .update_bucket_metadata_config(bucket, crate::bucket::metadata::BUCKET_REPLICATION_CONFIG, Vec::new())
            .await
            .unwrap();
        let after_s3_write = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        assert!(after_s3_write.metadata().unwrap().replication_config_xml.is_empty());
        assert_eq!(after_s3_write.replication_rule_commit().unwrap(), Some(commit));
        let next_request = ReplicationRuleRequest {
            id: Uuid::new_v4(),
            ..request
        };
        after_s3_write
            .replace_replication_with_targets(rules, None, next_request, rule_id, arn, None)
            .await
            .unwrap();
        let reused = BucketSettingsSnapshot::read(store, bucket).await.unwrap();
        assert_eq!(reused.metadata().unwrap().bucket_targets_config_updated_at, targets_revision);
    }

    #[test]
    fn replication_snapshot_receipt_preserves_legacy_target_metadata() {
        let mut metadata = BucketMetadata::new("source");
        metadata.bucket_targets_config_meta_json = br#"{"replicationId":"legacy","syncMode":"async"}"#.to_vec();
        let commit = ReplicationRuleCommit {
            request: ReplicationRuleRequest {
                id: Uuid::new_v4(),
                caller_digest: [1; 32],
            },
            rule_id: "saved-rule".to_owned(),
            target_arn: "arn:rustfs:replication::target:destination".to_owned(),
            revision: OffsetDateTime::UNIX_EPOCH,
        };
        set_replication_rule_commit(&mut metadata, &commit).expect("add receipt to legacy target metadata");

        let encoded = metadata.marshal_msg().expect("encode bucket metadata");
        let mut reopened = BucketMetadata::new("source");
        reopened.decode_from(&mut encoded.as_slice()).expect("reopen bucket metadata");
        let target_metadata =
            replication_targets_metadata(&reopened.bucket_targets_config_meta_json).expect("read legacy metadata and receipt");
        assert_eq!(target_metadata["replicationId"], "legacy");
        assert_eq!(target_metadata["syncMode"], "async");
        assert_eq!(
            serde_json::from_str::<ReplicationRuleCommit>(target_metadata[REPLICATION_RULE_COMMIT_KEY].as_str().unwrap())
                .unwrap(),
            commit
        );

        let invalid = b"{".to_vec();
        reopened.bucket_targets_config_meta_json.clone_from(&invalid);
        assert!(set_replication_rule_commit(&mut reopened, &commit).is_err());
        assert_eq!(reopened.bucket_targets_config_meta_json, invalid);
    }

    #[tokio::test]
    #[serial]
    async fn replication_snapshot_rejects_competing_writers_without_changing_targets() {
        let (_disks, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "conditional-replication";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create source bucket");
        let initial = BucketSettingsSnapshot::read(store.clone(), bucket)
            .await
            .expect("read empty rules");
        store
            .update_bucket_metadata_config(bucket, BUCKET_REPLICATION_CONFIG, NEW_WRITER_REPLICATION_XML.to_vec())
            .await
            .expect("set rules using the legacy storage path");
        let target_data = serde_json::to_vec(&BucketTargets {
            targets: vec![BucketTarget {
                arn: "arn:rustfs:replication::site:destination".to_owned(),
                endpoint: "https://storage.example".to_owned(),
                target_bucket: "destination".to_owned(),
                target_type: BucketTargetType::ReplicationService,
                ..Default::default()
            }],
        })
        .expect("serialize target");
        store
            .update_bucket_metadata_config(bucket, BUCKET_TARGETS_FILE, target_data.clone())
            .await
            .expect("set independent target");
        assert!(matches!(initial.replace_replication(Vec::new()).await, Err(Error::PreconditionFailed)));
        let current = BucketSettingsSnapshot::read(store.clone(), bucket)
            .await
            .expect("read saved rules");
        let (first, second) = tokio::join!(current.replace_replication(Vec::new()), current.replace_replication(Vec::new()));
        assert!(
            matches!(
                (&first, &second),
                (Ok(_), Err(Error::PreconditionFailed)) | (Err(Error::PreconditionFailed), Ok(_))
            ),
            "{first:?}, {second:?}"
        );
        let updated = BucketSettingsSnapshot::read(store, bucket)
            .await
            .expect("read committed removal");
        let metadata = updated.metadata().expect("source bucket exists");
        assert!(metadata.replication_config_xml.is_empty());
        assert_eq!(metadata.bucket_targets_config_json, target_data);
    }

    #[tokio::test]
    #[serial]
    async fn engine_revision_fence_rejects_rebinding_and_a_different_bucket() {
        let (_disks, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "kv-entry-conditional";
        let other = "kv-entry-other";
        let config = crate::bucket::metadata::BUCKET_ENGINE_CONFIG;
        let raw = br#"{"engine":"kv-cache","config_version":1,"config":{}}"#;
        for name in [bucket, other] {
            store.make_bucket(name, &MakeBucketOptions::default()).await.unwrap();
            store.update_bucket_metadata_config(name, config, raw.to_vec()).await.unwrap();
        }
        let observed = read_scoped_engine_snapshot(&store, bucket).await.unwrap().unwrap();
        assert!(
            BucketSettingsSnapshot::fence_engine_revision(&store, other, &observed)
                .await
                .is_err()
        );
        let fence = BucketSettingsSnapshot::fence_engine_revision(&store, bucket, &observed)
            .await
            .unwrap();
        assert!(fence.is_current(&store, bucket));
        let writer = store.update_bucket_metadata_config(bucket, config, Vec::new());
        tokio::pin!(writer);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut writer)
                .await
                .is_err()
        );
        drop(fence);
        tokio::time::timeout(std::time::Duration::from_secs(10), writer)
            .await
            .unwrap()
            .unwrap();
        store
            .update_bucket_metadata_config(bucket, config, raw.to_vec())
            .await
            .unwrap();
        assert!(matches!(
            BucketSettingsSnapshot::fence_engine_revision(&store, bucket, &observed).await,
            Err(Error::PreconditionFailed)
        ));
    }

    #[test]
    fn bucket_engine_listing_skips_missing_and_uncommitted_identities_only() {
        use BucketMetadataAuthority::{Authoritative, Fabricated, MissingBucket};

        let bucket = "engine-listing";
        let mut row = BucketMetadata::new(bucket);
        let select = |authority| BucketSettingsSnapshot::listing_metadata(bucket, authority);
        assert!(select(MissingBucket).unwrap().is_none());
        assert!(select(Fabricated).unwrap().is_none());
        assert!(select(Authoritative(Arc::new(row.clone()))).unwrap().is_none());
        row.bucket_incarnation_sidecar = true;
        assert!(select(Authoritative(Arc::new(row.clone()))).unwrap().is_some());
        row.mark_creation_uncommitted_for_test();
        assert!(select(Authoritative(Arc::new(row.clone()))).unwrap().is_none());
        assert!(matches!(
            BucketSettingsSnapshot::settings_metadata(bucket, Authoritative(Arc::new(row))),
            Err(Error::PreconditionFailed)
        ));
        assert!(matches!(
            select(Authoritative(Arc::new(BucketMetadata::new("other")))),
            Err(Error::PreconditionFailed)
        ));
    }

    #[tokio::test]
    #[serial]
    async fn bucket_engine_listing_omits_pending_object_lock_but_preserves_storage_errors() {
        let (_disks, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "pending-lock-engine";
        let read = || BucketSettingsSnapshot::read_for_engine_listing(store.clone(), bucket);
        assert!(read().await.unwrap().metadata().is_none());
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        let mut pending = get_in(&store.ctx, bucket).await.unwrap().as_ref().clone();
        pending.lock_enabled = true;
        set_new_bucket_metadata_intent_in(&store.ctx, pending).await.unwrap();
        assert!(matches!(
            BucketSettingsSnapshot::read(store.clone(), bucket).await,
            Err(Error::ErasureWriteQuorum)
        ));
        assert!(read().await.unwrap().metadata().is_none());
        inject_object_lock_disk_read_error_in(&store.ctx, bucket).await.unwrap();
        assert!(read().await.is_err());
    }

    #[tokio::test]
    #[serial]
    async fn bucket_tag_snapshot_rejects_malformed_and_duplicate_policy_tags() {
        let (_disks, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "policy-snapshot-tags";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        let mut snapshot = BucketSettingsSnapshot::read(store, bucket).await.expect("read settings");
        for xml in [
            "<Tagging><TagSet>",
            "<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag><Tag><Key>a</Key><Value>2</Value></Tag></TagSet></Tagging>",
        ] {
            let row = Arc::make_mut(snapshot.metadata.as_mut().expect("bucket exists"));
            row.tagging_config = None;
            row.tagging_config_xml = xml.as_bytes().to_vec();
            let error = snapshot
                .tags_for_engine_discovery()
                .expect_err("invalid tags must prevent authorization");
            assert!(crate::bucket::metadata::unreadable_config_refusal(&error).is_some());
        }
    }

    #[tokio::test]
    #[serial]
    async fn bucket_tag_snapshot_rejects_competing_writers_and_changed_identity() {
        let (_disks, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "conditional-bucket-tags";
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        let initial = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        let tagging = |value: &str| Tagging {
            tag_set: vec![Tag {
                key: Some("team".into()),
                value: Some(value.into()),
            }],
        };
        let (first, second) = tokio::join!(
            initial.replace_s3_tags(Some(tagging("one"))),
            initial.replace_s3_tags(Some(tagging("two")))
        );
        let (revision, winner) = match (first, second) {
            (Ok(revision), Err(Error::PreconditionFailed)) => (revision, "one"),
            (Err(Error::PreconditionFailed), Ok(revision)) => (revision, "two"),
            results => panic!("expected one commit and one conflict, got {results:?}"),
        };
        let saved = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        assert_eq!(saved.metadata().unwrap().tagging_config_updated_at, revision);
        assert_eq!(saved.s3_tags().unwrap().tag_set[0].value.as_deref(), Some(winner));
        assert_eq!(
            saved
                .tags_for_engine_discovery()
                .expect("policy tags from the saved revision")["team"],
            winner
        );
        assert!(
            initial
                .tags_for_engine_discovery()
                .expect("the previous revision had no tags")
                .is_empty()
        );

        // The S3 write path stamps a fresh revision even for an identical set.
        update_s3_tagging_config(bucket, Some(tagging(winner)), Some(saved.metadata().unwrap().bucket_incarnation_id))
            .await
            .unwrap();
        assert!(matches!(saved.replace_s3_tags(None).await, Err(Error::PreconditionFailed)));

        let before_binding = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        store
            .update_bucket_metadata_config(
                bucket,
                crate::bucket::metadata::BUCKET_ENGINE_CONFIG,
                br#"{"engine":"kv-cache","config_version":1,"config":{}}"#.to_vec(),
            )
            .await
            .unwrap();
        assert!(matches!(before_binding.replace_s3_tags(None).await, Err(Error::PreconditionFailed)));
        store
            .update_bucket_metadata_config(bucket, crate::bucket::metadata::BUCKET_ENGINE_CONFIG, Vec::new())
            .await
            .unwrap();

        let before_policy = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        store
            .update_bucket_metadata_config(bucket, BUCKET_POLICY_CONFIG, br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec())
            .await
            .unwrap();
        assert!(matches!(before_policy.replace_s3_tags(None).await, Err(Error::PreconditionFailed)));
        let before_delete = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        store.delete_bucket(bucket, &DeleteBucketOptions::default()).await.unwrap();
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        assert!(matches!(
            before_delete.replace_s3_tags(Some(tagging("stale"))).await,
            Err(Error::PreconditionFailed | Error::BucketNotFound(_))
        ));
        assert!(
            BucketSettingsSnapshot::read(store, bucket)
                .await
                .unwrap()
                .metadata()
                .unwrap()
                .tagging_config_xml
                .is_empty()
        );
    }

    #[tokio::test]
    #[serial]
    async fn bucket_summary_reads_legacy_volumes_without_migrating_metadata() {
        use crate::storage_api_contracts::bucket::BucketKind;

        let (dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let sys = store.ctx.bucket_metadata_sys().unwrap().read().await.clone();
        for (name, sidecar) in [("legacy-volume", None), ("legacy-sidecar", Some(Uuid::new_v4()))] {
            for dir in &dirs {
                std::fs::create_dir_all(dir.path().join(name)).unwrap();
            }
            if let Some(id) = sidecar {
                save_bucket_incarnation(store.clone(), name, id).await.unwrap();
            }

            let row = sys.read_bucket_summary(&store, name).await.unwrap().unwrap();
            assert_eq!(row.bucket_kind().unwrap(), BucketKind::General);
            assert!(row.incarnation().is_nil());
            assert!(row.created().is_none());
            assert!(!row.table_bucket_enabled());
            let (_, persisted) = load_bucket_metadata_parse_with_presence(store.clone(), name, true)
                .await
                .unwrap();
            assert!(!persisted);
            assert_eq!(load_bucket_incarnation(store.clone(), name).await.unwrap(), sidecar);
        }
        assert!(sys.read_bucket_summary(&store, "missing-volume").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn bucket_summary_follows_periodic_refresh_after_a_missed_peer_notification() {
        use crate::storage_api_contracts::bucket::BucketKind;

        let (dirs, store) = isolated_store_over_temp_disks().await;
        let writer = BucketMetadataSys::new(store.clone());
        let peer = Arc::new(RwLock::new(BucketMetadataSys::new(store.clone())));
        let bucket = "summary-peer-refresh";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).unwrap();
        }
        let mut metadata = BucketMetadata::new(bucket);
        writer.persist_new_and_set(metadata.clone()).await.unwrap();
        peer.read().await.reload_from_store(bucket).await.unwrap();
        let sys = peer.read().await.clone();
        let before = sys.read_bucket_summary(&store, bucket).await.unwrap().unwrap();
        assert_eq!(before.bucket_kind().unwrap(), BucketKind::General);

        metadata.table_bucket_config_json = b"{}".to_vec();
        writer.persist_new_and_set(metadata).await.unwrap();
        refresh_buckets_metadata_once(peer).await;
        let after = sys.read_bucket_summary(&store, bucket).await.unwrap().unwrap();
        assert_eq!(after.bucket_kind().unwrap(), BucketKind::Table);
        assert_eq!(before.incarnation(), after.incarnation());
    }

    #[tokio::test]
    #[serial]
    async fn summary_index_rejects_another_store_and_uncommitted_generations() {
        let (_one, store) = isolated_store_over_temp_disks().await;
        let (_two, other) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(store.clone());
        for name in ["visible", "off-page", "no-sidecar", "pending"] {
            let mut metadata = BucketMetadata::new(name);
            metadata.bucket_incarnation_sidecar = name != "no-sidecar";
            metadata.bucket_creation_commit_record_present = true;
            metadata.bucket_creation_committed = name != "pending";
            sys.set(name.into(), Arc::new(metadata)).await;
        }
        let names = ["visible", "missing", "pending", "no-sidecar"].map(str::to_owned);
        assert!(sys.cached_bucket_summaries(&other, &names).await.is_err());
        assert!(sys.summary_generation(&other).is_none());
        let before = sys.summary_generation(&store).expect("local instance");
        let page = sys.cached_bucket_summaries(&store, &names).await.unwrap();
        assert_eq!(page.len(), 1);
        assert!(page["visible"].policy().unwrap().is_none());
        assert!(!page["visible"].table_bucket_enabled());
        assert_eq!(
            page["visible"].bucket_kind().unwrap(),
            crate::storage_api_contracts::bucket::BucketKind::General
        );
        assert!(sys.read_bucket_summary(&other, "visible").await.is_err());
        sys.remove("visible").await;
        assert_ne!(sys.summary_generation(&store), Some(before));
        assert!(sys.cached_bucket_summaries(&store, &names).await.unwrap().is_empty());
    }

    #[test]
    fn legacy_discard_requires_absent_protections_in_admission_snapshots() {
        let mut metadata = BucketMetadata::new("legacy-discard");
        let id = Uuid::new_v4();
        metadata.bucket_incarnation_id = id;
        metadata.bucket_incarnation_sidecar = true;
        assert!(metadata_allows_legacy_discard(&metadata, id));
        assert!(!metadata_allows_legacy_discard(&metadata, Uuid::new_v4()));
        for raw in [
            "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
            "<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>",
            "<malformed",
        ] {
            metadata.versioning_config_xml = raw.as_bytes().to_vec();
            metadata.parse_admission_configs();
            assert!(metadata.versioning_config.is_none());
            assert!(!metadata_allows_legacy_discard(&metadata, id));
        }
        metadata.versioning_config_xml.clear();
        metadata.object_lock_config_xml = b"<malformed".to_vec();
        assert!(!metadata_allows_legacy_discard(&metadata, id));
    }

    #[tokio::test]
    async fn managed_bucket_config_mutation_rejects_expired_guards_before_save() {
        use crate::storage_api_contracts::bucket::{
            AccountNamespaceId, BucketHandle, BucketIncarnation, BucketKind, BucketPublicName, ManagedBucketConfigMutation,
            StorageBucketId,
        };
        use rustfs_lock::{LocalClient, LockRequest, LockType, NamespaceLock, ObjectKey};

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = BucketHandle::try_from_parts(
            BucketKind::Vector,
            AccountNamespaceId::empty(),
            "us-east-1".to_owned(),
            BucketPublicName::try_new("expired-config-guard".to_owned()).expect("public name"),
            StorageBucketId::try_new(format!("rustfs-v-{}", Uuid::new_v4().simple())).expect("storage ID"),
            BucketIncarnation::try_new(Uuid::new_v4()).expect("incarnation"),
        )
        .expect("identity");
        store
            .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("managed bucket");
        let bucket = identity.storage_bucket_id().as_str();
        let before = store.get_bucket_metadata_from_disk(bucket).await.expect("original metadata");
        let metadata_sys = store.ctx.bucket_metadata_sys().expect("metadata system").read().await.clone();
        tokio::time::pause();
        for expire_transaction in [false, true] {
            let short_ttl = Duration::from_millis(20);
            let long_ttl = Duration::from_secs(3600);
            let lock = NamespaceLock::new("managed-config-expiry-test".to_owned(), Arc::new(LocalClient::new()));
            let lifecycle_ttl = if expire_transaction { long_ttl } else { short_ttl };
            let transaction_ttl = if expire_transaction { short_ttl } else { long_ttl };
            let lifecycle_guard = lock
                .acquire_guard(
                    &LockRequest::new(ObjectKey::new(bucket, ""), LockType::Shared, "test-owner")
                        .with_ttl(lifecycle_ttl)
                        .with_refresh_interval(lifecycle_ttl),
                )
                .await
                .expect("lifecycle request")
                .expect("lifecycle guard");
            let transaction_guard = lock
                .acquire_guard(
                    &LockRequest::new(
                        ObjectKey::new(RUSTFS_META_BUCKET, bucket_metadata_transaction_lock_key(bucket)),
                        LockType::Exclusive,
                        "test-owner",
                    )
                    .with_ttl(transaction_ttl)
                    .with_refresh_interval(transaction_ttl),
                )
                .await
                .expect("transaction request")
                .expect("transaction guard");
            let guard = BucketMetadataMutationGuard {
                bucket: bucket.to_owned(),
                incarnation_id: identity.incarnation().as_uuid(),
                lifecycle_guard,
                transaction_guard,
            };
            tokio::time::advance(short_ttl + Duration::from_millis(1)).await;
            assert_eq!(guard.lifecycle_guard.is_lock_lost(), !expire_transaction);
            assert_eq!(guard.transaction_guard.is_lock_lost(), expire_transaction);
            let error = mutate_managed_bucket_config_under_guard(
                &metadata_sys,
                &guard,
                &identity,
                ManagedBucketConfigMutation::Tag {
                    tags: std::collections::BTreeMap::from([("expired".to_owned(), "write".to_owned())]),
                },
            )
            .await
            .expect_err("an expired guard must reject the save");
            assert!(error.to_string().contains("lock was lost"));
        }
        tokio::time::resume();
        let after = store.get_bucket_metadata_from_disk(bucket).await.expect("unchanged metadata");
        assert_eq!(after.tagging_config_xml, before.tagging_config_xml);
        assert_eq!(after.tagging_config_updated_at, before.tagging_config_updated_at);
        assert_eq!(after.bucket_identity_config_json, before.bucket_identity_config_json);
    }

    use super::test_support::isolated_store_over_temp_disks;
    use super::*;
    use crate::bucket::bucket_target_sys::BucketTargetError;
    use crate::bucket::metadata::{
        BUCKET_ACCELERATE_CONFIG, BUCKET_CORS_CONFIG, BUCKET_LIFECYCLE_CONFIG, BUCKET_LOGGING_CONFIG, BUCKET_NOTIFICATION_CONFIG,
        BUCKET_POLICY_CONFIG, BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG, BUCKET_REPLICATION_CONFIG, BUCKET_REQUEST_PAYMENT_CONFIG,
        BUCKET_SSECONFIG, BUCKET_TAGGING_CONFIG, BUCKET_VERSIONING_CONFIG, BUCKET_WEBSITE_CONFIG, OBJECT_LOCK_CONFIG,
    };
    use crate::bucket::target::{BucketTarget, BucketTargetType, Credentials};
    use crate::config::com::read_config;
    use crate::disk::{DiskAPI as _, RUSTFS_META_TMP_BUCKET};
    use crate::storage_api_contracts::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};
    use byteorder::{ByteOrder as _, LittleEndian};
    use serial_test::serial;
    use tokio::time::timeout;

    const NEW_WRITER_REPLICATION_XML: &[u8] = br#"<ReplicationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Role>arn:aws:iam::111122223333:role/replication-role</Role><Rule><ID>rollback</ID><Priority>1</Priority><Filter><Prefix>documents/</Prefix></Filter><Status>Enabled</Status><Destination><Bucket>arn:aws:s3:::replica-bucket</Bucket></Destination><DeleteMarkerReplication><Status>Disabled</Status></DeleteMarkerReplication></Rule></ReplicationConfiguration>"#;

    const NEW_WRITER_CONFIGS: [(&str, &[u8]); 14] = [
        (BUCKET_POLICY_CONFIG, br#"{"Version":"2012-10-17","Statement":[]}"#),
        (BUCKET_NOTIFICATION_CONFIG, br#"<NotificationConfiguration/>"#),
        (
            BUCKET_LIFECYCLE_CONFIG,
            br#"<LifecycleConfiguration><Rule><ID>expire</ID><Status>Enabled</Status><Filter><Prefix>logs/</Prefix></Filter><Expiration><Days>30</Days></Expiration></Rule></LifecycleConfiguration>"#,
        ),
        (
            OBJECT_LOCK_CONFIG,
            br#"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Days>7</Days></DefaultRetention></Rule></ObjectLockConfiguration>"#,
        ),
        (
            BUCKET_VERSIONING_CONFIG,
            br#"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"#,
        ),
        (
            BUCKET_SSECONFIG,
            br#"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>"#,
        ),
        (
            BUCKET_TAGGING_CONFIG,
            r#"<Tagging><TagSet><Tag><Key>environment</Key><Value>测试-rust</Value></Tag></TagSet></Tagging>"#.as_bytes(),
        ),
        (BUCKET_REPLICATION_CONFIG, NEW_WRITER_REPLICATION_XML),
        (
            BUCKET_CORS_CONFIG,
            br#"<CORSConfiguration><CORSRule><AllowedMethod>GET</AllowedMethod><AllowedOrigin>https://example.test</AllowedOrigin></CORSRule></CORSConfiguration>"#,
        ),
        (BUCKET_LOGGING_CONFIG, br#"<BucketLoggingStatus/>"#),
        (
            BUCKET_WEBSITE_CONFIG,
            br#"<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument></WebsiteConfiguration>"#,
        ),
        (
            BUCKET_ACCELERATE_CONFIG,
            br#"<AccelerateConfiguration><Status>Enabled</Status></AccelerateConfiguration>"#,
        ),
        (
            BUCKET_REQUEST_PAYMENT_CONFIG,
            br#"<RequestPaymentConfiguration><Payer>Requester</Payer></RequestPaymentConfiguration>"#,
        ),
        (
            BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG,
            br#"<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>true</IgnorePublicAcls><BlockPublicPolicy>true</BlockPublicPolicy><RestrictPublicBuckets>false</RestrictPublicBuckets></PublicAccessBlockConfiguration>"#,
        ),
    ];

    #[tokio::test]
    #[serial(storage_class_env)]
    async fn persistence_entry_failures_revoke_pending_creation_before_cache_publish() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let sys = bucket_metadata_sys_of(&store.ctx).expect("instance metadata system");
        let sys = sys.read().await.clone();
        let options = MakeBucketOptions {
            lock_enabled: true,
            ..Default::default()
        };
        for entry in ["save", "persist", "persist-new", "commit"] {
            let bucket = format!("revoke-{entry}-{}", Uuid::new_v4());
            store.fail_next_bucket_creation_after_intent_for_test(&bucket);
            store
                .make_bucket(&bucket, &options)
                .await
                .expect_err("stop the real producer before physical publication");
            sys.pending_bucket_creation(&bucket)
                .await
                .expect("the producer must leave a real live creation permission");
            let (intent, persisted) = get_config_from_disk_with_presence_in(&store.ctx, &bucket)
                .await
                .expect("read the original producer intent");
            assert!(persisted, "{entry}: the complete original intent must be persisted");
            let original_intent = intent.marshal_msg().expect("encode the original intent");

            // Keep the creation fence order used by the real producer.
            let lifecycle_guard = store
                .acquire_bucket_lifecycle_write_lock(&bucket)
                .await
                .expect("hold the bucket lifecycle fence");
            let transaction_guard = acquire_bucket_metadata_transaction_lock_in(&store.ctx, &bucket)
                .await
                .expect("hold the metadata transaction fence");
            let namespace_lock = store
                .new_ns_lock(&bucket, &bucket)
                .await
                .expect("create the exact bucket namespace lock");
            let namespace_guard = namespace_lock
                .get_write_lock(crate::set_disk::get_lock_acquire_timeout())
                .await
                .expect("hold the exact bucket namespace fence");

            // A file at each native staging root causes actual IO to fail before
            // metadata can reach the cache-publishing set call. Preserve the
            // original staging directories so no fixture data is discarded.
            for dir in &dirs {
                let staging = dir.path().join(RUSTFS_META_TMP_BUCKET);
                let saved = dir.path().join(".rustfs.sys/revocation-saved-tmp");
                std::fs::rename(&staging, &saved).expect("preserve the native staging directory");
                std::fs::write(&staging, b"block metadata staging with a non-directory")
                    .expect("install an actual non-directory IO obstruction");
            }
            let result = match entry {
                "save" => sys.save(intent).await,
                "persist" => sys.persist_and_set(intent).await,
                "persist-new" => sys.persist_new_and_set(intent).await,
                "commit" => sys.commit_bucket_metadata(intent).await,
                _ => unreachable!(),
            };
            for dir in &dirs {
                let staging = dir.path().join(RUSTFS_META_TMP_BUCKET);
                let saved = dir.path().join(".rustfs.sys/revocation-saved-tmp");
                std::fs::remove_file(&staging).expect("remove only the fixture's staging obstruction");
                std::fs::rename(&saved, &staging).expect("restore the complete original staging directory");
            }
            drop((namespace_guard, transaction_guard, lifecycle_guard));
            result.expect_err("native persistence must fail before its downstream cache set");
            assert!(
                sys.pending_bucket_creation(&bucket).await.is_none(),
                "{entry}: the entry revoker must retire live permission even when persistence fails"
            );
            let (after_failure, present) = get_config_from_disk_with_presence_in(&store.ctx, &bucket)
                .await
                .expect("read the intent after the failed persistence entry");
            assert!(present, "{entry}: a failed persistence entry must retain the original metadata");
            assert_eq!(
                after_failure
                    .marshal_msg()
                    .expect("encode the original intent after persistence failure"),
                original_intent,
                "{entry}: native IO failure must not change the original generation or complete intent"
            );
            let error = store
                .make_bucket(&bucket, &options)
                .await
                .expect_err("a failed ordinary persistence entry cannot preserve creation permission");
            assert!(error.to_string().contains("administrator recovery"), "{entry}: {error}");
            let (after_retry, _) = get_config_from_disk_with_presence_in(&store.ctx, &bucket)
                .await
                .expect("read the original intent after the rejected retry");
            assert_eq!(
                after_retry.marshal_msg().expect("encode the intent after the rejected retry"),
                original_intent,
                "{entry}: the rejected retry must preserve the complete original intent"
            );
            for disk in store.pools[0].disk_set[0].disks.read().await.iter() {
                assert!(
                    matches!(
                        disk.as_ref().expect("native disk").stat_volume(&bucket).await,
                        Err(crate::disk::error::DiskError::VolumeNotFound)
                    ),
                    "{entry}: failed persistence and the rejected retry must not publish a physical volume"
                );
            }
        }
    }

    #[tokio::test]
    #[serial(storage_class_env)]
    async fn metadata_reset_revokes_real_pending_creation_without_changing_persisted_intent() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("revoke-reset-{}", Uuid::new_v4());
        let options = MakeBucketOptions {
            lock_enabled: true,
            ..Default::default()
        };
        store.fail_next_bucket_creation_after_intent_for_test(&bucket);
        store
            .make_bucket(&bucket, &options)
            .await
            .expect_err("stop the real producer before physical publication");
        let sys = bucket_metadata_sys_of(&store.ctx).expect("instance metadata system");
        let mut sys = sys.read().await.clone();
        sys.pending_bucket_creation(&bucket)
            .await
            .expect("the real producer must leave live creation permission before reset");
        let (intent, persisted) = get_config_from_disk_with_presence_in(&store.ctx, &bucket)
            .await
            .expect("read the original intent before cache reset");
        assert!(persisted, "cache reset starts from a complete real persisted intent");
        let original_intent = intent.marshal_msg().expect("encode the original reset intent");
        sys._reset().await;
        assert!(
            sys.pending_bucket_creation(&bucket).await.is_none(),
            "reset must revoke the producer-issued permission shared with the instance metadata system"
        );
        let (after_reset, present) = get_config_from_disk_with_presence_in(&store.ctx, &bucket)
            .await
            .expect("read the original intent after cache reset");
        assert!(present, "cache reset must retain the persisted intent");
        assert_eq!(
            after_reset.marshal_msg().expect("encode the intent after cache reset"),
            original_intent,
            "cache reset must leave the original generation and complete persisted intent unchanged"
        );
        let error = store
            .make_bucket(&bucket, &options)
            .await
            .expect_err("reset cannot regrant the producer's old creation permission");
        assert!(error.to_string().contains("administrator recovery"), "{error}");
        let (after_retry, _) = get_config_from_disk_with_presence_in(&store.ctx, &bucket)
            .await
            .expect("read the intent after the reset-induced retry rejection");
        assert_eq!(
            after_retry
                .marshal_msg()
                .expect("encode the intent after the rejected reset retry"),
            original_intent,
            "the reset-induced rejection must preserve the original complete intent"
        );
        for disk in store.pools[0].disk_set[0].disks.read().await.iter() {
            assert!(
                matches!(
                    disk.as_ref().expect("native disk").stat_volume(&bucket).await,
                    Err(crate::disk::error::DiskError::VolumeNotFound)
                ),
                "cache reset and the rejected retry must not publish a physical volume"
            );
        }
    }

    #[tokio::test]
    async fn g_d3_003_new_writer_replication_loads_without_fail_closed_state() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        let bucket = "rollback-new-replication";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("rollback fixture bucket should be created");
        }

        let writer = BucketMetadataSys::new(store.clone());
        let mut metadata = BucketMetadata::new(bucket);
        metadata
            .update_config(BUCKET_REPLICATION_CONFIG, NEW_WRITER_REPLICATION_XML.to_vec())
            .expect("new-writer replication XML should be accepted before persistence");
        writer
            .persist_new_and_set(metadata)
            .await
            .expect("new-writer replication metadata should persist");

        let old_reader = BucketMetadataSys::new(store);
        let (loaded, _) = old_reader
            .get_replication_config(bucket)
            .await
            .expect("old metadata_sys must not classify new-writer replication XML as invalid");
        assert_eq!(loaded.role, "arn:aws:iam::111122223333:role/replication-role");
        assert_eq!(loaded.rules.len(), 1);
        assert_eq!(loaded.rules[0].id.as_deref(), Some("rollback"));
    }

    #[tokio::test]
    async fn g_d3_004_new_writer_metadata_blob_keeps_legacy_header_and_configs() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        let bucket = "rollback-new-metadata";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("rollback fixture bucket should be created");
        }

        let writer = BucketMetadataSys::new(store.clone());
        let mut metadata = BucketMetadata::new(bucket);
        for (config_file, bytes) in NEW_WRITER_CONFIGS {
            metadata
                .update_config(config_file, bytes.to_vec())
                .unwrap_or_else(|err| panic!("new-writer {config_file} fixture must be valid: {err}"));
        }
        writer
            .persist_new_and_set(metadata)
            .await
            .expect("new-writer metadata should persist");

        let path = BucketMetadata::new(bucket).save_file_path();
        let blob = read_config(store.clone(), &path)
            .await
            .expect("persisted .metadata.bin should be readable");
        assert_eq!(
            LittleEndian::read_u16(&blob[0..2]),
            1,
            "bucket metadata format must stay rollback-readable"
        );
        assert_eq!(
            LittleEndian::read_u16(&blob[2..4]),
            1,
            "bucket metadata version must stay rollback-readable"
        );

        let loaded = load_bucket_metadata(store, bucket)
            .await
            .expect("old read_bucket_metadata path must load the new-writer blob");
        let loaded_configs: [(&str, &[u8]); 14] = [
            (BUCKET_POLICY_CONFIG, &loaded.policy_config_json),
            (BUCKET_NOTIFICATION_CONFIG, &loaded.notification_config_xml),
            (BUCKET_LIFECYCLE_CONFIG, &loaded.lifecycle_config_xml),
            (OBJECT_LOCK_CONFIG, &loaded.object_lock_config_xml),
            (BUCKET_VERSIONING_CONFIG, &loaded.versioning_config_xml),
            (BUCKET_SSECONFIG, &loaded.encryption_config_xml),
            (BUCKET_TAGGING_CONFIG, &loaded.tagging_config_xml),
            (BUCKET_REPLICATION_CONFIG, &loaded.replication_config_xml),
            (BUCKET_CORS_CONFIG, &loaded.cors_config_xml),
            (BUCKET_LOGGING_CONFIG, &loaded.logging_config_xml),
            (BUCKET_WEBSITE_CONFIG, &loaded.website_config_xml),
            (BUCKET_ACCELERATE_CONFIG, &loaded.accelerate_config_xml),
            (BUCKET_REQUEST_PAYMENT_CONFIG, &loaded.request_payment_config_xml),
            (BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG, &loaded.public_access_block_config_xml),
        ];
        for ((expected_name, expected), (loaded_name, actual)) in NEW_WRITER_CONFIGS.into_iter().zip(loaded_configs) {
            assert_eq!(loaded_name, expected_name);
            assert_eq!(actual, expected, "old read_bucket_metadata changed {expected_name} bytes");
        }
        assert!(loaded.policy_config.is_some());
        assert!(loaded.notification_config.is_some());
        assert!(loaded.lifecycle_config.is_some());
        assert!(loaded.object_lock_config.is_some());
        assert!(loaded.versioning_config.is_some());
        assert!(loaded.sse_config.is_some());
        assert!(loaded.tagging_config.is_some());
        assert!(loaded.replication_config.is_some());
        assert!(loaded.cors_config.is_some());
        assert!(loaded.logging_config.is_some());
        assert!(loaded.website_config.is_some());
        assert!(loaded.accelerate_config.is_some());
        assert!(loaded.request_payment_config.is_some());
        assert!(loaded.public_access_block_config.is_some());
    }

    #[tokio::test]
    async fn malformed_delete_configs_are_not_treated_as_absent() {
        let (_dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore);
        let bucket = "malformed-delete-config";
        let mut metadata = BucketMetadata::new(bucket);
        metadata.versioning_config_xml = b"<VersioningConfiguration>".to_vec();
        metadata.versioning_config = None;
        metadata.replication_config_xml = b"<ReplicationConfiguration>".to_vec();
        metadata.replication_config = None;
        metadata.object_lock_config_xml = b"<ObjectLockConfiguration>".to_vec();
        metadata.object_lock_config = None;
        sys.set(bucket.to_string(), Arc::new(metadata)).await;

        assert!(
            sys.get_versioning_config(bucket).await.is_err(),
            "malformed versioning metadata must block destructive requests"
        );
        assert!(
            sys.has_authoritative_never_versioned_state(bucket).await.is_err(),
            "malformed versioning metadata must not enable listing shortcuts"
        );
        assert!(
            sys.get_replication_config(bucket).await.is_err(),
            "malformed replication metadata must not be reported as ConfigNotFound"
        );
        assert!(
            sys.get_object_lock_config_state(bucket).await.is_err(),
            "malformed Object Lock metadata must not be reported as absent"
        );
    }

    /// The `parse_all_configs` audit (rustfs/backlog#2282): every accessor
    /// whose configuration grants something — plaintext storage, anonymous
    /// access, capacity, replication targets — reports a corrupt payload as
    /// invalid rather than as absent, because "absent" is what grants it.
    #[tokio::test]
    async fn malformed_permissive_configs_are_not_reported_as_absent() {
        let (_dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore);
        let bucket = "malformed-permissive-config";
        let mut metadata = BucketMetadata::new(bucket);
        metadata.encryption_config_xml = b"<ServerSideEncryptionConfiguration".to_vec();
        metadata.public_access_block_config_xml = b"<PublicAccessBlockConfiguration".to_vec();
        metadata.quota_config_json = b"{not-json".to_vec();
        metadata.bucket_targets_config_json = b"{not-json".to_vec();
        metadata
            .parse_all_configs()
            .expect("a corrupt sub-config must not fail the load");
        sys.set(bucket.to_string(), Arc::new(metadata)).await;

        for (config, result) in [
            ("encryption", sys.get_sse_config(bucket).await.err()),
            ("public access block", sys.get_public_access_block_config(bucket).await.err()),
            ("quota", sys.get_quota_config(bucket).await.err()),
            ("bucket targets", sys.get_bucket_targets_config(bucket).await.err()),
        ] {
            let err = result.unwrap_or_else(|| panic!("malformed {config} metadata must not read as a value"));
            assert_ne!(err, Error::ConfigNotFound, "malformed {config} metadata must not be reported as absent");
        }
    }

    #[tokio::test]
    async fn config_states_distinguish_authoritative_absence_from_fabricated_metadata() {
        use std::sync::atomic::Ordering;

        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore);

        sys.set("authoritative-empty".to_string(), Arc::new(BucketMetadata::new("authoritative-empty")))
            .await;
        assert!(matches!(
            sys.get_object_lock_config_state("authoritative-empty").await.unwrap(),
            ObjectLockConfigState::ConfirmedAbsent
        ));
        assert!(
            sys.has_authoritative_never_versioned_state("authoritative-empty")
                .await
                .unwrap(),
            "authoritative config absence should identify a never-versioned bucket"
        );
        assert!(matches!(sys.get_bucket_policy("authoritative-empty").await, Err(Error::ConfigNotFound)));

        let mut versioned = BucketMetadata::new("authoritative-versioned");
        versioned.versioning_config_xml = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec();
        versioned.versioning_config = Some(VersioningConfiguration {
            status: Some("Enabled".to_owned()),
            ..Default::default()
        });
        sys.set("authoritative-versioned".to_string(), Arc::new(versioned)).await;
        assert!(
            !sys.has_authoritative_never_versioned_state("authoritative-versioned")
                .await
                .unwrap(),
            "versioned buckets must retain delete-marker visibility probes"
        );

        let mut ambiguous = BucketMetadata::new("authoritative-ambiguous-versioning");
        ambiguous.versioning_config = Some(VersioningConfiguration::default());
        sys.set("authoritative-ambiguous-versioning".to_string(), Arc::new(ambiguous))
            .await;
        assert!(
            !sys.has_authoritative_never_versioned_state("authoritative-ambiguous-versioning")
                .await
                .unwrap(),
            "ambiguous versioning metadata must retain delete-marker visibility probes"
        );

        sys.fabricated_metadata
            .write()
            .await
            .insert("fabricated-versioning".to_string());
        assert!(
            !sys.has_authoritative_never_versioned_state("fabricated-versioning")
                .await
                .unwrap(),
            "fabricated metadata must retain delete-marker visibility probes"
        );

        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join("policy-only-legacy")).unwrap();
        }
        assert!(matches!(sys.get_bucket_policy("policy-only-legacy").await, Err(Error::ConfigNotFound)));
        assert!(matches!(
            sys.get_bucket_policy_raw("policy-only-legacy").await,
            Err(Error::ConfigNotFound)
        ));

        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join("raw-policy-only-legacy")).unwrap();
        }
        assert!(!matches!(
            sys.get_bucket_policy_raw("raw-policy-only-legacy").await,
            Err(Error::ConfigNotFound)
        ));

        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join("fabricated")).unwrap();
        }
        let loads_before = sys.lazy_disk_loads.load(Ordering::Relaxed);
        sys.legacy_migration_lock_probe.store(true, Ordering::Relaxed);
        assert!(matches!(
            sys.get_object_lock_config_state("fabricated").await.unwrap(),
            ObjectLockConfigState::ConfirmedAbsent
        ));
        sys.legacy_migration_lock_probe.store(false, Ordering::Relaxed);
        assert!(matches!(sys.get_bucket_policy("fabricated").await, Err(Error::ConfigNotFound)));
        assert!(matches!(sys.get_bucket_policy_raw("fabricated").await, Err(Error::ConfigNotFound)));
        assert!(matches!(
            sys.get_object_lock_config_state("fabricated").await.unwrap(),
            ObjectLockConfigState::ConfirmedAbsent
        ));
        assert_eq!(
            sys.lazy_disk_loads.load(Ordering::Relaxed),
            loads_before + 1,
            "legacy metadata migration must not repeat the initial erasure read"
        );
        assert!(
            !sys.get("fabricated").await.unwrap().bucket_incarnation_id.is_nil(),
            "legacy metadata absence migration must persist a bucket incarnation"
        );

        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join("migration-write-failure")).unwrap();
        }
        sys.legacy_migration_write_error.store(true, Ordering::Relaxed);
        assert!(!matches!(
            sys.get_bucket_policy_raw("migration-write-failure").await,
            Err(Error::ConfigNotFound)
        ));
        assert!(!matches!(
            sys.get_bucket_policy("migration-write-failure").await,
            Err(Error::ConfigNotFound)
        ));
        assert!(sys.find_object_lock_config_state("migration-write-failure").await.is_err());
        assert!(sys.get("migration-write-failure").await.is_err());
        sys.legacy_migration_write_error.store(false, Ordering::Relaxed);

        let loads_before = sys.lazy_disk_loads.load(Ordering::Relaxed);
        assert!(sys.find_object_lock_config_state("missing-bucket").await.unwrap().is_none());
        assert!(matches!(
            sys.get_object_lock_config_state("missing-bucket").await,
            Err(Error::ConfigNotFound)
        ));
        assert_eq!(sys.lazy_disk_loads.load(Ordering::Relaxed), loads_before + 1);
        assert!(matches!(sys.get_bucket_policy("missing-bucket").await, Err(Error::ConfigNotFound)));
        assert!(matches!(sys.get_bucket_policy_raw("missing-bucket").await, Err(Error::ConfigNotFound)));

        let policy_json = br#"{
            "Version":"2012-10-17",
            "Statement":[{
                "Effect":"Allow",
                "Principal":{"AWS":"*"},
                "Action":["s3:GetObject"],
                "Resource":["arn:aws:s3:::configured-policy/*"]
            }]
        }"#;
        let mut configured_policy = BucketMetadata::new("configured-policy");
        configured_policy.policy_config_json = policy_json.to_vec();
        sys.set("configured-policy".to_string(), Arc::new(configured_policy)).await;
        sys.get_bucket_policy("configured-policy")
            .await
            .expect("configured bucket policy JSON should parse");

        let mut legacy = BucketMetadata::new("legacy-lock-enabled");
        legacy.lock_enabled = true;
        sys.set("legacy-lock-enabled".to_string(), Arc::new(legacy)).await;
        let ObjectLockConfigState::Configured { config, .. } =
            sys.get_object_lock_config_state("legacy-lock-enabled").await.unwrap()
        else {
            panic!("legacy lock-enabled metadata must remain configured");
        };
        assert_eq!(config.object_lock_enabled.as_deref(), Some("Enabled"));
        assert!(config.rule.is_none());
    }

    #[test]
    fn authoritative_object_lock_state_rejects_invalid_retention_periods() {
        use rustfs_gateway_types::persistence::{
            PersistedDefaultRetention as DefaultRetention, PersistedObjectLockRule as ObjectLockRule,
        };

        for (days, years) in [(Some(0), None), (Some(-1), None), (Some(1), Some(1)), (None, None)] {
            let mut metadata = BucketMetadata::new("invalid-object-lock");
            metadata.object_lock_config = Some(ObjectLockConfiguration {
                object_lock_enabled: Some("Enabled".to_owned()),
                rule: Some(ObjectLockRule {
                    default_retention: Some(DefaultRetention {
                        days,
                        mode: Some("COMPLIANCE".to_owned()),
                        years,
                    }),
                }),
            });

            assert!(
                object_lock_config_state_from_authoritative_metadata(&metadata).is_err(),
                "invalid retention days={days:?} years={years:?} must fail closed"
            );
        }
    }

    #[test]
    fn authoritative_object_lock_state_rejects_invalid_enabled_mode_and_rule() {
        use rustfs_gateway_types::persistence::{
            PersistedDefaultRetention as DefaultRetention, PersistedObjectLockRule as ObjectLockRule,
        };

        for enabled in [None, Some("Disabled".to_string())] {
            let mut metadata = BucketMetadata::new("invalid-object-lock-enabled");
            metadata.lock_enabled = true;
            metadata.object_lock_config = Some(ObjectLockConfiguration {
                object_lock_enabled: enabled,
                rule: None,
            });
            assert!(object_lock_config_state_from_authoritative_metadata(&metadata).is_err());
        }

        let mut invalid_mode = BucketMetadata::new("invalid-object-lock-mode");
        invalid_mode.object_lock_config = Some(ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: Some(ObjectLockRule {
                default_retention: Some(DefaultRetention {
                    days: Some(1),
                    mode: Some("invalid".to_string()),
                    years: None,
                }),
            }),
        });
        assert!(object_lock_config_state_from_authoritative_metadata(&invalid_mode).is_err());

        let mut missing_retention = BucketMetadata::new("missing-object-lock-retention");
        missing_retention.object_lock_config = Some(ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: Some(ObjectLockRule { default_retention: None }),
        });
        assert!(object_lock_config_state_from_authoritative_metadata(&missing_retention).is_err());
    }

    #[test]
    fn object_lock_ever_enabled_marker_survives_config_removal() {
        let mut metadata = BucketMetadata::new("lock-config-removed");
        let config = ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: None,
        };
        metadata
            .update_config(
                crate::bucket::metadata::OBJECT_LOCK_CONFIG,
                crate::bucket::utils::serialize(&config).unwrap(),
            )
            .unwrap();
        metadata
            .update_config(crate::bucket::metadata::OBJECT_LOCK_CONFIG, Vec::new())
            .unwrap();

        let ObjectLockConfigState::Configured { config, .. } =
            object_lock_config_state_from_authoritative_metadata(&metadata).unwrap()
        else {
            panic!("an ever-enabled bucket must remain Object Lock configured");
        };
        assert_eq!(config.object_lock_enabled.as_deref(), Some("Enabled"));
    }

    #[tokio::test]
    async fn site_replication_empty_object_lock_update_preserves_ever_enabled_state_after_reload() {
        use crate::bucket::metadata::OBJECT_LOCK_CONFIG;
        use crate::bucket::object_lock::objectlock_sys::ensure_recursive_force_delete_allowed_for_state;

        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let bucket = "site-repl-lock-removal";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).unwrap();
        }

        let node = Arc::new(RwLock::new(BucketMetadataSys::new(ecstore.clone())));
        let config = ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: None,
        };
        update_with_sys(
            Arc::clone(&node),
            bucket,
            OBJECT_LOCK_CONFIG,
            crate::bucket::utils::serialize(&config).unwrap(),
        )
        .await
        .expect("initial Object Lock config should persist");

        // Site replication represents an incoming `object_lock_config: None`
        // as deletion of the config payload. That must not clear the durable
        // ever-enabled marker.
        delete_with_sys(Arc::clone(&node), bucket, OBJECT_LOCK_CONFIG)
            .await
            .expect("empty site-replication update should persist");

        let restarted = BucketMetadataSys::new(ecstore);
        restarted
            .reload_from_store(bucket)
            .await
            .expect("persisted metadata should reload after restart");
        let state = restarted
            .get_object_lock_config_state(bucket)
            .await
            .expect("ever-enabled state should remain authoritative");
        assert!(matches!(state, ObjectLockConfigState::Configured { .. }));
        assert!(
            ensure_recursive_force_delete_allowed_for_state(bucket, &state).is_err(),
            "force delete must remain forbidden after config removal and reload"
        );
    }

    #[tokio::test]
    async fn legacy_nil_bucket_incarnation_is_persisted_once_and_fail_closed_on_write_error() {
        use std::sync::atomic::Ordering;

        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore);

        for bucket in ["legacy-nil-incarnation", "legacy-nil-incarnation-write-failure"] {
            for dir in &dirs {
                std::fs::create_dir_all(dir.path().join(bucket)).unwrap();
            }
            let mut metadata = BucketMetadata::new(bucket);
            metadata.bucket_incarnation_id = Uuid::nil();
            sys.persist_and_set(metadata).await.unwrap();
        }

        sys.legacy_migration_lock_probe.store(true, Ordering::Relaxed);
        let migrated = sys
            .get_bucket_incarnation_id("legacy-nil-incarnation")
            .await
            .expect("legacy nil incarnation should migrate under the namespace fence");
        sys.legacy_migration_lock_probe.store(false, Ordering::Relaxed);
        assert!(!migrated.is_nil());
        let persisted = sys.get_config_from_disk("legacy-nil-incarnation").await.unwrap();
        assert_eq!(persisted.bucket_incarnation_id, migrated);
        assert!(persisted.bucket_incarnation_sidecar);
        assert_eq!(
            sys.get_bucket_incarnation_id("legacy-nil-incarnation").await.unwrap(),
            migrated,
            "the durable incarnation must remain stable after migration"
        );

        sys.legacy_migration_write_error.store(true, Ordering::Relaxed);
        assert!(
            sys.get_bucket_incarnation_id("legacy-nil-incarnation-write-failure")
                .await
                .is_err(),
            "a failed incarnation migration must fail closed"
        );
        sys.legacy_migration_write_error.store(false, Ordering::Relaxed);
        assert!(
            sys.get_config_from_disk("legacy-nil-incarnation-write-failure")
                .await
                .unwrap()
                .bucket_incarnation_id
                .is_nil(),
            "a failed migration must not fabricate authority in memory or on disk"
        );
    }

    #[tokio::test]
    async fn data_movement_bucket_configs_adopt_interrupted_initialization_once() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "movement-interrupted-bucket";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("create legacy bucket");
        }
        let stored = Uuid::new_v4();
        save_bucket_incarnation(store.clone(), bucket, stored)
            .await
            .expect("stage the sidecar from an interrupted legacy initialization");

        let (movement, repair) =
            tokio::join!(load_data_movement_bucket_configs(&store, bucket), store.admit_bucket_mutation(bucket),);
        assert_eq!(movement.expect("movement admission").bucket_incarnation_id, Some(stored));
        assert_eq!(repair.expect("concurrent repair admission"), stored);
        let (metadata, persisted) = load_bucket_metadata_parse_with_presence(store.clone(), bucket, true)
            .await
            .expect("read completed metadata");
        assert!(persisted, "both the metadata and sidecar must now be durable");
        assert_eq!(metadata.bucket_incarnation_id, stored);
    }

    #[tokio::test]
    async fn data_movement_bucket_configs_refuse_retired_or_corrupt_identity() {
        use crate::config::com::{read_config_preserve_empty, save_config};

        let (dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let retired_bucket = "movement-retired-bucket";
        let corrupt_bucket = "movement-empty-bucket-metadata";
        let malformed_bucket = "movement-unreadable-versioning";
        for dir in &dirs {
            for bucket in [retired_bucket, corrupt_bucket, malformed_bucket] {
                std::fs::create_dir_all(dir.path().join(bucket)).expect("create physical bucket");
            }
        }
        let retired_id = Uuid::new_v4();
        let mut legacy = BucketMetadata::new(retired_bucket);
        legacy.bucket_incarnation_id = Uuid::nil();
        legacy
            .save_with_store(store.clone())
            .await
            .expect("write legacy metadata with a nil identity");
        save_bucket_incarnation(store.clone(), retired_bucket, retired_id)
            .await
            .expect("write sidecar");
        super::super::retirement::commit_retirement(store.clone(), retired_bucket, retired_id, &ObjectOptions::default())
            .await
            .expect("persist retirement");
        let err = load_data_movement_bucket_configs(&store, retired_bucket)
            .await
            .expect_err("an existing sidecar cannot revive a retired identity");
        assert!(matches!(err, Error::BucketNotFound(ref bucket) if bucket == retired_bucket));
        assert!(
            matches!(store.admit_bucket_mutation(retired_bucket).await, Err(Error::BucketNotFound(ref bucket)) if bucket == retired_bucket),
            "a repair or Integrity migration cannot revive a retired identity"
        );
        assert_eq!(
            load_bucket_incarnation(store.clone(), retired_bucket)
                .await
                .expect("inspect sidecar"),
            Some(retired_id)
        );

        let corrupt_key = BucketMetadata::new(corrupt_bucket).save_file_path();
        save_config(store.clone(), &corrupt_key, Vec::new())
            .await
            .expect("write an existing empty metadata object");
        assert!(
            load_data_movement_bucket_configs(&store, corrupt_bucket).await.is_err(),
            "an empty metadata record does not prove the bucket is legacy"
        );
        assert!(
            store.admit_bucket_mutation(corrupt_bucket).await.is_err(),
            "a repair or Integrity migration requires a readable metadata record"
        );
        assert_eq!(
            load_bucket_incarnation(store.clone(), corrupt_bucket)
                .await
                .expect("inspect sidecar"),
            None
        );
        assert!(
            read_config_preserve_empty(store.clone(), &corrupt_key)
                .await
                .expect("original remains present")
                .is_empty()
        );

        let mut unreadable = BucketMetadata::new(malformed_bucket);
        unreadable.bucket_incarnation_id = Uuid::nil();
        unreadable.versioning_config_xml = b"<VersioningConfiguration".to_vec();
        unreadable
            .save_with_store(store.clone())
            .await
            .expect("preserve the original unreadable versioning configuration");
        assert!(
            load_data_movement_bucket_configs(&store, malformed_bucket).await.is_err(),
            "an unreadable versioning configuration blocks movement"
        );
        assert_eq!(
            load_bucket_incarnation(store.clone(), malformed_bucket)
                .await
                .expect("inspect sidecar"),
            None,
            "malformed configuration must not trigger legacy identity migration"
        );
        let old_metadata = read_config_preserve_empty(store.clone(), &unreadable.save_file_path())
            .await
            .expect("read original bucket metadata");
        assert!(
            store.bucket_incarnation_id_from_disk(malformed_bucket).await.is_err(),
            "a read-only check must not initialize legacy identity"
        );
        assert_eq!(
            load_bucket_incarnation(store.clone(), malformed_bucket)
                .await
                .expect("check read-only effect"),
            None
        );
        let incarnation = store
            .admit_bucket_mutation(malformed_bucket)
            .await
            .expect("identity admission does not require the pool movement configuration");
        assert_eq!(
            store
                .bucket_incarnation_id_from_disk(malformed_bucket)
                .await
                .expect("read durable identity"),
            incarnation
        );
        assert_eq!(
            read_config_preserve_empty(store.clone(), &unreadable.save_file_path())
                .await
                .expect("read preserved bucket metadata"),
            old_metadata
        );
        assert!(
            load_data_movement_bucket_configs(&store, malformed_bucket).await.is_err(),
            "publishing the identity cannot make the malformed configuration eligible for movement"
        );
    }

    #[tokio::test]
    async fn data_movement_bucket_configs_read_only_the_hourly_rules_of_the_admitted_generation() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "movement-hourly-generation";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("create legacy bucket");
        }
        let mut legacy = BucketMetadata::new(bucket);
        legacy.bucket_incarnation_id = Uuid::nil();
        legacy.save_with_store(store.clone()).await.expect("write legacy metadata");
        let incarnation = Uuid::new_v4();
        save_bucket_incarnation(store.clone(), bucket, incarnation)
            .await
            .expect("write existing sidecar");
        let invalid = b"not hourly JSON".to_vec();
        let prefix = format!("{}/{bucket}/{HOURLY_LIFECYCLE_CONFIG_PREFIX}", crate::disk::BUCKET_META_PREFIX);
        crate::config::com::save_config(store.clone(), &format!("{prefix}/{}.json", Uuid::new_v4()), invalid.clone())
            .await
            .expect("persist malformed hourly rules for a different generation");
        let configs = load_data_movement_bucket_configs(&store, bucket)
            .await
            .expect("admit current generation");
        assert_eq!(configs.bucket_incarnation_id, Some(incarnation));
        assert!(configs.lifecycle_config.is_none());

        crate::config::com::save_config(store.clone(), &format!("{prefix}/{incarnation}.json"), invalid)
            .await
            .expect("persist malformed rules for the current generation");
        let error = load_data_movement_bucket_configs(&store, bucket)
            .await
            .expect_err("an unreadable hourly policy on the admitted generation must block movement");
        assert!(error.to_string().contains("invalid stored hourly lifecycle"));
    }

    #[tokio::test]
    async fn scoped_dirty_usage_incarnation_probe_does_not_migrate_legacy_metadata() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        let sys = Arc::new(RwLock::new(BucketMetadataSys::new(store.clone())));
        let bucket = "scoped-ack-legacy";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("create legacy bucket");
        }
        let mut metadata = BucketMetadata::new(bucket);
        metadata.bucket_incarnation_id = Uuid::nil();
        sys.read()
            .await
            .persist_and_set(metadata)
            .await
            .expect("persist legacy metadata");
        assert!(
            acquire_config_write_guard_with_migration(sys.clone(), bucket, Some(Uuid::new_v4()), false)
                .await
                .is_err()
        );
        assert!(
            acquire_scanner_bucket_incarnation_read_fence_with_sys(sys.clone(), bucket, Uuid::new_v4(), store.id)
                .await
                .is_err(),
            "read-only scanner validation must not migrate an absent incarnation"
        );
        assert!(load_bucket_incarnation(store, bucket).await.expect("read sidecar").is_none());
        assert!(
            sys.read()
                .await
                .get_config_from_disk(bucket)
                .await
                .expect("read metadata")
                .bucket_incarnation_id
                .is_nil()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn scoped_dirty_usage_incarnation_rejects_deleted_and_recreated_bucket() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let sys = bucket_metadata_sys_of(&store.ctx).expect("metadata owner");
        let bucket = "scoped-ack-recreated";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let old = store.bucket_incarnation_id_from_disk(bucket).await.expect("old incarnation");
        let guard = acquire_config_write_guard_with_migration(sys.clone(), bucket, Some(old), false)
            .await
            .expect("trusted incarnation fence");
        assert_eq!(guard.checked_bucket_incarnation().expect("valid fences"), (bucket, old));
        drop(guard);
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("delete bucket");
        assert!(
            acquire_config_write_guard_with_migration(sys.clone(), bucket, Some(old), false)
                .await
                .is_err()
        );
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("recreate bucket");
        let new = store.bucket_incarnation_id_from_disk(bucket).await.expect("new incarnation");
        assert_ne!(old, new);
        assert!(
            acquire_config_write_guard_with_migration(sys.clone(), bucket, Some(old), false)
                .await
                .is_err()
        );
        assert!(
            acquire_config_write_guard_with_migration(sys, bucket, Some(new), false)
                .await
                .is_ok()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn scanner_incarnation_read_fence_shares_reads_and_blocks_mutations() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let sys = bucket_metadata_sys_of(&store.ctx).expect("metadata owner");
        let bucket = "scanner-read-fence";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("bucket incarnation");
        let guard = acquire_scanner_bucket_incarnation_read_fence_with_sys(sys.clone(), bucket, incarnation, store.id)
            .await
            .expect("read-only scanner fence");
        assert_eq!(guard.checked_bucket_incarnation().expect("valid read fences"), (bucket, incarnation));

        let transaction_lock = store
            .new_ns_lock(RUSTFS_META_BUCKET, &bucket_metadata_transaction_lock_key(bucket))
            .await
            .expect("metadata transaction namespace");
        assert!(
            transaction_lock.get_write_lock(Duration::from_millis(20)).await.is_err(),
            "scanner read authority must exclude metadata writers"
        );
        let lifecycle_lock = store
            .new_ns_lock(bucket, crate::storage_api_contracts::bucket::BUCKET_LIFECYCLE_LOCK_OBJECT)
            .await
            .expect("bucket lifecycle namespace");
        assert!(
            lifecycle_lock.get_write_lock(Duration::from_millis(20)).await.is_err(),
            "scanner read authority must exclude delete and recreation"
        );
        let another = timeout(
            Duration::from_secs(1),
            acquire_scanner_bucket_incarnation_read_fence_with_sys(sys.clone(), bucket, incarnation, store.id),
        )
        .await
        .expect("scanner readers must not serialize")
        .expect("second read-only scanner fence");
        let compatible = timeout(
            Duration::from_secs(1),
            acquire_bucket_metadata_transaction_read_lock_in(&store.ctx, bucket),
        )
        .await
        .expect("metadata readers must remain compatible")
        .expect("metadata transaction reader");
        drop(compatible);
        drop(another);

        let mut mutation = Box::pin(acquire_config_write_guard_with_migration(sys.clone(), bucket, Some(incarnation), false));
        assert!(matches!(futures::poll!(&mut mutation), std::task::Poll::Pending));
        let mut deletion = Box::pin(store.acquire_bucket_lifecycle_write_lock(bucket));
        assert!(matches!(futures::poll!(&mut deletion), std::task::Poll::Pending));
        drop(deletion);
        drop(guard);
        let mutation = timeout(Duration::from_secs(1), mutation)
            .await
            .expect("metadata mutation must progress after scanner read release")
            .expect("exclusive mutation fence");
        drop(mutation);
        let lifecycle = timeout(Duration::from_secs(1), store.acquire_bucket_lifecycle_write_lock(bucket))
            .await
            .expect("bucket delete fence must progress after readers release")
            .expect("exclusive lifecycle fence");
        drop(lifecycle);

        for (owner, expected) in [
            (Uuid::new_v4(), incarnation),
            (Uuid::nil(), incarnation),
            (store.id, Uuid::nil()),
        ] {
            assert!(
                acquire_scanner_bucket_incarnation_read_fence_with_sys(sys.clone(), bucket, expected, owner)
                    .await
                    .is_err(),
                "invalid owner or nil incarnation must not receive authority"
            );
        }
        assert!(
            acquire_scanner_bucket_incarnation_read_fence_with_sys(sys.clone(), bucket, Uuid::new_v4(), store.id)
                .await
                .is_err(),
            "a stale incarnation must not receive authority"
        );
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("delete bucket");
        assert!(
            acquire_scanner_bucket_incarnation_read_fence_with_sys(sys.clone(), bucket, incarnation, store.id)
                .await
                .is_err(),
            "deleted bucket must not receive authority"
        );
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("recreate bucket");
        let replacement = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("replacement incarnation");
        assert_ne!(replacement, incarnation);
        assert!(
            acquire_scanner_bucket_incarnation_read_fence_with_sys(sys.clone(), bucket, incarnation, store.id)
                .await
                .is_err(),
            "recreation must reject the previous scanner identity"
        );
        let guard = acquire_scanner_bucket_incarnation_read_fence_with_sys(sys, bucket, replacement, store.id)
            .await
            .expect("replacement read-only scanner fence");
        assert_eq!(
            guard.checked_bucket_incarnation().expect("replacement remains fenced"),
            (bucket, replacement)
        );
    }

    #[tokio::test]
    async fn old_node_metadata_rewrite_cannot_replace_bucket_incarnation_sidecar() {
        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore.clone());
        let bucket = "old-node-incarnation-rewrite";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).unwrap();
        }

        let metadata = BucketMetadata::new(bucket);
        let incarnation = metadata.bucket_incarnation_id;
        sys.persist_new_and_set(metadata).await.unwrap();

        let mut old_node_rewrite = sys.get_config_from_disk(bucket).await.unwrap();
        old_node_rewrite.bucket_incarnation_id = Uuid::nil();
        old_node_rewrite.save_with_store(ecstore.clone()).await.unwrap();
        sys.metadata_map.write().await.clear();

        assert_eq!(
            sys.get_bucket_incarnation_id_from_disk(bucket).await.unwrap(),
            incarnation,
            "rewriting only .metadata.bin must not replace sidecar authority"
        );

        let mut mismatched_rewrite = sys.get_config_from_disk(bucket).await.unwrap();
        mismatched_rewrite.bucket_incarnation_id = Uuid::new_v4();
        mismatched_rewrite.save_with_store(ecstore).await.unwrap();
        let err = sys
            .get_config_from_disk(bucket)
            .await
            .expect_err("a valid but mismatched embedded incarnation must fail closed");
        assert!(err.to_string().contains("does not match"));
    }

    #[tokio::test]
    async fn corrupt_bucket_incarnation_sidecar_fails_closed() {
        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore.clone());
        let bucket = "corrupt-incarnation-sidecar";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).unwrap();
        }

        let metadata = BucketMetadata::new(bucket);
        sys.persist_new_and_set(metadata).await.unwrap();
        crate::config::com::save_config(
            ecstore.clone(),
            &format!(
                "{}/{bucket}/{}",
                crate::disk::BUCKET_META_PREFIX,
                crate::bucket::metadata::BUCKET_INCARNATION_FILE
            ),
            vec![0_u8; 15],
        )
        .await
        .unwrap();
        sys.metadata_map.write().await.clear();

        let err = sys
            .get_bucket_incarnation_id_from_disk(bucket)
            .await
            .expect_err("corrupt sidecar must never fall back to the embedded msgpack UUID");
        assert!(err.to_string().contains("persisted bucket incarnation is invalid"));

        crate::config::com::save_config(
            ecstore,
            &format!(
                "{}/{bucket}/{}",
                crate::disk::BUCKET_META_PREFIX,
                crate::bucket::metadata::BUCKET_INCARNATION_FILE
            ),
            Uuid::nil().as_bytes().to_vec(),
        )
        .await
        .unwrap();
        let err = sys
            .get_bucket_incarnation_id_from_disk(bucket)
            .await
            .expect_err("a nil sidecar must fail closed");
        assert!(err.to_string().contains("persisted bucket incarnation is nil"));
    }

    #[tokio::test]
    async fn missing_sidecar_never_grants_metadata_authority_to_pending_or_retired_buckets() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(store.clone());
        for (bucket, retired) in [("pending-no-sidecar", false), ("retired-no-sidecar", true)] {
            for dir in &dirs {
                std::fs::create_dir_all(dir.path().join(bucket)).expect("create physical bucket");
            }
            let mut metadata = BucketMetadata::new_with_default_durability(bucket);
            metadata.bucket_creation_commit_record_present = true;
            metadata.bucket_creation_committed = retired;
            metadata
                .save_with_store(store.clone())
                .await
                .expect("persist metadata without sidecar");
            if retired {
                super::super::retirement::commit_retirement(
                    store.clone(),
                    bucket,
                    metadata.bucket_incarnation_id,
                    &ObjectOptions::default(),
                )
                .await
                .expect("retire the persisted generation");
            }

            let error = sys
                .get_metadata_authority(bucket)
                .await
                .err()
                .expect("missing sidecar must prevent a cache fill");
            assert!(error.to_string().contains("sidecar is missing"), "{bucket}: {error}");
            assert!(!sys.metadata_map.read().await.contains_key(bucket));
            let error = load_bucket_metadata_parse(store.clone(), bucket, false)
                .await
                .expect_err("raw metadata reads must enforce the same sidecar check");
            assert!(error.to_string().contains("sidecar is missing"), "{bucket}: {error}");
        }
    }

    #[tokio::test]
    async fn missing_bucket_incarnation_sidecar_for_new_metadata_fails_closed() {
        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore.clone());
        let bucket = "missing-incarnation-sidecar";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).unwrap();
        }

        let metadata = BucketMetadata::new(bucket);
        sys.persist_new_and_set(metadata).await.unwrap();
        crate::config::com::delete_config(
            ecstore,
            &format!(
                "{}/{bucket}/{}",
                crate::disk::BUCKET_META_PREFIX,
                crate::bucket::metadata::BUCKET_INCARNATION_FILE
            ),
        )
        .await
        .unwrap();
        sys.metadata_map.write().await.clear();

        let err = sys
            .get_object_lock_config_state(bucket)
            .await
            .expect_err("new-format metadata without its sidecar must fail closed");
        assert!(err.to_string().contains("sidecar is missing"));
    }

    /// rustfs/rustfs#8003: the legacy migration writes the incarnation sidecar
    /// before `.metadata.bin`. A crash or lost namespace lease between the two
    /// left every pre-existing bucket answering 500 on every request, with no
    /// path back. The sidecar-only state must load as a legacy bucket, and the
    /// retried migration must keep the stored incarnation.
    #[tokio::test]
    async fn issue_8003_sidecar_without_metadata_loads_as_legacy_and_migrates_with_its_incarnation() {
        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore.clone());
        let bucket = "issue-8003-sidecar-only";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).unwrap();
        }
        let stored = Uuid::new_v4();
        save_bucket_incarnation(ecstore.clone(), bucket, stored)
            .await
            .expect("simulate the interrupted migration's first write");

        let (fabricated, persisted) = load_bucket_metadata_parse_with_presence(ecstore.clone(), bucket, true)
            .await
            .expect("a sidecar without metadata must read as a legacy bucket, not fail closed");
        assert!(!persisted);
        assert!(!fabricated.bucket_incarnation_sidecar);

        let (_, fabricated_read) = sys
            .get_config(bucket)
            .await
            .expect("request-path metadata reads must not fail closed on the sidecar-only state");
        assert!(fabricated_read);

        let migrated = sys
            .get_authoritative_metadata(bucket)
            .await
            .expect("the retried legacy migration must complete");
        assert!(migrated.bucket_incarnation_sidecar);
        assert_eq!(
            migrated.bucket_incarnation_id, stored,
            "the retry must adopt the published incarnation instead of minting a new one"
        );
        assert_eq!(sys.get_bucket_incarnation_id(bucket).await.unwrap(), stored);

        let on_disk = sys.get_config_from_disk(bucket).await.expect("metadata is now persisted");
        assert!(on_disk.bucket_incarnation_sidecar);
        assert_eq!(on_disk.bucket_incarnation_id, stored);
        assert_eq!(load_bucket_incarnation(ecstore, bucket).await.unwrap(), Some(stored));
    }

    /// A sidecar left behind by a deleted bucket names a retired incarnation.
    /// The migration must mint a new identity for a same-name volume instead
    /// of re-publishing the retired one, or heal would treat the bucket's new
    /// objects as reclaimable residue.
    #[tokio::test]
    async fn issue_8003_sidecar_only_migration_does_not_adopt_a_retired_incarnation() {
        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore.clone());
        let bucket = "issue-8003-retired-sidecar";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).unwrap();
        }
        let retired = Uuid::new_v4();
        save_bucket_incarnation(ecstore.clone(), bucket, retired)
            .await
            .expect("residual sidecar");
        crate::bucket::retirement::commit_retirement(
            ecstore.clone(),
            bucket,
            retired,
            &ObjectOptions {
                max_parity: true,
                ..Default::default()
            },
        )
        .await
        .expect("retirement record");

        let migrated = sys
            .get_authoritative_metadata(bucket)
            .await
            .expect("the migration must still complete for the same-name volume");
        assert!(migrated.bucket_incarnation_sidecar);
        assert_ne!(
            migrated.bucket_incarnation_id, retired,
            "a retired incarnation must never be re-published"
        );
        assert!(!migrated.bucket_incarnation_id.is_nil());
        assert_eq!(
            load_bucket_incarnation(ecstore, bucket).await.unwrap(),
            Some(migrated.bucket_incarnation_id),
            "the sidecar must be rewritten to the new incarnation"
        );
    }

    /// Concurrent cache misses for one bucket must collapse into a single disk
    /// load.
    ///
    /// The namespace read lock the lazy path already holds does not provide
    /// this: read locks are shared, so it excludes concurrent config writers
    /// but not concurrent readers. Without the dedup gate every caller pays its
    /// own namespace-lock acquisition plus a full erasure-set metadata fanout —
    /// and the paths that reach `get_config` are per-request, so the multiplier
    /// is request concurrency.
    #[tokio::test]
    async fn concurrent_lazy_loads_of_one_bucket_issue_a_single_disk_read() {
        use std::sync::atomic::Ordering;

        let (_dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = Arc::new(BucketMetadataSys::new(ecstore));

        // A name with no persisted metadata: every caller misses the map, and
        // the absent-cache entry does not exist until the first load records it.
        let bucket = "singleflight-bucket";
        let waiters = 8;

        let results = futures::future::join_all((0..waiters).map(|_| {
            let sys = Arc::clone(&sys);
            async move { sys.get_config(bucket).await.map(|(bm, _)| bm.name.clone()) }
        }))
        .await;

        for result in results {
            assert_eq!(result.expect("every caller must get an answer"), bucket);
        }
        assert_eq!(
            sys.lazy_disk_loads.load(Ordering::Relaxed),
            1,
            "concurrent misses for one bucket must share a single disk load"
        );
    }

    /// Pins the fail-closed caching contract of the lazy `get_config` path
    /// and refresh authority invalidation: fabricated defaults are never
    /// served by map-only `get()`, persisted metadata supersedes absence, and
    /// refresh never heals a deleted bucket or preserves stale authority.
    #[tokio::test]
    async fn get_config_never_caches_fabricated_defaults_as_authoritative() {
        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = Arc::new(BucketMetadataSys::new(ecstore));

        // (a) Miss: the fabricated default is returned but not cached.
        let (bm, _) = sys
            .get_config("absent-bucket")
            .await
            .expect("fabricated default should be returned");
        assert!(bm.object_lock_config_xml.is_empty());
        assert!(
            sys.get("absent-bucket").await.is_err(),
            "a fabricated default must never be served by the map-only get()"
        );

        // The repeat lookup is served from the negative cache, same answer.
        let (bm, _) = sys
            .get_config("absent-bucket")
            .await
            .expect("negative-cached default should be returned");
        assert!(bm.object_lock_config_xml.is_empty());
        assert!(sys.get("absent-bucket").await.is_err());

        // (b) Persisting real metadata supersedes the recorded absence, and a
        // lazy reload after a map wipe re-caches it.
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join("absent-bucket")).expect("persisted bucket directory should be created");
        }
        let mut persisted = BucketMetadata::new("absent-bucket");
        persisted.policy_config_json = b"persisted-marker".to_vec();
        sys.persist_new_and_set(persisted).await.expect("metadata should persist");
        sys.metadata_map.write().await.clear();
        let _ = sys
            .get_config("absent-bucket")
            .await
            .expect("persisted metadata should lazily reload");
        let cached = sys
            .get("absent-bucket")
            .await
            .expect("lazily loaded persisted metadata must be cached");
        assert_eq!(cached.policy_config_json, b"persisted-marker".to_vec());
        sys.metadata_map.write().await.clear();
        sys.reload_from_store("absent-bucket")
            .await
            .expect("peer reload should publish persisted metadata into a cold cache");
        assert_eq!(sys.get("absent-bucket").await.unwrap().policy_config_json, b"persisted-marker".to_vec());

        // (c) Persisted metadata left behind after physical deletion must not
        // be lazily republished as a live bucket generation.
        let mut deleted_lazy = BucketMetadata::new("deleted-lazy-bucket");
        deleted_lazy.policy_config_json = b"stale-generation".to_vec();
        sys.persist_new_and_set(deleted_lazy)
            .await
            .expect("stale committed metadata should persist");
        sys.metadata_map.write().await.remove("deleted-lazy-bucket");
        assert!(matches!(
            sys.get_config("deleted-lazy-bucket").await,
            Err(Error::BucketNotFound(name)) if name == "deleted-lazy-bucket"
        ));
        assert!(sys.get("deleted-lazy-bucket").await.is_err());

        // (d) The namespace generation fence must be acquired before lazy
        // metadata IO, so a writer can replace the generation atomically.
        let fenced_bucket = "fenced-lazy-bucket";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(fenced_bucket)).unwrap();
        }
        let mut old_fenced = BucketMetadata::new(fenced_bucket);
        old_fenced.policy_config_json = b"old-fenced-generation".to_vec();
        sys.persist_new_and_set(old_fenced).await.unwrap();
        sys.metadata_map.write().await.remove(fenced_bucket);
        sys.lazy_load_lock_probe.store(true, std::sync::atomic::Ordering::Relaxed);
        let (loaded, _) = sys.get_config(fenced_bucket).await.unwrap();
        sys.lazy_load_lock_probe.store(false, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(loaded.policy_config_json, b"old-fenced-generation".to_vec());

        // (e) A refresh-load miss invalidates stale authority without caching
        // a fabricated default in the authoritative map. A later real publish
        // restores authority.
        let mut kept = BucketMetadata::new("kept-bucket");
        kept.policy_config_json = b"kept-marker".to_vec();
        sys.set("kept-bucket".to_string(), Arc::new(kept)).await;
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join("kept-bucket")).expect("kept bucket directory should be created");
        }
        let mut failed = HashSet::new();
        let refresh_targets = vec!["kept-bucket".to_string()];
        sys.concurrent_load(&refresh_targets, &mut failed, MetadataLoadMode::Refresh)
            .await;
        assert!(sys.get("kept-bucket").await.is_err());
        assert!(matches!(
            sys.get_object_lock_config_state("kept-bucket").await.unwrap(),
            ObjectLockConfigState::ConfirmedAbsent
        ));
        let restored = BucketMetadata::new("kept-bucket");
        sys.set("kept-bucket".to_string(), Arc::new(restored)).await;
        assert!(matches!(
            sys.get_object_lock_config_state("kept-bucket").await.unwrap(),
            ObjectLockConfigState::ConfirmedAbsent
        ));

        // (f) A stale cache entry for a physically deleted bucket must be
        // removed without recreating the bucket during periodic refresh.
        sys.set("deleted-bucket".to_string(), Arc::new(BucketMetadata::new("deleted-bucket")))
            .await;
        let deleted_targets = vec!["deleted-bucket".to_string()];
        sys.concurrent_load(&deleted_targets, &mut failed, MetadataLoadMode::Refresh)
            .await;
        assert!(
            dirs.iter().all(|dir| !dir.path().join("deleted-bucket").exists()),
            "periodic refresh must not recreate a bucket from stale cached metadata"
        );
        assert!(
            sys.get("deleted-bucket").await.is_err(),
            "periodic refresh must remove stale cached metadata"
        );

        // (g) Persisted metadata left behind after physical deletion must not
        // keep the deleted generation authoritative during refresh.
        let mut deleted_persisted = BucketMetadata::new("deleted-persisted-bucket");
        deleted_persisted.policy_config_json = b"stale-persisted-generation".to_vec();
        sys.persist_and_set(deleted_persisted)
            .await
            .expect("stale metadata should persist");
        sys.concurrent_load(&["deleted-persisted-bucket".to_string()], &mut failed, MetadataLoadMode::Refresh)
            .await;
        assert!(
            sys.get("deleted-persisted-bucket").await.is_err(),
            "refresh must remove persisted metadata for a physically absent bucket"
        );
        assert!(
            sys.reload_from_store("deleted-persisted-bucket").await.is_err(),
            "peer reload must not publish stale metadata for an absent bucket"
        );

        // (h) Metadata loaded for an old bucket generation must not replace
        // metadata published by delete plus same-name recreation.
        let old = Arc::new(BucketMetadata::new("recreated-bucket"));
        sys.set("recreated-bucket".to_string(), Arc::clone(&old)).await;
        let mut recreated = BucketMetadata::new("recreated-bucket");
        recreated.policy_config_json = b"new-generation".to_vec();
        sys.set("recreated-bucket".to_string(), Arc::new(recreated)).await;
        let mut stale = BucketMetadata::new("recreated-bucket");
        stale.policy_config_json = b"old-generation".to_vec();
        let namespace_lock = sys
            .object_store()
            .new_ns_lock("recreated-bucket", "recreated-bucket")
            .await
            .expect("namespace lock should be created");
        let namespace_guard = namespace_lock
            .get_read_lock(crate::set_disk::get_lock_acquire_timeout())
            .await
            .expect("namespace read lock should be acquired");
        sys.publish_if_unchanged("recreated-bucket", Some(&old), stale, true, &namespace_guard)
            .await
            .expect("stale refresh publish should be fenced");
        assert_eq!(
            sys.get("recreated-bucket")
                .await
                .expect("recreated bucket metadata should remain cached")
                .policy_config_json,
            b"new-generation".to_vec()
        );

        // (i) Refresh retains periodic healing for a partially missing bucket.
        sys.set("partial-bucket".to_string(), Arc::new(BucketMetadata::new("partial-bucket")))
            .await;
        for dir in dirs.iter().take(3) {
            std::fs::create_dir_all(dir.path().join("partial-bucket")).unwrap();
        }
        sys.concurrent_load(&["partial-bucket".to_string()], &mut failed, MetadataLoadMode::Refresh)
            .await;
        assert!(dirs.iter().all(|dir| dir.path().join("partial-bucket").is_dir()));

        // (j) A stale initial snapshot must not recreate a bucket that has
        // disappeared from every disk.
        let stale_initial_targets = vec!["deleted-initial-bucket".to_string()];
        sys.concurrent_load(&stale_initial_targets, &mut failed, MetadataLoadMode::Initial)
            .await;
        assert!(
            dirs.iter().all(|dir| !dir.path().join("deleted-initial-bucket").exists()),
            "initial load must not recreate a bucket absent from every disk"
        );

        // (k) Initial discovery still heals a bucket present on part of the
        // storage topology.
        for dir in dirs.iter().take(3) {
            std::fs::create_dir_all(dir.path().join("initial-bucket"))
                .expect("partial initial bucket directory should be created");
        }
        let initial_targets = vec!["initial-bucket".to_string()];
        sys.concurrent_load(&initial_targets, &mut failed, MetadataLoadMode::Initial)
            .await;
        assert!(
            dirs.iter().all(|dir| dir.path().join("initial-bucket").is_dir()),
            "initial load must heal buckets discovered from storage"
        );
        assert!(
            sys.get("initial-bucket").await.is_err(),
            "initial discovery must not cache fabricated metadata as authoritative"
        );
        assert!(matches!(
            sys.get_object_lock_config_state("initial-bucket").await.unwrap(),
            ObjectLockConfigState::ConfirmedAbsent
        ));
        assert!(sys.get("initial-bucket").await.is_ok());
    }

    #[tokio::test]
    async fn metadata_publish_locks_are_isolated_per_bucket() {
        let (_dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = Arc::new(BucketMetadataSys::new(ecstore));
        let first_lock = sys.metadata_publish_lock("blocked-bucket");
        let same_lock = sys.metadata_publish_lock("blocked-bucket");
        assert!(Arc::ptr_eq(&first_lock, &same_lock));
        let first_guard = first_lock.lock().await;
        let cancelled_waiter_lock = sys.metadata_publish_lock("blocked-bucket");
        let cancelled_waiter = tokio::spawn(async move {
            let _guard = cancelled_waiter_lock.lock_owned().await;
        });
        tokio::task::yield_now().await;
        cancelled_waiter.abort();
        assert!(cancelled_waiter.await.unwrap_err().is_cancelled());
        let other_bucket = "other-bucket".to_string();
        let other_lock = sys.metadata_publish_lock(&other_bucket);
        assert!(!Arc::ptr_eq(&first_lock, &other_lock));

        timeout(
            Duration::from_secs(1),
            sys.set(other_bucket.clone(), Arc::new(BucketMetadata::new(&other_bucket))),
        )
        .await
        .expect("one bucket publish lock must not block another bucket");
        assert!(sys.get(&other_bucket).await.is_ok());

        drop(first_guard);
        drop(first_lock);
        drop(same_lock);
        drop(other_lock);
        assert!(
            sys.metadata_publish_locks
                .locks
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_empty()
        );
    }

    #[tokio::test]
    async fn get_bucket_policy_rejects_malformed_cached_policy() {
        let (_dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore);
        let mut metadata = BucketMetadata::new("malformed-policy");
        metadata.policy_config_json = b"{".to_vec();
        sys.set("malformed-policy".to_string(), Arc::new(metadata)).await;

        let err = sys
            .get_bucket_policy("malformed-policy")
            .await
            .expect_err("malformed persisted policy must not be treated as missing");

        assert!(matches!(err, Error::Io(_)), "malformed persisted policy must surface its parse failure");
    }

    /// Persist `bucket` with the given raw sub-configuration bytes, bypassing
    /// the parse step the way a newer or foreign writer (or disk damage) would.
    async fn persist_bucket_with_raw_config(
        sys: &BucketMetadataSys,
        dirs: &[tempfile::TempDir],
        bucket: &str,
        config_file: &str,
        raw: &[u8],
    ) {
        for dir in dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("bucket volume should be created");
        }
        let mut bm = BucketMetadata::new(bucket);
        if config_file == crate::bucket::metadata::BUCKET_TAGGING_CONFIG {
            // Model legacy persisted corruption without passing the write-time validator.
            bm.tagging_config_xml = raw.to_vec();
        } else {
            bm.update_config(config_file, raw.to_vec())
                .expect("raw config should be stored");
        }
        sys.persist_new_and_set(bm).await.expect("initial metadata should persist");
    }

    #[tokio::test]
    async fn reparse_xml_rmw_corruption_refuses_cached_and_reloaded_encryption() {
        use crate::bucket::metadata::{BUCKET_SSECONFIG, is_unreadable_config_error};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore);
        let bucket = "reparse-encryption-corrupt";
        let valid = br#"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>"#;
        let corrupt = b"<ServerSideEncryptionConfiguration";
        persist_bucket_with_raw_config(&sys, &dirs, bucket, BUCKET_SSECONFIG, valid).await;
        sys.get_sse_config(bucket).await.expect("valid encryption must be readable");

        let updated = sys
            .update_config_with(bucket, BUCKET_SSECONFIG, |bm| {
                assert!(bm.sse_config.is_some(), "rewrite must start with parsed encryption");
                Ok(corrupt.to_vec())
            })
            .await
            .expect("persist future or corrupt raw encryption without failing the whole bucket");

        let err = sys
            .get_sse_config(bucket)
            .await
            .expect_err("cached old encryption must not hide corrupt raw");
        assert!(is_unreadable_config_error(&err), "cached refusal must retain its type: {err}");
        let (cached, _) = sys.get_config(bucket).await.expect("bucket remains readable");
        assert_eq!(cached.encryption_config_xml, corrupt);
        assert_eq!(cached.encryption_config_updated_at, updated);

        sys.metadata_map.write().await.clear();
        let err = sys
            .get_sse_config(bucket)
            .await
            .expect_err("reloaded encryption must still refuse corrupt raw");
        assert!(is_unreadable_config_error(&err), "reloaded refusal must retain its type: {err}");

        let calls = AtomicUsize::new(0);
        let err = sys
            .update_config_with(bucket, BUCKET_SSECONFIG, |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(Vec::new())
            })
            .await
            .expect_err("another rewrite must refuse before it consumes corrupt encryption");
        assert!(is_unreadable_config_error(&err));
        assert_eq!(calls.load(Ordering::SeqCst), 0, "refused rewrite must not erase the original raw");
        let disk = sys
            .get_config_from_disk(bucket)
            .await
            .expect("read unchanged metadata from disk");
        assert_eq!(disk.encryption_config_xml, corrupt);
        assert_eq!(disk.encryption_config_updated_at, updated);

        sys.update(bucket, BUCKET_SSECONFIG, valid.to_vec())
            .await
            .expect("explicit repair must remain possible");
        sys.get_sse_config(bucket)
            .await
            .expect("repaired cached encryption must be readable");
        sys.metadata_map.write().await.clear();
        sys.get_sse_config(bucket).await.expect("repair must survive a disk reload");
    }

    #[tokio::test]
    async fn reparse_xml_rmw_removal_clears_cached_and_reloaded_encryption() {
        use crate::bucket::metadata::BUCKET_SSECONFIG;

        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore);
        let bucket = "reparse-encryption-removed";
        let valid = br#"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>"#;
        persist_bucket_with_raw_config(&sys, &dirs, bucket, BUCKET_SSECONFIG, valid).await;
        sys.get_sse_config(bucket).await.expect("valid encryption must be readable");

        let updated = sys
            .update_config_with(bucket, BUCKET_SSECONFIG, |bm| {
                assert!(bm.sse_config.is_some(), "rewrite must start with parsed encryption");
                Ok(Vec::new())
            })
            .await
            .expect("removing encryption must persist");

        assert_eq!(
            sys.get_sse_config(bucket)
                .await
                .expect_err("old cached encryption must be gone"),
            Error::ConfigNotFound
        );
        let (cached, _) = sys.get_config(bucket).await.expect("bucket remains readable");
        assert!(cached.encryption_config_xml.is_empty());
        assert_eq!(cached.encryption_config_updated_at, updated);

        sys.metadata_map.write().await.clear();
        assert_eq!(
            sys.get_sse_config(bucket)
                .await
                .expect_err("removed encryption must stay absent after reload"),
            Error::ConfigNotFound
        );
        let disk = sys
            .get_config_from_disk(bucket)
            .await
            .expect("read removed encryption from disk");
        assert!(disk.encryption_config_xml.is_empty());
        assert_eq!(disk.encryption_config_updated_at, updated);
    }

    /// rustfs/backlog#1734: a read-modify-write of a stored config that cannot
    /// be parsed must be refused before `mutate` runs. Otherwise `mutate` sees
    /// the unreadable config as absent, rebuilds it from nothing, and the
    /// write-back destroys the only copy of the original bytes.
    #[tokio::test]
    async fn update_config_with_refuses_rewrite_of_unreadable_target_config() {
        use crate::bucket::metadata::BUCKET_TAGGING_CONFIG;

        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore);
        let bucket = "unreadable-tagging-rmw";
        let corrupt = b"<Tagging><TagSet><Tag><Key>team</Key>".to_vec();
        persist_bucket_with_raw_config(&sys, &dirs, bucket, BUCKET_TAGGING_CONFIG, &corrupt).await;

        let mutate_calls = std::sync::atomic::AtomicUsize::new(0);
        let err = sys
            .update_config_with(bucket, BUCKET_TAGGING_CONFIG, |_| {
                mutate_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(Vec::new())
            })
            .await
            .expect_err("a rewrite of an unreadable config must be refused");

        assert_eq!(
            mutate_calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "mutate must not see an unreadable config as absent"
        );
        assert!(
            crate::bucket::metadata::is_unreadable_config_error(&err),
            "the refusal must be identifiable as an unreadable-config refusal: {err}"
        );
        sys.metadata_map.write().await.clear();
        let (reloaded, _) = sys.get_config(bucket).await.expect("metadata should reload from disk");
        assert_eq!(reloaded.tagging_config_xml, corrupt, "the original bytes must stay untouched");
    }

    /// rustfs/backlog#1734: the refusal is per config. One unreadable config
    /// must not block a read-modify-write of a different, readable config, and
    /// that write must carry the unreadable bytes through unchanged.
    #[tokio::test]
    async fn update_config_with_rewrites_readable_config_beside_unreadable_one() {
        use crate::bucket::metadata::{BUCKET_CORS_CONFIG, BUCKET_TAGGING_CONFIG};

        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore);
        let bucket = "unreadable-tagging-cors-rmw";
        let corrupt = b"<Tagging><TagSet><Tag><Key>team</Key>".to_vec();
        persist_bucket_with_raw_config(&sys, &dirs, bucket, BUCKET_TAGGING_CONFIG, &corrupt).await;

        let xml = br#"<CORSConfiguration><CORSRule><AllowedMethod>GET</AllowedMethod><AllowedOrigin>https://example.test</AllowedOrigin></CORSRule></CORSConfiguration>"#.to_vec();
        sys.update_config_with(bucket, BUCKET_CORS_CONFIG, move |_| Ok(xml))
            .await
            .expect("a readable config must stay writable beside an unreadable one");

        sys.metadata_map.write().await.clear();
        let (reloaded, _) = sys.get_config(bucket).await.expect("metadata should reload from disk");
        assert_eq!(
            reloaded.tagging_config_xml, corrupt,
            "the unreadable config must be carried through byte-for-byte"
        );
        let (stored_cors, _) = sys.get_cors_config(bucket).await.expect("cors should be readable");
        assert_eq!(stored_cors.cors_rules.len(), 1);
    }

    /// rustfs/backlog#1734: reading a stored config that cannot be parsed
    /// must fail, not report the config as absent (which the S3 GET handlers
    /// turn into NoSuchTagSet / NoSuchLifecycleConfiguration).
    #[tokio::test]
    async fn unreadable_tagging_and_lifecycle_reads_fail_instead_of_reading_absent() {
        use crate::bucket::metadata::{BUCKET_LIFECYCLE_CONFIG, BUCKET_TAGGING_CONFIG};

        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore);

        let tagging_bucket = "unreadable-tagging-read";
        persist_bucket_with_raw_config(&sys, &dirs, tagging_bucket, BUCKET_TAGGING_CONFIG, b"<Tagging><TagSet>").await;
        let err = sys
            .get_tagging_config(tagging_bucket)
            .await
            .expect_err("unreadable tagging must not read as a value");
        assert_ne!(err, Error::ConfigNotFound, "unreadable tagging must not read as absent");

        let lifecycle_bucket = "unreadable-lifecycle-read";
        persist_bucket_with_raw_config(&sys, &dirs, lifecycle_bucket, BUCKET_LIFECYCLE_CONFIG, b"<LifecycleConfiguration><Rule>")
            .await;
        let err = sys
            .get_lifecycle_config(lifecycle_bucket)
            .await
            .expect_err("unreadable lifecycle must not read as a value");
        assert_ne!(err, Error::ConfigNotFound, "unreadable lifecycle must not read as absent");

        // The genuinely absent case still reads as absent.
        let absent_bucket = "absent-tagging-read-control";
        persist_bucket_with_raw_config(&sys, &dirs, absent_bucket, BUCKET_TAGGING_CONFIG, b"").await;
        assert_eq!(sys.get_tagging_config(absent_bucket).await.expect_err("absent"), Error::ConfigNotFound);
    }

    #[tokio::test]
    async fn authoritative_tagging_config_lazy_loads_and_fails_closed() {
        use crate::bucket::metadata::BUCKET_TAGGING_CONFIG;

        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore.clone());

        let lazy_bucket = "authoritative-tagging-lazy";
        let raw = br#"<Tagging><TagSet><Tag><Key>swift-versions-location</Key><Value>archive</Value></Tag></TagSet></Tagging>"#;
        persist_bucket_with_raw_config(&sys, &dirs, lazy_bucket, BUCKET_TAGGING_CONFIG, raw).await;
        sys.metadata_map.write().await.clear();
        let tagging = sys
            .get_authoritative_tagging_config(lazy_bucket)
            .await
            .expect("persisted tagging must lazy load")
            .expect("tagging must be present");
        assert!(
            tagging
                .tag_set
                .iter()
                .any(|tag| { tag.key.as_deref() == Some("swift-versions-location") && tag.value.as_deref() == Some("archive") })
        );

        // A peer whose in-memory metadata_map is stale must read the current
        // disk tagging rather than trusting the cached absence.
        let stale_peer = BucketMetadataSys::new(ecstore.clone());
        stale_peer
            .metadata_map
            .write()
            .await
            .insert(lazy_bucket.to_string(), Arc::new(BucketMetadata::new(lazy_bucket)));
        let peer_tagging = stale_peer
            .get_authoritative_tagging_config(lazy_bucket)
            .await
            .expect("authoritative read must consult disk despite stale cache")
            .expect("disk tagging must not be hidden by a stale cached absence");
        assert!(
            peer_tagging
                .tag_set
                .iter()
                .any(|tag| { tag.key.as_deref() == Some("swift-versions-location") && tag.value.as_deref() == Some("archive") })
        );

        let corrupt_bucket = "authoritative-tagging-unreadable";
        persist_bucket_with_raw_config(&sys, &dirs, corrupt_bucket, BUCKET_TAGGING_CONFIG, b"<Tagging><TagSet>").await;
        sys.metadata_map.write().await.clear();
        let err = sys
            .get_authoritative_tagging_config(corrupt_bucket)
            .await
            .expect_err("unreadable tagging must be rejected");
        assert_ne!(err, Error::ConfigNotFound, "unreadable tagging must not read as absent");

        let absent_bucket = "authoritative-tagging-absent";
        persist_bucket_with_raw_config(&sys, &dirs, absent_bucket, BUCKET_TAGGING_CONFIG, b"").await;
        sys.metadata_map.write().await.clear();
        assert!(
            sys.get_authoritative_tagging_config(absent_bucket)
                .await
                .expect("authoritative absent tagging must resolve")
                .is_none()
        );

        let fabricated_bucket = "authoritative-tagging-fabricated";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(fabricated_bucket)).expect("bucket volume should be created");
        }
        let _ = sys
            .get_config(fabricated_bucket)
            .await
            .expect("lazy fabricated default should be returned");
        let err = sys
            .get_authoritative_tagging_config(fabricated_bucket)
            .await
            .expect_err("fabricated metadata must be rejected");
        assert_ne!(err, Error::ConfigNotFound, "fabricated metadata must not read as authoritative absence");
    }

    /// rustfs/backlog#1734: the configs that gate object writes and deletes
    /// (versioning, Object Lock, default encryption) and the notification
    /// config must refuse with the typed unreadable-config error, so the S3
    /// layer can answer 503 with the bucket and config named instead of a
    /// generic 500, and notification setup can isolate the one bucket.
    #[tokio::test]
    async fn unreadable_gating_configs_refuse_with_the_typed_error() {
        use crate::bucket::metadata::{BUCKET_VERSIONING_CONFIG, unreadable_config_refusal};

        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore);

        // `update_config` validates some configs on write, so the corrupt
        // bytes go straight into the raw fields, as a damaged object would.
        let persist_corrupt = |bucket: &'static str, corrupt: fn(&mut BucketMetadata)| {
            for dir in &dirs {
                std::fs::create_dir_all(dir.path().join(bucket)).expect("bucket volume should be created");
            }
            let mut bm = BucketMetadata::new(bucket);
            corrupt(&mut bm);
            sys.persist_new_and_set(bm)
        };

        persist_corrupt("unreadable-versioning", |bm| {
            bm.versioning_config_xml = b"<VersioningConfiguration><Status>".to_vec();
        })
        .await
        .expect("corrupt versioning should persist");
        let err = sys
            .get_versioning_config("unreadable-versioning")
            .await
            .expect_err("unreadable versioning must not read as a value");
        let refusal = unreadable_config_refusal(&err).unwrap_or_else(|| panic!("expected a typed refusal, got {err}"));
        assert_eq!(refusal.config_file, BUCKET_VERSIONING_CONFIG);
        assert_eq!(refusal.raw_len, b"<VersioningConfiguration><Status>".len());

        persist_corrupt("unreadable-lock", |bm| bm.object_lock_config_xml = b"<ObjectLockConfiguration>".to_vec())
            .await
            .expect("corrupt Object Lock should persist");
        let err = sys
            .get_object_lock_config_state("unreadable-lock")
            .await
            .expect_err("unreadable Object Lock must not read as a value");
        assert!(unreadable_config_refusal(&err).is_some(), "{err}");

        persist_corrupt("unreadable-sse", |bm| {
            bm.encryption_config_xml = b"<ServerSideEncryptionConfiguration>".to_vec();
        })
        .await
        .expect("corrupt encryption should persist");
        let err = sys
            .get_sse_config("unreadable-sse")
            .await
            .expect_err("unreadable encryption must not read as a value");
        assert!(unreadable_config_refusal(&err).is_some(), "{err}");

        persist_corrupt("unreadable-notify", |bm| {
            bm.notification_config_xml = b"<NotificationConfiguration>".to_vec();
        })
        .await
        .expect("corrupt notification should persist");
        let err = sys
            .get_notification_config("unreadable-notify")
            .await
            .expect_err("unreadable notification must not read as \"no notification configured\"");
        assert!(unreadable_config_refusal(&err).is_some(), "{err}");

        // Absent stays absent.
        persist_corrupt("absent-notification-read", |_| {})
            .await
            .expect("plain bucket should persist");
        assert!(
            sys.get_notification_config("absent-notification-read")
                .await
                .expect("absent")
                .is_none()
        );
    }

    /// A tagging rewrite through `update_config_with` (the Swift metadata
    /// POST path) is persisted: it survives a metadata reload from disk, and
    /// an emptied rewrite clears the config in the cached copy too instead of
    /// leaving stale parsed tags behind.
    #[tokio::test]
    async fn update_config_with_persists_tagging_rewrite_across_disk_reload() {
        use crate::bucket::metadata::BUCKET_TAGGING_CONFIG;
        use rustfs_gateway_types::cors_tagging::PersistedTag as Tag;

        let (dirs, ecstore) = isolated_store_over_temp_disks().await;

        let bucket = "swift-tagging-bucket";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("bucket volume should be created");
        }
        let sys = BucketMetadataSys::new(ecstore);
        sys.persist_new_and_set(BucketMetadata::new(bucket))
            .await
            .expect("initial metadata should persist");

        let tagging = Tagging {
            tag_set: vec![Tag {
                key: Some("swift-meta-color".to_string()),
                value: Some("blue".to_string()),
            }],
        };
        let xml = crate::bucket::utils::serialize::<Tagging>(&tagging).expect("tagging should serialize");
        sys.update_config_with(bucket, BUCKET_TAGGING_CONFIG, move |bm| {
            assert!(bm.tagging_config.is_none(), "rewrite must see the on-disk state");
            Ok(xml)
        })
        .await
        .expect("tagging rewrite should persist");

        // Simulate the disk-truth reload that used to lose Swift writes: drop
        // the cached entry and lazily re-load from the metadata file.
        sys.metadata_map.write().await.clear();
        let (tags, _) = sys
            .get_tagging_config(bucket)
            .await
            .expect("tagging must survive a reload from disk");
        assert_eq!(tags.tag_set.len(), 1);
        assert_eq!(tags.tag_set[0].key.as_deref(), Some("swift-meta-color"));
        assert_eq!(tags.tag_set[0].value.as_deref(), Some("blue"));

        // An emptied rewrite clears the config everywhere.
        sys.update_config_with(bucket, BUCKET_TAGGING_CONFIG, |bm| {
            assert!(bm.tagging_config.is_some(), "rewrite must see the persisted tags");
            Ok(Vec::new())
        })
        .await
        .expect("clearing rewrite should persist");
        assert_eq!(
            sys.get_tagging_config(bucket).await.unwrap_err(),
            Error::ConfigNotFound,
            "cleared tagging must not be served from the cache"
        );
        sys.metadata_map.write().await.clear();
        assert_eq!(
            sys.get_tagging_config(bucket).await.unwrap_err(),
            Error::ConfigNotFound,
            "cleared tagging must not reappear after a reload from disk"
        );
    }

    /// backlog#2292: the explicit-stamp write path persists the given source
    /// time as the config's `*_config_updated_at` — through the incarnation
    /// path and through an already-held transaction guard — and survives a
    /// reload from disk, while the plain path keeps stamping the local clock.
    #[tokio::test]
    async fn explicit_updated_at_is_persisted_as_the_config_stamp() {
        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let bucket = "source-stamped-config";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("bucket volume should be created");
        }
        let sys = Arc::new(RwLock::new(BucketMetadataSys::new(ecstore)));
        let source_time = OffsetDateTime::now_utc() - Duration::from_secs(3 * 3600);
        let policy = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();
        let tagging = b"<Tagging><TagSet><Tag><Key>k</Key><Value>v</Value></Tag></TagSet></Tagging>".to_vec();

        // Incarnation path (`update_if_incarnation_at` minus the ambient lookup).
        let stamped =
            update_with_sys_expected(sys.clone(), bucket, BUCKET_POLICY_CONFIG, policy.clone(), None, Some(source_time))
                .await
                .expect("source-stamped policy write should persist");
        assert_eq!(stamped, source_time);

        // Held-guard path (`update_under_transaction_lock_at` minus the ambient lookup).
        let guard = acquire_config_write_guard(sys.clone(), bucket).await.expect("write guard");
        let stamped = update_under_config_write_guard(sys.clone(), &guard, BUCKET_TAGGING_CONFIG, tagging, Some(source_time))
            .await
            .expect("source-stamped tagging write should persist");
        drop(guard);
        assert_eq!(stamped, source_time);

        let metadata_sys = sys.read().await.clone();
        metadata_sys.metadata_map.write().await.clear();
        let reloaded = metadata_sys.get_config_from_disk(bucket).await.expect("reload from disk");
        assert_eq!(reloaded.policy_config_updated_at, source_time);
        assert_eq!(reloaded.tagging_config_updated_at, source_time);

        // The plain path is unchanged: a local edit is stamped with the local clock.
        let before = OffsetDateTime::now_utc();
        let stamped = update_with_sys(sys.clone(), bucket, BUCKET_POLICY_CONFIG, policy)
            .await
            .expect("locally stamped policy write should persist");
        assert!(stamped >= before, "the plain write path must keep stamping the local clock");
        let reloaded = metadata_sys.get_config_from_disk(bucket).await.expect("reload from disk");
        assert_eq!(reloaded.policy_config_updated_at, stamped);
        assert_eq!(
            reloaded.tagging_config_updated_at, source_time,
            "an unrelated config keeps its source stamp"
        );
    }

    /// backlog#2292: a replicated delete persists the source time as the
    /// cleared config's `*_config_updated_at`, so the receive-side gate
    /// (source time against stored stamp) lets a newer source re-create land
    /// even when the delete was applied later than the re-create's source
    /// time; the plain delete keeps stamping the local clock.
    #[tokio::test]
    async fn explicit_updated_at_is_persisted_by_a_delete() {
        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let bucket = "source-stamped-delete";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("bucket volume should be created");
        }
        let sys = Arc::new(RwLock::new(BucketMetadataSys::new(ecstore)));
        let policy = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();
        let created_at = OffsetDateTime::now_utc() - Duration::from_secs(3 * 3600);
        let deleted_at = created_at + Duration::from_secs(60);
        let recreated_at = deleted_at + Duration::from_secs(60);

        update_with_sys_expected(sys.clone(), bucket, BUCKET_POLICY_CONFIG, policy.clone(), None, Some(created_at))
            .await
            .expect("source-stamped policy write should persist");
        let stamped = delete_with_sys_expected(sys.clone(), bucket, BUCKET_POLICY_CONFIG, None, Some(deleted_at))
            .await
            .expect("source-stamped policy delete should persist");
        assert_eq!(stamped, deleted_at);

        let metadata_sys = sys.read().await.clone();
        metadata_sys.metadata_map.write().await.clear();
        let reloaded = metadata_sys.get_config_from_disk(bucket).await.expect("reload from disk");
        assert!(reloaded.policy_config_json.is_empty(), "the delete cleared the payload");
        assert_eq!(reloaded.policy_config_updated_at, deleted_at, "the delete kept the source stamp");
        assert!(
            recreated_at >= reloaded.policy_config_updated_at,
            "a re-create newer than the delete's source time is not stale against the stored stamp"
        );

        // The plain delete path is unchanged: stamped with the local clock.
        update_with_sys_expected(sys.clone(), bucket, BUCKET_POLICY_CONFIG, policy, None, Some(recreated_at))
            .await
            .expect("re-create should persist");
        let before = OffsetDateTime::now_utc();
        let stamped = delete_with_sys_expected(sys.clone(), bucket, BUCKET_POLICY_CONFIG, None, None)
            .await
            .expect("locally stamped delete should persist");
        assert!(stamped >= before, "the plain delete path must keep stamping the local clock");
        let reloaded = metadata_sys.get_config_from_disk(bucket).await.expect("reload from disk");
        assert_eq!(reloaded.policy_config_updated_at, stamped);
    }

    /// Two sites edit the same config at the same time. The older edit passed the receiver's check before the newer one was
    /// stored and gets the lock after it.
    #[tokio::test]
    async fn a_replicated_edit_that_was_overtaken_does_not_replace_the_newer_one() {
        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let bucket = "overtaken-config";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("bucket volume should be created");
        }
        let sys = Arc::new(RwLock::new(BucketMetadataSys::new(ecstore)));
        let tagging = |value: &str| {
            format!("<Tagging><TagSet><Tag><Key>w</Key><Value>{value}</Value></Tag></TagSet></Tagging>").into_bytes()
        };
        let newer = OffsetDateTime::now_utc() - Duration::from_secs(60);
        let older = newer - Duration::from_secs(1);
        let write = |value: &str, at| {
            update_with_sys_expected(sys.clone(), bucket, BUCKET_TAGGING_CONFIG, tagging(value), None, Some(at))
        };
        assert_eq!(write("newer", newer).await.expect("newer edit"), newer);
        assert_eq!(write("older", older).await.expect("overtaken edit"), newer);
        let removed = delete_with_sys_expected(sys.clone(), bucket, BUCKET_TAGGING_CONFIG, None, Some(older)).await;
        assert_eq!(removed.expect("overtaken removal"), newer);

        let metadata_sys = sys.read().await.clone();
        let stored = metadata_sys.get_config_from_disk(bucket).await.expect("reload from disk");
        assert_eq!(stored.tagging_config_xml, tagging("newer"));
        assert_eq!(stored.tagging_config_updated_at, newer);
        let local = delete_with_sys(sys.clone(), bucket, BUCKET_TAGGING_CONFIG).await;
        assert!(local.expect("local removal") > newer);
    }

    /// Two sites replace the same setting, and their edits have the same time. Each stores its own edit as it was written and
    /// then receives the edit of the other one as it was sent. Here two buckets stand in for the two sites.
    #[tokio::test]
    async fn replicated_edits_with_the_same_time_leave_the_same_config_on_both_sites() {
        use crate::bucket::metadata::{BUCKET_QUOTA_CONFIG_FILE, SWIFT_TAGGING_MARKER};

        async fn store(sys: &Arc<RwLock<BucketMetadataSys>>, bucket: &str, config_file: &str, data: &str, at: OffsetDateTime) {
            let stamp = if data.is_empty() {
                delete_with_sys_expected(sys.clone(), bucket, config_file, None, Some(at)).await
            } else {
                update_with_sys_expected(sys.clone(), bucket, config_file, data.as_bytes().to_vec(), None, Some(at)).await
            };
            assert_eq!(stamp.expect("edit should be settled"), at);
        }

        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sites = ["same-time-first", "same-time-second"];
        for dir in &dirs {
            for site in sites {
                std::fs::create_dir_all(dir.path().join(site)).expect("bucket volume should be created");
            }
        }
        let sys = Arc::new(RwLock::new(BucketMetadataSys::new(ecstore)));

        let policy = |sid: &str| {
            format!(
                r#"{{ "Version": "2012-10-17", "Statement": [ {{ "Sid": "{sid}", "Effect": "Allow", "Principal": "*", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::same-time/*"] }} ] }}"#
            )
        };
        let parsed = |json: String| serde_json::from_str::<serde_json::Value>(&json).expect("JSON").to_string();
        let tags = |swift: &str, value: &str| {
            format!("<Tagging><TagSet>{swift}<Tag><Key>w</Key><Value>{value}</Value></Tag></TagSet></Tagging>")
        };
        let swift = format!("<Tag><Key>{SWIFT_TAGGING_MARKER}</Key><Value>1</Value></Tag>");
        let versioning = |status: &str| format!("<VersioningConfiguration><Status>{status}</Status></VersioningConfiguration>");
        // The config, the edit of each site as stored there, and as sent to the other site. The last column holds what tells the
        // two edits apart.
        let cases = [
            (
                BUCKET_POLICY_CONFIG,
                [policy("one"), policy("two")],
                [parsed(policy("one")), parsed(policy("two"))],
                ["one", "two"],
            ),
            (
                BUCKET_QUOTA_CONFIG_FILE,
                [r#"{ "quota": 1001 }"#.to_owned(), r#"{ "quota": 1002 }"#.to_owned()],
                [r#"{"quota":1001}"#.to_owned(), r#"{"quota":1002}"#.to_owned()],
                ["1001", "1002"],
            ),
            (
                BUCKET_VERSIONING_CONFIG,
                [versioning("Enabled"), versioning("Suspended")],
                [versioning("Enabled"), versioning("Suspended")],
                ["Enabled", "Suspended"],
            ),
            (
                BUCKET_TAGGING_CONFIG,
                [tags("", "one"), tags("", "two")],
                [tags("", "one"), tags("", "two")],
                ["one", "two"],
            ),
            (
                BUCKET_TAGGING_CONFIG,
                [tags(&swift, "one"), tags(&swift, "two")],
                [tags("", "one"), tags("", "two")],
                ["one", "two"],
            ),
            (
                BUCKET_TAGGING_CONFIG,
                [tags("", "one"), String::new()],
                [tags("", "one"), String::new()],
                ["one", "two"],
            ),
        ];
        let mut at = OffsetDateTime::now_utc() - Duration::from_secs(60);
        for (config_file, own, sent, marks) in cases {
            at += Duration::from_secs(1);
            for (site, (edit, received)) in sites.iter().zip(own.iter().zip(sent.iter().rev())) {
                store(&sys, site, config_file, edit, at).await;
                store(&sys, site, config_file, received, at).await;
            }
            let metadata_sys = sys.read().await.clone();
            let mut kept = Vec::new();
            for site in sites {
                let metadata = metadata_sys.get_config_from_disk(site).await.expect("reload from disk");
                let (data, stored_at) = metadata.replicated_config(config_file).expect("replicated config");
                assert_eq!(stored_at, at, "{config_file} {marks:?}");
                let data = String::from_utf8_lossy(data).into_owned();
                kept.push(marks.map(|mark| data.contains(mark)));
            }
            assert_eq!(kept[0], kept[1], "{config_file}: the sites disagree about {marks:?}");
            assert_eq!(kept[0].iter().filter(|held| **held).count(), 1, "{config_file} {marks:?}");
        }
    }

    #[test]
    fn a_config_that_cannot_be_read_never_wins_over_one_with_the_same_time() {
        for (config_file, unreadable, readable) in [
            (BUCKET_POLICY_CONFIG, "~", r#"{"Version":"2012-10-17","Statement":[]}"#),
            (
                BUCKET_TAGGING_CONFIG,
                "~",
                "<Tagging><TagSet><Tag><Key>w</Key><Value>a</Value></Tag></TagSet></Tagging>",
            ),
        ] {
            let [unreadable, removed, readable] =
                [unreadable, "", readable].map(|data| replicated_config_rank(config_file, data.as_bytes()));
            assert!(unreadable < removed && removed < readable, "{config_file}");
        }
    }

    /// The load and the persisted write share one write guard, so concurrent
    /// rewrites of the same config compose instead of clobbering each other.
    /// Moving the load outside that guard loses all but the last tag.
    #[tokio::test]
    async fn concurrent_update_config_with_calls_do_not_lose_writes() {
        use crate::bucket::metadata::BUCKET_TAGGING_CONFIG;
        use rustfs_gateway_types::cors_tagging::PersistedTag as Tag;

        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = Arc::new(RwLock::new(BucketMetadataSys::new(ecstore)));

        let bucket = "swift-tagging-concurrent";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("bucket volume should be created");
        }
        sys.read()
            .await
            .persist_new_and_set(BucketMetadata::new(bucket))
            .await
            .expect("initial metadata should persist");

        const WRITERS: usize = 8;
        let mut handles = Vec::with_capacity(WRITERS);
        for idx in 0..WRITERS {
            let sys = sys.clone();
            handles.push(tokio::spawn(async move {
                sys.write()
                    .await
                    .update_config_with(bucket, BUCKET_TAGGING_CONFIG, move |bm| {
                        // Each writer merges its own tag onto whatever is
                        // currently persisted — the Swift rewrite shape.
                        let mut tagging = bm.tagging_config.clone().unwrap_or_else(|| Tagging { tag_set: vec![] });
                        tagging.tag_set.push(Tag {
                            key: Some(format!("swift-meta-key{idx}")),
                            value: Some(idx.to_string()),
                        });
                        crate::bucket::utils::serialize::<Tagging>(&tagging).map_err(|e| Error::other(e.to_string()))
                    })
                    .await
            }));
        }

        for handle in handles {
            handle
                .await
                .expect("writer task should join")
                .expect("rewrite should persist");
        }

        let (tags, _) = sys
            .read()
            .await
            .get_tagging_config(bucket)
            .await
            .expect("tagging should be readable");
        assert_eq!(tags.tag_set.len(), WRITERS, "every concurrent rewrite must survive: {tags:?}");
    }

    #[tokio::test]
    async fn notification_snapshots_follow_periodic_refresh_after_lost_peer_signals() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        let writer = BucketMetadataSys::new(store.clone());
        let peer = Arc::new(RwLock::new(BucketMetadataSys::new(store.clone())));
        let bucket = "notification-periodic-snapshots";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("create empty fixture bucket");
        }
        let mut original = BucketMetadata::new(bucket);
        original.notification_config_xml = concat!(
            "<NotificationConfiguration><QueueConfiguration><Event>s3:ObjectCreated:Put</Event>",
            "<Queue>arn:rustfs:sqs:us-east-1:inert:webhook</Queue></QueueConfiguration></NotificationConfiguration>"
        )
        .as_bytes()
        .to_vec();
        original.parse_all_configs().expect("parse inert subscription");
        writer
            .persist_new_and_set(original)
            .await
            .expect("persist initial subscription");
        peer.read().await.reload_from_store(bucket).await.expect("prime peer cache");
        let old = peer.read().await.get(bucket).await.expect("cached original snapshot");

        let mut removed = (*old).clone();
        removed.notification_config_xml = b"<NotificationConfiguration/>".to_vec();
        removed.parse_all_configs().expect("parse removed subscription");
        writer
            .persist_new_and_set(removed)
            .await
            .expect("persist removal without peer callback");
        assert!(Arc::ptr_eq(&old, &peer.read().await.get(bucket).await.expect("peer remains stale")));

        // Exercise the timer's actual one-pass entry point, not the peer RPC.
        refresh_buckets_metadata_once(peer.clone()).await;
        let snapshots = peer.read().await.cached_metadata().await;
        assert_eq!(snapshots.len(), 1);
        assert!(!Arc::ptr_eq(&old, &snapshots[0]));
        assert_eq!(old.bucket_incarnation_id, snapshots[0].bucket_incarnation_id);
        assert_eq!(snapshots[0].notification_config_xml, b"<NotificationConfiguration/>");
        assert!(
            snapshots[0]
                .notification_config
                .as_ref()
                .expect("parsed removal")
                .behavior()
                .queue_routes
                .is_empty()
        );

        for dir in &dirs {
            std::fs::remove_dir(dir.path().join(bucket)).expect("remove empty fixture bucket without peer callback");
        }
        refresh_buckets_metadata_once(peer.clone()).await;
        assert!(peer.read().await.cached_metadata().await.is_empty());
        assert!(peer.read().await.get(bucket).await.is_err());
    }

    /// Pins the peer reload-notification contract (`reload_from_store`, the
    /// LoadBucketMetadata RPC path): only metadata actually read from
    /// persisted storage enters the cache. A load miss errors out and leaves
    /// the cache untouched — it must neither install a fabricated default
    /// for an unknown bucket nor replace an existing entry, since a
    /// transient ConfigNotFound during the notification would otherwise
    /// downgrade a lock-enabled bucket to an authoritative "no Object Lock"
    /// default and disable the batch-delete retention gate on this peer.
    #[tokio::test]
    async fn peer_reload_never_caches_fabricated_defaults_as_authoritative() {
        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore.clone());

        // (a) Miss with no cached entry: the reload fails and installs nothing.
        let err = sys
            .reload_from_store("reload-bucket")
            .await
            .expect_err("a reload miss must be reported to the notifying peer");
        assert!(
            err.to_string().contains("no persisted bucket metadata readable"),
            "the miss must surface through the dedicated non-persisted branch, got: {err}"
        );
        assert!(
            sys.get("reload-bucket").await.is_err(),
            "a reload miss must not install a fabricated default"
        );

        // (b) Miss with an existing entry: the reload fails and the entry
        // (standing in for a lock-enabled bucket's metadata) survives intact.
        let mut kept = BucketMetadata::new("reload-bucket");
        kept.object_lock_config_xml = b"<ObjectLockConfiguration/>".to_vec();
        sys.set("reload-bucket".to_string(), Arc::new(kept)).await;
        assert!(sys.reload_from_store("reload-bucket").await.is_err());
        let cached = sys
            .get("reload-bucket")
            .await
            .expect("existing entry must survive a reload miss");
        assert_eq!(
            cached.object_lock_config_xml,
            b"<ObjectLockConfiguration/>".to_vec(),
            "a reload miss must not replace the cached entry with a fabricated default"
        );
        sys.reload_after_quota_migration("reload-bucket")
            .await
            .expect("quota recovery can invalidate a confirmed missing bucket");
        assert!(sys.get("reload-bucket").await.is_err());

        // (c) Persisted metadata reloads over a stale cached entry: the
        // reload converges the cache to disk truth.
        let mut persisted = BucketMetadata::new("reload-bucket");
        persisted.policy_config_json = b"persisted-marker".to_vec();
        let lock_config = ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: None,
        };
        persisted
            .update_config(
                crate::bucket::metadata::OBJECT_LOCK_CONFIG,
                crate::bucket::utils::serialize(&lock_config).unwrap(),
            )
            .unwrap();
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join("reload-bucket")).expect("physical bucket should exist before reload");
        }
        let persisted_incarnation = persisted.bucket_incarnation_id;
        sys.persist_new_and_set(persisted).await.expect("metadata should persist");
        let mut stale = BucketMetadata::new("reload-bucket");
        stale.policy_config_json = b"stale-cache-marker".to_vec();
        sys.set("reload-bucket".to_string(), Arc::new(stale)).await;
        sys.reload_from_store("reload-bucket")
            .await
            .expect("persisted metadata should reload");
        let cached = sys
            .get("reload-bucket")
            .await
            .expect("reloaded persisted metadata must be cached");
        assert_eq!(
            cached.policy_config_json,
            b"persisted-marker".to_vec(),
            "a reload must converge the cache to the persisted disk state"
        );
        assert_eq!(
            cached.bucket_incarnation_id, persisted_incarnation,
            "peer reload must publish the persisted bucket incarnation"
        );
        assert!(matches!(
            sys.get_object_lock_config_state("reload-bucket").await.unwrap(),
            ObjectLockConfigState::Configured { .. }
        ));
    }

    /// Two metadata systems over one backing store: the in-process stand-in
    /// for two nodes. They share no `RwLock`, so nothing but the transaction
    /// lock can serialize them — exactly the cross-node case.
    async fn two_nodes_over_one_store() -> (Vec<tempfile::TempDir>, Arc<RwLock<BucketMetadataSys>>, Arc<RwLock<BucketMetadataSys>>)
    {
        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let node_a = Arc::new(RwLock::new(BucketMetadataSys::new(ecstore.clone())));
        let node_b = Arc::new(RwLock::new(BucketMetadataSys::new(ecstore)));
        (dirs, node_a, node_b)
    }

    #[tokio::test]
    #[serial]
    async fn disk_incarnation_read_detects_stale_cache_until_peer_reload() {
        let (dirs, node_a, node_b) = two_nodes_over_one_store().await;
        let bucket = "cross-node-incarnation-refresh";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).unwrap();
        }

        let old = BucketMetadata::new(bucket);
        let old_incarnation = old.bucket_incarnation_id;
        node_a.read().await.persist_new_and_set(old).await.unwrap();

        let replacement = BucketMetadata::new(bucket);
        let replacement_incarnation = replacement.bucket_incarnation_id;
        assert_ne!(old_incarnation, replacement_incarnation);
        node_b.read().await.persist_new_and_set(replacement).await.unwrap();

        let node_a_sys = node_a.read().await.clone();

        assert_eq!(
            node_a_sys.get(bucket).await.unwrap().bucket_incarnation_id,
            old_incarnation,
            "node A should start with the predecessor incarnation cached"
        );
        assert_eq!(
            node_a_sys.get_bucket_incarnation_id_from_disk(bucket).await.unwrap(),
            replacement_incarnation,
            "commit-time incarnation validation must use persisted authority"
        );
        assert_eq!(
            node_a_sys.get(bucket).await.unwrap().bucket_incarnation_id,
            old_incarnation,
            "an incarnation-only read must not publish a partial metadata snapshot"
        );
        node_a_sys.reload_from_store(bucket).await.unwrap();
        assert_eq!(
            node_a_sys.get(bucket).await.unwrap().bucket_incarnation_id,
            replacement_incarnation,
            "peer reload must converge the complete cached metadata snapshot"
        );
    }

    #[tokio::test]
    #[serial]
    async fn metrics_quota_batch_reads_cache_and_falls_back_to_persisted_limits() {
        use std::sync::atomic::Ordering;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let cold = "metrics-quota-cold";
        store
            .make_bucket(cold, &MakeBucketOptions::default())
            .await
            .expect("create cold quota fixture");
        let incarnation = store
            .bucket_incarnation_id_from_disk(cold)
            .await
            .expect("read cold bucket incarnation");
        store
            .update_bucket_metadata_config_for_incarnation_validated(
                cold,
                "quota.json",
                br#"{"quota":4096}"#.to_vec(),
                incarnation,
                || Ok(()),
            )
            .await
            .expect("persist cold quota fixture");

        let sys = BucketMetadataSys::new(store.clone());
        let warm = "metrics-quota-warm";
        let mut cached = BucketMetadata::new(warm);
        cached.quota_config = Some(BucketQuota::new(Some(2048)));
        let invalid = "metrics-quota-invalid";
        let mut malformed = BucketMetadata::new(invalid);
        malformed.quota_config_json = b"{not-json".to_vec();
        sys.metadata_map.write().await.extend([
            (warm.to_string(), Arc::new(cached)),
            (invalid.to_string(), Arc::new(malformed)),
        ]);

        let buckets = [cold, warm, invalid, warm];
        assert_eq!(
            sys.quota_limits_for_metrics(buckets.into_iter(), None).await,
            Some(vec![4096, 2048, 0, 2048])
        );
        assert_eq!(sys.lazy_disk_loads.load(Ordering::Relaxed), 1);
        assert_eq!(
            sys.quota_limits_for_metrics(buckets.into_iter(), None).await,
            Some(vec![4096, 2048, 0, 2048])
        );
        assert_eq!(
            sys.quota_limits_for_metrics(std::iter::repeat_n(warm, 257), None).await,
            Some(vec![2048; 257]),
        );
        assert_eq!(sys.lazy_disk_loads.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    #[serial]
    async fn expired_metrics_quota_batch_drains_admitted_reads_without_starting_more() {
        use std::sync::atomic::Ordering;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(store.clone());
        let names = ["expired-q1", "expired-q2", "expired-q3", "expired-q4", "expired-q5"];
        let mut guards = Vec::new();
        for name in &names[..4] {
            guards.push(sys.lazy_load_lock(name).lock_owned().await);
        }

        tokio::time::pause();
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut batch = std::pin::pin!(sys.quota_limits_for_metrics(names.into_iter(), Some(deadline)));
        assert!(futures::poll!(&mut batch).is_pending());
        tokio::time::advance(Duration::from_secs(2)).await;
        // The deadline alone cannot cancel a read holding or awaiting a metadata lock.
        assert!(futures::poll!(&mut batch).is_pending());
        assert_eq!(sys.lazy_disk_loads.load(Ordering::Relaxed), 0);
        drop(guards);
        tokio::time::resume();

        assert_eq!(batch.await, None);
        assert_eq!(sys.lazy_disk_loads.load(Ordering::Relaxed), 4);
        assert_eq!(sys.quota_limits_for_metrics([names[4]].into_iter(), Some(deadline)).await, None,);
        assert_eq!(sys.lazy_disk_loads.load(Ordering::Relaxed), 4);
    }

    #[tokio::test]
    #[serial]
    async fn validated_config_update_rejects_a_different_bucket_incarnation() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "catalog-cleanup-incarnation";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("read bucket incarnation");
        let called = std::sync::atomic::AtomicBool::new(false);
        let result = store
            .update_bucket_metadata_config_for_incarnation_validated(
                bucket,
                "quota.json",
                br#"{"quota":1}"#.to_vec(),
                Uuid::new_v4(),
                || {
                    called.store(true, std::sync::atomic::Ordering::SeqCst);
                    Ok(())
                },
            )
            .await;
        assert!(matches!(result, Err(Error::BucketNotFound(name)) if name == bucket));
        assert!(
            !called.load(std::sync::atomic::Ordering::SeqCst),
            "incarnation must be checked before the external fence"
        );
        let (metadata, _) = get_config_from_disk_with_presence_in(&store.ctx, bucket)
            .await
            .expect("read unchanged bucket metadata");
        assert!(
            metadata.quota_config_json.is_empty(),
            "a stale cleanup must not modify the replacement bucket"
        );
        store
            .update_bucket_metadata_config_for_incarnation_validated(
                bucket,
                "quota.json",
                br#"{"quota":1}"#.to_vec(),
                incarnation,
                || Ok(()),
            )
            .await
            .expect("the current incarnation permits the validated update");
        let (metadata, _) = get_config_from_disk_with_presence_in(&store.ctx, bucket)
            .await
            .expect("read updated bucket metadata");
        assert_eq!(metadata.quota_config_json, br#"{"quota":1}"#);
    }

    #[tokio::test]
    #[serial]
    async fn quota_admission_rejects_stale_cached_no_quota() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let sys = bucket_metadata_sys_of(&store.ctx).expect("scoped metadata system");
        let bucket = "stale-no-quota-admission";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let (stale, _) = sys.read().await.get_config(bucket).await.expect("cache initial metadata");
        store
            .update_bucket_metadata_config(bucket, "quota.json", br#"{"quota":1}"#.to_vec())
            .await
            .expect("publish quota to authoritative storage");
        // Model a peer that has not received the newer configuration snapshot.
        sys.read().await.set(bucket.to_owned(), stale).await;
        assert!(
            get_cached_quota_config_and_incarnation_in(&store.ctx, bucket)
                .await
                .expect("read stale cache")
                .expect("cached bucket identity")
                .quota
                .is_none()
        );

        temp_env::async_with_vars([("RUSTFS_QUOTA_BEGIN_SAFE_NO_QUOTA_CACHE_FAST_PATH", Some("true"))], async {
            let error = crate::bucket::quota::reservation::begin(&store.ctx, bucket, "object", &ObjectOptions::default(), 0, 0)
                .await
                .err()
                .expect("persisted quota must reject admission without its snapshot");
            assert!(matches!(error, Error::PartMissingOrCorrupt), "{error:?}");
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn peer_reload_clears_negative_cache_after_remote_bucket_creation() {
        let (dirs, node_a, node_b) = two_nodes_over_one_store().await;
        let bucket = "cross-node-negative-cache-refresh";
        let node_b_sys = node_b.read().await.clone();

        assert_eq!(
            node_b_sys.get_bucket_incarnation_id(bucket).await.unwrap_err(),
            Error::BucketNotFound(bucket.to_string()),
            "the probe must populate node B's missing-bucket cache"
        );

        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("physical bucket should exist before creation metadata");
        }
        let created = BucketMetadata::new(bucket);
        let created_incarnation = created.bucket_incarnation_id;
        node_a
            .read()
            .await
            .persist_new_and_set(created)
            .await
            .expect("node A should publish the created bucket metadata");

        node_b_sys
            .reload_from_store(bucket)
            .await
            .expect("peer reload should clear the stale negative cache");
        assert_eq!(
            node_b_sys.get_bucket_incarnation_id(bucket).await.unwrap(),
            created_incarnation,
            "node B should resolve the newly created bucket immediately"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn peer_delete_clears_metadata_for_absent_bucket() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let sys = bucket_metadata_sys_of(&store.ctx).expect("metadata owner");
        let bucket = "peer-delete-absent-bucket";

        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("initial bucket creation");
        let cached = sys.read().await.get(bucket).await.expect("initial cached metadata");
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("bucket deletion");

        // Model a peer that still caches the metadata after the physical delete.
        sys.read().await.set(bucket.to_string(), cached).await;
        assert!(
            remove_bucket_metadata_if_absent(store.clone(), bucket)
                .await
                .expect("conditional peer delete"),
            "the peer must evict the deleted bucket's cached metadata"
        );
        let sys = sys.read().await;
        assert!(matches!(sys.get(bucket).await, Err(Error::ConfigNotFound)));
        assert_eq!(
            sys.get_bucket_incarnation_id(bucket)
                .await
                .expect_err("deleted bucket lookup"),
            Error::BucketNotFound(bucket.to_string()),
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn delayed_peer_delete_preserves_recreated_bucket_metadata() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let sys = bucket_metadata_sys_of(&store.ctx).expect("metadata owner");
        let bucket = "delayed-peer-delete-recreated-bucket";

        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("initial bucket creation");
        let old_incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("old incarnation");
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("bucket deletion");
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket recreation");
        let new_incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("new incarnation");
        assert_ne!(old_incarnation, new_incarnation);

        let removed = remove_bucket_metadata_if_absent(store.clone(), bucket)
            .await
            .expect("conditional peer delete");
        assert!(!removed, "a delayed delete must not remove metadata for a live recreated bucket");
        assert_eq!(
            sys.read()
                .await
                .get(bucket)
                .await
                .expect("recreated metadata should remain cached")
                .bucket_incarnation_id,
            new_incarnation,
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn stale_config_request_cannot_mutate_a_recreated_bucket() {
        use crate::bucket::metadata::BUCKET_TAGGING_CONFIG;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let sys = bucket_metadata_sys_of(&store.ctx).unwrap();
        let bucket = "stale-config-request";

        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        let old_incarnation = store.bucket_incarnation_id_from_disk(bucket).await.unwrap();
        store.delete_bucket(bucket, &DeleteBucketOptions::default()).await.unwrap();
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        let new_incarnation = store.bucket_incarnation_id_from_disk(bucket).await.unwrap();
        assert_ne!(old_incarnation, new_incarnation);

        let err = update_with_sys_expected(
            sys.clone(),
            bucket,
            BUCKET_TAGGING_CONFIG,
            b"<Tagging/>".to_vec(),
            Some(old_incarnation),
            None,
        )
        .await
        .expect_err("a request authorized for the deleted incarnation must fail closed");
        assert!(matches!(err, Error::BucketNotFound(name) if name == bucket));

        let persisted = sys.read().await.get_config_from_disk(bucket).await.unwrap();
        assert_eq!(persisted.bucket_incarnation_id, new_incarnation);
        assert!(persisted.tagging_config_xml.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn bucket_delete_waits_for_config_mutation_fence() {
        use crate::bucket::metadata::BUCKET_TAGGING_CONFIG;
        use rustfs_gateway_types::cors_tagging::PersistedTag as Tag;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let sys = bucket_metadata_sys_of(&store.ctx).unwrap();
        let bucket = "delete-vs-config-mutation";
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();

        let guard = acquire_config_write_guard(sys.clone(), bucket).await.unwrap();
        let delete = tokio::spawn({
            let store = store.clone();
            async move { store.delete_bucket(bucket, &DeleteBucketOptions::default()).await }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!delete.is_finished(), "DeleteBucket must wait for the config mutation lifecycle fence");

        let tagging = crate::bucket::utils::serialize(&Tagging {
            tag_set: vec![Tag {
                key: Some("generation".to_string()),
                value: Some("old".to_string()),
            }],
        })
        .unwrap();
        update_under_config_write_guard(sys, &guard, BUCKET_TAGGING_CONFIG, tagging, None)
            .await
            .unwrap();
        assert!(!delete.is_finished());
        drop(guard);

        timeout(Duration::from_secs(10), delete)
            .await
            .expect("DeleteBucket should resume after the config fence is released")
            .expect("DeleteBucket task should join")
            .expect("DeleteBucket should succeed");
    }

    #[test]
    fn listing_snapshot_requires_an_ordinary_verified_bucket_and_isolates_versioning_failure() {
        let mut metadata = BucketMetadata::new("listing-bucket");
        metadata.bucket_incarnation_id = Uuid::new_v4();
        metadata.bucket_incarnation_sidecar = false;
        assert!(listing_snapshot(&metadata, false).is_err());
        metadata.bucket_incarnation_sidecar = true;
        assert!(listing_snapshot(&metadata, true).unwrap().versioning.unwrap().is_none());
        for status in ["Enabled", "Suspended"] {
            metadata.versioning_config_xml =
                format!("<VersioningConfiguration><Status>{status}</Status></VersioningConfiguration>").into_bytes();
            metadata.parse_admission_configs();
            assert!(metadata.versioning_config.is_none());
            let configured = listing_snapshot(&metadata, true).unwrap().versioning.unwrap().unwrap();
            assert_eq!(configured.status.as_deref(), Some(status));
            assert!(listing_snapshot(&metadata, false).unwrap().versioning.unwrap().is_none());
        }
        metadata.versioning_config_xml = b"bad".to_vec();
        assert!(listing_snapshot(&metadata, true).unwrap().versioning.is_err());
        let unrequested = listing_snapshot(&metadata, false).unwrap();
        assert!(unrequested.versioning.unwrap().is_none());
        assert_eq!(unrequested.bucket_incarnation, metadata.bucket_incarnation_id);
        metadata
            .update_config(
                crate::bucket::metadata::BUCKET_ENGINE_CONFIG,
                br#"{"engine":"kv-cache","config_version":1,"config":{}}"#.to_vec(),
            )
            .unwrap();
        assert!(listing_snapshot(&metadata, false).is_err());
    }

    #[tokio::test]
    #[serial]
    async fn quota_snapshot_reuses_same_name_owner_and_rereads_disk_authority() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "quota-same-name-owner";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("quota fixture bucket");
        let snapshot = store
            .object_lock_config_snapshot(bucket)
            .await
            .expect("guarded Object Lock snapshot");
        let incarnation = store.bucket_incarnation_id(bucket).await.expect("fixture incarnation");
        let transaction_guard = snapshot
            .metadata_transaction_guard_for(store.id, bucket, Some(incarnation))
            .expect("snapshot's actual transaction guard");
        let expected = get_quota_config_and_incarnation_from_disk_for_options_in(
            &store.ctx,
            bucket,
            &ObjectOptions::default(),
            &transaction_guard,
        )
        .await
        .expect("a reader without a snapshot must retain the ordinary namespace path");

        let sys = bucket_metadata_sys_of(&store.ctx).expect("fixture metadata system");
        let sys = sys.read().await.clone();
        let mut stale = (*sys.get(bucket).await.expect("cached fixture metadata")).clone();
        let metadata_path = stale.save_file_path();
        stale.quota_config = Some(BucketQuota {
            quota: Some(123),
            ..Default::default()
        });
        sys.set(bucket.to_string(), Arc::new(stale)).await;
        let namespace = store.new_ns_lock(bucket, bucket).await.expect("same-name object namespace");
        let _owner = namespace
            .get_write_lock(crate::set_disk::get_lock_acquire_timeout())
            .await
            .expect("same-name object write owner");
        let opts = ObjectOptions {
            object_lock_config_snapshot: Some(snapshot),
            expected_bucket_incarnation_id: Some(incarnation),
            ..Default::default()
        };
        assert_eq!(
            get_quota_config_and_incarnation_from_disk_for_options_in(&store.ctx, bucket, &opts, &transaction_guard)
                .await
                .expect("quota disk read must reuse the held lifecycle and transaction fences"),
            expected,
            "the cached quota must not replace disk authority"
        );

        crate::config::com::save_config_with_opts(
            store.clone(),
            &metadata_path,
            b"corrupt bucket metadata".to_vec(),
            &ObjectOptions {
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("inject committed metadata corruption");
        assert!(
            get_quota_config_and_incarnation_from_disk_for_options_in(&store.ctx, bucket, &opts, &transaction_guard)
                .await
                .is_err(),
            "a valid snapshot must not hide corrupt disk metadata"
        );
        crate::config::com::delete_config(store.clone(), &metadata_path)
            .await
            .expect("remove the persisted metadata while retaining its sidecar");
        assert!(
            get_quota_config_and_incarnation_from_disk_for_options_in(&store.ctx, bucket, &opts, &transaction_guard)
                .await
                .is_err(),
            "a valid snapshot must not promote fabricated metadata to authority"
        );
    }

    #[tokio::test]
    #[serial]
    async fn quota_snapshot_rejects_wrong_scope_incarnation_and_transaction_guard() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "quota-snapshot-scope";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("quota fixture bucket");
        let incarnation = store.bucket_incarnation_id(bucket).await.expect("fixture incarnation");
        let snapshot = store
            .object_lock_config_snapshot(bucket)
            .await
            .expect("guarded Object Lock snapshot");
        let transaction_guard = snapshot
            .metadata_transaction_guard_for(store.id, bucket, Some(incarnation))
            .expect("snapshot's actual transaction guard");
        let mut opts = ObjectOptions {
            object_lock_config_snapshot: Some(snapshot),
            expected_bucket_incarnation_id: Some(incarnation),
            ..Default::default()
        };
        assert!(
            get_quota_config_and_incarnation_from_disk_for_options_in(&store.ctx, "another-bucket", &opts, &transaction_guard)
                .await
                .is_err()
        );
        opts.expected_bucket_incarnation_id = Some(Uuid::new_v4());
        assert!(
            get_quota_config_and_incarnation_from_disk_for_options_in(&store.ctx, bucket, &opts, &transaction_guard)
                .await
                .is_err()
        );
        opts.expected_bucket_incarnation_id = Some(incarnation);
        let other_guard = Arc::new(
            acquire_bucket_metadata_transaction_read_lock_in(&store.ctx, bucket)
                .await
                .expect("distinct real transaction read guard"),
        );
        assert!(
            get_quota_config_and_incarnation_from_disk_for_options_in(&store.ctx, bucket, &opts, &other_guard)
                .await
                .is_err(),
            "the same namespace key does not prove that this is the snapshot's actual guard"
        );
        let (_other_dirs, other_store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(other_store.clone(), Vec::new()).await;
        assert!(
            get_quota_config_and_incarnation_from_disk_for_options_in(&other_store.ctx, bucket, &opts, &transaction_guard)
                .await
                .is_err()
        );
        opts.object_lock_config_snapshot = Some(Arc::new(crate::object_api::ObjectLockConfigSnapshot::new(
            ObjectLockConfigState::ConfirmedAbsent,
        )));
        assert!(
            get_quota_config_and_incarnation_from_disk_for_options_in(&store.ctx, bucket, &opts, &transaction_guard)
                .await
                .is_err(),
            "an unguarded snapshot must not authorize namespace reuse"
        );
    }

    #[tokio::test]
    #[serial]
    async fn quota_snapshot_rejects_lifecycle_loss_during_read_and_changed_disk_incarnation() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "quota-snapshot-loss";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("quota fixture bucket");
        let sys = bucket_metadata_sys_of(&store.ctx).expect("fixture metadata system");
        let sys = sys.read().await.clone();
        let mut metadata = (*sys.get(bucket).await.expect("fixture metadata")).clone();
        let incarnation = metadata.bucket_incarnation_id;
        let _lifecycle_guard = store
            .acquire_bucket_lifecycle_read_lock(bucket)
            .await
            .expect("real lifecycle owner");
        let transaction_guard = Arc::new(
            acquire_bucket_metadata_transaction_read_lock_in(&store.ctx, bucket)
                .await
                .expect("real metadata transaction owner"),
        );
        let (lifecycle_fence, lost) = crate::object_api::NamespaceLockFence::loss_handle_for_test();
        let snapshot = crate::object_api::ObjectLockConfigSnapshot::for_store_bucket_under_lifecycle_fence(
            store.id,
            bucket,
            incarnation,
            metadata.object_lock_config_updated_at,
            ObjectLockConfigState::ConfirmedAbsent,
            lifecycle_fence,
            Arc::clone(&transaction_guard),
        );
        let opts = ObjectOptions {
            object_lock_config_snapshot: Some(Arc::new(snapshot)),
            expected_bucket_incarnation_id: Some(incarnation),
            ..Default::default()
        };
        let mut read = Box::pin(get_quota_config_and_incarnation_from_disk_for_options_in(
            &store.ctx,
            bucket,
            &opts,
            &transaction_guard,
        ));
        assert!(
            futures::poll!(read.as_mut()).is_pending(),
            "the authoritative disk read must be in flight"
        );
        lost.store(true, std::sync::atomic::Ordering::Release);
        assert!(read.await.is_err(), "a lifecycle fence lost during the disk read must reject its result");

        let snapshot = store
            .object_lock_config_snapshot(bucket)
            .await
            .expect("fresh guarded snapshot");
        let transaction_guard = snapshot
            .metadata_transaction_guard_for(store.id, bucket, Some(incarnation))
            .expect("snapshot's actual transaction guard");
        let opts = ObjectOptions {
            object_lock_config_snapshot: Some(snapshot),
            expected_bucket_incarnation_id: Some(incarnation),
            ..Default::default()
        };
        metadata.bucket_incarnation_id = Uuid::new_v4();
        save_bucket_incarnation(store.clone(), bucket, metadata.bucket_incarnation_id)
            .await
            .expect("inject a new disk incarnation");
        metadata
            .save_with_store_committed(store.clone())
            .await
            .expect("persist its matching metadata blob");
        assert!(
            get_quota_config_and_incarnation_from_disk_for_options_in(&store.ctx, bucket, &opts, &transaction_guard)
                .await
                .is_err(),
            "a matching sidecar and blob from another incarnation must not reuse the old snapshot"
        );
    }

    /// Writers on different nodes updating *different* config files of one
    /// bucket must both survive. Each rewrites the whole metadata blob, so
    /// without a lock spanning the read-modify-write the later save carries
    /// the earlier writer's field back to its pre-update value — losing an
    /// orthogonal config while both clients were told the write succeeded.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn concurrent_config_writes_from_separate_nodes_do_not_lose_writes() {
        use crate::bucket::metadata::{BUCKET_POLICY_CONFIG, BUCKET_TAGGING_CONFIG};

        let (dirs, node_a, node_b) = two_nodes_over_one_store().await;
        let bucket = "cross-node-config-writes";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("bucket volume should be created");
        }
        node_a
            .read()
            .await
            .persist_new_and_set(BucketMetadata::new(bucket))
            .await
            .expect("initial metadata should persist");

        // Several rounds: a single pass can serialize by luck, but a lost
        // update only needs one interleaving to show up.
        const ROUNDS: usize = 8;
        for round in 0..ROUNDS {
            let tagging =
                format!("<Tagging><TagSet><Tag><Key>round</Key><Value>{round}</Value></Tag></TagSet></Tagging>").into_bytes();
            let policy = format!(r#"{{"Version":"2012-10-17","Round":{round}}}"#).into_bytes();

            let start = Arc::new(tokio::sync::Barrier::new(2));
            let tagging_writer = {
                let (node, start, tagging) = (node_a.clone(), start.clone(), tagging.clone());
                tokio::spawn(async move {
                    start.wait().await;
                    update_with_sys(node, bucket, BUCKET_TAGGING_CONFIG, tagging).await
                })
            };
            let policy_writer = {
                let (node, start, policy) = (node_b.clone(), start.clone(), policy.clone());
                tokio::spawn(async move {
                    start.wait().await;
                    update_with_sys(node, bucket, BUCKET_POLICY_CONFIG, policy).await
                })
            };

            tagging_writer
                .await
                .expect("tagging writer should join")
                .expect("tagging update should succeed");
            policy_writer
                .await
                .expect("policy writer should join")
                .expect("policy update should succeed");

            // Disk truth, not either node's cache: the losing write is the one
            // that never reached the metadata file.
            let persisted = node_a
                .read()
                .await
                .get_config_from_disk(bucket)
                .await
                .expect("metadata should load from disk");
            assert_eq!(
                persisted.tagging_config_xml, tagging,
                "round {round}: the policy write clobbered the concurrent tagging write"
            );
            assert_eq!(
                persisted.policy_config_json, policy,
                "round {round}: the tagging write clobbered the concurrent policy write"
            );
        }
    }

    /// The guard has to cover the load as well as the save. If it were taken
    /// only around the save, a second node could load between the two and
    /// still overwrite with pre-update state.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn bucket_metadata_transaction_lock_blocks_a_concurrent_config_write() {
        use crate::bucket::metadata::BUCKET_TAGGING_CONFIG;

        let (dirs, node_a, node_b) = two_nodes_over_one_store().await;
        let bucket = "cross-node-transaction-lock";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("bucket volume should be created");
        }
        node_a
            .read()
            .await
            .persist_new_and_set(BucketMetadata::new(bucket))
            .await
            .expect("initial metadata should persist");

        let held = acquire_transaction_lock_with_sys(&node_a, bucket)
            .await
            .expect("transaction lock should be acquirable");

        let blocked = tokio::spawn({
            let node_b = node_b.clone();
            async move { update_with_sys(node_b, bucket, BUCKET_TAGGING_CONFIG, b"<Tagging><TagSet/></Tagging>".to_vec()).await }
        });

        // Long enough for the write to have finished had it not waited: the
        // whole read-modify-write against temp disks is far quicker than this.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            !blocked.is_finished(),
            "a config write must not proceed while another node holds the bucket's transaction lock"
        );

        drop(held);

        let updated = timeout(Duration::from_secs(10), blocked)
            .await
            .expect("the blocked write should proceed once the lock is released")
            .expect("blocked writer should join");
        updated.expect("the write should succeed after acquiring the lock");
    }

    #[tokio::test]
    async fn conditional_migration_commit_preserves_legacy_changes_and_rejects_competing_writers() {
        use crate::bucket::metadata::BUCKET_ON_DEMAND_MIGRATION_CONFIG;
        use crate::storage_api_contracts::bucket::BucketOperations as _;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let bucket = "migration-conditional";
        init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        store
            .make_bucket(bucket, &Default::default())
            .await
            .expect("create migration bucket");
        let snapshot = || BucketSettingsSnapshot::read(store.clone(), bucket);
        let initial = snapshot().await.expect("absent state");
        let stamp = OffsetDateTime::now_utc();
        let (a, b) = tokio::join!(
            initial.replace_migration_config(ODM_JSON.to_vec(), stamp, None),
            initial.replace_migration_config(ODM_JSON.to_vec(), stamp, None),
        );
        assert!(matches!(
            (a, b),
            (Ok(()), Err(Error::PreconditionFailed)) | (Err(Error::PreconditionFailed), Ok(()))
        ));
        let configured = snapshot().await.expect("read committed migration");
        assert_eq!(configured.metadata().expect("row").on_demand_migration_config(), Some((ODM_JSON, stamp)));
        for data in [ODM_JSON, &[], ODM_JSON] {
            update_in(&store.ctx, bucket, BUCKET_ON_DEMAND_MIGRATION_CONFIG, data.to_vec())
                .await
                .expect("legacy change");
        }
        assert!(matches!(
            configured
                .replace_migration_config(Vec::new(), OffsetDateTime::now_utc(), None)
                .await,
            Err(Error::PreconditionFailed)
        ));
        let latest = snapshot().await.expect("read legacy winner");
        assert_eq!(latest.metadata().expect("row").on_demand_migration_config_json, ODM_JSON);
        let reset = OffsetDateTime::now_utc() + time::Duration::seconds(1);
        latest
            .replace_migration_config(Vec::new(), reset, None)
            .await
            .expect("clear current migration");
        let cleared = snapshot().await.expect("read reset");
        let row = cleared.metadata().expect("bucket preserved");
        assert_eq!(row.on_demand_migration_config(), None);
        assert_eq!(row.on_demand_migration_config_updated_at, reset);
        assert!(matches!(
            initial.replace_migration_config(ODM_JSON.to_vec(), reset, None).await,
            Err(Error::PreconditionFailed)
        ));
    }

    #[tokio::test]
    async fn migration_revision_fence_serializes_config_writes() {
        use crate::bucket::metadata::BUCKET_ON_DEMAND_MIGRATION_CONFIG;
        use crate::storage_api_contracts::bucket::BucketOperations as _;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let bucket = "backfill-config-fence";
        init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        store
            .make_bucket(bucket, &Default::default())
            .await
            .expect("create test bucket");
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("read bucket instance");
        let first = update_in(&store.ctx, bucket, BUCKET_ON_DEMAND_MIGRATION_CONFIG, ODM_JSON.to_vec())
            .await
            .expect("persist source configuration");
        let fence = BucketSettingsSnapshot::fence_migration_revision(&store, bucket, incarnation, first)
            .await
            .expect("pin current configuration");

        let probe = ConfigWriteLockProbe::install(bucket);
        let writer = tokio::spawn({
            let store = Arc::clone(&store);
            async move { update_in(&store.ctx, bucket, BUCKET_ON_DEMAND_MIGRATION_CONFIG, Vec::new()).await }
        });
        probe.wait_until_attempted().await;
        assert!(!writer.is_finished(), "configuration deletion must wait for the checkpoint fence");
        drop(fence);
        tokio::time::timeout(Duration::from_secs(10), writer)
            .await
            .expect("configuration write must unblock after the fence drops")
            .expect("configuration writer task")
            .expect("delete source configuration");

        assert!(matches!(
            BucketSettingsSnapshot::fence_migration_revision(&store, bucket, incarnation, first).await,
            Err(Error::PreconditionFailed)
        ));
    }

    /// A holder of the transaction lock must not call the locking entry
    /// point: the namespace lock is not reentrant, so it would block on
    /// itself until the acquire timeout.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn transaction_lock_is_not_reentrant() {
        let (_dirs, node_a, node_b) = two_nodes_over_one_store().await;
        let bucket = "transaction-lock-reentrancy";

        let held = acquire_transaction_lock_with_sys(&node_a, bucket)
            .await
            .expect("first acquisition should succeed");

        // Same store, hence the same locker owner: exclusion must not depend
        // on the two acquisitions coming from different owners. Either
        // outcome is acceptable — still waiting, or refused — as long as no
        // second guard is handed out.
        let reacquired = timeout(Duration::from_millis(500), acquire_transaction_lock_with_sys(&node_b, bucket)).await;
        assert!(
            !matches!(reacquired, Ok(Ok(_))),
            "the transaction lock must exclude a second holder even under the same owner"
        );

        drop(held);
        timeout(Duration::from_secs(10), acquire_transaction_lock_with_sys(&node_b, bucket))
            .await
            .expect("re-acquisition should not time out once released")
            .expect("the lock should be acquirable after release");
    }

    fn target(bucket: &str, id: &str) -> BucketTarget {
        BucketTarget {
            source_bucket: bucket.to_string(),
            endpoint: format!("{id}.example.com:9000"),
            credentials: Some(Credentials {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                ..Default::default()
            }),
            target_bucket: format!("{bucket}-{id}"),
            arn: format!("arn:rustfs:replication:us-east-1:{bucket}:{id}"),
            target_type: BucketTargetType::ReplicationService,
            region: "us-east-1".to_string(),
            ..Default::default()
        }
    }

    #[tokio::test]
    #[serial]
    async fn metadata_reload_syncs_bucket_target_sys() {
        let bucket = "metadata-reload-targets";
        let target_sys = BucketTargetSys::get();
        target_sys.delete(bucket).await;

        let mut bm = BucketMetadata::new(bucket);
        bm.bucket_target_config = Some(BucketTargets {
            targets: vec![target(bucket, "fresh")],
        });

        sync_bucket_target_sys(bucket, &bm).await;

        let targets = target_sys
            .list_bucket_targets(bucket)
            .await
            .expect("target sync should publish bucket targets");
        assert_eq!(targets.targets.len(), 1);
        assert_eq!(targets.targets[0].arn, format!("arn:rustfs:replication:us-east-1:{bucket}:fresh"));

        target_sys.delete(bucket).await;
    }

    /// rustfs/backlog#2282: an unreadable `bucket-targets.json` reaches every
    /// targets reader as a typed error; it neither withdraws a snapshot a
    /// previous readable load published, nor collapses into the "no targets
    /// configured" state that a bucket with an absent configuration reports.
    #[tokio::test]
    #[serial]
    async fn unreadable_bucket_targets_fail_closed_and_stay_distinct_from_absent() {
        let (_dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore);
        let target_sys = BucketTargetSys::get();
        let unreadable = "targets-unreadable";
        let absent = "targets-absent";
        target_sys.delete(unreadable).await;
        target_sys.delete(absent).await;

        // A readable load publishes this bucket's targets.
        let mut readable = BucketMetadata::new(unreadable);
        readable.bucket_target_config = Some(BucketTargets {
            targets: vec![target(unreadable, "live")],
        });
        sync_bucket_target_sys(unreadable, &readable).await;
        assert_eq!(
            target_sys
                .list_bucket_targets(unreadable)
                .await
                .expect("readable targets publish")
                .targets
                .len(),
            1
        );

        // The same bucket reloaded with a blob that cannot be decoded.
        let mut corrupt = BucketMetadata::new(unreadable);
        corrupt.bucket_targets_config_json = br#"{"targets":[{"endpoint":"#.to_vec();
        corrupt
            .parse_all_configs()
            .expect("an unreadable targets blob must not fail the metadata load");
        sys.set(unreadable.to_string(), Arc::new(corrupt)).await;

        assert!(
            matches!(
                target_sys.list_bucket_targets(unreadable).await,
                Err(BucketTargetError::BucketRemoteTargetsUnreadable { .. })
            ),
            "an unreadable configuration must not read as an empty or a missing target set"
        );
        assert!(
            target_sys.list_targets(unreadable, "").await.is_err(),
            "the admin listing must surface the fault instead of an empty list"
        );
        let err = sys
            .get_bucket_targets_config(unreadable)
            .await
            .expect_err("an unreadable targets configuration must not read as a value");
        assert_ne!(err, Error::ConfigNotFound, "unreadable must not be reported as absent");

        // A bucket that never configured a target keeps its previous behavior.
        let mut no_targets = BucketMetadata::new(absent);
        no_targets.parse_all_configs().expect("absent targets parse");
        sys.set(absent.to_string(), Arc::new(no_targets)).await;
        assert!(
            matches!(
                target_sys.list_bucket_targets(absent).await,
                Err(BucketTargetError::BucketRemoteTargetNotFound { .. })
            ),
            "an absent configuration must still report as a missing target set"
        );
        assert!(
            target_sys
                .list_targets(absent, "")
                .await
                .expect("an absent configuration lists no targets")
                .is_empty()
        );
        assert!(
            sys.get_bucket_targets_config(absent)
                .await
                .expect("an absent targets configuration still reads as an empty set")
                .is_empty(),
            "the absent path must keep returning an empty target set, exactly as before"
        );

        // One bucket's unreadable configuration does not reach another bucket.
        assert!(!matches!(
            target_sys.list_bucket_targets(absent).await,
            Err(BucketTargetError::BucketRemoteTargetsUnreadable { .. })
        ));

        // A repaired configuration takes effect on the next load, no restart.
        let mut repaired = BucketMetadata::new(unreadable);
        repaired.bucket_target_config = Some(BucketTargets {
            targets: vec![target(unreadable, "repaired")],
        });
        sync_bucket_target_sys(unreadable, &repaired).await;
        assert_eq!(
            target_sys
                .list_bucket_targets(unreadable)
                .await
                .expect("a repaired configuration clears the unreadable marker")
                .targets
                .len(),
            1
        );

        target_sys.delete(unreadable).await;
        target_sys.delete(absent).await;
    }

    #[tokio::test]
    #[serial]
    async fn metadata_reload_clears_stale_bucket_targets_when_config_is_removed() {
        let bucket = "metadata-clear-targets";
        let target_sys = BucketTargetSys::get();
        target_sys.delete(bucket).await;
        target_sys
            .targets_map
            .write()
            .await
            .insert(bucket.to_string(), vec![target(bucket, "stale")]);

        let bm = BucketMetadata::new(bucket);
        sync_bucket_target_sys(bucket, &bm).await;

        assert!(target_sys.list_bucket_targets(bucket).await.is_err());
        target_sys.delete(bucket).await;
    }

    /// Installing bucket metadata publishes the bucket's ETag algorithm to the
    /// write-path registry; metadata without it, an invalid payload or
    /// clearing the bucket's overrides withdraws XXH3.
    #[test]
    fn metadata_sync_publishes_and_clears_etag_algorithm() {
        use crate::bucket::etag::bucket_uses_xxh3_etag;

        let bucket = "metadata-sync-etag";

        let mut bm = BucketMetadata::new(bucket);
        bm.etag_config_json = br#"{"algorithm":"xxh3"}"#.to_vec();
        sync_bucket_overrides(bucket, &bm);
        assert!(bucket_uses_xxh3_etag(bucket));

        sync_bucket_overrides(bucket, &BucketMetadata::new(bucket));
        assert!(!bucket_uses_xxh3_etag(bucket));

        let mut bm = BucketMetadata::new(bucket);
        bm.etag_config_json = br#"{"algorithm":"md5"}"#.to_vec();
        sync_bucket_overrides(bucket, &bm);
        assert!(!bucket_uses_xxh3_etag(bucket));

        let mut bm = BucketMetadata::new(bucket);
        bm.etag_config_json = b"not-json".to_vec();
        sync_bucket_overrides(bucket, &bm);
        assert!(!bucket_uses_xxh3_etag(bucket));

        let mut bm = BucketMetadata::new(bucket);
        bm.etag_config_json = br#"{"algorithm":"XXH3"}"#.to_vec();
        sync_bucket_overrides(bucket, &bm);
        assert!(bucket_uses_xxh3_etag(bucket));
        clear_bucket_overrides(bucket);
        assert!(!bucket_uses_xxh3_etag(bucket));
    }

    /// HP-5b (rustfs/backlog#938): installing bucket metadata publishes the
    /// durability override to the disk-layer registry, and clearing the
    /// config (or an invalid payload) withdraws it.
    #[test]
    fn metadata_sync_publishes_and_clears_durability_override() {
        use crate::disk::local::{DurabilityMode, bucket_durability};

        let bucket = "metadata-sync-durability";

        let mut bm = BucketMetadata::new(bucket);
        bm.durability_config_json = br#"{"mode":"relaxed"}"#.to_vec();
        sync_bucket_durability(bucket, &bm);
        assert_eq!(bucket_durability::lookup(bucket), Some(DurabilityMode::Relaxed));

        // Metadata without the config entry clears the override.
        let bm = BucketMetadata::new(bucket);
        sync_bucket_durability(bucket, &bm);
        assert_eq!(bucket_durability::lookup(bucket), None);

        // Invalid payloads degrade to "no override", never to a tier.
        let mut bm = BucketMetadata::new(bucket);
        bm.durability_config_json = br#"{"mode":"bogus"}"#.to_vec();
        sync_bucket_durability(bucket, &bm);
        assert_eq!(bucket_durability::lookup(bucket), None);

        // Cache removal clears the override too.
        let mut bm = BucketMetadata::new(bucket);
        bm.durability_config_json = br#"{"mode":"none"}"#.to_vec();
        sync_bucket_durability(bucket, &bm);
        assert_eq!(bucket_durability::lookup(bucket), Some(DurabilityMode::None));
        clear_bucket_durability(bucket);
        assert_eq!(bucket_durability::lookup(bucket), None);
    }

    const ODM_JSON: &[u8] = br#"{"source":{"provider":"minio","endpoint":"https://legacy.example.com:9000","region":"auto","bucket":"legacy-bucket","credentials":{"access_key":"AK","secret_key":"SK"}}}"#;

    type RecordedOdmConfig = Option<(Vec<u8>, OffsetDateTime, Uuid)>;
    type RecordedOdmHookCall = (String, RecordedOdmConfig);

    /// Every `(bucket, config)` the recording hook has seen. Tests filter by
    /// their own bucket name; the hook is process-wide and set once.
    static ODM_HOOK_CALLS: std::sync::Mutex<Vec<RecordedOdmHookCall>> = std::sync::Mutex::new(Vec::new());

    fn install_recording_odm_hook() {
        // Registered once per process; later calls are refused by name and keep the first hook.
        let _ = register_bucket_config_subscriber(
            "test-odm-recorder",
            super::super::metadata::BUCKET_ON_DEMAND_MIGRATION_CONFIG,
            Box::new(|bucket, config_file, config| {
                assert_eq!(config_file, super::super::metadata::BUCKET_ON_DEMAND_MIGRATION_CONFIG);
                ODM_HOOK_CALLS.lock().unwrap().push((
                    bucket.to_string(),
                    config.map(|(bytes, stamp, incarnation)| (bytes.to_vec(), stamp, incarnation)),
                ));
            }),
        );
    }

    #[test]
    fn bucket_config_subscribers_receive_only_their_entry_and_names_are_unique() {
        type Seen = std::sync::Arc<std::sync::Mutex<Vec<(String, Option<Vec<u8>>)>>>;
        fn recorder(seen: &Seen) -> BucketConfigPublishHook {
            let seen = std::sync::Arc::clone(seen);
            Box::new(move |bucket, _file, stored| {
                seen.lock()
                    .expect("recorder lock")
                    .push((bucket.to_string(), stored.map(|(bytes, _, _)| bytes.to_vec())));
            })
        }
        let (first, second, other) = (Seen::default(), Seen::default(), Seen::default());
        assert!(register_bucket_config_subscriber(
            "test-subscriber-first",
            "test-entry-a.json",
            recorder(&first)
        ));
        assert!(register_bucket_config_subscriber(
            "test-subscriber-second",
            "test-entry-a.json",
            recorder(&second)
        ));
        assert!(register_bucket_config_subscriber(
            "test-subscriber-other",
            "test-entry-b.json",
            recorder(&other)
        ));
        assert!(
            !register_bucket_config_subscriber("test-subscriber-first", "test-entry-b.json", recorder(&other)),
            "a second subscriber with the same name must be refused"
        );

        publish_bucket_config(
            "subscriber-bucket",
            "test-entry-a.json",
            Some((b"cfg", OffsetDateTime::UNIX_EPOCH, Uuid::nil())),
        );
        publish_bucket_config("subscriber-bucket", "test-entry-a.json", None);

        let expected = vec![
            ("subscriber-bucket".to_string(), Some(b"cfg".to_vec())),
            ("subscriber-bucket".to_string(), None),
        ];
        assert_eq!(
            *first.lock().expect("recorder lock"),
            expected,
            "every subscriber of the entry is notified"
        );
        assert_eq!(*second.lock().expect("recorder lock"), expected);
        assert!(
            other.lock().expect("recorder lock").is_empty(),
            "subscribers of other entries are not notified"
        );
    }

    fn odm_hook_calls(bucket: &str) -> Vec<RecordedOdmConfig> {
        ODM_HOOK_CALLS
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, _)| name == bucket)
            .map(|(_, config)| config.clone())
            .collect()
    }

    /// rustfs/backlog#2148: the publish hook fires on every path that
    /// installs bucket metadata into the cache (set, initial load, peer
    /// reload, refresh loop, lazy load) and withdraws on removal, mirroring
    /// `sync_bucket_durability`.
    #[tokio::test]
    async fn on_demand_migration_hook_fires_on_every_cache_install_path() {
        install_recording_odm_hook();

        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        let bucket = "odm-hook-paths";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("physical bucket should exist");
        }

        let incarnation = Uuid::new_v4();
        let expect_publish = |before: usize, label: &str| {
            let calls = odm_hook_calls(bucket);
            assert_eq!(calls.len(), before + 1, "{label} must publish exactly once");
            assert_eq!(
                calls.last().unwrap().as_ref().map(|(bytes, _, _)| bytes.as_slice()),
                Some(ODM_JSON),
                "{label} must publish the stored bytes"
            );
            assert_eq!(calls.last().unwrap().as_ref().map(|(_, _, id)| *id), Some(incarnation));
        };

        // set (via persist_new_and_set, which installs through `set`).
        let mut bm = BucketMetadata::new(bucket);
        bm.bucket_incarnation_id = incarnation;
        bm.update_config(crate::bucket::metadata::BUCKET_ON_DEMAND_MIGRATION_CONFIG, ODM_JSON.to_vec())
            .unwrap();
        let writer = BucketMetadataSys::new(ecstore.clone());
        let before = odm_hook_calls(bucket).len();
        writer.persist_new_and_set(bm).await.expect("metadata should persist");
        expect_publish(before, "set");

        // init (initial load on a cold system).
        let mut cold = BucketMetadataSys::new(ecstore.clone());
        let before = odm_hook_calls(bucket).len();
        cold.init(vec![bucket.to_string()]).await;
        assert!(cold.get(bucket).await.is_ok(), "initial load must cache the bucket");
        expect_publish(before, "init");

        // peer reload.
        let before = odm_hook_calls(bucket).len();
        cold.reload_from_store(bucket).await.expect("peer reload should publish");
        expect_publish(before, "peer reload");

        // refresh loop.
        let before = odm_hook_calls(bucket).len();
        let mut failed = HashSet::new();
        cold.concurrent_load(&[bucket.to_string()], &mut failed, MetadataLoadMode::Refresh)
            .await;
        assert!(failed.is_empty(), "refresh must succeed");
        expect_publish(before, "refresh loop");

        // lazy load on another cold system.
        let lazy = BucketMetadataSys::new(ecstore);
        let before = odm_hook_calls(bucket).len();
        let (_, loaded) = lazy.get_config(bucket).await.expect("lazy load should publish");
        assert!(loaded, "the lazy path must have gone to disk");
        expect_publish(before, "lazy load");

        // Removal withdraws the config.
        let before = odm_hook_calls(bucket).len();
        assert!(lazy.remove(bucket).await);
        let calls = odm_hook_calls(bucket);
        assert_eq!(calls.len(), before + 1, "remove must withdraw exactly once");
        assert_eq!(calls.last().unwrap(), &None);

        // Opaque bytes reach the application even if they are not valid JSON.
        let mut corrupt = BucketMetadata::new(bucket);
        corrupt.on_demand_migration_config_json = b"not-json".to_vec();
        let before = odm_hook_calls(bucket).len();
        lazy.set(bucket.to_string(), Arc::new(corrupt)).await;
        let calls = odm_hook_calls(bucket);
        assert_eq!(calls.len(), before + 1);
        assert_eq!(
            calls.last().unwrap().as_ref().map(|(bytes, _, _)| bytes.as_slice()),
            Some(b"not-json".as_slice()),
            "the application validates opaque config bytes"
        );
    }

    #[tokio::test]
    async fn refresh_wait_exits_when_cancelled() {
        let cancel_token = CancellationToken::new();
        cancel_token.cancel();

        let should_refresh = timeout(
            Duration::from_millis(100),
            wait_refresh_interval_or_cancel(&cancel_token, Duration::from_secs(60)),
        )
        .await
        .expect("cancelled refresh wait should not sleep until the interval");

        assert!(!should_refresh);
    }

    #[tokio::test]
    #[serial]
    async fn concurrent_authoritative_metadata_loads_singleflight_and_survive_usage_cache_writes() {
        use std::sync::atomic::Ordering;

        const CHILD: &str = "RUSTFS_TEST_AUTHORITY_SINGLEFLIGHT_CHILD";
        const TEST: &str =
            "bucket::metadata_sys::tests::concurrent_authoritative_metadata_loads_singleflight_and_survive_usage_cache_writes";

        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
                .args(["--exact", TEST, "--nocapture", "--test-threads=1"])
                .env(CHILD, "1")
                .output()
                .expect("authority singleflight subprocess");
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success(), "authority singleflight child failed: {stdout}{stderr}");
            assert!(
                stdout.contains("AUTHORITY_SINGLEFLIGHT_OK"),
                "authority singleflight child must execute all assertions: {stdout}"
            );
            return;
        }

        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(ecstore.clone(), Vec::new()).await;
        let sys_lock = bucket_metadata_sys_of(&ecstore.ctx).expect("initialized bucket_metadata_sys");
        let sys = Arc::new(sys_lock.read().await.clone());
        let bucket = "authority-singleflight-bucket";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("bucket volume should exist");
        }
        sys.persist_new_and_set(BucketMetadata::new(bucket))
            .await
            .expect("persist committed bucket metadata and incarnation sidecar");
        sys.local_authority_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        sys.authority_disk_loads.store(0, Ordering::Relaxed);

        // Hold one leader lock so all 16 waiters queue behind authority_load_lock after missing the cold cache.
        let held_load_lock = sys.authority_load_lock(bucket);
        let held_load_guard = held_load_lock.lock_owned().await;
        let gen_before_burst = current_local_meta_mutation_gen();

        let waiters = 16;
        let mut handles = Vec::with_capacity(waiters);
        for _ in 0..waiters {
            let sys = Arc::clone(&sys);
            let store = Arc::clone(&ecstore);
            handles.push(tokio::spawn(async move {
                let guard = acquire_bucket_metadata_transaction_read_lock_in(&store.ctx, bucket)
                    .await
                    .expect("transaction read lock");
                match sys
                    .read_authoritative_metadata_from_disk_under_guard(bucket, &guard, None)
                    .await
                    .expect("authoritative read")
                {
                    BucketMetadataAuthority::Authoritative(bm) => bm,
                    _ => panic!("expected Authoritative metadata"),
                }
            }));
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        drop(held_load_guard);

        let mut results = Vec::with_capacity(waiters);
        for h in handles {
            results.push(h.await.expect("waiter task joins"));
        }
        assert_eq!(
            current_local_meta_mutation_gen(),
            gen_before_burst,
            "generation must stay stable across cold singleflight burst"
        );
        assert_eq!(
            sys.authority_disk_loads.load(Ordering::Relaxed),
            1,
            "16 concurrent cold authority reads must collapse into 1 disk load"
        );
        for bm in &results[1..] {
            assert!(Arc::ptr_eq(&results[0], bm), "followers must share the leader's Arc<BucketMetadata>");
        }

        // Verify real store config writes to non-authority .rustfs.sys paths do NOT bump LOCAL_META_MUTATION_GEN.
        let gen_before = current_local_meta_mutation_gen();
        crate::config::com::save_config(ecstore.clone(), "buckets/.usage-cache.bin", b"usage-snapshot".to_vec())
            .await
            .expect("save root usage cache");
        crate::config::com::save_config(ecstore.clone(), "buckets/.usage-cache.bin.bkp", b"usage-snapshot-bkp".to_vec())
            .await
            .expect("save root usage cache bkp");
        assert_eq!(
            current_local_meta_mutation_gen(),
            gen_before,
            "real usage-cache writes must not bump LOCAL_META_MUTATION_GEN"
        );

        let tx_uuid = Uuid::new_v4();
        let progress = rustfs_data_usage::bucket_scan_progress_path(bucket);
        let replay = format!("{}/{}.json", rustfs_data_usage::DURABLE_DIRTY_USAGE_REPLAY_PREFIX, "a".repeat(64));
        let rollback = format!("{tx_uuid}/{}", crate::disk::STORAGE_FORMAT_FILE_BACKUP);
        for path in [&progress, &replay] {
            for value in ["sample", "updated"] {
                crate::config::com::save_config(ecstore.clone(), path, value.as_bytes().to_vec())
                    .await
                    .expect("write scanner bookkeeping");
                assert_eq!(sys.summary_generation(&ecstore), Some(gen_before));
            }
        }
        for inert_path in [
            "unclean-shutdown".to_string(),
            progress.clone(),
            format!("{progress}/{tx_uuid}"),
            format!("{progress}/{rollback}"),
            replay.clone(),
            format!("{replay}/{tx_uuid}"),
            format!("{replay}/{rollback}"),
            format!("buckets/.usage.v2.json/{rollback}"),
            format!("buckets/{bucket}/.usage-cache.bin.bkp/{rollback}"),
            "buckets/.usage-cache.bin".to_string(),
            "buckets/.usage-cache.bin.bkp".to_string(),
            format!("buckets/.usage-cache.bin/{tx_uuid}"),
            format!("buckets/{bucket}/.usage-cache.bin"),
            format!("buckets/{bucket}/.usage-cache.bin.bkp"),
            format!("buckets/{bucket}/.usage-cache.bin.bkp/{tx_uuid}"),
            format!("buckets/.usage-cache.bin.pages/{tx_uuid}/{}", "b".repeat(64)),
            format!("buckets/.usage-cache.bin.pages/{tx_uuid}/staging"),
            format!("buckets/.usage-cache.bin.bkp.pages/{tx_uuid}/{}", "b".repeat(64)),
            format!("buckets/{bucket}/.usage-cache.bin.pages/{tx_uuid}/{}", "b".repeat(64)),
            format!("buckets/{bucket}/.usage-cache.bin.pages/{tx_uuid}/staging"),
            format!("buckets/{bucket}/.usage-cache.bin.bkp.pages/{tx_uuid}/staging"),
            format!("buckets/.usage-cache.bin.pages/{tx_uuid}"),
            format!("buckets/.usage-cache.bin.bkp.pages/{tx_uuid}"),
            format!("buckets/{bucket}/.usage-cache.bin.pages/{tx_uuid}"),
            format!("buckets/{bucket}/.usage-cache.bin.bkp.pages/{tx_uuid}"),
            format!("buckets/{bucket}/.usage-cache.bin.pages/{tx_uuid}/{rollback}"),
            format!("buckets/.usage-cache.bin.pages/{tx_uuid}/{}/{rollback}", "b".repeat(64)),
            "buckets/.usage.v2.json".to_string(),
            "buckets/.usage.v2.json.bkp".to_string(),
            "buckets/.usage.v2.json.recovery-pending.json".to_string(),
            "buckets/.usage.observed.json".to_string(),
            "buckets/.usage.json".to_string(),
            "buckets/.usage.json.bkp".to_string(),
            "buckets/.bloomcycle.bin".to_string(),
            "buckets/.compression.json".to_string(),
            "buckets/.background-heal.json".to_string(),
        ] {
            maybe_bump_local_meta_mutation_gen_for_path(crate::disk::RUSTFS_META_BUCKET, &inert_path);
            assert_eq!(
                current_local_meta_mutation_gen(),
                gen_before,
                "inert path {inert_path} must not invalidate local_authority_cache"
            );
        }

        // Warm hit after inert writes still performs 0 additional disk loads.
        let guard = acquire_bucket_metadata_transaction_read_lock_in(&ecstore.ctx, bucket)
            .await
            .expect("transaction read lock");
        let warm_bm = match sys
            .read_authoritative_metadata_from_disk_under_guard(bucket, &guard, None)
            .await
            .expect("warm cached read")
        {
            BucketMetadataAuthority::Authoritative(bm) => bm,
            _ => panic!("expected Authoritative metadata"),
        };
        assert_eq!(sys.authority_disk_loads.load(Ordering::Relaxed), 1);

        // Incarnation lookup under transaction guard reuses local_authority_cache,
        // and populates local_incarnation_cache when local_authority_cache is cleared.
        let cached_incarnation = sys
            .get_bucket_incarnation_id_for_options_under_guard(bucket, &guard)
            .await
            .expect("incarnation from local_authority_cache");
        assert_eq!(cached_incarnation, warm_bm.bucket_incarnation_id);
        sys.local_authority_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        let populated_incarnation = sys
            .get_bucket_incarnation_id_for_options_under_guard(bucket, &guard)
            .await
            .expect("cold incarnation read populates local_incarnation_cache");
        assert_eq!(populated_incarnation, warm_bm.bucket_incarnation_id);
        assert_eq!(
            sys.local_incarnation_cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(bucket)
                .copied(),
            Some((current_local_meta_mutation_gen(), warm_bm.bucket_incarnation_id))
        );
        drop(guard);

        // Negative controls: authority paths and suffix-bearing bucket names MUST bump LOCAL_META_MUTATION_GEN.
        for authority_path in [
            format!("buckets/{bucket}/.metadata.bin"),
            "buckets/.usage-progress.json".to_string(),
            "buckets/tenant.usage-progress.json".to_string(),
            "buckets/.rustfs.sys/.usage-progress.json".to_string(),
            format!("buckets/{bucket}/nested/.usage-progress.json"),
            format!("{progress}.bkp"),
            format!("{progress}/.metadata.bin"),
            format!("{progress}/xl.meta.bkp"),
            format!("{progress}/not-a-transaction/xl.meta.bkp"),
            format!("{progress}/{tx_uuid}/xl.meta"),
            format!("{progress}/{rollback}/extra"),
            format!("buckets/{bucket}/.metadata.bin/{rollback}"),
            format!("buckets/{bucket}/.bucket-incarnation/{rollback}"),
            format!("buckets/.usage-cache.bin.pages/not-a-uuid/{}", "b".repeat(64)),
            "buckets/.usage-cache.bin.pages/00000000-0000-0000-0000-000000000000/staging".to_string(),
            format!("buckets/.usage-cache.bin.pages/{tx_uuid}/not-a-sha256"),
            format!("buckets/.usage-cache.bin.pages/{tx_uuid}/staging/extra"),
            format!("buckets/.usage-cache.bin.bkp.bkp.pages/{tx_uuid}/staging"),
            "buckets/.usage-cache.bin.pages/not-a-uuid".to_string(),
            format!("buckets/.rustfs.sys/.usage-cache.bin.pages/{tx_uuid}"),
            format!("buckets/.rustfs.sys/.usage-cache.bin.pages/{tx_uuid}/staging"),
            format!("buckets/{bucket}/.usage-cache.bin.pages/{tx_uuid}/not-a-sha256"),
            format!("buckets/{bucket}/.usage-cache.bin.pages/not-a-uuid"),
            format!("buckets/{bucket}/nested/.usage-cache.bin.pages/{tx_uuid}"),
            format!("buckets/{bucket}/nested/.usage-cache.bin.pages/{tx_uuid}/staging"),
            format!("{replay}/.bucket-incarnation"),
            format!("{replay}.bkp"),
            format!("{}/{}.json", rustfs_data_usage::DURABLE_DIRTY_USAGE_REPLAY_PREFIX, "A".repeat(64)),
            format!("{}/{}.json", rustfs_data_usage::DURABLE_DIRTY_USAGE_REPLAY_PREFIX, "a".repeat(63)),
            format!("buckets/{bucket}/.bucket-incarnation"),
            format!("buckets/{bucket}/.metadata.bin/{tx_uuid}"),
            "buckets/tenant.usage-cache.bin".to_string(),
            format!("buckets/tenant.usage-cache.bin/{tx_uuid}"),
            format!("buckets/{bucket}"),
            "buckets".to_string(),
            "format.json".to_string(),
        ] {
            let before = current_local_meta_mutation_gen();
            maybe_bump_local_meta_mutation_gen_for_path(crate::disk::RUSTFS_META_BUCKET, &authority_path);
            assert_eq!(
                current_local_meta_mutation_gen(),
                before + 1,
                "authority path {authority_path} must bump LOCAL_META_MUTATION_GEN"
            );
        }

        println!("AUTHORITY_SINGLEFLIGHT_OK");
    }

    /// Three in-process voters: a shared quorum of 2 always overlaps an
    /// exclusive quorum of 2, as on a distributed deployment.
    fn bucket_authority_test_lock() -> rustfs_lock::NamespaceLock {
        let clients = (0..3)
            .map(|_| {
                Arc::new(rustfs_lock::LocalClient::with_manager(Arc::new(rustfs_lock::GlobalLockManager::new())))
                    as Arc<dyn rustfs_lock::LockClient>
            })
            .collect();
        rustfs_lock::NamespaceLock::with_clients("bucket-authority-fence".to_owned(), clients)
    }

    async fn bucket_authority_read_guards(
        lock: &rustfs_lock::NamespaceLock,
        bucket: &str,
    ) -> (rustfs_lock::NamespaceLockGuard, rustfs_lock::NamespaceLockGuard) {
        let lifecycle = lock
            .get_read_lock_with_cache_fence(
                rustfs_lock::ObjectKey::new(bucket, crate::storage_api_contracts::bucket::BUCKET_LIFECYCLE_LOCK_OBJECT),
                "reader",
                Duration::from_secs(1),
            )
            .await
            .expect("lifecycle read lock");
        let transaction = lock
            .get_read_lock_with_cache_fence(
                rustfs_lock::ObjectKey::new(RUSTFS_META_BUCKET, bucket_metadata_transaction_lock_key(bucket)),
                "reader",
                Duration::from_secs(1),
            )
            .await
            .expect("transaction read lock");
        (lifecycle, transaction)
    }

    async fn fenced_authority(
        sys: &BucketMetadataSys,
        store: &Arc<ECStore>,
        bucket: &str,
        guard: &rustfs_lock::NamespaceLockGuard,
        fence: &BucketAuthorityFence,
    ) -> BucketMetadataAuthority {
        sys.read_authoritative_metadata_from_disk_fenced(bucket, guard, Arc::clone(store), fence)
            .await
            .expect("fenced authoritative read")
    }

    #[tokio::test]
    async fn distributed_bucket_authority_is_reused_only_until_either_lock_is_written() {
        use std::sync::atomic::Ordering;

        let (dirs, store) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(Arc::clone(&store));
        let bucket = "distributed-authority-fence";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("bucket volume");
        }
        sys.persist_new_and_set(BucketMetadata::new(bucket))
            .await
            .expect("persist bucket metadata and incarnation sidecar");
        let lock = bucket_authority_test_lock();

        // The same proofs reuse the first read.
        let (lifecycle, transaction) = bucket_authority_read_guards(&lock, bucket).await;
        let first = BucketAuthorityFence::from_guards(bucket, &lifecycle, &transaction).expect("both guards carry proofs");
        sys.authority_disk_loads.store(0, Ordering::Relaxed);
        let BucketMetadataAuthority::Authoritative(cold) = fenced_authority(&sys, &store, bucket, &lifecycle, &first).await
        else {
            panic!("committed bucket must be authoritative");
        };
        let BucketMetadataAuthority::Authoritative(warm) = fenced_authority(&sys, &store, bucket, &lifecycle, &first).await
        else {
            panic!("cached bucket must be authoritative");
        };
        assert!(Arc::ptr_eq(&cold, &warm), "an unchanged fence must reuse the read");
        assert_eq!(sys.authority_disk_loads.load(Ordering::Relaxed), 1);
        drop((lifecycle, transaction));

        // A config writer: new bytes on disk under the exclusive transaction lock.
        let (mut changed, persisted) =
            crate::bucket::metadata::load_bucket_metadata_parse_with_presence(Arc::clone(&store), bucket, false)
                .await
                .expect("load persisted metadata");
        assert!(persisted);
        changed.tagging_config_xml = b"<Tagging><TagSet/></Tagging>".to_vec();
        let mut writer = lock
            .get_write_lock(
                rustfs_lock::ObjectKey::new(RUSTFS_META_BUCKET, bucket_metadata_transaction_lock_key(bucket)),
                "config-writer",
                Duration::from_secs(1),
            )
            .await
            .expect("transaction write lock");
        changed
            .save_with_store_committed(Arc::clone(&store))
            .await
            .expect("save changed metadata");
        assert!(writer.release());

        let (lifecycle, transaction) = bucket_authority_read_guards(&lock, bucket).await;
        let second = BucketAuthorityFence::from_guards(bucket, &lifecycle, &transaction).expect("both guards carry proofs");
        assert_ne!(first, second, "an exclusive grant on the transaction key must change the fence");
        let BucketMetadataAuthority::Authoritative(after_write) =
            fenced_authority(&sys, &store, bucket, &lifecycle, &second).await
        else {
            panic!("bucket must stay authoritative");
        };
        assert_eq!(sys.authority_disk_loads.load(Ordering::Relaxed), 2);
        assert_eq!(after_write.tagging_config_xml, b"<Tagging><TagSet/></Tagging>".to_vec());
        drop((lifecycle, transaction));

        // Bucket deletion: the volume disappears under the exclusive lifecycle lock.
        let mut deleter = lock
            .get_write_lock(
                rustfs_lock::ObjectKey::new(bucket, crate::storage_api_contracts::bucket::BUCKET_LIFECYCLE_LOCK_OBJECT),
                "bucket-deleter",
                Duration::from_secs(1),
            )
            .await
            .expect("lifecycle write lock");
        for dir in &dirs {
            std::fs::remove_dir_all(dir.path().join(bucket)).expect("remove bucket volume");
        }
        assert!(deleter.release());

        let (lifecycle, transaction) = bucket_authority_read_guards(&lock, bucket).await;
        let third = BucketAuthorityFence::from_guards(bucket, &lifecycle, &transaction).expect("both guards carry proofs");
        assert_ne!(second, third, "an exclusive grant on the lifecycle key must change the fence");
        assert!(matches!(
            fenced_authority(&sys, &store, bucket, &lifecycle, &third).await,
            BucketMetadataAuthority::MissingBucket
        ));
        assert_eq!(sys.authority_disk_loads.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn bucket_authority_fence_needs_both_named_proof_carrying_read_guards() {
        let bucket = "authority-fence-guards";
        let lock = bucket_authority_test_lock();
        let (lifecycle, transaction) = bucket_authority_read_guards(&lock, bucket).await;
        assert!(BucketAuthorityFence::from_guards(bucket, &lifecycle, &transaction).is_some());
        assert!(
            BucketAuthorityFence::from_guards(bucket, &transaction, &lifecycle).is_none(),
            "swapped guards fence the wrong keys"
        );
        assert!(
            BucketAuthorityFence::from_guards("another-bucket", &lifecycle, &transaction).is_none(),
            "guards of another bucket do not fence this one"
        );

        let plain = lock
            .get_read_lock(
                rustfs_lock::ObjectKey::new(RUSTFS_META_BUCKET, bucket_metadata_transaction_lock_key(bucket)),
                "legacy-reader",
                Duration::from_secs(1),
            )
            .await
            .expect("read lock without proof");
        assert!(
            BucketAuthorityFence::from_guards(bucket, &lifecycle, &plain).is_none(),
            "a guard without a quorum proof cannot fence a reuse"
        );
    }

    #[tokio::test]
    async fn distributed_bucket_authority_reuses_cross_cohort_proofs_and_rejects_stale_or_lost_fences() {
        use std::sync::atomic::Ordering;

        #[derive(Debug)]
        struct OfflineVoter;

        #[async_trait::async_trait]
        impl rustfs_lock::LockClient for OfflineVoter {
            async fn acquire_lock(&self, _request: &rustfs_lock::LockRequest) -> rustfs_lock::Result<rustfs_lock::LockResponse> {
                Err(rustfs_lock::LockError::internal("offline voter"))
            }

            async fn release(&self, _lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
                Ok(false)
            }

            async fn refresh(&self, _lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
                Ok(false)
            }

            async fn force_release(&self, _lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
                Ok(false)
            }

            async fn check_status(&self, _lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<Option<rustfs_lock::LockInfo>> {
                Ok(None)
            }

            async fn get_stats(&self) -> rustfs_lock::Result<rustfs_lock::LockStats> {
                Ok(rustfs_lock::LockStats::default())
            }

            async fn close(&self) -> rustfs_lock::Result<()> {
                Ok(())
            }

            async fn is_online(&self) -> bool {
                false
            }

            async fn is_local(&self) -> bool {
                false
            }
        }

        let (dirs, store) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(Arc::clone(&store));
        let bucket = "distributed-cross-cohort-fence";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("create bucket directory");
        }
        sys.persist_new_and_set(BucketMetadata::new(bucket))
            .await
            .expect("persist initial bucket metadata");

        let new_voter = || -> Arc<dyn rustfs_lock::LockClient> {
            Arc::new(rustfs_lock::LocalClient::with_manager(Arc::new(rustfs_lock::GlobalLockManager::new())))
        };
        let offline: Arc<dyn rustfs_lock::LockClient> = Arc::new(OfflineVoter);
        let v0 = new_voter();
        let v1 = new_voter();
        let v2 = new_voter();
        let v3 = new_voter();

        let make_lock = |clients: Vec<Arc<dyn rustfs_lock::LockClient>>, write_quorum: usize| {
            rustfs_lock::NamespaceLock::with_clients_and_quorum_shared(
                "cross-cohort-fence".into(),
                Arc::from(clients),
                write_quorum,
            )
        };
        let lifecycle_key =
            rustfs_lock::ObjectKey::new(bucket, crate::storage_api_contracts::bucket::BUCKET_LIFECYCLE_LOCK_OBJECT);
        let transaction_key = rustfs_lock::ObjectKey::new(RUSTFS_META_BUCKET, bucket_metadata_transaction_lock_key(bucket));

        // 4-client locks have read_quorum = 2; failing the other 2 forces exact 2-stamp cohorts.
        let lock_01 = make_lock(vec![Arc::clone(&v0), Arc::clone(&v1), Arc::clone(&offline), Arc::clone(&offline)], 3);
        let lock_02 = make_lock(vec![Arc::clone(&v0), Arc::clone(&offline), Arc::clone(&v2), Arc::clone(&offline)], 3);
        let lock_03 = make_lock(vec![Arc::clone(&v0), Arc::clone(&offline), Arc::clone(&offline), Arc::clone(&v3)], 3);
        let full_lock = make_lock(vec![Arc::clone(&v0), Arc::clone(&v1), Arc::clone(&v2), Arc::clone(&v3)], 3);

        sys.authority_disk_loads.store(0, Ordering::Relaxed);

        // Request 1 observes L={v0,v2} and T={v0,v1}.
        let l1 = lock_02
            .get_read_lock_with_cache_fence(lifecycle_key.clone(), "r1", Duration::from_secs(1))
            .await
            .expect("l1 read lock");
        assert_eq!(l1.cache_fence_proof().expect("l1 proof").stamps().len(), 2);
        let t1 = lock_01
            .get_read_lock_with_cache_fence(transaction_key.clone(), "r1", Duration::from_secs(1))
            .await
            .expect("t1 read lock");
        assert_eq!(t1.cache_fence_proof().expect("t1 proof").stamps().len(), 2);
        let fence_1 = BucketAuthorityFence::from_guards(bucket, &l1, &t1).expect("fence 1");
        let BucketMetadataAuthority::Authoritative(first_meta) = fenced_authority(&sys, &store, bucket, &l1, &fence_1).await
        else {
            panic!("initial read must return authoritative metadata");
        };
        assert_eq!(sys.authority_disk_loads.load(Ordering::Relaxed), 1);
        drop((l1, t1));

        // Request 2 observes L={v0,v3} and T={v0,v3} (v3 unseen so far -> 1 disk load).
        let (l2, t2) = bucket_authority_read_guards(&lock_03, bucket).await;
        assert_eq!(l2.cache_fence_proof().expect("l2 proof").stamps().len(), 2);
        let fence_2 = BucketAuthorityFence::from_guards(bucket, &l2, &t2).expect("fence 2");
        let BucketMetadataAuthority::Authoritative(second_meta) = fenced_authority(&sys, &store, bucket, &l2, &fence_2).await
        else {
            panic!("second cohort read must return authoritative metadata");
        };
        assert_eq!(sys.authority_disk_loads.load(Ordering::Relaxed), 2);
        drop((l2, t2));

        // Cross-cohort hit: L={v0,v2} (recorded on Request 1) paired with T={v0,v3}
        // (recorded on Request 2) must hit without another disk load.
        let l_cross = lock_02
            .get_read_lock_with_cache_fence(lifecycle_key.clone(), "r3", Duration::from_secs(1))
            .await
            .expect("l_cross read lock");
        let t_cross = lock_03
            .get_read_lock_with_cache_fence(transaction_key.clone(), "r3", Duration::from_secs(1))
            .await
            .expect("t_cross read lock");
        let cross_cohort_fence = BucketAuthorityFence::from_guards(bucket, &l_cross, &t_cross).expect("cross cohort fence");
        let BucketMetadataAuthority::Authoritative(reused) =
            fenced_authority(&sys, &store, bucket, &l_cross, &cross_cohort_fence).await
        else {
            panic!("cross-cohort proof must hit cached metadata");
        };
        assert!(Arc::ptr_eq(&second_meta, &reused));
        assert_eq!(sys.authority_disk_loads.load(Ordering::Relaxed), 2);

        // Lost transaction lock fence must bypass cache.
        let lost_tx_fence = BucketAuthorityFence {
            forced_lost: true,
            ..cross_cohort_fence.clone()
        };
        assert!(sys.distributed_authority(bucket, &lost_tx_fence).is_none());
        drop((l_cross, t_cross));

        // Exclusive grant on full_lock advances transaction generations and invalidates T={v0,v3}.
        let mut writer = full_lock
            .get_write_lock(transaction_key, "tx-writer", Duration::from_secs(1))
            .await
            .expect("tx write lock");
        assert!(writer.release());

        let (l4, t4) = bucket_authority_read_guards(&lock_03, bucket).await;
        let newer_tx_fence = BucketAuthorityFence::from_guards(bucket, &l4, &t4).expect("newer tx fence");
        let BucketMetadataAuthority::Authoritative(after_advance) =
            fenced_authority(&sys, &store, bucket, &l4, &newer_tx_fence).await
        else {
            panic!("advanced proof must reload from disk");
        };
        assert_eq!(sys.authority_disk_loads.load(Ordering::Relaxed), 3);
        assert!(!Arc::ptr_eq(&second_meta, &after_advance));

        let now = Instant::now();
        let current_epoch = sys.distributed_authority_epoch();
        sys.remember_distributed_authority(bucket, &fence_2, &first_meta, current_epoch, now);
        let BucketMetadataAuthority::Authoritative(still_newer) =
            fenced_authority(&sys, &store, bucket, &l4, &newer_tx_fence).await
        else {
            panic!("newer proof must remain cached");
        };
        assert!(
            Arc::ptr_eq(&after_advance, &still_newer),
            "superseded proof must not overwrite newer cached metadata"
        );
        drop((l4, t4));

        // Simulate late reader R_old (started before R_restarted) across voter restarts (v1', v2'):
        // distinct boot IDs do not trigger `supersedes`, yet R_old's earlier `read_started_at`
        // must never overwrite R_restarted's newer metadata.
        let stale_started_at = Instant::now();
        let v1_restarted = new_voter();
        let v2_restarted = new_voter();
        let restarted_lock_12 = make_lock(
            vec![
                Arc::clone(&offline),
                Arc::clone(&v1_restarted),
                Arc::clone(&v2_restarted),
                Arc::clone(&offline),
            ],
            3,
        );
        let (l_rest, t_rest) = bucket_authority_read_guards(&restarted_lock_12, bucket).await;
        let restarted_fence = BucketAuthorityFence::from_guards(bucket, &l_rest, &t_rest).expect("restarted fence");
        let epoch_before = sys.distributed_authority_epoch();
        let newer_started_at = stale_started_at + Duration::from_millis(1);
        let newer_meta = Arc::new(BucketMetadata::new(bucket));
        sys.remember_distributed_authority(bucket, &restarted_fence, &newer_meta, epoch_before, newer_started_at);
        sys.remember_distributed_authority(bucket, &fence_1, &first_meta, epoch_before, stale_started_at);
        let BucketMetadataAuthority::Authoritative(after_late_reader) =
            fenced_authority(&sys, &store, bucket, &l_rest, &restarted_fence).await
        else {
            panic!("restarted cohort must stay cached");
        };
        assert!(
            Arc::ptr_eq(&newer_meta, &after_late_reader),
            "late reader from before voter restart must not poison post-restart authority"
        );

        // Aged-tombstone GC + fresh in-flight reader regression: even when >= 256 aged tombstones
        // cause GC to prune and recreate `bucket`'s tombstone, `next_epoch` stays monotonic so a
        // fresh reader R0 begun right before the second invalidation is still rejected.
        sys.invalidate_distributed_authority(bucket);
        let age_span = DISTRIBUTED_AUTHORITY_TTL + Duration::from_millis(50);
        let aged = match Instant::now().checked_sub(age_span) {
            Some(ts) => ts,
            None => {
                let ts = Instant::now();
                tokio::time::sleep(age_span).await;
                ts
            }
        };
        {
            let mut cache = sys.distributed_authority_cache.lock().expect("cache mutex");
            if let Some(target) = cache.buckets.get_mut(bucket) {
                target.invalidated_at = Some(aged);
            }
            for idx in 0..260 {
                cache.buckets.insert(
                    format!("aged-tombstone-{idx}"),
                    DistributedAuthorityBucketEntry {
                        last_invalidated_epoch: 1,
                        invalidated_at: Some(aged),
                        ..Default::default()
                    },
                );
            }
            cache.last_gc_at = None;
        }
        let r0_epoch_before_gc_re_invalidation = sys.distributed_authority_epoch();
        sys.invalidate_distributed_authority(bucket);
        sys.remember_distributed_authority(
            bucket,
            &restarted_fence,
            &newer_meta,
            r0_epoch_before_gc_re_invalidation,
            Instant::now(),
        );
        assert!(
            sys.distributed_authority(bucket, &restarted_fence).is_none(),
            "fresh reader begun before tombstone-pruning re-invalidation must be rejected"
        );
        drop((l_rest, t_rest));
    }

    #[tokio::test]
    async fn bucket_authority_fence_rejects_local_only_lock() {
        let bucket = "authority-fence-guards-local";
        let lock = bucket_authority_test_lock();
        let (_lifecycle, transaction) = bucket_authority_read_guards(&lock, bucket).await;

        let local = rustfs_lock::NamespaceLock::with_local_manager(
            "bucket-authority-local".to_owned(),
            Arc::new(rustfs_lock::GlobalLockManager::new()),
        );
        let local_lifecycle = local
            .get_read_lock_with_cache_fence(
                rustfs_lock::ObjectKey::new(bucket, crate::storage_api_contracts::bucket::BUCKET_LIFECYCLE_LOCK_OBJECT),
                "local-reader",
                Duration::from_secs(1),
            )
            .await
            .expect("local read lock");
        assert!(
            BucketAuthorityFence::from_guards(bucket, &local_lifecycle, &transaction).is_none(),
            "single-process locks carry no distributed proof"
        );
    }

    #[test]
    fn bucket_metadata_load_failure_downgrades_transient_startup_errors_to_warn() {
        use tracing::{Event, Level, Subscriber};
        use tracing_subscriber::{Layer, Registry, layer::Context as LayerContext, layer::SubscriberExt};

        struct LevelCaptureLayer(Arc<StdMutex<Vec<Level>>>);

        impl<S: Subscriber> Layer<S> for LevelCaptureLayer {
            fn on_event(&self, event: &Event<'_>, _ctx: LayerContext<'_, S>) {
                self.0.lock().expect("capture lock").push(*event.metadata().level());
            }
        }

        let captured = Arc::new(StdMutex::new(Vec::new()));
        let subscriber = Registry::default().with(LevelCaptureLayer(Arc::clone(&captured)));

        tracing::subscriber::with_default(subscriber, || {
            log_bucket_metadata_load_failure(
                "boot-bucket",
                &Error::other("bucket heal refused: pool metadata is unavailable for this instance"),
            );
            log_bucket_metadata_load_failure("boot-bucket-2", &Error::RemoteNotInitialized);
            log_bucket_metadata_load_failure("quorum-bucket", &Error::ErasureWriteQuorum);
        });

        let levels = captured.lock().expect("capture lock");
        assert_eq!(*levels, vec![Level::WARN, Level::WARN, Level::ERROR]);
    }

    #[tokio::test]
    #[serial]
    async fn issue_9629_meta_bucket_incarnation_lookup_does_not_fabricate_sidecar() {
        let (dirs, ecstore) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(ecstore.clone(), Vec::new()).await;
        let sys_lock = bucket_metadata_sys_of(&ecstore.ctx).expect("initialized bucket_metadata_sys");
        let sys = sys_lock.read().await.clone();

        for meta_bucket in [RUSTFS_META_BUCKET, crate::disk::MIGRATING_META_BUCKET] {
            assert!(
                matches!(sys.get_config(meta_bucket).await, Err(Error::ConfigNotFound)),
                "meta bucket {meta_bucket} must not load or fabricate user bucket config"
            );
            assert!(
                matches!(sys.get_metadata_authority(meta_bucket).await, Ok(BucketMetadataAuthority::MissingBucket)),
                "meta bucket {meta_bucket} must not be classified as Fabricated user bucket metadata"
            );
            assert!(
                matches!(sys.get_bucket_incarnation_id(meta_bucket).await, Err(Error::BucketNotFound(_))),
                "meta bucket {meta_bucket} must never mint a user bucket incarnation id"
            );
            assert!(
                matches!(sys.get_bucket_incarnation_id_from_disk(meta_bucket).await, Err(Error::BucketNotFound(_))),
                "meta bucket {meta_bucket} disk incarnation lookup must fail closed"
            );
            assert_eq!(
                sys.find_bucket_incarnation_id_from_disk(meta_bucket)
                    .await
                    .expect("meta bucket disk probe should return Ok(None)"),
                None,
                "meta bucket {meta_bucket} must have no user bucket incarnation on disk"
            );
            assert!(
                matches!(sys.migrate_legacy_metadata(meta_bucket).await, Ok(BucketMetadataAuthority::MissingBucket)),
                "meta bucket {meta_bucket} must never undergo legacy user-bucket metadata migration"
            );
            for dir in &dirs {
                let meta_self_dir = dir.path().join(RUSTFS_META_BUCKET).join("buckets").join(meta_bucket);
                assert!(
                    !meta_self_dir.exists(),
                    "meta bucket lookup must not persist bogus sidecar metadata at {}",
                    meta_self_dir.display()
                );
            }
        }
    }

    #[test]
    fn bucket_metadata_refresh_wait_duration_staggers_wide_clusters() {
        assert_eq!(bucket_metadata_refresh_wait_duration(16, 12345), BUCKET_METADATA_REFRESH_INTERVAL);
        assert_eq!(bucket_metadata_refresh_wait_duration(255, 12345), BUCKET_METADATA_REFRESH_INTERVAL);
        assert_eq!(bucket_metadata_refresh_wait_duration(256, 0), BUCKET_METADATA_REFRESH_INTERVAL);
        let staggered = bucket_metadata_refresh_wait_duration(4096, 97);
        assert_eq!(staggered, BUCKET_METADATA_REFRESH_INTERVAL + Duration::from_secs(97));
        let max_staggered = bucket_metadata_refresh_wait_duration(4096, BUCKET_METADATA_REFRESH_WIDE_CLUSTER_MAX_JITTER_SECS);
        assert_eq!(
            max_staggered,
            BUCKET_METADATA_REFRESH_INTERVAL + Duration::from_secs(BUCKET_METADATA_REFRESH_WIDE_CLUSTER_MAX_JITTER_SECS)
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn large_cluster_uncached_peer_reload_syncs_and_clears_bucket_overrides() {
        use crate::bucket::etag::bucket_uses_xxh3_etag;
        use crate::disk::endpoint::Endpoint;
        use crate::disk::local::{DurabilityMode, bucket_durability};
        use crate::layout::endpoints::{EndpointServerPools, Endpoints, PoolEndpoints};
        use crate::runtime::global::GLOBAL_OBJECT_API;

        struct GlobalStoreRestoreGuard {
            previous: Option<Arc<ECStore>>,
            bucket: String,
        }
        impl Drop for GlobalStoreRestoreGuard {
            fn drop(&mut self) {
                GLOBAL_OBJECT_API.store(self.previous.take());
                clear_bucket_overrides(&self.bucket);
            }
        }

        let (_dirs, store) = test_support::isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;

        let bucket = format!("large-cluster-override-{}", Uuid::new_v4().simple());
        let _restore = GlobalStoreRestoreGuard {
            previous: GLOBAL_OBJECT_API.swap(Some(Arc::clone(&store))),
            bucket: bucket.clone(),
        };

        store
            .make_bucket(&bucket, &crate::storage_api_contracts::bucket::MakeBucketOptions::default())
            .await
            .expect("create bucket");
        store
            .update_bucket_metadata_config(
                &bucket,
                crate::bucket::metadata::BUCKET_DURABILITY_CONFIG,
                br#"{"mode":"strict"}"#.to_vec(),
            )
            .await
            .expect("persist strict durability");
        store
            .update_bucket_metadata_config(
                &bucket,
                crate::bucket::metadata::BUCKET_ETAG_CONFIG,
                br#"{"algorithm":"xxh3"}"#.to_vec(),
            )
            .await
            .expect("persist xxh3 etag");

        // Configure a 16-node endpoint topology so reload_bucket_metadata takes the >=16-node path.
        let mut sixteen_endpoints = Vec::with_capacity(16);
        for node_idx in 0..16 {
            let mut ep = Endpoint::try_from(format!("http://node-{node_idx}:9000/data0").as_str()).expect("valid endpoint");
            ep.set_pool_index(0);
            ep.set_set_index(0);
            ep.set_disk_index(node_idx);
            sixteen_endpoints.push(ep);
        }
        let sixteen_pools = EndpointServerPools(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 16,
            endpoints: Endpoints::from(sixteen_endpoints),
            cmd_line: "large-cluster-override-test".to_string(),
            platform: "test".to_string(),
        }]);
        store.ctx.replace_endpoints(sixteen_pools);
        assert_eq!(store.endpoints().get_nodes().len(), 16);

        // Simulate an uncached peer that never cached `bucket` in metadata_map.
        let sys = bucket_metadata_sys_of(&store.ctx).expect("scoped metadata sys");
        sys.read().await.remove(&bucket).await;
        clear_bucket_overrides(&bucket);
        assert_eq!(bucket_durability::lookup(&bucket), None);
        assert!(!bucket_uses_xxh3_etag(&bucket));
        assert!(!sys.read().await.metadata_map.read().await.contains_key(&bucket));

        reload_bucket_metadata(Arc::clone(&store), &bucket)
            .await
            .expect("large-cluster uncached peer reload should succeed");

        assert_eq!(
            bucket_durability::lookup(&bucket),
            Some(DurabilityMode::Strict),
            ">=16-node uncached peer reload must sync strict fsync durability override"
        );
        assert!(
            bucket_uses_xxh3_etag(&bucket),
            ">=16-node uncached peer reload must sync xxh3 etag override"
        );
        assert!(
            !sys.read().await.metadata_map.read().await.contains_key(&bucket),
            ">=16-node uncached peer reload must not populate metadata_map"
        );

        // Clearing durability/etag on disk and reloading on the still-uncached peer must withdraw overrides.
        store
            .update_bucket_metadata_config(&bucket, crate::bucket::metadata::BUCKET_DURABILITY_CONFIG, Vec::new())
            .await
            .expect("clear durability config");
        store
            .update_bucket_metadata_config(&bucket, crate::bucket::metadata::BUCKET_ETAG_CONFIG, Vec::new())
            .await
            .expect("clear etag config");
        sys.read().await.remove(&bucket).await;
        // Re-seed stale overrides before reload to prove reload actively clears them.
        crate::disk::local::bucket_durability::set(&bucket, Some(DurabilityMode::Strict));
        crate::bucket::etag::set_bucket_xxh3_etag(&bucket, true);

        reload_bucket_metadata(Arc::clone(&store), &bucket)
            .await
            .expect("large-cluster reload after clearing overrides should succeed");
        assert_eq!(bucket_durability::lookup(&bucket), None);
        assert!(!bucket_uses_xxh3_etag(&bucket));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn large_cluster_uncached_peer_reload_fences_delayed_stale_reads_and_deletion() {
        use crate::bucket::etag::bucket_uses_xxh3_etag;
        use crate::disk::endpoint::Endpoint;
        use crate::disk::local::{DurabilityMode, bucket_durability};
        use crate::layout::endpoints::{EndpointServerPools, Endpoints, PoolEndpoints};
        use crate::runtime::global::GLOBAL_OBJECT_API;

        struct GlobalStoreRestoreGuard {
            previous: Option<Arc<ECStore>>,
            bucket: String,
        }
        impl Drop for GlobalStoreRestoreGuard {
            fn drop(&mut self) {
                GLOBAL_OBJECT_API.store(self.previous.take());
                clear_bucket_overrides(&self.bucket);
            }
        }

        let (_dirs, store) = test_support::isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;

        let bucket = format!("large-cluster-fence-{}", Uuid::new_v4().simple());
        let _restore = GlobalStoreRestoreGuard {
            previous: GLOBAL_OBJECT_API.swap(Some(Arc::clone(&store))),
            bucket: bucket.clone(),
        };

        store
            .make_bucket(&bucket, &crate::storage_api_contracts::bucket::MakeBucketOptions::default())
            .await
            .expect("create bucket");
        store
            .update_bucket_metadata_config(
                &bucket,
                crate::bucket::metadata::BUCKET_DURABILITY_CONFIG,
                br#"{"mode":"strict"}"#.to_vec(),
            )
            .await
            .expect("persist gen-1 strict durability");
        store
            .update_bucket_metadata_config(
                &bucket,
                crate::bucket::metadata::BUCKET_ETAG_CONFIG,
                br#"{"algorithm":"xxh3"}"#.to_vec(),
            )
            .await
            .expect("persist gen-1 xxh3 etag");

        let mut sixteen_endpoints = Vec::with_capacity(16);
        for node_idx in 0..16 {
            let mut ep = Endpoint::try_from(format!("http://node-{node_idx}:9000/data0").as_str()).expect("valid endpoint");
            ep.set_pool_index(0);
            ep.set_set_index(0);
            ep.set_disk_index(node_idx);
            sixteen_endpoints.push(ep);
        }
        store.ctx.replace_endpoints(EndpointServerPools(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 16,
            endpoints: Endpoints::from(sixteen_endpoints),
            cmd_line: "large-cluster-fence-test".to_string(),
            platform: "test".to_string(),
        }]));

        let sys_lock = bucket_metadata_sys_of(&store.ctx).expect("scoped metadata sys");
        let sys = sys_lock.read().await.clone();
        sys.remove(&bucket).await;
        clear_bucket_overrides(&bucket);

        // Case 1: Delayed uncached reload #1 reads Gen 1 (strict + xxh3) and pauses before publish.
        let expected_epoch_1 = sys.next_override_publish_epoch.load(std::sync::atomic::Ordering::Acquire) + 1;
        let entered_1 = Arc::new(tokio::sync::Notify::new());
        let release_1 = Arc::new(tokio::sync::Notify::new());
        *sys.uncached_reload_pause.lock().unwrap() = Some(UncachedReloadPause {
            bucket: bucket.clone(),
            epoch: expected_epoch_1,
            entered: Arc::clone(&entered_1),
            release: Arc::clone(&release_1),
        });

        let store_1 = Arc::clone(&store);
        let bucket_1 = bucket.clone();
        let reload_1 = tokio::spawn(async move { reload_bucket_metadata(store_1, &bucket_1).await });
        entered_1.notified().await;

        // While reload #1 is paused with Gen 1 in hand, advance disk metadata to Gen 2 (cleared overrides)
        // and run reload #2 to completion on the still-uncached peer.
        store
            .update_bucket_metadata_config(&bucket, crate::bucket::metadata::BUCKET_DURABILITY_CONFIG, Vec::new())
            .await
            .expect("clear durability to gen-2");
        store
            .update_bucket_metadata_config(&bucket, crate::bucket::metadata::BUCKET_ETAG_CONFIG, Vec::new())
            .await
            .expect("clear etag to gen-2");
        // Keep peer uncached so reload #2 also takes the >=16-node uncached path.
        sys.metadata_map.write().await.remove(&bucket);
        crate::disk::local::bucket_durability::set(&bucket, Some(DurabilityMode::Strict));
        crate::bucket::etag::set_bucket_xxh3_etag(&bucket, true);

        reload_bucket_metadata(Arc::clone(&store), &bucket)
            .await
            .expect("newer reload #2 should succeed");
        assert_eq!(bucket_durability::lookup(&bucket), None);
        assert!(!bucket_uses_xxh3_etag(&bucket));

        // Now release delayed reload #1 (carrying stale Gen 1). Publication must be fenced!
        release_1.notify_one();
        reload_1.await.expect("join reload #1").expect("reload #1 returns Ok");
        assert_eq!(
            bucket_durability::lookup(&bucket),
            None,
            "delayed older uncached reload must not overwrite newer durability setting"
        );
        assert!(
            !bucket_uses_xxh3_etag(&bucket),
            "delayed older uncached reload must not overwrite newer etag setting"
        );

        // Case 2: Delayed uncached reload reading strict + xxh3 must not resurrect overrides after removal.
        store
            .update_bucket_metadata_config(
                &bucket,
                crate::bucket::metadata::BUCKET_DURABILITY_CONFIG,
                br#"{"mode":"strict"}"#.to_vec(),
            )
            .await
            .expect("re-persist strict durability");
        store
            .update_bucket_metadata_config(
                &bucket,
                crate::bucket::metadata::BUCKET_ETAG_CONFIG,
                br#"{"algorithm":"xxh3"}"#.to_vec(),
            )
            .await
            .expect("re-persist xxh3 etag");
        sys.metadata_map.write().await.remove(&bucket);
        clear_bucket_overrides(&bucket);

        let expected_epoch_2 = sys.next_override_publish_epoch.load(std::sync::atomic::Ordering::Acquire) + 1;
        let entered_2 = Arc::new(tokio::sync::Notify::new());
        let release_2 = Arc::new(tokio::sync::Notify::new());
        *sys.uncached_reload_pause.lock().unwrap() = Some(UncachedReloadPause {
            bucket: bucket.clone(),
            epoch: expected_epoch_2,
            entered: Arc::clone(&entered_2),
            release: Arc::clone(&release_2),
        });

        let store_2 = Arc::clone(&store);
        let bucket_2 = bucket.clone();
        let reload_del = tokio::spawn(async move { reload_bucket_metadata(store_2, &bucket_2).await });
        entered_2.notified().await;

        // Concurrent bucket deletion removes metadata on the uncached peer.
        sys.remove(&bucket).await;
        assert_eq!(bucket_durability::lookup(&bucket), None);
        assert!(!bucket_uses_xxh3_etag(&bucket));

        release_2.notify_one();
        reload_del.await.expect("join reload_del").expect("reload_del returns Ok");
        assert_eq!(
            bucket_durability::lookup(&bucket),
            None,
            "delayed uncached reload must not resurrect durability override after deletion"
        );
        assert!(
            !bucket_uses_xxh3_etag(&bucket),
            "delayed uncached reload must not resurrect etag override after deletion"
        );
    }
}
