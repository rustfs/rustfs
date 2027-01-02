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

//! Server-side facade and ECStore/observability host wiring for
//! [`rustfs_on_demand_migration`].
//!
//! All provider clients, pull scheduling, list-through merging, runtime state,
//! and backfill orchestration live in the standalone `rustfs-on-demand-migration`
//! crate. This module implements its storage and outbound-client ports over
//! `crate::storage_api::on_demand_migration`, wires the `rustfs-obs` metrics
//! collector callbacks, and re-exports the complete public surface for the
//! rest of `rustfs`.

use crate::storage_api::on_demand_migration as storage_api;
use crate::storage_api::on_demand_migration::{NamespaceLocking as _, ObjectOperations as _};
use futures::future::BoxFuture;
use rustfs_obs::metrics::{
    OdmBackfillBucketStats, OnDemandMigrationBreakerState, OnDemandMigrationBucketStats,
    register_on_demand_migration_metrics_source,
};
use rustfs_on_demand_migration::backfill::{
    BACKFILL_CHECKPOINT_FILE, BACKFILL_LEASE_LOCK_PREFIX, BackfillCheckpoint, BackfillError, LocalBackfillObject,
    global_backfill_runner,
};
use rustfs_on_demand_migration::host::{
    BackfillLeaseGuard, BackfillStorage, BucketConfigCallback, FencedCheckpointAccess, OdmStorageError, OdmStorageHost,
    RawCheckpointBytes, StoredConfigBytes, install_storage_host,
};
use rustfs_on_demand_migration::remote_client::{
    PathStyle as OdmRemotePathStyle, RemoteCredentials as OdmRemoteCredentials, RemoteS3ClientError as OdmRemoteS3ClientError,
    RemoteS3EndpointSpec as OdmRemoteS3EndpointSpec, RemoteS3RetryPolicy as OdmRemoteS3RetryPolicy,
};
use rustfs_utils::egress::{OutboundDnsResolver, OutboundUrlError};
use rustfs_utils::http::metadata_compat::{SUFFIX_ODM_SOURCE_ETAG, has_internal_suffix};
use std::sync::Arc;
use std::time::Duration;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;
use url::Url;
use uuid::Uuid;

pub use rustfs_on_demand_migration::azure;
pub use rustfs_on_demand_migration::breaker;
#[cfg(feature = "gcs")]
pub use rustfs_on_demand_migration::gcs;
pub use rustfs_on_demand_migration::host;
pub use rustfs_on_demand_migration::list_through;
pub use rustfs_on_demand_migration::negative_cache;
pub use rustfs_on_demand_migration::pull;
pub use rustfs_on_demand_migration::remote_client;
pub use rustfs_on_demand_migration::source_client;
pub use rustfs_on_demand_migration::stats;
pub use rustfs_on_demand_migration::sys;

pub mod backfill {
    pub use super::EcstoreBackfillStorage;
    pub use rustfs_on_demand_migration::backfill::*;
}

pub mod config {
    pub use rustfs_on_demand_migration::config::*;

    use crate::storage_api::on_demand_migration as storage_api;
    use futures::future::BoxFuture;

    pub(super) fn decode_stored_config_storage(
        stored: Option<(Vec<u8>, time::OffsetDateTime)>,
    ) -> Result<Option<(OnDemandMigrationConfig, time::OffsetDateTime)>, storage_api::StorageError> {
        rustfs_on_demand_migration::config::decode_stored_config(stored).map_err(storage_api::StorageError::other)
    }

    pub(crate) fn get_config(
        bucket: &str,
    ) -> BoxFuture<'_, Result<Option<(OnDemandMigrationConfig, time::OffsetDateTime)>, storage_api::StorageError>> {
        Box::pin(async move {
            super::ensure_host_installed();
            decode_stored_config_storage(storage_api::get_on_demand_migration_config(bucket).await?)
        })
    }
}

pub use rustfs_on_demand_migration::{
    ApplyOutcome, AzureSourceConfig, BREAKER_FAILURE_THRESHOLD, BREAKER_FAILURE_WINDOW, BREAKER_HALF_OPEN_MAX_PROBES,
    BREAKER_OPEN_DURATION, Breaker, BreakerProbe, BreakerState, BreakerTransition, BreakerVerdict, BucketOdmState,
    EnqueueOutcome, FetchRequest, FilterConfig, GLOBAL_ON_DEMAND_MIGRATION_SYS, GaugeGuard, GcsSourceConfig, HeadPolicy,
    LIST_THROUGH_TOKEN_VERSION, LastSourceError, LatencyBucketSnapshot, ListEntryKey, ListPageError, ListThroughCursor,
    ListThroughMerger, ListThroughToken, ListThroughTokenError, LocalObject, MAX_LIST_FETCHES_PER_SIDE,
    MAX_LIST_NO_PROGRESS_PAGES, MAX_MULTIPART_PARTS, MergeOutcome, MergePick, MergeSide, NEGATIVE_CACHE_MAX_ENTRIES,
    NegativeCache, ON_DEMAND_MIGRATION_CONFIG_VERSION, OdmBucketSnapshot, OdmLookup, OdmOp, OdmOutcome, OdmStateError, OdmStats,
    OdmStatsSnapshot, OdmWriteBack, OnDemandMigrationConfig, OnDemandMigrationConfigError, OnDemandMigrationSys,
    PULL_MAX_RETRIES, PULL_RETRY_BASE_DELAYS, PathStyle, PolicyConfig, Provider, PullCompletion, PullError, PullFailureReason,
    PullFollower, PullLeader, PullOutcome, PullPath, PullQueue, PullReason, PullResult, PullSlot, PullSource, QueuedPullOutcome,
    RangeGetPolicy, SOURCE_LATENCY_BUCKET_BOUNDS_MS, SOURCE_LIST_MAX_RATE_WAIT, SOURCE_LIST_RATE_PER_SEC, SourceBody,
    SourceClient, SourceConfig, SourceCredentials, SourceError, SourceErrorPolicy, SourceGet, SourceHead, SourceIdleGuard,
    SourceLatencySnapshot, SourceListPlan, SourceListRateLimiter, SourceListRequest, SourceObject, SourcePage, SourceSse,
    SourceTimeout, TlsConfig, ValidationContext, WriteBackBody, WriteBackError, WriteBackOutcome, WriteBackPart,
    WriteBackRequest, commit_inline, commit_inline_with, decode_continuation_token, idle_guarded_body, is_multipart_etag,
    source_backend_spec, source_client_spec, source_list_plan,
};

// Keep the storage facade's `HTTPRangeSpec` alias referenced without touching
// `rustfs/src/storage_api.rs`.
const _: std::marker::PhantomData<storage_api::HTTPRangeSpec> = std::marker::PhantomData;

// ============================================================================
// Server host implementation for `rustfs-on-demand-migration`
// ============================================================================

struct RustFsOdmHost;

fn to_ecstore_remote_spec(spec: &OdmRemoteS3EndpointSpec) -> storage_api::remote_s3_client::RemoteS3EndpointSpec {
    storage_api::remote_s3_client::RemoteS3EndpointSpec {
        endpoint: spec.endpoint.clone(),
        secure: spec.secure,
        region: spec.region.clone(),
        path_style: match spec.path_style {
            OdmRemotePathStyle::Auto => storage_api::remote_s3_client::PathStyle::Auto,
            OdmRemotePathStyle::Path => storage_api::remote_s3_client::PathStyle::Path,
            OdmRemotePathStyle::VirtualHost => storage_api::remote_s3_client::PathStyle::VirtualHost,
        },
        credentials: spec.credentials.as_ref().map(|creds: &OdmRemoteCredentials| {
            storage_api::remote_s3_client::RemoteCredentials {
                access_key: creds.access_key.clone(),
                secret_key: creds.secret_key.clone(),
                session_token: creds.session_token.clone(),
                expiration: creds.expiration,
                account_id: creds.account_id.clone(),
            }
        }),
        skip_tls_verify: spec.skip_tls_verify,
        ca_cert_pem: spec.ca_cert_pem.clone(),
        connect_timeout: spec.connect_timeout,
        read_timeout: spec.read_timeout,
        operation_timeout: spec.operation_timeout,
        retry: match spec.retry {
            OdmRemoteS3RetryPolicy::Disabled => storage_api::remote_s3_client::RemoteS3RetryPolicy::Disabled,
            OdmRemoteS3RetryPolicy::Standard { max_attempts } => {
                storage_api::remote_s3_client::RemoteS3RetryPolicy::Standard { max_attempts }
            }
        },
        user_agent_suffix: spec.user_agent_suffix,
    }
}

fn map_remote_client_error(err: storage_api::remote_s3_client::RemoteS3ClientError) -> OdmRemoteS3ClientError {
    match err {
        storage_api::remote_s3_client::RemoteS3ClientError::BackendNotCompiled(backend) => {
            OdmRemoteS3ClientError::BackendNotCompiled(backend)
        }
        storage_api::remote_s3_client::RemoteS3ClientError::MissingCredentials => OdmRemoteS3ClientError::MissingCredentials,
        storage_api::remote_s3_client::RemoteS3ClientError::Credentials(msg) => OdmRemoteS3ClientError::Credentials(msg),
        storage_api::remote_s3_client::RemoteS3ClientError::InvalidEndpoint(msg) => OdmRemoteS3ClientError::InvalidEndpoint(msg),
        storage_api::remote_s3_client::RemoteS3ClientError::EndpointNotAllowed(err) => {
            OdmRemoteS3ClientError::EndpointNotAllowed(err)
        }
        storage_api::remote_s3_client::RemoteS3ClientError::InvalidCaPem(msg) => OdmRemoteS3ClientError::InvalidCaPem(msg),
    }
}

impl OdmStorageHost for RustFsOdmHost {
    fn build_remote_s3_config<'a>(
        &'a self,
        spec: &'a OdmRemoteS3EndpointSpec,
    ) -> BoxFuture<'a, Result<aws_sdk_s3::config::Builder, OdmRemoteS3ClientError>> {
        let ecstore_spec = to_ecstore_remote_spec(spec);
        Box::pin(async move {
            storage_api::remote_s3_client::build_remote_s3_config(&ecstore_spec)
                .await
                .map_err(map_remote_client_error)
        })
    }

    fn validate_remote_endpoint(&self, url: &Url) -> Result<(), OutboundUrlError> {
        storage_api::remote_s3_client::validate_remote_endpoint(url)
    }

    fn build_remote_endpoint_dns_resolver(&self, url: &Url) -> Result<OutboundDnsResolver, OdmRemoteS3ClientError> {
        storage_api::remote_s3_client::build_remote_endpoint_dns_resolver(url).map_err(map_remote_client_error)
    }

    fn validate_target_ca_pem(&self, ca_cert_pem: &str) -> Result<(), OdmRemoteS3ClientError> {
        storage_api::remote_s3_client::validate_target_ca_pem(ca_cert_pem).map_err(map_remote_client_error)
    }

    fn register_bucket_config_subscriber(&self, callback: BucketConfigCallback) -> bool {
        storage_api::register_bucket_config_subscriber(
            "on-demand-migration",
            storage_api::BUCKET_ON_DEMAND_MIGRATION_CONFIG,
            Box::new(move |bucket, _config_file, stored| {
                callback(bucket, stored.map(|(bytes, _, incarnation)| (bytes, incarnation)));
            }),
        )
    }
}

/// Ensures the ECStore-backed [`OdmStorageHost`] is installed in
/// `rustfs-on-demand-migration`. Idempotent.
pub(crate) fn ensure_host_installed() {
    let _ = install_storage_host(Arc::new(RustFsOdmHost));
}

// ============================================================================
// ECStore-backed `BackfillStorage` adapter
// ============================================================================

fn checkpoint_path(bucket: &str) -> String {
    format!("{}/{bucket}/{BACKFILL_CHECKPOINT_FILE}", storage_api::BUCKET_META_PREFIX)
}

fn lease_lock_key(bucket: &str) -> String {
    format!("{BACKFILL_LEASE_LOCK_PREFIX}{bucket}")
}

fn map_storage_error(err: storage_api::StorageError) -> OdmStorageError {
    match err {
        storage_api::StorageError::BucketNotFound(bucket) => OdmStorageError::BucketNotFound(bucket),
        storage_api::StorageError::PreconditionFailed => OdmStorageError::PreconditionFailed,
        other => OdmStorageError::Other(other.to_string()),
    }
}

struct EcstoreFencedCheckpointAccess<F> {
    api: Arc<storage_api::ECStore>,
    bucket: String,
    base_opts: storage_api::ObjectOptions,
    _fence: F,
}

impl<F: Send + Sync> FencedCheckpointAccess for EcstoreFencedCheckpointAccess<F> {
    fn read_raw(&self) -> BoxFuture<'_, Result<Option<RawCheckpointBytes>, OdmStorageError>> {
        Box::pin(async move {
            match storage_api::read_config_with_metadata(
                Arc::clone(&self.api),
                &checkpoint_path(&self.bucket),
                &storage_api::ObjectOptions::default(),
            )
            .await
            {
                Ok((data, info)) => Ok(Some((data, info.etag))),
                Err(storage_api::StorageError::ConfigNotFound) | Err(storage_api::StorageError::FileNotFound) => Ok(None),
                Err(err) => Err(map_storage_error(err)),
            }
        })
    }

    fn write_cas(&self, data: Vec<u8>, expected_etag: Option<&str>) -> BoxFuture<'_, Result<(), OdmStorageError>> {
        let preconditions = match expected_etag {
            Some(etag) => storage_api::HTTPPreconditions {
                if_match: Some(etag.to_string()),
                ..Default::default()
            },
            None => storage_api::HTTPPreconditions {
                if_none_match: Some("*".to_string()),
                ..Default::default()
            },
        };
        Box::pin(async move {
            let mut opts = self.base_opts.clone();
            opts.max_parity = true;
            opts.write_completion = storage_api::WriteCompletion::TailDrained;
            opts.http_preconditions = Some(preconditions);
            storage_api::save_config_with_opts(Arc::clone(&self.api), &checkpoint_path(&self.bucket), data, &opts)
                .await
                .map_err(map_storage_error)
        })
    }
}

/// [`BackfillStorage`] implementation backed by a live [`storage_api::ECStore`].
pub struct EcstoreBackfillStorage {
    api: storage_api::DynamicECStoreHandle,
}

impl EcstoreBackfillStorage {
    pub fn new(api: Arc<storage_api::ECStore>) -> Arc<Self> {
        ensure_host_installed();
        Arc::new(Self {
            api: api.dynamic_handle(),
        })
    }
}

impl BackfillStorage for EcstoreBackfillStorage {
    fn local_object<'a>(
        &'a self,
        bucket: &'a str,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<LocalBackfillObject>, OdmStorageError>> {
        Box::pin(async move {
            let info = match self
                .api
                .current()
                .get_object_info(bucket, key, &storage_api::ObjectOptions::default())
                .await
            {
                Ok(info) => info,
                Err(err) if err.is_not_found() => return Ok(None),
                Err(err) => return Err(map_storage_error(err)),
            };
            if info.delete_marker {
                return Ok(None);
            }
            let source_etag = info
                .user_defined
                .iter()
                .find(|(name, _)| has_internal_suffix(name, SUFFIX_ODM_SOURCE_ETAG))
                .map(|(_, value)| value.clone())
                .filter(|value| !value.is_empty())
                .or_else(|| info.etag.clone());
            Ok(Some(LocalBackfillObject {
                size: u64::try_from(info.size).unwrap_or(0),
                source_etag,
            }))
        })
    }

    fn config_bytes<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<Option<StoredConfigBytes>, OdmStorageError>> {
        Box::pin(async move {
            let live_api = self.api.current();
            storage_api::get_on_demand_migration_config_in(&live_api, bucket)
                .await
                .map_err(map_storage_error)
        })
    }

    fn read_checkpoint_raw<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<Option<RawCheckpointBytes>, OdmStorageError>> {
        Box::pin(async move {
            let live_api = self.api.current();
            match storage_api::read_config_with_metadata(
                live_api,
                &checkpoint_path(bucket),
                &storage_api::ObjectOptions::default(),
            )
            .await
            {
                Ok((data, info)) => Ok(Some((data, info.etag))),
                Err(storage_api::StorageError::ConfigNotFound) | Err(storage_api::StorageError::FileNotFound) => Ok(None),
                Err(err) => Err(map_storage_error(err)),
            }
        })
    }

    fn acquire_lease_lock<'a>(
        &'a self,
        bucket: &'a str,
        timeout: Option<Duration>,
    ) -> BoxFuture<'a, Result<BackfillLeaseGuard, BackfillError>> {
        Box::pin(async move {
            let timeout = timeout.unwrap_or_else(storage_api::get_lock_acquire_timeout);
            let lock = self
                .api
                .current()
                .new_ns_lock(storage_api::RUSTFS_META_BUCKET, &lease_lock_key(bucket))
                .await
                .map_err(map_storage_error)?;
            let guard = lock
                .get_write_lock_quiet(timeout)
                .await
                .map_err(|_| BackfillError::LeaseBusy(bucket.to_string()))?;
            Ok(BackfillLeaseGuard::new(guard))
        })
    }

    fn bucket_incarnation_id_from_disk<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<Uuid, OdmStorageError>> {
        Box::pin(async move {
            self.api
                .current()
                .bucket_incarnation_id_from_disk(bucket)
                .await
                .map_err(map_storage_error)
        })
    }

    fn acquire_bucket_incarnation_fence<'a>(
        &'a self,
        bucket: &'a str,
        incarnation_id: Uuid,
        config_revision: Option<OffsetDateTime>,
    ) -> BoxFuture<'a, Result<Box<dyn FencedCheckpointAccess>, OdmStorageError>> {
        Box::pin(async move {
            let api = self.api.current();
            let mut base_opts = storage_api::ObjectOptions::default();
            let fence = if let Some(revision) = config_revision {
                let fence = storage_api::BucketSettingsSnapshot::fence_migration_revision(&api, bucket, incarnation_id, revision)
                    .await
                    .map_err(map_storage_error)?;
                fence.attach_to_object_options(&mut base_opts);
                (None, Some(fence))
            } else {
                let fence = api
                    .acquire_bucket_incarnation_fence(bucket, incarnation_id)
                    .await
                    .map_err(map_storage_error)?;
                fence.attach_to_object_options(&mut base_opts);
                (Some(fence), None)
            };
            Ok(Box::new(EcstoreFencedCheckpointAccess {
                api,
                bucket: bucket.to_string(),
                base_opts,
                _fence: fence,
            }) as Box<dyn FencedCheckpointAccess>)
        })
    }

    fn background_cancel_token(&self) -> Option<CancellationToken> {
        self.api.current().background_cancel_token()
    }

    fn local_node_name(&self) -> BoxFuture<'static, String> {
        Box::pin(async move { rustfs_common::get_global_local_node_name().await })
    }
}

// ============================================================================
// Observability projection (`rustfs-obs` metrics callback wiring)
// ============================================================================

pub(crate) fn register_metrics() {
    ensure_host_installed();
    register_on_demand_migration_metrics_source(snapshot, backfill_snapshot);
}

fn on_demand_migration_stats_from_snapshot(snapshot: OdmBucketSnapshot) -> OnDemandMigrationBucketStats {
    let stats = snapshot.stats;
    OnDemandMigrationBucketStats {
        bucket: snapshot.bucket,
        requests_total: stats.requests_total,
        pulled_bytes_total: stats.pulled_bytes_total,
        pulled_objects_total: stats.pulled_objects_total,
        pull_failures_total: stats.pull_failures_total,
        inflight_pulls: stats.inflight_pulls,
        queue_depth: stats.queue_depth,
        source_latency_buckets: stats
            .source_latency
            .buckets
            .into_iter()
            .map(|bucket| (bucket.le_ms, bucket.count))
            .collect(),
        source_latency_count: stats.source_latency.count,
        source_latency_sum_ms: stats.source_latency.sum_ms,
        breaker_state: match stats.breaker_state {
            BreakerState::Closed => OnDemandMigrationBreakerState::Closed,
            BreakerState::HalfOpen => OnDemandMigrationBreakerState::HalfOpen,
            BreakerState::Open => OnDemandMigrationBreakerState::Open,
        },
    }
}

/// Every bucket with live on-demand migration state on this node, sorted by
/// name. Empty while the module switch is off.
fn snapshot() -> Vec<OnDemandMigrationBucketStats> {
    OnDemandMigrationSys::get()
        .snapshot()
        .into_iter()
        .map(on_demand_migration_stats_from_snapshot)
        .collect()
}

fn on_demand_migration_backfill_stats_from_checkpoint(bucket: String, checkpoint: BackfillCheckpoint) -> OdmBackfillBucketStats {
    OdmBackfillBucketStats {
        bucket,
        state: checkpoint.state.as_str().to_string(),
        listed: checkpoint.listed,
        enqueued: checkpoint.enqueued,
        pulled: checkpoint.pulled,
        skipped_existing: checkpoint.skipped_existing,
        failed: checkpoint.failed,
        bytes: checkpoint.bytes,
    }
}

/// Backfill jobs running on this node, sorted by bucket. Empty until the
/// runner is installed, and empty again once a job finishes: the series are
/// per-node job progress, not a cluster-wide history.
fn backfill_snapshot() -> Vec<OdmBackfillBucketStats> {
    global_backfill_runner()
        .map(|runner| {
            runner
                .local_job_snapshots()
                .into_iter()
                .map(|(bucket, checkpoint)| on_demand_migration_backfill_stats_from_checkpoint(bucket, checkpoint))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::on_demand_migration::backfill::{
        BACKFILL_CHECKPOINT_FORMAT_VERSION, BACKFILL_LEASE, BackfillOwner, BackfillRequest, BackfillState, read_checkpoint,
        write_checkpoint_for_test,
    };
    use crate::storage_api::on_demand_migration::StorageError as Error;
    use crate::storage_api::on_demand_migration::test_support::{
        BUCKET_LIFECYCLE_LOCK_OBJECT, BUCKET_ON_DEMAND_MIGRATION_CONFIG, BucketMetadata, BucketMetadataSys,
        BucketOperations as _, PutObjectCommitBarrier, PutObjectCommitPause, init_bucket_metadata_sys,
        isolated_store_over_temp_disks,
    };
    use std::collections::BTreeMap;
    use time::OffsetDateTime;

    fn ts(unix: i64) -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(unix).expect("timestamp")
    }

    fn sample_checkpoint(node: &str, config_updated_at: OffsetDateTime, now: OffsetDateTime) -> BackfillCheckpoint {
        let req = BackfillRequest::default();
        BackfillCheckpoint {
            format_version: BACKFILL_CHECKPOINT_FORMAT_VERSION,
            job_id: Uuid::new_v4(),
            state: BackfillState::Running,
            config_updated_at,
            prefix: req.prefix,
            skip_existing: req.skip_existing,
            dry_run: req.dry_run,
            continuation_token: None,
            listed: 0,
            enqueued: 0,
            pulled: 0,
            skipped_existing: 0,
            failed: 0,
            bytes: 0,
            last_key: None,
            last_error: None,
            failed_keys: Vec::new(),
            started_at: now,
            updated_at: now,
            owner: Some(BackfillOwner {
                node: node.to_string(),
                lease_until: now + BACKFILL_LEASE,
            }),
            extra: BTreeMap::new(),
        }
    }

    #[test]
    fn on_demand_migration_snapshot_projects_counters_and_breaker_state() {
        // Pin the runtime wire snapshot and its observability projection together.
        let snapshot: OdmBucketSnapshot = serde_json::from_value(serde_json::json!({
            "bucket": "photos",
            "provider": "minio",
            "endpoint_host": "source.example.com",
            "applied_at": "2026-09-02T10:00:00Z",
            "client_error": null,
            "negative_cache_entries": 0,
            "inflight_keys": 1,
            "max_concurrent_pulls": 8,
            "stats": {
                "requests_total": {"get": {"source_hit": 2}},
                "pulled_bytes_total": 4096,
                "pulled_objects_total": {"inline": 1},
                "pull_failures_total": {"source_timeout": 1},
                "inflight_pulls": 1,
                "queue_depth": 2,
                "source_latency": {
                    "buckets": [{"le_ms": 5, "count": 1}, {"le_ms": 10, "count": 2}],
                    "count": 3,
                    "sum_ms": 90753
                },
                "last_source_error": {"class": "server_error", "at": "2026-09-02T10:00:00Z"},
                "breaker_state": "open"
            }
        }))
        .expect("runtime snapshot decodes");

        let stats = on_demand_migration_stats_from_snapshot(snapshot);

        assert_eq!(stats.bucket, "photos");
        assert_eq!(stats.requests_total["get"]["source_hit"], 2);
        assert_eq!(stats.pulled_bytes_total, 4096);
        assert_eq!(stats.pulled_objects_total["inline"], 1);
        assert_eq!(stats.pull_failures_total["source_timeout"], 1);
        assert_eq!(stats.inflight_pulls, 1);
        assert_eq!(stats.queue_depth, 2);
        assert_eq!(stats.source_latency_buckets, vec![(5, 1), (10, 2)]);
        assert_eq!(stats.source_latency_count, 3);
        assert_eq!(stats.source_latency_sum_ms, 90_753);
        assert_eq!(stats.breaker_state, OnDemandMigrationBreakerState::Open);
    }

    /// rustfs/backlog#2148: the accessor reports absence as `Ok(None)` and a
    /// stored payload it cannot parse as a typed error, never as a default
    /// and never as `ConfigNotFound`.
    #[tokio::test]
    async fn get_on_demand_migration_config_distinguishes_absent_from_corrupt() {
        const ODM_JSON: &[u8] = br#"{"source":{"provider":"minio","endpoint":"https://legacy.example.com:9000","region":"auto","bucket":"legacy-bucket","credentials":{"access_key":"AK","secret_key":"SK"}}}"#;

        let (_dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = BucketMetadataSys::new(ecstore);
        let bucket = "odm-accessor";

        sys.set(bucket.to_string(), Arc::new(BucketMetadata::new(bucket))).await;
        assert_eq!(
            config::decode_stored_config_storage(sys.get_on_demand_migration_config(bucket).await.unwrap()).unwrap(),
            None
        );

        let mut corrupt = BucketMetadata::new(bucket);
        corrupt.on_demand_migration_config_json = br#"{"source":{"provider":"s3"},"bogus":1}"#.to_vec();
        sys.set(bucket.to_string(), Arc::new(corrupt)).await;
        let err = config::decode_stored_config_storage(sys.get_on_demand_migration_config(bucket).await.unwrap())
            .expect_err("corrupt config must not read as a default");
        assert_ne!(err, Error::ConfigNotFound, "corruption must not be reported as absence");
        let typed = match &err {
            Error::Io(io) => io
                .get_ref()
                .and_then(|source| source.downcast_ref::<OnDemandMigrationConfigError>()),
            _ => None,
        };
        assert!(
            matches!(typed, Some(OnDemandMigrationConfigError::Malformed(_))),
            "typed parse error must survive the Result boundary, got: {err:?}"
        );

        let mut valid = BucketMetadata::new(bucket);
        valid
            .update_config(BUCKET_ON_DEMAND_MIGRATION_CONFIG, ODM_JSON.to_vec())
            .unwrap();
        let stamped = valid.on_demand_migration_config_updated_at;
        sys.set(bucket.to_string(), Arc::new(valid)).await;
        let (decoded, updated_at) =
            config::decode_stored_config_storage(sys.get_on_demand_migration_config(bucket).await.unwrap())
                .unwrap()
                .expect("stored config is returned");
        assert_eq!(decoded, OnDemandMigrationConfig::from_json(ODM_JSON).unwrap());
        assert_eq!(updated_at, stamped);
    }

    #[tokio::test]
    async fn cancelled_checkpoint_waiter_keeps_bucket_fenced_until_commit_finishes() {
        for (suffix, pause) in [
            ("before", PutObjectCommitPause::BeforeQuotaRename),
            ("after", PutObjectCommitPause::AfterRenameQuorum),
        ] {
            let bucket = format!("backfill-cancel-tail-{suffix}");
            let (_dirs, store) = isolated_store_over_temp_disks().await;
            init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
            store
                .make_bucket(&bucket, &Default::default())
                .await
                .expect("create test bucket");
            let original_incarnation = store
                .bucket_incarnation_id_from_disk(&bucket)
                .await
                .expect("test bucket identity");
            let storage: Arc<dyn BackfillStorage> = EcstoreBackfillStorage::new(Arc::clone(&store));
            let checkpoint = sample_checkpoint("node-a", ts(1_700_000_000), ts(1_700_000_001));
            let barrier = PutObjectCommitBarrier::install(storage_api::RUSTFS_META_BUCKET, &checkpoint_path(&bucket), pause);
            let writer_storage = Arc::clone(&storage);
            let writer_bucket = bucket.clone();
            let waiter = tokio::spawn(async move {
                write_checkpoint_for_test(&writer_storage, &writer_bucket, original_incarnation, &checkpoint, None).await
            });
            barrier.wait_until_paused().await;
            waiter.abort();
            assert!(waiter.await.expect_err("caller aborted").is_cancelled());

            let lifecycle_lock = store
                .new_ns_lock(&bucket, BUCKET_LIFECYCLE_LOCK_OBJECT)
                .await
                .expect("lifecycle lock");
            {
                let mut probe = std::pin::pin!(lifecycle_lock.get_write_lock(Duration::from_secs(1)));
                assert!(
                    futures::poll!(probe.as_mut()).is_pending(),
                    "lifecycle writer must first try to acquire the lock"
                );
                assert!(
                    tokio::time::timeout(Duration::from_millis(100), probe.as_mut())
                        .await
                        .is_err(),
                    "the checkpoint owner must retain the user bucket lifecycle read lock after caller cancellation"
                );
            }

            let delete_api = Arc::clone(&store);
            let delete_bucket = bucket.clone();
            let mut deletion = tokio::spawn(async move { delete_api.delete_bucket(&delete_bucket, &Default::default()).await });
            assert!(
                tokio::time::timeout(Duration::from_millis(100), &mut deletion).await.is_err(),
                "DeleteBucket must wait for the checkpoint owner after its caller aborts"
            );
            barrier.release();
            tokio::time::timeout(Duration::from_secs(10), deletion)
                .await
                .expect("commit must drain and release its lifecycle guard")
                .expect("delete task")
                .expect("delete original bucket");
            store
                .make_bucket(&bucket, &Default::default())
                .await
                .expect("recreate bucket");
            assert_ne!(
                original_incarnation,
                store.bucket_incarnation_id_from_disk(&bucket).await.expect("new identity")
            );
            assert!(
                read_checkpoint(storage.as_ref(), &bucket)
                    .await
                    .expect("read recreated bucket")
                    .is_none(),
                "no old checkpoint may outlive bucket deletion"
            );
        }
    }

    #[tokio::test]
    async fn stale_checkpoint_writer_cannot_resurrect_or_overwrite_a_recreated_bucket() {
        let bucket = "backfill-incarnation";
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        store
            .make_bucket(bucket, &Default::default())
            .await
            .expect("create test bucket");
        let old_incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("test bucket identity");
        let storage: Arc<dyn BackfillStorage> = EcstoreBackfillStorage::new(Arc::clone(&store));
        let old = sample_checkpoint("node-a", ts(1_700_000_000), ts(1_700_000_001));
        let old_etag = write_checkpoint_for_test(&storage, bucket, old_incarnation, &old, None)
            .await
            .expect("old checkpoint");

        store
            .delete_bucket(bucket, &Default::default())
            .await
            .expect("delete original bucket");
        store.make_bucket(bucket, &Default::default()).await.expect("recreate bucket");
        let current_incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("new identity");
        assert_ne!(old_incarnation, current_incarnation);
        assert!(
            read_checkpoint(storage.as_ref(), bucket)
                .await
                .expect("read after recreation")
                .is_none()
        );
        for expected_etag in [None, Some(old_etag.as_str())] {
            let error = write_checkpoint_for_test(&storage, bucket, old_incarnation, &old, expected_etag)
                .await
                .expect_err("stale writer rejected");
            assert!(matches!(error, BackfillError::Storage(OdmStorageError::BucketNotFound(_))));
        }
        assert!(
            read_checkpoint(storage.as_ref(), bucket)
                .await
                .expect("stale writer left no checkpoint")
                .is_none()
        );

        let current = sample_checkpoint("node-b", ts(1_700_000_000), ts(1_700_000_002));
        let current_etag = write_checkpoint_for_test(&storage, bucket, current_incarnation, &current, None)
            .await
            .expect("current checkpoint");
        let error = write_checkpoint_for_test(&storage, bucket, old_incarnation, &old, Some(&current_etag))
            .await
            .expect_err("old identity cannot overwrite a matching ETag");
        assert!(matches!(error, BackfillError::Storage(OdmStorageError::BucketNotFound(_))));
        let stored = read_checkpoint(storage.as_ref(), bucket)
            .await
            .expect("read current checkpoint")
            .expect("current checkpoint remains");
        assert_eq!(stored.etag, current_etag);
        assert_eq!(stored.checkpoint, current);
    }
}
