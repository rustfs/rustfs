// Copyright 2026 RustFS Team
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

//! Distributed S3 Express One Zone (Directory Buckets) application service bridging
//! [`rustfs_s3express::ExpressEngine`] with ECStore quorum storage, distributed namespace locks,
//! cluster-wide session revocation watermarks, and IAM/policy authorization.

use super::storage_api::express_usecase::contract::bucket::{BucketOperations, BucketOptions};
use super::storage_api::express_usecase::contract::http::HTTPPreconditions;
use super::storage_api::express_usecase::contract::namespace::NamespaceLocking;
use super::storage_api::express_usecase::contract::object::{ObjectIO, ObjectOperations};
use super::storage_api::express_usecase::contract::range::HTTPRangeSpec;
use super::storage_api::express_usecase::{
    BucketVersioningSys, DirectoryPublication, ECStore, GetObjectReader, PoolMeta, RUSTFS_META_BUCKET, StorageError,
    StorageObjectOptions as ObjectOptions, StoragePutObjReader as PutObjReader, WriteCompletion, get_opts,
    is_err_bucket_not_found, is_err_object_not_found, is_err_version_not_found,
};
use crate::app::RequestEnvelope;
use crate::runtime_sources::{
    AppContext, ServerContextSlot, current_action_credentials_shared, current_object_store_handle_for_context, current_region,
};
use http::{HeaderMap, StatusCode};
use rustfs_s3_ops::S3Operation;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result};
use rustfs_s3express::checksum::{ExpressChecksumAlgorithm, ExpressChecksumType};
use rustfs_s3express::encryption::{
    DirectoryBucketEncryptionConfig, DirectoryEncryptionIdentity, DirectorySseAlgorithm, resolve_and_validate_write_encryption,
};
use rustfs_s3express::naming::{
    directory_access_point_arn, internal_physical_key, parse_directory_bucket_az, validate_directory_access_point_name,
    validate_directory_bucket_name,
};
use rustfs_s3express::session::{
    IssueSessionRequest, IssuedSession, RevocationWatermark, SealedSessionPayload, SessionEncryptionSpec, SessionMode,
};
use rustfs_s3express::state::{
    AccessPointRecord, AccessPointScope, CommandResult, DirectoryBucketRecord, DirectoryLifecycleConfig, DirectoryListPage,
    DirectoryObjectEntry, InventoryConfiguration, MAX_SINGLE_APPEND_BYTES, MetricsConfiguration, MultipartPartRecord,
    MultipartUploadRecord, ObjectConditions, PhysicalSegmentRef, PrecomputedSegmentCrcs, ZonalCommand, ZonalStateMachine,
};
use rustfs_s3express::zones::{
    ENV_RUSTFS_ZONE_ID, ENV_RUSTFS_ZONES, PoolIdentityRecord, ZoneTopologyRegistry, configured_zones, directory_zone_digest,
};
use rustfs_s3express::{
    ExpressEngine, ExpressError, global_express_engine, install_global_express_engine, install_global_express_sync_hook,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncReadExt;
use tracing::warn;
use uuid::Uuid;

// The writer owns at most one small, private checkpoint. It never borrows
// engine.state, whose local counters can change independently of a commit.
static LOCAL_EXPRESS_COMMIT_LOCK: tokio::sync::Mutex<Option<transaction::Publication>> = tokio::sync::Mutex::const_new(None);

const EXPRESS_STATE_META_KEY: &str = "s3express/state.json";
const EXPRESS_REVOCATION_META_KEY: &str = ECStore::EXPRESS_REVOCATION_META_KEY;
const EXPRESS_LOCK_OBJECT: &str = "s3express/zonal-log.lock";
const DEFAULT_ACCOUNT_ID: &str = "123456789012";
const MAX_CHECKPOINT_READ_BYTES: u64 = 256 * 1024 * 1024;
const MAX_META_READ_BYTES: u64 = 16 * 1024 * 1024;
const EXPRESS_MEMORY_PAGE_BYTES: u64 = 64 * 1024;
const MIN_EXPRESS_MEMORY_BUDGET_BYTES: u64 = 64 * 1024 * 1024;
const MAX_EXPRESS_MEMORY_BUDGET_BYTES: u64 = 64 * 1024 * 1024 * 1024;
const DEFAULT_MIN_EXPRESS_MEMORY_BUDGET_BYTES: u64 = 512 * 1024 * 1024;
const DEFAULT_MAX_EXPRESS_MEMORY_BUDGET_BYTES: u64 = 8 * 1024 * 1024 * 1024;
const EXPRESS_MEMORY_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
const ENV_RUSTFS_S3EXPRESS_MEMORY_BUDGET_BYTES: &str = "RUSTFS_S3EXPRESS_MEMORY_BUDGET_BYTES";

struct ExpressMemoryBudget {
    semaphore: Arc<tokio::sync::Semaphore>,
    max_pages: u32,
}

impl ExpressMemoryBudget {
    fn from_budget_bytes(bytes: u64) -> Self {
        let clamped = bytes.clamp(MIN_EXPRESS_MEMORY_BUDGET_BYTES, MAX_EXPRESS_MEMORY_BUDGET_BYTES);
        let pages = u32::try_from(clamped.div_ceil(EXPRESS_MEMORY_PAGE_BYTES))
            .unwrap_or(u32::MAX / 8)
            .clamp(1, u32::MAX / 8);
        Self {
            semaphore: Arc::new(tokio::sync::Semaphore::new(pages as usize)),
            max_pages: pages,
        }
    }

    fn from_env_or_system() -> Self {
        if let Some(explicit) = std::env::var(ENV_RUSTFS_S3EXPRESS_MEMORY_BUDGET_BYTES)
            .ok()
            .and_then(|raw| raw.trim().parse::<u64>().ok())
        {
            return Self::from_budget_bytes(explicit);
        }
        let host_total = sysinfo::System::new()
            .ok()
            .map(|mut sys| {
                sys.refresh_memory();
                sys.total_memory()
            })
            .filter(|&bytes| bytes > 0);
        let default_bytes = host_total
            .map(|total| (total / 4).clamp(DEFAULT_MIN_EXPRESS_MEMORY_BUDGET_BYTES, DEFAULT_MAX_EXPRESS_MEMORY_BUDGET_BYTES))
            .unwrap_or(2 * 1024 * 1024 * 1024);
        Self::from_budget_bytes(default_bytes)
    }

    fn pages_for_bytes(bytes: u64) -> u32 {
        if bytes == 0 {
            return 0;
        }
        u32::try_from(bytes.div_ceil(EXPRESS_MEMORY_PAGE_BYTES)).unwrap_or(u32::MAX)
    }

    async fn acquire(&self, bytes: u64) -> Result<ExpressMemoryLease, ExpressError> {
        let mut lease = ExpressMemoryLease::empty();
        lease.grow_with_budget(self, bytes).await?;
        Ok(lease)
    }
}

/// RAII memory admission lease accounting buffered S3 Express payloads in `64 KiB` pages.
pub(crate) struct ExpressMemoryLease {
    permits: Vec<tokio::sync::OwnedSemaphorePermit>,
    reserved_pages: u32,
}

impl ExpressMemoryLease {
    pub(crate) fn empty() -> Self {
        Self {
            permits: Vec::new(),
            reserved_pages: 0,
        }
    }

    pub(crate) async fn grow_to(&mut self, total_bytes: u64) -> Result<(), ExpressError> {
        self.grow_with_budget(&EXPRESS_MEMORY_BUDGET, total_bytes).await
    }

    async fn grow_with_budget(&mut self, budget: &ExpressMemoryBudget, total_bytes: u64) -> Result<(), ExpressError> {
        let needed_pages = ExpressMemoryBudget::pages_for_bytes(total_bytes);
        if needed_pages <= self.reserved_pages {
            return Ok(());
        }
        if needed_pages > budget.max_pages {
            return Err(ExpressError::Custom {
                status: 503,
                code: "SlowDown".into(),
                message: "S3 Express payload exceeds configured node memory budget".into(),
            });
        }
        let delta = needed_pages - self.reserved_pages;
        let permit = tokio::time::timeout(EXPRESS_MEMORY_WAIT_TIMEOUT, Arc::clone(&budget.semaphore).acquire_many_owned(delta))
            .await
            .map_err(|_| ExpressError::Custom {
                status: 503,
                code: "SlowDown".into(),
                message: "S3 Express node memory budget saturated; please retry with backoff".into(),
            })?
            .map_err(|_| ExpressError::ServiceUnavailable("S3 Express memory admission closed".into()))?;
        self.permits.push(permit);
        self.reserved_pages = needed_pages;
        Ok(())
    }
}

static EXPRESS_MEMORY_BUDGET: std::sync::LazyLock<ExpressMemoryBudget> =
    std::sync::LazyLock::new(ExpressMemoryBudget::from_env_or_system);

pub(crate) async fn acquire_express_memory_lease(bytes: u64) -> Result<ExpressMemoryLease, ExpressError> {
    EXPRESS_MEMORY_BUDGET.acquire(bytes).await
}

pub(crate) fn resolve_configured_account_id(raw: Option<&str>) -> String {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| DEFAULT_ACCOUNT_ID.to_owned())
}

pub(crate) fn configured_account_id() -> String {
    resolve_configured_account_id(std::env::var("RUSTFS_ACCOUNT_ID").ok().as_deref())
}

/// Resolved directory bucket target (either addressed directly or via a `--<az>--xa-s3` access point alias).
#[derive(Debug, Clone)]
pub(crate) struct DirectoryTarget {
    pub(crate) bucket_name: String,
    pub(crate) via_access_point: bool,
    pub(crate) ap_record: Option<AccessPointRecord>,
    // Only AP routing reads the authoritative bucket together with the alias.
    // A plain bucket hit may just be a local routing hint.
    ap_bucket_location: Option<BucketLocation>,
}

#[derive(Debug, Clone)]
pub(crate) struct BucketLocation {
    pub(crate) arn: String,
    pub(crate) zone_id: String,
}

impl From<&DirectoryBucketRecord> for BucketLocation {
    fn from(bucket: &DirectoryBucketRecord) -> Self {
        Self {
            arn: bucket.arn.clone(),
            zone_id: bucket.zone_id.clone(),
        }
    }
}

impl DirectoryTarget {
    // Only for the immediate endpoint check after resolving this target. This
    // projection contains no policy, credentials or authorization decision.
    pub(crate) async fn initial_location(&self, context: Option<&AppContext>) -> Result<BucketLocation, ExpressError> {
        if let Some(location) = &self.ap_bucket_location {
            return Ok(location.clone());
        }
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        with_active_bucket(&engine, &self.bucket_name, |bucket| bucket.into())
    }
}

struct ExpressSyncHookThrottle {
    per_bucket_last_sync: HashMap<String, std::time::Instant>,
    global_tokens: f64,
    last_refill: Option<std::time::Instant>,
    last_absent_probe: Option<std::time::Instant>,
}

const EXPRESS_SYNC_COOLDOWN: Duration = Duration::from_millis(500);
const EXPRESS_ABSENT_PROBE_COOLDOWN: Duration = Duration::from_secs(5);
const EXPRESS_SYNC_MAX_TRACKED_BUCKETS: usize = 512;
const EXPRESS_SYNC_GLOBAL_BURST: f64 = 16.0;
const EXPRESS_SYNC_GLOBAL_REFILL_PER_SEC: f64 = 16.0;

impl ExpressSyncHookThrottle {
    fn new() -> Self {
        Self {
            per_bucket_last_sync: HashMap::new(),
            global_tokens: EXPRESS_SYNC_GLOBAL_BURST,
            last_refill: None,
            last_absent_probe: None,
        }
    }

    /// Returns `true` if a sync for `bucket_key` is permitted now.
    /// Per-bucket cooldown isolates forged probes against one bucket name from suppressing
    /// refreshes for other buckets, while the global token bucket caps distinct-name floods.
    fn try_admit_sync(&mut self, bucket_key: &str, now: std::time::Instant) -> bool {
        if self
            .per_bucket_last_sync
            .get(bucket_key)
            .is_some_and(|last| now.saturating_duration_since(*last) < EXPRESS_SYNC_COOLDOWN)
        {
            return false;
        }
        if let Some(last) = self.last_refill {
            let elapsed = now.saturating_duration_since(last).as_secs_f64();
            self.global_tokens =
                (self.global_tokens + elapsed * EXPRESS_SYNC_GLOBAL_REFILL_PER_SEC).min(EXPRESS_SYNC_GLOBAL_BURST);
        }
        self.last_refill = Some(now);
        if self.global_tokens < 1.0 {
            return false;
        }
        self.global_tokens -= 1.0;
        true
    }

    fn record_sync(&mut self, bucket_key: String, now: std::time::Instant) {
        if self.per_bucket_last_sync.len() >= EXPRESS_SYNC_MAX_TRACKED_BUCKETS
            && !self.per_bucket_last_sync.contains_key(&bucket_key)
        {
            self.per_bucket_last_sync
                .retain(|_, last| now.saturating_duration_since(*last) < EXPRESS_SYNC_COOLDOWN);
            if self.per_bucket_last_sync.len() >= EXPRESS_SYNC_MAX_TRACKED_BUCKETS
                && let Some(oldest_key) = self
                    .per_bucket_last_sync
                    .iter()
                    .min_by_key(|(_, ts)| **ts)
                    .map(|(k, _)| k.clone())
            {
                self.per_bucket_last_sync.remove(&oldest_key);
            }
        }
        self.per_bucket_last_sync.insert(bucket_key, now);
        self.last_absent_probe = None;
    }
}

static EXPRESS_SYNC_HOOK_THROTTLE: std::sync::LazyLock<tokio::sync::Mutex<ExpressSyncHookThrottle>> =
    std::sync::LazyLock::new(|| tokio::sync::Mutex::new(ExpressSyncHookThrottle::new()));

/// Register the global cluster sync callback used by `rustfs-gateway-adapter` on cross-node session misses.
///
/// Serializes concurrent pre-authentication refreshes with per-bucket cooldown + bounded global
/// token bucket so a forged probe against one bucket cannot suppress refreshes for another bucket,
/// and refuses to lazily initialize the Express engine when `.rustfs.sys/s3express/state.json` does not exist.
pub(crate) fn install_express_sync_hook(server_ctx: Arc<ServerContextSlot>) {
    install_global_express_sync_hook(Arc::new(move |bucket_hint: Option<String>| {
        let slot = Arc::clone(&server_ctx);
        Box::pin(async move {
            let bucket_key = bucket_hint.unwrap_or_default();
            let mut throttle = EXPRESS_SYNC_HOOK_THROTTLE.lock().await;
            let now = std::time::Instant::now();
            if !throttle.try_admit_sync(&bucket_key, now) {
                return Ok(());
            }
            let app_ctx = slot.app_context();
            let store = current_object_store_handle_for_context(app_ctx.as_deref())
                .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
            if let Some(engine) = global_express_engine() {
                sync_from_ecstore(&store, &engine).await?;
                throttle.record_sync(bucket_key, std::time::Instant::now());
                return Ok(());
            }
            if throttle
                .last_absent_probe
                .is_some_and(|last| now.saturating_duration_since(last) < EXPRESS_ABSENT_PROBE_COOLDOWN)
            {
                return Err(ExpressError::NoSuchBucket("S3 Express state not initialized".into()));
            }
            match store
                .get_object_info(RUSTFS_META_BUCKET, EXPRESS_STATE_META_KEY, &ObjectOptions::default())
                .await
            {
                Ok(_) => {
                    get_or_init_express_engine(app_ctx.as_deref()).await?;
                    throttle.record_sync(bucket_key, std::time::Instant::now());
                    Ok(())
                }
                Err(err) if is_err_object_not_found(&err) || is_err_bucket_not_found(&err) => {
                    throttle.last_absent_probe = Some(std::time::Instant::now());
                    Err(ExpressError::NoSuchBucket("S3 Express state not initialized".into()))
                }
                Err(err) => Err(ExpressError::ServiceUnavailable(format!("Failed to probe S3 Express state: {err}"))),
            }
        })
    }));
}

enum IamRevocation<'a> {
    Principals(&'a [&'a str]),
    Policy,
}

impl IamRevocation<'_> {
    fn apply(&self, engine: &ExpressEngine) {
        match self {
            Self::Principals(principals) => {
                engine.sessions.revoke_principals(principals);
                for principal in *principals {
                    engine.encryption.invalidate_cache_for_principal(principal);
                }
            }
            Self::Policy => {
                engine.sessions.bump_iam_policy_epoch();
            }
        }
    }
}

fn iam_revocation_error(err: ExpressError) -> S3Error {
    warn!(error = %err, "Could not confirm cluster-wide Express session revocation after IAM change");
    express_err_to_s3_error(ExpressError::ServiceUnavailable(
        "IAM change applied, but cluster-wide Express session revocation could not be confirmed".into(),
    ))
}

fn any_zone_env_configured() -> bool {
    [ENV_RUSTFS_ZONE_ID, ENV_RUSTFS_ZONES]
        .iter()
        .any(|key| std::env::var(key).is_ok_and(|value| !value.trim().is_empty()))
}

async fn uninitialized_cluster_has_no_express_artifacts(store: &ECStore) -> bool {
    let probe_opts = ObjectOptions {
        no_lock: true,
        skip_decommissioned: false,
        skip_rebalancing: false,
        ..Default::default()
    };
    for key in [EXPRESS_STATE_META_KEY, EXPRESS_REVOCATION_META_KEY] {
        match store.get_object_info(RUSTFS_META_BUCKET, key, &probe_opts).await {
            Err(err) if is_err_object_not_found(&err) || is_err_bucket_not_found(&err) => {}
            _ => return false,
        }
    }
    true
}

async fn publish_iam_revocation(context: Option<&AppContext>, change: IamRevocation<'_>) -> Result<(), S3Error> {
    let store = current_object_store_handle_for_context(context);
    let engine = match global_express_engine() {
        Some(engine) => engine,
        None => {
            if !any_zone_env_configured() {
                match store.as_ref() {
                    None => return Ok(()),
                    Some(s) if uninitialized_cluster_has_no_express_artifacts(s).await => return Ok(()),
                    Some(_) => {}
                }
            }
            get_or_init_express_engine(context).await.map_err(iam_revocation_error)?
        }
    };
    apply_iam_revocation(store.as_ref(), &engine, change).await
}

async fn apply_iam_revocation(
    store: Option<&Arc<ECStore>>,
    engine: &ExpressEngine,
    change: IamRevocation<'_>,
) -> Result<(), S3Error> {
    let mut pending = Some(change);
    let result = if let Some(store) = store {
        update_revocation_watermark(store, engine, &mut pending).await
    } else {
        Err(ExpressError::ServiceUnavailable("Object store not initialized".into()))
    };
    if let Some(change) = pending {
        // Preserve immediate local revocation even if the lock or authoritative read failed.
        change.apply(engine);
    }
    result.map_err(iam_revocation_error)
}

/// Revoke an IAM principal or all affected group members with a single publication.
pub(crate) async fn revoke_express_principal_cluster_wide<'a>(
    context: Option<&AppContext>,
    principals: impl IntoIterator<Item = &'a str>,
) -> Result<(), S3Error> {
    let principals: Vec<_> = principals.into_iter().collect();
    if principals.is_empty() {
        return Ok(());
    }
    publish_iam_revocation(context, IamRevocation::Principals(&principals)).await
}

/// Revoke all non-root S3 Express sessions cluster-wide after a canned IAM policy mutation.
pub(crate) async fn revoke_express_iam_policy_cluster_wide(context: Option<&AppContext>) -> Result<(), S3Error> {
    publish_iam_revocation(context, IamRevocation::Policy).await
}

/// Current wall-clock Unix seconds.
#[must_use]
pub(crate) fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Convert [`ExpressError`] into an AWS-accurate [`S3Error`].
#[must_use]
pub(crate) fn express_err_to_s3_error(err: ExpressError) -> S3Error {
    let msg = err.to_string();
    let code = match &err {
        ExpressError::InvalidBucketName(_) => S3ErrorCode::InvalidBucketName,
        ExpressError::BucketAlreadyOwnedByYou(_) => S3ErrorCode::BucketAlreadyOwnedByYou,
        ExpressError::BucketAlreadyExists(_) => S3ErrorCode::BucketAlreadyExists,
        ExpressError::BucketNotEmpty(_) => S3ErrorCode::BucketNotEmpty,
        ExpressError::NoSuchBucket(_) => S3ErrorCode::NoSuchBucket,
        ExpressError::NoSuchKey(_) => S3ErrorCode::NoSuchKey,
        ExpressError::NoSuchUpload(_) => S3ErrorCode::NoSuchUpload,
        ExpressError::NoSuchConfiguration(_) => S3ErrorCode::Custom("NoSuchConfiguration".into()),
        ExpressError::InvalidWriteOffset(_) => S3ErrorCode::Custom("InvalidWriteOffset".into()),
        ExpressError::TooManyParts(_) => S3ErrorCode::Custom("TooManyParts".into()),
        ExpressError::EncryptionTypeMismatch(_) => S3ErrorCode::Custom("EncryptionTypeMismatch".into()),
        ExpressError::PreconditionFailed(_) => S3ErrorCode::PreconditionFailed,
        ExpressError::NotModified(_) => S3ErrorCode::NotModified,
        ExpressError::IdempotentParameterMismatch(_) => S3ErrorCode::Custom("IdempotentParameterMismatch".into()),
        ExpressError::InvalidRequest(_) => S3ErrorCode::InvalidRequest,
        ExpressError::InvalidArgument(_) => S3ErrorCode::InvalidArgument,
        ExpressError::MalformedXml(_) => S3ErrorCode::MalformedXML,
        ExpressError::InvalidDigest(_) => S3ErrorCode::InvalidDigest,
        ExpressError::BadDigest(_) => S3ErrorCode::BadDigest,
        ExpressError::EntityTooLarge(_) => S3ErrorCode::EntityTooLarge,
        ExpressError::InvalidPart(_) => S3ErrorCode::InvalidPart,
        ExpressError::InvalidPartOrder(_) => S3ErrorCode::InvalidPartOrder,
        ExpressError::AccessDenied(_) => S3ErrorCode::AccessDenied,
        ExpressError::ExpiredToken(_) => S3ErrorCode::ExpiredToken,
        ExpressError::InvalidToken(_) => S3ErrorCode::Custom("InvalidToken".into()),
        ExpressError::NotImplemented(_) => S3ErrorCode::NotImplemented,
        ExpressError::MethodNotAllowed(_) => S3ErrorCode::MethodNotAllowed,
        ExpressError::ServiceUnavailable(_) => S3ErrorCode::ServiceUnavailable,
        ExpressError::InternalError(_) => S3ErrorCode::InternalError,
        ExpressError::Custom { code, .. } => S3ErrorCode::Custom(code.clone().into()),
    };
    let status = err.http_status();
    let mut s3_err = S3Error::with_message(code, msg);
    if let Ok(sc) = http::StatusCode::from_u16(status) {
        s3_err.set_status_code(sc);
    }
    s3_err
}

/// Resolve or initialize the cluster's global [`ExpressEngine`], populating pool/AZ mappings
/// from `RUSTFS_ZONES` / `RUSTFS_ZONE_ID` and synchronizing initial state from ECStore.
pub(crate) async fn get_or_init_express_engine(context: Option<&AppContext>) -> Result<Arc<ExpressEngine>, ExpressError> {
    if let Some(existing) = global_express_engine() {
        if let Some(store) = current_object_store_handle_for_context(context) {
            refresh_pools_into_registry(&store, &existing).await?;
        }
        return Ok(existing);
    }

    // The startup recovery task and the first request can race. Only one
    // engine may own reservations for a cluster, including cancellation.
    static INIT: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _initialization = INIT.lock().await;
    let store = current_object_store_handle_for_context(context)
        .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
    if let Some(existing) = global_express_engine() {
        refresh_pools_into_registry(&store, &existing).await?;
        return Ok(existing);
    }
    let region = current_region()
        .map(|r| r.as_str().to_owned())
        .unwrap_or_else(|| rustfs_config::RUSTFS_REGION.to_owned());
    let cluster_id = store.id;

    // Derive the cluster session and legacy v1 read seed strictly from
    // live initialized root credentials (works uniformly across `--secret-key`,
    // `RUSTFS_SECRET_KEY_FILE`, env vars, and embedded `AppContext`) and fail closed if unavailable!
    let root_cred = context
        .and_then(|c| c.action_credentials_ref().get_shared())
        .or_else(current_action_credentials_shared)
        .ok_or_else(|| {
            ExpressError::ServiceUnavailable(
                "Root credentials unavailable; refusing to initialize S3 Express sealing keys".into(),
            )
        })?;
    if root_cred.secret_key.len() < 8 {
        return Err(ExpressError::ServiceUnavailable(
            "Root secret key is shorter than minimum entropy requirement for S3 Express".into(),
        ));
    }

    let mut seed_hasher = Sha256::new();
    seed_hasher.update(b"rustfs-s3express-cluster-seed-v2:");
    seed_hasher.update(cluster_id.as_bytes());
    seed_hasher.update(b":");
    seed_hasher.update(root_cred.access_key.as_bytes());
    seed_hasher.update(b":");
    seed_hasher.update(root_cred.secret_key.as_bytes());
    let root_seed = seed_hasher.finalize();

    // When a 32-byte `RUSTFS_SSE_S3_MASTER_KEY` is configured, derive the primary session/cursor
    // sealing key from it and keep `root_seed` as a verification fallback + legacy v1 segment key.
    // This makes root-credential rotations zero-downtime across rolling restarts while preserving
    // backward compatibility during mixed-fleet upgrades.
    let master_seed = std::env::var("RUSTFS_SSE_S3_MASTER_KEY")
        .ok()
        .and_then(|raw| base64_simd::STANDARD.decode_to_vec(raw.trim()).ok())
        .filter(|decoded| decoded.len() == 32)
        .map(|decoded| {
            let mut h = Sha256::new();
            h.update(b"rustfs-s3express-master-seed-v1:");
            h.update(cluster_id.as_bytes());
            h.update(b":");
            h.update(&decoded);
            h.finalize()
        });

    // Back the in-memory replica directly by the cluster-replicated erasure-coded ECStore
    // `.rustfs.sys/s3express/` state so every node (including newly hot-expanded pools and
    // restarted nodes) always converges on the single authoritative cluster state without
    // stale node-local WAL divergence.
    let account_id = configured_account_id();
    let engine = if let Some(ref primary) = master_seed {
        let eng = ExpressEngine::in_memory_with_legacy_enc_seed(cluster_id, region, account_id, primary, &root_seed);
        eng.register_fallback_seed(&root_seed);
        Arc::new(eng)
    } else {
        Arc::new(ExpressEngine::in_memory(cluster_id, region, account_id, &root_seed))
    };

    refresh_pools_into_registry(&store, &engine).await?;
    sync_from_ecstore(&store, &engine).await?;
    install_global_express_engine(Arc::clone(&engine));
    Ok(engine)
}

/// Synchronize live ECStore pools into `ZoneTopologyRegistry` without mutating Pool 0 `format.json`.
/// - Fails closed on malformed `RUSTFS_ZONES`.
/// - Leaves unconfigured legacy pools with `zone_id = None` (never auto-claiming them as directory pools).
async fn refresh_pools_into_registry(store: &Arc<ECStore>, engine: &ExpressEngine) -> Result<(), ExpressError> {
    if engine.cluster_id != store.id {
        return Err(ExpressError::ServiceUnavailable("Directory engine belongs to another cluster".into()));
    }
    let live = live_directory_pools(store, engine).await?;
    *engine.zones.write() = live;
    Ok(())
}

// A queued pool metadata writer is not proof of a topology change. Wait
// without a synchronous state guard, then validate the current binding and
// retirement status. Never fall back to the previously published registry.
const POOL_META_READ_TIMEOUT: Duration = Duration::from_secs(2);

async fn read_pool_meta(
    meta: &tokio::sync::RwLock<PoolMeta>,
) -> Result<tokio::sync::RwLockReadGuard<'_, PoolMeta>, ExpressError> {
    tokio::time::timeout(POOL_META_READ_TIMEOUT, meta.read())
        .await
        .map_err(|_| ExpressError::ServiceUnavailable("Timed out reading directory pool topology".into()))
}

async fn live_directory_pools(store: &ECStore, engine: &ExpressEngine) -> Result<ZoneTopologyRegistry, ExpressError> {
    let meta = read_pool_meta(&store.pool_meta).await?;
    directory_pools_from_meta(store, &engine.state.read(), &meta)
}

fn directory_pools_from_meta(
    store: &ECStore,
    state: &ZonalStateMachine,
    meta: &PoolMeta,
) -> Result<ZoneTopologyRegistry, ExpressError> {
    if store.is_retired() {
        return Err(ExpressError::ServiceUnavailable("Directory storage topology was replaced".into()));
    }
    let pool_count = store.pools.len();
    let parsed_map = configured_zones(pool_count)?;

    let live = store.pools.iter().enumerate().map(|(idx, pool)| {
        let zone_id = parsed_map.get(&idx).cloned();
        let member_digest = pool.directory_member_digest(store.id);
        let pool_uuid = deterministic_pool_uuid(store.id, idx, &member_digest, state);
        PoolIdentityRecord {
            cluster_id: store.id,
            pool_uuid,
            pool_index: idx,
            zone_id,
            member_digest,
            topology_epoch: store.topology_generation().max(1),
            format_version: 1,
            decommissioned: meta.is_suspended(idx),
            available_bytes: None,
        }
    });
    ZoneTopologyRegistry::from_live_pools(store.id, live, &state.pool_identities)
}

fn deterministic_pool_uuid(cluster_id: Uuid, pool_idx: usize, member_digest: &str, state: &ZonalStateMachine) -> Uuid {
    let mut h = Sha256::new();
    if state.pool_identities.is_empty()
        && (!state.buckets.is_empty() || !state.gc_queue.is_empty() || !state.directory_operations.is_empty())
    {
        // Only the legacy checkpoint lacks layout identities. After its
        // first successful update the persisted member digest owns this UUID.
        h.update(b"rustfs-pool-uuid-v1:");
        h.update(cluster_id.as_bytes());
        h.update((pool_idx as u64).to_be_bytes());
    } else {
        h.update(b"rustfs-pool-uuid-v2:");
        h.update(cluster_id.as_bytes());
        h.update(member_digest.as_bytes());
    }
    let digest = h.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    Uuid::from_bytes(bytes)
}

#[cfg(feature = "e2e-test-hooks")]
mod chaos_heal;
#[cfg(feature = "e2e-test-hooks")]
mod chaos_observer;
#[cfg(feature = "e2e-test-hooks")]
mod chaos_staging;
#[cfg(feature = "e2e-test-hooks")]
pub(crate) use chaos_observer::{is_append_reset_key, observe_incomplete_append};
mod inventory;
mod manifest;

fn sealed_pages_enabled() -> bool {
    std::env::var("RUSTFS_S3EXPRESS_SEALED_PAGES").as_deref() == Ok("1")
}

mod reader;
mod remote_batch;
mod repair;
mod request_view;
mod segment_keys;
mod transaction;
pub(crate) use request_view::with_request_read_scope;
use request_view::{Purpose, sync_request_view};
pub(crate) use transaction::distributed_commit;
use transaction::reserve_segment;
pub(crate) use transaction::spawn_maintenance;

impl crate::storage::directory_publication::DirectoryPublicationSource for Arc<ECStore> {
    type Permit = DirectoryPublication;
    type Registration = remote_batch::SegmentBatchItem;

    // Register before reading state so a concurrent removal revokes the attempt.
    // The disk rechecks under its metadata lease after the network read.
    fn remote_segment_permit<'a>(&'a self, key: &'a str, healing: bool) -> futures::future::BoxFuture<'a, Option<Self::Permit>> {
        let store = self;
        Box::pin(async move {
            if healing {
                return DirectoryPublication::authorize_repair(store, key).await.ok();
            }
            let mut permit = DirectoryPublication::register(key).ok()?;
            let Checkpoint::Loaded(state, _) = load_state(store, None).await.ok()? else { return None };
            let prepared = prepared_segment(&state, key)?;
            let meta = read_pool_meta(&store.pool_meta).await.ok()?;
            let slot = remote_segment_slot(store, key, &state, &meta, prepared)?;
            permit.confirm(slot).ok()?;
            Some(permit)
        })
    }

    fn register_segment_batch(&self, key: &Arc<str>, count: usize) -> std::vec::IntoIter<Self::Registration> {
        Self::Registration::register(self, key, count)
    }

    fn confirm_segment<'a>(
        &'a self,
        registration: Self::Registration,
        key: &'a str,
    ) -> futures::future::BoxFuture<'a, Option<Self::Permit>> {
        registration.confirm(self, key)
    }
}

// Preserve the pool metadata guard through confirmation. A batch needing
// fresh authority must release this guard before reading another checkpoint.
fn remote_segment_slot(
    store: &ECStore,
    key: &str,
    state: &ZonalStateMachine,
    meta: &PoolMeta,
    (bucket_id, segment): (Uuid, &PhysicalSegmentRef),
) -> Option<(usize, usize)> {
    let bucket = state.buckets.values().find(|b| b.bucket_instance_id == bucket_id)?;
    let live = directory_pools_from_meta(store, state, meta).ok()?;
    let pool = bound_pool_index(&live, &bucket.zone_id, &bucket.allowed_pool_uuids, segment.pool_uuid).ok()?;
    if meta.is_suspended(pool) || store.pools.get(pool)?.get_disks_by_key(key).set_index != segment.set_idx {
        return None;
    }
    Some((pool, segment.set_idx))
}

fn prepared_segment<'a>(state: &'a ZonalStateMachine, key: &str) -> Option<(Uuid, &'a PhysicalSegmentRef)> {
    let mut found = None;
    for (id, op) in &state.directory_operations {
        for segment in op.segments.iter().filter(|s| s.physical_key == key) {
            if found.is_some()
                || op.decision != rustfs_s3express::state::DirectoryDecision::Prepared
                || op.content_gen != 0
                || op.segments.first()?.attempt_id != *id
                || !(segment.layout_gen == 2 || manifest::is_page(segment))
                || key != internal_physical_key(op.bucket_instance_id, op.object_id, segment.segment_id, segment.attempt_id)
            {
                return None;
            }
            found = Some((op.bucket_instance_id, segment));
        }
    }
    found
}

#[cfg(test)]
fn has_prepared_segment(state: &ZonalStateMachine, key: &str) -> bool {
    prepared_segment(state, key).is_some()
}

enum Checkpoint {
    Absent,
    Unchanged,
    Loaded(Box<ZonalStateMachine>, String),
}

enum CheckpointBody {
    Absent,
    Unchanged,
    Loaded(Vec<u8>, String),
}

// A revalidation always performs an authoritative metadata read. On a miss,
// consume the very same prepared reader (and its lock), never a second GET.
// Writers always read the full body, even if their last ETag matches.
async fn read_checkpoint_body(store: &Arc<ECStore>, cached: Option<&str>) -> Result<CheckpointBody, ExpressError> {
    let prepared = match store
        .prepare_get_object_reader(
            RUSTFS_META_BUCKET,
            EXPRESS_STATE_META_KEY,
            None,
            HeaderMap::new(),
            &ObjectOptions::default(),
        )
        .await
    {
        Ok(prepared) => prepared,
        Err(err) if is_err_object_not_found(&err) => return Ok(CheckpointBody::Absent),
        Err(err) => return Err(ExpressError::ServiceUnavailable(format!("Cannot read Express checkpoint: {err}"))),
    };
    if !prepared.has_live_read_lock() {
        return Err(ExpressError::ServiceUnavailable("Lost Express checkpoint read lock".into()));
    }
    let etag = prepared
        .object_info()
        .etag
        .as_deref()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ExpressError::ServiceUnavailable("Express state has no revision ETag".into()))?;
    if Some(etag) == cached {
        return Ok(CheckpointBody::Unchanged);
    }
    let etag = etag.to_owned();
    let size = prepared.object_info().size;
    if size > MAX_CHECKPOINT_READ_BYTES as i64 {
        return Err(ExpressError::ServiceUnavailable(
            "Express checkpoint exceeds maximum permitted size".into(),
        ));
    }
    let reader = prepared
        .into_reader()
        .await
        .map_err(|err| ExpressError::ServiceUnavailable(format!("Cannot open Express checkpoint: {err}")))?;
    let mut bytes = transaction::checkpoint_buffer(size);
    reader
        .stream
        .take(MAX_CHECKPOINT_READ_BYTES + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|err| ExpressError::ServiceUnavailable(format!("Cannot read Express checkpoint body: {err}")))?;
    if bytes.len() as u64 > MAX_CHECKPOINT_READ_BYTES {
        return Err(ExpressError::ServiceUnavailable(
            "Express checkpoint exceeds maximum permitted size".into(),
        ));
    }
    Ok(CheckpointBody::Loaded(bytes, etag))
}

// Legacy snapshots require gc_queue. New snapshots require the operation
// map even when it is empty. Serde defaults alone cannot distinguish a
// missing ownership table from an intentionally empty one.
fn validate_checkpoint_format(bytes: &[u8]) -> Result<(), ExpressError> {
    #[derive(serde::Deserialize)]
    struct Marker {
        #[serde(alias = "gc_queue")]
        directory_operations: serde::de::IgnoredAny,
    }
    let Marker {
        directory_operations: _marker,
    } = serde_json::from_slice(bytes)
        .map_err(|_| ExpressError::ServiceUnavailable("Missing or ambiguous directory ownership format".into()))?;
    Ok(())
}

async fn load_state(store: &Arc<ECStore>, cached: Option<&str>) -> Result<Checkpoint, ExpressError> {
    let (state, _) = load_state_buffered(store, cached, None).await?;
    Ok(state)
}

// Only a writer retains the read allocation. Finish validating the entire
// immutable predecessor before handing its storage back for the next JSON body.
async fn load_state_buffered(
    store: &Arc<ECStore>,
    cached: Option<&str>,
    previous: Option<transaction::Publication>,
) -> Result<(Checkpoint, Vec<u8>), ExpressError> {
    let (bytes, etag) = match read_checkpoint_body(store, cached).await? {
        CheckpointBody::Absent => return Ok((Checkpoint::Absent, Vec::new())),
        CheckpointBody::Unchanged => return Ok((Checkpoint::Unchanged, Vec::new())),
        CheckpointBody::Loaded(bytes, etag) => (bytes, etag),
    };
    if let Some(state) = previous.and_then(|snapshot| snapshot.into_candidate(store, &etag, &bytes)) {
        return Ok((Checkpoint::Loaded(state, etag), bytes));
    }
    validate_checkpoint_format(&bytes)?;
    let mut state: Box<ZonalStateMachine> =
        serde_json::from_slice(&bytes).map_err(|e| ExpressError::ServiceUnavailable(format!("Invalid Express state: {e}")))?;
    state.sanitize_legacy_append_checksums();
    state.checkpoint_etag = Some(etag.clone());
    Ok((Checkpoint::Loaded(state, etag), bytes))
}

fn decode_watermark(bytes: &[u8]) -> Result<RevocationWatermark, ExpressError> {
    let wm: RevocationWatermark = serde_json::from_slice(bytes)
        .map_err(|e| ExpressError::ServiceUnavailable(format!("Invalid Express revocation state: {e}")))?;
    if wm.iam_min_epoch > wm.global_epoch
        || wm.principal_min_epoch.values().any(|&epoch| epoch > wm.global_epoch)
        || wm.revoked_bucket_instances.values().any(|&epoch| epoch > wm.global_epoch)
    {
        return Err(ExpressError::ServiceUnavailable("Inconsistent Express revocation epoch".into()));
    }
    Ok(wm)
}

fn apply_watermark_read(
    engine: &ExpressEngine,
    read: Result<Option<(Vec<u8>, String)>, ExpressError>,
    started_at_unix: i64,
) -> Result<Option<String>, ExpressError> {
    let (bytes, etag) = read
        .map_err(|err| ExpressError::ServiceUnavailable(format!("Cannot read Express revocation state: {err}")))?
        .unzip();
    let watermark = bytes.as_deref().map(decode_watermark).transpose()?;
    engine
        .sessions
        .confirm_revocation_watermark(watermark.as_ref(), started_at_unix)?;
    Ok(etag)
}

async fn sync_watermark(store: &Arc<ECStore>, engine: &ExpressEngine) -> Result<Option<String>, ExpressError> {
    sync_watermark_at(store, engine, store.topology_generation()).await
}

async fn sync_watermark_at(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    generation: u64,
) -> Result<Option<String>, ExpressError> {
    request_view::invalidate();
    let started_at = now_unix_secs();
    let read = read_meta_bytes_optional(store, EXPRESS_REVOCATION_META_KEY).await;
    if store.is_retired() || generation != store.topology_generation() {
        return Err(ExpressError::ServiceUnavailable("Express topology changed during revocation read".into()));
    }
    apply_watermark_read(engine, read, started_at)
}

// Resolve both keys concurrently on a multi-pool cluster. Keep the watermark
// read lock through the checkpoint read, so a concurrent revocation cannot
// complete between the speculative lookup and the final observation. No
// checkpoint is published before the independent watermark check succeeds.
async fn read_confirmed_checkpoint(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    cached: Option<&str>,
) -> Result<Checkpoint, ExpressError> {
    let generation = store.topology_generation();
    if store.pools.len() < 2 {
        let state = load_state(store, cached).await?;
        sync_watermark_at(store, engine, generation).await?;
        return Ok(state);
    }

    let started_at = now_unix_secs();
    let (state, lookup) = tokio::join!(Box::pin(load_state(store, cached)), Box::pin(store.read_express_revocation_locked()));
    let state = state?;
    let Some(mut lookup) =
        lookup.map_err(|err| ExpressError::ServiceUnavailable(format!("Cannot read Express revocation state: {err}")))?
    else {
        sync_watermark_at(store, engine, generation).await?;
        return Ok(state);
    };
    let read = match lookup.reader.take() {
        Some(reader) => read_meta_body(reader, EXPRESS_REVOCATION_META_KEY).await.map(Some),
        None if engine.sessions.current_revocation_epoch() != 0 => {
            // A previously observed watermark disappeared. Keep the serial
            // recheck, releasing our lock before queuing behind any writer.
            drop(lookup);
            sync_watermark_at(store, engine, generation).await?;
            return Ok(state);
        }
        None => Ok(None),
    };
    if !lookup.has_live_read_lock() || store.is_retired() || generation != store.topology_generation() {
        return Err(ExpressError::ServiceUnavailable("Lost Express revocation read authority".into()));
    }
    apply_watermark_read(engine, read, started_at)?;
    Ok(state)
}

pub(crate) async fn sync_from_ecstore(store: &Arc<ECStore>, engine: &ExpressEngine) -> Result<(), ExpressError> {
    request_view::invalidate();
    let (index, cached) = {
        let state = engine.state.read();
        (state.applied_index, state.checkpoint_etag.clone())
    };
    let state = read_confirmed_checkpoint(store, engine, cached.as_deref()).await?;
    match state {
        Checkpoint::Loaded(remote, etag) => {
            // Compare with the revision observed BEFORE the read. Racing a
            // later publication is fine. An older authoritative reply cannot
            // justify using newer in-memory removal decisions.
            if remote.applied_index < index {
                return Err(ExpressError::ServiceUnavailable("Express checkpoint regressed during read".into()));
            }
            let index = remote.applied_index;
            transaction::confirm_revision(&engine.state.read(), index, Some(&etag), false)?;
            transaction::publish(engine, *remote);
            request_view::confirm(store, engine, index, etag);
        }
        Checkpoint::Absent if engine.state.read().applied_index > 0 => {
            return Err(ExpressError::ServiceUnavailable("Missing committed Express state".into()));
        }
        Checkpoint::Absent => {}
        Checkpoint::Unchanged => {
            if let Some(etag) = cached {
                request_view::confirm(store, engine, index, etag);
            }
        }
    }
    Ok(())
}

/// Extend active directory buckets' `allowed_pool_uuids` with any newly hot-expanded pools
/// belonging to the bucket's exact Availability Zone (cross-AZ pools remain strictly excluded).
async fn sync_same_az_expanded_pools(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    sm: &mut ZonalStateMachine,
) -> Result<(), ExpressError> {
    let meta = read_pool_meta(&store.pool_meta).await?;
    store.ensure_directory_write_capability().map_err(|_| {
        ExpressError::ServiceUnavailable("S3 Express write capability is not confirmed on the current topology".into())
    })?;
    let zones = directory_pools_from_meta(store, sm, &meta)?;
    drop(meta);
    for b in sm.buckets.values_mut() {
        if b.state == rustfs_s3express::state::DirectoryBucketState::Active {
            let active = zones.expanded_binding(&b.zone_id, b.primary_pool_uuid, &b.allowed_pool_uuids)?;
            if active != b.allowed_pool_uuids {
                b.allowed_pool_uuids = active;
                b.binding_epoch = b
                    .binding_epoch
                    .checked_add(1)
                    .ok_or_else(|| ExpressError::ServiceUnavailable("Directory binding epoch exhausted".into()))?;
                let next_epoch = b
                    .topology_epoch
                    .checked_add(1)
                    .ok_or_else(|| ExpressError::ServiceUnavailable("Directory topology epoch exhausted".into()))?;
                b.topology_epoch = zones.topology_epoch.max(next_epoch);
            }
        }
    }
    for (id, pool) in &zones.pools {
        if pool.zone_id.is_some() && !pool.decommissioned {
            sm.pool_identities.insert(*id, pool.clone());
        }
    }
    *engine.zones.write() = zones;
    Ok(())
}

/// Persist a cluster-wide revocation watermark update with lock-serialized read-merge-write
/// so concurrent revocations across cluster nodes never overwrite each other.
pub(crate) async fn publish_revocation_watermark(store: &Arc<ECStore>, engine: &ExpressEngine) -> Result<(), ExpressError> {
    update_revocation_watermark(store, engine, &mut None).await
}

// The first directory bucket and every later checkpoint use the same
// distributed commit lock. An empty local cache or missing zone setting
// alone cannot prove that another node has never issued a session.
async fn unused_directory_store(store: &ECStore, engine: &ExpressEngine) -> bool {
    if store.pools.is_empty()
        || store.id != engine.cluster_id
        || store.is_retired()
        || engine.zones.read().pools.values().any(|pool| pool.zone_id.is_some())
    {
        return false;
    }
    // Ask every pool, including suspended or rebalancing members, without
    // consuming a checkpoint body. A missing version, failed read or any
    // existing checkpoint must keep the normal revocation publication.
    let opts = ObjectOptions {
        skip_decommissioned: false,
        skip_rebalancing: false,
        ..Default::default()
    };
    let read = store
        .prepare_get_object_reader(RUSTFS_META_BUCKET, EXPRESS_STATE_META_KEY, None, HeaderMap::new(), &opts)
        .await;
    if !matches!(read, Err(StorageError::ObjectNotFound(bucket, key))
        if bucket == RUSTFS_META_BUCKET && key == EXPRESS_STATE_META_KEY)
    {
        return false;
    }
    let state = engine.state.read();
    state.applied_index == 0
        && state.checkpoint_etag.is_none()
        && state.buckets.is_empty()
        && state.deleted_instances.is_empty()
        && state.pool_identities.is_empty()
        && state.directory_operations.is_empty()
        && state.gc_queue.is_empty()
        && engine.sessions.current_revocation_epoch() == 0
        && engine.sessions.issued_count.load(std::sync::atomic::Ordering::Relaxed) == 0
}

async fn update_revocation_watermark(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    pending_iam: &mut Option<IamRevocation<'_>>,
) -> Result<(), ExpressError> {
    let _local_guard = LOCAL_EXPRESS_COMMIT_LOCK.lock().await;

    let ns_lock = store
        .new_ns_lock(RUSTFS_META_BUCKET, EXPRESS_LOCK_OBJECT)
        .await
        .map_err(|e| ExpressError::ServiceUnavailable(format!("Failed to create revocation lock: {e}")))?;
    let guard = ns_lock
        .get_write_lock_with_contended_hint(Duration::from_secs(30), true)
        .await
        .map_err(|e| ExpressError::ServiceUnavailable(format!("Revocation lock timeout: {e}")))?;

    let generation = store.topology_generation();
    let etag = sync_watermark(store, engine).await?;
    let skip = pending_iam.is_some()
        && etag.is_none()
        && unused_directory_store(store, engine).await
        && !store.is_retired()
        && generation == store.topology_generation();
    transaction::check_guard(&guard)?;
    if let Some(change) = pending_iam.take() {
        if skip {
            // Do not create an Express metadata prefix on a standard-only
            // pool. Its presence would prevent normal pool decommissioning.
            return Ok(());
        }
        change.apply(engine);
    }
    let watermark = engine.sessions.export_revocation_watermark();
    let rev_bytes = serde_json::to_vec(&watermark)
        .map_err(|e| ExpressError::InternalError(format!("Failed to encode revocation watermark: {e}")))?;
    transaction::check_guard(&guard)?;
    let started_at = now_unix_secs();
    write_meta(store, EXPRESS_REVOCATION_META_KEY, PutObjReader::from_vec(rev_bytes), etag, &guard, &[])
        .await
        .map_err(|err| ExpressError::ServiceUnavailable(format!("Cannot persist Express revocation state: {err}")))?;
    transaction::check_guard(&guard)?;
    engine.sessions.confirm_revocation_watermark(Some(&watermark), started_at)
}

enum SegmentPlaintext<'a> {
    Owned(Vec<u8>),
    Borrowed(&'a [u8]),
}

impl SegmentPlaintext<'_> {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Owned(v) => v.as_slice(),
            Self::Borrowed(s) => s,
        }
    }
}

/// Write an immutable physical object segment directly to the target AZ pool in ECStore
/// (encrypted with immutable `DirectoryEncryptionIdentity` — NEVER persisting cleartext in `state.json`).
#[allow(clippy::too_many_arguments)]
async fn write_physical_segment(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    bucket_name: &str,
    bucket_instance_id: Uuid,
    zone_id: &str,
    object_id: Uuid,
    segment_id: u32,
    append_offset: Option<u64>,
    page: Option<manifest::Draft>,
    plaintext: SegmentPlaintext<'_>,
    encryption_alg: DirectorySseAlgorithm,
    kms_key_id: Option<&str>,
    bucket_key_enabled: bool,
    #[cfg(feature = "e2e-test-hooks")] observer: Option<&chaos_observer::Probe>,
) -> Result<
    (
        PhysicalSegmentRef,
        transaction::Reservation,
        Option<manifest::Frame>,
        Option<manifest::PageProof>,
    ),
    ExpressError,
> {
    // Every physical write gets a fresh encryption identity and immutable address.
    let attempt_id = Uuid::new_v4();
    let physical_key = internal_physical_key(bucket_instance_id, object_id, segment_id, attempt_id);
    let plain_slice = plaintext.as_slice();
    let plain_len = plain_slice.len() as u64;
    let sha256_hex = faster_hex::hex_string(&Sha256::digest(plain_slice));

    let enc_identity = DirectoryEncryptionIdentity {
        bucket_instance_id,
        object_id,
        segment_id,
        attempt_id,
        format_version: DirectoryEncryptionIdentity::FORMAT_WRAPPED,
    };
    let (_borrowed_cipher_lease, (ciphertext, enc_meta)) = match plaintext {
        SegmentPlaintext::Owned(owned) => (
            None,
            segment_keys::seal(&enc_identity, encryption_alg, kms_key_id, bucket_key_enabled, owned).await?,
        ),
        SegmentPlaintext::Borrowed(slice) => {
            let cipher_len = rustfs_s3express::encryption::DirectoryEncryptionEngine::sealed_segment_len(plain_len)
                .unwrap_or(plain_len.saturating_add(16));
            let lease = acquire_express_memory_lease(cipher_len).await?;
            let sealed =
                segment_keys::seal_borrowed(&enc_identity, encryption_alg, kms_key_id, bucket_key_enabled, slice).await?;
            (Some(lease), sealed)
        }
    };

    #[cfg(feature = "e2e-test-hooks")]
    if let Some(probe) = observer {
        probe
            .sealed(&enc_identity, &enc_meta.nonce, encryption_alg, append_offset.unwrap_or(0))
            .await?;
    }

    let live = live_directory_pools(store, engine).await?;
    let candidates = live.active_pool_indices_in_zone(zone_id);
    let pool_idx = store
        .select_directory_write_pool(bucket_name, &physical_key, ciphertext.len(), &candidates)
        .await
        .ok_or_else(|| ExpressError::ServiceUnavailable("No writable pool in the directory bucket AZ".into()))?;
    let pool_uuid = live
        .index_to_uuid
        .get(&pool_idx)
        .copied()
        .ok_or_else(|| ExpressError::ServiceUnavailable("Directory pool identity is unavailable".into()))?;
    let pool = store
        .pools
        .get(pool_idx)
        .ok_or_else(|| ExpressError::ServiceUnavailable("Directory pool is unavailable".into()))?;
    let segment = PhysicalSegmentRef {
        segment_id,
        attempt_id,
        pool_uuid,
        set_idx: pool.get_disks_by_key(&physical_key).set_index,
        physical_key,
        layout_gen: 2,
        offset_in_object: 0,
        plain_len,
        sha256_hex,
        encryption: Some(enc_meta),
        // Never persist plaintext bytes in state.json (all segments live encrypted in ECStore!)
        inline_bytes: None,
    };
    let page = page.map(|draft| {
        let mut page = draft.bind(bucket_instance_id, object_id, pool_uuid);
        page.reference.set_idx = pool.get_disks_by_key(&page.reference.physical_key).set_index;
        page
    });
    let mut permits = std::iter::once(&segment)
        .chain(page.as_ref().map(|p| &p.reference))
        .map(|s| DirectoryPublication::register(&s.physical_key))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| ExpressError::ServiceUnavailable("Directory publication admission failed".into()))?;
    let guard = reserve_segment(
        store,
        engine,
        bucket_instance_id,
        object_id,
        &segment,
        page.as_ref().map(|p| &p.reference),
    )
    .await?;
    // Compact descriptors are always readable. Packing immutable payload
    // frames is a separate opt-in for experiments on an upgraded fleet.
    let frame = append_offset
        .filter(|_| sealed_pages_enabled())
        .and_then(|offset| manifest::capture(bucket_instance_id, object_id, &segment, offset, &ciphertext));
    let mut proof = None;
    let write = async {
        let destinations = std::iter::once(segment.set_idx).chain(page.as_ref().map(|p| p.reference.set_idx));
        for (permit, set_idx) in permits.iter_mut().zip(destinations) {
            permit
                .confirm((pool_idx, set_idx))
                .map_err(|_| ExpressError::ServiceUnavailable("Directory publication revoked".into()))?;
        }
        let committed = live_directory_pools(store, engine).await?;
        if committed.pool_index_for_uuid(pool_uuid) != Some(pool_idx) {
            return Err(ExpressError::ServiceUnavailable("Directory pool changed during reservation".into()));
        }
        if let Some(page) = page {
            proof = page.proof;
            write_segment_to_pool(store, pool_idx, &page.reference.physical_key, page.bytes, &guard, &permits[1]).await?;
            transaction::check_guard(&guard)?;
        }
        write_segment_to_pool(store, pool_idx, &segment.physical_key, ciphertext, &guard, &permits[0]).await?;
        Ok(())
    }
    .await;
    if let Err(error) = write {
        return guard.resolve(Err(error)).await;
    }
    Ok((segment, guard, frame, proof))
}

/// Source metadata and bytes from a single object read, including the checksum
/// algorithm to inherit when CopyObject has no explicit override.
pub(crate) struct ExpressCopySource {
    pub(crate) bytes: Vec<u8>,
    pub(crate) etag: String,
    pub(crate) content_type: String,
    pub(crate) user_metadata: BTreeMap<String, String>,
    pub(crate) last_modified_unix: i64,
    pub(crate) checksum_algorithm: Option<ExpressChecksumAlgorithm>,
    pub(crate) source_version_id: Option<String>,
}

/// Bind the post-body check to the original request target, including an
/// access point alias. Never log or cache the token with a checkpoint.
pub(crate) struct WriteSession<'a> {
    pub(crate) bucket_or_ap: &'a str,
    pub(crate) token: String,
}

pub(crate) struct ExpressPartChecksum<'a> {
    pub(crate) algorithm: ExpressChecksumAlgorithm,
    pub(crate) value: &'a str,
}

// Hot paths must not clone every object, upload and rename receipt to check
// bucket settings or list a page of bucket names.
pub(crate) struct DirectoryBucketSummary {
    pub(crate) name: String,
    pub(crate) created_at_unix: i64,
    pub(crate) region: String,
    pub(crate) arn: String,
}

pub(crate) struct BucketSettings {
    name: String,
    account_id: String,
    region: String,
    pub(crate) arn: String,
    pub(crate) zone_id: String,
    pub(crate) policy_json: Option<String>,
    bucket_instance_id: Uuid,
    config_generation: u64,
    encryption: DirectoryBucketEncryptionConfig,
    lifetime_bound_kms_key: Option<String>,
}
impl From<&DirectoryBucketRecord> for BucketSettings {
    fn from(b: &DirectoryBucketRecord) -> Self {
        Self {
            name: b.name.clone(),
            account_id: b.account_id.clone(),
            region: b.region.clone(),
            arn: b.arn.clone(),
            zone_id: b.zone_id.clone(),
            policy_json: b.policy_json.clone(),
            bucket_instance_id: b.bucket_instance_id,
            config_generation: b.config_generation,
            encryption: b.encryption.clone(),
            lifetime_bound_kms_key: b.lifetime_bound_kms_key.clone(),
        }
    }
}

fn active_bucket<'a>(state: &'a ZonalStateMachine, name: &str) -> Result<&'a DirectoryBucketRecord, ExpressError> {
    state
        .buckets
        .get(name)
        .filter(|b| b.state == rustfs_s3express::state::DirectoryBucketState::Active)
        .ok_or_else(|| ExpressError::NoSuchBucket(name.to_owned()))
}

fn with_active_bucket<T>(
    engine: &ExpressEngine,
    name: &str,
    select: impl FnOnce(&DirectoryBucketRecord) -> T,
) -> Result<T, ExpressError> {
    engine.commit_log.read_barrier()?;
    active_bucket(&engine.state.read(), name).map(select)
}

fn bucket_settings(engine: &ExpressEngine, name: &str) -> Result<BucketSettings, ExpressError> {
    with_active_bucket(engine, name, |b| b.into())
}

fn routed_access_point<'a>(
    state: &'a ZonalStateMachine,
    alias: &str,
) -> Result<Option<(&'a AccessPointRecord, &'a DirectoryBucketRecord)>, ExpressError> {
    let Some(name) = state.access_point_aliases.get(alias) else { return Ok(None) };
    let ap = state
        .access_points
        .get(name)
        .ok_or_else(|| ExpressError::ServiceUnavailable("Directory access point record missing".into()))?;
    let bucket = active_bucket(state, &ap.bucket_name)?;
    if bucket.bucket_instance_id != ap.bucket_instance_id {
        return Err(ExpressError::NoSuchBucket(alias.to_owned()));
    }
    Ok(Some((ap, bucket)))
}

// The location must belong to the same incarnation as the resolved alias.
// Never look it up by bucket name in a second, possibly newer checkpoint.
fn access_point_target(engine: &ExpressEngine, alias: &str) -> Result<Option<DirectoryTarget>, ExpressError> {
    engine.commit_log.read_barrier()?;
    let state = engine.state.read();
    Ok(routed_access_point(&state, alias)?.map(|(ap, bucket)| DirectoryTarget {
        bucket_name: ap.bucket_name.clone(),
        via_access_point: true,
        ap_record: Some(ap.clone()),
        ap_bucket_location: Some(bucket.into()),
    }))
}

// Resolve the alias, its scope and the bucket instance under one read of the refreshed checkpoint.
fn session_target(engine: &ExpressEngine, name: &str) -> Result<(BucketSettings, Option<String>, u64), ExpressError> {
    engine.commit_log.read_barrier()?;
    let state = engine.state.read();
    if let Some((ap, bucket)) = routed_access_point(&state, name)? {
        return Ok((bucket.into(), Some(ap.alias.clone()), ap.scope_version));
    }
    Ok((active_bucket(&state, name)?.into(), None, 0))
}

// The refreshed view can reject a nonempty bucket. Deletion still rechecks the
// instance, objects, uploads and access points under the distributed commit lock.
fn empty_bucket_instance(engine: &ExpressEngine, name: &str) -> Result<Uuid, ExpressError> {
    let (instance, objects, uploads) =
        with_active_bucket(engine, name, |b| (b.bucket_instance_id, b.objects.len(), b.uploads.len()))?;
    if objects != 0 || uploads != 0 {
        return Err(ExpressError::BucketNotEmpty(format!(
            "Directory bucket '{name}' is not empty (objects={objects}, active_uploads={uploads})"
        )));
    }
    Ok(instance)
}

// A positive routing hint still goes through the normal bucket and operation
// checks. A negative needs a successful authoritative read before GP dispatch.
async fn directory_bucket_present(
    engine: &ExpressEngine,
    bucket: &str,
    refresh: impl std::future::Future<Output = Result<(), ExpressError>>,
) -> Result<bool, ExpressError> {
    if engine.is_active_directory_bucket(bucket) {
        return Ok(true);
    }
    refresh.await?;
    Ok(engine.is_active_directory_bucket(bucket))
}

/// Enforce IAM KMS action (`kms:GenerateDataKey` / `kms:Decrypt`) for an S3 Express request
/// envelope against the exact caller credential (`cred.access_key`), live groups, sealed claims,
/// and request conditions.
pub(crate) async fn authorize_express_kms_action(
    envelope: &crate::app::RequestEnvelope,
    action: rustfs_policy::policy::action::KmsAction,
    kms_key_id: &str,
) -> Result<(), ExpressError> {
    use rustfs_policy::policy::Args;
    use rustfs_policy::policy::action::Action;

    let Some(info) = envelope.req_info() else {
        return Err(ExpressError::AccessDenied("Missing caller identity".into()));
    };
    let Some(cred) = info.cred.as_ref() else {
        return Err(ExpressError::AccessDenied(
            "Anonymous access cannot use SSE-KMS on directory buckets".into(),
        ));
    };
    let has_policy_boundary = cred.claims.as_ref().is_some_and(rustfs_iam::sys::claims_have_policy_boundary);
    if info.is_owner && cred.parent_user.is_empty() && !has_policy_boundary {
        return Ok(());
    }
    let Some(iam) = crate::runtime_sources::current_iam_handle() else {
        return Err(ExpressError::AccessDenied("IAM subsystem unavailable".into()));
    };
    let conditions = crate::storage::authorization::resource_free_condition_values(envelope, cred);
    let claims = cred.claims.clone().unwrap_or_default();
    // Always evaluate against `cred.access_key` (never replacing a scoped STS/service-account key
    // with `cred.parent_user`) so IAM enforces session policies, federated boundaries, groups, and claims.
    let allowed = iam
        .is_allowed(&Args {
            account: cred.access_key.as_str(),
            groups: &cred.groups,
            action: Action::KmsAction(action),
            bucket: "",
            object: kms_key_id,
            conditions: &conditions,
            is_owner: false,
            claims: &claims,
            deny_only: false,
        })
        .await;
    if allowed {
        Ok(())
    } else {
        Err(ExpressError::AccessDenied("Caller lacks required KMS key permission".into()))
    }
}

/// High-level Directory Bucket operations facade invoked by gateway handlers & S3 Control dispatch.
pub(crate) struct ExpressUsecase;

impl ExpressUsecase {
    /// Only a confirmed miss permits general-purpose dispatch. A failed lookup
    /// still claims the route: S3 handlers propagate the error, and the
    /// GP-only metadata listing extension rejects any claimed route.
    pub(crate) async fn resolve_directory_target(
        context: Option<&AppContext>,
        bucket_or_ap: &str,
    ) -> Option<Result<DirectoryTarget, ExpressError>> {
        if !rustfs_s3express::naming::has_reserved_directory_suffix(bucket_or_ap) {
            return None;
        }
        if bucket_or_ap.ends_with(rustfs_s3express::naming::DIRECTORY_ACCESS_POINT_SUFFIX)
            && validate_directory_access_point_name(bucket_or_ap, None).is_ok()
        {
            return Self::resolve_access_point_target(context, bucket_or_ap).await.transpose();
        }
        match Self::is_directory_bucket(context, bucket_or_ap).await {
            Ok(false) => None,
            Err(error) => Some(Err(error)),
            Ok(true) => Some(Ok(DirectoryTarget {
                bucket_name: bucket_or_ap.to_owned(),
                via_access_point: false,
                ap_record: None,
                ap_bucket_location: None,
            })),
        }
    }

    pub(crate) async fn get_bucket_settings(context: Option<&AppContext>, name: &str) -> Result<BucketSettings, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        bucket_settings(&engine, name)
    }

    /// Project selected fields from an active directory bucket without cloning its entire object/upload maps.
    pub(crate) async fn select_active_bucket<T>(
        context: Option<&AppContext>,
        bucket_name: &str,
        select: impl FnOnce(&DirectoryBucketRecord) -> T,
    ) -> Result<T, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_request_view(&store, &engine, Purpose::Metadata).await?;
        with_active_bucket(&engine, bucket_name, select)
    }

    /// Ordinary names require neither Express initialization nor a storage lookup.
    pub(crate) async fn is_directory_bucket(context: Option<&AppContext>, bucket_name: &str) -> Result<bool, ExpressError> {
        if parse_directory_bucket_az(bucket_name).is_none() {
            return Ok(false);
        }
        let engine = get_or_init_express_engine(context).await?;
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        directory_bucket_present(&engine, bucket_name, sync_request_view(&store, &engine, Purpose::Routing)).await
    }

    /// Read the alias and its backing bucket instance together after a successful refresh.
    async fn resolve_access_point_target(
        context: Option<&AppContext>,
        alias: &str,
    ) -> Result<Option<DirectoryTarget>, ExpressError> {
        let engine = get_or_init_express_engine(context).await?;
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        sync_from_ecstore(&store, &engine).await?;
        access_point_target(&engine, alias)
    }

    pub(crate) async fn resolve_access_point_by_alias(
        context: Option<&AppContext>,
        alias: &str,
    ) -> Result<Option<AccessPointRecord>, ExpressError> {
        Ok(Self::resolve_access_point_target(context, alias)
            .await?
            .and_then(|target| target.ap_record))
    }

    /// Create an S3 Express One Zone directory bucket, checking legacy general-purpose collisions first.
    pub(crate) async fn create_directory_bucket(
        context: Option<&AppContext>,
        bucket_name: &str,
        location_name: &str,
        tags: BTreeMap<String, String>,
    ) -> Result<(Uuid, String), ExpressError> {
        let parsed = validate_directory_bucket_name(bucket_name)?;
        if parsed.az_id != location_name {
            return Err(ExpressError::InvalidBucketName(format!(
                "Bucket name AZ '{}' does not match Location.Name '{location_name}'",
                parsed.az_id
            )));
        }
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;

        ensure_directory_name_available(&store, &engine, bucket_name).await?;

        sync_from_ecstore(&store, &engine).await?;
        let (allowed_pools, topology_epoch) = {
            let reg = live_directory_pools(&store, &engine).await?;
            let pools = reg.active_pools_in_zone(location_name);
            (pools, reg.topology_epoch)
        };
        if allowed_pools.is_empty() {
            return Err(ExpressError::InvalidRequest(format!(
                "Availability Zone '{location_name}' is not configured on any active storage pool"
            )));
        }
        let primary_pool = allowed_pools[0];
        let instance_id = Uuid::new_v4();
        let res = distributed_commit(
            &store,
            &engine,
            ZonalCommand::CreateDirectoryBucket {
                bucket_name: bucket_name.to_owned(),
                bucket_instance_id: instance_id,
                account_id: engine.account_id.clone(),
                region: engine.region.clone(),
                zone_id: location_name.to_owned(),
                primary_pool_uuid: primary_pool,
                allowed_pool_uuids: allowed_pools,
                topology_epoch,
                tags,
                now_unix: now_unix_secs(),
            },
        )
        .await?;

        match res {
            CommandResult::BucketCreated { bucket_instance_id, arn } => Ok((bucket_instance_id, arn)),
            _ => Err(ExpressError::InternalError("Unexpected CreateDirectoryBucket result".into())),
        }
    }

    /// Delete an empty directory bucket and revoke all sessions bound to its instance ID.
    pub(crate) async fn delete_directory_bucket(context: Option<&AppContext>, bucket_name: &str) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket_instance_id = empty_bucket_instance(&engine, bucket_name)?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::DeleteDirectoryBucket {
                bucket_name: bucket_name.to_owned(),
                bucket_instance_id,
            },
        )
        .await?;
        engine.sessions.revoke_bucket_instance(bucket_instance_id);
        engine.encryption.invalidate_cache_for_bucket(bucket_instance_id);
        publish_revocation_watermark(&store, &engine).await?;
        Ok(())
    }

    /// List all active directory buckets in this region/account with HMAC-authenticated pagination.
    pub(crate) async fn list_directory_buckets(
        context: Option<&AppContext>,
        continuation_token: Option<&str>,
        max_directory_buckets: Option<usize>,
        region_filter: Option<&str>,
    ) -> Result<(Vec<DirectoryBucketSummary>, Option<String>), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let limit = max_directory_buckets.unwrap_or(1000).clamp(1, 1000);
        let account_id = &engine.account_id;
        let resume_after = continuation_token
            .map(|tok| engine.decode_directory_buckets_cursor(account_id, tok))
            .transpose()?;
        let sm = engine.state.read();
        use std::ops::Bound::{Excluded, Unbounded};
        let start = resume_after.as_deref().map_or(Unbounded, Excluded);
        let mut records = sm
            .buckets
            .range::<str, _>((start, Unbounded))
            .map(|(_, bucket)| bucket)
            .filter(|b| {
                b.state == rustfs_s3express::state::DirectoryBucketState::Active
                    && b.account_id == *account_id
                    && region_filter.is_none_or(|reg| b.region.eq_ignore_ascii_case(reg))
            });
        let page: Vec<_> = records
            .by_ref()
            .take(limit)
            .map(|b| DirectoryBucketSummary {
                name: b.name.clone(),
                created_at_unix: b.created_at_unix,
                region: b.region.clone(),
                arn: b.arn.clone(),
            })
            .collect();
        let next = records
            .next()
            .and_then(|_| page.last())
            .map(|b| engine.encode_directory_buckets_cursor(account_id, &b.name));
        Ok((page, next))
    }

    /// Audited gateway wrapper for `CreateSession`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_create_session(
        envelope: RequestEnvelope,
        context: Option<&AppContext>,
        bucket_or_ap: &str,
        principal: &str,
        parent_user: Option<String>,
        is_root: bool,
        parent_groups: Option<Vec<String>>,
        parent_claims: Option<HashMap<String, serde_json::Value>>,
        parent_expiration_unix: Option<i64>,
        requested_mode: Option<SessionMode>,
        caller_can_write: bool,
        caller_can_read: bool,
        requested_encryption: SessionEncryptionSpec,
    ) -> S3Result<IssuedSession> {
        RequestEnvelope::audit_only_operation(envelope, S3Operation::CreateSession, StatusCode::OK, |_| async move {
            Self::create_session(
                context,
                bucket_or_ap,
                principal,
                parent_user,
                is_root,
                parent_groups,
                parent_claims,
                parent_expiration_unix,
                requested_mode,
                caller_can_write,
                caller_can_read,
                requested_encryption,
            )
            .await
            .map_err(express_err_to_s3_error)
        })
        .await
    }

    /// Issue a sealed AES-256-GCM S3 Express session (`CreateSession`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn create_session(
        context: Option<&AppContext>,
        bucket_or_ap: &str,
        principal: &str,
        parent_user: Option<String>,
        is_root: bool,
        parent_groups: Option<Vec<String>>,
        parent_claims: Option<HashMap<String, serde_json::Value>>,
        parent_expiration_unix: Option<i64>,
        requested_mode: Option<SessionMode>,
        caller_can_write: bool,
        caller_can_read: bool,
        requested_encryption: SessionEncryptionSpec,
    ) -> Result<IssuedSession, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;

        let (bucket, ap_alias, scope_version) = session_target(&engine, bucket_or_ap)?;

        let mode = match requested_mode {
            Some(SessionMode::ReadWrite) => {
                if !caller_can_write && !is_root {
                    return Err(ExpressError::AccessDenied("Caller lacks ReadWrite permission for CreateSession".into()));
                }
                SessionMode::ReadWrite
            }
            Some(SessionMode::ReadOnly) => {
                if !caller_can_read && !is_root {
                    return Err(ExpressError::AccessDenied("Caller lacks ReadOnly permission for CreateSession".into()));
                }
                SessionMode::ReadOnly
            }
            None => {
                // AWS spec: when omitted, try ReadWrite first, fall back to ReadOnly!
                if caller_can_write || is_root {
                    SessionMode::ReadWrite
                } else if caller_can_read {
                    SessionMode::ReadOnly
                } else {
                    return Err(ExpressError::AccessDenied("Caller lacks s3express:CreateSession permission".into()));
                }
            }
        };

        // Validate & resolve effective session encryption against bucket default & lifetime-bound KMS key
        let req_alg = requested_encryption
            .server_side_encryption
            .as_deref()
            .map(DirectorySseAlgorithm::parse_header)
            .transpose()?;
        let (eff_alg, eff_kms, eff_bkey) = resolve_and_validate_write_encryption(
            &bucket.encryption,
            bucket.lifetime_bound_kms_key.as_deref(),
            None,
            req_alg,
            requested_encryption.kms_key_id.as_deref(),
            requested_encryption.bucket_key_enabled,
        )?;
        let effective_enc = SessionEncryptionSpec {
            server_side_encryption: Some(eff_alg.as_str().to_owned()),
            kms_key_id: eff_kms,
            kms_context: requested_encryption.kms_context,
            bucket_key_enabled: Some(eff_bkey),
        };

        engine.issue_session(IssueSessionRequest {
            parent_principal: principal.to_owned(),
            parent_user,
            parent_is_root: is_root,
            parent_groups,
            parent_claims,
            parent_expiration_unix,
            account_id: bucket.account_id,
            region: bucket.region,
            bucket_name: bucket.name,
            bucket_instance_id: bucket.bucket_instance_id,
            zone_id: bucket.zone_id,
            access_point_alias: ap_alias,
            scope_version,
            mode,
            encryption: effective_enc,
            policy_epoch: bucket.config_generation,
            now_unix: now_unix_secs(),
            ttl_secs: None,
        })
    }

    /// Verify an incoming S3 Express session token for gateway authentication.
    /// Fails closed (`503 ServiceUnavailable`) if cluster revocation watermark cannot be read from ECStore.
    pub(crate) async fn verify_session_token(
        context: Option<&AppContext>,
        session_token: &str,
        expected_access_key_id: Option<&str>,
        bucket_or_ap: &str,
    ) -> Result<Arc<SealedSessionPayload>, ExpressError> {
        let engine = get_or_init_express_engine(context).await?;
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        // Synchronize both state.json (durable min_policy_epoch, deleted_instances, AP scope_version)
        // and revocation.json so policy/bucket/AP changes revoke sessions even if watermark write lagged.
        sync_request_view(&store, &engine, Purpose::Metadata).await?;
        engine.verify_session(session_token, expected_access_key_id, bucket_or_ap, Some(now_unix_secs()))
    }

    /// Put or Append an object in a directory bucket.
    /// - Validates encryption headers against bucket config, lifetime KMS binding, and session encryption.
    /// - Precomputes CRC digests before discarding plaintext so `> 64 KiB` non-inline appends never corrupt CRCs.
    /// - Retries segment sealing cleanly if a concurrent append mutated the object's encryption identity.
    /// - Reserves sealed segments for recovery until the object publication commits.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn put_or_append_object(
        context: Option<&AppContext>,
        kms_envelope: &crate::app::RequestEnvelope,
        bucket_name: &str,
        key: &str,
        write_offset_bytes: Option<u64>,
        conditions: ObjectConditions,
        mut body: Vec<u8>,
        content_type: String,
        user_metadata: BTreeMap<String, String>,
        requested_sse: Option<DirectorySseAlgorithm>,
        requested_kms_key_id: Option<String>,
        requested_bucket_key: Option<bool>,
        session: Option<WriteSession<'_>>,
        checksum_algorithm: Option<ExpressChecksumAlgorithm>,
        checksum_type: Option<ExpressChecksumType>,
        expected_checksum_b64: Option<&str>,
    ) -> Result<(CommandResult, DirectorySseAlgorithm, Option<String>, bool), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        // The post-body synchronization above reads both the checkpoint
        // and the current revocation watermark. Verify against this view.
        let verified = session
            .map(|request| engine.verify_session(&request.token, None, request.bucket_or_ap, Some(now_unix_secs())))
            .transpose()?;
        let bucket = bucket_settings(&engine, bucket_name)?;

        let (eff_alg, eff_kms, eff_bkey) = resolve_and_validate_write_encryption(
            &bucket.encryption,
            bucket.lifetime_bound_kms_key.as_deref(),
            verified.as_ref().map(|payload| &payload.encryption),
            requested_sse,
            requested_kms_key_id.as_deref(),
            requested_bucket_key,
        )?;
        // Re-verify `kms:GenerateDataKey` against the authoritative post-sync resolved write
        // encryption right before sealing so a concurrent `PutBucketEncryption` upgrade during
        // body buffering cannot bypass KMS authorization (TOCTOU guard).
        if eff_alg == DirectorySseAlgorithm::AwsKms {
            let key_id = eff_kms
                .as_deref()
                .ok_or_else(|| ExpressError::AccessDenied("Missing KMS key identifier for SSE-KMS directory write".into()))?;
            authorize_express_kms_action(kms_envelope, rustfs_policy::policy::action::KmsAction::GenerateDataKeyAction, key_id)
                .await?;
        }

        let seg_checksum_raw = match (checksum_algorithm, expected_checksum_b64) {
            (Some(alg), Some(exp)) => Some(alg.verify_base64(&body, exp)?),
            (Some(alg), None) => Some(alg.compute_raw(&body)),
            (None, _) => None,
        };
        // A later append may request its first full-object CRC after this payload is no longer in memory.
        let precomputed_crcs = checksum_algorithm.is_none().then(|| PrecomputedSegmentCrcs::compute(&body));

        for attempt in 0..3u8 {
            if attempt > 0 {
                sync_from_ecstore(&store, &engine).await?;
            }
            let (target_object_id, next_seg_id, implicit_sha, page) = {
                let sm = engine.state.read();
                if let Some(offset) = write_offset_bytes
                    && let Some(b) = sm.buckets.get(bucket_name)
                    && let Some(obj) = b.objects.get(key)
                {
                    if b.bucket_instance_id == bucket.bucket_instance_id && body.len() as u64 <= MAX_SINGLE_APPEND_BYTES {
                        sm.require_available_key(b.bucket_instance_id, key)?;
                        obj.preflight_append(&conditions, offset, eff_alg, eff_kms.as_deref())?;
                    }
                    // Segment zero is reserved for a new identity, even when the old payload was empty.
                    let next = Some(obj.part_count)
                        .filter(|n| *n > 0)
                        .ok_or_else(|| ExpressError::InternalError("Invalid append base segment count".into()))?;
                    let implicit_sha = obj.checksum.as_ref().and_then(|c| {
                        (c.checksum_type == ExpressChecksumType::Composite
                            && matches!(c.algorithm, ExpressChecksumAlgorithm::Sha1 | ExpressChecksumAlgorithm::Sha256))
                        .then_some(c.algorithm)
                    });
                    (
                        obj.object_id,
                        next,
                        implicit_sha,
                        if sealed_pages_enabled() {
                            manifest::draft_compact(obj, bucket.bucket_instance_id)?
                        } else {
                            manifest::draft(obj)?
                        },
                    )
                } else {
                    (Uuid::new_v4(), 0, None, None)
                }
            };

            // An existing composite SHA checksum needs the plaintext part digest
            // even when the client omitted a checksum header on this append.
            let effective_checksum = checksum_algorithm.or(implicit_sha);
            let part_digest = seg_checksum_raw
                .clone()
                .or_else(|| implicit_sha.map(|alg| alg.compute_raw(&body)));

            #[cfg(feature = "e2e-test-hooks")]
            let observer = chaos_observer::Probe::new(bucket_name, key);
            let write = write_physical_segment(
                &store,
                &engine,
                bucket_name,
                bucket.bucket_instance_id,
                &bucket.zone_id,
                target_object_id,
                next_seg_id,
                Some(write_offset_bytes.unwrap_or(0)),
                page,
                if write_offset_bytes.is_some() && attempt < 2 {
                    SegmentPlaintext::Borrowed(&body)
                } else {
                    SegmentPlaintext::Owned(std::mem::take(&mut body))
                },
                eff_alg,
                eff_kms.as_deref(),
                eff_bkey,
                #[cfg(feature = "e2e-test-hooks")]
                observer.as_ref(),
            );
            #[cfg(not(feature = "e2e-test-hooks"))]
            let written = write.await?;
            #[cfg(feature = "e2e-test-hooks")]
            let written = if let (Some(probe), 1, Some(offset)) = (&observer, next_seg_id, write_offset_bytes) {
                // Verify the immutable base concurrently with the retry, before publishing it.
                let heal =
                    chaos_heal::verify_append_base(&store, bucket_name, key, bucket.bucket_instance_id, target_object_id, offset);
                let (written, base) = tokio::join!(write, heal);
                let written = written?;
                let observation = match base {
                    Ok(base) => {
                        probe
                            .healed(bucket.bucket_instance_id, target_object_id, offset, base, written.0.attempt_id)
                            .await
                    }
                    Err(error) => Err(error),
                };
                if let Err(error) = observation {
                    return written.1.resolve(Err(error)).await;
                }
                written
            } else {
                write.await?
            };
            let (new_segment, reservation, frame, _proof) = written;
            transaction::check_guard(&reservation)?;
            let commit_res = transaction::commit_reserved(
                reservation,
                &store,
                &engine,
                ZonalCommand::PutObjectOrAppend {
                    bucket_name: bucket_name.to_owned(),
                    bucket_instance_id: bucket.bucket_instance_id,
                    object_id: target_object_id,
                    key: key.to_owned(),
                    write_offset_bytes,
                    expected_conditions: conditions.clone(),
                    new_segment,
                    content_type: content_type.clone(),
                    user_metadata: user_metadata.clone(),
                    encryption_algorithm: eff_alg,
                    kms_key_id: eff_kms.clone(),
                    bucket_key_enabled: eff_bkey,
                    checksum_algorithm: effective_checksum,
                    checksum_type,
                    segment_checksum_raw: part_digest,
                    segment_precomputed_crcs: precomputed_crcs.clone(),
                    promoted_base_segment: None,
                    now_unix: now_unix_secs(),
                },
            )
            .await;

            match commit_res {
                Ok(res) => {
                    manifest::remember(frame);
                    #[cfg(feature = "e2e-test-hooks")]
                    if let Some(probe) = observer
                        && next_seg_id == 2
                    {
                        // Never turn an acknowledged durable commit into a failed S3 operation.
                        // Missing or incomplete evidence instead fails the out-of-band verifier.
                        let _ = probe.checkpoint(&store, bucket.bucket_instance_id, &res).await;
                    }
                    return Ok((res, eff_alg, eff_kms, eff_bkey));
                }
                Err(ExpressError::Custom { ref code, .. }) if code == "RetryAppendSeal" && attempt < 2 => {
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        Err(ExpressError::ServiceUnavailable(
            "Concurrent append contention exceeded retry limit".into(),
        ))
    }

    /// Audited gateway wrapper for `RenameObject`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_rename_object(
        envelope: RequestEnvelope,
        context: Option<&AppContext>,
        bucket_name: &str,
        principal: &str,
        client_token: Option<String>,
        source_key: String,
        dest_key: String,
        source_conditions: ObjectConditions,
        dest_conditions: ObjectConditions,
    ) -> S3Result<CommandResult> {
        RequestEnvelope::audit_only_operation(envelope, S3Operation::RenameObject, StatusCode::OK, |_| async move {
            Self::rename_object(
                context,
                bucket_name,
                principal,
                client_token,
                source_key,
                dest_key,
                source_conditions,
                dest_conditions,
            )
            .await
            .map_err(express_err_to_s3_error)
        })
        .await
    }

    /// Zero-copy atomic `RenameObject`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn rename_object(
        context: Option<&AppContext>,
        bucket_name: &str,
        principal: &str,
        client_token: Option<String>,
        source_key: String,
        dest_key: String,
        source_conditions: ObjectConditions,
        dest_conditions: ObjectConditions,
    ) -> Result<CommandResult, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = bucket_settings(&engine, bucket_name)?;

        distributed_commit(
            &store,
            &engine,
            ZonalCommand::RenameObject {
                tx_id: Uuid::new_v4(),
                bucket_name: bucket_name.to_owned(),
                bucket_instance_id: bucket.bucket_instance_id,
                principal: principal.to_owned(),
                client_token,
                source_key,
                dest_key,
                source_conditions,
                dest_conditions,
                now_unix: now_unix_secs(),
            },
        )
        .await
    }

    /// Head directory object metadata (linearizable read).
    pub(crate) async fn head_object(
        context: Option<&AppContext>,
        bucket_name: &str,
        key: &str,
        needs_parts: bool,
    ) -> Result<DirectoryObjectEntry, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_request_view(&store, &engine, Purpose::Metadata).await?;
        let entry = {
            let sm = engine.state.read();
            let bucket = active_bucket(&sm, bucket_name)?;
            sm.require_available_key(bucket.bucket_instance_id, key)?;
            bucket
                .objects
                .get(key)
                .cloned()
                .ok_or_else(|| ExpressError::NoSuchKey(key.to_owned()))?
        };
        if needs_parts && entry.segments.iter().any(manifest::is_page) {
            return Ok(Self::read_snapshot(context, bucket_name, key).await?.entry);
        }
        Ok(entry)
    }

    /// Conditional `DeleteObject` (missing + Size/Mtime only -> 204; mismatch -> 412).
    pub(crate) async fn delete_object(
        context: Option<&AppContext>,
        bucket_name: &str,
        key: &str,
        conditions: ObjectConditions,
    ) -> Result<bool, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = bucket_settings(&engine, bucket_name)?;
        let res = distributed_commit(
            &store,
            &engine,
            ZonalCommand::DeleteObject {
                tx_id: Uuid::new_v4(),
                bucket_name: bucket_name.to_owned(),
                bucket_instance_id: bucket.bucket_instance_id,
                key: key.to_owned(),
                conditions,
                now_unix: now_unix_secs(),
            },
        )
        .await?;
        Ok(matches!(res, CommandResult::Deleted { existed: true }))
    }

    /// Snapshot-isolated `ListObjectsV2` on a directory bucket with AP scope enforcement before pagination.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn list_objects_v2(
        context: Option<&AppContext>,
        bucket_name: &str,
        delimiter: Option<&str>,
        prefix: Option<&str>,
        start_after: Option<&str>,
        continuation_token: Option<&str>,
        max_keys: usize,
        ap_scope: Option<&AccessPointScope>,
    ) -> Result<DirectoryListPage, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_request_view(&store, &engine, Purpose::Metadata).await?;
        engine.list_objects_v2(
            bucket_name,
            delimiter,
            prefix,
            start_after,
            continuation_token,
            max_keys,
            ap_scope,
            now_unix_secs(),
        )
    }

    /// CreateMultipartUpload on a directory bucket.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn create_multipart_upload(
        context: Option<&AppContext>,
        kms_envelope: &crate::app::RequestEnvelope,
        bucket_name: &str,
        key: &str,
        content_type: String,
        user_metadata: BTreeMap<String, String>,
        requested_sse: Option<DirectorySseAlgorithm>,
        requested_kms_key_id: Option<String>,
        requested_bucket_key: Option<bool>,
        session_encryption: Option<&SessionEncryptionSpec>,
        checksum_algorithm: Option<ExpressChecksumAlgorithm>,
        checksum_type: Option<ExpressChecksumType>,
    ) -> Result<(String, DirectorySseAlgorithm, Option<String>, bool), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = bucket_settings(&engine, bucket_name)?;

        let (eff_alg, eff_kms, eff_bkey) = resolve_and_validate_write_encryption(
            &bucket.encryption,
            bucket.lifetime_bound_kms_key.as_deref(),
            session_encryption,
            requested_sse,
            requested_kms_key_id.as_deref(),
            requested_bucket_key,
        )?;
        if eff_alg == DirectorySseAlgorithm::AwsKms {
            let key_id = eff_kms
                .as_deref()
                .ok_or_else(|| ExpressError::AccessDenied("Missing KMS key identifier for SSE-KMS multipart upload".into()))?;
            authorize_express_kms_action(kms_envelope, rustfs_policy::policy::action::KmsAction::GenerateDataKeyAction, key_id)
                .await?;
        }
        let upload_id = format!("exp-{}", Uuid::new_v4());
        let record = MultipartUploadRecord {
            upload_id: upload_id.clone(),
            bucket_instance_id: bucket.bucket_instance_id,
            key: key.to_owned(),
            object_id: Uuid::new_v4(),
            initiated_at_unix: now_unix_secs(),
            content_type,
            user_metadata,
            encryption_algorithm: eff_alg,
            kms_key_id: eff_kms.clone(),
            bucket_key_enabled: eff_bkey,
            checksum_algorithm,
            checksum_type,
            parts: BTreeMap::new(),
        };
        distributed_commit(&store, &engine, ZonalCommand::CreateMultipartUpload { record }).await?;
        Ok((upload_id, eff_alg, eff_kms, eff_bkey))
    }

    /// UploadPart on a directory bucket (returns `(etag, checksum_algorithm, checksum_raw)` and cleans up on commit error).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn upload_part(
        context: Option<&AppContext>,
        kms_envelope: &crate::app::RequestEnvelope,
        bucket_name: &str,
        upload_id: &str,
        part_number: u32,
        body: Vec<u8>,
        expected: Option<ExpressPartChecksum<'_>>,
    ) -> Result<(String, Option<ExpressChecksumAlgorithm>, Option<Vec<u8>>), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let (bucket, upload) =
            with_active_bucket(&engine, bucket_name, |b| (BucketSettings::from(b), b.uploads.get(upload_id).cloned()))?;
        let upload = upload.ok_or_else(|| ExpressError::NoSuchUpload(upload_id.to_owned()))?;
        if upload.encryption_algorithm == DirectorySseAlgorithm::AwsKms {
            let key_id = upload
                .kms_key_id
                .as_deref()
                .ok_or_else(|| ExpressError::AccessDenied("Missing KMS key identifier on SSE-KMS multipart upload".into()))?;
            authorize_express_kms_action(kms_envelope, rustfs_policy::policy::action::KmsAction::GenerateDataKeyAction, key_id)
                .await?;
        }

        // An individually checksummed part must be verified even when initiation
        // did not request an aggregate checksum. Never reinterpret a digest as
        // another algorithm with the same wire length (CRC32 and CRC32C).
        let response_algorithm = upload.checksum_algorithm.or_else(|| expected.as_ref().map(|cs| cs.algorithm));
        let checksum_raw = match expected {
            Some(cs) if upload.checksum_algorithm.is_some_and(|algorithm| algorithm != cs.algorithm) => {
                return Err(ExpressError::InvalidRequest(
                    "Part checksum algorithm differs from the multipart upload".into(),
                ));
            }
            Some(cs) => Some(cs.algorithm.verify_base64(&body, cs.value)?),
            None => upload.checksum_algorithm.map(|algorithm| algorithm.compute_raw(&body)),
        };

        let internal_crcs = upload
            .checksum_algorithm
            .is_none()
            .then(|| PrecomputedSegmentCrcs::compute(&body));
        let (seg, reservation, _, _) = write_physical_segment(
            &store,
            &engine,
            bucket_name,
            bucket.bucket_instance_id,
            &bucket.zone_id,
            upload.object_id,
            part_number,
            None,
            None,
            SegmentPlaintext::Owned(body),
            upload.encryption_algorithm,
            upload.kms_key_id.as_deref(),
            upload.bucket_key_enabled,
            #[cfg(feature = "e2e-test-hooks")]
            None,
        )
        .await?;
        transaction::check_guard(&reservation)?;
        let etag = format!("\"{}\"", &seg.sha256_hex[..32]);
        let part = MultipartPartRecord {
            part_number,
            etag: etag.clone(),
            size: seg.plain_len,
            last_modified_unix: now_unix_secs(),
            checksum_raw: checksum_raw.clone().filter(|_| upload.checksum_algorithm.is_some()),
            internal_crcs,
            segment: seg,
        };
        transaction::commit_reserved(
            reservation,
            &store,
            &engine,
            ZonalCommand::UploadPart {
                bucket_name: bucket_name.to_owned(),
                bucket_instance_id: bucket.bucket_instance_id,
                upload_id: upload_id.to_owned(),
                part,
            },
        )
        .await?;
        Ok((etag, response_algorithm, checksum_raw))
    }

    /// CompleteMultipartUpload on a directory bucket.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn complete_multipart_upload(
        context: Option<&AppContext>,
        bucket_name: &str,
        upload_id: &str,
        requested_parts: Vec<(u32, String)>,
        requested_part_checksums: BTreeMap<u32, (ExpressChecksumAlgorithm, String)>,
        expected_checksum: Option<(ExpressChecksumAlgorithm, String)>,
        expected_checksum_type: Option<ExpressChecksumType>,
        expected_mpu_object_size: Option<u64>,
        conditions: ObjectConditions,
    ) -> Result<CommandResult, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = bucket_settings(&engine, bucket_name)?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::CompleteMultipartUpload {
                tx_id: Uuid::new_v4(),
                bucket_name: bucket_name.to_owned(),
                bucket_instance_id: bucket.bucket_instance_id,
                upload_id: upload_id.to_owned(),
                requested_parts,
                requested_part_checksums,
                expected_checksum,
                expected_checksum_type,
                expected_mpu_object_size,
                conditions,
                now_unix: now_unix_secs(),
            },
        )
        .await
    }

    /// AbortMultipartUpload on a directory bucket.
    pub(crate) async fn abort_multipart_upload(
        context: Option<&AppContext>,
        bucket_name: &str,
        upload_id: &str,
        if_match_initiated_time: Option<i64>,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = bucket_settings(&engine, bucket_name)?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::AbortMultipartUpload {
                tx_id: Uuid::new_v4(),
                bucket_name: bucket_name.to_owned(),
                bucket_instance_id: bucket.bucket_instance_id,
                upload_id: upload_id.to_owned(),
                if_match_initiated_time,
                now_unix: now_unix_secs(),
            },
        )
        .await?;
        Ok(())
    }

    /// Audited gateway wrapper for `PutBucketInventoryConfiguration`.
    pub(crate) async fn execute_put_bucket_inventory(
        envelope: RequestEnvelope,
        context: Option<&AppContext>,
        bucket_name: &str,
        config: InventoryConfiguration,
    ) -> S3Result<()> {
        RequestEnvelope::audit_only_operation(
            envelope,
            S3Operation::PutBucketInventoryConfiguration,
            StatusCode::OK,
            |_| async move {
                Self::put_bucket_inventory(context, bucket_name, config)
                    .await
                    .map_err(express_err_to_s3_error)
            },
        )
        .await
    }

    /// Audited gateway wrapper for `PutBucketMetricsConfiguration`.
    pub(crate) async fn execute_put_bucket_metrics(
        envelope: RequestEnvelope,
        context: Option<&AppContext>,
        bucket_name: &str,
        config: MetricsConfiguration,
    ) -> S3Result<()> {
        RequestEnvelope::audit_only_operation(
            envelope,
            S3Operation::PutBucketMetricsConfiguration,
            StatusCode::OK,
            |_| async move {
                Self::put_bucket_metrics(context, bucket_name, config)
                    .await
                    .map_err(express_err_to_s3_error)
            },
        )
        .await
    }

    /// Put/Get/Delete Inventory & Metrics & Policy & Encryption configs cleanly.
    pub(crate) async fn put_bucket_inventory(
        context: Option<&AppContext>,
        bucket_name: &str,
        config: InventoryConfiguration,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = bucket_settings(&engine, bucket_name)?;
        inventory::validate_configuration(&config, &bucket.arn)?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::PutBucketInventory {
                bucket_name: bucket_name.to_owned(),
                config,
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn put_bucket_metrics(
        context: Option<&AppContext>,
        bucket_name: &str,
        config: MetricsConfiguration,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::PutBucketMetrics {
                bucket_name: bucket_name.to_owned(),
                config,
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn put_bucket_encryption(
        context: Option<&AppContext>,
        bucket_name: &str,
        config: DirectoryBucketEncryptionConfig,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::PutBucketEncryption {
                bucket_name: bucket_name.to_owned(),
                config,
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn delete_bucket_encryption(context: Option<&AppContext>, bucket_name: &str) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::DeleteBucketEncryption {
                bucket_name: bucket_name.to_owned(),
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn put_bucket_policy(
        context: Option<&AppContext>,
        bucket_name: &str,
        policy_json: String,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = bucket_settings(&engine, bucket_name)?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::PutBucketPolicy {
                bucket_name: bucket_name.to_owned(),
                policy_json,
            },
        )
        .await?;
        let new_gen = engine
            .state
            .read()
            .buckets
            .get(bucket_name)
            .map(|b| b.config_generation)
            .unwrap_or_else(|| bucket.config_generation.saturating_add(1));
        // Policy hardening immediately invalidates prior sessions & cached decryption keys across the cluster!
        engine.sessions.bump_bucket_policy_epoch(bucket.bucket_instance_id, new_gen);
        engine.encryption.invalidate_cache_for_bucket(bucket.bucket_instance_id);
        publish_revocation_watermark(&store, &engine).await?;
        Ok(())
    }

    pub(crate) async fn delete_bucket_policy(context: Option<&AppContext>, bucket_name: &str) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = bucket_settings(&engine, bucket_name)?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::DeleteBucketPolicy {
                bucket_name: bucket_name.to_owned(),
            },
        )
        .await?;
        let new_gen = engine
            .state
            .read()
            .buckets
            .get(bucket_name)
            .map(|b| b.config_generation)
            .unwrap_or_else(|| bucket.config_generation.saturating_add(1));
        engine.sessions.bump_bucket_policy_epoch(bucket.bucket_instance_id, new_gen);
        engine.encryption.invalidate_cache_for_bucket(bucket.bucket_instance_id);
        publish_revocation_watermark(&store, &engine).await?;
        Ok(())
    }

    pub(crate) async fn put_bucket_lifecycle(
        context: Option<&AppContext>,
        bucket_name: &str,
        config: DirectoryLifecycleConfig,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::PutBucketLifecycle {
                bucket_name: bucket_name.to_owned(),
                config,
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn delete_bucket_lifecycle(context: Option<&AppContext>, bucket_name: &str) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::DeleteBucketLifecycle {
                bucket_name: bucket_name.to_owned(),
            },
        )
        .await?;
        Ok(())
    }

    /// Audited gateway wrapper for `DeleteBucketInventoryConfiguration`.
    pub(crate) async fn execute_delete_bucket_inventory(
        envelope: RequestEnvelope,
        context: Option<&AppContext>,
        bucket_name: &str,
        id: &str,
    ) -> S3Result<()> {
        RequestEnvelope::audit_only_operation(
            envelope,
            S3Operation::DeleteBucketInventoryConfiguration,
            StatusCode::NO_CONTENT,
            |_| async move {
                Self::delete_bucket_inventory(context, bucket_name, id)
                    .await
                    .map_err(express_err_to_s3_error)
            },
        )
        .await
    }

    /// Audited gateway wrapper for `DeleteBucketMetricsConfiguration`.
    pub(crate) async fn execute_delete_bucket_metrics(
        envelope: RequestEnvelope,
        context: Option<&AppContext>,
        bucket_name: &str,
        id: &str,
    ) -> S3Result<()> {
        RequestEnvelope::audit_only_operation(
            envelope,
            S3Operation::DeleteBucketMetricsConfiguration,
            StatusCode::NO_CONTENT,
            |_| async move {
                Self::delete_bucket_metrics(context, bucket_name, id)
                    .await
                    .map_err(express_err_to_s3_error)
            },
        )
        .await
    }

    pub(crate) async fn delete_bucket_inventory(
        context: Option<&AppContext>,
        bucket_name: &str,
        id: &str,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::DeleteBucketInventory {
                bucket_name: bucket_name.to_owned(),
                id: id.to_owned(),
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn delete_bucket_metrics(
        context: Option<&AppContext>,
        bucket_name: &str,
        id: &str,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::DeleteBucketMetrics {
                bucket_name: bucket_name.to_owned(),
                id: id.to_owned(),
            },
        )
        .await?;
        Ok(())
    }

    /// Read raw bytes from a general-purpose ECStore bucket after authorizing `kms:Decrypt` on any
    /// SSE-KMS source object (used for `CopyObject` and `UploadPartCopy` from general -> directory).
    pub(crate) async fn read_general_copy_source_bytes(
        context: Option<&AppContext>,
        source_bucket: &str,
        source_key: &str,
        source_version: Option<&str>,
        byte_range: Option<(u64, u64)>,
        read_principal: Option<&crate::storage::sse::SseKmsPrincipal>,
    ) -> Result<ExpressCopySource, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let range = byte_range.map(|(s, e)| HTTPRangeSpec {
            is_suffix_length: false,
            start: s as i64,
            end: e as i64,
        });
        let opts = get_opts(source_bucket, source_key, source_version.map(str::to_owned), None, &HeaderMap::new())
            .await
            .map_err(|e| map_copy_source_storage_error(source_bucket, source_key, e))?;
        // Pin the exact prepared source object before authorizing `kms:Decrypt` and binding the
        // Bucket-Key reader so concurrent overwrites cannot create a TOCTOU window.
        let prepared = Box::pin(store.prepare_get_object_reader(source_bucket, source_key, range, HeaderMap::new(), &opts))
            .await
            .map_err(|e| map_copy_source_storage_error(source_bucket, source_key, e))?;
        {
            let prepared_info = prepared.object_info();
            if prepared_info.delete_marker {
                let err = if opts.version_id.is_none() {
                    StorageError::ObjectNotFound(source_bucket.to_owned(), source_key.to_owned())
                } else {
                    StorageError::MethodNotAllowed
                };
                return Err(map_copy_source_storage_error(source_bucket, source_key, err));
            }
            crate::storage::sse::authorize_sse_kms_object_read(read_principal, &prepared_info.user_defined)
                .await
                .map_err(|err| ExpressError::AccessDenied(err.to_string()))?;
        }
        let prepared = crate::storage::sse::bind_bucket_key_reader(prepared, read_principal);
        let (reader, _source_cancel_guard) = Box::pin(prepared.into_reader_for_copy())
            .await
            .map_err(|e| map_copy_source_storage_error(source_bucket, source_key, e))?;
        let info = reader.object_info;
        // Enforce 5 GiB single-copy limit BEFORE buffering source bytes in memory (prevents OOM DoS!)
        let expected_len: u64 = match byte_range {
            Some((s, e)) => e.saturating_sub(s).saturating_add(1),
            None => u64::try_from(info.size.max(0)).unwrap_or(u64::MAX),
        };
        if expected_len > MAX_SINGLE_APPEND_BYTES {
            return Err(ExpressError::EntityTooLarge(format!(
                "Copy source exceeds maximum single-copy limit of {MAX_SINGLE_APPEND_BYTES} bytes"
            )));
        }
        let _mem_lease = acquire_express_memory_lease(expected_len).await?;
        let mut bytes = Vec::new();
        if let Ok(reserve_len) = usize::try_from(expected_len) {
            bytes
                .try_reserve(reserve_len)
                .map_err(|_| ExpressError::ServiceUnavailable("Insufficient memory for Express copy source".into()))?;
        }
        reader
            .stream
            .take(MAX_SINGLE_APPEND_BYTES + 1)
            .read_to_end(&mut bytes)
            .await
            .map_err(|e| ExpressError::ServiceUnavailable(format!("Failed reading copy source: {e}")))?;
        if bytes.len() as u64 > MAX_SINGLE_APPEND_BYTES {
            return Err(ExpressError::EntityTooLarge(format!(
                "Copy source stream exceeded maximum single-copy limit of {MAX_SINGLE_APPEND_BYTES} bytes"
            )));
        }
        let source_version_id = match info.version_id {
            Some(vid) if !vid.is_nil() => Some(vid.to_string()),
            _ if source_version.is_some()
                || BucketVersioningSys::prefix_enabled(source_bucket, source_key).await
                || BucketVersioningSys::prefix_suspended(source_bucket, source_key).await =>
            {
                Some("null".to_owned())
            }
            _ => None,
        };
        let etag = info.etag.unwrap_or_default();
        let content_type = info.content_type.unwrap_or_else(|| "application/octet-stream".to_owned());
        let last_mod = info.mod_time.map(|t| t.unix_timestamp()).unwrap_or_else(now_unix_secs);
        let mut meta = BTreeMap::new();
        for (k, v) in info.user_defined.iter() {
            if let Some(stripped) = k.to_ascii_lowercase().strip_prefix("x-amz-meta-") {
                meta.insert(stripped.to_owned(), v.clone());
            }
        }
        let checksum_algorithm = info.checksum.as_ref().and_then(|stored| {
            let (checksums, _) = rustfs_rio::read_checksums(stored.as_ref(), 0);
            checksums
                .keys()
                .find_map(|name| ExpressChecksumAlgorithm::parse_header(name).ok())
        });
        Ok(ExpressCopySource {
            bytes,
            etag,
            content_type,
            user_metadata: meta,
            last_modified_unix: last_mod,
            checksum_algorithm,
            source_version_id,
        })
    }

    pub(crate) async fn create_access_point(
        context: Option<&AppContext>,
        account_id: &str,
        name: &str,
        bucket_name: &str,
        scope: Option<AccessPointScope>,
        tags: BTreeMap<String, String>,
    ) -> Result<(String, String), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = bucket_settings(&engine, bucket_name)?;
        validate_directory_access_point_name(name, Some(&bucket.zone_id))?;
        // The alias currently equals the AP name and shares the bucket namespace.
        ensure_directory_name_available(&store, &engine, name).await?;
        let arn = directory_access_point_arn(&bucket.region, account_id, name);
        let scope_version = engine
            .state
            .read()
            .access_point_scope_floors
            .get(name)
            .copied()
            .unwrap_or(0)
            .max(engine.sessions.access_point_min_scope(name))
            .max(1);
        let record = AccessPointRecord {
            name: name.to_owned(),
            alias: name.to_owned(),
            arn: arn.clone(),
            account_id: account_id.to_owned(),
            region: bucket.region,
            bucket_name: bucket.name,
            bucket_instance_id: bucket.bucket_instance_id,
            zone_id: bucket.zone_id,
            created_at_unix: now_unix_secs(),
            policy_json: None,
            scope,
            scope_version,
            tags,
        };
        let res = distributed_commit(&store, &engine, ZonalCommand::CreateAccessPoint { record }).await?;
        match res {
            CommandResult::AccessPointCreated { arn, alias } => Ok((arn, alias)),
            _ => Err(ExpressError::InternalError("Unexpected CreateAccessPoint result".into())),
        }
    }
    /// Record request metrics for configurations matching the bucket, key and access point.
    pub(crate) fn record_bucket_metric(
        bucket_name: &str,
        key: Option<&str>,
        access_point_arn: Option<&str>,
        status: u16,
        bytes_uploaded: u64,
        bytes_downloaded: u64,
        latency_us: u64,
    ) {
        if let Some(engine) = global_express_engine() {
            if engine
                .state
                .read()
                .buckets
                .get(bucket_name)
                .is_none_or(|b| b.metrics_configs.is_empty())
            {
                return;
            }
            engine.state.write().record_metrics(
                bucket_name,
                key,
                access_point_arn,
                status,
                (bytes_uploaded, bytes_downloaded),
                latency_us,
            );
        }
    }
}

// Neither a directory bucket nor an access point may take over an existing
// general-purpose name. An inconclusive storage lookup must not authorize
// creation. A known collision is refused even if the reservation cannot be saved.
async fn ensure_directory_name_available(store: &Arc<ECStore>, engine: &ExpressEngine, name: &str) -> Result<(), ExpressError> {
    if !legacy_bucket_present(store.get_bucket_info(name, &BucketOptions::default()).await)? {
        return Ok(());
    }
    let _ = distributed_commit(
        store,
        engine,
        ZonalCommand::ReserveLegacyGeneralBucket {
            bucket_name: name.to_owned(),
        },
    )
    .await;
    Err(ExpressError::BucketAlreadyExists(format!(
        "Bucket '{name}' already exists as a legacy general-purpose bucket"
    )))
}

fn legacy_bucket_present<T>(result: Result<T, StorageError>) -> Result<bool, ExpressError> {
    match result {
        Ok(_) => Ok(true),
        // is_err_bucket_not_found also accepts DiskNotFound. A missing disk
        // cannot establish that the name is free.
        Err(StorageError::VolumeNotFound | StorageError::BucketNotFound(_)) => Ok(false),
        Err(_) => Err(ExpressError::ServiceUnavailable("Cannot verify general-purpose bucket ownership".into())),
    }
}

async fn write_segment_to_pool(
    store: &Arc<ECStore>,
    pool_idx: usize,
    key: &str,
    bytes: Vec<u8>,
    reservation: &rustfs_lock::NamespaceLockGuard,
    permit: &DirectoryPublication,
) -> Result<(), ExpressError> {
    let mut reader = PutObjReader::from_vec(bytes);
    store
        .put_prepared_directory_segment(pool_idx, key, &mut reader, reservation, permit)
        .await
        .map_err(|_| ExpressError::ServiceUnavailable("Directory segment write failed".into()))?;
    Ok(())
}

fn bound_pool_index(
    live: &ZoneTopologyRegistry,
    zone_id: &str,
    allowed: &[Uuid],
    pool_uuid: Uuid,
) -> Result<usize, ExpressError> {
    live.pools
        .get(&pool_uuid)
        .filter(|pool| pool.zone_id.as_deref() == Some(zone_id) && allowed.contains(&pool_uuid))
        .map(|pool| pool.pool_index)
        .ok_or_else(|| ExpressError::ServiceUnavailable("Referenced directory pool unavailable in the bucket AZ".into()))
}

async fn read_segment_from_pool(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    zone_id: &str,
    allowed: &[Uuid],
    segment: &PhysicalSegmentRef,
) -> Result<Vec<u8>, ExpressError> {
    let live = live_directory_pools(store, engine).await?;
    let idx = bound_pool_index(&live, zone_id, allowed, segment.pool_uuid)?;
    let pool = store
        .pools
        .get(idx)
        .ok_or_else(|| ExpressError::ServiceUnavailable("Directory pool unavailable".into()))?;
    let key = &segment.physical_key;
    // Generation 1 stored the pool position in set_idx. Never treat it as
    // a pool identifier, even if the original UUID no longer resolves.
    if !matches!(segment.layout_gen, 1 | 2)
        || (segment.layout_gen == 2 && pool.get_disks_by_key(key).set_index != segment.set_idx)
    {
        return Err(ExpressError::ServiceUnavailable("Directory segment layout mismatch".into()));
    }
    let reader = pool
        .get_object_reader(RUSTFS_META_BUCKET, key, None, HeaderMap::new(), &ObjectOptions::default())
        .await
        .map_err(|_| ExpressError::ServiceUnavailable("Referenced directory segment unavailable".into()))?;
    // Manifest pages also use this physical layout, but do not store a
    // ciphertext and their logical extent is not their encoded length.
    let encrypted_len = if segment.layout_gen == 2 && segment.encryption.is_some() {
        Some(
            rustfs_s3express::encryption::DirectoryEncryptionEngine::sealed_segment_len(segment.plain_len)
                .ok_or_else(|| ExpressError::InternalError("Invalid encrypted segment length".into()))?,
        )
    } else {
        None
    };
    if segment.layout_gen == 2 && segment.encryption.is_none() {
        // Manifest frames carry a logical extent independent of their wire size.
        return read_segment_bytes(reader.stream.take(4 * 1024 * 1024 + 1), None).await;
    }
    read_segment_bytes(reader.stream, encrypted_len).await
}

fn map_copy_source_storage_error(source_bucket: &str, source_key: &str, err: StorageError) -> ExpressError {
    if is_err_version_not_found(&err) {
        return ExpressError::Custom {
            status: 404,
            code: "NoSuchVersion".into(),
            message: format!("The specified version of '{source_bucket}/{source_key}' does not exist"),
        };
    }
    if is_err_object_not_found(&err) {
        return ExpressError::NoSuchKey(format!("{source_bucket}/{source_key}"));
    }
    match err {
        // `is_err_bucket_not_found` also matches `DiskNotFound`; only definitive volume/bucket absence is 404.
        StorageError::VolumeNotFound | StorageError::BucketNotFound(_) => ExpressError::NoSuchBucket(source_bucket.to_owned()),
        StorageError::InvalidRangeSpec(_) => ExpressError::Custom {
            status: 416,
            code: "InvalidRange".into(),
            message: "The requested range is not satisfiable".into(),
        },
        StorageError::InvalidVersionID(_, _, vid) => ExpressError::InvalidArgument(format!("Invalid versionId '{vid}'")),
        StorageError::PreconditionFailed => ExpressError::PreconditionFailed("Copy source precondition failed".into()),
        StorageError::NotModified => ExpressError::NotModified("Copy source not modified".into()),
        other => ExpressError::ServiceUnavailable(format!("Copy source '{source_bucket}/{source_key}' unavailable: {other}")),
    }
}

async fn read_segment_bytes(stream: impl tokio::io::AsyncRead + Unpin, expected: Option<u64>) -> Result<Vec<u8>, ExpressError> {
    let max_unbounded = MAX_SINGLE_APPEND_BYTES.saturating_add(64);
    if let Some(len) = expected
        && len > max_unbounded
    {
        return Err(ExpressError::EntityTooLarge("Directory segment exceeds maximum permitted size".into()));
    }
    let _mem_lease = acquire_express_memory_lease(expected.unwrap_or(EXPRESS_MEMORY_PAGE_BYTES)).await?;
    let mut out = Vec::new();
    if let Some(len) = expected
        && let Ok(cap) = usize::try_from(len)
    {
        out.try_reserve(cap)
            .map_err(|_| ExpressError::ServiceUnavailable("Insufficient memory for directory segment read".into()))?;
    }
    // An extra byte distinguishes a correct EOF from a longer physical object.
    let limit = expected.map_or(max_unbounded.saturating_add(1), |n| n.saturating_add(1));
    stream
        .take(limit)
        .read_to_end(&mut out)
        .await
        .map_err(|_| ExpressError::ServiceUnavailable("Directory segment stream interrupted".into()))?;
    if expected.is_none() && out.len() as u64 > max_unbounded {
        return Err(ExpressError::EntityTooLarge("Directory segment exceeds maximum permitted size".into()));
    }
    if expected.is_some_and(|len| u64::try_from(out.len()).ok() != Some(len)) {
        return Err(ExpressError::InternalError("Encrypted directory segment length mismatch".into()));
    }
    Ok(out)
}

#[cfg(test)]
fn segment_is_gone<T>(result: Result<T, StorageError>) -> bool {
    match result {
        Ok(_) => true,
        Err(error) => is_err_object_not_found(&error),
    }
}

fn publication_condition(etag: Option<String>) -> HTTPPreconditions {
    match etag {
        Some(value) => HTTPPreconditions {
            if_match: Some(value),
            ..Default::default()
        },
        None => HTTPPreconditions {
            if_none_match: Some("*".into()),
            ..Default::default()
        },
    }
}

async fn write_meta(
    store: &Arc<ECStore>,
    key: &str,
    mut reader: PutObjReader,
    etag: Option<String>,
    guard: &rustfs_lock::NamespaceLockGuard,
    reservations: &[&rustfs_lock::NamespaceLockGuard],
) -> Result<Option<String>, ExpressError> {
    // A delayed PUT must not replace a different writer's committed snapshot after a lease expires.
    let mut opts = ObjectOptions {
        write_completion: WriteCompletion::TailDrained,
        http_preconditions: Some(publication_condition(etag)),
        ..Default::default()
    };
    opts.add_namespace_lock_guard(guard);
    for reservation in reservations {
        transaction::check_guard(reservation)?;
        opts.add_namespace_lock_guard(reservation);
    }
    let info = store
        .put_object(RUSTFS_META_BUCKET, key, &mut reader, &opts)
        .await
        .map_err(|e| ExpressError::ServiceUnavailable(format!("ECStore meta write '{key}' failed: {e}")))?;
    // A missing hint is a cache miss, never a failed acknowledged write.
    Ok(info.etag.filter(|v| !v.is_empty()))
}

async fn read_meta_body(reader: GetObjectReader, key: &str) -> Result<(Vec<u8>, String), ExpressError> {
    if reader.object_info.size > MAX_META_READ_BYTES as i64 {
        return Err(ExpressError::ServiceUnavailable(format!(
            "ECStore meta '{key}' exceeds maximum permitted size"
        )));
    }
    let mut out = Vec::new();
    reader
        .stream
        .take(MAX_META_READ_BYTES + 1)
        .read_to_end(&mut out)
        .await
        .map_err(|e| ExpressError::ServiceUnavailable(format!("ECStore meta stream '{key}' failed: {e}")))?;
    if out.len() as u64 > MAX_META_READ_BYTES {
        return Err(ExpressError::ServiceUnavailable(format!(
            "ECStore meta '{key}' exceeds maximum permitted size"
        )));
    }
    let etag = reader
        .object_info
        .etag
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ExpressError::ServiceUnavailable("Express state has no revision ETag".into()))?;
    Ok((out, etag))
}

async fn read_meta_bytes_optional(store: &Arc<ECStore>, key: &str) -> Result<Option<(Vec<u8>, String)>, ExpressError> {
    match store
        .get_object_reader(RUSTFS_META_BUCKET, key, None, HeaderMap::new(), &ObjectOptions::default())
        .await
    {
        Ok(reader) => read_meta_body(reader, key).await.map(Some),
        Err(err) if is_err_object_not_found(&err) => Ok(None),
        Err(err) => Err(ExpressError::ServiceUnavailable(format!(
            "ECStore authoritative meta read '{key}' failed: {err}"
        ))),
    }
}

#[cfg(test)]
mod directory_storage_tests {
    #[test]
    fn directory_checkpoint_requires_one_unambiguous_ownership_marker() {
        for valid in [r#"{"gc_queue":[]}"#, r#"{"directory_operations":{}}"#] {
            super::validate_checkpoint_format(valid.as_bytes()).expect("known format");
        }
        for invalid in [
            r#"{}"#,
            r#"{"gc_queue":[],"directory_operations":{}}"#,
            r#"{"nested":{"directory_operations":{}}}"#,
            r#"{"directory_operations":{},"directory_operations":{}}"#,
        ] {
            assert!(super::validate_checkpoint_format(invalid.as_bytes()).is_err());
        }
    }

    use super::*;

    const LOGS: &str = "logs--use1-az4--x-s3";
    const INSTANCE: Uuid = Uuid::from_u128(1);
    const POOL: Uuid = Uuid::from_u128(2);

    #[tokio::test]
    async fn directory_segment_reads_check_exact_ciphertext_length_before_decryption() {
        use rustfs_s3express::encryption::DirectoryEncryptionEngine;
        let len = DirectoryEncryptionEngine::sealed_segment_len(4);
        assert_eq!(len, Some(20));
        assert_eq!(DirectoryEncryptionEngine::sealed_segment_len(u64::MAX), None);
        let encoded = [1_u8; 20];
        assert_eq!(read_segment_bytes(&encoded[..], len).await.expect("exact"), encoded);
        assert!(read_segment_bytes(&encoded[..19], len).await.is_err());
        let mut extra = &[0_u8; 1024][..];
        assert!(read_segment_bytes(&mut extra, len).await.is_err());
        assert_eq!(extra.len(), 1024 - 21);
        assert_eq!(read_segment_bytes(&encoded[..], None).await.expect("page"), encoded);
    }

    #[tokio::test(start_paused = true)]
    async fn pool_metadata_contention_waits_and_observes_new_suspensions() {
        use crate::app::storage_api::express_usecase::{PoolDecommissionInfo, PoolStatus};
        let meta = tokio::sync::RwLock::new(PoolMeta::default());
        let mut writer = meta.write().await;
        let read = read_pool_meta(&meta);
        tokio::pin!(read);
        assert!(futures::poll!(read.as_mut()).is_pending());
        writer.pools.push(PoolStatus {
            id: 0,
            cmd_line: String::new(),
            last_update: time::OffsetDateTime::UNIX_EPOCH,
            decommission: Some(PoolDecommissionInfo {
                queued: true,
                ..Default::default()
            }),
        });
        drop(writer);
        assert!(read.await.expect("writer released").is_suspended(0));
    }

    #[tokio::test(start_paused = true)]
    async fn pool_metadata_timeout_fails_closed_and_releases_waiter() {
        let meta = tokio::sync::RwLock::new(PoolMeta::default());
        let writer = meta.write().await;
        let start = tokio::time::Instant::now();
        let result = tokio::time::timeout(POOL_META_READ_TIMEOUT * 2, read_pool_meta(&meta))
            .await
            .expect("the inner timeout must bound the wait");
        assert!(matches!(result, Err(ExpressError::ServiceUnavailable(_))));
        assert!(start.elapsed() >= POOL_META_READ_TIMEOUT);
        drop(writer);
        assert!(meta.try_write().is_ok());
    }

    fn logs_engine() -> ExpressEngine {
        let engine = ExpressEngine::in_memory(Uuid::from_u128(3), "us-east-1".into(), "account".into(), b"synthetic");
        engine
            .commit(ZonalCommand::CreateDirectoryBucket {
                bucket_name: LOGS.into(),
                bucket_instance_id: INSTANCE,
                account_id: "account".into(),
                region: "us-east-1".into(),
                zone_id: "use1-az4".into(),
                primary_pool_uuid: POOL,
                allowed_pool_uuids: vec![POOL],
                topology_epoch: 1,
                tags: BTreeMap::new(),
                now_unix: 1,
            })
            .expect("create directory bucket");
        engine
    }

    #[tokio::test]
    async fn express_routing_distinguishes_ordinary_names_confirmed_misses_and_read_failures() {
        let engine = logs_engine();
        let ordinary = "ordinary-data";
        assert!(ExpressUsecase::resolve_directory_target(None, ordinary).await.is_none());
        assert_eq!(ExpressUsecase::is_directory_bucket(None, ordinary).await, Ok(false));

        let legacy = "legacy--use1-az4--x-s3";
        let error = ExpressError::ServiceUnavailable("topology unavailable".into());
        assert_eq!(
            directory_bucket_present(&engine, legacy, std::future::ready(Err(error.clone()))).await,
            Err(error)
        );
        assert_eq!(directory_bucket_present(&engine, legacy, std::future::ready(Ok(()))).await, Ok(false));
        assert_eq!(
            directory_bucket_present(&engine, LOGS, async { panic!("positive hint refreshed") }).await,
            Ok(true)
        );
        let record = engine.state.write().buckets.remove(LOGS).expect("bucket");
        let result = directory_bucket_present(&engine, LOGS, async {
            engine.state.write().buckets.insert(LOGS.to_owned(), record);
            Ok(())
        })
        .await;
        assert_eq!(result, Ok(true));
    }

    #[tokio::test]
    async fn read_lock_hint_refreshes_misses_and_never_publishes_a_negative_on_refresh_error() {
        let engine = logs_engine();
        let unavailable = ExpressError::ServiceUnavailable("refresh failed".into());
        for bucket in [LOGS, "missing"] {
            let result = reader::entry_for_lock(&engine, bucket, "a", std::future::ready(Err(unavailable.clone()))).await;
            assert_eq!(result, Err(unavailable.clone()));
        }

        let object = Uuid::from_u128(4);
        let hint = reader::entry_for_lock(&engine, LOGS, "a", async {
            let entry = DirectoryObjectEntry {
                object_id: object,
                content_gen: 7,
                name_rev: 1,
                logical_size: 1,
                etag: "etag".into(),
                created_at_unix: 1,
                last_modified_unix: 1,
                content_type: String::new(),
                user_metadata: BTreeMap::new(),
                storage_class: "EXPRESS_ONEZONE".into(),
                encryption_algorithm: DirectorySseAlgorithm::Aes256,
                kms_key_id: None,
                bucket_key_enabled: false,
                checksum: None,
                internal_crcs: None,
                part_count: 1,
                is_inline: false,
                segments: vec![PhysicalSegmentRef {
                    segment_id: 0,
                    attempt_id: Uuid::from_u128(5),
                    pool_uuid: POOL,
                    set_idx: 0,
                    physical_key: "part".into(),
                    layout_gen: 2,
                    offset_in_object: 0,
                    plain_len: 1,
                    sha256_hex: String::new(),
                    encryption: None,
                    inline_bytes: None,
                }],
            };
            engine
                .state
                .write()
                .buckets
                .get_mut(LOGS)
                .expect("logs")
                .objects
                .insert("a".into(), entry);
            Ok(())
        })
        .await
        .expect("cold lookup must use the refreshed entry");
        assert_eq!(hint, (INSTANCE, object, 7, std::collections::BTreeSet::from([POOL])));
        let hot = reader::entry_for_lock(&engine, LOGS, "a", std::future::ready(Err(unavailable))).await;
        assert_eq!(hot, Ok(hint), "a lock hint needs no extra pre-lock read");
        assert!(matches!(empty_bucket_instance(&engine, LOGS), Err(ExpressError::BucketNotEmpty(_))));
    }

    #[test]
    fn bucket_delete_preflight_rejects_an_upload_without_objects() {
        let engine = logs_engine();
        assert_eq!(empty_bucket_instance(&engine, LOGS), Ok(INSTANCE));
        let record = MultipartUploadRecord {
            upload_id: "upload".into(),
            bucket_instance_id: INSTANCE,
            key: "a".into(),
            object_id: Uuid::from_u128(4),
            initiated_at_unix: 2,
            content_type: String::new(),
            user_metadata: BTreeMap::new(),
            encryption_algorithm: DirectorySseAlgorithm::Aes256,
            kms_key_id: None,
            bucket_key_enabled: false,
            checksum_algorithm: None,
            checksum_type: None,
            parts: BTreeMap::new(),
        };
        engine
            .commit(ZonalCommand::CreateMultipartUpload { record })
            .expect("start upload");
        let preflight = empty_bucket_instance(&engine, LOGS).expect_err("active upload");
        assert!(matches!(preflight, ExpressError::BucketNotEmpty(_)));
        let command = ZonalCommand::DeleteDirectoryBucket {
            bucket_name: LOGS.into(),
            bucket_instance_id: INSTANCE,
        };
        let locked = engine
            .state
            .write()
            .apply(3, command)
            .expect_err("locked delete must also reject the active upload");
        assert_eq!(locked, preflight);
    }

    #[test]
    fn session_target_binds_alias_and_scope_to_the_same_bucket_instance() {
        let engine = logs_engine();
        let alias = "logs--use1-az4--xa-s3";
        let record = AccessPointRecord {
            name: alias.into(),
            alias: alias.into(),
            arn: String::new(),
            account_id: "account".into(),
            region: "us-east-1".into(),
            bucket_name: LOGS.into(),
            bucket_instance_id: INSTANCE,
            zone_id: "use1-az4".into(),
            created_at_unix: 2,
            policy_json: None,
            scope: None,
            scope_version: 9,
            tags: BTreeMap::new(),
        };
        engine
            .commit(ZonalCommand::CreateAccessPoint { record })
            .expect("create access point");
        assert!(
            matches!(routed_access_point(&engine.state.read(), alias), Ok(Some((ap, _))) if ap.bucket_instance_id == INSTANCE)
        );
        assert!(matches!(routed_access_point(&engine.state.read(), "missing"), Ok(None)));
        let target = access_point_target(&engine, alias).expect("resolve").expect("active");
        let location = target.ap_bucket_location.expect("location from the same state");
        let expected = bucket_settings(&engine, LOGS).expect("backing bucket");
        assert_eq!((location.arn, location.zone_id), (expected.arn, expected.zone_id));
        assert_eq!(target.ap_record.expect("alias").bucket_instance_id, expected.bucket_instance_id);
        assert!(matches!(access_point_target(&engine, "missing"), Ok(None)));
        let (bucket, ap, version) = session_target(&engine, alias).expect("access point");
        assert_eq!((bucket.bucket_instance_id, ap.as_deref(), version), (INSTANCE, Some(alias), 9));
        let (bucket, ap, version) = session_target(&engine, LOGS).expect("directory bucket");
        assert_eq!((bucket.bucket_instance_id, ap, version), (INSTANCE, None, 0));
        engine
            .state
            .write()
            .access_point_aliases
            .insert("orphan".into(), ("account".into(), "unknown".into()));
        assert!(matches!(
            routed_access_point(&engine.state.read(), "orphan"),
            Err(ExpressError::ServiceUnavailable(_))
        ));
        engine.state.write().buckets.get_mut(LOGS).expect("logs").bucket_instance_id = Uuid::from_u128(5);
        assert!(matches!(session_target(&engine, alias), Err(ExpressError::NoSuchBucket(_))));
        assert!(matches!(access_point_target(&engine, alias), Err(ExpressError::NoSuchBucket(_))));
        assert!(matches!(access_point_target(&engine, "orphan"), Err(ExpressError::ServiceUnavailable(_))));
        assert!(matches!(
            routed_access_point(&engine.state.read(), alias),
            Err(ExpressError::NoSuchBucket(_))
        ));
    }

    #[test]
    fn metadata_publication_matches_the_exact_revision_or_a_new_key() {
        let new = publication_condition(None);
        assert_eq!(new.if_none_match.as_deref(), Some("*"));
        assert!(new.if_match.is_none());
        let existing = publication_condition(Some("stored".into()));
        assert_eq!(existing.if_match.as_deref(), Some("stored"));
        assert!(existing.if_none_match.is_none());
    }

    #[test]
    #[serial_test::serial]
    fn express_initial_revocation_lookup_excludes_publication_until_cancel_then_observes_first_write() {
        crate::app::gating_test_env::run_large_stack_test("express-first-revocation", || async {
            let (_temp, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let peer = ExpressEngine::in_memory(store.id, "region".into(), "account".into(), b"test");
            let writer = ExpressEngine::in_memory(store.id, "region".into(), "account".into(), b"test");
            let checkpoint = store
                .new_ns_lock(RUSTFS_META_BUCKET, EXPRESS_STATE_META_KEY)
                .await
                .expect("checkpoint lock");
            let blocked = checkpoint
                .get_write_lock(Duration::from_secs(5))
                .await
                .expect("stall checkpoint");
            let revocation = store
                .new_ns_lock(RUSTFS_META_BUCKET, EXPRESS_REVOCATION_META_KEY)
                .await
                .expect("watermark lock");
            let before = peer.sessions.export_revocation_watermark().freshness_lease_until_unix;

            // A serial fallback may not advance the lease on a retired topology.
            assert!(matches!(
                sync_watermark_at(&store, &peer, store.topology_generation().wrapping_add(1)).await,
                Err(ExpressError::ServiceUnavailable(message)) if message.contains("topology changed")
            ));
            assert_eq!(peer.sessions.export_revocation_watermark().freshness_lease_until_unix, before);

            let absent = store
                .read_express_revocation_locked()
                .await
                .expect("quorum lookup")
                .expect("locking enabled");
            assert!(absent.reader.is_none());
            assert!(absent.has_live_read_lock());
            assert!(revocation.get_write_lock(Duration::from_millis(100)).await.is_err());
            drop(absent);

            // The speculative GET must run while the checkpoint is stalled.
            // Its negative answer is neither a lease nor permission to publish.
            let mut pending = Box::pin(sync_from_ecstore(&store, &peer));
            tokio::select! {
                biased;
                result = &mut pending => panic!("checkpoint should be blocked: {result:?}"),
                result = tokio::time::timeout(Duration::from_secs(5), async {
                    while let Ok(guard) = revocation.get_write_lock(Duration::from_millis(100)).await {
                        drop(guard);
                        tokio::task::yield_now().await;
                    }
                }) => result.expect("missing watermark must retain the fixed read lock"),
            }
            assert_eq!(peer.sessions.export_revocation_watermark().freshness_lease_until_unix, before);
            writer.sessions.revoke_principal("one");
            let mut first = Box::pin(publish_revocation_watermark(&store, &writer));
            assert!(tokio::time::timeout(Duration::from_millis(100), &mut first).await.is_err());
            drop(pending);
            drop(blocked);
            tokio::time::timeout(Duration::from_secs(10), first)
                .await
                .expect("cancelled lookup must release its read lock")
                .expect("first publication");
            assert_eq!(peer.sessions.current_revocation_epoch(), 0);
            sync_from_ecstore(&store, &peer).await.expect("first remote revocation");
            let observed = peer.sessions.export_revocation_watermark();
            assert_eq!(observed.global_epoch, 1);
            assert_eq!(observed.principal_min_epoch.get("one"), Some(&1));
            let mut latest = store.read_express_revocation_locked().await.unwrap().expect("locked read");
            let body = latest.reader.take().expect("published revocation");
            read_meta_body(body, EXPRESS_REVOCATION_META_KEY)
                .await
                .expect("consume the stream");
            assert!(latest.has_live_read_lock());
            assert!(revocation.get_write_lock(Duration::from_millis(100)).await.is_err());
            drop(latest);
            writer.sessions.revoke_principal("two");
            publish_revocation_watermark(&store, &writer)
                .await
                .expect("second publication");
            sync_from_ecstore(&store, &peer).await.expect("refresh a nonzero epoch");
            assert_eq!(peer.sessions.export_revocation_watermark().principal_min_epoch.get("two"), Some(&2));
        });
    }

    #[test]
    #[serial_test::serial]
    fn express_bad_first_watermark_cannot_confirm_a_checkpoint_or_refresh_its_lease() {
        crate::app::gating_test_env::run_large_stack_test("express-invalid-first-revocation", || async {
            let (_temp, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let peer = ExpressEngine::in_memory(store.id, "region".into(), "account".into(), b"test");
            let state = ZonalStateMachine {
                applied_index: 1,
                ..Default::default()
            };
            let before = peer.sessions.export_revocation_watermark().freshness_lease_until_unix;
            for (pool, key, data) in [
                (0usize, EXPRESS_STATE_META_KEY, serde_json::to_vec(&state).expect("checkpoint")),
                (1, EXPRESS_REVOCATION_META_KEY, b"invalid".to_vec()),
            ] {
                store.pools[pool]
                    .put_object(RUSTFS_META_BUCKET, key, &mut PutObjReader::from_vec(data), &ObjectOptions::default())
                    .await
                    .expect("seed metadata");
            }
            assert!(matches!(sync_from_ecstore(&store, &peer).await,
                Err(ExpressError::ServiceUnavailable(message)) if message.contains("Invalid Express revocation state")
            ));
            assert_eq!(peer.state.read().applied_index, 0);
            assert_eq!(peer.sessions.export_revocation_watermark().freshness_lease_until_unix, before);
        });
    }

    #[test]
    #[serial_test::serial]
    fn express_ordinary_iam_does_not_pin_unused_pools_and_rechecks_the_first_checkpoint() {
        crate::app::gating_test_env::run_large_stack_test("express-iam-clean-pools", || async {
            let (_temp, paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let engine = ExpressEngine::in_memory(store.id, "region".into(), "account".into(), b"test");
            assert_eq!(store.pools.len(), 2);
            for change in [IamRevocation::Principals(&["one", "two"]), IamRevocation::Policy] {
                apply_iam_revocation(Some(&store), &engine, change)
                    .await
                    .expect("ordinary IAM update");
            }
            assert_eq!(engine.sessions.current_revocation_epoch(), 0);
            for disk in paths.iter().flatten() {
                let prefix = disk.join(RUSTFS_META_BUCKET).join("s3express");
                if prefix.try_exists().expect("inspect metadata prefix") {
                    assert!(std::fs::read_dir(prefix).expect("read metadata prefix").next().is_none());
                }
            }

            // Simulate a checkpoint published on another pool by a peer.
            // The local engine still knows no buckets and has no zone mapping.
            let state = ZonalStateMachine {
                applied_index: 1,
                ..Default::default()
            };
            store.pools[1]
                .put_object(
                    RUSTFS_META_BUCKET,
                    EXPRESS_STATE_META_KEY,
                    &mut PutObjReader::from_vec(serde_json::to_vec(&state).expect("checkpoint")),
                    &ObjectOptions::default(),
                )
                .await
                .expect("checkpoint on pool one");
            apply_iam_revocation(Some(&store), &engine, IamRevocation::Principals(&["one"]))
                .await
                .expect("publish revocation");
            let peer = ExpressEngine::in_memory(store.id, "region".into(), "account".into(), b"test");
            assert!(sync_watermark(&store, &peer).await.expect("peer read").is_some());
            let observed = peer.sessions.export_revocation_watermark();
            assert_eq!(observed.global_epoch, 1);
            assert_eq!(observed.principal_min_epoch.get("one"), Some(&1));
        });
    }

    #[test]
    #[serial_test::serial]
    fn express_iam_preserves_prior_watermarks_and_local_history_without_a_checkpoint() {
        crate::app::gating_test_env::run_large_stack_test("express-iam-prior-watermark", || async {
            let (_temp, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let engine = ExpressEngine::in_memory(store.id, "region".into(), "account".into(), b"test");
            engine.state.write().applied_index = 1;
            assert!(!unused_directory_store(&store, &engine).await);
            engine.state.write().applied_index = 0;
            engine.sessions.revoke_principal("prior");
            assert!(!unused_directory_store(&store, &engine).await);
            publish_revocation_watermark(&store, &engine)
                .await
                .expect("explicit publication");

            let peer = ExpressEngine::in_memory(store.id, "region".into(), "account".into(), b"test");
            apply_iam_revocation(Some(&store), &peer, IamRevocation::Policy)
                .await
                .expect("merge and publish");
            assert!(
                sync_watermark(&store, &engine)
                    .await
                    .expect("read merged watermark")
                    .is_some()
            );
            let observed = engine.sessions.export_revocation_watermark();
            assert_eq!(observed.principal_min_epoch.get("prior"), Some(&1));
            assert_eq!(observed.global_epoch, 2);
            assert_eq!(observed.iam_min_epoch, 2);
        });
    }

    #[test]
    fn express_watermark_missing_is_valid_only_before_the_first_publication() {
        let engine = ExpressEngine::in_memory(Uuid::new_v4(), "region".into(), "account".into(), b"test");
        apply_watermark_read(&engine, Ok(None), 5).expect("initially absent");
        let watermark = RevocationWatermark {
            global_epoch: 7,
            iam_min_epoch: 5,
            ..Default::default()
        };
        let bytes = serde_json::to_vec(&watermark).expect("serialize");
        assert_eq!(
            apply_watermark_read(&engine, Ok(Some((bytes, "rev7".into()))), 10)
                .expect("published watermark")
                .as_deref(),
            Some("rev7")
        );
        let lease = engine.sessions.export_revocation_watermark().freshness_lease_until_unix;
        let invalid = RevocationWatermark {
            iam_min_epoch: 8,
            ..watermark
        };
        for read in [
            Ok(None),
            Ok(Some(Vec::new())),
            Ok(Some(b"{".to_vec())),
            Ok(Some(b"{}".to_vec())),
            Ok(Some(serde_json::to_vec(&invalid).expect("inconsistent epochs"))),
            Err(ExpressError::InternalError("interrupted stream".into())),
            Err(ExpressError::ServiceUnavailable("quorum unavailable".into())),
        ] {
            assert!(matches!(
                apply_watermark_read(&engine, read.map(|maybe| maybe.map(|bytes| (bytes, "bad".into()))), 20),
                Err(ExpressError::ServiceUnavailable(_))
            ));
            let local = engine.sessions.export_revocation_watermark();
            assert_eq!(local.global_epoch, 7);
            assert_eq!(local.iam_min_epoch, 5);
            assert_eq!(local.freshness_lease_until_unix, lease);
        }
    }

    #[tokio::test]
    async fn express_watermark_unconfirmed_admin_change_returns_unavailable_and_preserves_local_change() {
        let engine = ExpressEngine::in_memory(Uuid::new_v4(), "region".into(), "account".into(), b"test");
        for change in [IamRevocation::Principals(&["one", "two"]), IamRevocation::Policy] {
            let err = apply_iam_revocation(None, &engine, change)
                .await
                .expect_err("no authoritative writer");
            assert_eq!(err.code(), &S3ErrorCode::ServiceUnavailable);
            assert!(err.message().is_some_and(|message| message.contains("IAM change applied")));
        }
        let local = engine.sessions.export_revocation_watermark();
        assert_eq!(local.principal_min_epoch.get("one"), Some(&1));
        assert_eq!(local.principal_min_epoch.get("two"), Some(&1));
        assert_eq!(local.iam_min_epoch, 2);
        assert_eq!(local.freshness_lease_until_unix, None);
    }

    #[test]
    fn legacy_name_requires_definitive_bucket_absence() {
        assert!(legacy_bucket_present(Ok(())).expect("known bucket"));
        for error in [StorageError::VolumeNotFound, StorageError::BucketNotFound("missing".into())] {
            assert!(!legacy_bucket_present::<()>(Err(error)).expect("known absence"));
        }
        for error in [
            StorageError::DiskNotFound,
            StorageError::ErasureReadQuorum,
            StorageError::FileNotFound,
        ] {
            assert!(matches!(
                legacy_bucket_present::<()>(Err(error)),
                Err(ExpressError::ServiceUnavailable(_))
            ));
        }
    }

    #[test]
    fn gc_acknowledges_only_success_or_definitive_object_absence() {
        assert!(segment_is_gone(Ok(())));
        assert!(segment_is_gone::<()>(Err(StorageError::FileNotFound)));
        assert!(segment_is_gone::<()>(Err(StorageError::ObjectNotFound("bucket".into(), "key".into()))));
        for error in [
            StorageError::DiskNotFound,
            StorageError::ErasureReadQuorum,
            StorageError::VolumeNotFound,
        ] {
            assert!(!segment_is_gone::<()>(Err(error)));
        }
    }

    #[test]
    fn legacy_snapshots_keep_the_original_pool_uuid_until_the_first_layout_checkpoint() {
        let cluster = Uuid::from_u128(1);
        let mut state = ZonalStateMachine::default();
        state.gc_queue.push(rustfs_s3express::state::GcCandidate {
            tx_id: Uuid::new_v4(),
            bucket_instance_id: Uuid::new_v4(),
            object_id: Uuid::new_v4(),
            content_gen: 1,
            segments: Vec::new(),
            eligible_after_unix: 1,
        });
        let mut old = serde_json::to_value(state).expect("legacy checkpoint");
        old.as_object_mut().expect("snapshot object").remove("pool_identities");
        let restored: ZonalStateMachine = serde_json::from_value(old).expect("pre-identity snapshot");
        let id = deterministic_pool_uuid(cluster, 0, "members", &restored);
        assert_eq!(id.to_string(), "c454764f-cef4-af24-eda9-e7be515dada8");
    }

    #[test]
    fn a_segment_uuid_must_resolve_within_the_buckets_current_zone_and_bindings() {
        let cluster_id = Uuid::new_v4();
        let state = ZonalStateMachine::default();
        let id = deterministic_pool_uuid(cluster_id, 0, "members", &state);
        assert_eq!(id, deterministic_pool_uuid(cluster_id, 4, "members", &state));
        assert_ne!(id, deterministic_pool_uuid(cluster_id, 0, "different", &state));
        let pool = PoolIdentityRecord {
            cluster_id,
            pool_uuid: id,
            pool_index: 4,
            zone_id: Some("use1-az4".into()),
            member_digest: "members".into(),
            topology_epoch: 2,
            format_version: 1,
            decommissioned: false,
            available_bytes: None,
        };
        let live = ZoneTopologyRegistry::from_live_pools(cluster_id, [pool], &BTreeMap::new()).expect("current layout");
        assert_eq!(bound_pool_index(&live, "use1-az4", &[id], id).expect("current index"), 4);
        assert!(bound_pool_index(&live, "use1-az3", &[id], id).is_err());
        assert!(bound_pool_index(&live, "use1-az4", &[], id).is_err());
        let missing = Uuid::new_v4();
        assert!(bound_pool_index(&live, "use1-az4", &[missing], missing).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn memory_admission_budget_rejects_oversized_and_saturated_requests_with_503_slowdown() {
        let budget = ExpressMemoryBudget::from_budget_bytes(64 * 1024 * 1024);
        let oversized = budget.acquire(65 * 1024 * 1024).await;
        assert!(matches!(
            oversized,
            Err(ExpressError::Custom { status: 503, ref code, .. }) if code == "SlowDown"
        ));

        let lease_a = budget.acquire(48 * 1024 * 1024).await.expect("first 48 MiB lease");
        let saturated = budget.acquire(24 * 1024 * 1024).await;
        assert!(matches!(
            saturated,
            Err(ExpressError::Custom { status: 503, ref code, .. }) if code == "SlowDown"
        ));

        drop(lease_a);
        let _lease_b = budget
            .acquire(24 * 1024 * 1024)
            .await
            .expect("released memory pages are immediately re-admitted");
    }

    #[test]
    fn copy_source_error_mapping_preserves_quorum_503_and_version_404() {
        assert!(matches!(
            map_copy_source_storage_error("src", "k", StorageError::ObjectNotFound("src".into(), "k".into())),
            ExpressError::NoSuchKey(_)
        ));
        assert!(matches!(
            map_copy_source_storage_error("src", "k", StorageError::BucketNotFound("src".into())),
            ExpressError::NoSuchBucket(_)
        ));
        assert!(matches!(
            map_copy_source_storage_error("src", "k", StorageError::VersionNotFound("src".into(), "k".into(), "v1".into())),
            ExpressError::Custom { status: 404, ref code, .. } if code == "NoSuchVersion"
        ));
        assert!(matches!(
            map_copy_source_storage_error("src", "k", StorageError::InvalidRangeSpec("bad".into())),
            ExpressError::Custom { status: 416, ref code, .. } if code == "InvalidRange"
        ));
        for outage in [StorageError::ErasureReadQuorum, StorageError::DiskNotFound] {
            assert!(matches!(
                map_copy_source_storage_error("src", "k", outage),
                ExpressError::ServiceUnavailable(_)
            ));
        }
    }

    #[test]
    fn durable_policy_and_scope_floors_in_state_revoke_sessions_even_without_watermark_update() {
        let cluster_id = Uuid::new_v4();
        let engine = ExpressEngine::in_memory(cluster_id, "us-east-1".into(), "123456789012".into(), b"test-seed-material");
        let bucket_name = "policy-floor--use1-az4--x-s3";
        let bucket_id = Uuid::new_v4();
        let pool_id = Uuid::new_v4();
        engine
            .commit(ZonalCommand::CreateDirectoryBucket {
                bucket_name: bucket_name.into(),
                bucket_instance_id: bucket_id,
                account_id: "123456789012".into(),
                region: "us-east-1".into(),
                zone_id: "use1-az4".into(),
                primary_pool_uuid: pool_id,
                allowed_pool_uuids: vec![pool_id],
                topology_epoch: 1,
                tags: BTreeMap::new(),
                now_unix: 1000,
            })
            .expect("create bucket");
        let ap_name = "ap-floor--use1-az4--xa-s3";
        engine
            .commit(ZonalCommand::CreateAccessPoint {
                record: AccessPointRecord {
                    name: ap_name.into(),
                    alias: ap_name.into(),
                    arn: format!("arn:aws:s3express:us-east-1:123456789012:accesspoint/{ap_name}"),
                    account_id: "123456789012".into(),
                    region: "us-east-1".into(),
                    bucket_name: bucket_name.into(),
                    bucket_instance_id: bucket_id,
                    zone_id: "use1-az4".into(),
                    created_at_unix: 1000,
                    policy_json: None,
                    scope: None,
                    scope_version: 1,
                    tags: BTreeMap::new(),
                },
            })
            .expect("create AP");
        engine
            .sessions
            .confirm_revocation_watermark(None, 1000)
            .expect("fresh watermark");
        let bucket_sess = engine
            .issue_session(IssueSessionRequest {
                parent_principal: "alice".into(),
                parent_user: None,
                parent_is_root: false,
                parent_groups: None,
                parent_claims: None,
                parent_expiration_unix: None,
                account_id: "123456789012".into(),
                region: "us-east-1".into(),
                bucket_name: bucket_name.into(),
                bucket_instance_id: bucket_id,
                zone_id: "use1-az4".into(),
                access_point_alias: None,
                scope_version: 0,
                mode: SessionMode::ReadWrite,
                encryption: SessionEncryptionSpec::default(),
                policy_epoch: 1,
                now_unix: 1000,
                ttl_secs: None,
            })
            .expect("issue bucket session");
        let ap_sess = engine
            .issue_session(IssueSessionRequest {
                parent_principal: "alice".into(),
                parent_user: None,
                parent_is_root: false,
                parent_groups: None,
                parent_claims: None,
                parent_expiration_unix: None,
                account_id: "123456789012".into(),
                region: "us-east-1".into(),
                bucket_name: bucket_name.into(),
                bucket_instance_id: bucket_id,
                zone_id: "use1-az4".into(),
                access_point_alias: Some(ap_name.into()),
                scope_version: 1,
                mode: SessionMode::ReadWrite,
                encryption: SessionEncryptionSpec::default(),
                policy_epoch: 1,
                now_unix: 1000,
                ttl_secs: None,
            })
            .expect("issue AP session");

        // Mutate bucket policy and AP scope ONLY in state.json WITHOUT updating SessionManager watermark!
        engine
            .commit(ZonalCommand::PutBucketPolicy {
                bucket_name: bucket_name.into(),
                policy_json: r#"{"Version":"2012-10-17","Statement":[]}"#.into(),
            })
            .expect("commit bucket policy");
        assert!(
            engine
                .verify_session(&bucket_sess.session_token, None, bucket_name, Some(1001))
                .is_err()
        );

        engine
            .commit(ZonalCommand::PutAccessPointScope {
                account_id: "123456789012".into(),
                name: ap_name.into(),
                scope: AccessPointScope {
                    permissions: vec!["GetObject".into()],
                    prefixes: vec!["ro/".into()],
                },
            })
            .expect("commit AP scope");
        assert!(
            engine
                .verify_session(&ap_sess.session_token, None, ap_name, Some(1001))
                .is_err()
        );
    }

    #[test]
    fn master_key_seed_and_root_fallback_preserve_tokens_cursors_and_legacy_v1_segments() {
        let cluster_id = Uuid::new_v4();
        let old_root_seed = b"old-root-credential-seed-32bytes!";
        let master_seed = b"stable-sse-s3-master-key-seed-32!";
        let bucket_name = "rotate--use1-az4--x-s3";
        let bucket_id = Uuid::new_v4();
        let pool_id = Uuid::new_v4();

        let old_node = ExpressEngine::in_memory(cluster_id, "us-east-1".into(), "123456789012".into(), old_root_seed);
        let new_node = ExpressEngine::in_memory_with_legacy_enc_seed(
            cluster_id,
            "us-east-1".into(),
            "123456789012".into(),
            master_seed,
            old_root_seed,
        );
        new_node.register_fallback_seed(old_root_seed);

        for eng in [&old_node, &new_node] {
            eng.commit(ZonalCommand::CreateDirectoryBucket {
                bucket_name: bucket_name.into(),
                bucket_instance_id: bucket_id,
                account_id: "123456789012".into(),
                region: "us-east-1".into(),
                zone_id: "use1-az4".into(),
                primary_pool_uuid: pool_id,
                allowed_pool_uuids: vec![pool_id],
                topology_epoch: 1,
                tags: BTreeMap::new(),
                now_unix: 1000,
            })
            .expect("seed bucket");
            eng.sessions.confirm_revocation_watermark(None, 1000).expect("watermark");
        }

        let issued_by_old = old_node
            .issue_session(IssueSessionRequest {
                parent_principal: "alice".into(),
                parent_user: None,
                parent_is_root: false,
                parent_groups: None,
                parent_claims: None,
                parent_expiration_unix: None,
                account_id: "123456789012".into(),
                region: "us-east-1".into(),
                bucket_name: bucket_name.into(),
                bucket_instance_id: bucket_id,
                zone_id: "use1-az4".into(),
                access_point_alias: None,
                scope_version: 0,
                mode: SessionMode::ReadOnly,
                encryption: SessionEncryptionSpec::default(),
                policy_epoch: 1,
                now_unix: 1000,
                ttl_secs: None,
            })
            .expect("old node session");
        assert!(
            new_node
                .verify_session(&issued_by_old.session_token, None, bucket_name, Some(1001))
                .is_ok(),
            "upgraded node must accept session tokens issued under root_seed fallback"
        );
        let cursor = old_node.encode_directory_buckets_cursor("123456789012", bucket_name);
        assert_eq!(
            new_node
                .decode_directory_buckets_cursor("123456789012", &cursor)
                .expect("fallback cursor"),
            bucket_name
        );

        let v1_id = DirectoryEncryptionIdentity {
            bucket_instance_id: bucket_id,
            object_id: Uuid::new_v4(),
            segment_id: 0,
            attempt_id: Uuid::new_v4(),
            format_version: DirectoryEncryptionIdentity::FORMAT_V1,
        };
        let (cipher, meta) = old_node
            .encryption
            .seal_segment(&v1_id, DirectorySseAlgorithm::Aes256, None, false, b"legacy-v1-bytes")
            .expect("seal v1");
        let opened = new_node
            .encryption
            .open_segment_owned(&v1_id, &meta, "alice", 1, 1001, cipher)
            .expect("open v1 on new node");
        assert_eq!(opened, b"legacy-v1-bytes");
    }

    #[test]
    fn sync_hook_throttle_isolates_per_bucket_cooldowns_and_caps_distinct_bucket_floods() {
        let mut throttle = ExpressSyncHookThrottle::new();
        let t0 = std::time::Instant::now();

        // Repeated probes against an attacker-controlled bucket hit its own per-bucket cooldown,
        // yet never suppress an immediate refresh for a different legitimate bucket.
        assert!(throttle.try_admit_sync("evil--use1-az1--x-s3", t0));
        throttle.record_sync("evil--use1-az1--x-s3".into(), t0);
        assert!(!throttle.try_admit_sync("evil--use1-az1--x-s3", t0 + Duration::from_millis(100)));
        assert!(
            throttle.try_admit_sync("legit--use1-az1--x-s3", t0 + Duration::from_millis(100)),
            "forged probe against evil bucket must never suppress sync for legit bucket"
        );
        throttle.record_sync("legit--use1-az1--x-s3".into(), t0 + Duration::from_millis(100));

        // After per-bucket cooldown expires, the same bucket can refresh again.
        assert!(throttle.try_admit_sync("evil--use1-az1--x-s3", t0 + EXPRESS_SYNC_COOLDOWN));

        // A high-rate flood of distinct nonexistent bucket names is capped by the global token bucket
        // and keeps tracked per-bucket state bounded.
        let mut admitted = 0usize;
        for i in 0..100 {
            let name = format!("flood-{i}--use1-az1--x-s3");
            if throttle.try_admit_sync(&name, t0 + Duration::from_secs(2)) {
                admitted += 1;
                throttle.record_sync(name, t0 + Duration::from_secs(2));
            }
        }
        assert!(admitted <= EXPRESS_SYNC_GLOBAL_BURST as usize);
        assert!(throttle.per_bucket_last_sync.len() <= EXPRESS_SYNC_MAX_TRACKED_BUCKETS);
    }
}
