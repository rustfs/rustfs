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

//! On-demand migration backfill job (ODM-12, rustfs/backlog#2159).
//!
//! Read-through only migrates objects somebody asked for; the backfill job
//! walks the source bucket with `ListObjectsV2` and queues every remaining
//! key through the write-back pipeline (`pull.rs`) with
//! [`PullReason::Backfill`]. One job per bucket, one runner per job:
//!
//! - The checkpoint `buckets/<bucket>/on-demand-migration-backfill.json`
//!   under the metadata bucket is the durable job record: cursor, counters,
//!   owner and lease. It is saved every [`BACKFILL_SAVE_EVERY_KEYS`] keys or
//!   [`BACKFILL_SAVE_INTERVAL`], and at every page end, with an `If-Match`
//!   compare-and-set so a concurrent cancel or takeover is never overwritten.
//! - The `continuation_token` only advances once every pull queued from the
//!   page before it has succeeded. After a failure it stays at that page,
//!   so crash recovery cannot skip failed pulls (existing keys are skipped).
//! - The owner holds a lease of [`BACKFILL_LEASE`] renewed by every save. The
//!   recovery loop ([`run_backfill_recovery_loop`]) scans the buckets this
//!   node has an ODM state for every [`BACKFILL_RECOVERY_INTERVAL`] and takes
//!   over a running job whose lease expired (or whose owner is this very node,
//!   which after a restart cannot still be running it). Start and takeover
//!   are serialized cluster-wide by the namespace lock `odm-backfill/<bucket>`.
//! - A config change or removal fires the bucket state's cancellation token;
//!   the job records `cancelled` and keeps the checkpoint for inspection. A
//!   takeover compares `config_updated_at` for the same reason.
//! - Backfill pulls take permits after online misses: [`PriorityPullPermits`]
//!   never hands a permit to a backfill waiter while an online request waits,
//!   and the job keeps at most `2 * max_concurrent_pulls` pulls outstanding.
//!
//! Failed keys are recorded as hashes only; object keys appear in logs at
//! `trace` and nowhere else.

use super::breaker::BreakerProbe;
use super::pull::{EnqueueOutcome, PullReason, QueuedPullOutcome};
use super::source_client::{SourceError, SourcePage};
use super::sys::{BucketOdmState, OnDemandMigrationSys};
use crate::host::{BackfillLeaseGuard, BackfillStorage, FencedCheckpointAccess, OdmStorageError, RawCheckpointBytes};
use async_trait::async_trait;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use time::OffsetDateTime;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, oneshot, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, trace, warn};
use uuid::Uuid;

const EVENT_ODM_BACKFILL_STATE: &str = "odm_backfill_state";
const EVENT_ODM_BACKFILL_LEASE_TAKEOVER: &str = "odm_backfill_lease_takeover";
const EVENT_ODM_BACKFILL_CHECKPOINT: &str = "odm_backfill_checkpoint";
const EVENT_ODM_BACKFILL_RECOVERY: &str = "odm_backfill_recovery";
const EVENT_ODM_BACKFILL_KEY: &str = "odm_backfill_key";
const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_ON_DEMAND_MIGRATION: &str = "on_demand_migration";

/// Checkpoint file name under `buckets/<bucket>/` in the metadata bucket.
pub const BACKFILL_CHECKPOINT_FILE: &str = "on-demand-migration-backfill.json";
/// Checkpoint document version this build reads and writes.
pub const BACKFILL_CHECKPOINT_FORMAT_VERSION: u32 = 1;
/// Namespace lock prefix serializing start and takeover per bucket.
pub const BACKFILL_LEASE_LOCK_PREFIX: &str = "odm-backfill/";
/// Owner lease length; every checkpoint save renews it.
pub const BACKFILL_LEASE: Duration = Duration::from_secs(60);
/// Longest gap between two checkpoint saves of a running job.
pub const BACKFILL_SAVE_INTERVAL: Duration = Duration::from_secs(10);
/// Keys processed between two checkpoint saves.
pub const BACKFILL_SAVE_EVERY_KEYS: u64 = 1000;
/// Interval of the recovery scan.
pub const BACKFILL_RECOVERY_INTERVAL: Duration = Duration::from_secs(60);
/// Retry interval of the recovery scan while a takeover had to be deferred
/// (the bucket state was not built yet, or the lock was busy).
pub const BACKFILL_RECOVERY_RETRY_INTERVAL: Duration = Duration::from_secs(5);
/// `max-keys` of every source listing.
pub const BACKFILL_LIST_PAGE_SIZE: i32 = 1000;
/// Ring capacity of `failed_keys`.
pub const BACKFILL_FAILED_KEYS_CAPACITY: usize = 1000;
/// Retries after the first attempt of a retryable listing failure.
const LIST_MAX_RETRIES: usize = 3;
const LIST_RETRY_BASE_DELAYS: [Duration; LIST_MAX_RETRIES] =
    [Duration::from_secs(1), Duration::from_secs(4), Duration::from_secs(16)];
/// Pause between polls while the pull queue is full and nothing is
/// outstanding, or while the breaker rejects source traffic.
const BACKFILL_IDLE_POLL: Duration = Duration::from_millis(200);
/// Lock wait of a takeover attempt; a busy lock defers to the next scan.
const TAKEOVER_LOCK_TIMEOUT: Duration = Duration::from_secs(5);
/// How long an admin cancel waits for the local job to write its final state.
const CANCEL_SETTLE_TIMEOUT: Duration = Duration::from_secs(5);

/// Lifecycle of a backfill job as persisted in the checkpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackfillState {
    Pending,
    Running,
    Paused,
    Cancelled,
    Completed,
    CompletedWithFailures,
    Failed,
}

impl BackfillState {
    pub fn as_str(self) -> &'static str {
        match self {
            BackfillState::Pending => "pending",
            BackfillState::Running => "running",
            BackfillState::Paused => "paused",
            BackfillState::Cancelled => "cancelled",
            BackfillState::Completed => "completed",
            BackfillState::CompletedWithFailures => "completed_with_failures",
            BackfillState::Failed => "failed",
        }
    }

    /// Whether a runner owns (or should own) the job.
    pub fn is_active(self) -> bool {
        matches!(self, BackfillState::Pending | BackfillState::Running)
    }

    /// Whether an admin cancel should transition the checkpoint to `Cancelled`.
    pub fn is_cancellable(self) -> bool {
        matches!(self, BackfillState::Pending | BackfillState::Running | BackfillState::Paused)
    }
}

impl fmt::Display for BackfillState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What to do with a listed key that already exists locally.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SkipExisting {
    /// A current local version means the key is done.
    #[default]
    Always,
    /// Re-pull when the recorded source ETag or the size differs.
    EtagOrSize,
}

impl SkipExisting {
    pub fn as_str(self) -> &'static str {
        match self {
            SkipExisting::Always => "always",
            SkipExisting::EtagOrSize => "etag_or_size",
        }
    }

    pub fn parse(label: &str) -> Option<Self> {
        match label {
            "always" => Some(SkipExisting::Always),
            "etag_or_size" => Some(SkipExisting::EtagOrSize),
            _ => None,
        }
    }
}

/// Last failure recorded by the job. `key_hash` is the xxh3 of the key,
/// never the key itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackfillLastError {
    pub class: String,
    #[serde(default)]
    pub key_hash: Option<String>,
    #[serde(with = "time::serde::rfc3339")]
    pub at: OffsetDateTime,
}

/// Node running the job and the lease it holds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackfillOwner {
    pub node: String,
    #[serde(with = "time::serde::rfc3339")]
    pub lease_until: OffsetDateTime,
}

/// Durable job record (see the module docs). Unknown fields are kept and
/// written back so a newer build's fields survive an older node's save.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackfillCheckpoint {
    pub format_version: u32,
    pub job_id: Uuid,
    pub state: BackfillState,
    /// `updated_at` of the ODM config the job was started for; a different
    /// value at takeover cancels the job.
    #[serde(with = "time::serde::rfc3339")]
    pub config_updated_at: OffsetDateTime,
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub skip_existing: SkipExisting,
    #[serde(default)]
    pub dry_run: bool,
    #[serde(default)]
    pub continuation_token: Option<String>,
    #[serde(default)]
    pub listed: u64,
    #[serde(default)]
    pub enqueued: u64,
    #[serde(default)]
    pub pulled: u64,
    #[serde(default)]
    pub skipped_existing: u64,
    #[serde(default)]
    pub failed: u64,
    #[serde(default)]
    pub bytes: u64,
    #[serde(default)]
    pub last_key: Option<String>,
    #[serde(default)]
    pub last_error: Option<BackfillLastError>,
    /// Ring of at most [`BACKFILL_FAILED_KEYS_CAPACITY`] key hashes.
    #[serde(default)]
    pub failed_keys: Vec<String>,
    #[serde(with = "time::serde::rfc3339")]
    pub started_at: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    pub updated_at: OffsetDateTime,
    #[serde(default)]
    pub owner: Option<BackfillOwner>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}

impl BackfillCheckpoint {
    /// Decode a persisted checkpoint; a foreign `format_version` is a typed
    /// error rather than a best-effort read.
    pub fn from_json(bytes: &[u8]) -> Result<Self, BackfillError> {
        #[derive(Deserialize)]
        struct Header {
            format_version: u32,
        }
        let header: Header = serde_json::from_slice(bytes).map_err(|err| BackfillError::Malformed(err.to_string()))?;
        if header.format_version != BACKFILL_CHECKPOINT_FORMAT_VERSION {
            return Err(BackfillError::UnsupportedFormatVersion {
                found: header.format_version,
                supported: BACKFILL_CHECKPOINT_FORMAT_VERSION,
            });
        }
        serde_json::from_slice(bytes).map_err(|err| BackfillError::Malformed(err.to_string()))
    }

    pub fn to_json(&self) -> Result<Vec<u8>, BackfillError> {
        serde_json::to_vec(self).map_err(|err| BackfillError::Malformed(err.to_string()))
    }

    /// Whether the owner's lease still excludes a takeover at `now`.
    pub fn lease_valid_at(&self, now: OffsetDateTime) -> bool {
        self.owner.as_ref().is_some_and(|owner| owner.lease_until > now)
    }

    fn new(request: &BackfillRequest, config_updated_at: OffsetDateTime, node: &str, now: OffsetDateTime) -> Self {
        Self {
            format_version: BACKFILL_CHECKPOINT_FORMAT_VERSION,
            job_id: Uuid::new_v4(),
            state: BackfillState::Running,
            config_updated_at,
            prefix: request.prefix.clone(),
            skip_existing: request.skip_existing,
            dry_run: request.dry_run,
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

    fn record_failure(&mut self, class: &str, key: Option<&str>, now: OffsetDateTime) {
        let key_hash = key.map(key_hash);
        if let Some(hash) = &key_hash {
            if self.failed_keys.len() >= BACKFILL_FAILED_KEYS_CAPACITY {
                self.failed_keys.remove(0);
            }
            self.failed_keys.push(hash.clone());
        }
        self.last_error = Some(BackfillLastError {
            class: class.to_string(),
            key_hash,
            at: now,
        });
    }
}

/// Stable, non-reversible identifier of a key for checkpoints and logs.
pub fn key_hash(key: &str) -> String {
    format!("{:016x}", xxhash_rust::xxh3::xxh3_64(key.as_bytes()))
}

/// Admin `start` parameters.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BackfillRequest {
    pub prefix: Option<String>,
    pub skip_existing: SkipExisting,
    /// List and count only; nothing is queued.
    pub dry_run: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum BackfillError {
    #[error("backfill checkpoint is malformed: {0}")]
    Malformed(String),
    #[error("unsupported backfill checkpoint format version {found} (this build supports {supported})")]
    UnsupportedFormatVersion { found: u32, supported: u32 },
    #[error("a backfill job is already running for bucket {bucket} (job {job_id}, owner {owner})")]
    AlreadyRunning { bucket: String, job_id: Uuid, owner: String },
    #[error("no backfill job recorded for bucket {0}")]
    NotFound(String),
    #[error("bucket {0} has no usable on-demand migration state on this node")]
    Unavailable(String),
    #[error("bucket {0} has no on-demand migration config")]
    NotConfigured(String),
    #[error("backfill lease lock for bucket {0} is busy")]
    LeaseBusy(String),
    #[error("backfill checkpoint for bucket {0} changed concurrently")]
    Conflict(String),
    #[error("backfill runner is not installed")]
    RunnerNotInstalled,
    #[error(transparent)]
    Storage(#[from] OdmStorageError),
}

/// Current local version of a key as the skip policy sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalBackfillObject {
    pub size: u64,
    /// The `odm-source-etag` provenance value when present, else the local ETag.
    pub source_etag: Option<String>,
}

/// Shared report of a new or coalesced pull; absent only when not admitted.
pub type PullReport = Option<super::pull::QueuedPullReport>;

/// Breaker admission for one backfill listing call. Dropping the permit
/// without a scored verdict releases the half-open probe slot through
/// [`BreakerProbe`]; contexts without a breaker hand out [`Self::unprobed`].
pub struct BackfillSourcePermit(Option<BreakerProbe>);

impl BackfillSourcePermit {
    /// A permit for contexts that do not gate source traffic on a breaker.
    pub fn unprobed() -> Self {
        Self(None)
    }
}

/// Everything the job needs from its bucket, so the loop can run against a
/// mock in unit tests. Production: [`BucketBackfillContext`].
#[async_trait]
pub trait BackfillContext: Send + Sync {
    /// The bucket incarnation captured by this context.
    fn incarnation_id(&self) -> Uuid;
    /// One source page in the local key namespace, made under `permit`.
    async fn list_page(
        &self,
        permit: BackfillSourcePermit,
        prefix: Option<&str>,
        token: Option<&str>,
        max_keys: i32,
    ) -> Result<SourcePage, SourceError>;
    /// Breaker admission for one listing call; `None` when the breaker
    /// rejects source traffic right now.
    fn acquire_source(&self) -> Option<BackfillSourcePermit>;
    /// Current local version of `key`; `None` when absent or a delete marker.
    async fn local_object(&self, key: &str) -> Result<Option<LocalBackfillObject>, OdmStorageError>;
    /// Queue a backfill pull of `key`.
    fn enqueue(&self, key: &str) -> (EnqueueOutcome, PullReport);
    /// Backfill pulls in flight or queued before the job waits for a report.
    /// Bounding this keeps the queue free for online misses and makes a
    /// cancel take effect within a few pulls.
    fn max_outstanding(&self) -> usize {
        16
    }
    /// Fires when the bucket's ODM state is replaced or removed.
    fn cancel_token(&self) -> CancellationToken;
    /// `updated_at` of the bucket's ODM config; `None` when unconfigured.
    async fn config_updated_at(&self) -> Result<Option<OffsetDateTime>, OdmStorageError>;
}

/// Resolves the buckets a runner may run jobs for.
pub trait BackfillContextFactory: Send + Sync {
    fn context(&self, bucket: &str) -> Option<Arc<dyn BackfillContext>>;
    /// Buckets with a usable ODM state on this node, for the recovery scan.
    fn buckets(&self) -> Vec<String>;
}

/// [`BackfillContext`] over a live [`BucketOdmState`].
pub struct BucketBackfillContext {
    storage: Arc<dyn BackfillStorage>,
    state: Arc<BucketOdmState>,
}

impl BucketBackfillContext {
    pub fn new(storage: Arc<dyn BackfillStorage>, state: Arc<BucketOdmState>) -> Self {
        Self { storage, state }
    }
}

#[async_trait]
impl BackfillContext for BucketBackfillContext {
    fn incarnation_id(&self) -> Uuid {
        self.state.incarnation_id()
    }

    async fn list_page(
        &self,
        permit: BackfillSourcePermit,
        prefix: Option<&str>,
        token: Option<&str>,
        max_keys: i32,
    ) -> Result<SourcePage, SourceError> {
        let probe = permit.0;
        let client = self.state.client().map_err(|err| SourceError::Unsupported(err.to_string()))?;
        let started = Instant::now();
        let result = client.list_objects_v2(prefix, token, max_keys).await;
        // A 404 on a listing is the bucket, not a key: keep it out of the
        // negative cache and leave it unscored, releasing only a held
        // half-open probe slot. Every other result is scored through the
        // permit, which also releases a half-open slot when this future is
        // dropped before the call finishes.
        match &result {
            Err(SourceError::NotFound) => self.state.observe_listing_not_found(probe),
            other => self
                .state
                .observe_source_with_probe(probe, started.elapsed(), "", other.as_ref().err()),
        }
        result
    }

    fn acquire_source(&self) -> Option<BackfillSourcePermit> {
        let probe = self.state.breaker().allow_request();
        if probe.is_granted() {
            Some(BackfillSourcePermit(Some(probe)))
        } else {
            None
        }
    }

    async fn local_object(&self, key: &str) -> Result<Option<LocalBackfillObject>, OdmStorageError> {
        self.storage.local_object(self.state.bucket(), key).await
    }

    fn enqueue(&self, key: &str) -> (EnqueueOutcome, PullReport) {
        self.state.enqueue_pull_with_report(key, PullReason::Backfill)
    }

    fn max_outstanding(&self) -> usize {
        usize::try_from(self.state.config().policy.max_concurrent_pulls)
            .unwrap_or(usize::MAX)
            .saturating_mul(2)
            .max(2)
    }

    fn cancel_token(&self) -> CancellationToken {
        self.state.cancel_token()
    }

    async fn config_updated_at(&self) -> Result<Option<OffsetDateTime>, OdmStorageError> {
        Ok(super::config::decode_stored_config(self.storage.config_bytes(self.state.bucket()).await?)
            .map_err(OdmStorageError::other)?
            .map(|(_, updated_at)| updated_at))
    }
}

/// Factory over the process-wide [`OnDemandMigrationSys`].
pub struct SysBackfillContexts {
    storage: Arc<dyn BackfillStorage>,
    sys: &'static OnDemandMigrationSys,
}

impl SysBackfillContexts {
    pub fn new(storage: Arc<dyn BackfillStorage>, sys: &'static OnDemandMigrationSys) -> Self {
        Self { storage, sys }
    }
}

impl BackfillContextFactory for SysBackfillContexts {
    fn context(&self, bucket: &str) -> Option<Arc<dyn BackfillContext>> {
        let state = self.sys.state(bucket)?;
        state.client().ok()?;
        Some(Arc::new(BucketBackfillContext::new(Arc::clone(&self.storage), state)))
    }

    fn buckets(&self) -> Vec<String> {
        self.sys.bucket_names()
    }
}

/// Two-tier pull permits: online misses queue on the semaphore, backfill
/// waiters only try for a permit while no online request is waiting, and
/// re-check on every release or online arrival/departure.
pub struct PriorityPullPermits {
    semaphore: Arc<Semaphore>,
    online_waiters: AtomicUsize,
    /// Bumped on every permit release and every online waiter change.
    epoch: watch::Sender<u64>,
}

impl fmt::Debug for PriorityPullPermits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PriorityPullPermits")
            .field("available", &self.semaphore.available_permits())
            .field("online_waiters", &self.online_waiters.load(Ordering::Relaxed))
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PullPriority {
    /// A request is waiting on this pull.
    Online,
    /// Nobody waits; yield to online requests.
    Backfill,
}

/// A held pull permit; dropping it wakes backfill waiters.
pub struct PullPermit {
    inner: Option<OwnedSemaphorePermit>,
    permits: Arc<PriorityPullPermits>,
}

impl fmt::Debug for PullPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PullPermit").finish_non_exhaustive()
    }
}

impl Drop for PullPermit {
    fn drop(&mut self) {
        // Release before waking so a woken backfill waiter finds the permit.
        drop(self.inner.take());
        self.permits.bump();
    }
}

struct OnlineWaiterGuard<'a>(&'a PriorityPullPermits);

impl Drop for OnlineWaiterGuard<'_> {
    fn drop(&mut self) {
        self.0.online_waiters.fetch_sub(1, Ordering::AcqRel);
        self.0.bump();
    }
}

impl PriorityPullPermits {
    pub fn new(permits: usize) -> Arc<Self> {
        Arc::new(Self {
            semaphore: Arc::new(Semaphore::new(permits.max(1))),
            online_waiters: AtomicUsize::new(0),
            epoch: watch::channel(0).0,
        })
    }

    pub fn available_permits(&self) -> usize {
        self.semaphore.available_permits()
    }

    pub fn online_waiters(&self) -> usize {
        self.online_waiters.load(Ordering::Acquire)
    }

    fn bump(&self) {
        self.epoch.send_modify(|epoch| *epoch = epoch.wrapping_add(1));
    }

    /// Resolves with a permit; `Err` only when the semaphore is closed.
    pub fn acquire(self: &Arc<Self>, priority: PullPriority) -> BoxFuture<'_, Result<PullPermit, tokio::sync::AcquireError>> {
        Box::pin(async move {
            match priority {
                PullPriority::Online => {
                    self.online_waiters.fetch_add(1, Ordering::AcqRel);
                    self.bump();
                    let _waiting = OnlineWaiterGuard(self);
                    let inner = Arc::clone(&self.semaphore).acquire_owned().await?;
                    Ok(PullPermit {
                        inner: Some(inner),
                        permits: Arc::clone(self),
                    })
                }
                PullPriority::Backfill => {
                    let mut epoch = self.epoch.subscribe();
                    loop {
                        epoch.borrow_and_update();
                        if self.online_waiters.load(Ordering::Acquire) == 0 {
                            match Arc::clone(&self.semaphore).try_acquire_owned() {
                                Ok(inner) => {
                                    return Ok(PullPermit {
                                        inner: Some(inner),
                                        permits: Arc::clone(self),
                                    });
                                }
                                Err(TryAcquireError::Closed) => {
                                    // Surface the same error an online waiter gets.
                                    return Arc::clone(&self.semaphore).acquire_owned().await.map(|inner| PullPermit {
                                        inner: Some(inner),
                                        permits: Arc::clone(self),
                                    });
                                }
                                Err(TryAcquireError::NoPermits) => {}
                            }
                        }
                        if epoch.changed().await.is_err() {
                            return Arc::clone(&self.semaphore).acquire_owned().await.map(|inner| PullPermit {
                                inner: Some(inner),
                                permits: Arc::clone(self),
                            });
                        }
                    }
                }
            }
        })
    }
}

/// A checkpoint together with the ETag the next save must match.
#[derive(Clone, Debug)]
pub struct StoredCheckpoint {
    pub checkpoint: BackfillCheckpoint,
    pub etag: String,
}

fn decode_checkpoint_raw(raw: Option<RawCheckpointBytes>) -> Result<Option<StoredCheckpoint>, BackfillError> {
    let Some((data, etag)) = raw else {
        return Ok(None);
    };
    let etag = etag.ok_or_else(|| BackfillError::Malformed("checkpoint has no entity tag".to_string()))?;
    Ok(Some(StoredCheckpoint {
        checkpoint: BackfillCheckpoint::from_json(&data)?,
        etag,
    }))
}

pub fn read_checkpoint<'a>(
    storage: &'a dyn BackfillStorage,
    bucket: &'a str,
) -> BoxFuture<'a, Result<Option<StoredCheckpoint>, BackfillError>> {
    Box::pin(async move { decode_checkpoint_raw(storage.read_checkpoint_raw(bucket).await?) })
}

/// Test-seam helper exposing the fenced checkpoint write path to crate-external
/// integration tests (such as ECStore commit-barrier and incarnation tests).
#[cfg(any(test, feature = "test-util"))]
pub fn write_checkpoint_for_test<'a>(
    storage: &'a Arc<dyn BackfillStorage>,
    bucket: &'a str,
    incarnation_id: Uuid,
    checkpoint: &'a BackfillCheckpoint,
    expected_etag: Option<&'a str>,
) -> BoxFuture<'a, Result<String, BackfillError>> {
    write_checkpoint(storage, bucket, incarnation_id, checkpoint, expected_etag)
}

/// Compare-and-set save: `expected_etag` `None` requires the file to be
/// absent. Returns the ETag of the saved document.
fn write_checkpoint<'a>(
    storage: &'a Arc<dyn BackfillStorage>,
    bucket: &'a str,
    incarnation_id: Uuid,
    checkpoint: &'a BackfillCheckpoint,
    expected_etag: Option<&'a str>,
) -> BoxFuture<'a, Result<String, BackfillError>> {
    Box::pin(async move {
        let storage = Arc::clone(storage);
        let bucket = bucket.to_string();
        let checkpoint = checkpoint.clone();
        let expected_etag = expected_etag.map(str::to_string);
        // The storage commit owns detached work. Keep its user-bucket fence alive
        // even when a caller aborts its waiter before the erasure tail has drained.
        tokio::spawn(async move {
            let fence = storage
                .acquire_bucket_incarnation_fence(&bucket, incarnation_id, None)
                .await?;
            let result = write_checkpoint_while_fenced(fence.as_ref(), &bucket, &checkpoint, expected_etag.as_deref()).await;
            drop(fence);
            result
        })
        .await
        .map_err(|err| OdmStorageError::other(format!("backfill checkpoint task failed: {err}")))?
    })
}

/// The caller holds the destination bucket's lifecycle fence through the CAS
/// write and its read-back, including the drained erasure write tail.
fn write_checkpoint_while_fenced<'a>(
    fence: &'a dyn FencedCheckpointAccess,
    bucket: &'a str,
    checkpoint: &'a BackfillCheckpoint,
    expected_etag: Option<&'a str>,
) -> BoxFuture<'a, Result<String, BackfillError>> {
    Box::pin(async move {
        let data = checkpoint.to_json()?;
        match fence.write_cas(data, expected_etag).await {
            Ok(()) => {}
            Err(OdmStorageError::PreconditionFailed) => return Err(BackfillError::Conflict(bucket.to_string())),
            Err(err) => return Err(err.into()),
        }
        let stored =
            decode_checkpoint_raw(fence.read_raw().await?)?.ok_or_else(|| BackfillError::Conflict(bucket.to_string()))?;
        if stored.checkpoint.job_id != checkpoint.job_id || stored.checkpoint.updated_at != checkpoint.updated_at {
            return Err(BackfillError::Conflict(bucket.to_string()));
        }
        Ok(stored.etag)
    })
}

/// Runtime handle of a job running in this process.
struct JobHandle {
    job_id: Uuid,
    incarnation_id: Uuid,
    cancel: CancellationToken,
    snapshot: Mutex<BackfillCheckpoint>,
    done: watch::Sender<bool>,
}

impl JobHandle {
    fn is_done(&self) -> bool {
        *self.done.borrow()
    }

    fn wait_done(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let mut rx = self.done.subscribe();
            let _ = rx.wait_for(|done| *done).await;
        })
    }
}

#[derive(Clone, Copy)]
struct BackfillRunBinding {
    incarnation_id: Uuid,
    job_id: Uuid,
    config_updated_at: OffsetDateTime,
}

/// Per-node backfill coordinator: starts, cancels, reports and recovers jobs.
pub struct BackfillRunner {
    storage: Arc<dyn BackfillStorage>,
    node: String,
    contexts: Arc<dyn BackfillContextFactory>,
    jobs: Mutex<HashMap<String, Arc<JobHandle>>>,
}

/// Exclusive admission for an idle bucket. Configuration changes and new jobs
/// take the same lease as legacy starts, cancellation and recovery.
pub struct BackfillAdmission<'a> {
    runner: &'a BackfillRunner,
    bucket: &'a str,
    _lease: BackfillLeaseGuard,
    stored: Option<StoredCheckpoint>,
}

impl BackfillAdmission<'_> {
    /// The persisted checkpoint protected by this admission.
    pub fn checkpoint(&self) -> Option<&BackfillCheckpoint> {
        self.stored.as_ref().map(|record| &record.checkpoint)
    }

    /// Start using the exact runtime source validated by the caller. The
    /// configuration fence checks the persisted revision again at commit.
    ///
    /// # Errors
    /// Reject an unusable source, changed bucket, stale revision or failed CAS.
    pub async fn start(
        self,
        state: Arc<BucketOdmState>,
        revision: OffsetDateTime,
        run_id: Uuid,
        request: BackfillRequest,
    ) -> Result<BackfillCheckpoint, BackfillError> {
        if state.bucket() != self.bucket || state.client().is_err() || run_id.is_nil() {
            return Err(BackfillError::Unavailable(self.bucket.to_string()));
        }
        let context = Arc::new(BucketBackfillContext::new(self.runner.storage.clone(), state));
        self.commit(context, revision, run_id, request).await
    }

    async fn commit(
        self,
        context: Arc<dyn BackfillContext>,
        revision: OffsetDateTime,
        run_id: Uuid,
        request: BackfillRequest,
    ) -> Result<BackfillCheckpoint, BackfillError> {
        // Lock order: backfill lease, bucket lifecycle, then metadata transaction.
        let fence = self
            .runner
            .storage
            .acquire_bucket_incarnation_fence(self.bucket, context.incarnation_id(), Some(revision))
            .await?;
        let mut checkpoint = BackfillCheckpoint::new(&request, revision, &self.runner.node, OffsetDateTime::now_utc());
        checkpoint.job_id = run_id;
        let etag = write_checkpoint_while_fenced(
            fence.as_ref(),
            self.bucket,
            &checkpoint,
            self.stored.as_ref().map(|s| s.etag.as_str()),
        )
        .await?;
        drop(fence);
        self.runner.spawn_job(
            self.bucket,
            context,
            StoredCheckpoint {
                checkpoint: checkpoint.clone(),
                etag,
            },
        );
        Ok(checkpoint)
    }
}

impl fmt::Debug for BackfillRunner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BackfillRunner")
            .field("node", &self.node)
            .field("jobs", &self.jobs.lock().keys().collect::<Vec<_>>())
            .finish()
    }
}

static GLOBAL_BACKFILL_RUNNER: OnceLock<Arc<BackfillRunner>> = OnceLock::new();

/// Publishes the process-wide runner; `false` when one was already installed.
pub fn install_global_backfill_runner(runner: Arc<BackfillRunner>) -> bool {
    GLOBAL_BACKFILL_RUNNER.set(runner).is_ok()
}

pub fn global_backfill_runner() -> Option<Arc<BackfillRunner>> {
    GLOBAL_BACKFILL_RUNNER.get().cloned()
}

/// Outcome of one recovery scan.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BackfillRecoveryStats {
    pub scanned: usize,
    pub taken_over: usize,
    pub cancelled: usize,
    /// Expired jobs this pass could not take over yet (lock busy, no state).
    pub deferred: usize,
}

impl BackfillRunner {
    pub fn new(
        storage: Arc<dyn BackfillStorage>,
        node: impl Into<String>,
        contexts: Arc<dyn BackfillContextFactory>,
    ) -> Arc<Self> {
        Arc::new(Self {
            storage,
            node: node.into(),
            contexts,
            jobs: Mutex::new(HashMap::new()),
        })
    }

    /// Runner named after this node's endpoint.
    pub fn for_local_node(
        storage: Arc<dyn BackfillStorage>,
        contexts: Arc<dyn BackfillContextFactory>,
    ) -> BoxFuture<'static, Arc<Self>> {
        Box::pin(async move {
            let node = storage.local_node_name().await;
            Self::new(storage, node, contexts)
        })
    }

    pub fn node(&self) -> &str {
        &self.node
    }

    /// Whether a job for `bucket` runs in this process.
    pub fn is_running_locally(&self, bucket: &str) -> bool {
        self.live_job(bucket).is_some()
    }

    /// Last persisted progress of every job running in this process, by
    /// bucket name. Observability reads this instead of the checkpoint
    /// documents so a metrics cycle never touches storage; a job that has
    /// finished is dropped here exactly as [`Self::is_running_locally`]
    /// drops it. Lock order: `jobs` before a handle's `snapshot`.
    pub fn local_job_snapshots(&self) -> Vec<(String, BackfillCheckpoint)> {
        let mut jobs = self.jobs.lock();
        jobs.retain(|_, handle| !handle.is_done());
        let mut snapshots: Vec<_> = jobs
            .iter()
            .map(|(bucket, handle)| (bucket.clone(), handle.snapshot.lock().clone()))
            .collect();
        snapshots.sort_by(|left, right| left.0.cmp(&right.0));
        snapshots
    }

    fn live_job(&self, bucket: &str) -> Option<Arc<JobHandle>> {
        let mut jobs = self.jobs.lock();
        match jobs.get(bucket) {
            Some(handle) if !handle.is_done() => Some(Arc::clone(handle)),
            Some(_) => {
                jobs.remove(bucket);
                None
            }
            None => None,
        }
    }

    /// Resolves once no job for `bucket` runs in this process.
    pub fn wait_until_idle<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            if let Some(handle) = self.live_job(bucket) {
                handle.wait_done().await;
            }
        })
    }

    fn lease_lock<'a>(
        &'a self,
        bucket: &'a str,
        timeout: Option<Duration>,
    ) -> BoxFuture<'a, Result<BackfillLeaseGuard, BackfillError>> {
        self.storage.acquire_lease_lock(bucket, timeout)
    }

    /// Admit an edit only while there is no running or recoverable backfill.
    /// A lost lease does not make an unfinished job safe to replace silently.
    ///
    /// # Errors
    /// Returns a conflict for an active job or an error if its durable state
    /// cannot be read while holding the cluster lease.
    pub fn admit_change<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<BackfillAdmission<'a>, BackfillError>> {
        Box::pin(async move {
            let lease = self.lease_lock(bucket, None).await?;
            let stored = read_checkpoint(self.storage.as_ref(), bucket).await?;
            if self.live_job(bucket).is_some() || stored.as_ref().is_some_and(|job| job.checkpoint.state.is_active()) {
                return Err(BackfillError::Conflict(bucket.to_string()));
            }
            Ok(BackfillAdmission {
                runner: self,
                bucket,
                _lease: lease,
                stored,
            })
        })
    }

    /// Starts a job for `bucket`; `AlreadyRunning` while one holds a lease.
    pub fn start<'a>(
        &'a self,
        bucket: &'a str,
        request: BackfillRequest,
    ) -> BoxFuture<'a, Result<BackfillCheckpoint, BackfillError>> {
        Box::pin(async move {
            let _lock = self.lease_lock(bucket, None).await?;
            let context = self
                .contexts
                .context(bucket)
                .ok_or_else(|| BackfillError::Unavailable(bucket.to_string()))?;
            let config_updated_at = context
                .config_updated_at()
                .await?
                .ok_or_else(|| BackfillError::NotConfigured(bucket.to_string()))?;

            let now = OffsetDateTime::now_utc();
            if let Some(handle) = self.live_job(bucket) {
                return Err(BackfillError::AlreadyRunning {
                    bucket: bucket.to_string(),
                    job_id: handle.job_id,
                    owner: self.node.clone(),
                });
            }
            let stored = read_checkpoint(self.storage.as_ref(), bucket).await?;
            if let Some(stored) = &stored
                && stored.checkpoint.state.is_active()
                && stored.checkpoint.lease_valid_at(now)
            {
                return Err(BackfillError::AlreadyRunning {
                    bucket: bucket.to_string(),
                    job_id: stored.checkpoint.job_id,
                    owner: stored.checkpoint.owner.as_ref().map(|o| o.node.clone()).unwrap_or_default(),
                });
            }
            let checkpoint = BackfillCheckpoint::new(&request, config_updated_at, &self.node, now);
            let etag = write_checkpoint(
                &self.storage,
                bucket,
                context.incarnation_id(),
                &checkpoint,
                stored.as_ref().map(|s| s.etag.as_str()),
            )
            .await?;
            info!(
                event = EVENT_ODM_BACKFILL_STATE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                state = checkpoint.state.as_str(),
                result = "started",
                bucket = %bucket,
                job_id = %checkpoint.job_id,
                dry_run = checkpoint.dry_run,
                skip_existing = checkpoint.skip_existing.as_str(),
                "On-demand migration backfill job started"
            );
            self.spawn_job(
                bucket,
                context,
                StoredCheckpoint {
                    checkpoint: checkpoint.clone(),
                    etag,
                },
            );
            Ok(checkpoint)
        })
    }

    /// Cancels the job for `bucket` wherever it runs. Idempotent on a
    /// finished job; `NotFound` when no checkpoint exists.
    pub fn cancel<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<BackfillCheckpoint, BackfillError>> {
        Box::pin(async move {
            if let Some(handle) = self.live_job(bucket) {
                handle.cancel.cancel();
                let _ = tokio::time::timeout(CANCEL_SETTLE_TIMEOUT, handle.wait_done()).await;
                if let Some(stored) = read_checkpoint(self.storage.as_ref(), bucket).await? {
                    return Ok(stored.checkpoint);
                }
                return Ok(handle.snapshot.lock().clone());
            }
            self.cancel_checkpoint(bucket, None).await
        })
    }

    /// Cancels a specific run after validating its bucket and configuration revision.
    /// A retry returns the same terminal checkpoint while it remains current.
    ///
    /// # Errors
    /// Returns an error when the binding is stale, the checkpoint was replaced,
    /// or the lease or durable cancellation cannot be obtained.
    pub fn cancel_run<'a>(
        &'a self,
        bucket: &'a str,
        incarnation_id: Uuid,
        job_id: Uuid,
        config_updated_at: OffsetDateTime,
    ) -> BoxFuture<'a, Result<BackfillCheckpoint, BackfillError>> {
        self.cancel_checkpoint(
            bucket,
            Some(BackfillRunBinding {
                incarnation_id,
                job_id,
                config_updated_at,
            }),
        )
    }

    fn cancel_checkpoint<'a>(
        &'a self,
        bucket: &'a str,
        expected: Option<BackfillRunBinding>,
    ) -> BoxFuture<'a, Result<BackfillCheckpoint, BackfillError>> {
        Box::pin(async move {
            let incarnation_id = match expected {
                Some(binding) => binding.incarnation_id,
                None => self.storage.bucket_incarnation_id_from_disk(bucket).await?,
            };
            let lock = self.lease_lock(bucket, None).await?;
            let handle = expected.and_then(|binding| {
                self.live_job(bucket)
                    .filter(|handle| handle.incarnation_id == incarnation_id && handle.job_id == binding.job_id)
            });
            let storage = Arc::clone(&self.storage);
            let bucket = bucket.to_string();
            tokio::spawn(async move {
                let _lock = lock;
                // Lock order: backfill lease, bucket lifecycle, then metadata transaction.
                let fence = storage
                    .acquire_bucket_incarnation_fence(&bucket, incarnation_id, expected.map(|binding| binding.config_updated_at))
                    .await
                    .map_err(|err| match err {
                        OdmStorageError::PreconditionFailed if expected.is_some() => BackfillError::Conflict(bucket.clone()),
                        other => other.into(),
                    })?;
                let Some(stored) = decode_checkpoint_raw(fence.read_raw().await?)? else {
                    return Err(BackfillError::NotFound(bucket.to_string()));
                };
                if expected.is_some_and(|binding| {
                    stored.checkpoint.job_id != binding.job_id || stored.checkpoint.config_updated_at != binding.config_updated_at
                }) {
                    return Err(BackfillError::NotFound(bucket));
                }
                if !stored.checkpoint.state.is_cancellable() {
                    return Ok(stored.checkpoint);
                }
                let mut checkpoint = stored.checkpoint;
                let now = OffsetDateTime::now_utc();
                checkpoint.state = BackfillState::Cancelled;
                checkpoint.updated_at = now;
                write_checkpoint_while_fenced(fence.as_ref(), &bucket, &checkpoint, Some(&stored.etag)).await?;
                if let Some(handle) = handle {
                    *handle.snapshot.lock() = checkpoint.clone();
                    handle.cancel.cancel();
                }
                info!(
                    event = EVENT_ODM_BACKFILL_STATE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                    state = checkpoint.state.as_str(),
                    result = "cancelled",
                    bucket = %bucket,
                    job_id = %checkpoint.job_id,
                    owner = %checkpoint.owner.as_ref().map(|o| o.node.as_str()).unwrap_or_default(),
                    "On-demand migration backfill checkpoint cancelled"
                );
                drop(fence);
                Ok(checkpoint)
            })
            .await
            .map_err(|err| OdmStorageError::other(format!("backfill cancellation task failed: {err}")))?
        })
    }

    /// Latest checkpoint: the in-memory progress of a local job, else the
    /// persisted document.
    pub fn status<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<Option<BackfillCheckpoint>, BackfillError>> {
        Box::pin(async move {
            if let Some(handle) = self.live_job(bucket) {
                return Ok(Some(handle.snapshot.lock().clone()));
            }
            Ok(read_checkpoint(self.storage.as_ref(), bucket)
                .await?
                .map(|stored| stored.checkpoint))
        })
    }

    /// One recovery pass over the buckets this node has a state for.
    pub fn recover_once(&self) -> BoxFuture<'_, BackfillRecoveryStats> {
        Box::pin(async move {
            let mut stats = BackfillRecoveryStats::default();
            for bucket in self.contexts.buckets() {
                if self.is_running_locally(&bucket) {
                    continue;
                }
                stats.scanned += 1;
                match self.try_take_over(&bucket).await {
                    Ok(TakeoverOutcome::NotNeeded) => {}
                    Ok(TakeoverOutcome::TakenOver) => stats.taken_over += 1,
                    Ok(TakeoverOutcome::Cancelled) => stats.cancelled += 1,
                    Ok(TakeoverOutcome::Deferred) => stats.deferred += 1,
                    Err(err) => {
                        stats.deferred += 1;
                        warn!(
                            event = EVENT_ODM_BACKFILL_RECOVERY,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                            bucket = %bucket,
                            error = %err,
                            "On-demand migration backfill recovery failed for bucket"
                        );
                    }
                }
            }
            debug!(
                event = EVENT_ODM_BACKFILL_RECOVERY,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                scanned = stats.scanned,
                taken_over = stats.taken_over,
                cancelled = stats.cancelled,
                deferred = stats.deferred,
                "On-demand migration backfill recovery pass finished"
            );
            stats
        })
    }

    fn takeover_due(&self, checkpoint: &BackfillCheckpoint, now: OffsetDateTime) -> bool {
        if !checkpoint.state.is_active() {
            return false;
        }
        match &checkpoint.owner {
            // A job this node owned before a restart is dead by construction.
            Some(owner) => owner.lease_until <= now || owner.node == self.node,
            None => true,
        }
    }

    fn try_take_over<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<TakeoverOutcome, BackfillError>> {
        Box::pin(async move {
            let now = OffsetDateTime::now_utc();
            let Some(stored) = read_checkpoint(self.storage.as_ref(), bucket).await? else {
                return Ok(TakeoverOutcome::NotNeeded);
            };
            if !self.takeover_due(&stored.checkpoint, now) {
                return Ok(TakeoverOutcome::NotNeeded);
            }
            let Some(context) = self.contexts.context(bucket) else {
                return Ok(TakeoverOutcome::Deferred);
            };
            let _lock = match self.lease_lock(bucket, Some(TAKEOVER_LOCK_TIMEOUT)).await {
                Ok(lock) => lock,
                Err(BackfillError::LeaseBusy(_)) => return Ok(TakeoverOutcome::Deferred),
                Err(err) => return Err(err),
            };
            // Re-read under the lock: another node may have taken over meanwhile.
            let now = OffsetDateTime::now_utc();
            let Some(stored) = read_checkpoint(self.storage.as_ref(), bucket).await? else {
                return Ok(TakeoverOutcome::NotNeeded);
            };
            if !self.takeover_due(&stored.checkpoint, now) || self.is_running_locally(bucket) {
                return Ok(TakeoverOutcome::NotNeeded);
            }
            let mut checkpoint = stored.checkpoint.clone();
            let previous_owner = checkpoint.owner.as_ref().map(|o| o.node.clone()).unwrap_or_default();
            let config_updated_at = context.config_updated_at().await?;
            if config_updated_at.map(|at| at.unix_timestamp_nanos()) != Some(checkpoint.config_updated_at.unix_timestamp_nanos())
            {
                checkpoint.state = BackfillState::Cancelled;
                checkpoint.updated_at = now;
                checkpoint.record_failure("config_changed", None, now);
                write_checkpoint(&self.storage, bucket, context.incarnation_id(), &checkpoint, Some(&stored.etag)).await?;
                info!(
                    event = EVENT_ODM_BACKFILL_STATE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                    state = checkpoint.state.as_str(),
                    result = "config_changed",
                    bucket = %bucket,
                    job_id = %checkpoint.job_id,
                    "On-demand migration backfill job cancelled: config changed since it started"
                );
                return Ok(TakeoverOutcome::Cancelled);
            }
            checkpoint.state = BackfillState::Running;
            checkpoint.updated_at = now;
            checkpoint.owner = Some(BackfillOwner {
                node: self.node.clone(),
                lease_until: now + BACKFILL_LEASE,
            });
            let etag = write_checkpoint(&self.storage, bucket, context.incarnation_id(), &checkpoint, Some(&stored.etag)).await?;
            warn!(
                event = EVENT_ODM_BACKFILL_LEASE_TAKEOVER,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                bucket = %bucket,
                job_id = %checkpoint.job_id,
                previous_owner = %previous_owner,
                listed = checkpoint.listed,
                resumed_from_token = checkpoint.continuation_token.is_some(),
                "On-demand migration backfill lease taken over"
            );
            self.spawn_job(bucket, context, StoredCheckpoint { checkpoint, etag });
            Ok(TakeoverOutcome::TakenOver)
        })
    }

    fn spawn_job(&self, bucket: &str, context: Arc<dyn BackfillContext>, stored: StoredCheckpoint) {
        let handle = Arc::new(JobHandle {
            job_id: stored.checkpoint.job_id,
            incarnation_id: context.incarnation_id(),
            cancel: CancellationToken::new(),
            snapshot: Mutex::new(stored.checkpoint.clone()),
            done: watch::channel(false).0,
        });
        self.jobs.lock().insert(bucket.to_string(), Arc::clone(&handle));
        let storage = Arc::clone(&self.storage);
        let node = self.node.clone();
        let bucket = bucket.to_string();
        tokio::spawn(async move {
            let mut job = Job {
                storage,
                bucket,
                node,
                context,
                handle: Arc::clone(&handle),
                checkpoint: stored.checkpoint,
                etag: stored.etag,
                keys_since_save: 0,
                last_save: Instant::now(),
                outstanding: FuturesUnordered::new(),
            };
            job.run().await;
            handle.done.send_replace(true);
        });
    }
}

enum TakeoverOutcome {
    NotNeeded,
    TakenOver,
    Cancelled,
    Deferred,
}

/// Why the loop stopped before the listing was exhausted.
enum Stop {
    /// Admin cancel (local token) or config change (state token).
    Cancelled(&'static str),
    /// The checkpoint on disk no longer belongs to this job.
    Lost,
    /// The listing failed for good.
    Failed(SourceError),
    /// The bucket state went away under us.
    Unavailable,
}

type OutstandingPull = Pin<Box<dyn Future<Output = (String, Result<QueuedPullOutcome, oneshot::error::RecvError>)> + Send>>;

struct Job {
    storage: Arc<dyn BackfillStorage>,
    bucket: String,
    node: String,
    context: Arc<dyn BackfillContext>,
    handle: Arc<JobHandle>,
    checkpoint: BackfillCheckpoint,
    etag: String,
    keys_since_save: u64,
    last_save: Instant,
    outstanding: FuturesUnordered<OutstandingPull>,
}

impl Job {
    fn run(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let outcome = self.main_loop().await;
            let now = OffsetDateTime::now_utc();
            let (state, result) = match outcome {
                Ok(()) => {
                    if self.checkpoint.failed > 0 {
                        (BackfillState::CompletedWithFailures, "completed_with_failures")
                    } else {
                        (BackfillState::Completed, "completed")
                    }
                }
                Err(Stop::Cancelled(reason)) => {
                    if reason != "admin" {
                        self.checkpoint.record_failure(reason, None, now);
                    }
                    (BackfillState::Cancelled, reason)
                }
                Err(Stop::Unavailable) => {
                    self.checkpoint.record_failure("state_unavailable", None, now);
                    (BackfillState::Cancelled, "state_unavailable")
                }
                Err(Stop::Failed(err)) => {
                    self.checkpoint.record_failure(err.class_label(), None, now);
                    (BackfillState::Failed, "source_error")
                }
                Err(Stop::Lost) => {
                    // The document on disk is authoritative; do not touch it.
                    info!(
                        event = EVENT_ODM_BACKFILL_STATE,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                        state = "lost",
                        result = "superseded",
                        bucket = %self.bucket,
                        job_id = %self.checkpoint.job_id,
                        "On-demand migration backfill job stopped: checkpoint owned elsewhere"
                    );
                    return;
                }
            };
            if self.handle.snapshot.lock().state == BackfillState::Cancelled {
                // The admin already saved the terminal checkpoint.
                return;
            }
            self.checkpoint.state = state;
            if let Err(err) = self.save(now).await {
                warn!(
                    event = EVENT_ODM_BACKFILL_CHECKPOINT,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                    bucket = %self.bucket,
                    job_id = %self.checkpoint.job_id,
                    state = state.as_str(),
                    error = %err,
                    "On-demand migration backfill final checkpoint save failed"
                );
            }
            info!(
                event = EVENT_ODM_BACKFILL_STATE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                state = state.as_str(),
                result = result,
                bucket = %self.bucket,
                job_id = %self.checkpoint.job_id,
                listed = self.checkpoint.listed,
                enqueued = self.checkpoint.enqueued,
                pulled = self.checkpoint.pulled,
                skipped_existing = self.checkpoint.skipped_existing,
                failed = self.checkpoint.failed,
                bytes = self.checkpoint.bytes,
                "On-demand migration backfill job finished"
            );
        })
    }

    fn cancel_reason(&self) -> Option<&'static str> {
        if self.handle.cancel.is_cancelled() {
            Some("admin")
        } else if self.context.cancel_token().is_cancelled() {
            Some("config_changed")
        } else {
            None
        }
    }

    fn main_loop(&mut self) -> BoxFuture<'_, Result<(), Stop>> {
        Box::pin(async move {
            let mut cursor = self.checkpoint.continuation_token.clone();
            let failed_at_resume = self.checkpoint.failed;
            loop {
                self.check_cancel()?;
                let page = self.list_page(cursor.as_deref()).await?;
                for object in &page.objects {
                    self.check_cancel()?;
                    self.checkpoint.listed += 1;
                    self.checkpoint.last_key = Some(object.key.clone());
                    self.keys_since_save += 1;
                    if !self.checkpoint.dry_run {
                        self.process_key(object).await?;
                    }
                    self.drain_ready();
                    self.tick(false).await?;
                }
                // A persisted cursor certifies successful work, not just listing
                // progress. Keep it at the first failed page for crash recovery.
                self.drain_all().await?;
                cursor = page.next_continuation_token;
                if self.checkpoint.failed == failed_at_resume {
                    self.checkpoint.continuation_token = cursor.clone();
                }
                self.tick(true).await?;
                if !page.is_truncated {
                    return Ok(());
                }
            }
        })
    }

    fn check_cancel(&self) -> Result<(), Stop> {
        match self.cancel_reason() {
            Some(reason) => Err(Stop::Cancelled(reason)),
            None => Ok(()),
        }
    }

    fn list_page<'a>(&'a mut self, cursor: Option<&'a str>) -> BoxFuture<'a, Result<SourcePage, Stop>> {
        Box::pin(async move {
            let mut attempt = 0;
            loop {
                let permit = loop {
                    if let Some(permit) = self.context.acquire_source() {
                        break permit;
                    }
                    self.sleep(BACKFILL_IDLE_POLL).await?;
                    self.tick(false).await?;
                };
                let prefix = self.checkpoint.prefix.clone();
                let token = cursor.map(str::to_string);
                match self
                    .context
                    .list_page(permit, prefix.as_deref(), token.as_deref(), BACKFILL_LIST_PAGE_SIZE)
                    .await
                {
                    Ok(page) => return Ok(page),
                    Err(err) if err.is_retryable() && attempt < LIST_MAX_RETRIES => {
                        let delay = LIST_RETRY_BASE_DELAYS[attempt];
                        attempt += 1;
                        debug!(
                            event = EVENT_ODM_BACKFILL_CHECKPOINT,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                            bucket = %self.bucket,
                            job_id = %self.checkpoint.job_id,
                            error_class = err.class_label(),
                            attempt,
                            "On-demand migration backfill listing failed; retrying"
                        );
                        self.sleep(delay).await?;
                        self.tick(false).await?;
                    }
                    Err(err) => return Err(Stop::Failed(err)),
                }
            }
        })
    }

    fn process_key<'a>(&'a mut self, object: &'a super::source_client::SourceObject) -> BoxFuture<'a, Result<(), Stop>> {
        Box::pin(async move {
            let key = object.key.as_str();
            match self.context.local_object(key).await {
                Ok(Some(local)) => {
                    let skip = match self.checkpoint.skip_existing {
                        SkipExisting::Always => true,
                        SkipExisting::EtagOrSize => local.size == object.size && local.source_etag == object.etag,
                    };
                    if skip {
                        self.checkpoint.skipped_existing += 1;
                        trace!(
                            event = EVENT_ODM_BACKFILL_KEY,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                            result = "skipped_existing",
                            bucket = %self.bucket,
                            key = %key,
                            "On-demand migration backfill skipped an existing object"
                        );
                        return Ok(());
                    }
                }
                Ok(None) => {}
                Err(err) => {
                    let now = OffsetDateTime::now_utc();
                    self.checkpoint.failed += 1;
                    self.checkpoint.record_failure("local_lookup", Some(key), now);
                    debug!(
                        event = EVENT_ODM_BACKFILL_KEY,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                        result = "local_lookup_failed",
                        bucket = %self.bucket,
                        key_hash = %key_hash(key),
                        error = %err,
                        "On-demand migration backfill could not read the local object"
                    );
                    return Ok(());
                }
            }
            while self.outstanding.len() >= self.context.max_outstanding() {
                self.wait_one().await?;
                self.tick(false).await?;
            }
            loop {
                match self.context.enqueue(key) {
                    (EnqueueOutcome::Enqueued | EnqueueOutcome::Coalesced, report) => {
                        self.checkpoint.enqueued += 1;
                        let rx = report.ok_or(Stop::Unavailable)?;
                        {
                            let key = key.to_string();
                            self.outstanding.push(Box::pin(async move { (key, rx.await) }));
                        }
                        trace!(
                            event = EVENT_ODM_BACKFILL_KEY,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                            result = "enqueued",
                            bucket = %self.bucket,
                            key = %key,
                            "On-demand migration backfill queued a pull"
                        );
                        return Ok(());
                    }
                    (EnqueueOutcome::QueueFull, _) => {
                        // Wait, never drop: one completion frees a slot.
                        if self.outstanding.is_empty() {
                            self.sleep(BACKFILL_IDLE_POLL).await?;
                        } else {
                            self.wait_one().await?;
                        }
                        self.tick(false).await?;
                    }
                    (EnqueueOutcome::Unavailable, _) => return Err(Stop::Unavailable),
                }
            }
        })
    }

    fn record_report(&mut self, key: &str, report: Result<QueuedPullOutcome, oneshot::error::RecvError>) {
        let now = OffsetDateTime::now_utc();
        match report {
            Ok(QueuedPullOutcome::Stored { size }) => {
                self.checkpoint.pulled += 1;
                self.checkpoint.bytes += size;
            }
            Ok(QueuedPullOutcome::AlreadyPresent) => {
                self.checkpoint.skipped_existing += 1;
            }
            Ok(QueuedPullOutcome::Failed(err)) => {
                self.checkpoint.failed += 1;
                self.checkpoint.record_failure(err.reason.as_str(), Some(key), now);
            }
            Err(_) => {
                self.checkpoint.failed += 1;
                self.checkpoint.record_failure("canceled", Some(key), now);
            }
        }
    }

    /// Consumes every report that already arrived without waiting.
    fn drain_ready(&mut self) {
        use futures::FutureExt;
        while let Some(Some((key, report))) = self.outstanding.next().now_or_never() {
            self.record_report(&key, report);
        }
    }

    /// Waits for one report, keeping the checkpoint fresh meanwhile.
    fn wait_one(&mut self) -> BoxFuture<'_, Result<(), Stop>> {
        Box::pin(async move {
            let admin_cancel = self.handle.cancel.clone();
            let state_cancel = self.context.cancel_token();
            loop {
                self.check_cancel()?;
                let next = tokio::select! {
                    next = self.outstanding.next() => next,
                    _ = tokio::time::sleep(BACKFILL_SAVE_INTERVAL) => {
                        self.tick(false).await?;
                        continue;
                    }
                    _ = admin_cancel.cancelled() => return Err(Stop::Cancelled("admin")),
                    _ = state_cancel.cancelled() => return Err(Stop::Cancelled("config_changed")),
                };
                match next {
                    Some((key, report)) => {
                        self.record_report(&key, report);
                        return Ok(());
                    }
                    None => return Ok(()),
                }
            }
        })
    }

    fn drain_all(&mut self) -> BoxFuture<'_, Result<(), Stop>> {
        Box::pin(async move {
            while !self.outstanding.is_empty() {
                self.wait_one().await?;
                self.tick(false).await?;
            }
            Ok(())
        })
    }

    fn sleep(&mut self, duration: Duration) -> BoxFuture<'_, Result<(), Stop>> {
        Box::pin(async move {
            let state_cancel = self.context.cancel_token();
            tokio::select! {
                _ = tokio::time::sleep(duration) => Ok(()),
                _ = self.handle.cancel.cancelled() => Err(Stop::Cancelled("admin")),
                _ = state_cancel.cancelled() => Err(Stop::Cancelled("config_changed")),
            }
        })
    }

    /// Saves when due (or `force`d); every save renews the lease.
    fn tick(&mut self, force: bool) -> BoxFuture<'_, Result<(), Stop>> {
        Box::pin(async move {
            if !force && self.keys_since_save < BACKFILL_SAVE_EVERY_KEYS && self.last_save.elapsed() < BACKFILL_SAVE_INTERVAL {
                return Ok(());
            }
            let now = OffsetDateTime::now_utc();
            match self.save(now).await {
                Ok(()) => Ok(()),
                Err(BackfillError::Conflict(_)) => match self.reconcile_conflict().await {
                    Ok(()) => Ok(()),
                    Err(stop) => Err(stop),
                },
                Err(err) => {
                    // Storage hiccup: restart the normal save cadence instead of
                    // retrying the failed write on every subsequent key.
                    self.keys_since_save = 0;
                    self.last_save = Instant::now();
                    warn!(
                        event = EVENT_ODM_BACKFILL_CHECKPOINT,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                        bucket = %self.bucket,
                        job_id = %self.checkpoint.job_id,
                        error = %err,
                        "On-demand migration backfill checkpoint save failed"
                    );
                    Ok(())
                }
            }
        })
    }

    /// The `If-Match` failed: adopt the on-disk ETag when the document is
    /// still ours and running, else stop.
    fn reconcile_conflict(&mut self) -> BoxFuture<'_, Result<(), Stop>> {
        Box::pin(async move {
            let stored = read_checkpoint(self.storage.as_ref(), &self.bucket)
                .await
                .map_err(|_| Stop::Lost)?;
            let Some(stored) = stored else {
                return Err(Stop::Lost);
            };
            let on_disk = &stored.checkpoint;
            if on_disk.job_id != self.checkpoint.job_id
                || on_disk.state != BackfillState::Running
                || on_disk.owner.as_ref().is_some_and(|owner| owner.node != self.node)
            {
                return Err(Stop::Lost);
            }
            self.etag = stored.etag;
            Ok(())
        })
    }

    fn save(&mut self, now: OffsetDateTime) -> BoxFuture<'_, Result<(), BackfillError>> {
        Box::pin(async move {
            self.checkpoint.updated_at = now;
            if self.checkpoint.state.is_active() {
                self.checkpoint.owner = Some(BackfillOwner {
                    node: self.node.clone(),
                    lease_until: now + BACKFILL_LEASE,
                });
            }
            let etag = write_checkpoint(
                &self.storage,
                &self.bucket,
                self.context.incarnation_id(),
                &self.checkpoint,
                Some(&self.etag),
            )
            .await?;
            self.etag = etag;
            self.keys_since_save = 0;
            self.last_save = Instant::now();
            let mut snapshot = self.handle.snapshot.lock();
            if snapshot.state != BackfillState::Cancelled {
                *snapshot = self.checkpoint.clone();
            }
            Ok(())
        })
    }
}

/// Spawns [`run_backfill_recovery_loop`] on the store's shutdown token;
/// `false` (nothing spawned) when the store has no background token.
pub fn spawn_backfill_recovery_loop(runner: Arc<BackfillRunner>) -> bool {
    let Some(cancel) = runner.storage.background_cancel_token() else {
        return false;
    };
    tokio::spawn(run_backfill_recovery_loop(runner, cancel));
    true
}

/// Background recovery: scans every [`BACKFILL_RECOVERY_INTERVAL`], sooner
/// while a takeover is deferred. Registered by the binary at startup.
pub fn run_backfill_recovery_loop(runner: Arc<BackfillRunner>, cancel: CancellationToken) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let mut wait = Duration::ZERO;
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                _ = tokio::time::sleep(wait) => {}
            }
            let stats = runner.recover_once().await;
            wait = if stats.deferred > 0 {
                BACKFILL_RECOVERY_RETRY_INTERVAL
            } else {
                BACKFILL_RECOVERY_INTERVAL
            };
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host::StoredConfigBytes;
    use crate::source_client::SourceObject;
    use crate::sys::PullError;
    use std::collections::{BTreeSet, HashSet};
    use std::sync::atomic::{AtomicBool, AtomicU64};

    const GOLDEN: &str = r#"{"format_version":1,"job_id":"11111111-1111-4111-8111-111111111111","state":"running","config_updated_at":"2026-09-02T10:00:00Z","prefix":"photos/","skip_existing":"always","dry_run":false,"continuation_token":"cGhvdG9zLzEwMDA=","listed":2000,"enqueued":1500,"pulled":1400,"skipped_existing":500,"failed":3,"bytes":73400320,"last_key":"photos/2024/02.jpg","last_error":{"class":"source_timeout","key_hash":"9f2c3b0a1d4e5f60","at":"2026-09-02T10:05:00Z"},"failed_keys":["9f2c3b0a1d4e5f60"],"started_at":"2026-09-02T10:00:30Z","updated_at":"2026-09-02T10:05:10Z","owner":{"node":"node-a:9000","lease_until":"2026-09-02T10:06:10Z"}}"#;

    fn ts(unix: i64) -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(unix).expect("timestamp")
    }

    #[test]
    fn checkpoint_golden_round_trips_byte_for_byte() {
        let checkpoint = BackfillCheckpoint::from_json(GOLDEN.as_bytes()).expect("golden decodes");
        assert_eq!(checkpoint.state, BackfillState::Running);
        assert_eq!(checkpoint.skip_existing, SkipExisting::Always);
        assert_eq!(checkpoint.listed, 2000);
        assert_eq!(checkpoint.failed_keys, vec!["9f2c3b0a1d4e5f60".to_string()]);
        assert_eq!(checkpoint.owner.as_ref().map(|o| o.node.as_str()), Some("node-a:9000"));
        assert!(checkpoint.extra.is_empty());
        let encoded = String::from_utf8(checkpoint.to_json().expect("encodes")).expect("utf-8");
        assert_eq!(encoded, GOLDEN, "field order and formatting are the on-disk contract");
    }

    #[test]
    fn checkpoint_keeps_unknown_fields_and_rejects_foreign_versions() {
        let newer = GOLDEN.replacen("\"listed\":2000", "\"listed\":2000,\"throttle_hint\":{\"mode\":\"soft\"}", 1);
        let checkpoint = BackfillCheckpoint::from_json(newer.as_bytes()).expect("unknown fields are tolerated");
        assert_eq!(checkpoint.listed, 2000);
        assert_eq!(checkpoint.extra.get("throttle_hint").and_then(|v| v["mode"].as_str()), Some("soft"));
        let re_encoded = String::from_utf8(checkpoint.to_json().expect("encodes")).expect("utf-8");
        assert!(
            re_encoded.contains("\"throttle_hint\":{\"mode\":\"soft\"}"),
            "unknown fields survive a save"
        );

        let foreign = GOLDEN.replacen("\"format_version\":1", "\"format_version\":2", 1);
        match BackfillCheckpoint::from_json(foreign.as_bytes()) {
            Err(BackfillError::UnsupportedFormatVersion { found: 2, supported: 1 }) => {}
            other => panic!("expected a typed version error, got {other:?}"),
        }
        assert!(matches!(
            BackfillCheckpoint::from_json(b"{\"format_version\":1,\"job_id\":42}"),
            Err(BackfillError::Malformed(_))
        ));
        assert!(matches!(BackfillCheckpoint::from_json(b"not json"), Err(BackfillError::Malformed(_))));
    }

    #[test]
    fn failed_keys_ring_holds_hashes_only() {
        let mut checkpoint = BackfillCheckpoint::from_json(GOLDEN.as_bytes()).expect("golden");
        checkpoint.failed_keys.clear();
        for i in 0..(BACKFILL_FAILED_KEYS_CAPACITY + 5) {
            checkpoint.record_failure("local_write", Some(&format!("secret/key-{i}")), ts(1));
        }
        assert_eq!(checkpoint.failed_keys.len(), BACKFILL_FAILED_KEYS_CAPACITY);
        assert_eq!(checkpoint.failed_keys.last(), Some(&key_hash("secret/key-1004")));
        assert_eq!(checkpoint.failed_keys.first(), Some(&key_hash("secret/key-5")));
        let json = String::from_utf8(checkpoint.to_json().expect("encodes")).expect("utf-8");
        assert!(!json.contains("secret/key-"), "plaintext keys must never reach the checkpoint");
        assert_eq!(key_hash("a").len(), 16);
    }

    #[test]
    fn skip_existing_labels_round_trip() {
        assert_eq!(SkipExisting::parse("always"), Some(SkipExisting::Always));
        assert_eq!(SkipExisting::parse("etag_or_size"), Some(SkipExisting::EtagOrSize));
        assert_eq!(SkipExisting::parse("never"), None);
        assert_eq!(SkipExisting::EtagOrSize.as_str(), "etag_or_size");
        assert_eq!(BackfillState::CompletedWithFailures.as_str(), "completed_with_failures");
        assert!(BackfillState::Pending.is_active() && BackfillState::Running.is_active());
        assert!(!BackfillState::Cancelled.is_active());
    }

    #[tokio::test]
    async fn online_waiters_take_permits_before_backfill() {
        let permits = PriorityPullPermits::new(1);
        let order = Arc::new(Mutex::new(Vec::new()));
        let held = permits.acquire(PullPriority::Online).await.expect("first online permit");

        let backfill = {
            let permits = Arc::clone(&permits);
            let order = Arc::clone(&order);
            tokio::spawn(async move {
                let permit = permits.acquire(PullPriority::Backfill).await.expect("backfill permit");
                order.lock().push("backfill");
                permit
            })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!backfill.is_finished(), "backfill must wait while the permit is held");

        let online = {
            let permits = Arc::clone(&permits);
            let order = Arc::clone(&order);
            tokio::spawn(async move {
                let permit = permits.acquire(PullPriority::Online).await.expect("online permit");
                order.lock().push("online");
                permit
            })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(permits.online_waiters(), 1);

        drop(held);
        let online_permit = online.await.expect("online task");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            order.lock().as_slice(),
            &["online"],
            "the later online waiter wins over the earlier backfill waiter"
        );
        assert!(!backfill.is_finished());

        drop(online_permit);
        let backfill_permit = backfill.await.expect("backfill task");
        assert_eq!(order.lock().as_slice(), &["online", "backfill"]);
        assert_eq!(permits.available_permits(), 0);
        drop(backfill_permit);
        assert_eq!(permits.available_permits(), 1);
    }

    /// Scripted source + local store + queue with a controllable report path.
    struct MockContext {
        incarnation_id: Mutex<Option<Uuid>>,
        objects: Vec<SourceObject>,
        page_size: usize,
        local: Mutex<HashMap<String, LocalBackfillObject>>,
        enqueued: Mutex<Vec<String>>,
        list_requests: Mutex<Vec<Option<String>>>,
        queue_capacity: usize,
        pending: Mutex<Vec<(String, oneshot::Sender<QueuedPullOutcome>)>>,
        fail_keys: HashSet<String>,
        coalesced: bool,
        auto_complete: AtomicBool,
        cancel: CancellationToken,
        config_updated_at: Mutex<Option<OffsetDateTime>>,
        list_error: Mutex<Option<SourceError>>,
    }

    impl MockContext {
        fn new(keys: usize, page_size: usize) -> Arc<Self> {
            let objects = (0..keys)
                .map(|i| SourceObject {
                    key: format!("k/{i:05}"),
                    etag: Some(format!("etag-{i}")),
                    size: 10 + i as u64,
                    last_modified: None,
                    storage_class: None,
                    is_multipart_etag: false,
                })
                .collect();
            Arc::new(Self {
                incarnation_id: Mutex::new(None),
                objects,
                page_size,
                local: Mutex::new(HashMap::new()),
                enqueued: Mutex::new(Vec::new()),
                list_requests: Mutex::new(Vec::new()),
                queue_capacity: usize::MAX,
                pending: Mutex::new(Vec::new()),
                fail_keys: HashSet::new(),
                coalesced: false,
                auto_complete: AtomicBool::new(true),
                cancel: CancellationToken::new(),
                config_updated_at: Mutex::new(Some(ts(1_700_000_000))),
                list_error: Mutex::new(None),
            })
        }

        fn complete_pending(&self) {
            for (key, tx) in self.pending.lock().drain(..) {
                let outcome = if self.fail_keys.contains(&key) {
                    QueuedPullOutcome::Failed(PullError::new(super::super::stats::PullFailureReason::LocalWrite, "disk full"))
                } else {
                    QueuedPullOutcome::Stored { size: 10 }
                };
                let _ = tx.send(outcome);
            }
        }

        fn enqueued_keys(&self) -> Vec<String> {
            self.enqueued.lock().clone()
        }
    }

    #[async_trait]
    impl BackfillContext for MockContext {
        fn incarnation_id(&self) -> Uuid {
            self.incarnation_id.lock().expect("test bucket initialized")
        }

        async fn list_page(
            &self,
            _permit: BackfillSourcePermit,
            prefix: Option<&str>,
            token: Option<&str>,
            max_keys: i32,
        ) -> Result<SourcePage, SourceError> {
            if let Some(err) = self.list_error.lock().take() {
                return Err(err);
            }
            self.list_requests.lock().push(token.map(str::to_string));
            let start: usize = token.map(|t| t.parse().expect("mock token")).unwrap_or(0);
            let page = self.page_size.min(max_keys as usize);
            let objects: Vec<SourceObject> = self
                .objects
                .iter()
                .filter(|o| prefix.is_none_or(|p| o.key.starts_with(p)))
                .skip(start)
                .take(page)
                .cloned()
                .collect();
            let total = self
                .objects
                .iter()
                .filter(|o| prefix.is_none_or(|p| o.key.starts_with(p)))
                .count();
            let end = start + objects.len();
            let is_truncated = end < total;
            Ok(SourcePage {
                objects,
                is_truncated,
                next_continuation_token: is_truncated.then(|| end.to_string()),
                ..Default::default()
            })
        }

        fn acquire_source(&self) -> Option<BackfillSourcePermit> {
            Some(BackfillSourcePermit::unprobed())
        }

        async fn local_object(&self, key: &str) -> Result<Option<LocalBackfillObject>, OdmStorageError> {
            Ok(self.local.lock().get(key).cloned())
        }

        fn enqueue(&self, key: &str) -> (EnqueueOutcome, PullReport) {
            if self.pending.lock().len() >= self.queue_capacity {
                return (EnqueueOutcome::QueueFull, None);
            }
            self.enqueued.lock().push(key.to_string());
            let (tx, rx) = oneshot::channel();
            if self.auto_complete.load(Ordering::Relaxed) {
                let outcome = if self.fail_keys.contains(key) {
                    QueuedPullOutcome::Failed(PullError::new(super::super::stats::PullFailureReason::LocalWrite, "disk full"))
                } else {
                    QueuedPullOutcome::Stored { size: 10 }
                };
                let _ = tx.send(outcome);
            } else {
                self.pending.lock().push((key.to_string(), tx));
            }
            let outcome = if self.coalesced {
                EnqueueOutcome::Coalesced
            } else {
                EnqueueOutcome::Enqueued
            };
            (outcome, Some(futures::FutureExt::shared(rx)))
        }

        fn cancel_token(&self) -> CancellationToken {
            self.cancel.clone()
        }

        async fn config_updated_at(&self) -> Result<Option<OffsetDateTime>, OdmStorageError> {
            Ok(*self.config_updated_at.lock())
        }
    }

    struct MockContexts(Mutex<HashMap<String, Arc<MockContext>>>);

    impl BackfillContextFactory for MockContexts {
        fn context(&self, bucket: &str) -> Option<Arc<dyn BackfillContext>> {
            self.0
                .lock()
                .get(bucket)
                .map(|ctx| Arc::clone(ctx) as Arc<dyn BackfillContext>)
        }

        fn buckets(&self) -> Vec<String> {
            self.0.lock().keys().cloned().collect()
        }
    }

    /// In-memory [`BackfillStorage`] with compare-and-set checkpoints,
    /// incarnation checks, and async lease locks.
    struct MockBackfillState {
        incarnations: Mutex<HashMap<String, Uuid>>,
        config_revisions: Mutex<HashMap<String, OffsetDateTime>>,
        checkpoints: Mutex<HashMap<String, (Vec<u8>, String)>>,
        lease_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
        etag_seq: AtomicU64,
        fail_writes: AtomicBool,
        write_attempts: AtomicU64,
    }

    struct MockBackfillStorage {
        state: Arc<MockBackfillState>,
    }

    impl MockBackfillStorage {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                state: Arc::new(MockBackfillState {
                    incarnations: Mutex::new(HashMap::new()),
                    config_revisions: Mutex::new(HashMap::new()),
                    checkpoints: Mutex::new(HashMap::new()),
                    lease_locks: Mutex::new(HashMap::new()),
                    etag_seq: AtomicU64::new(0),
                    fail_writes: AtomicBool::new(false),
                    write_attempts: AtomicU64::new(0),
                }),
            })
        }

        fn create_bucket(&self, bucket: &str) -> Uuid {
            let id = Uuid::new_v4();
            self.state.incarnations.lock().insert(bucket.to_string(), id);
            self.state
                .config_revisions
                .lock()
                .insert(bucket.to_string(), ts(1_700_000_000));
            self.state.checkpoints.lock().remove(bucket);
            id
        }

        fn set_fail_writes(&self, fail: bool) {
            self.state.fail_writes.store(fail, Ordering::SeqCst);
        }

        fn write_attempts(&self) -> u64 {
            self.state.write_attempts.load(Ordering::SeqCst)
        }
    }

    struct MockFencedCheckpoint {
        state: Arc<MockBackfillState>,
        bucket: String,
        incarnation_id: Uuid,
    }

    impl FencedCheckpointAccess for MockFencedCheckpoint {
        fn read_raw(&self) -> BoxFuture<'_, Result<Option<RawCheckpointBytes>, OdmStorageError>> {
            Box::pin(async move {
                let current = self.state.incarnations.lock().get(&self.bucket).copied();
                if current != Some(self.incarnation_id) {
                    return Err(OdmStorageError::BucketNotFound(self.bucket.clone()));
                }
                Ok(self
                    .state
                    .checkpoints
                    .lock()
                    .get(&self.bucket)
                    .map(|(data, etag)| (data.clone(), Some(etag.clone()))))
            })
        }

        fn write_cas(&self, data: Vec<u8>, expected_etag: Option<&str>) -> BoxFuture<'_, Result<(), OdmStorageError>> {
            let expected = expected_etag.map(str::to_string);
            Box::pin(async move {
                let current = self.state.incarnations.lock().get(&self.bucket).copied();
                if current != Some(self.incarnation_id) {
                    return Err(OdmStorageError::BucketNotFound(self.bucket.clone()));
                }
                self.state.write_attempts.fetch_add(1, Ordering::SeqCst);
                if self.state.fail_writes.load(Ordering::SeqCst) {
                    return Err(OdmStorageError::other("injected checkpoint write failure"));
                }
                let mut checkpoints = self.state.checkpoints.lock();
                match (expected.as_deref(), checkpoints.get(&self.bucket)) {
                    (Some(want), Some((_, actual))) if want == actual => {}
                    (Some(_), _) => return Err(OdmStorageError::PreconditionFailed),
                    (None, None) => {}
                    (None, Some(_)) => return Err(OdmStorageError::PreconditionFailed),
                }
                let seq = self.state.etag_seq.fetch_add(1, Ordering::Relaxed) + 1;
                checkpoints.insert(self.bucket.clone(), (data, format!("etag-{seq:016x}")));
                Ok(())
            })
        }
    }

    impl BackfillStorage for MockBackfillStorage {
        fn local_object<'a>(
            &'a self,
            _bucket: &'a str,
            _key: &'a str,
        ) -> BoxFuture<'a, Result<Option<LocalBackfillObject>, OdmStorageError>> {
            Box::pin(async move { Ok(None) })
        }

        fn config_bytes<'a>(&'a self, _bucket: &'a str) -> BoxFuture<'a, Result<Option<StoredConfigBytes>, OdmStorageError>> {
            Box::pin(async move { Ok(None) })
        }

        fn read_checkpoint_raw<'a>(
            &'a self,
            bucket: &'a str,
        ) -> BoxFuture<'a, Result<Option<RawCheckpointBytes>, OdmStorageError>> {
            Box::pin(async move {
                Ok(self
                    .state
                    .checkpoints
                    .lock()
                    .get(bucket)
                    .map(|(data, etag)| (data.clone(), Some(etag.clone()))))
            })
        }

        fn acquire_lease_lock<'a>(
            &'a self,
            bucket: &'a str,
            timeout: Option<Duration>,
        ) -> BoxFuture<'a, Result<BackfillLeaseGuard, BackfillError>> {
            Box::pin(async move {
                let lock = {
                    let mut locks = self.state.lease_locks.lock();
                    Arc::clone(
                        locks
                            .entry(bucket.to_string())
                            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
                    )
                };
                let timeout = timeout.unwrap_or(Duration::from_secs(5));
                let guard = tokio::time::timeout(timeout, lock.lock_owned())
                    .await
                    .map_err(|_| BackfillError::LeaseBusy(bucket.to_string()))?;
                Ok(BackfillLeaseGuard::new(guard))
            })
        }

        fn bucket_incarnation_id_from_disk<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<Uuid, OdmStorageError>> {
            Box::pin(async move {
                self.state
                    .incarnations
                    .lock()
                    .get(bucket)
                    .copied()
                    .ok_or_else(|| OdmStorageError::BucketNotFound(bucket.to_string()))
            })
        }

        fn acquire_bucket_incarnation_fence<'a>(
            &'a self,
            bucket: &'a str,
            incarnation_id: Uuid,
            config_revision: Option<OffsetDateTime>,
        ) -> BoxFuture<'a, Result<Box<dyn FencedCheckpointAccess>, OdmStorageError>> {
            Box::pin(async move {
                let current = self.state.incarnations.lock().get(bucket).copied();
                if current != Some(incarnation_id) {
                    return Err(OdmStorageError::BucketNotFound(bucket.to_string()));
                }
                if config_revision.is_some_and(|expected| self.state.config_revisions.lock().get(bucket) != Some(&expected)) {
                    return Err(OdmStorageError::PreconditionFailed);
                }
                Ok(Box::new(MockFencedCheckpoint {
                    state: Arc::clone(&self.state),
                    bucket: bucket.to_string(),
                    incarnation_id,
                }) as Box<dyn FencedCheckpointAccess>)
            })
        }

        fn background_cancel_token(&self) -> Option<CancellationToken> {
            None
        }

        fn local_node_name(&self) -> BoxFuture<'static, String> {
            Box::pin(async move { "test-node".to_string() })
        }
    }

    async fn runner_with(
        node: &str,
        bucket: &str,
        context: Arc<MockContext>,
    ) -> (Arc<MockBackfillStorage>, Arc<dyn BackfillStorage>, Arc<BackfillRunner>) {
        let store = MockBackfillStorage::new();
        let incarnation = store.create_bucket(bucket);
        *context.incarnation_id.lock() = Some(incarnation);
        let storage: Arc<dyn BackfillStorage> = store.clone();
        let runner = runner_on(node, bucket, context, Arc::clone(&storage));
        (store, storage, runner)
    }

    fn runner_on(node: &str, bucket: &str, context: Arc<MockContext>, store: Arc<dyn BackfillStorage>) -> Arc<BackfillRunner> {
        let contexts = MockContexts(Mutex::new(HashMap::from([(bucket.to_string(), context)])));
        BackfillRunner::new(store, node, Arc::new(contexts))
    }

    #[tokio::test]
    async fn full_backfill_lists_pages_and_counts_every_key() {
        let bucket = "backfill-full";
        let context = MockContext::new(2500, 1000);
        let (_, store, runner) = runner_with("node-a", bucket, Arc::clone(&context)).await;

        let started = runner.start(bucket, BackfillRequest::default()).await.expect("start");
        assert_eq!(started.state, BackfillState::Running);
        runner.wait_until_idle(bucket).await;

        let stored = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint");
        let cp = stored.checkpoint;
        assert_eq!(cp.state, BackfillState::Completed);
        assert_eq!((cp.listed, cp.enqueued, cp.pulled, cp.failed), (2500, 2500, 2500, 0));
        assert_eq!(cp.bytes, 25_000);
        assert_eq!(cp.continuation_token, None);
        assert_eq!(cp.last_key.as_deref(), Some("k/02499"));
        assert_eq!(context.list_requests.lock().len(), 3, "2500 keys at 1000 per page is three source lists");
        assert_eq!(context.enqueued_keys().len(), 2500);
        assert!(!runner.is_running_locally(bucket));
        let status = runner.status(bucket).await.expect("status").expect("present");
        assert_eq!(status.state, BackfillState::Completed);
    }

    #[tokio::test]
    async fn dry_run_lists_without_enqueueing_and_prefix_scopes_the_listing() {
        let bucket = "backfill-dry";
        let context = MockContext::new(300, 1000);
        let (_, store, runner) = runner_with("node-a", bucket, Arc::clone(&context)).await;
        runner
            .start(
                bucket,
                BackfillRequest {
                    prefix: Some("k/001".to_string()),
                    skip_existing: SkipExisting::EtagOrSize,
                    dry_run: true,
                },
            )
            .await
            .expect("start");
        runner.wait_until_idle(bucket).await;
        let cp = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint")
            .checkpoint;
        assert_eq!(cp.state, BackfillState::Completed);
        assert!(cp.dry_run);
        assert_eq!(cp.listed, 100, "k/00100..k/00199");
        assert_eq!((cp.enqueued, cp.pulled), (0, 0));
        assert!(context.enqueued_keys().is_empty(), "a dry run never writes back");
    }

    #[tokio::test]
    async fn skip_existing_policies_decide_what_is_re_pulled() {
        let bucket = "backfill-skip";
        let context = MockContext::new(4, 1000);
        context.local.lock().insert(
            "k/00000".to_string(),
            LocalBackfillObject {
                size: 10,
                source_etag: Some("etag-0".to_string()),
            },
        );
        context.local.lock().insert(
            "k/00001".to_string(),
            LocalBackfillObject {
                size: 11,
                source_etag: Some("stale".to_string()),
            },
        );
        context.local.lock().insert(
            "k/00002".to_string(),
            LocalBackfillObject {
                size: 5,
                source_etag: Some("etag-2".to_string()),
            },
        );
        let (_, store, runner) = runner_with("node-a", bucket, Arc::clone(&context)).await;

        runner.start(bucket, BackfillRequest::default()).await.expect("start");
        runner.wait_until_idle(bucket).await;
        let cp = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint")
            .checkpoint;
        assert_eq!(cp.skipped_existing, 3, "always: every existing key is skipped");
        assert_eq!(context.enqueued_keys(), vec!["k/00003".to_string()]);

        context.enqueued.lock().clear();
        runner
            .start(
                bucket,
                BackfillRequest {
                    skip_existing: SkipExisting::EtagOrSize,
                    ..Default::default()
                },
            )
            .await
            .expect("second start after completion");
        runner.wait_until_idle(bucket).await;
        let cp = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint")
            .checkpoint;
        assert_eq!(cp.skipped_existing, 1, "only the matching etag+size key is skipped");
        assert_eq!(
            context.enqueued_keys(),
            vec!["k/00001".to_string(), "k/00002".to_string(), "k/00003".to_string()],
            "etag mismatch and size mismatch are re-pulled"
        );
    }

    #[tokio::test]
    async fn failed_pulls_are_counted_hashed_and_finish_with_failures() {
        let bucket = "backfill-failed";
        let mut context = MockContext::new(5, 2);
        Arc::get_mut(&mut context)
            .expect("unshared")
            .fail_keys
            .insert("k/00002".to_string());
        let (_, store, runner) = runner_with("node-a", bucket, Arc::clone(&context)).await;
        runner.start(bucket, BackfillRequest::default()).await.expect("start");
        runner.wait_until_idle(bucket).await;
        let cp = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint")
            .checkpoint;
        assert_eq!(cp.state, BackfillState::CompletedWithFailures);
        assert_eq!((cp.pulled, cp.failed), (4, 1));
        assert_eq!(cp.continuation_token.as_deref(), Some("2"), "retain the first failed page for recovery");
        assert_eq!(cp.failed_keys, vec![key_hash("k/00002")]);
        let last = cp.last_error.expect("last error");
        assert_eq!(last.class, "local_write");
        assert_eq!(last.key_hash.as_deref(), Some(key_hash("k/00002").as_str()));
    }

    #[tokio::test]
    async fn coalesced_pulls_block_the_checkpoint_and_report_failures() {
        let bucket = "backfill-coalesced";
        let mut context = MockContext::new(1, 1);
        {
            let ctx = Arc::get_mut(&mut context).expect("unshared");
            ctx.coalesced = true;
            ctx.auto_complete = AtomicBool::new(false);
            ctx.fail_keys.insert("k/00000".to_string());
        }
        let (_, store, runner) = runner_with("node-a", bucket, Arc::clone(&context)).await;
        runner.start(bucket, BackfillRequest::default()).await.expect("start");
        tokio::time::timeout(Duration::from_secs(10), async {
            while context.pending.lock().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("job enqueued");
        assert!(runner.is_running_locally(bucket), "coalescing is not completion");
        let cp = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint")
            .checkpoint;
        assert!(cp.state.is_active());
        assert!(cp.continuation_token.is_none());
        context.complete_pending();
        runner.wait_until_idle(bucket).await;
        let cp = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint")
            .checkpoint;
        assert_eq!(cp.state, BackfillState::CompletedWithFailures);
        assert_eq!((cp.enqueued, cp.pulled, cp.failed), (1, 0, 1));
        assert_eq!(cp.failed_keys, vec![key_hash("k/00000")]);
    }

    #[tokio::test]
    async fn listing_failure_marks_the_job_failed_with_the_error_class() {
        let bucket = "backfill-list-error";
        let context = MockContext::new(5, 1000);
        *context.list_error.lock() = Some(SourceError::AccessDenied);
        let (_, store, runner) = runner_with("node-a", bucket, Arc::clone(&context)).await;
        runner.start(bucket, BackfillRequest::default()).await.expect("start");
        runner.wait_until_idle(bucket).await;
        let cp = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint")
            .checkpoint;
        assert_eq!(cp.state, BackfillState::Failed);
        assert_eq!(cp.last_error.map(|e| e.class), Some("access_denied".to_string()));
    }

    #[tokio::test]
    async fn queue_full_waits_instead_of_dropping() {
        let bucket = "backfill-queue-full";
        let mut context = MockContext::new(6, 1000);
        {
            let ctx = Arc::get_mut(&mut context).expect("unshared");
            ctx.queue_capacity = 2;
            ctx.auto_complete = AtomicBool::new(false);
        }
        let (_, store, runner) = runner_with("node-a", bucket, Arc::clone(&context)).await;
        runner.start(bucket, BackfillRequest::default()).await.expect("start");

        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(context.enqueued_keys().len(), 2, "the job blocks on a full queue");
        assert!(runner.is_running_locally(bucket));
        for _ in 0..3 {
            context.complete_pending();
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        runner.wait_until_idle(bucket).await;
        let cp = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint")
            .checkpoint;
        assert_eq!(cp.state, BackfillState::Completed);
        assert_eq!((cp.enqueued, cp.pulled), (6, 6), "every key was queued exactly once");
    }

    #[tokio::test]
    async fn second_start_is_rejected_while_running_and_cancel_stops_enqueueing() {
        let bucket = "backfill-cancel";
        let mut context = MockContext::new(50, 1000);
        {
            let ctx = Arc::get_mut(&mut context).expect("unshared");
            ctx.queue_capacity = 3;
            ctx.auto_complete = AtomicBool::new(false);
        }
        let (_, store, runner) = runner_with("node-a", bucket, Arc::clone(&context)).await;
        let first = runner.start(bucket, BackfillRequest::default()).await.expect("start");
        tokio::time::sleep(Duration::from_millis(200)).await;

        match runner.start(bucket, BackfillRequest::default()).await {
            Err(BackfillError::AlreadyRunning { job_id, owner, .. }) => {
                assert_eq!(job_id, first.job_id);
                assert_eq!(owner, "node-a");
            }
            other => panic!("expected AlreadyRunning, got {other:?}"),
        }

        let cancelled = runner.cancel(bucket).await.expect("cancel");
        assert_eq!(cancelled.state, BackfillState::Cancelled);
        assert_eq!(cancelled.job_id, first.job_id);
        let enqueued_at_cancel = context.enqueued_keys().len();
        assert!(enqueued_at_cancel <= 3);
        context.complete_pending();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(context.enqueued_keys().len(), enqueued_at_cancel, "nothing is queued after cancel");
        assert!(!runner.is_running_locally(bucket));
        let cp = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint")
            .checkpoint;
        assert_eq!(cp.state, BackfillState::Cancelled);
        assert_eq!(runner.cancel(bucket).await.expect("idempotent cancel").state, BackfillState::Cancelled);

        assert!(matches!(
            runner.cancel("never-started").await,
            Err(BackfillError::NotFound(_)) | Err(BackfillError::Storage(_))
        ));
    }

    #[tokio::test]
    async fn config_change_cancels_a_running_job() {
        let bucket = "backfill-config-change";
        let mut context = MockContext::new(50, 1000);
        {
            let ctx = Arc::get_mut(&mut context).expect("unshared");
            ctx.queue_capacity = 2;
            ctx.auto_complete = AtomicBool::new(false);
        }
        let (_, store, runner) = runner_with("node-a", bucket, Arc::clone(&context)).await;
        runner.start(bucket, BackfillRequest::default()).await.expect("start");
        tokio::time::sleep(Duration::from_millis(200)).await;
        context.cancel.cancel();
        runner.wait_until_idle(bucket).await;
        let cp = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint")
            .checkpoint;
        assert_eq!(cp.state, BackfillState::Cancelled);
        assert_eq!(cp.last_error.map(|e| e.class), Some("config_changed".to_string()));
    }

    #[tokio::test]
    async fn conditional_backfill_reserves_the_legacy_lease_and_rechecks_the_persisted_revision() {
        let bucket = "backfill-conditional";
        let mut context = MockContext::new(10, 2);
        Arc::get_mut(&mut context).expect("single test owner").auto_complete = AtomicBool::new(false);
        let (store, storage, first) = runner_with("node-a", bucket, context.clone()).await;
        let other = runner_on("node-b", bucket, context.clone(), storage.clone());
        let admission = first.admit_change(bucket).await.expect("idle bucket");
        assert!(admission.checkpoint().is_none());
        assert!(
            tokio::time::timeout(Duration::from_millis(100), other.start(bucket, BackfillRequest::default()))
                .await
                .is_err()
        );
        let revision = ts(1_700_000_000);
        let id = Uuid::new_v4();
        assert!(matches!(
            admission
                .commit(context.clone(), revision + time::Duration::seconds(1), id, BackfillRequest::default())
                .await,
            Err(BackfillError::Storage(OdmStorageError::PreconditionFailed))
        ));
        assert_eq!(store.write_attempts(), 0);
        let job = first
            .admit_change(bucket)
            .await
            .expect("retry with exact revision")
            .commit(context.clone(), revision, id, BackfillRequest::default())
            .await
            .expect("start fenced job");
        assert_eq!(job.job_id, id);
        assert!(matches!(other.admit_change(bucket).await, Err(BackfillError::Conflict(_))));
        assert!(matches!(
            other.start(bucket, BackfillRequest::default()).await,
            Err(BackfillError::AlreadyRunning { .. })
        ));
        assert_eq!(
            read_checkpoint(storage.as_ref(), bucket)
                .await
                .expect("read")
                .expect("checkpoint")
                .checkpoint
                .job_id,
            id
        );
        context.cancel.cancel();
        first.wait_until_idle(bucket).await;
    }

    #[tokio::test]
    async fn concurrent_starts_admit_exactly_one_job() {
        let bucket = "backfill-race";
        let mut context = MockContext::new(20, 1000);
        {
            let ctx = Arc::get_mut(&mut context).expect("unshared");
            ctx.queue_capacity = 1;
            ctx.auto_complete = AtomicBool::new(false);
        }
        let (_, store, runner_a) = runner_with("node-a", bucket, Arc::clone(&context)).await;
        let runner_b = runner_on("node-b", bucket, Arc::clone(&context), Arc::clone(&store));

        let (a, b) = tokio::join!(
            runner_a.start(bucket, BackfillRequest::default()),
            runner_b.start(bucket, BackfillRequest::default())
        );
        let rejected = match (a, b) {
            (Ok(_), Err(rejected)) | (Err(rejected), Ok(_)) => rejected,
            (a, b) => panic!("exactly one node must win: {a:?} / {b:?}"),
        };
        assert!(
            matches!(rejected, BackfillError::AlreadyRunning { .. }),
            "the loser sees the winner's lease: {rejected:?}"
        );
        context.cancel.cancel();
        runner_a.wait_until_idle(bucket).await;
        runner_b.wait_until_idle(bucket).await;
    }

    #[tokio::test]
    async fn recovery_takes_over_an_expired_lease_and_resumes_from_the_cursor() {
        let bucket = "backfill-takeover";
        let context = MockContext::new(2500, 1000);
        let (_, store, runner) = runner_with("node-b", bucket, Arc::clone(&context)).await;

        // A crashed node-a left a running checkpoint: one page done, lease expired.
        let now = OffsetDateTime::now_utc();
        let mut crashed =
            BackfillCheckpoint::new(&BackfillRequest::default(), ts(1_700_000_000), "node-a", now - Duration::from_secs(300));
        crashed.continuation_token = Some("1000".to_string());
        crashed.listed = 1000;
        crashed.enqueued = 1000;
        crashed.pulled = 1000;
        crashed.owner = Some(BackfillOwner {
            node: "node-a".to_string(),
            lease_until: now - Duration::from_secs(120),
        });
        let etag = write_checkpoint(&store, bucket, context.incarnation_id(), &crashed, None)
            .await
            .expect("seed checkpoint");

        // A live lease is left alone.
        let mut live = crashed.clone();
        live.owner = Some(BackfillOwner {
            node: "node-a".to_string(),
            lease_until: now + Duration::from_secs(60),
        });
        live.updated_at = now;
        let etag = write_checkpoint(&store, bucket, context.incarnation_id(), &live, Some(&etag))
            .await
            .expect("live lease");
        assert_eq!(runner.recover_once().await.taken_over, 0, "unexpired lease must not be taken over");
        assert!(!runner.is_running_locally(bucket));
        match runner.start(bucket, BackfillRequest::default()).await {
            Err(BackfillError::AlreadyRunning { owner, .. }) => assert_eq!(owner, "node-a"),
            other => panic!("live lease must reject start, got {other:?}"),
        }

        // Expire it again and recover.
        let mut expired = live.clone();
        expired.owner = Some(BackfillOwner {
            node: "node-a".to_string(),
            lease_until: now - Duration::from_secs(1),
        });
        expired.updated_at = now + Duration::from_millis(1);
        write_checkpoint(&store, bucket, context.incarnation_id(), &expired, Some(&etag))
            .await
            .expect("expire lease");
        let stats = runner.recover_once().await;
        assert_eq!(stats.taken_over, 1);
        runner.wait_until_idle(bucket).await;

        let cp = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint")
            .checkpoint;
        assert_eq!(cp.state, BackfillState::Completed);
        assert_eq!(cp.job_id, crashed.job_id, "the same job continues");
        assert_eq!(cp.owner.as_ref().map(|o| o.node.as_str()), Some("node-b"));
        assert_eq!(cp.listed, 2500, "1000 from before the crash plus 1500 resumed");
        assert_eq!(
            context.list_requests.lock().as_slice(),
            &[Some("1000".to_string()), Some("2000".to_string())],
            "the resumed job lists from the persisted cursor, never from the start"
        );
        assert_eq!(runner.recover_once().await.taken_over, 0, "a finished job is not recovered");
    }

    #[tokio::test]
    async fn recovery_advances_past_historical_failures_but_pins_new_failures() {
        let bucket = "backfill-takeover-failed";
        let mut context = MockContext::new(8, 2);
        {
            let ctx = Arc::get_mut(&mut context).expect("unshared");
            ctx.auto_complete = AtomicBool::new(false);
            ctx.fail_keys.insert("k/00004".to_string());
        }
        let (_, store, runner) = runner_with("node-b", bucket, Arc::clone(&context)).await;
        let crashed_at = OffsetDateTime::now_utc() - Duration::from_secs(300);
        let mut crashed = BackfillCheckpoint::new(&BackfillRequest::default(), ts(1_700_000_000), "node-a", crashed_at);
        crashed.continuation_token = Some("2".to_string());
        crashed.failed = 1;
        crashed.record_failure("local_write", Some("k/00002"), crashed_at);
        write_checkpoint(&store, bucket, context.incarnation_id(), &crashed, None)
            .await
            .expect("seed failed page with an expired lease");

        assert_eq!(runner.recover_once().await.taken_over, 1);
        for (page_start, durable_token, failures) in [(2, "2", 1), (4, "4", 1), (6, "4", 2)] {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if context.pending.lock().len() == 2 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("resumed page enqueued before its reports complete");
            assert_eq!(
                context.pending.lock().iter().map(|(key, _)| key.clone()).collect::<Vec<_>>(),
                vec![format!("k/{page_start:05}"), format!("k/{:05}", page_start + 1)]
            );
            let cp = read_checkpoint(store.as_ref(), bucket)
                .await
                .expect("read persisted page boundary")
                .expect("checkpoint")
                .checkpoint;
            assert_eq!(cp.job_id, crashed.job_id);
            assert_eq!(cp.owner.as_ref().map(|owner| owner.node.as_str()), Some("node-b"));
            assert_eq!(cp.continuation_token.as_deref(), Some(durable_token));
            assert_eq!(cp.failed, failures);
            context.complete_pending();
        }
        runner.wait_until_idle(bucket).await;
        let cp = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read completed checkpoint")
            .expect("checkpoint")
            .checkpoint;
        assert_eq!(cp.state, BackfillState::CompletedWithFailures);
        assert_eq!((cp.pulled, cp.failed), (5, 2));
        assert_eq!(cp.continuation_token.as_deref(), Some("4"));
        assert_eq!(cp.failed_keys, vec![key_hash("k/00002"), key_hash("k/00004")]);
        assert_eq!(
            context.list_requests.lock().as_slice(),
            &[Some("2".to_string()), Some("4".to_string()), Some("6".to_string())]
        );
    }

    #[tokio::test]
    async fn recovery_cancels_a_job_whose_config_changed_and_reclaims_own_node_jobs() {
        let bucket = "backfill-recovery-config";
        let context = MockContext::new(10, 1000);
        let (_, store, runner) = runner_with("node-a", bucket, Arc::clone(&context)).await;
        let now = OffsetDateTime::now_utc();

        // Same node name, unexpired lease: only a restart can produce this.
        let own = BackfillCheckpoint::new(&BackfillRequest::default(), ts(1_700_000_000), "node-a", now);
        let etag = write_checkpoint(&store, bucket, context.incarnation_id(), &own, None)
            .await
            .expect("seed");
        assert_eq!(runner.recover_once().await.taken_over, 1, "own-node running job is reclaimed at once");
        runner.wait_until_idle(bucket).await;
        let cp = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint")
            .checkpoint;
        assert_eq!(cp.state, BackfillState::Completed);
        let _ = etag;

        // Config changed since the (expired) job started: cancelled, not resumed.
        let stored = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint");
        let mut stale = BackfillCheckpoint::new(&BackfillRequest::default(), ts(1_600_000_000), "node-z", now);
        stale.owner = Some(BackfillOwner {
            node: "node-z".to_string(),
            lease_until: now - Duration::from_secs(1),
        });
        write_checkpoint(&store, bucket, context.incarnation_id(), &stale, Some(&stored.etag))
            .await
            .expect("seed stale");
        let stats = runner.recover_once().await;
        assert_eq!((stats.taken_over, stats.cancelled), (0, 1));
        let cp = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint")
            .checkpoint;
        assert_eq!(cp.state, BackfillState::Cancelled);
        assert_eq!(cp.last_error.map(|e| e.class), Some("config_changed".to_string()));
        assert!(!runner.is_running_locally(bucket));
    }

    #[tokio::test]
    async fn remote_cancel_stops_the_owner_at_its_next_save() {
        let bucket = "backfill-remote-cancel";
        let mut context = MockContext::new(3000, 1000);
        {
            let ctx = Arc::get_mut(&mut context).expect("unshared");
            ctx.queue_capacity = 4;
            ctx.auto_complete = AtomicBool::new(false);
        }
        let (_, store, owner) = runner_with("node-a", bucket, Arc::clone(&context)).await;
        let other = runner_on("node-b", bucket, Arc::clone(&context), Arc::clone(&store));
        owner.start(bucket, BackfillRequest::default()).await.expect("start");
        tokio::time::sleep(Duration::from_millis(200)).await;

        let cancelled = other.cancel(bucket).await.expect("remote cancel");
        assert_eq!(cancelled.state, BackfillState::Cancelled);
        // Let the owner's queue drain so it reaches a save and observes the conflict.
        for _ in 0..1000 {
            context.complete_pending();
            if !owner.is_running_locally(bucket) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        owner.wait_until_idle(bucket).await;
        let cp = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read")
            .expect("checkpoint")
            .checkpoint;
        assert_eq!(cp.state, BackfillState::Cancelled, "the owner must not overwrite the remote cancel");
        let keys: BTreeSet<String> = context.enqueued_keys().into_iter().collect();
        assert!(keys.len() < 3000, "the owner stopped before the listing ended");
    }

    #[tokio::test]
    async fn checkpoint_save_failure_retries_on_cadence_not_every_key() {
        let bucket = "backfill-save-retry";
        let context = MockContext::new(1, 10);
        let store = MockBackfillStorage::new();
        let incarnation = store.create_bucket(bucket);
        *context.incarnation_id.lock() = Some(incarnation);
        let storage: Arc<dyn BackfillStorage> = store.clone();
        let checkpoint = BackfillCheckpoint::new(&BackfillRequest::default(), ts(1_700_000_000), "node-a", ts(1_700_000_000));
        let etag = write_checkpoint(&storage, bucket, incarnation, &checkpoint, None)
            .await
            .expect("seed checkpoint");
        let handle = Arc::new(JobHandle {
            job_id: checkpoint.job_id,
            incarnation_id: incarnation,
            cancel: CancellationToken::new(),
            snapshot: Mutex::new(checkpoint.clone()),
            done: watch::channel(false).0,
        });
        let job_context: Arc<dyn BackfillContext> = context.clone();
        let mut job = Job {
            storage: Arc::clone(&storage),
            bucket: bucket.to_string(),
            node: "node-a".to_string(),
            context: job_context,
            handle,
            checkpoint: checkpoint.clone(),
            etag,
            keys_since_save: BACKFILL_SAVE_EVERY_KEYS,
            last_save: Instant::now(),
            outstanding: FuturesUnordered::new(),
        };

        store.set_fail_writes(true);
        let seeded_attempts = store.write_attempts();
        assert!(job.tick(false).await.is_ok(), "a failed checkpoint save is tolerated");
        assert_eq!(store.write_attempts(), seeded_attempts + 1);
        assert_eq!(job.keys_since_save, 0, "a failed save restarts the key cadence");
        assert!(job.last_save.elapsed() < BACKFILL_SAVE_INTERVAL);

        for _ in 0..100 {
            job.keys_since_save += 1;
            assert!(job.tick(false).await.is_ok(), "tick before the next save deadline");
        }
        assert_eq!(
            store.write_attempts(),
            seeded_attempts + 1,
            "a failed save must not be retried on every subsequent key"
        );

        assert!(job.tick(true).await.is_ok(), "a forced page-end save failure is tolerated");
        assert_eq!(store.write_attempts(), seeded_attempts + 2);
        assert_eq!(job.keys_since_save, 0);

        store.set_fail_writes(false);
        job.keys_since_save = BACKFILL_SAVE_EVERY_KEYS;
        assert!(job.tick(false).await.is_ok(), "save succeeds once storage recovers");
        assert_eq!(store.write_attempts(), seeded_attempts + 3);
        assert_eq!(job.keys_since_save, 0);
        let stored = read_checkpoint(storage.as_ref(), bucket)
            .await
            .expect("read checkpoint")
            .expect("checkpoint exists");
        assert_eq!(stored.checkpoint.job_id, checkpoint.job_id);
    }

    #[tokio::test]
    async fn cancel_transitions_paused_backfill_checkpoint_to_cancelled() {
        let bucket = "backfill-cancel-paused";
        let context = MockContext::new(5, 1000);
        let (_, store, runner) = runner_with("node-a", bucket, Arc::clone(&context)).await;
        let mut paused = BackfillCheckpoint::new(&BackfillRequest::default(), ts(1_700_000_000), "node-a", ts(1_700_000_000));
        paused.state = BackfillState::Paused;
        write_checkpoint(&store, bucket, context.incarnation_id(), &paused, None)
            .await
            .expect("seed paused checkpoint");

        let cancelled = runner.cancel(bucket).await.expect("cancelling a paused job must succeed");
        assert_eq!(
            cancelled.state,
            BackfillState::Cancelled,
            "cancel must transition a Paused backfill job to Cancelled"
        );
        let stored = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read cancelled checkpoint")
            .expect("checkpoint exists");
        assert_eq!(stored.checkpoint.state, BackfillState::Cancelled);
    }

    #[tokio::test]
    async fn cancel_run_leaves_a_replacement_checkpoint_untouched() {
        let bucket = "backfill-cancel-run";
        let context = MockContext::new(5, 1000);
        let (mock, store, runner) = runner_with("node-a", bucket, Arc::clone(&context)).await;
        let incarnation = context.incarnation_id();
        let config_at = ts(1_700_000_000);
        let mut original = BackfillCheckpoint::new(&BackfillRequest::default(), config_at, "node-b", config_at);
        original.state = BackfillState::Paused;
        write_checkpoint(&store, bucket, incarnation, &original, None)
            .await
            .expect("seed a job owned by another node");

        assert!(matches!(
            runner
                .cancel_run(bucket, incarnation, original.job_id, ts(1_700_000_001))
                .await,
            Err(BackfillError::Conflict(_))
        ));
        assert!(
            runner
                .cancel_run(bucket, Uuid::new_v4(), original.job_id, config_at)
                .await
                .is_err()
        );
        mock.state
            .config_revisions
            .lock()
            .insert(bucket.to_string(), ts(1_700_000_001));
        assert!(matches!(
            runner.cancel_run(bucket, incarnation, original.job_id, config_at).await,
            Err(BackfillError::Conflict(_))
        ));
        mock.state.config_revisions.lock().insert(bucket.to_string(), config_at);
        assert_eq!(
            runner
                .status(bucket)
                .await
                .expect("read the original run")
                .expect("checkpoint exists")
                .state,
            BackfillState::Paused
        );

        let cancelled = runner
            .cancel_run(bucket, incarnation, original.job_id, config_at)
            .await
            .expect("cancel the bound run");
        let repeated = runner
            .cancel_run(bucket, incarnation, original.job_id, config_at)
            .await
            .expect("retry the same cancellation");
        assert_eq!(cancelled.state, BackfillState::Cancelled);
        assert_eq!(repeated.state, BackfillState::Cancelled);
        assert_eq!(cancelled.updated_at, repeated.updated_at);

        let stored = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read cancelled job")
            .expect("checkpoint exists");
        let mut replacement = BackfillCheckpoint::new(&BackfillRequest::default(), config_at, "node-b", config_at);
        replacement.state = BackfillState::Paused;
        write_checkpoint(&store, bucket, incarnation, &replacement, Some(&stored.etag))
            .await
            .expect("replace the cancelled run");
        assert!(matches!(
            runner.cancel_run(bucket, incarnation, original.job_id, config_at).await,
            Err(BackfillError::NotFound(_))
        ));
        let current = runner
            .status(bucket)
            .await
            .expect("read the replacement run")
            .expect("checkpoint exists");
        assert_eq!(current.job_id, replacement.job_id);
        assert_eq!(current.state, BackfillState::Paused);
    }

    #[tokio::test]
    async fn cancel_run_signals_the_local_job_only_after_the_checkpoint_commits() {
        let bucket = "backfill-cancel-local";
        let mut context = MockContext::new(50, 1000);
        let mock = Arc::get_mut(&mut context).expect("unshared");
        mock.auto_complete.store(false, Ordering::SeqCst);
        let (mock_store, store, runner) = runner_with("node-a", bucket, Arc::clone(&context)).await;
        let active = runner
            .start(bucket, BackfillRequest::default())
            .await
            .expect("start a local run");
        let handle = runner.live_job(bucket).expect("job is local");
        let incarnation = context.incarnation_id();
        assert!(matches!(
            runner
                .cancel_run(bucket, incarnation, Uuid::new_v4(), active.config_updated_at)
                .await,
            Err(BackfillError::NotFound(_))
        ));
        mock_store.set_fail_writes(true);
        assert!(
            runner
                .cancel_run(bucket, incarnation, active.job_id, active.config_updated_at)
                .await
                .is_err(),
            "cancellation must report a checkpoint write failure"
        );
        assert!(!handle.cancel.is_cancelled(), "failed cancellations must leave the job running");

        mock_store.set_fail_writes(false);
        let cancelled = runner
            .cancel_run(bucket, incarnation, active.job_id, active.config_updated_at)
            .await
            .expect("commit cancellation");
        assert_eq!(cancelled.job_id, active.job_id);
        assert_eq!(cancelled.state, BackfillState::Cancelled);
        assert!(handle.cancel.is_cancelled());
        assert_eq!(runner.status(bucket).await.expect("read local status"), Some(cancelled.clone()));
        tokio::time::timeout(Duration::from_secs(5), handle.wait_done())
            .await
            .expect("local worker must stop");
        let persisted = read_checkpoint(store.as_ref(), bucket)
            .await
            .expect("read checkpoint")
            .expect("checkpoint exists");
        assert_eq!(persisted.checkpoint, cancelled, "the owner must preserve the committed cancellation");
    }
}
