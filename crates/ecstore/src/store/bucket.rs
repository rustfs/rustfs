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

use super::*;
#[cfg(test)]
use crate::bucket::metadata::BUCKET_TAGGING_CONFIG;
use crate::bucket::{metadata::BUCKET_TABLE_RESERVED_PREFIX, utils::is_meta_bucketname};
use crate::disk::{
    DiskAPI,
    error::DiskError,
    error_reduce::{BUCKET_OP_IGNORED_ERRS, reduce_write_quorum_errs},
};
use crate::error::{is_err_bucket_not_found, is_err_strict_volume_not_found};
use crate::runtime::sources as runtime_sources;
use crate::set_disk::{BucketInfoQuorum, SetDisks, get_lock_acquire_timeout};
use crate::storage_api_contracts::admin::DiskSetSelector;
use crate::storage_api_contracts::bucket::{BUCKET_LIFECYCLE_LOCK_OBJECT, BucketHandle, BucketKind, SRBucketDeleteOp};
use crate::storage_api_contracts::namespace::NamespaceLocking as _;
use futures::stream::{self, StreamExt};
use rustfs_policy::policy::BucketPolicy;
use std::collections::BTreeMap;
use std::future::Future;
use tracing::Instrument as _;

enum BucketListScope<'a> {
    All,
    Set(DiskSetSelector),
    Rebalance(&'a crate::core::pools::PoolMeta),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManagedBucketRetirementOutcome {
    ActiveInFlight,
    DeferredNotEmpty,
    Completed,
}

/// What a peer that has deleted its own bucket knows about the one to delete here.
struct ReplicatedBucketDeletion {
    /// A bucket of this name that was created later is another one.
    deleted_at: OffsetDateTime,
    /// The deletion must not lose a setting that was made after this time.
    settings_since: Option<OffsetDateTime>,
}

impl ReplicatedBucketDeletion {
    /// Whether the bucket with `metadata` is the one that the deletion is about. `persisted` tells whether the metadata
    /// was read or made up.
    fn applies_to(&self, bucket: &str, metadata: &BucketMetadata, persisted: bool) -> Result<bool> {
        if !persisted {
            return Err(unknown_bucket_generation());
        }
        // Metadata that an early version made up for an existing bucket has the epoch here, and nothing corrects it later.
        // Every creation records its time, so such a bucket is older than the deletion.
        if metadata.created > self.deleted_at {
            return Ok(false);
        }
        if self.settings_since.is_some_and(|since| metadata.has_settings_since(since)) {
            return Err(StorageError::BucketNotEmptyWithDetails {
                bucket: bucket.to_owned(),
                details: "the bucket was given settings after the deletion".to_owned(),
            });
        }
        Ok(true)
    }
}

/// Not a "not found": the peer would take the bucket for deleted then.
fn unknown_bucket_generation() -> Error {
    Error::other("the bucket metadata does not tell whether this is the bucket that the peer has deleted")
}

/// How a bucket deletion ended that did not fail.
enum BucketDeletionOutcome {
    /// Carries the final notification metadata of the bucket if that was asked for.
    Deleted(Option<Arc<BucketMetadata>>),
    /// The name belongs to a later bucket, which stays.
    Superseded,
}

struct ManagedBucketDeleteState {
    store: Arc<ECStore>,
    metadata: metadata_sys::BucketMetadataSys,
    publication: rustfs_lock::NamespaceLockGuard,
    lifecycle: Arc<super::BucketIncarnationFenceGuard>,
    transaction: rustfs_lock::NamespaceLockGuard,
    namespace: Arc<rustfs_lock::NamespaceLockGuard>,
}

struct InitialSettings<'a> {
    incarnation: Uuid,
    lock: Option<&'a ObjectLockConfiguration>,
    quota: Option<&'a crate::bucket::quota::BucketQuota>,
    attempt: &'a crate::object_api::WriteCommitGuard,
}

impl InitialSettings<'_> {
    fn install(&self, meta: &mut BucketMetadata) -> Result<()> {
        if self.incarnation.is_nil() || self.attempt.is_lock_lost() {
            return Err(Error::PreconditionFailed);
        }
        meta.bucket_incarnation_id = self.incarnation;
        if let Some(config) = self.lock {
            meta.object_lock_config_xml = crate::bucket::utils::serialize(config)?;
            meta.object_lock_config_updated_at = meta.created;
            meta.object_lock_config = Some(crate::bucket::utils::deserialize(&meta.object_lock_config_xml)?);
            metadata_sys::object_lock_config_state_from_authoritative_metadata(meta)?;
            if meta.object_lock_config.as_ref() != Some(config) {
                return Err(Error::PreconditionFailed);
            }
        }
        if let Some(quota) = self.quota {
            if !quota.uses_durable_reservations() || quota.quota == Some(0) {
                return Err(Error::PreconditionFailed);
            }
            meta.quota_config_json = serde_json::to_vec(quota).map_err(|_| Error::PreconditionFailed)?;
            meta.quota_config_updated_at = meta.created;
            meta.quota_config = Some(serde_json::from_slice(&meta.quota_config_json).map_err(|_| Error::PreconditionFailed)?);
            if meta.quota_config.as_ref() != Some(quota) {
                return Err(Error::PreconditionFailed);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
type ManagedDeleteCleanupPause = (tokio::sync::oneshot::Sender<()>, tokio::sync::oneshot::Receiver<()>);

#[cfg(test)]
static MANAGED_DELETE_CLEANUP_PAUSES: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, ManagedDeleteCleanupPause>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

#[cfg(test)]
struct ManagedDeleteCleanupPauseGuard(String);

#[cfg(test)]
impl Drop for ManagedDeleteCleanupPauseGuard {
    fn drop(&mut self) {
        MANAGED_DELETE_CLEANUP_PAUSES
            .lock()
            .expect("managed delete pause mutex")
            .remove(&self.0);
    }
}

#[cfg(test)]
fn pause_managed_delete_cleanup(
    bucket: &str,
) -> (
    ManagedDeleteCleanupPauseGuard,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (arrived_tx, arrived_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    assert!(
        MANAGED_DELETE_CLEANUP_PAUSES
            .lock()
            .expect("managed delete pause mutex")
            .insert(bucket.to_owned(), (arrived_tx, release_rx))
            .is_none()
    );
    (ManagedDeleteCleanupPauseGuard(bucket.to_owned()), arrived_rx, release_tx)
}

#[cfg(test)]
async fn await_managed_delete_cleanup_pause(bucket: &str) {
    let pause = MANAGED_DELETE_CLEANUP_PAUSES
        .lock()
        .expect("managed delete pause mutex")
        .remove(bucket);
    if let Some((arrived, release)) = pause {
        let _ = arrived.send(());
        let _ = release.await;
    }
}

const DELETED_BUCKETS_PREFIX: &str = ".deleted";
const SCANNER_BUCKET_LIST_SET_CONCURRENCY: usize = 4;
const EVENT_BUCKET_DELETE_BLOCKED: &str = "bucket_delete_blocked";
const EVENT_BUCKET_DELETE_ROLLBACK_FAILED: &str = "bucket_delete_rollback_failed";

#[cfg(any(test, feature = "test-util"))]
static FAIL_BEFORE_BUCKET_PUBLICATION: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashSet::new()));

#[cfg(any(test, feature = "test-util"))]
pub(crate) fn fail_next_bucket_creation_after_intent(bucket: &str) {
    FAIL_BEFORE_BUCKET_PUBLICATION
        .lock()
        .expect("creation fault mutex")
        .insert(bucket.to_owned());
}

#[cfg(test)]
#[derive(Clone, Copy, Eq, Hash, PartialEq)]
pub(crate) enum BucketCreationPausePoint {
    AfterIntentPersistence,
    BeforeRetryPublication,
    BeforeRollbackPhysicalDeletion,
    BeforeRollbackMetadataCleanup,
}

#[cfg(test)]
struct BucketCreationPause {
    entered: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
}

#[cfg(test)]
static BUCKET_CREATION_PAUSES: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<(String, BucketCreationPausePoint), BucketCreationPause>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

#[cfg(test)]
pub(crate) struct BucketCreationPauseGuard {
    bucket: String,
    point: BucketCreationPausePoint,
}

#[cfg(test)]
impl Drop for BucketCreationPauseGuard {
    fn drop(&mut self) {
        BUCKET_CREATION_PAUSES
            .lock()
            .expect("creation pause mutex")
            .remove(&(self.bucket.clone(), self.point));
    }
}

#[cfg(test)]
pub(crate) fn pause_next_bucket_creation(
    bucket: &str,
    point: BucketCreationPausePoint,
) -> (
    BucketCreationPauseGuard,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    BUCKET_CREATION_PAUSES.lock().expect("creation pause mutex").insert(
        (bucket.to_owned(), point),
        BucketCreationPause {
            entered: entered_tx,
            release: release_rx,
        },
    );
    (
        BucketCreationPauseGuard {
            bucket: bucket.to_owned(),
            point,
        },
        entered_rx,
        release_tx,
    )
}

#[cfg(test)]
async fn pause_bucket_creation(bucket: &str, point: BucketCreationPausePoint) {
    let pause = BUCKET_CREATION_PAUSES
        .lock()
        .expect("creation pause mutex")
        .remove(&(bucket.to_owned(), point));
    if let Some(pause) = pause {
        let _ = pause.entered.send(());
        let _ = pause.release.await;
    }
}

fn orphaned_creation_requires_recovery(generation: Uuid) -> StorageError {
    StorageError::InvalidArgument(
        "CreateBucket".to_string(),
        "bucket".to_string(),
        format!("orphaned bucket generation {generation} requires administrator recovery before recreation"),
    )
}

fn creation_intent_lock_lost(bucket: &str) -> StorageError {
    Error::other(format!("bucket metadata creation intent lock was lost: {bucket}"))
}

/// Record why `DeleteBucket` refused, and at a level that matches who can act
/// on it.
///
/// `DeleteBucket` answers from a raw per-disk residue scan, not from a listing,
/// so the server can refuse for a reason the client has no way to observe: the
/// caller drained every version the S3 API will show and still gets
/// `BucketNotEmpty`, with nothing to go on. This event is the only record of
/// which residue blocked it and where — and it used to be emitted at `debug`,
/// below both the `error` default log level and the `info` the CI s3-tests lane
/// runs at, so in practice it was never written down. An intermittent
/// `BucketNotEmpty` in that lane left a server log with no trace of the refusal
/// at all, which is not a diagnosable state.
///
/// A blocker the client can still see and delete is ordinary — the 409 already
/// says everything useful — so it stays at `warn`. Residue the client cannot
/// reach through the API is a server-side integrity problem and is reported at
/// `error`, which is what makes it survive a default deployment's filter.
fn record_bucket_delete_blocker(bucket: &str, kind: BucketDeleteBlockerKind, residue: &BucketMetadataLessResidue) {
    metrics::counter!("rustfs_bucket_delete_blockers_total", "kind" => kind.as_str()).increment(1);
    if kind.is_client_visible() {
        warn!(
            event = EVENT_BUCKET_DELETE_BLOCKED,
            component = "ecstore",
            subsystem = "bucket",
            bucket,
            blocker = kind.as_str(),
            files = residue.files,
            uuid_data_dirs = residue.uuid_data_dirs,
            entries_scanned = residue.entries_scanned,
            diagnostic_bytes_read = residue.diagnostic_bytes_read,
            diagnostic_truncated = residue.diagnostic_truncated,
            sample = residue.sample.as_deref().unwrap_or("<none>"),
            "Bucket deletion was blocked by durable local state"
        );
        return;
    }

    error!(
        event = EVENT_BUCKET_DELETE_BLOCKED,
        component = "ecstore",
        subsystem = "bucket",
        bucket,
        blocker = kind.as_str(),
        files = residue.files,
        uuid_data_dirs = residue.uuid_data_dirs,
        entries_scanned = residue.entries_scanned,
        diagnostic_bytes_read = residue.diagnostic_bytes_read,
        diagnostic_truncated = residue.diagnostic_truncated,
        sample = residue.sample.as_deref().unwrap_or("<none>"),
        "Bucket deletion was blocked by residue the client cannot reach through the S3 API"
    );
}

fn bucket_list_set_concurrency(set_count: usize, max_concurrency: usize) -> usize {
    set_count.clamp(1, max_concurrency.max(1))
}

fn should_override_created_from_metadata(created: OffsetDateTime) -> bool {
    created != OffsetDateTime::UNIX_EPOCH
}

fn validate_table_bucket_delete_allowed(
    bucket: &str,
    table_bucket_enabled: bool,
    table_catalog_metadata_exists: bool,
) -> Result<()> {
    if table_bucket_enabled && table_catalog_metadata_exists {
        return Err(StorageError::BucketNotEmpty(bucket.to_string()));
    }

    Ok(())
}

async fn table_catalog_metadata_exists(ctx: &crate::runtime::instance::InstanceContext, bucket: &str) -> Result<bool> {
    let local_disks = runtime_sources::local_disks_in(ctx).await;
    for disk in local_disks.iter() {
        let Some(bucket_path) = disk.get_bucket_path_for_io_if_local(bucket) else {
            continue;
        };
        let catalog_path = bucket_path?.join(BUCKET_TABLE_RESERVED_PREFIX);
        if has_xlmeta_files(&catalog_path).await? {
            return Ok(true);
        }
    }

    Ok(false)
}

async fn validate_table_bucket_delete_guard(ctx: &crate::runtime::instance::InstanceContext, bucket: &str) -> Result<()> {
    let table_bucket_enabled = table_bucket_enabled_in(ctx, bucket).await?;
    if table_bucket_enabled {
        validate_table_bucket_delete_allowed(bucket, true, table_catalog_metadata_exists(ctx, bucket).await?)?;
    }

    Ok(())
}

async fn table_bucket_enabled_in(ctx: &crate::runtime::instance::InstanceContext, bucket: &str) -> Result<bool> {
    match metadata_sys::get_in(ctx, bucket).await {
        Ok(metadata) => Ok(metadata.table_bucket_enabled()),
        // A live bucket may be absent from the metadata cache during lazy
        // startup. Re-read persisted metadata before deciding that it is an
        // ordinary bucket; an actual metadata backend failure must never turn
        // a protected-bucket check into a best-effort operation.
        Err(Error::ConfigNotFound) => {
            let (metadata, persisted) = metadata_sys::get_config_from_disk_with_presence_in(ctx, bucket).await?;
            Ok(persisted && metadata.table_bucket_enabled())
        }
        Err(err) => Err(err),
    }
}

fn bucket_delete_metadata_cleanup_prefixes(bucket: &str) -> Vec<String> {
    use crate::bucket::metadata::*;

    let mut prefixes = vec![table_bucket_catalog_metadata_prefix(bucket)];
    let root = format!("{BUCKET_META_PREFIX}/{bucket}");
    if bucket != crate::disk::HEAL_REPLACEMENT_RECOVERY_DIR {
        // Remove `.metadata.bin` before the directory-wide sweep removes
        // `.bucket-incarnation`, so an interrupted cleanup leaves either an
        // authoritative sidecar-only remnant or complete absence.
        prefixes.push(format!("{root}/{BUCKET_METADATA_FILE}"));
        prefixes.push(root);
        return prefixes;
    }

    // This valid user bucket shares its metadata directory with raw drive
    // replacement intents, seals and recovery proofs. Delete only bucket-owned
    // paths, including legacy standalone configuration, never the shared root.
    // S3 objects live in the separate user volume; configuration APIs write the
    // aggregate metadata file, so clients cannot populate arbitrary siblings.
    prefixes.extend(
        [
            BUCKET_METADATA_FILE,
            metadata_sys::HOURLY_LIFECYCLE_CONFIG_PREFIX,
            BUCKET_POLICY_CONFIG,
            BUCKET_QUOTA_CONFIG_FILE,
            BUCKET_TARGETS_FILE,
            BUCKET_ACL_CONFIG,
            BUCKET_TABLE_CONFIG,
            BUCKET_DURABILITY_CONFIG,
            BUCKET_ON_DEMAND_MIGRATION_CONFIG,
            ".replication",
            "integrity-jobs",
            crate::data_usage::DATA_USAGE_CACHE_NAME,
        ]
        .into_iter()
        .chain(XML_BUCKET_CONFIG_FILES)
        .chain([BUCKET_INCARNATION_FILE])
        .map(|file| format!("{root}/{file}")),
    );
    prefixes
}

fn bucket_deleted_marker_prefix(bucket: &str) -> String {
    format!("{BUCKET_META_PREFIX}/{DELETED_BUCKETS_PREFIX}/{bucket}")
}

fn bucket_deleted_marker_volume(bucket: &str) -> String {
    format!("{RUSTFS_META_BUCKET}/{}", bucket_deleted_marker_prefix(bucket))
}

// Box the child before constructing either lease wrapper. Keeping F inline in
// nested select futures multiplies poll-frame temporaries along DELETE -> quota
// cleanup -> metadata GET. This boundary must not inline back into that chain.
#[inline(never)]
pub(crate) fn await_bucket_namespace_operation<'a, T: Send + 'a, F>(
    guard: Option<&'a rustfs_lock::NamespaceLockGuard>,
    bucket: &'a str,
    operation: &'static str,
    future: F,
) -> std::pin::Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>
where
    F: Future<Output = Result<T>> + Send + 'a,
{
    let future: std::pin::Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>> = Box::pin(future);
    Box::pin(async move {
        let Some(guard) = guard else {
            return future.await;
        };
        if guard.is_lock_lost() {
            return Err(StorageError::other(format!(
                "bucket namespace lock was lost before {operation}: {bucket}"
            )));
        }
        tokio::select! {
            biased;
            _ = guard.lock_lost_notified() => Err(StorageError::other(format!(
                "bucket namespace lock was lost during {operation}: {bucket}"
            ))),
            result = future => result,
        }
    })
}

fn await_bucket_lifecycle_operation<'a, T: Send + 'a, F>(
    lifecycle_guard: Option<&'a rustfs_lock::NamespaceLockGuard>,
    namespace_guard: Option<&'a rustfs_lock::NamespaceLockGuard>,
    bucket: &'a str,
    operation: &'static str,
    future: F,
) -> std::pin::Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>
where
    F: Future<Output = Result<T>> + Send + 'a,
{
    await_bucket_namespace_operation(
        lifecycle_guard,
        bucket,
        operation,
        await_bucket_namespace_operation(namespace_guard, bucket, operation, future),
    )
}

// A prefix sweep does not take each moved object's lock. Stop dispatch on
// loss of the corresponding lifecycle or catalog grant, including a local
// force-unlock. Disabled locks have no grant and cannot admit a mover.
async fn await_metadata_cleanup_lease(
    guard: Option<&rustfs_lock::NamespaceLockGuard>,
    cleanup: impl Future<Output = Result<()>>,
) -> Result<()> {
    let Some(signal) = guard.and_then(crate::core::pools::decommission_lock_lost_signal) else {
        return cleanup.await;
    };
    tokio::select! {
        biased;
        _ = signal.notified() => Err(StorageError::SlowDown),
        result = cleanup => result,
    }
}

fn bucket_recovery_lock_unavailable(bucket: &str, object: &str) -> StorageError {
    StorageError::namespace_lock_unavailable("write", bucket, object)
}

async fn await_orphan_bucket_recovery<T, F>(
    bucket: &str,
    publication_guard: &rustfs_lock::NamespaceLockGuard,
    lifecycle_guard: &rustfs_lock::NamespaceLockGuard,
    metadata_guard: &rustfs_lock::NamespaceLockGuard,
    namespace_guard: &rustfs_lock::NamespaceLockGuard,
    future: F,
) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    let metadata_lock_object = crate::bucket::metadata_sys::bucket_metadata_transaction_lock_key(bucket);
    for ((lock_bucket, lock_object), guard) in [
        (
            (bucket, rustfs_common::table_catalog::TABLE_BUCKET_PUBLICATION_LOCK_PATH),
            publication_guard,
        ),
        ((bucket, BUCKET_LIFECYCLE_LOCK_OBJECT), lifecycle_guard),
        ((RUSTFS_META_BUCKET, metadata_lock_object.as_str()), metadata_guard),
        ((bucket, bucket), namespace_guard),
    ] {
        if guard.is_lock_lost() {
            return Err(bucket_recovery_lock_unavailable(lock_bucket, lock_object));
        }
    }

    tokio::select! {
        biased;
        _ = publication_guard.lock_lost_notified() => Err(bucket_recovery_lock_unavailable(bucket, rustfs_common::table_catalog::TABLE_BUCKET_PUBLICATION_LOCK_PATH)),
        _ = lifecycle_guard.lock_lost_notified() => Err(bucket_recovery_lock_unavailable(bucket, BUCKET_LIFECYCLE_LOCK_OBJECT)),
        _ = metadata_guard.lock_lost_notified() => Err(bucket_recovery_lock_unavailable(RUSTFS_META_BUCKET, &metadata_lock_object)),
        _ = namespace_guard.lock_lost_notified() => Err(bucket_recovery_lock_unavailable(bucket, bucket)),
        result = future => result,
    }
}

async fn run_bucket_usage_cleanup<F>(guard: Option<&rustfs_lock::NamespaceLockGuard>, bucket: &str, future: F) -> Result<()>
where
    F: Future<Output = Result<()>> + Send,
{
    await_bucket_namespace_operation(guard, bucket, "bucket usage cleanup", future).await
}

async fn run_physical_bucket_deletion<F>(guard: Option<&rustfs_lock::NamespaceLockGuard>, bucket: &str, future: F) -> Result<()>
where
    F: Future<Output = Result<()>> + Send,
{
    // Fence before polling deletion: the physical namespace may become
    // invisible at any await point inside the storage operation.
    list_objects::observe_scanner_namespace_mutations(bucket, 1);
    await_bucket_namespace_operation(guard, bucket, "physical bucket deletion", future).await
}

async fn inspect_bucket_delete_local_blocker(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
    budget: &mut BucketDeleteDiagnosticBudget,
) -> Result<Option<(BucketDeleteBlockerKind, BucketMetadataLessResidue, StorageError)>> {
    let local_disks = runtime_sources::local_disks_in(ctx).await;
    let mut residue = BucketMetadataLessResidue::default();

    for disk in local_disks.iter() {
        let Some(bucket_path) = disk.get_bucket_path_for_io_if_local(bucket) else {
            continue;
        };
        let scan = scan_metadata_less_residue_with_budget(&bucket_path?, budget).await?;
        if scan.xlmeta_found {
            let kind = scan.xlmeta_blocker.unwrap_or(BucketDeleteBlockerKind::UnknownXlMeta);
            return Ok(Some((kind, scan, StorageError::BucketNotEmpty(bucket.to_string()))));
        }
        residue.files = residue.files.saturating_add(scan.files);
        residue.uuid_data_dirs = residue.uuid_data_dirs.saturating_add(scan.uuid_data_dirs);
        residue.entries_scanned = residue.entries_scanned.saturating_add(scan.entries_scanned);
        residue.diagnostic_bytes_read = residue.diagnostic_bytes_read.saturating_add(scan.diagnostic_bytes_read);
        if residue.sample.is_none() {
            residue.sample = scan.sample.clone();
        }
        if scan.diagnostic_truncated {
            residue.diagnostic_truncated = true;
            if residue.files == 0 {
                // A zero-evidence timeout is inconclusive. Preflight still uses
                // non-recursive `force_if_empty`; post-failure keeps the physical error.
                return Ok(None);
            }
            let err = StorageError::BucketNotEmptyWithDetails {
                bucket: bucket.to_string(),
                details: residue.describe(),
            };
            return Ok(Some((BucketDeleteBlockerKind::DiagnosticBudgetExceeded, residue, err)));
        }
    }

    if residue.has_residue_without_xlmeta() {
        let err = StorageError::BucketNotEmptyWithDetails {
            bucket: bucket.to_string(),
            details: residue.describe(),
        };
        return Ok(Some((BucketDeleteBlockerKind::OrphanDirectory, residue, err)));
    }

    Ok(None)
}

async fn bucket_delete_local_blocker(
    ctx: &crate::runtime::instance::InstanceContext,
    bucket: &str,
    budget: &mut BucketDeleteDiagnosticBudget,
) -> Result<Option<StorageError>> {
    if let Some((kind, residue, err)) = inspect_bucket_delete_local_blocker(ctx, bucket, budget).await? {
        record_bucket_delete_blocker(bucket, kind, &residue);
        return Ok(Some(err));
    }
    Ok(None)
}

// Keep the large `handle_make_bucket_inner` state machine out of unoptimized
// caller poll frames when both `live_store()` and `self` branches are present.
#[inline(never)]
fn box_make_bucket_future<'a, F: std::future::Future + Send + 'a>(
    make_future: impl FnOnce() -> F,
) -> futures::future::BoxFuture<'a, F::Output> {
    Box::pin(make_future())
}

impl ECStore {
    /// Fail the next real creation of this bucket after persisting its intent.
    #[cfg(any(test, feature = "test-util"))]
    pub fn fail_next_bucket_creation_after_intent_for_test(&self, bucket: &str) {
        fail_next_bucket_creation_after_intent(bucket);
    }

    /// Run a multi-step storage mutation on the instance task tracker so its
    /// caller may stop waiting without releasing guards before the mutation
    /// finishes.
    pub async fn run_detached_mutation<F>(&self, mutation: F) -> Result<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.ctx
            .run_detached_mutation(mutation)
            .await
            .map_err(|error| StorageError::other_with_context("detached ECStore mutation failed", error))
    }

    fn bucket_sets(&self) -> impl Iterator<Item = (usize, usize, Arc<crate::set_disk::SetDisks>)> + '_ {
        self.pools.iter().flat_map(|pool| {
            pool.disk_set
                .iter()
                .map(|set| (set.pool_index, set.set_index, Arc::clone(set)))
        })
    }

    #[inline]
    pub(super) fn bucket_sets_concurrency_limit(set_count: usize) -> Option<usize> {
        if set_count > 64 {
            // On ultra-wide topologies (e.g. 256 sets x 16 drives = 4,096 drives),
            // cap concurrent set fanout to 16 sets (~256 RPCs, <=1 RPC/peer) to avoid
            // HTTP/2 stream saturation during concurrent CreateBucket/DeleteBucket bursts.
            Some(16)
        } else if set_count > 32 {
            Some(32)
        } else {
            None
        }
    }

    pub(super) async fn ensure_bucket_volume_absent_on_all_sets(&self, bucket: &str) -> Result<()> {
        let sets: Vec<_> = self.bucket_sets().map(|(_, _, set)| set).collect();
        if sets.is_empty() {
            return Err(StorageError::ErasureReadQuorum);
        }
        let results = if let Some(limit) = Self::bucket_sets_concurrency_limit(sets.len()) {
            stream::iter(
                sets.into_iter()
                    .map(|set| async move { set.ensure_bucket_volume_absent_on_every_disk(bucket).await }),
            )
            .buffer_unordered(limit)
            .collect::<Vec<_>>()
            .await
        } else {
            join_all(sets.iter().map(|set| set.ensure_bucket_volume_absent_on_every_disk(bucket))).await
        };
        for result in results {
            result?;
        }
        Ok(())
    }

    async fn native_creation_witnesses(&self, bucket: &str) -> Option<Vec<crate::disk::os::NativeBucketCreationWitness>> {
        let mut witnesses = Vec::new();
        for (_, _, set) in self.bucket_sets() {
            let disks = set.disks.read().await.clone();
            if disks.is_empty() {
                return None;
            }
            for disk in disks {
                let disk = disk?;
                if !matches!(disk.stat_volume(bucket).await, Err(DiskError::VolumeNotFound)) {
                    return None;
                }
                witnesses.push(disk.bucket_creation_witness(bucket).await.ok()??);
            }
        }
        crate::disk::os::validate_native_creation_witnesses(&witnesses).then_some(witnesses)
    }

    async fn grant_native_pending_creation<F>(
        &self,
        bucket: &str,
        opts: &MakeBucketOptions,
        metadata: &BucketMetadata,
        before: &[crate::disk::os::NativeBucketCreationWitness],
        fences_valid: F,
    ) -> Option<()>
    where
        F: Fn() -> bool + Send,
    {
        let after = self.native_creation_witnesses(bucket).await?;
        if before.len() != after.len() || !before.iter().zip(&after).all(|(old, current)| old.matches(current)) {
            return None;
        }
        let (persisted, present) = metadata_sys::get_config_from_disk_with_presence_in(&self.ctx, bucket)
            .await
            .ok()?;
        let mut expected = metadata.clone();
        expected.bucket_creation_committed = false;
        expected.bucket_creation_commit_record_present = true;
        expected.bucket_incarnation_sidecar = true;
        expected.default_timestamps();
        let intent = persisted.marshal_msg().ok()?;
        if !present
            || persisted.bucket_creation_committed
            || !persisted.bucket_incarnation_sidecar
            || intent != expected.marshal_msg().ok()?
        {
            return None;
        }
        let sys = metadata_sys::require_bucket_metadata_sys_in(&self.ctx).ok()?;
        let sys = sys.read().await.clone();
        if !fences_valid() || !crate::disk::os::validate_native_creation_witnesses(&after) {
            return None;
        }
        sys.grant_pending_bucket_creation(
            bucket,
            metadata_sys::PendingBucketCreationProof {
                generation: persisted.bucket_incarnation_id,
                intent,
                versioning_requested: opts.versioning_enabled,
                witnesses: after,
            },
        )
        .await;
        Some(())
    }

    async fn continue_native_bucket_creation<F>(
        &self,
        bucket: &str,
        opts: &MakeBucketOptions,
        metadata: &BucketMetadata,
        publication_started: &mut bool,
        fences_valid: F,
    ) -> Result<()>
    where
        F: Fn() -> bool + Send,
    {
        let sys = metadata_sys::require_bucket_metadata_sys_in(&self.ctx)?;
        let sys = sys.read().await.clone();
        let sets: Vec<_> = self.bucket_sets().map(|(_, _, set)| set).collect();
        let mut inventories = Vec::with_capacity(sets.len());
        for set in &sets {
            inventories.push(set.disks.read().await);
        }
        if inventories.is_empty() || inventories.iter().any(|disks| disks.is_empty()) {
            return Err(orphaned_creation_requires_recovery(metadata.bucket_incarnation_id));
        }
        let mut witnesses = Vec::new();
        for disks in &inventories {
            for disk in disks.iter() {
                let Some(disk) = disk else {
                    return Err(orphaned_creation_requires_recovery(metadata.bucket_incarnation_id));
                };
                match disk.stat_volume(bucket).await {
                    Err(DiskError::VolumeNotFound) => {}
                    Ok(_) => {
                        return Err(StorageError::InvalidArgument(
                            "CreateBucket".to_owned(),
                            "bucket".to_owned(),
                            "an old bucket volume remains on disk; administrator recovery refused".to_owned(),
                        ));
                    }
                    Err(error) => return Err(error.into()),
                }
                let Some(witness) = disk.bucket_creation_witness(bucket).await? else {
                    return Err(orphaned_creation_requires_recovery(metadata.bucket_incarnation_id));
                };
                witnesses.push(witness);
            }
        }
        if !fences_valid() {
            return Err(creation_intent_lock_lost(bucket));
        }
        if !sys.consume_pending_bucket_creation(bucket, metadata, &witnesses).await? {
            return Err(orphaned_creation_requires_recovery(metadata.bucket_incarnation_id));
        }
        if !fences_valid() {
            return Err(creation_intent_lock_lost(bucket));
        }

        *publication_started = true;
        // Use the verified handles, retaining inventory locks through fanout.
        // Calling set.make_bucket here would recursively read the same locks.
        let results = futures::future::join_all(inventories.iter().map(|disks| async move {
            let results = futures::future::join_all(disks.iter().map(|disk| async move {
                match disk {
                    Some(disk) => match disk.make_volume(bucket).await {
                        Ok(()) => Ok(()),
                        Err(err) if opts.force_create && matches!(err, DiskError::VolumeExists) => Ok(()),
                        Err(err) => Err(err),
                    },
                    None => Err(DiskError::DiskNotFound),
                }
            }))
            .await;
            let errs = results
                .into_iter()
                .map(|result| result.err())
                .collect::<Vec<Option<DiskError>>>();
            match reduce_write_quorum_errs(&errs, BUCKET_OP_IGNORED_ERRS, (disks.len() / 2) + 1) {
                Some(err) => Err(err.into()),
                None => Ok(()),
            }
        }))
        .await;
        let mut bucket_exists_error = None;
        let mut first_hard_error = None;
        for result in results {
            let Err(err) = result else {
                continue;
            };
            if matches!(err, StorageError::VolumeExists) || is_err_bucket_exists(&err) {
                if bucket_exists_error.is_none() {
                    bucket_exists_error = Some(err);
                }
            } else if first_hard_error.is_none() {
                first_hard_error = Some(err);
            }
        }
        match first_hard_error.or(bucket_exists_error) {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// Check an unbound replacement candidate without creating, retiring or
    /// deleting a bucket. An absent name or empty minority is safe to omit
    /// only when no set has a readable namespace and no metadata is published.
    ///
    /// # Errors
    /// Propagates incomplete topology, disk, metadata and transaction failures.
    pub fn is_empty_replacement_bucket_remnant<'a>(&'a self, bucket: &'a str) -> futures::future::BoxFuture<'a, Result<bool>> {
        use crate::bucket::metadata::{BUCKET_INCARNATION_FILE, BUCKET_METADATA_FILE};

        Box::pin(async move {
            if self.pools.is_empty()
                || self
                    .pools
                    .iter()
                    .any(|pool| pool.disk_set.is_empty() || pool.disk_set.len() != pool.set_count)
            {
                return Err(Error::ErasureReadQuorum);
            }
            // As in bucket creation, take the metadata transaction before the
            // object locks. Recheck both the sidecar and legacy metadata inside
            // the same transaction as the volume probes to fence recreation.
            let transaction = metadata_sys::acquire_bucket_metadata_transaction_read_lock_in(&self.ctx, bucket).await?;
            for file in [BUCKET_INCARNATION_FILE, BUCKET_METADATA_FILE] {
                let path = format!("{BUCKET_META_PREFIX}/{bucket}/{file}");
                match self
                    .handle_get_object_info(RUSTFS_META_BUCKET, &path, &ObjectOptions::default())
                    .await
                {
                    Ok(_) => return Ok(false),
                    Err(Error::FileNotFound | Error::ObjectNotFound(_, _)) => {}
                    Err(err) => return Err(err),
                }
            }
            let mut checks = stream::iter(
                self.bucket_sets()
                    .map(|(_, _, set)| async move { set.has_only_empty_subquorum_volumes(bucket).await }),
            )
            .buffer_unordered(SCANNER_BUCKET_LIST_SET_CONCURRENCY);
            while let Some(check) = checks.next().await {
                if !check? {
                    return Ok(false);
                }
            }
            if transaction.is_lock_lost() {
                return Err(Error::PreconditionFailed);
            }
            Ok(true)
        })
    }

    /// Return whether an old bucket generation has a durable retirement record.
    /// A live matching incarnation is never considered retired, even if a stale
    /// record exists from a previous generation.
    pub fn is_bucket_incarnation_retired<'a>(
        &'a self,
        bucket: &'a str,
        expected: Uuid,
    ) -> futures::future::BoxFuture<'a, Result<bool>> {
        self.check_bucket_retirement(bucket, expected, false)
    }

    /// Vector maintenance can discard a saved cursor after physical retirement even
    /// if cleanup stopped between removing the metadata and removing the sidecar.
    /// Recovery and Heal must keep using the stricter `is_bucket_incarnation_retired`.
    pub fn is_vector_bucket_retired_for_maintenance<'a>(
        &'a self,
        bucket: &'a str,
        expected: Uuid,
    ) -> futures::future::BoxFuture<'a, Result<bool>> {
        self.check_bucket_retirement(bucket, expected, true)
    }

    fn check_bucket_retirement<'a>(
        &'a self,
        bucket: &'a str,
        expected: Uuid,
        allow_sidecar_remnant: bool,
    ) -> futures::future::BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            if expected.is_nil() {
                return Ok(false);
            }
            let retirement_store = metadata_sys::object_store_if_initialized_in(&self.ctx).await.ok_or_else(|| {
                StorageError::InsufficientReadQuorum(RUSTFS_META_BUCKET.to_string(), "bucket-retirements".to_string())
            })?;
            let matching_sidecar =
                crate::bucket::metadata::load_bucket_incarnation(retirement_store.clone(), bucket).await? == Some(expected);
            if matching_sidecar && !allow_sidecar_remnant {
                return Ok(false);
            }
            let retired = crate::bucket::retirement::is_retired(retirement_store.clone(), bucket, expected).await?;
            if !retired || !matching_sidecar {
                return Ok(retired);
            }

            retirement_store.vector_bucket_metadata_absent(bucket).await
        })
    }

    async fn vector_bucket_metadata_absent(&self, bucket: &str) -> Result<bool> {
        // An ordinary read can report NotFound with only one disk responding.
        // Require the same proof of absence across all pools as replication fallback.
        let path = format!("{BUCKET_META_PREFIX}/{bucket}/{}", crate::bucket::metadata::BUCKET_METADATA_FILE);
        match self
            .get_object_info_for_replication_proxy(RUSTFS_META_BUCKET, &path, &ObjectOptions::default())
            .await
        {
            Ok(_) => Ok(false),
            Err(Error::FileNotFound | Error::ObjectNotFound(_, _)) => Ok(true),
            Err(err) => Err(err),
        }
    }

    /// Reconcile bucket metadata after an operator removed all physical volume
    /// directories. The expected generation, all-disk absence proof and durable
    /// retirement record make retries safe after partial metadata cleanup.
    pub fn recover_orphaned_bucket<'a>(&'a self, bucket: &'a str, expected: Uuid) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.recover_orphaned_bucket_inner(bucket, expected).boxed().await })
    }

    async fn recover_orphaned_bucket_inner(&self, bucket: &str, expected: Uuid) -> Result<()> {
        if let Err(error) = check_valid_bucket_name_strict(bucket) {
            return Err(StorageError::BucketNameInvalid(error.to_string()));
        }
        if is_meta_bucketname(bucket) || expected.is_nil() {
            return Err(StorageError::InvalidArgument(
                "RecoverOrphanedBucket".to_string(),
                "bucket".to_string(),
                "a user bucket and non-nil incarnation are required".to_string(),
            ));
        }

        // Lock order matches bucket deletion: publication -> lifecycle ->
        // metadata transaction -> exact namespace.
        let publication_guard = self.acquire_bucket_publication_write_lock(bucket).await?;
        let lifecycle_guard = self.acquire_bucket_lifecycle_write_lock(bucket).await?;
        let metadata_guard = metadata_sys::acquire_bucket_metadata_transaction_lock_in(&self.ctx, bucket).await?;
        let ns_lock = self.new_ns_lock(bucket, bucket).await?;
        let ns_guard = ns_lock
            .get_write_lock(get_lock_acquire_timeout())
            .await
            .map_err(|error| match error {
                rustfs_lock::LockError::QuorumNotReached { required, achieved } => StorageError::NamespaceLockQuorumUnavailable {
                    mode: "write",
                    bucket: bucket.to_string(),
                    object: bucket.to_string(),
                    required,
                    achieved,
                },
                other => StorageError::Lock(other),
            })?;
        let ns_guard = Arc::new(ns_guard);

        let recover = async {
            self.ensure_bucket_volume_absent_on_all_sets(bucket).await?;
            let retirement_store = metadata_sys::object_store_if_initialized_in(&self.ctx).await.ok_or_else(|| {
                StorageError::InsufficientReadQuorum(RUSTFS_META_BUCKET.to_string(), "bucket-retirements".to_string())
            })?;
            let current_incarnation = crate::bucket::metadata::load_bucket_incarnation(retirement_store.clone(), bucket).await?;
            if current_incarnation.is_some_and(|current| current != expected) {
                return Err(StorageError::PreconditionFailed);
            }

            let retired = crate::bucket::retirement::is_retired(retirement_store.clone(), bucket, expected).await?;
            if current_incarnation.is_none() && !retired {
                return Err(StorageError::PreconditionFailed);
            }
            if !retired {
                let mut record_opts = ObjectOptions {
                    max_parity: true,
                    ..Default::default()
                };
                record_opts.add_bucket_lifecycle_lock_guard(&lifecycle_guard);
                record_opts.add_namespace_lock_guard(&ns_guard);
                let publish_retirement =
                    crate::bucket::retirement::commit_retirement(retirement_store.clone(), bucket, expected, &record_opts)
                        .boxed();
                publish_retirement.await?;
            }

            crate::bucket::quota::reservation::cleanup_retired_bucket_ledger(retirement_store.clone(), bucket, expected).await?;
            crate::data_usage::prepare_bucket_usage_for_namespace_change(bucket, Some(&ns_guard)).await?;
            crate::data_usage::remove_bucket_usage_from_backend_with_guard_fenced(self, bucket, Some(&ns_guard)).await?;
            self.cleanup_deleted_bucket_metadata_strict(bucket, true).await?;
            crate::store::list_objects::observe_scanner_namespace_mutations(bucket, 1);
            Ok(())
        }
        .boxed();
        await_orphan_bucket_recovery(bucket, &publication_guard, &lifecycle_guard, &metadata_guard, &ns_guard, recover).await
    }

    /// Read quota and bucket identity from one authoritative metadata snapshot.
    pub fn bucket_quota_and_incarnation_from_disk<'a>(
        &'a self,
        bucket: &'a str,
    ) -> futures::future::BoxFuture<'a, Result<(Option<crate::bucket::quota::BucketQuota>, Uuid, OffsetDateTime)>> {
        metadata_sys::get_quota_config_and_incarnation_from_disk_in(&self.ctx, bucket)
    }

    /// Read persisted metadata and its incarnation sidecar from this instance.
    /// # Errors
    /// Returns ConfigNotFound for absent metadata, preserving corruption and quorum failures.
    pub fn get_bucket_metadata_from_disk<'a>(
        &'a self,
        bucket: &'a str,
    ) -> futures::future::BoxFuture<'a, Result<Arc<BucketMetadata>>> {
        Box::pin(async move {
            let sys = metadata_sys::require_bucket_metadata_sys_in(&self.ctx)?;
            let store = sys.read().await.object_store();
            let (metadata, persisted) =
                crate::bucket::metadata::load_bucket_metadata_parse_with_presence(store, bucket, true).await?;
            if !persisted {
                return Err(Error::ConfigNotFound);
            }
            Ok(Arc::new(metadata))
        })
    }

    pub async fn get_bucket_metadata(&self, bucket: &str) -> Result<Arc<BucketMetadata>> {
        let sys = metadata_sys::require_bucket_metadata_sys_in(&self.ctx)?;
        sys.read().await.get(bucket).await
    }

    /// Returns the metadata system that owns this store's bucket configuration.
    ///
    /// # Errors
    /// Returns an error when this store has not initialized its metadata system.
    pub fn instance_bucket_metadata_sys(&self) -> futures::future::BoxFuture<'_, Result<metadata_sys::BucketMetadataSys>> {
        Box::pin(async move {
            let sys = metadata_sys::require_bucket_metadata_sys_in(&self.ctx)?;
            Ok(sys.read().await.clone())
        })
    }

    /// Snapshots this instance's cached bucket metadata without disk IO.
    ///
    /// # Errors
    /// Returns an error when this instance's metadata system is not initialized.
    pub fn cached_bucket_metadata(&self) -> futures::future::BoxFuture<'_, Result<Vec<Arc<BucketMetadata>>>> {
        Box::pin(async move {
            let sys = metadata_sys::require_bucket_metadata_sys_in(&self.ctx)?;
            Ok(sys.read().await.cached_metadata().await)
        })
    }

    /// Resolve stored tags for authorization. Only confirmed absence returns an
    /// empty map; unavailable, fabricated or malformed metadata must not grant access.
    pub async fn get_bucket_tags_for_policy(&self, bucket: &str) -> Result<HashMap<String, String>> {
        let sys = metadata_sys::require_bucket_metadata_sys_in(&self.ctx)?;
        let metadata = match sys.read().await.get_authoritative_metadata(bucket).await {
            Ok(metadata) => metadata,
            Err(Error::ConfigNotFound) => return Ok(HashMap::new()),
            Err(err) => return Err(err),
        };
        metadata.tags_for_policy(bucket)
    }

    pub async fn table_bucket_enabled(&self, bucket: &str) -> Result<bool> {
        table_bucket_enabled_in(&self.ctx, bucket).await
    }

    pub async fn get_bucket_policy(&self, bucket: &str) -> Result<(BucketPolicy, OffsetDateTime)> {
        let sys = metadata_sys::require_bucket_metadata_sys_in(&self.ctx)?;
        sys.read().await.get_bucket_policy(bucket).await
    }

    pub async fn get_bucket_authz_snapshot(&self, bucket: &str) -> Result<metadata_sys::BucketAuthzSnapshot> {
        let sys = metadata_sys::require_bucket_metadata_sys_in(&self.ctx)?;
        sys.read().await.get_bucket_authz_snapshot(bucket).await
    }

    pub async fn get_bucket_policy_raw(&self, bucket: &str) -> Result<(String, OffsetDateTime)> {
        let sys = metadata_sys::require_bucket_metadata_sys_in(&self.ctx)?;
        sys.read().await.get_bucket_policy_raw(bucket).await
    }

    pub async fn restricts_public_bucket_access(&self, bucket: &str) -> Result<bool> {
        let sys = metadata_sys::require_bucket_metadata_sys_in(&self.ctx)?;
        let (config, _) = sys.read().await.get_public_access_block_config(bucket).await?;
        Ok(config.restrict_public_buckets.unwrap_or(false))
    }

    pub fn update_bucket_metadata_config<'a>(
        &'a self,
        bucket: &'a str,
        config_file: &'a str,
        data: Vec<u8>,
    ) -> futures::future::BoxFuture<'a, Result<OffsetDateTime>> {
        metadata_sys::update_in(&self.ctx, bucket, config_file, data)
    }

    /// Validate an external fence while holding the bucket metadata transaction.
    /// Callers acquire their external fence before the lifecycle and transaction locks.
    pub fn update_bucket_metadata_config_validated<'a, F>(
        &'a self,
        bucket: &'a str,
        config_file: &'a str,
        data: Vec<u8>,
        validate: F,
    ) -> futures::future::BoxFuture<'a, Result<OffsetDateTime>>
    where
        F: FnOnce() -> Result<()> + Send + 'a,
    {
        metadata_sys::update_validated_in(&self.ctx, bucket, config_file, data, None, validate)
    }

    /// Validate an external fence and the bucket incarnation in one metadata transaction.
    pub fn update_bucket_metadata_config_for_incarnation_validated<'a, F>(
        &'a self,
        bucket: &'a str,
        config_file: &'a str,
        data: Vec<u8>,
        expected_incarnation_id: Uuid,
        validate: F,
    ) -> futures::future::BoxFuture<'a, Result<OffsetDateTime>>
    where
        F: FnOnce() -> Result<()> + Send + 'a,
    {
        metadata_sys::update_validated_in(&self.ctx, bucket, config_file, data, Some(expected_incarnation_id), validate)
    }

    #[cfg(test)]
    /// Update policy or tags for one committed Vector bucket identity.
    ///
    /// The caller authorizes the operation and owns cancellation through completion.
    /// Each mutation holds lifecycle and metadata transaction locks through persistence.
    /// Callers must not retain another lifecycle guard for this bucket.
    ///
    /// # Errors
    /// Rejects a different instance, identity, incarnation, malformed configuration,
    /// or a lost metadata fence. Preserves storage and quorum failures.
    pub async fn mutate_managed_bucket_config(
        &self,
        identity: &BucketHandle,
        mutation: crate::storage_api_contracts::bucket::ManagedBucketConfigMutation,
    ) -> Result<time::OffsetDateTime> {
        metadata_sys::mutate_managed_bucket_config_in(&self.ctx, self.id, identity, mutation).await
    }

    /// Update a resolved Vector bucket configuration after verifying an application
    /// precheck/authorization callback against the latest persisted [`BucketMetadata`]
    /// under the bucket lifecycle read lock and metadata transaction write lock.
    ///
    /// # Errors
    /// Returns [`crate::storage_api_contracts::bucket::ManagedBucketPrecheckError::Precheck`]
    /// when `precheck` rejects the operation under held locks, or
    /// [`crate::storage_api_contracts::bucket::ManagedBucketPrecheckError::Storage`] when
    /// lock acquisition, identity/config validation, or persistence fails.
    pub fn mutate_managed_bucket_config_with_precheck<'a, P, PFut, E>(
        &'a self,
        identity: &'a BucketHandle,
        mutation: crate::storage_api_contracts::bucket::ManagedBucketConfigMutation,
        precheck: P,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<time::OffsetDateTime, crate::storage_api_contracts::bucket::ManagedBucketPrecheckError<E, Error>>,
    >
    where
        P: FnOnce(&BucketMetadata) -> PFut + Send + 'a,
        PFut: Future<Output = std::result::Result<(), E>> + Send + 'a,
        E: Send + 'a,
    {
        metadata_sys::mutate_managed_bucket_config_in_with_precheck(&self.ctx, self.id, identity, mutation, precheck)
    }

    #[cfg(any(test, feature = "test-util"))]
    /// Delete an empty Vector bucket using its complete persisted identity.
    ///
    /// The required preparation runs under the bucket lifecycle writer and must
    /// use the supplied guard without acquiring another lifecycle lock. The caller
    /// authorizes the operation and owns this future through storage and audit
    /// completion. Partial completion uses existing bucket retirement and orphan
    /// recovery; a cancelled arbitrary caller does not gain independent execution.
    /// Release any earlier lifecycle guard before entering this method.
    ///
    /// # Errors
    /// Rejects stale identity, changed instance, nonempty data or multipart state,
    /// preparation failure and lost guards. Persistence and cleanup errors remain
    /// errors even when physical deletion already completed.
    pub async fn delete_managed_bucket_with_preparation<F, Fut>(&self, identity: &BucketHandle, prepare: F) -> Result<()>
    where
        F: FnOnce(Arc<super::BucketIncarnationFenceGuard>) -> Fut + Send,
        Fut: Future<Output = Result<()>> + Send,
    {
        match self
            .delete_managed_bucket_with_precheck_and_preparation(
                identity,
                |_| async { Ok::<(), std::convert::Infallible>(()) },
                prepare,
            )
            .await
        {
            Ok(()) => Ok(()),
            Err(crate::storage_api_contracts::bucket::ManagedBucketPrecheckError::Precheck(never)) => match never {},
            Err(crate::storage_api_contracts::bucket::ManagedBucketPrecheckError::Storage(error)) => Err(error),
        }
    }

    /// Delete an empty Vector bucket after verifying `precheck` under the bucket
    /// publication, lifecycle, metadata-transaction, and exact-namespace write locks
    /// against the latest authoritative [`BucketMetadata`], before inspecting data
    /// emptiness or running Catalog retirement preparation.
    ///
    /// # Errors
    /// Returns [`crate::storage_api_contracts::bucket::ManagedBucketPrecheckError::Precheck`]
    /// when `precheck` rejects the operation under held locks, or
    /// [`crate::storage_api_contracts::bucket::ManagedBucketPrecheckError::Storage`] on
    /// lock, identity, emptiness, preparation, or persistence failures.
    pub fn delete_managed_bucket_with_precheck_and_preparation<'a, P, PFut, F, Fut, E>(
        &'a self,
        identity: &'a BucketHandle,
        precheck: P,
        prepare: F,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<(), crate::storage_api_contracts::bucket::ManagedBucketPrecheckError<E, Error>>,
    >
    where
        P: FnOnce(&BucketMetadata) -> PFut + Send + 'a,
        PFut: Future<Output = std::result::Result<(), E>> + Send + 'a,
        E: Send + 'a,
        F: FnOnce(Arc<super::BucketIncarnationFenceGuard>) -> Fut + Send + 'a,
        Fut: Future<Output = Result<()>> + Send + 'a,
    {
        self.delete_managed_bucket_with_precheck_preparation_and_finalize(identity, precheck, prepare, || async { Ok(()) })
    }

    /// Persist or clear the cross-version physical retiring marker on a Vector
    /// bucket's `.metadata.bin` while the caller holds the physical bucket
    /// deletion locks (`publication`, `lifecycle`, `metadata transaction`, and
    /// `namespace`).
    pub fn set_vector_bucket_retiring_state<'a>(
        &'a self,
        identity: &'a BucketHandle,
        retiring: bool,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        metadata_sys::set_vector_bucket_retiring_state_in(&self.ctx, self.id, identity, retiring)
    }

    /// Authorize and durably unbind a Vector bucket under the physical bucket
    /// lifecycle and deletion locks without running synchronous physical volume
    /// removal on the request path.
    pub fn retire_managed_bucket_with_precheck<'a, P, PFut, F, Fut, E>(
        &'a self,
        identity: &'a BucketHandle,
        precheck: P,
        commit_unbind: F,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<(), crate::storage_api_contracts::bucket::ManagedBucketPrecheckError<E, Error>>,
    >
    where
        P: FnOnce(&BucketMetadata) -> PFut + Send + 'a,
        PFut: Future<Output = std::result::Result<(), E>> + Send + 'a,
        E: Send + 'a,
        F: FnOnce(Arc<super::BucketIncarnationFenceGuard>) -> Fut + Send + 'a,
        Fut: Future<Output = Result<()>> + Send + 'a,
    {
        Box::pin(async move {
            use crate::storage_api_contracts::bucket::ManagedBucketPrecheckError;

            let state = self
                .managed_bucket_delete_state(identity)
                .await
                .map_err(ManagedBucketPrecheckError::Storage)?;
            let bucket = identity.storage_bucket_id().as_str();
            let lifecycle = state
                .lifecycle
                .namespace_lock_guard()
                .ok_or(ManagedBucketPrecheckError::Storage(Error::PreconditionFailed))?;
            let retirement = async {
                self.validate_bucket_incarnation_fence(&state.lifecycle, bucket)?;
                let metadata = self.validate_managed_bucket_delete_identity(identity, &state.store).await?;
                metadata.validate_managed_authoritative_configs()?;
                if let Err(error) = precheck(&metadata).await {
                    self.validate_bucket_incarnation_fence(&state.lifecycle, bucket)?;
                    return Ok(Err(error));
                }
                self.validate_bucket_incarnation_fence(&state.lifecycle, bucket)?;
                commit_unbind(state.lifecycle.clone()).await?;
                self.validate_bucket_incarnation_fence(&state.lifecycle, bucket)?;
                Ok(Ok(()))
            }
            .boxed();
            let outcome = await_orphan_bucket_recovery(
                bucket,
                &state.publication,
                lifecycle,
                &state.transaction,
                &state.namespace,
                retirement,
            )
            .await
            .map_err(ManagedBucketPrecheckError::Storage)?;
            outcome.map_err(ManagedBucketPrecheckError::Precheck)
        })
    }

    /// Delete an empty Vector bucket and run `finalize` (such as releasing the
    /// directory reservation/pending-delete record) before releasing the
    /// physical bucket deletion locks.
    pub fn delete_managed_bucket_with_precheck_preparation_and_finalize<'a, P, PFut, F, Fut, Fin, FinFut, E>(
        &'a self,
        identity: &'a BucketHandle,
        precheck: P,
        prepare: F,
        finalize: Fin,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<(), crate::storage_api_contracts::bucket::ManagedBucketPrecheckError<E, Error>>,
    >
    where
        P: FnOnce(&BucketMetadata) -> PFut + Send + 'a,
        PFut: Future<Output = std::result::Result<(), E>> + Send + 'a,
        E: Send + 'a,
        F: FnOnce(Arc<super::BucketIncarnationFenceGuard>) -> Fut + Send + 'a,
        Fut: Future<Output = Result<()>> + Send + 'a,
        Fin: FnOnce() -> FinFut + Send + 'a,
        FinFut: Future<Output = Result<()>> + Send + 'a,
    {
        Box::pin(async move {
            use crate::storage_api_contracts::bucket::ManagedBucketPrecheckError;

            let state = self
                .managed_bucket_delete_state(identity)
                .await
                .map_err(ManagedBucketPrecheckError::Storage)?;
            self.delete_managed_bucket_under_guards(identity, &state, precheck, prepare, finalize)
                .boxed()
                .await
        })
    }

    async fn delete_managed_bucket_under_guards<P, PFut, F, Fut, Fin, FinFut, E>(
        &self,
        identity: &BucketHandle,
        state: &ManagedBucketDeleteState,
        precheck: P,
        prepare: F,
        finalize: Fin,
    ) -> std::result::Result<(), crate::storage_api_contracts::bucket::ManagedBucketPrecheckError<E, Error>>
    where
        P: FnOnce(&BucketMetadata) -> PFut + Send,
        PFut: Future<Output = std::result::Result<(), E>> + Send,
        E: Send,
        F: FnOnce(Arc<super::BucketIncarnationFenceGuard>) -> Fut + Send,
        Fut: Future<Output = Result<()>> + Send,
        Fin: FnOnce() -> FinFut + Send,
        FinFut: Future<Output = Result<()>> + Send,
    {
        use crate::storage_api_contracts::bucket::ManagedBucketPrecheckError;

        let bucket = identity.storage_bucket_id().as_str();
        let lifecycle = state
            .lifecycle
            .namespace_lock_guard()
            .ok_or(ManagedBucketPrecheckError::Storage(Error::PreconditionFailed))?;
        let deletion = async {
            self.validate_bucket_incarnation_fence(&state.lifecycle, bucket)?;
            let metadata = self.validate_managed_bucket_delete_identity(identity, &state.store).await?;
            metadata.validate_managed_authoritative_configs()?;
            if let Err(error) = precheck(&metadata).await {
                self.validate_bucket_incarnation_fence(&state.lifecycle, bucket)?;
                return Ok(Err(error));
            }
            self.validate_bucket_incarnation_fence(&state.lifecycle, bucket)?;

            self.ensure_managed_bucket_empty(bucket, state).await?;
            prepare(state.lifecycle.clone()).await?;

            self.validate_bucket_incarnation_fence(&state.lifecycle, bucket)?;
            self.validate_managed_bucket_delete_identity(identity, &state.store).await?;
            self.remove_managed_bucket_volume(bucket, state).await?;
            self.finish_managed_bucket_cleanup(identity, state).await?;
            finalize().await?;
            Ok(Ok(()))
        }
        .boxed();
        let outcome =
            await_orphan_bucket_recovery(bucket, &state.publication, lifecycle, &state.transaction, &state.namespace, deletion)
                .await
                .map_err(ManagedBucketPrecheckError::Storage)?;
        outcome.map_err(ManagedBucketPrecheckError::Precheck)
    }

    async fn managed_bucket_delete_state(&self, identity: &BucketHandle) -> Result<ManagedBucketDeleteState> {
        self.acquire_managed_bucket_delete_state(identity, false)
            .await?
            .ok_or(Error::PreconditionFailed)
    }

    async fn try_managed_bucket_delete_state(&self, identity: &BucketHandle) -> Result<Option<ManagedBucketDeleteState>> {
        self.acquire_managed_bucket_delete_state(identity, true).await
    }

    async fn acquire_managed_bucket_delete_state(
        &self,
        identity: &BucketHandle,
        non_blocking_publication: bool,
    ) -> Result<Option<ManagedBucketDeleteState>> {
        if identity.kind() != BucketKind::Vector || self.ctx.lock_manager().is_disabled() {
            return Err(Error::PreconditionFailed);
        }
        let sys = metadata_sys::require_bucket_metadata_sys_in(&self.ctx)?;
        let metadata = sys.read().await.clone();
        let store = metadata.object_store_if_live().ok_or(Error::PreconditionFailed)?;
        if store.id != self.id {
            return Err(Error::PreconditionFailed);
        }
        let bucket = identity.storage_bucket_id().as_str();
        // Lock order: physical publication -> lifecycle -> metadata transaction
        // -> exact bucket namespace. Every acquisition uses the captured instance.
        let publication = if non_blocking_publication {
            let Some(guard) = store.try_acquire_bucket_publication_write_lock(bucket).await? else {
                return Ok(None);
            };
            guard
        } else {
            store.acquire_bucket_publication_write_lock(bucket).await?
        };
        let lifecycle = store.acquire_bucket_lifecycle_write_lock(bucket).await?;
        let transaction =
            metadata_sys::acquire_transaction_lock_for_store(store.clone(), bucket, "managed_bucket_delete").await?;
        let lock = store.new_ns_lock(bucket, bucket).await?;
        let namespace = Arc::new(
            lock.get_write_lock(get_lock_acquire_timeout())
                .await
                .map_err(|error| match error {
                    rustfs_lock::LockError::QuorumNotReached { required, achieved } => {
                        StorageError::NamespaceLockQuorumUnavailable {
                            mode: "write",
                            bucket: bucket.to_owned(),
                            object: bucket.to_owned(),
                            required,
                            achieved,
                        }
                    }
                    other => StorageError::Lock(other),
                })?,
        );
        let lifecycle = Arc::new(super::BucketIncarnationFenceGuard::new(
            Arc::clone(&self.bucket_fence_registry),
            bucket,
            lifecycle,
            false,
        ));
        Ok(Some(ManagedBucketDeleteState {
            store,
            metadata,
            publication,
            lifecycle,
            transaction,
            namespace,
        }))
    }

    async fn ensure_managed_bucket_empty(&self, bucket: &str, state: &ManagedBucketDeleteState) -> Result<()> {
        let lifecycle = state.lifecycle.namespace_lock_guard().ok_or(Error::PreconditionFailed)?;
        let mut diagnostic_budget = BucketDeleteDiagnosticBudget::new();
        if let Some(blocker) = bucket_delete_local_blocker(&self.ctx, bucket, &mut diagnostic_budget).await? {
            return Err(blocker);
        }
        // A local diagnostic scan can finish without evidence or omit remote disks.
        // Require every configured set to confirm the absence of object files
        // under the lifecycle lock before allowing catalog cleanup.
        let mut sets = self.bucket_sets().peekable();
        if sets.peek().is_none() {
            return Err(Error::ErasureReadQuorum);
        }
        for (_, _, set) in sets {
            set.ensure_no_bucket_files(bucket).await?;
        }
        self.ensure_no_multipart_uploads_under_lifecycle(bucket, lifecycle).await?;
        self.validate_bucket_incarnation_fence(&state.lifecycle, bucket)?;

        Ok(())
    }

    async fn remove_managed_bucket_volume(&self, bucket: &str, state: &ManagedBucketDeleteState) -> Result<()> {
        let delete_opts = DeleteBucketOptions {
            force_if_empty: true,
            ..Default::default()
        };
        run_physical_bucket_deletion(Some(&state.namespace), bucket, async {
            self.delete_bucket_on_sets(bucket, &delete_opts)
                .await
                .map_err(|error| to_object_err(error, vec![bucket]))
        })
        .await?;

        Ok(())
    }

    async fn finish_managed_bucket_cleanup(&self, identity: &BucketHandle, state: &ManagedBucketDeleteState) -> Result<()> {
        let bucket = identity.storage_bucket_id().as_str();
        let incarnation = identity.incarnation().as_uuid();
        let mut record_opts = ObjectOptions {
            max_parity: true,
            ..Default::default()
        };
        state.lifecycle.attach_to_object_options(&mut record_opts);
        record_opts.add_namespace_lock_guard(&state.transaction);
        record_opts.add_namespace_lock_guard(&state.namespace);
        crate::bucket::retirement::commit_retirement(state.store.clone(), bucket, incarnation, &record_opts).await?;
        crate::bucket::quota::reservation::cleanup_retired_bucket_ledger(state.store.clone(), bucket, incarnation).await?;
        self.cleanup_bucket_usage(bucket, Some(&state.namespace)).await?;
        #[cfg(test)]
        await_managed_delete_cleanup_pause(bucket).await;
        let mut cleanup_options = ObjectOptions {
            delete_prefix_object: true,
            ..Default::default()
        };
        state.lifecycle.attach_to_object_options(&mut cleanup_options);
        cleanup_options.add_namespace_lock_guard(&state.transaction);
        cleanup_options.add_namespace_lock_guard(&state.namespace);
        self.delete_bucket_metadata_prefixes_strict(bucket, false, &cleanup_options)
            .await?;
        // Keep the captured cache owner even if the runtime swaps its store.
        state.metadata.remove(bucket).await;
        runtime_sources::delete_bucket_monitor_entry(bucket);
        crate::store::list_objects::observe_scanner_namespace_mutations(bucket, 1);
        Ok(())
    }

    /// Resume a prepared empty Vector bucket deletion or discard an incomplete creation.
    /// The caller must fence the directory entry in `authorize`, keep it pending through
    /// storage cleanup, and remove it in `finalize` while the deletion locks remain held.
    ///
    /// Returns `Ok(false)` when another local or peer deletion/cleanup currently holds
    /// the physical bucket deletion lock, or `Ok(true)` once cleanup and `finalize`
    /// complete under the held locks.
    ///
    /// # Errors
    /// Returns errors for changed identities, uncertain volume state, lost locks,
    /// authorization failures, or incomplete cleanup. Retries use the same handle.
    pub fn recover_managed_bucket_cleanup<'a>(
        &'a self,
        identity: &'a BucketHandle,
        abort_creation: bool,
        authorize: futures::future::BoxFuture<'a, Result<bool>>,
        finalize: futures::future::BoxFuture<'a, Result<()>>,
    ) -> futures::future::BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let Some(state) = self.try_managed_bucket_delete_state(identity).await? else {
                return Ok(false);
            };
            let bucket = identity.storage_bucket_id().as_str();
            let lifecycle = state.lifecycle.namespace_lock_guard().ok_or(Error::PreconditionFailed)?;
            let cleanup = async {
                self.validate_bucket_incarnation_fence(&state.lifecycle, bucket)?;
                let current_store = state.metadata.object_store_if_live().ok_or(Error::PreconditionFailed)?;
                if current_store.id != state.store.id {
                    return Err(Error::PreconditionFailed);
                }
                let metadata =
                    crate::bucket::metadata::load_vector_bucket_metadata_for_recovery(state.store.clone(), bucket).await?;
                let present = match self.ensure_bucket_volume_absent_on_all_sets(bucket).await {
                    Ok(()) => false,
                    Err(Error::BucketExists(_)) => true,
                    Err(error) => return Err(error),
                };
                let has_metadata_or_sidecar = if let Some(metadata) = metadata {
                    if abort_creation {
                        metadata.validate_managed_creation_intent(identity)?;
                    } else {
                        let allow_retired_without_sidecar = !metadata.bucket_incarnation_sidecar
                            && crate::bucket::retirement::is_retired(
                                state.store.clone(),
                                bucket,
                                identity.incarnation().as_uuid(),
                            )
                            .await?;
                        metadata.validate_managed_bucket_delete_identity_for_recovery(identity, allow_retired_without_sidecar)?;
                        metadata.validate_managed_authoritative_configs()?;
                    }
                    true
                } else {
                    if present {
                        return Err(Error::ConfigNotFound);
                    }
                    let current = crate::bucket::metadata::load_bucket_incarnation(state.store.clone(), bucket).await?;
                    let incarnation = identity.incarnation().as_uuid();
                    if current.is_some_and(|id| id != incarnation) {
                        return Err(Error::PreconditionFailed);
                    }
                    if current.is_none() {
                        if abort_creation {
                            if authorize.await? {
                                finalize.await?;
                            }
                            return Ok(true);
                        }
                        if !crate::bucket::retirement::is_retired(state.store.clone(), bucket, incarnation).await? {
                            return Err(Error::PreconditionFailed);
                        }
                    }
                    current.is_some()
                };
                if present {
                    self.ensure_managed_bucket_empty(bucket, &state).await?;
                }
                // Creation checks its reservation under the same lifecycle lock.
                // A delayed creator cannot write an intent after this conditional claim.
                if !authorize.await? {
                    if !has_metadata_or_sidecar && !present {
                        return Ok(true);
                    }
                    return Err(Error::PreconditionFailed);
                }
                self.validate_bucket_incarnation_fence(&state.lifecycle, bucket)?;
                if present {
                    self.remove_managed_bucket_volume(bucket, &state).await?;
                }
                self.finish_managed_bucket_cleanup(identity, &state).await?;
                finalize.await?;
                Ok(true)
            }
            .boxed();
            await_orphan_bucket_recovery(bucket, &state.publication, lifecycle, &state.transaction, &state.namespace, cleanup)
                .await
        })
    }

    /// Reconcile or physically reclaim a pending Vector bucket retirement record
    /// under non-blocking physical deletion locks.
    pub fn recover_retired_managed_bucket_cleanup<'a, V, VFut, C, CFut, Fin, FinFut>(
        &'a self,
        identity: &'a BucketHandle,
        verify_committed_unbind: V,
        prepare_catalog: C,
        finalize: Fin,
    ) -> futures::future::BoxFuture<'a, Result<ManagedBucketRetirementOutcome>>
    where
        V: FnOnce(Arc<super::BucketIncarnationFenceGuard>) -> VFut + Send + 'a,
        VFut: Future<Output = Result<bool>> + Send + 'a,
        C: FnOnce(Arc<super::BucketIncarnationFenceGuard>) -> CFut + Send + 'a,
        CFut: Future<Output = Result<()>> + Send + 'a,
        Fin: FnOnce() -> FinFut + Send + 'a,
        FinFut: Future<Output = Result<()>> + Send + 'a,
    {
        Box::pin(async move {
            let Some(state) = self.try_managed_bucket_delete_state(identity).await? else {
                return Ok(ManagedBucketRetirementOutcome::ActiveInFlight);
            };
            let bucket = identity.storage_bucket_id().as_str();
            let lifecycle = state.lifecycle.namespace_lock_guard().ok_or(Error::PreconditionFailed)?;
            let cleanup = async {
                self.validate_bucket_incarnation_fence(&state.lifecycle, bucket)?;
                let current_store = state.metadata.object_store_if_live().ok_or(Error::PreconditionFailed)?;
                if current_store.id != state.store.id {
                    return Err(Error::PreconditionFailed);
                }
                if !verify_committed_unbind(state.lifecycle.clone()).await? {
                    return Ok(ManagedBucketRetirementOutcome::Completed);
                }
                self.validate_bucket_incarnation_fence(&state.lifecycle, bucket)?;
                let metadata =
                    crate::bucket::metadata::load_vector_bucket_metadata_for_recovery(state.store.clone(), bucket).await?;
                if metadata
                    .as_ref()
                    .is_some_and(|meta| meta.bucket_incarnation_sidecar && !meta.bucket_retirement_committed)
                {
                    self.set_vector_bucket_retiring_state(identity, true).await?;
                }
                let present = match self.ensure_bucket_volume_absent_on_all_sets(bucket).await {
                    Ok(()) => false,
                    Err(Error::BucketExists(_)) => true,
                    Err(error) => return Err(error),
                };
                let already_retired =
                    crate::bucket::retirement::is_retired(state.store.clone(), bucket, identity.incarnation().as_uuid()).await?;
                let has_metadata_or_sidecar = if let Some(metadata) = metadata {
                    let allow_retired_without_sidecar = !metadata.bucket_incarnation_sidecar && already_retired;
                    metadata.validate_managed_bucket_delete_identity_for_recovery(identity, allow_retired_without_sidecar)?;
                    metadata.validate_managed_authoritative_configs()?;
                    true
                } else {
                    if present {
                        return Err(Error::ConfigNotFound);
                    }
                    let current = crate::bucket::metadata::load_bucket_incarnation(state.store.clone(), bucket).await?;
                    let incarnation = identity.incarnation().as_uuid();
                    if current.is_some_and(|id| id != incarnation) {
                        return Err(Error::PreconditionFailed);
                    }
                    if current.is_none() && !already_retired {
                        return Err(Error::PreconditionFailed);
                    }
                    current.is_some()
                };
                if present {
                    match self.ensure_managed_bucket_empty(bucket, &state).await {
                        Ok(()) => {}
                        Err(Error::BucketNotEmpty(_) | Error::BucketNotEmptyWithDetails { .. }) => {
                            return Ok(ManagedBucketRetirementOutcome::DeferredNotEmpty);
                        }
                        Err(error) => return Err(error),
                    }
                }
                if !already_retired && (has_metadata_or_sidecar || present) {
                    match prepare_catalog(state.lifecycle.clone()).await {
                        Ok(()) => {}
                        Err(Error::BucketNotEmpty(_) | Error::BucketNotEmptyWithDetails { .. }) => {
                            return Ok(ManagedBucketRetirementOutcome::DeferredNotEmpty);
                        }
                        Err(error) => return Err(error),
                    }
                }
                self.validate_bucket_incarnation_fence(&state.lifecycle, bucket)?;
                if present {
                    self.remove_managed_bucket_volume(bucket, &state).await?;
                }
                self.finish_managed_bucket_cleanup(identity, &state).await?;
                finalize().await?;
                Ok(ManagedBucketRetirementOutcome::Completed)
            }
            .boxed();
            await_orphan_bucket_recovery(bucket, &state.publication, lifecycle, &state.transaction, &state.namespace, cleanup)
                .await
        })
    }

    async fn validate_managed_bucket_delete_identity(
        &self,
        identity: &BucketHandle,
        store: &Arc<ECStore>,
    ) -> Result<BucketMetadata> {
        let current = metadata_sys::object_store_if_initialized_in(&self.ctx)
            .await
            .ok_or(Error::PreconditionFailed)?;
        if identity.kind() != BucketKind::Vector || store.id != self.id || current.id != self.id {
            return Err(Error::PreconditionFailed);
        }
        let bucket = identity.storage_bucket_id().as_str();
        self.get_bucket_info_from_sets(bucket, &BucketOptions::default())
            .await
            .map_err(|error| {
                if is_err_strict_volume_not_found(&error) {
                    Error::BucketNotFound(bucket.to_owned())
                } else {
                    to_object_err(error, vec![bucket])
                }
            })?;
        // Read the persisted metadata and sidecar together; no identity memo or
        // fabricated cache entry can authorize physical deletion.
        let (metadata, persisted) =
            crate::bucket::metadata::load_bucket_metadata_parse_with_presence(store.clone(), bucket, true).await?;
        if !persisted {
            return Err(Error::ConfigNotFound);
        }
        metadata.validate_managed_bucket_delete_identity(identity)?;
        Ok(metadata)
    }

    pub async fn bucket_incarnation_id(&self, bucket: &str) -> Result<Uuid> {
        metadata_sys::get_cached_bucket_incarnation_id_in(&self.ctx, bucket).await
    }

    pub fn bucket_incarnation_id_from_disk<'a>(&'a self, bucket: &'a str) -> futures::future::BoxFuture<'a, Result<Uuid>> {
        metadata_sys::get_bucket_incarnation_id_in(&self.ctx, bucket)
    }

    /// Read-only disk lookup of `bucket`'s persisted `.bucket-incarnation` UUID
    /// under a shared metadata transaction guard without consulting process-local
    /// caches or triggering exclusive-lock legacy metadata migration.
    pub fn find_live_bucket_incarnation_id_from_disk<'a>(
        &'a self,
        bucket: &'a str,
    ) -> futures::future::BoxFuture<'a, Result<Option<Uuid>>> {
        metadata_sys::find_live_bucket_incarnation_id_in(&self.ctx, bucket)
    }

    /// Admit a new repair or migration on the current bucket generation.
    /// A proven legacy bucket may initialize its durable identity here. A retry
    /// reads the same identity after a completed or interrupted initialization.
    ///
    /// # Errors
    /// Returns the storage error when the bucket or its metadata cannot be
    /// verified. The caller must retain the returned identity when fencing work.
    pub async fn admit_bucket_mutation(&self, bucket: &str) -> Result<Uuid> {
        metadata_sys::admit_bucket_incarnation_for_mutation(self, bucket).await
    }

    /// The object commit path acquires this sentinel before bucket metadata and
    /// exact-object namespace locks. Its cache-fence proof lets an
    /// authoritative bucket metadata read be reused while no bucket creation
    /// or deletion took the write lock (see `BucketAuthorityFence`).
    pub(crate) async fn acquire_bucket_lifecycle_read_lock(&self, bucket: &str) -> Result<rustfs_lock::NamespaceLockGuard> {
        let lock = self.new_ns_lock(bucket, BUCKET_LIFECYCLE_LOCK_OBJECT).await?;
        let timeout = get_lock_acquire_timeout();
        let result = if metadata_sys::bucket_metadata_distributed_cache_enabled() {
            lock.get_read_lock_with_cache_fence(timeout).await
        } else {
            lock.get_read_lock(timeout).await
        };
        result.map_err(|err| match err {
            rustfs_lock::error::LockError::QuorumNotReached { required, achieved } => {
                StorageError::NamespaceLockQuorumUnavailable {
                    mode: "bucket_lifecycle_read",
                    bucket: bucket.to_string(),
                    object: BUCKET_LIFECYCLE_LOCK_OBJECT.to_string(),
                    required,
                    achieved,
                }
            }
            other => StorageError::Lock(other),
        })
    }

    /// Acquire the bucket lifecycle read lock and validate the bucket
    /// incarnation against `expected`, memoizing the validation while this
    /// node keeps continuous read-lock coverage (see [`super::bucket_fence`]).
    ///
    /// Semantics are identical to the pre-existing per-PUT
    /// `acquire_bucket_lifecycle_read_lock` + from-disk
    /// `validate_bucket_incarnation` pair: cold requests validate from disk
    /// concurrently; later overlapping requests reuse a successful result.
    /// This is sound because bucket deletion/recreation
    /// requires the lifecycle WRITE lock and therefore cannot have run while
    /// any read guard was continuously held.
    pub async fn acquire_bucket_incarnation_fence(
        &self,
        bucket: &str,
        expected: uuid::Uuid,
    ) -> Result<super::BucketIncarnationFenceGuard> {
        self.acquire_bucket_incarnation_fence_with_options(bucket, expected, None)
            .await
    }

    /// Exclude deletion of `bucket` while its owner writes below the bucket's
    /// metadata prefix. Deletion removes that prefix once, so an unfenced late
    /// write would recreate a directory that nothing removes again.
    ///
    /// `expected` is the generation the caller read its data from; `None` only
    /// proves that some generation of a bucket without a persisted identity exists.
    /// Attach the guard to the write with
    /// [`super::BucketIncarnationFenceGuard::attach_owner_to_object_options`].
    ///
    /// Lock order: bucket lifecycle, then data movement, then object namespace.
    ///
    /// # Errors
    /// Returns `BucketNotFound` once the expected generation is gone, and the
    /// lock or metadata error when that cannot be decided.
    pub async fn acquire_bucket_metadata_write_fence(
        &self,
        bucket: &str,
        expected: Option<Uuid>,
    ) -> Result<super::BucketIncarnationFenceGuard> {
        let inner = self.acquire_bucket_lifecycle_read_lock(bucket).await?;
        let mut guard = super::BucketIncarnationFenceGuard::new(
            Arc::clone(&self.bucket_fence_registry),
            bucket,
            inner,
            expected.is_some() && !self.ctx.lock_manager().is_disabled(),
        );
        let Some(expected) = expected else {
            metadata_sys::find_live_bucket_incarnation_id_in(&self.ctx, bucket).await?;
            guard.ensure_held()?;
            return Ok(guard);
        };
        let current = guard
            .validate(true, || async {
                metadata_sys::find_bucket_incarnation_id_in(&self.ctx, bucket)
                    .await?
                    .ok_or_else(|| StorageError::BucketNotFound(bucket.to_owned()))
            })
            .await?;
        if current != expected {
            return Err(StorageError::BucketNotFound(bucket.to_owned()));
        }
        Ok(guard)
    }

    /// Verify that a borrowed lifecycle guard belongs to this store and bucket.
    /// The caller must retain the guard and validate the current persisted identity before I/O.
    /// # Errors
    /// Rejects a different store/bucket or a guard that has lost lifecycle coverage.
    pub fn validate_bucket_incarnation_fence(&self, guard: &super::BucketIncarnationFenceGuard, bucket: &str) -> Result<()> {
        guard.validate_for(&self.bucket_fence_registry, bucket)
    }

    pub(crate) async fn acquire_bucket_incarnation_fence_with_options(
        &self,
        bucket: &str,
        expected: Uuid,
        opts: Option<&ObjectOptions>,
    ) -> Result<super::BucketIncarnationFenceGuard> {
        Ok(self
            .acquire_bucket_incarnation_fence_for_options(bucket, Some(expected), opts)
            .await?
            .0)
    }

    pub(crate) async fn acquire_bucket_incarnation_fence_for_options(
        &self,
        bucket: &str,
        expected: Option<Uuid>,
        opts: Option<&ObjectOptions>,
    ) -> Result<(super::BucketIncarnationFenceGuard, Uuid)> {
        let inner = self.acquire_bucket_lifecycle_read_lock(bucket).await?;
        self.validate_bucket_incarnation_fence_guard_with_options(bucket, inner, expected, opts)
            .await
    }

    /// Acquire lexicographically ordered bucket lifecycle read locks for a copy
    /// operation and validate both bucket incarnations through [`super::BucketFenceRegistry`].
    #[allow(clippy::type_complexity)]
    pub fn acquire_copy_bucket_incarnation_fences<'a>(
        &'a self,
        source_bucket: &'a str,
        expected_source: Option<Uuid>,
        destination_bucket: &'a str,
        expected_destination: Option<Uuid>,
    ) -> futures::future::BoxFuture<
        'a,
        Result<(super::BucketIncarnationFenceGuard, Uuid, Option<super::BucketIncarnationFenceGuard>, Uuid)>,
    > {
        Box::pin(async move {
            let (source_guard, destination_guard) = if source_bucket == destination_bucket {
                (self.acquire_bucket_lifecycle_read_lock(source_bucket).await?, None)
            } else if source_bucket < destination_bucket {
                let source_guard = self.acquire_bucket_lifecycle_read_lock(source_bucket).await?;
                let destination_guard = self.acquire_bucket_lifecycle_read_lock(destination_bucket).await?;
                (source_guard, Some(destination_guard))
            } else {
                let destination_guard = self.acquire_bucket_lifecycle_read_lock(destination_bucket).await?;
                let source_guard = self.acquire_bucket_lifecycle_read_lock(source_bucket).await?;
                (source_guard, Some(destination_guard))
            };
            let (source_guard, current_source_incarnation_id) = self
                .validate_bucket_incarnation_fence_guard_with_options(source_bucket, source_guard, expected_source, None)
                .await?;
            let (destination_guard, current_destination_incarnation_id) = if let Some(destination_guard) = destination_guard {
                let (destination_guard, destination_incarnation_id) = self
                    .validate_bucket_incarnation_fence_guard_with_options(
                        destination_bucket,
                        destination_guard,
                        expected_destination,
                        None,
                    )
                    .await?;
                (Some(destination_guard), destination_incarnation_id)
            } else {
                if expected_destination.is_some_and(|expected| expected != current_source_incarnation_id) {
                    return Err(StorageError::BucketNotFound(destination_bucket.to_owned()));
                }
                (None, current_source_incarnation_id)
            };
            Ok((
                source_guard,
                current_source_incarnation_id,
                destination_guard,
                current_destination_incarnation_id,
            ))
        })
    }

    async fn validate_bucket_incarnation_fence_guard_with_options(
        &self,
        bucket: &str,
        inner: rustfs_lock::NamespaceLockGuard,
        expected: Option<Uuid>,
        opts: Option<&ObjectOptions>,
    ) -> Result<(super::BucketIncarnationFenceGuard, Uuid)> {
        let mut guard = super::BucketIncarnationFenceGuard::new(
            Arc::clone(&self.bucket_fence_registry),
            bucket,
            inner,
            !self.ctx.lock_manager().is_disabled(),
        );
        let reuse_memo = opts.is_none_or(|opts| opts.object_lock_config_snapshot.is_none());
        let current = guard
            .validate(reuse_memo, || async {
                match opts {
                    Some(opts) => metadata_sys::get_bucket_incarnation_id_for_options_in(&self.ctx, bucket, opts).await,
                    None => metadata_sys::get_bucket_incarnation_id_in(&self.ctx, bucket).await,
                }
            })
            .await?;
        if expected.is_some_and(|expected| current != expected) {
            return Err(StorageError::BucketNotFound(bucket.to_owned()));
        }
        Ok((guard, current))
    }

    /// Hold this guard through recursive-delete authorization and mutation so
    /// writers cannot introduce an unchecked object into the deletion scope.
    pub fn lock_bucket_for_recursive_delete<'a>(
        &'a self,
        bucket: &'a str,
    ) -> futures::future::BoxFuture<'a, Result<rustfs_lock::NamespaceLockGuard>> {
        Box::pin(async move {
            if self.ctx.lock_manager().is_disabled() {
                return Err(StorageError::InvalidArgument(
                    bucket.to_owned(),
                    String::new(),
                    "Recursive deletion requires namespace locking".to_owned(),
                ));
            }
            self.acquire_bucket_lifecycle_write_lock(bucket).await
        })
    }

    pub(crate) async fn acquire_bucket_lifecycle_write_lock(&self, bucket: &str) -> Result<rustfs_lock::NamespaceLockGuard> {
        let lock = self.new_ns_lock(bucket, BUCKET_LIFECYCLE_LOCK_OBJECT).await?;
        lock.get_write_lock(get_lock_acquire_timeout())
            .await
            .map_err(|err| match err {
                rustfs_lock::error::LockError::QuorumNotReached { required, achieved } => {
                    StorageError::NamespaceLockQuorumUnavailable {
                        mode: "bucket_lifecycle_write",
                        bucket: bucket.to_string(),
                        object: BUCKET_LIFECYCLE_LOCK_OBJECT.to_string(),
                        required,
                        achieved,
                    }
                }
                other => StorageError::Lock(other),
            })
    }

    async fn acquire_bucket_publication_write_lock(&self, bucket: &str) -> Result<rustfs_lock::NamespaceLockGuard> {
        let lock = self
            .new_ns_lock(bucket, rustfs_common::table_catalog::TABLE_BUCKET_PUBLICATION_LOCK_PATH)
            .await?;
        lock.get_write_lock(get_lock_acquire_timeout())
            .await
            .map_err(|err| match err {
                rustfs_lock::error::LockError::QuorumNotReached { required, achieved } => {
                    StorageError::NamespaceLockQuorumUnavailable {
                        mode: "table_bucket_publication_write",
                        bucket: bucket.to_string(),
                        object: rustfs_common::table_catalog::TABLE_BUCKET_PUBLICATION_LOCK_PATH.to_string(),
                        required,
                        achieved,
                    }
                }
                other => StorageError::Lock(other),
            })
    }

    async fn try_acquire_bucket_publication_write_lock(&self, bucket: &str) -> Result<Option<rustfs_lock::NamespaceLockGuard>> {
        let lock = self
            .new_ns_lock(bucket, rustfs_common::table_catalog::TABLE_BUCKET_PUBLICATION_LOCK_PATH)
            .await?;
        match lock.get_write_lock_quiet(Duration::ZERO).await {
            Ok(guard) => Ok(Some(guard)),
            Err(rustfs_lock::error::LockError::Timeout { .. } | rustfs_lock::error::LockError::AlreadyLocked { .. }) => Ok(None),
            Err(rustfs_lock::error::LockError::QuorumNotReached { required, achieved }) => {
                Err(StorageError::NamespaceLockQuorumUnavailable {
                    mode: "table_bucket_publication_write",
                    bucket: bucket.to_string(),
                    object: rustfs_common::table_catalog::TABLE_BUCKET_PUBLICATION_LOCK_PATH.to_string(),
                    required,
                    achieved,
                })
            }
            Err(other) => Err(StorageError::Lock(other)),
        }
    }

    async fn mark_bucket_deleted(&self, bucket: &str) -> Result<()> {
        let marker_volume = bucket_deleted_marker_volume(bucket);

        self.make_bucket_on_sets(
            marker_volume.as_str(),
            &MakeBucketOptions {
                force_create: true,
                ..Default::default()
            },
        )
        .await
        .map_err(|err| to_object_err(err, vec![bucket]))?;

        Ok(())
    }

    async fn make_bucket_on_sets(&self, bucket: &str, opts: &MakeBucketOptions) -> Result<()> {
        let sets: Vec<_> = self.bucket_sets().map(|(_, _, set)| set).collect();
        if sets.is_empty() {
            return Err(StorageError::ErasureWriteQuorum);
        }
        let results = if let Some(limit) = Self::bucket_sets_concurrency_limit(sets.len()) {
            stream::iter(sets.into_iter().map(|set| async move { set.make_bucket(bucket, opts).await }))
                .buffer_unordered(limit)
                .collect::<Vec<_>>()
                .await
        } else {
            futures::future::join_all(sets.into_iter().map(|set| async move { set.make_bucket(bucket, opts).await })).await
        };

        let mut bucket_exists_error = None;
        let mut first_hard_error = None;
        for result in results {
            let Err(err) = result else {
                continue;
            };
            if matches!(err, StorageError::VolumeExists) || is_err_bucket_exists(&err) {
                if bucket_exists_error.is_none() {
                    bucket_exists_error = Some(err);
                }
            } else if first_hard_error.is_none() {
                first_hard_error = Some(err);
            }
        }

        match first_hard_error.or(bucket_exists_error) {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    async fn delete_bucket_on_sets(&self, bucket: &str, opts: &DeleteBucketOptions) -> Result<()> {
        let _invalidate = self.ctx.bucket_validation_caches.invalidate_on_exit(bucket);
        let sets: Vec<_> = self.bucket_sets().map(|(_, _, set)| set).collect();
        if sets.is_empty() {
            return Err(StorageError::ErasureWriteQuorum);
        }
        let results = if let Some(limit) = Self::bucket_sets_concurrency_limit(sets.len()) {
            stream::iter(
                sets.into_iter()
                    .map(|set| async move { set.delete_bucket(bucket, opts).await }),
            )
            .buffer_unordered(limit)
            .collect::<Vec<_>>()
            .await
        } else {
            futures::future::join_all(
                sets.into_iter()
                    .map(|set| async move { set.delete_bucket(bucket, opts).await }),
            )
            .await
        };

        let mut deleted = false;
        let mut first_error = None;
        for result in results {
            match result {
                Ok(()) => deleted = true,
                Err(err) if is_err_strict_volume_not_found(&err) => {}
                Err(err) if first_error.is_none() => first_error = Some(err),
                Err(_) => {}
            }
        }

        if let Some(delete_error) = first_error {
            if !opts.no_recreate {
                let rollback_opts = MakeBucketOptions {
                    force_create: true,
                    no_lock: true,
                    ..Default::default()
                };
                if let Err(rollback_error) = self.make_bucket_on_sets(bucket, &rollback_opts).await {
                    warn!(
                        event = EVENT_BUCKET_DELETE_ROLLBACK_FAILED,
                        component = "ecstore",
                        subsystem = "bucket",
                        bucket,
                        deletion_error = ?delete_error,
                        rollback_error = ?rollback_error,
                        "Bucket deletion rollback could not restore every bucket volume"
                    );
                }
            }
            return Err(delete_error);
        }

        if deleted { Ok(()) } else { Err(StorageError::VolumeNotFound) }
    }

    // Lock order: publication, user lifecycle, metadata transaction, user
    // namespace, catalog prefix, then exact system objects. Take the writer
    // before physical deletion so a busy migration cannot strand a live
    // catalog behind a best-effort metadata cleanup.
    async fn acquire_catalog_cleanup_writer(&self, bucket: &str) -> Result<rustfs_lock::NamespaceLockGuard> {
        let hash = crate::bucket::metadata::table_catalog_path_hash(bucket);
        let object = crate::core::pools::table_catalog_cleanup_lock_object(&hash);
        let lock = self.new_ns_lock(RUSTFS_META_BUCKET, &object).await?;
        lock.get_write_lock(get_lock_acquire_timeout())
            .await
            .map_err(StorageError::Lock)
    }

    async fn cleanup_deleted_bucket_metadata(
        &self,
        bucket: &str,
        include_deleted_marker: bool,
        guard: Option<&rustfs_lock::NamespaceLockGuard>,
        catalog: &rustfs_lock::NamespaceLockGuard,
    ) -> Result<()> {
        let mut catalog_result = Ok(());
        for prefix in bucket_delete_metadata_cleanup_prefixes(bucket) {
            let sweep = await_bucket_namespace_operation(
                guard,
                bucket,
                "deleted bucket metadata cleanup",
                self.delete_all(RUSTFS_META_BUCKET, prefix.as_str()),
            );
            if prefix.starts_with(crate::bucket::metadata::BUCKET_TABLE_CATALOG_META_PREFIX) {
                // Losing this narrower grant must not prevent cleanup of
                // independent bucket metadata behind the lifecycle writer.
                catalog_result = await_metadata_cleanup_lease(Some(catalog), sweep).await;
            } else {
                sweep.await?;
            }
        }

        if include_deleted_marker {
            let marker_prefix = bucket_deleted_marker_prefix(bucket);
            await_bucket_namespace_operation(
                guard,
                bucket,
                "deleted bucket marker cleanup",
                self.delete_all(RUSTFS_META_BUCKET, marker_prefix.as_str()),
            )
            .await?;
        }

        await_bucket_namespace_operation(
            guard,
            bucket,
            "deleted bucket metadata cache cleanup",
            metadata_sys::remove_bucket_metadata_in(&self.ctx, bucket),
        )
        .await?;
        runtime_sources::delete_bucket_monitor_entry(bucket);
        catalog_result
    }

    async fn delete_bucket_metadata_prefixes_strict(
        &self,
        bucket: &str,
        include_deleted_marker: bool,
        options: &ObjectOptions,
    ) -> Result<()> {
        let root = format!("{BUCKET_META_PREFIX}/{bucket}");
        for prefix in bucket_delete_metadata_cleanup_prefixes(bucket) {
            let catalog = prefix.starts_with(crate::bucket::metadata::BUCKET_TABLE_CATALOG_META_PREFIX);
            if catalog || prefix == root {
                // Descendants can hash to sets other than the root's. Keep
                // individual record deletes and replacement proofs separate.
                let mut sweep = options.clone();
                sweep.delete_prefix_object = false;
                let _catalog_writer = if catalog {
                    let guard = self.acquire_catalog_cleanup_writer(bucket).await?;
                    if let Some(signal) = crate::core::pools::decommission_lock_lost_signal(&guard) {
                        sweep.add_namespace_lock_lost_signal(signal);
                    }
                    Some(guard)
                } else {
                    None
                };
                self.delete_prefix(RUSTFS_META_BUCKET, &prefix, &sweep).await?;
            } else {
                self.delete_prefix(RUSTFS_META_BUCKET, &prefix, options).await?;
            }
        }

        if include_deleted_marker {
            let marker_prefix = bucket_deleted_marker_prefix(bucket);
            self.delete_prefix(RUSTFS_META_BUCKET, &marker_prefix, options).await?;
        }

        Ok(())
    }

    async fn cleanup_deleted_bucket_metadata_strict(&self, bucket: &str, include_deleted_marker: bool) -> Result<()> {
        let options = ObjectOptions {
            delete_prefix_object: true,
            ..Default::default()
        };
        self.delete_bucket_metadata_prefixes_strict(bucket, include_deleted_marker, &options)
            .await?;
        metadata_sys::remove_bucket_metadata_in(&self.ctx, bucket).await?;
        runtime_sources::delete_bucket_monitor_entry(bucket);
        Ok(())
    }

    async fn cleanup_bucket_usage(&self, bucket: &str, guard: Option<&Arc<rustfs_lock::NamespaceLockGuard>>) -> Result<()> {
        crate::data_usage::notify_prefix_usage_invalidation(bucket);
        let namespace_guard = guard.map(Arc::as_ref);
        let result = run_bucket_usage_cleanup(namespace_guard, bucket, async {
            crate::data_usage::prepare_bucket_usage_for_namespace_change(bucket, namespace_guard).await?;
            crate::data_usage::remove_bucket_usage_from_backend_with_guard_fenced(self, bucket, guard).await
        })
        .await;
        crate::data_usage::notify_prefix_usage_invalidation(bucket);
        result
    }

    async fn cleanup_bucket_usage_best_effort(&self, bucket: &str, guard: Option<&Arc<rustfs_lock::NamespaceLockGuard>>) {
        if let Err(err) = self.cleanup_bucket_usage(bucket, guard).await {
            warn!(
                bucket = %bucket,
                error = ?err,
                "bucket data usage cleanup deferred to scanner reconciliation"
            );
        }
    }

    async fn rollback_failed_bucket_creation(
        &self,
        bucket: &str,
        lifecycle_guard: Option<&rustfs_lock::NamespaceLockGuard>,
        metadata_guard: Option<&rustfs_lock::NamespaceLockGuard>,
        namespace_guard: Option<&rustfs_lock::NamespaceLockGuard>,
    ) {
        // Keep nested rollback state off the bucket-creation caller's stored future.
        self.rollback_failed_bucket_creation_inner(bucket, lifecycle_guard, metadata_guard, namespace_guard)
            .boxed()
            .await;
    }

    async fn rollback_failed_bucket_creation_inner(
        &self,
        bucket: &str,
        lifecycle_guard: Option<&rustfs_lock::NamespaceLockGuard>,
        metadata_guard: Option<&rustfs_lock::NamespaceLockGuard>,
        namespace_guard: Option<&rustfs_lock::NamespaceLockGuard>,
    ) {
        let rollback_result = await_bucket_lifecycle_operation(
            lifecycle_guard,
            namespace_guard,
            bucket,
            "failed bucket creation rollback",
            await_bucket_namespace_operation(
                metadata_guard,
                bucket,
                "failed bucket creation rollback metadata transaction",
                async {
                    #[cfg(test)]
                    pause_bucket_creation(bucket, BucketCreationPausePoint::BeforeRollbackPhysicalDeletion).await;
                    let catalog = self.acquire_catalog_cleanup_writer(bucket).await?;
                    let rollback_opts = DeleteBucketOptions {
                        no_lock: true,
                        no_recreate: true,
                        ..Default::default()
                    };
                    if let Err(err) = self
                        .delete_bucket_on_sets(bucket, &rollback_opts)
                        .await
                        .map_err(|rollback_err| to_object_err(rollback_err, vec![bucket]))
                    {
                        warn!(
                            bucket = %bucket,
                            error = ?err,
                            "failed bucket creation rollback did not remove every physical bucket volume"
                        );
                        return Ok(());
                    }
                    #[cfg(test)]
                    pause_bucket_creation(bucket, BucketCreationPausePoint::BeforeRollbackMetadataCleanup).await;
                    if let Err(err) = self
                        .cleanup_deleted_bucket_metadata(bucket, false, namespace_guard, &catalog)
                        .await
                    {
                        warn!(
                            bucket = %bucket,
                            error = ?err,
                            "failed bucket creation rollback left internal bucket metadata"
                        );
                    }
                    Ok(())
                },
            ),
        )
        .await;
        // Revocation must outlive the rollback future cancelled by a lost fence.
        if rollback_result.is_err()
            && let Ok(sys) = metadata_sys::require_bucket_metadata_sys_in(&self.ctx)
        {
            let sys = sys.read().await.clone();
            sys.revoke_pending_bucket_creation(bucket).await;
        }
    }

    pub(super) fn handle_make_bucket<'a>(
        &'a self,
        bucket: &'a str,
        opts: &'a MakeBucketOptions,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        let span = tracing::trace_span!("handle_make_bucket", bucket, ?opts);
        Box::pin(
            async move {
                // Serialize against live topology hot-reload cutover so a concurrent
                // `CreateBucket` never straddles two store generations or misses physical
                // bucket directory propagation onto newly expanded pools.
                let gate = self.ctx.bucket_topology_gate();
                let _topology_guard = gate.read().await;
                if let Some(live) = self.ctx.live_store()
                    && !std::ptr::eq(Arc::as_ptr(&live), self as *const Self)
                {
                    return box_make_bucket_future(|| live.handle_make_bucket_inner(bucket, opts, None, None, None)).await;
                }
                // Metadata persistence re-enters native PUT/GET. Keep its full state
                // out of the tracing wrapper's poll frame on bounded runtime stacks.
                box_make_bucket_future(|| self.handle_make_bucket_inner(bucket, opts, None, None, None)).await
            }
            .instrument(span),
        )
    }

    /// Create a managed bucket with its complete identity and encryption in the creation intent.
    /// # Errors
    /// Rejects unsupported creation options and conflicting persisted identities.
    /// Cancellation and partial completion follow the ordinary bucket creation recovery path.
    pub fn make_managed_bucket<'a>(
        &'a self,
        identity: &'a BucketHandle,
        encryption_config_xml: &'a [u8],
        tagging_config_xml: &'a [u8],
        opts: &'a MakeBucketOptions,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        self.make_managed_bucket_with_precheck(
            identity,
            encryption_config_xml,
            tagging_config_xml,
            opts,
            Box::pin(async { Ok(()) }),
        )
    }

    /// Verify the caller's reservation under the creation locks before writing any intent.
    ///
    /// # Errors
    /// Propagates the precheck or managed bucket creation error.
    pub fn make_managed_bucket_with_precheck<'a>(
        &'a self,
        identity: &'a BucketHandle,
        encryption_config_xml: &'a [u8],
        tagging_config_xml: &'a [u8],
        opts: &'a MakeBucketOptions,
        precheck: futures::future::BoxFuture<'a, Result<()>>,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if identity.kind() != BucketKind::Vector
                || opts.force_create
                || opts.no_lock
                || opts.lock_enabled
                || opts.versioning_enabled
            {
                return Err(Error::PreconditionFailed);
            }
            let gate = self.ctx.bucket_topology_gate();
            let _topology_guard = gate.read().await;
            let managed = Some((identity, encryption_config_xml, tagging_config_xml));
            let bucket = identity.storage_bucket_id().as_str();
            if let Some(live) = self.ctx.live_store()
                && !std::ptr::eq(Arc::as_ptr(&live), self as *const Self)
            {
                return box_make_bucket_future(|| live.handle_make_bucket_inner(bucket, opts, managed, Some(precheck), None))
                    .await;
            }
            box_make_bucket_future(|| self.handle_make_bucket_inner(bucket, opts, managed, Some(precheck), None)).await
        })
    }

    /// Publish a fresh bucket with its requested protections in the creation intent.
    ///
    /// # Errors
    /// Rejects an existing bucket, a pending creation, invalid settings or loss of the request fence.
    pub fn provision_bucket<'a>(
        &'a self,
        bucket: &'a str,
        incarnation: Uuid,
        versioning: bool,
        lock: Option<&'a ObjectLockConfiguration>,
        quota: Option<&'a crate::bucket::quota::BucketQuota>,
        attempt: &'a crate::object_api::WriteCommitGuard,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if is_meta_bucketname(bucket) || (lock.is_some() && !versioning) || incarnation.is_nil() {
                return Err(Error::PreconditionFailed);
            }
            let opts = MakeBucketOptions {
                versioning_enabled: versioning,
                lock_enabled: lock.is_some(),
                create_only: true,
                ..Default::default()
            };
            let initial = InitialSettings {
                incarnation,
                lock,
                quota,
                attempt,
            };
            let gate = self.ctx.bucket_topology_gate();
            let _topology = gate.read().await;
            let live = self.ctx.live_store();
            let store = live.as_deref().unwrap_or(self);
            box_make_bucket_future(|| store.handle_make_bucket_inner(bucket, &opts, None, None, Some(initial))).await
        })
    }

    async fn handle_make_bucket_inner(
        &self,
        bucket: &str,
        opts: &MakeBucketOptions,
        managed: Option<(&BucketHandle, &[u8], &[u8])>,
        precheck: Option<futures::future::BoxFuture<'_, Result<()>>>,
        initial: Option<InitialSettings<'_>>,
    ) -> Result<()> {
        if managed.is_none() && bucket.starts_with(crate::bucket::metadata::BUCKET_VECTOR_STORAGE_PREFIX) {
            return Err(Error::PreconditionFailed);
        }

        if !is_meta_bucketname(bucket)
            && let Err(err) = check_valid_bucket_name_strict(bucket)
        {
            return Err(StorageError::BucketNameInvalid(err.to_string()));
        }

        // Lock order: bucket lifecycle -> metadata transaction -> exact bucket namespace.
        let bucket_lifecycle_guard = if !opts.no_lock {
            Some(self.acquire_bucket_lifecycle_write_lock(bucket).await?)
        } else {
            None
        };
        let metadata_transaction_guard = if !opts.no_lock && !is_meta_bucketname(bucket) {
            Some(metadata_sys::acquire_bucket_metadata_transaction_lock_in(&self.ctx, bucket).await?)
        } else {
            None
        };
        let ns_guard = if !opts.no_lock {
            let ns_lock = self.new_ns_lock(bucket, bucket).await?;
            Some(
                await_bucket_namespace_operation(
                    bucket_lifecycle_guard.as_ref(),
                    bucket,
                    "bucket namespace lock acquisition",
                    async {
                        ns_lock.get_write_lock(get_lock_acquire_timeout()).await.map_err(|e| match e {
                            rustfs_lock::error::LockError::QuorumNotReached { required, achieved } => {
                                StorageError::NamespaceLockQuorumUnavailable {
                                    mode: "write",
                                    bucket: bucket.to_string(),
                                    object: bucket.to_string(),
                                    required,
                                    achieved,
                                }
                            }
                            other => StorageError::Lock(other),
                        })
                    },
                )
                .await?,
            )
        } else {
            None
        };
        let ns_guard = ns_guard.map(Arc::new);

        if let Some(precheck) = precheck {
            await_bucket_lifecycle_operation(
                bucket_lifecycle_guard.as_ref(),
                ns_guard.as_deref(),
                bucket,
                "managed bucket reservation check",
                await_bucket_namespace_operation(
                    metadata_transaction_guard.as_ref(),
                    bucket,
                    "managed bucket reservation check",
                    precheck,
                ),
            )
            .await?;
        }
        let existing_bucket_info = match self.get_bucket_info_from_sets(bucket, &BucketOptions::default()).await {
            Ok(info) => Some(info),
            Err(err) => {
                let missing = if opts.create_only {
                    is_err_strict_volume_not_found(&err)
                } else {
                    is_err_bucket_not_found(&err)
                };
                if missing {
                    None
                } else {
                    return Err(to_object_err(err, vec![bucket]));
                }
            }
        };
        let confirmed_missing = existing_bucket_info.is_none();
        if opts.create_only && !confirmed_missing {
            return Err(StorageError::BucketExists(bucket.to_string()));
        }
        let mut retry_metadata = None;
        if confirmed_missing
            && !opts.no_lock
            && !is_meta_bucketname(bucket)
            && let Some(metadata_store) = metadata_sys::object_store_if_initialized_in(&self.ctx).await
            && let Some(old_incarnation) =
                crate::bucket::metadata::load_bucket_incarnation(metadata_store.clone(), bucket).await?
        {
            if initial.is_some() {
                return Err(orphaned_creation_requires_recovery(old_incarnation));
            }
            // A quorum-level absence is not proof that every disk lost the old
            // generation. Verify every disk before resuming an intent or
            // requiring administrator recovery of an old generation.
            self.ensure_bucket_volume_absent_on_all_sets(bucket)
                .await
                .map_err(|error| match error {
                    StorageError::BucketExists(_) => StorageError::InvalidArgument(
                        "CreateBucket".to_string(),
                        "bucket".to_string(),
                        "an old bucket volume remains on disk; administrator recovery refused".to_string(),
                    ),
                    other => other,
                })?;
            let (metadata, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&self.ctx, bucket)
                .boxed()
                .await?;
            let sys = metadata_sys::require_bucket_metadata_sys_in(&self.ctx)?;
            let sys = sys.read().await.clone();
            let proof = sys.pending_bucket_creation(bucket).await;
            let metadata_store = metadata_sys::object_store_in(&self.ctx).await?;
            if !persisted
                || !metadata.bucket_creation_commit_record_present
                || !metadata.needs_bucket_creation_commit()
                || metadata.bucket_incarnation_id != old_incarnation
                || (!metadata.lock_enabled && managed.is_none())
                || (!opts.lock_enabled && managed.is_none())
                || opts.created_at.is_some_and(|created| created != metadata.created)
                || crate::bucket::retirement::is_retired(metadata_store, bucket, old_incarnation).await?
                || !match proof {
                    Some(proof) => proof.versioning_requested == opts.versioning_enabled && proof.matches_metadata(&metadata)?,
                    None => false,
                }
            {
                return Err(orphaned_creation_requires_recovery(old_incarnation));
            }
            retry_metadata = Some(metadata);
        }
        let continuing_creation = retry_metadata.is_some();
        let existing_metadata = if let Some(metadata) = retry_metadata {
            Some(metadata)
        } else if opts.force_create && !confirmed_missing && !is_meta_bucketname(bucket) {
            let (mut metadata, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&self.ctx, bucket).await?;
            if !persisted {
                metadata = BucketMetadata::new(bucket);
                metadata.created = existing_bucket_info
                    .as_ref()
                    .and_then(|info| info.created)
                    .unwrap_or(OffsetDateTime::UNIX_EPOCH);
                // A sidecar left by an interrupted legacy migration is the
                // bucket's published incarnation; keep it rather than minting
                // one that would invalidate fences taken on the stored value.
                // A retired incarnation is residue of a deleted bucket and
                // must not come back.
                let store = metadata_sys::object_store_in(&self.ctx).await?;
                if let Some(stored) = crate::bucket::metadata::load_bucket_incarnation(store.clone(), bucket).await?
                    && !crate::bucket::retirement::is_retired(store, bucket, stored).await?
                {
                    metadata.bucket_incarnation_id = stored;
                }
            } else if !metadata.bucket_incarnation_sidecar && !metadata.bucket_incarnation_id.is_nil() {
                return Err(Error::other(format!(
                    "bucket incarnation sidecar is missing for new-format metadata: {bucket}"
                )));
            } else if !metadata.bucket_incarnation_sidecar {
                metadata.bucket_incarnation_id = Uuid::new_v4();
            }
            Some(metadata)
        } else {
            None
        };

        let mut meta = existing_metadata.unwrap_or_else(|| {
            if confirmed_missing && !is_meta_bucketname(bucket) {
                BucketMetadata::new_with_default_durability(bucket)
            } else {
                BucketMetadata::new(bucket)
            }
        });
        if let Some((identity, encryption, tagging)) = managed {
            let mut expected = meta.clone();
            expected.set_vector_identity(identity)?;
            if continuing_creation || !confirmed_missing {
                if expected.bucket_identity_config_json != meta.bucket_identity_config_json
                    || meta.bucket_incarnation_id != identity.incarnation().as_uuid()
                    || meta.encryption_config_xml != encryption
                    || meta.tagging_config_xml != tagging
                {
                    return Err(Error::PreconditionFailed);
                }
            } else {
                meta.set_vector_identity(identity)?;
                meta.encryption_config_xml = encryption.to_vec();
                meta.tagging_config_xml = tagging.to_vec();
                meta.public_access_block_config_xml = b"<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>true</IgnorePublicAcls><BlockPublicPolicy>true</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>".to_vec();
            }
            meta.validate_managed_configuration()?;
        }
        let existing_incarnation_is_authoritative = meta.bucket_incarnation_sidecar;
        if (confirmed_missing || is_meta_bucketname(bucket)) && !continuing_creation {
            meta.set_created(opts.created_at);
            if managed.is_some() && !meta.tagging_config_xml.is_empty() {
                meta.tagging_config_updated_at = meta.created;
            }

            if opts.versioning_enabled {
                meta.versioning_config_xml =
                    crate::bucket::utils::serialize::<VersioningConfiguration>(&ENABLED_VERSIONING_CONFIG)?;
            }
        }

        // Object Lock enable is one-way, and it must apply to an existing bucket
        // too. Site replication replays make-with-versioning carrying the
        // source's lockEnabled against a destination bucket that already exists;
        // gating this on `confirmed_missing` returned success while leaving the
        // replica unlocked, so replicated versions could be deleted without the
        // retention the source enforces.
        let lock_newly_enabled = opts.lock_enabled && !meta.lock_enabled;
        if opts.lock_enabled && !continuing_creation {
            meta.lock_enabled = true;
            meta.object_lock_config_xml = crate::bucket::utils::serialize(&*crate::store::ENABLED_OBJECT_LOCK_CONFIG)?;
            meta.versioning_config_xml = crate::bucket::utils::serialize::<VersioningConfiguration>(&ENABLED_VERSIONING_CONFIG)?;
        }

        if let Some(settings) = &initial {
            settings.install(&mut meta)?;
        }
        let metadata_persisted_before_physical =
            confirmed_missing && !is_meta_bucketname(bucket) && (opts.lock_enabled || managed.is_some() || initial.is_some());
        if metadata_persisted_before_physical {
            if !continuing_creation {
                // Only the fenced producer that saw neither authoritative
                // metadata nor a sidecar may grant a continuation witness.
                // Unknown observations disable proof, without changing the
                // ordinary fresh creation's persistence and error behavior.
                // An ordinary S3 create must never adopt a provisioning request's pending intent.
                let prior_intent_absent = if !opts.no_lock && initial.is_none() {
                    match metadata_sys::object_store_if_initialized_in(&self.ctx).await {
                        Some(store) => {
                            matches!(crate::bucket::metadata::load_bucket_incarnation(store, bucket).await, Ok(None))
                                && matches!(
                                    metadata_sys::get_config_from_disk_with_presence_in(&self.ctx, bucket).await,
                                    Ok((_, false))
                                )
                        }
                        None => false,
                    }
                } else {
                    false
                };
                let before = if prior_intent_absent {
                    self.native_creation_witnesses(bucket).await
                } else {
                    None
                };
                await_bucket_lifecycle_operation(
                    bucket_lifecycle_guard.as_ref(),
                    ns_guard.as_deref(),
                    bucket,
                    "bucket metadata creation intent",
                    await_bucket_namespace_operation(
                        metadata_transaction_guard.as_ref(),
                        bucket,
                        "bucket creation metadata transaction",
                        metadata_sys::set_new_bucket_metadata_intent_in(&self.ctx, meta.clone()).boxed(),
                    ),
                )
                .await?;
                #[cfg(test)]
                pause_bucket_creation(bucket, BucketCreationPausePoint::AfterIntentPersistence).await;
                if let Some(before) = before {
                    // Optional proof failure does not change an ordinary fresh create.
                    let _ = self
                        .grant_native_pending_creation(bucket, opts, &meta, &before, || {
                            !bucket_lifecycle_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                                && !metadata_transaction_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                                && !ns_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                        })
                        .await;
                }
            }
            if bucket_lifecycle_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                || metadata_transaction_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                || ns_guard.as_deref().is_some_and(|guard| guard.is_lock_lost())
            {
                if let Ok(sys) = metadata_sys::require_bucket_metadata_sys_in(&self.ctx) {
                    let sys = sys.read().await.clone();
                    sys.revoke_pending_bucket_creation(bucket).await;
                }
                return Err(creation_intent_lock_lost(bucket));
            }
            #[cfg(any(test, feature = "test-util"))]
            if FAIL_BEFORE_BUCKET_PUBLICATION
                .lock()
                .expect("creation fault mutex")
                .remove(bucket)
            {
                return Err(Error::other("injected failure after bucket creation intent persistence"));
            }
        }

        if initial.as_ref().is_some_and(|settings| settings.attempt.is_lock_lost()) {
            return Err(creation_intent_lock_lost(bucket));
        }
        if confirmed_missing && !is_meta_bucketname(bucket) {
            // Fence every scanner cycle that could have observed the namespace
            // before physical creation. Creation may become visible even when a
            // later metadata write or namespace-lock check fails.
            crate::store::list_objects::observe_scanner_namespace_mutations(bucket, 1);
            self.cleanup_bucket_usage(bucket, ns_guard.as_ref()).await?;
        }

        let _invalidate = self.ctx.bucket_validation_caches.invalidate_on_exit(bucket);
        let mut continuation_publication_started = false;
        if let Err(err) = await_bucket_lifecycle_operation(
            bucket_lifecycle_guard.as_ref(),
            ns_guard.as_deref(),
            bucket,
            "physical bucket creation",
            await_bucket_namespace_operation(
                metadata_transaction_guard.as_ref(),
                bucket,
                "bucket creation metadata transaction",
                async {
                    let result = if continuing_creation {
                        #[cfg(test)]
                        pause_bucket_creation(bucket, BucketCreationPausePoint::BeforeRetryPublication).await;
                        self.continue_native_bucket_creation(bucket, opts, &meta, &mut continuation_publication_started, || {
                            !bucket_lifecycle_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                                && !metadata_transaction_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                                && !ns_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                        })
                        .await
                    } else {
                        if let Ok(sys) = metadata_sys::require_bucket_metadata_sys_in(&self.ctx) {
                            let sys = sys.read().await.clone();
                            sys.revoke_pending_bucket_creation(bucket).await;
                        }
                        self.make_bucket_on_sets(bucket, opts).await
                    };
                    result.map_err(|err| to_object_err(err, vec![bucket]))
                },
            ),
        )
        .await
        {
            if bucket_lifecycle_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                || metadata_transaction_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                || ns_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
            {
                // Loss-select can cancel a continuation before it consumes its pending proof.
                if let Ok(sys) = metadata_sys::require_bucket_metadata_sys_in(&self.ctx) {
                    let sys = sys.read().await.clone();
                    sys.revoke_pending_bucket_creation(bucket).await;
                }
                // A lost fence cannot authorize healing or deleting the original intent.
                return Err(err);
            }
            if continuing_creation && !continuation_publication_started {
                // A refused continuation cannot authorize deleting or healing its original intent.
                return Err(err);
            }
            if is_err_bucket_exists(&err)
                && let Err(heal_err) = self
                    .handle_heal_bucket(
                        bucket,
                        &HealOpts {
                            recreate: true,
                            ..Default::default()
                        },
                    )
                    .await
            {
                warn!("best-effort bucket heal after BucketExists failed: {heal_err}");
            }
            if confirmed_missing && !is_err_bucket_exists(&err) && ns_guard.as_deref().is_none_or(|guard| !guard.is_lock_lost()) {
                error!("make bucket failed: {err}");
                self.rollback_failed_bucket_creation(
                    bucket,
                    bucket_lifecycle_guard.as_ref(),
                    metadata_transaction_guard.as_ref(),
                    ns_guard.as_deref(),
                )
                .await;
            }
            return Err(err);
        };

        let metadata_result = async {
            if metadata_persisted_before_physical {
                return metadata_sys::commit_bucket_metadata_in(&self.ctx, meta).await;
            }
            if is_meta_bucketname(bucket) {
                metadata_sys::set_bucket_metadata_in(&self.ctx, meta).await
            } else if existing_incarnation_is_authoritative && !lock_newly_enabled {
                metadata_sys::commit_bucket_metadata_in(&self.ctx, meta).await
            } else {
                metadata_sys::set_new_bucket_metadata_in(&self.ctx, meta).await
            }
        }
        .await;
        let metadata_lock_lost = bucket_lifecycle_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
            || metadata_transaction_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
            || ns_guard.as_deref().is_some_and(|guard| guard.is_lock_lost());
        if let Err(err) = metadata_result {
            if !metadata_lock_lost {
                self.rollback_failed_bucket_creation(
                    bucket,
                    bucket_lifecycle_guard.as_ref(),
                    metadata_transaction_guard.as_ref(),
                    ns_guard.as_deref(),
                )
                .await;
            }
            return Err(err);
        }
        if metadata_lock_lost {
            return Err(Error::other(format!("bucket metadata initialization lock was lost: {bucket}")));
        }

        if confirmed_missing && !is_meta_bucketname(bucket) {
            // A scanner may have sampled the first fence before the bucket
            // became visible. Fence again after metadata initialization so
            // that snapshot cannot publish as complete.
            crate::store::list_objects::observe_scanner_namespace_mutations(bucket, 1);
        }

        Ok(())
    }

    /// Prove a live bucket generation before repairing missing expansion volumes.
    /// Unlike request validation, repair only needs one erasure set to confirm
    /// existence; an incomplete expansion set is precisely what repair fixes.
    /// Callers must hold the bucket namespace lock through the subsequent heal.
    pub(crate) async fn bucket_exists_for_heal(&self, bucket: &str) -> Result<bool> {
        let sets: Vec<_> = self.bucket_sets().map(|(_, _, set)| set).collect();
        let results = if let Some(limit) = Self::bucket_sets_concurrency_limit(sets.len()) {
            stream::iter(
                sets.into_iter()
                    .map(|set| async move { set.get_bucket_info(bucket, &BucketOptions::default()).await }),
            )
            .buffer_unordered(limit)
            .collect::<Vec<_>>()
            .await
        } else {
            futures::future::join_all(
                sets.into_iter()
                    .map(|set| async move { set.get_bucket_info(bucket, &BucketOptions::default()).await }),
            )
            .await
        };
        let mut first_error = None;
        for result in results {
            match result {
                Ok(_) => return Ok(true),
                Err(err) if is_err_strict_volume_not_found(&err) => {}
                Err(err) if first_error.is_none() => first_error = Some(err),
                Err(_) => {}
            }
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(false),
        }
    }

    #[instrument(level = "trace", skip(self))]
    pub(crate) async fn get_bucket_info_from_sets(&self, bucket: &str, opts: &BucketOptions) -> Result<BucketInfo> {
        self.probe_bucket_sets(|set| async move { set.get_bucket_info(bucket, opts).await })
            .await
    }

    pub(crate) async fn check_bucket_presence_at_read_quorum(&self, bucket: &str) -> Result<()> {
        self.probe_bucket_sets(|set| async move { set.check_bucket_presence_at_read_quorum(bucket).await })
            .await
    }

    async fn probe_bucket_sets<T, F: Future<Output = Result<T>>>(&self, probe: impl Fn(Arc<SetDisks>) -> F) -> Result<T> {
        // One host may participate in several pools after expansion. Resolve the
        // namespace against each erasure set so disks from different pools can
        // never be combined into one bucket quorum.
        // On small/medium clusters keep the full concurrent fanout latency shape;
        // on wide clusters (>32 sets, e.g. 256 sets = 4,096 drives) bound concurrent
        // set probes to avoid 4,096-RPC bursts per node at startup/lookup.
        let sets: Vec<(usize, usize, Arc<SetDisks>)> = self.bucket_sets().collect();
        let mut scoped_results = if let Some(limit) = Self::bucket_sets_concurrency_limit(sets.len()) {
            stream::iter(sets.into_iter().map(|(pool_index, set_index, set)| {
                let result = probe(set);
                async move { (pool_index, set_index, result.await) }
            }))
            .buffer_unordered(limit)
            .collect::<Vec<_>>()
            .await
        } else {
            futures::future::join_all(sets.into_iter().map(|(pool_index, set_index, set)| {
                let result = probe(set);
                async move { (pool_index, set_index, result.await) }
            }))
            .await
        };
        scoped_results.sort_unstable_by_key(|(pool_index, set_index, _)| (*pool_index, *set_index));

        let mut first_success = None;
        for (_, _, result) in scoped_results {
            match result {
                Ok(value) if first_success.is_none() => first_success = Some(value),
                Ok(_) => {}
                Err(err) if is_err_strict_volume_not_found(&err) => {}
                Err(err) => return Err(err),
            }
        }

        first_success.ok_or(Error::VolumeNotFound)
    }

    pub(super) fn handle_get_bucket_info<'a>(
        &'a self,
        bucket: &'a str,
        opts: &'a BucketOptions,
    ) -> futures::future::BoxFuture<'a, Result<BucketInfo>> {
        let span = tracing::trace_span!("handle_get_bucket_info", bucket, ?opts);
        Box::pin(
            async move {
                let mut info = match self.get_bucket_info_from_sets(bucket, opts).await {
                    Ok(info) => info,
                    Err(Error::ErasureWriteQuorum) => return self.get_bucket_info_at_read_quorum(bucket).await,
                    Err(err) => return Err(err),
                };

                if let Ok(sys) = metadata_sys::get_in(&self.ctx, bucket).await {
                    if should_override_created_from_metadata(sys.created) {
                        info.created = Some(sys.created);
                    }
                    info.versioning = sys.versioning();
                    info.object_locking = sys.object_locking();
                }

                Ok(info)
            }
            .instrument(span),
        )
    }

    async fn get_bucket_info_at_read_quorum(&self, bucket: &str) -> Result<BucketInfo> {
        // Lock order: bucket lifecycle -> internal metadata object read locks.
        // Keep create/delete from changing the namespace while a read quorum
        // confirms both physical presence and persisted bucket metadata.
        let guard = self.acquire_bucket_lifecycle_read_lock(bucket).await?;
        await_bucket_namespace_operation(Some(&guard), bucket, "bucket read quorum validation", async {
            let mut info = self
                .probe_bucket_sets(|set| async move { set.stat_bucket_with_quorum(bucket, BucketInfoQuorum::Read).await })
                .await?;
            let (metadata, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&self.ctx, bucket).await?;
            if !persisted {
                // A minority of directories left by failed creation is not an
                // authoritative bucket. Never turn fabricated defaults into
                // permission to serve degraded reads.
                return Err(Error::ErasureReadQuorum);
            }
            if (metadata.lock_enabled || metadata.bucket_kind()? == BucketKind::Vector)
                && !metadata.bucket_creation_committed
                && !metadata.bucket_retirement_committed
            {
                return Err(Error::ErasureWriteQuorum);
            }
            if metadata.name != bucket {
                return Err(Error::FileCorrupt);
            }
            if should_override_created_from_metadata(metadata.created) {
                info.created = Some(metadata.created);
            }
            info.versioning = metadata.versioning();
            info.object_locking = metadata.object_locking();
            Ok(info)
        })
        .await
    }

    pub(super) fn handle_list_bucket<'a>(
        &'a self,
        opts: &'a BucketOptions,
    ) -> futures::future::BoxFuture<'a, Result<Vec<BucketInfo>>> {
        let span = tracing::trace_span!("handle_list_bucket", ?opts);
        Box::pin(
            async move {
                // TODO(backlog): support cached bucket listing via opts.cached
                // Bound wide-cluster (>32 sets) ListVolumes fanout so a single ListBuckets
                // or background maintenance call does not fire 256*16=4,096 concurrent RPCs
                // at once and saturate peer drive I/O slots (BUG-NEW-42).
                let total_sets: usize = self.pools.iter().map(|pool| pool.disk_set.len()).sum();
                let max_concurrency = Self::bucket_sets_concurrency_limit(total_sets).unwrap_or(usize::MAX);
                Ok(self
                    .list_bucket_from_sets(opts, max_concurrency, BucketInfoQuorum::Write, BucketListScope::All)
                    .await?
                    .buckets)
            }
            .instrument(span),
        )
    }

    pub fn list_bucket_for_scanner<'a>(
        &'a self,
        opts: &'a BucketOptions,
    ) -> futures::future::BoxFuture<'a, Result<crate::cluster::rpc::ScannerBucketListing>> {
        Box::pin(async move {
            self.list_bucket_from_sets(opts, SCANNER_BUCKET_LIST_SET_CONCURRENCY, BucketInfoQuorum::Write, BucketListScope::All)
                .await
        })
    }

    /// Discover candidates for metadata initialization at each set's namespace
    /// read quorum. Metadata loading still validates persisted configuration;
    /// this listing must not be used as a complete scanner or mutation view.
    pub fn list_buckets_for_metadata_startup(&self) -> futures::future::BoxFuture<'_, Result<Vec<BucketInfo>>> {
        const STARTUP_BUCKET_LIST_SET_CONCURRENCY: usize = 16;
        Box::pin(async move {
            Ok(self
                .list_bucket_from_sets(
                    &BucketOptions {
                        no_metadata: true,
                        ..Default::default()
                    },
                    STARTUP_BUCKET_LIST_SET_CONCURRENCY,
                    BucketInfoQuorum::Read,
                    BucketListScope::All,
                )
                .await?
                .buckets)
        })
    }

    /// Preserve namespace completeness for administrator traversal. A scoped
    /// request must not depend on unrelated sets being available.
    pub fn list_buckets_for_admin_heal(
        &self,
        selector: Option<DiskSetSelector>,
    ) -> futures::future::BoxFuture<'_, Result<crate::cluster::rpc::ScannerBucketListing>> {
        Box::pin(async move {
            self.list_bucket_from_sets(
                &BucketOptions {
                    no_metadata: true,
                    ..Default::default()
                },
                SCANNER_BUCKET_LIST_SET_CONCURRENCY,
                BucketInfoQuorum::HealCandidates,
                selector.map_or(BucketListScope::All, BucketListScope::Set),
            )
            .await
        })
    }

    /// Keep the write quorum for every eligible set. Suspended pools may
    /// lack namespace quorum and cannot contribute to a rebalance plan.
    pub(crate) async fn list_rebalance_buckets(&self, pools: &crate::core::pools::PoolMeta) -> Result<Vec<String>> {
        let listing = self
            .list_bucket_from_sets(
                &BucketOptions {
                    no_metadata: true,
                    ..Default::default()
                },
                SCANNER_BUCKET_LIST_SET_CONCURRENCY,
                BucketInfoQuorum::Write,
                BucketListScope::Rebalance(pools),
            )
            .await?;
        Ok(listing.buckets.into_iter().map(|bucket| bucket.name).collect())
    }

    async fn list_bucket_from_sets(
        &self,
        opts: &BucketOptions,
        max_concurrency: usize,
        quorum: BucketInfoQuorum,
        scope: BucketListScope<'_>,
    ) -> Result<crate::cluster::rpc::ScannerBucketListing> {
        let sets = self
            .bucket_sets()
            .filter(|(pool, set, _)| match &scope {
                BucketListScope::All => true,
                BucketListScope::Set(selector) => selector.pool_idx == *pool && selector.set_idx == *set,
                BucketListScope::Rebalance(pools) => !pools.is_suspended(*pool),
            })
            .collect::<Vec<_>>();
        let set_count = sets.len();
        let concurrency = bucket_list_set_concurrency(set_count, max_concurrency);
        let mut set_listings = stream::iter(sets.into_iter().map(move |(pool_index, set_index, set)| async move {
            set.list_bucket_with_quorum(quorum)
                .await
                .map(|listing| (pool_index, set_index, listing))
        }))
        .buffer_unordered(concurrency);
        let mut topology_complete = set_count != 0;
        let mut all_sets_responsive = set_count != 0;
        let mut bucket_map = BTreeMap::<String, BucketInfo>::new();
        let mut divergent_buckets = std::collections::BTreeSet::<String>::new();
        let mut scoped_buckets = Vec::with_capacity(set_count);
        while let Some(set_listing) = set_listings.next().await {
            let (pool_index, set_index, set_listing) = set_listing?;
            all_sets_responsive &= set_listing.all_disks_responded;
            topology_complete &= set_listing.topology_complete;
            divergent_buckets.extend(set_listing.divergent_buckets);
            for bucket in &set_listing.buckets {
                bucket_map.entry(bucket.name.clone()).or_insert_with(|| bucket.clone());
            }
            scoped_buckets.push(crate::cluster::rpc::ScannerSetBucketListing {
                pool_index,
                set_index,
                buckets: set_listing.buckets,
            });
        }
        scoped_buckets.sort_unstable_by_key(|scope| (scope.pool_index, scope.set_index));
        let mut listing = crate::cluster::rpc::ScannerBucketListing {
            buckets: bucket_map.into_values().collect(),
            set_buckets: scoped_buckets,
            topology_complete,
            divergent_buckets: if all_sets_responsive {
                divergent_buckets.into_iter().collect()
            } else {
                Vec::new()
            },
        };

        if !opts.no_metadata {
            for bucket in &mut listing.buckets {
                if let Ok(created) = metadata_sys::created_at_in(&self.ctx, &bucket.name).await
                    && should_override_created_from_metadata(created)
                {
                    bucket.created = Some(created);
                }
            }
            let created_by_bucket = listing
                .buckets
                .iter()
                .map(|bucket| (bucket.name.as_str(), bucket.created))
                .collect::<BTreeMap<_, _>>();
            for scope in &mut listing.set_buckets {
                for bucket in &mut scope.buckets {
                    if let Some(created) = created_by_bucket.get(bucket.name.as_str()) {
                        bucket.created = *created;
                    }
                }
            }
        }

        Ok(listing)
    }

    async fn scanner_bucket_volume_presence(&self, bucket: &str) -> Vec<BucketVolumePresence> {
        let mut sets = self.all_set_disks();
        sets.sort_unstable_by_key(|set| (set.pool_index, set.set_index));
        let mut slots = Vec::new();
        for set in sets {
            for disk in set.disk_inventory().await {
                slots.push(disk);
            }
        }
        let bucket = bucket.to_string();
        let mut results = vec![BucketVolumePresence::Unavailable; slots.len()];
        let mut probes = stream::iter(slots.into_iter().enumerate().map(|(idx, disk)| {
            let bucket = bucket.clone();
            async move {
                let state = match disk {
                    Some(disk) => match disk.stat_volume(&bucket).await {
                        Ok(_) => BucketVolumePresence::Present,
                        Err(DiskError::VolumeNotFound) => BucketVolumePresence::Missing,
                        Err(_) => BucketVolumePresence::Unavailable,
                    },
                    None => BucketVolumePresence::Unavailable,
                };
                (idx, state)
            }
        }))
        .buffer_unordered(16);
        while let Some((idx, state)) = probes.next().await {
            results[idx] = state;
        }
        results
    }

    /// Run a non-force `heal_bucket` and detect whether any set disk across any pool
    /// (local or remote) transitioned volume presence (`Present <-> Missing`).
    /// This avoids relying on `HealResultItem.before/after.drives`, which remote peer
    /// `HealBucketResponse` RPCs omit and `dispatch_heal_bucket` only returns for `clients[0]`.
    pub async fn heal_divergent_bucket_for_scanner(&self, bucket: &str) -> Result<bool> {
        let before = self.scanner_bucket_volume_presence(bucket).await;
        <Self as crate::storage_api_contracts::heal::HealOperations>::heal_bucket(
            self,
            bucket,
            &rustfs_heal_contracts::heal_channel::HealOpts::default(),
        )
        .await?;
        let after = self.scanner_bucket_volume_presence(bucket).await;
        Ok(bucket_volume_presence_changed(&before, &after))
    }

    pub(super) fn handle_delete_bucket<'a>(
        &'a self,
        bucket: &'a str,
        opts: &'a DeleteBucketOptions,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        let span = tracing::trace_span!("handle_delete_bucket", bucket, ?opts);
        Box::pin(
            async move {
                self.handle_delete_bucket_with_diagnostic_budget(bucket, opts, BucketDeleteDiagnosticBudget::new())
                    .await
            }
            .instrument(span),
        )
    }

    async fn handle_delete_bucket_with_diagnostic_budget(
        &self,
        bucket: &str,
        opts: &DeleteBucketOptions,
        diagnostic_budget: BucketDeleteDiagnosticBudget,
    ) -> Result<()> {
        self.delete_bucket_capturing_notification(bucket, opts, diagnostic_budget, false, false, None)
            .await
            .map(|_| ())
    }

    /// Deletes `bucket` for a peer that has deleted its own at `deleted_at`. If a bucket of this name was created later,
    /// it is another one: it stays, and the answer is `false`. With `settings_since`, a bucket that was given a setting
    /// after that time is refused as not empty.
    ///
    /// This is decided on the persisted metadata under the locks of the deletion, so neither a bucket that is created
    /// again meanwhile nor an outdated cache on this node can lead to the loss of the wrong one. The deletion is not
    /// passed to other nodes with a condition: a node of an older version would ignore it.
    ///
    /// # Errors
    /// Returns the same deletion failures as `delete_bucket`. An existing bucket whose metadata is missing or cannot be
    /// read is an error as well.
    pub fn delete_replicated_bucket<'a>(
        &'a self,
        bucket: &'a str,
        force: bool,
        deleted_at: OffsetDateTime,
        settings_since: Option<OffsetDateTime>,
    ) -> futures::future::BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let opts = DeleteBucketOptions {
                force,
                srdelete_op: if force {
                    SRBucketDeleteOp::Purge
                } else {
                    SRBucketDeleteOp::MarkDelete
                },
                ..Default::default()
            };
            let deletion = ReplicatedBucketDeletion {
                deleted_at,
                settings_since,
            };
            let outcome = self
                .delete_bucket_capturing_notification(
                    bucket,
                    &opts,
                    BucketDeleteDiagnosticBudget::new(),
                    false,
                    false,
                    Some(&deletion),
                )
                .await?;
            Ok(matches!(outcome, BucketDeletionOutcome::Deleted(_)))
        })
    }

    /// Deletes a bucket and captures its final notification metadata under the
    /// lifecycle, metadata-transaction and namespace fences. No cached rules are used.
    /// Missing or unreadable metadata yields no notification authority.
    ///
    /// # Errors
    /// Returns the same deletion failures as `delete_bucket`; capture is returned
    /// only after deletion succeeds, with the same cancellation/partial-delete contract.
    pub fn delete_bucket_with_notification<'a>(
        &'a self,
        bucket: &'a str,
        force: bool,
    ) -> futures::future::BoxFuture<'a, Result<Option<Arc<crate::bucket::metadata::BucketMetadata>>>> {
        self.delete_bucket_with_notification_inner(bucket, force, false)
    }

    /// Deletes a bucket and captures its final notification metadata while the
    /// caller already holds the table-bucket publication write lock. The
    /// physical delete skips re-acquiring that lock, so the caller's fence must
    /// span the whole operation.
    pub fn delete_bucket_with_notification_under_publication_lock<'a>(
        &'a self,
        bucket: &'a str,
        force: bool,
    ) -> futures::future::BoxFuture<'a, Result<Option<Arc<crate::bucket::metadata::BucketMetadata>>>> {
        self.delete_bucket_with_notification_inner(bucket, force, true)
    }

    fn delete_bucket_with_notification_inner<'a>(
        &'a self,
        bucket: &'a str,
        force: bool,
        publication_lock_held: bool,
    ) -> futures::future::BoxFuture<'a, Result<Option<Arc<crate::bucket::metadata::BucketMetadata>>>> {
        // Preserve the boxed native-operation boundary instead of propagating the
        // deletion state machine through request and gateway futures.
        Box::pin(async move {
            self.delete_bucket_capturing_notification(
                bucket,
                &DeleteBucketOptions {
                    force,
                    ..Default::default()
                },
                BucketDeleteDiagnosticBudget::new(),
                true,
                publication_lock_held,
                None,
            )
            .await
            .map(|outcome| match outcome {
                BucketDeletionOutcome::Deleted(notification) => notification,
                BucketDeletionOutcome::Superseded => None,
            })
        })
    }

    async fn delete_bucket_capturing_notification(
        &self,
        bucket: &str,
        opts: &DeleteBucketOptions,
        diagnostic_budget: BucketDeleteDiagnosticBudget,
        capture_notification: bool,
        publication_lock_held: bool,
        replicated: Option<&ReplicatedBucketDeletion>,
    ) -> Result<BucketDeletionOutcome> {
        if is_meta_bucketname(bucket) {
            return Err(StorageError::BucketNameInvalid(bucket.to_string()));
        }

        if let Err(err) = check_valid_bucket_name(bucket) {
            return Err(StorageError::BucketNameInvalid(err.to_string()));
        }

        // Bucket deletion is a publication mutation too: a durable catalog
        // backup must not enumerate or verify table objects while their
        // containing bucket is being physically removed. Acquire this fence
        // before the lifecycle and namespace locks to match object writers.
        // `no_lock` is reserved for callers that already own the enclosing
        // mutation locks (for example, failed bucket-creation rollback), and
        // `publication_lock_held` for callers that own exactly this fence (the
        // table-catalog delete holds it across retirement and removal).
        let publication_guard = if !opts.no_lock && !publication_lock_held {
            Some(self.acquire_bucket_publication_write_lock(bucket).await?)
        } else {
            None
        };

        await_bucket_namespace_operation(
            publication_guard.as_ref(),
            bucket,
            "table-bucket publication fence during bucket deletion",
            self.handle_delete_bucket_under_publication_lock(bucket, opts, diagnostic_budget, capture_notification, replicated),
        )
        .await
    }

    /// Settle pending delete-recovery transactions (non-destructive, `explicit_delete = false`)
    /// before failing ordinary `DeleteBucket` on unsettled transaction journals or stale
    /// copies left on returning partitioned peers. Raw metadata-less residue with no valid
    /// delete-recovery transaction is never removed.
    ///
    /// Runs inside a detached task guarded by the caller's bucket lifecycle and namespace
    /// locks so cancellation or lock loss never drops active settlement ownership mid-commit,
    /// and propagates recovery, conflict, corruption, and lock-loss errors instead of
    /// swallowing them.
    async fn settle_pending_delete_recovery_for_bucket_delete(
        &self,
        bucket: &str,
        sample_object: Option<&str>,
        lifecycle_guard: Option<&Arc<rustfs_lock::NamespaceLockGuard>>,
        ns_guard: Option<&Arc<rustfs_lock::NamespaceLockGuard>>,
    ) -> Result<bool> {
        if is_meta_bucketname(bucket) || self.ctx.lock_manager().is_disabled() {
            return Ok(false);
        }
        let Some(lifecycle_guard) = lifecycle_guard else {
            return Ok(false);
        };
        if lifecycle_guard.is_lock_lost() {
            return Err(bucket_recovery_lock_unavailable(bucket, BUCKET_LIFECYCLE_LOCK_OBJECT));
        }
        if ns_guard.is_some_and(|guard| guard.is_lock_lost()) {
            return Err(bucket_recovery_lock_unavailable(bucket, bucket));
        }
        let movement_gate = self.ctx.data_movement_operation_gate();
        let Ok(movement_guard) = movement_gate.try_read_owned() else {
            return Ok(false);
        };
        let Some(store) = metadata_sys::object_store_if_initialized_in(&self.ctx).await else {
            return Ok(false);
        };
        let Some(incarnation) = await_bucket_lifecycle_operation(
            Some(lifecycle_guard.as_ref()),
            ns_guard.map(Arc::as_ref),
            bucket,
            "bucket delete recovery incarnation lookup",
            crate::bucket::metadata::load_bucket_incarnation(store, bucket),
        )
        .await?
        else {
            return Ok(false);
        };

        let mut eligible_pools = Vec::with_capacity(self.pools.len());
        for pool in &self.pools {
            if !self.is_suspended(pool.pool_idx).await && !self.is_pool_rebalancing(pool.pool_idx).await {
                eligible_pools.push(Arc::clone(pool));
            }
        }
        if eligible_pools.is_empty() {
            return Ok(false);
        }

        // Probe read-only first so genuinely non-empty buckets and raw metadata-less residue
        // never trigger `begin_namespace_commit_for_bucket` or advance scanner mutation fences.
        let any_pending = await_bucket_lifecycle_operation(
            Some(lifecycle_guard.as_ref()),
            ns_guard.map(Arc::as_ref),
            bucket,
            "bucket delete recovery pre-probe",
            async {
                if let Some(object) = sample_object {
                    for pool in &eligible_pools {
                        let set = pool.get_disks_by_key(object);
                        if set.has_pending_delete_recovery_transactions(bucket, Some(object)).await {
                            return Ok(true);
                        }
                    }
                    Ok(false)
                } else {
                    for pool in &eligible_pools {
                        for set in &pool.disk_set {
                            if set.has_pending_delete_recovery_transactions(bucket, None).await {
                                return Ok(true);
                            }
                        }
                    }
                    Ok(false)
                }
            },
        )
        .await?;
        if !any_pending {
            return Ok(false);
        }

        let ctx = Arc::clone(&self.ctx);
        let bucket_owned = bucket.to_owned();
        let sample_object_owned = sample_object.map(str::to_owned);
        let lifecycle_owned = Arc::clone(lifecycle_guard);
        let ns_owned = ns_guard.cloned();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);

        // Execute recovery on the instance's detached mutation tracker so dropping or
        // cancelling this future never drops lock/namespace ownership while a set commit
        // is still running, while `await_bucket_lifecycle_operation` fences lock loss.
        await_bucket_lifecycle_operation(
            Some(lifecycle_guard.as_ref()),
            ns_guard.map(Arc::as_ref),
            bucket,
            "bucket delete recovery settlement",
            async {
                self.run_detached_mutation(async move {
                    let _movement_guard = movement_guard;
                    let made_progress = |summary: &crate::set_disk::DeleteRecoverySummary| {
                        summary.committed > 0
                            || summary.rolled_back > 0
                            || summary.reclaimed > 0
                            || summary.discarded_write_backups > 0
                    };
                    let check_locks = || -> Result<()> {
                        if lifecycle_owned.is_lock_lost() {
                            return Err(bucket_recovery_lock_unavailable(&bucket_owned, BUCKET_LIFECYCLE_LOCK_OBJECT));
                        }
                        if ns_owned.as_ref().is_some_and(|guard| guard.is_lock_lost()) {
                            return Err(bucket_recovery_lock_unavailable(&bucket_owned, &bucket_owned));
                        }
                        Ok(())
                    };
                    let check_summary = |summary: &crate::set_disk::DeleteRecoverySummary, object_hint: &str| -> Result<()> {
                        check_locks()?;
                        if summary.blocked > 0
                            && let Some(conflict) = summary.generation_conflict_error(&bucket_owned, object_hint)
                        {
                            return Err(conflict);
                        }
                        if summary.failed > 0 {
                            return Err(StorageError::FileCorrupt);
                        }
                        Ok(())
                    };

                    check_locks()?;
                    let can_commit =
                        || !lifecycle_owned.is_lock_lost() && ns_owned.as_ref().is_none_or(|guard| !guard.is_lock_lost());
                    let namespace_owner: Arc<dyn Send + Sync> = Arc::new((
                        Arc::clone(&lifecycle_owned),
                        ns_owned.clone(),
                        ctx.begin_namespace_commit_for_bucket(&bucket_owned),
                    ));
                    let recovery_context = crate::set_disk::DeleteRecoveryContext {
                        dry_run: false,
                        explicit_delete: false,
                        classify_generation_conflicts: true,
                        namespace_owner: Some(namespace_owner),
                        ..crate::set_disk::DeleteRecoveryContext::new(Some(incarnation), &can_commit)
                    };

                    let mut settled_any = false;
                    if let Some(ref object) = sample_object_owned {
                        for pool in &eligible_pools {
                            check_locks()?;
                            let set = pool.get_disks_by_key(object);
                            let summary = set
                                .recover_delete_object_with_bucket_ns_lock(
                                    &bucket_owned,
                                    object,
                                    ns_owned.as_ref(),
                                    recovery_context.clone(),
                                )
                                .await
                                .map_err(|err| to_object_err(err.into(), vec![bucket_owned.as_str(), object.as_str()]))?;
                            check_summary(&summary, object)?;
                            if made_progress(&summary) {
                                settled_any = true;
                            }
                        }
                        if !settled_any {
                            check_locks()?;
                            return Ok(false);
                        }
                    }

                    let mut progressed = settled_any;
                    'pools: for pool in &eligible_pools {
                        for set in &pool.disk_set {
                            check_locks()?;
                            if tokio::time::Instant::now() >= deadline {
                                break 'pools;
                            }
                            let summary = set
                                .recover_delete_bucket_with_bucket_ns_lock(
                                    &bucket_owned,
                                    ns_owned.as_ref(),
                                    recovery_context.clone(),
                                )
                                .await
                                .map_err(|err| to_object_err(err.into(), vec![bucket_owned.as_str()]))?;
                            check_summary(&summary, "")?;
                            if made_progress(&summary) {
                                progressed = true;
                            }
                        }
                    }
                    check_locks()?;
                    Ok(progressed)
                })
                .await?
            },
        )
        .await
    }

    async fn handle_delete_bucket_under_publication_lock(
        &self,
        bucket: &str,
        opts: &DeleteBucketOptions,
        mut diagnostic_budget: BucketDeleteDiagnosticBudget,
        capture_notification: bool,
        replicated: Option<&ReplicatedBucketDeletion>,
    ) -> Result<BucketDeletionOutcome> {
        let bucket_lifecycle_guard = if !opts.no_lock {
            Some(Arc::new(self.acquire_bucket_lifecycle_write_lock(bucket).await?))
        } else {
            None
        };
        // Match metadata migration: lifecycle -> metadata transaction ->
        // bucket namespace. Holding the transaction while waiting for the
        // namespace prevents a migration writer and force delete from
        // acquiring these two locks in opposite orders.
        let metadata_transaction = if (opts.force || capture_notification || replicated.is_some()) && !is_meta_bucketname(bucket)
        {
            Some(
                await_bucket_namespace_operation(
                    bucket_lifecycle_guard.as_deref(),
                    bucket,
                    "Object Lock metadata transaction acquisition",
                    crate::bucket::metadata_sys::acquire_bucket_metadata_transaction_read_lock_in(&self.ctx, bucket),
                )
                .await?,
            )
        } else {
            None
        };
        let ns_guard = if !opts.no_lock {
            let ns_lock = self.new_ns_lock(bucket, bucket).await?;
            Some(
                await_bucket_namespace_operation(
                    bucket_lifecycle_guard.as_deref(),
                    bucket,
                    "bucket namespace lock acquisition",
                    async {
                        ns_lock.get_write_lock(get_lock_acquire_timeout()).await.map_err(|e| match e {
                            rustfs_lock::error::LockError::QuorumNotReached { required, achieved } => {
                                StorageError::NamespaceLockQuorumUnavailable {
                                    mode: "write",
                                    bucket: bucket.to_string(),
                                    object: bucket.to_string(),
                                    required,
                                    achieved,
                                }
                            }
                            other => StorageError::Lock(other),
                        })
                    },
                )
                .await?,
            )
        } else {
            None
        };
        let ns_guard = ns_guard.map(Arc::new);

        let sr_mark_delete = opts.srdelete_op == SRBucketDeleteOp::MarkDelete;
        let sr_purge = opts.srdelete_op == SRBucketDeleteOp::Purge;
        let sr_delete = sr_mark_delete || sr_purge;
        let mut delete_opts = opts.clone();
        let bucket_exists = match self.get_bucket_info_from_sets(bucket, &BucketOptions::default()).await {
            Ok(_) => true,
            Err(err) => {
                if is_err_strict_volume_not_found(&err) && sr_delete {
                    false
                } else if is_err_strict_volume_not_found(&err) {
                    return Err(StorageError::BucketNotFound(bucket.to_string()));
                } else {
                    return Err(to_object_err(err, vec![bucket]));
                }
            }
        };
        if bucket_exists && let Some(deletion) = replicated {
            let (metadata, persisted) = await_bucket_lifecycle_operation(
                bucket_lifecycle_guard.as_deref(),
                ns_guard.as_deref(),
                bucket,
                "bucket metadata read for a replicated deletion",
                metadata_sys::get_config_from_disk_with_presence_in(&self.ctx, bucket),
            )
            .await
            .map_err(|err| {
                if is_err_bucket_not_found(&err) {
                    unknown_bucket_generation()
                } else {
                    err
                }
            })?;
            if !deletion.applies_to(bucket, &metadata, persisted)? {
                return Ok(BucketDeletionOutcome::Superseded);
            }
        }
        if bucket_exists {
            validate_table_bucket_delete_guard(&self.ctx, bucket).await?;

            if !opts.force {
                let mut blocker = inspect_bucket_delete_local_blocker(&self.ctx, bucket, &mut diagnostic_budget).await?;
                let retry_settlement_sample = match &blocker {
                    Some((
                        BucketDeleteBlockerKind::VisibleVersion
                        | BucketDeleteBlockerKind::TierFreeVersion
                        | BucketDeleteBlockerKind::UnknownXlMeta,
                        residue,
                        _,
                    )) => {
                        let sample = residue
                            .sample
                            .as_deref()
                            .and_then(|sample| sample.strip_suffix(&format!("/{}", crate::disk::STORAGE_FORMAT_FILE)))
                            .filter(|object| !object.is_empty());
                        Some(sample)
                    }
                    Some((
                        BucketDeleteBlockerKind::OrphanDirectory | BucketDeleteBlockerKind::DiagnosticBudgetExceeded,
                        _,
                        _,
                    )) => Some(None),
                    None => None,
                };
                if let Some(sample_object) = retry_settlement_sample
                    && self
                        .settle_pending_delete_recovery_for_bucket_delete(
                            bucket,
                            sample_object,
                            bucket_lifecycle_guard.as_ref(),
                            ns_guard.as_ref(),
                        )
                        .await?
                {
                    let mut retry_budget = BucketDeleteDiagnosticBudget::new();
                    blocker = inspect_bucket_delete_local_blocker(&self.ctx, bucket, &mut retry_budget).await?;
                }
                if let Some((kind, residue, err)) = blocker {
                    record_bucket_delete_blocker(bucket, kind, &residue);
                    return Err(err);
                }
                delete_opts.force_if_empty = true;
            }
        }

        // Keep configuration changes fenced until data deletion finishes;
        // a force delete cannot bypass any Object Lock protection.
        let object_lock_incarnation = if bucket_exists
            && opts.force
            && let Some(guard) = metadata_transaction.as_ref()
        {
            let (state, incarnation, _) =
                crate::bucket::metadata_sys::get_object_lock_config_and_incarnation_from_disk_with_guard_in(
                    &self.ctx,
                    bucket,
                    Some(ns_guard.as_deref().unwrap_or(guard)),
                    None,
                )
                .await?;
            match state {
                crate::bucket::metadata_sys::ObjectLockConfigState::ConfirmedAbsent => Some(incarnation),
                crate::bucket::metadata_sys::ObjectLockConfigState::Configured { .. } => {
                    return Err(StorageError::PrefixAccessDenied(bucket.to_owned(), String::new()));
                }
                crate::bucket::metadata_sys::ObjectLockConfigState::Fabricated => {
                    return Err(StorageError::FileCorrupt);
                }
            }
        } else {
            None
        };

        if sr_delete && !bucket_exists {
            delete_opts.force_if_empty = true;
        }

        #[cfg(test)]
        crate::cluster::rpc::peer_s3_client::pause_after_delete_bucket_empty_scan().await;

        let catalog = await_bucket_lifecycle_operation(
            bucket_lifecycle_guard.as_deref(),
            ns_guard.as_deref(),
            bucket,
            "catalog cleanup lock acquisition",
            self.acquire_catalog_cleanup_writer(bucket),
        )
        .await?;
        if sr_mark_delete {
            await_bucket_lifecycle_operation(
                bucket_lifecycle_guard.as_deref(),
                ns_guard.as_deref(),
                bucket,
                "bucket delete marker creation",
                await_bucket_namespace_operation(
                    metadata_transaction.as_ref(),
                    bucket,
                    "Object Lock configuration fence during bucket retirement",
                    self.mark_bucket_deleted(bucket),
                ),
            )
            .await?;
        }

        // Capture the authoritative old identity before its namespace disappears.
        // Legacy buckets without a stamp cannot produce retirement authority.
        let retirement = if bucket_exists && bucket_lifecycle_guard.is_some() && !is_meta_bucketname(bucket) {
            if let Some(store) = metadata_sys::object_store_if_initialized_in(&self.ctx).await {
                if let Some(incarnation) = object_lock_incarnation.as_ref() {
                    Some((store, *incarnation))
                } else {
                    crate::bucket::metadata::load_bucket_incarnation(store.clone(), bucket)
                        .await?
                        .map(|incarnation| (store, incarnation))
                }
            } else {
                None
            }
        } else {
            None
        };

        let notification = if capture_notification && bucket_exists {
            if let Some(store) = metadata_sys::object_store_if_initialized_in(&self.ctx).await {
                crate::bucket::metadata::load_bucket_metadata_parse_with_presence(store, bucket, true)
                    .await
                    .ok()
                    .filter(|(metadata, persisted)| *persisted && !metadata.bucket_incarnation_id.is_nil())
                    .map(|(metadata, _)| Arc::new(metadata))
            } else {
                None
            }
        } else {
            None
        };

        let mut delete_result = await_bucket_namespace_operation(
            bucket_lifecycle_guard.as_deref(),
            bucket,
            "physical bucket deletion",
            await_bucket_namespace_operation(
                metadata_transaction.as_ref(),
                bucket,
                "Object Lock configuration fence during bucket deletion",
                run_physical_bucket_deletion(ns_guard.as_deref(), bucket, async {
                    self.delete_bucket_on_sets(bucket, &delete_opts)
                        .await
                        .map_err(|err| to_object_err(err, vec![bucket]))
                }),
            ),
        )
        .await;
        if delete_opts.force_if_empty
            && matches!(&delete_result, Err(StorageError::BucketNotEmpty(_)))
            && self
                .settle_pending_delete_recovery_for_bucket_delete(
                    bucket,
                    None,
                    bucket_lifecycle_guard.as_ref(),
                    ns_guard.as_ref(),
                )
                .await?
        {
            delete_result = await_bucket_namespace_operation(
                bucket_lifecycle_guard.as_deref(),
                bucket,
                "physical bucket deletion",
                await_bucket_namespace_operation(
                    metadata_transaction.as_ref(),
                    bucket,
                    "Object Lock configuration fence during bucket deletion",
                    run_physical_bucket_deletion(ns_guard.as_deref(), bucket, async {
                        self.delete_bucket_on_sets(bucket, &delete_opts)
                            .await
                            .map_err(|err| to_object_err(err, vec![bucket]))
                    }),
                ),
            )
            .await;
        }
        drop(metadata_transaction);
        if let Err(err) = delete_result
            && (!sr_delete || !is_err_strict_volume_not_found(&err))
        {
            if delete_opts.force_if_empty && matches!(&err, StorageError::BucketNotEmpty(_)) {
                let mut diagnostic_budget = BucketDeleteDiagnosticBudget::new();
                if let Some(blocker) = bucket_delete_local_blocker(&self.ctx, bucket, &mut diagnostic_budget).await? {
                    return Err(blocker);
                }
            }
            return Err(err);
        }

        if let Some((store, incarnation)) = retirement {
            let mut record_opts = ObjectOptions {
                max_parity: true,
                ..Default::default()
            };
            if let Some(guard) = bucket_lifecycle_guard.as_deref() {
                record_opts.add_bucket_lifecycle_lock_guard(guard);
            }
            if let Some(guard) = ns_guard.as_deref() {
                record_opts.add_namespace_lock_guard(guard);
            }
            await_bucket_lifecycle_operation(
                bucket_lifecycle_guard.as_deref(),
                ns_guard.as_deref(),
                bucket,
                "bucket retirement publication",
                crate::bucket::retirement::commit_retirement(store.clone(), bucket, incarnation, &record_opts),
            )
            .await?;
            // The lifecycle fence excludes live reservation owners. A crash-left
            // V1 ledger must not block quota admission after same-name recreation.
            await_bucket_lifecycle_operation(
                bucket_lifecycle_guard.as_deref(),
                ns_guard.as_deref(),
                bucket,
                "retired bucket quota ledger cleanup",
                crate::bucket::quota::reservation::cleanup_retired_bucket_ledger(store, bucket, incarnation),
            )
            .await?;
        }

        self.cleanup_bucket_usage_best_effort(bucket, ns_guard.as_ref()).await;
        #[cfg(test)]
        await_managed_delete_cleanup_pause(bucket).await;

        if let Err(err) = await_metadata_cleanup_lease(
            bucket_lifecycle_guard.as_deref(),
            self.cleanup_deleted_bucket_metadata(bucket, sr_purge, ns_guard.as_deref(), &catalog),
        )
        .await
        {
            warn!(
                bucket = %bucket,
                error = ?err,
                "physical bucket deletion succeeded but metadata cleanup remains pending"
            );
        }
        // A scanner may have sampled the first fence before the physical
        // namespace disappeared. The completion fence invalidates that scan.
        crate::store::list_objects::observe_scanner_namespace_mutations(bucket, 1);
        Ok(BucketDeletionOutcome::Deleted(notification))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BucketVolumePresence {
    Present,
    Missing,
    Unavailable,
}

fn bucket_volume_presence_changed(before: &[BucketVolumePresence], after: &[BucketVolumePresence]) -> bool {
    before.len() != after.len()
        || before.iter().zip(after).any(|(b, a)| {
            matches!(
                (b, a),
                (BucketVolumePresence::Present, BucketVolumePresence::Missing)
                    | (BucketVolumePresence::Missing, BucketVolumePresence::Present)
            )
        })
}

#[cfg(test)]
mod tests {
    async fn with_expired_first_scan<T>(deletion: impl std::future::Future<Output = T>) -> T {
        use crate::store::EXPIRE_FIRST_BUCKET_DELETE_SCAN;

        EXPIRE_FIRST_BUCKET_DELETE_SCAN
            .scope(std::cell::Cell::new(false), async {
                let result = deletion.await;
                assert!(EXPIRE_FIRST_BUCKET_DELETE_SCAN.with(std::cell::Cell::get), "expected a diagnostic scan");
                result
            })
            .await
    }

    #[tokio::test]
    #[serial]
    async fn vector_bucket_metadata_absence_requires_read_quorum() {
        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        assert!(store.vector_bucket_metadata_absent(bucket).await.expect("healthy set"));

        let set = &store.pools[0].disk_set[0];
        let offline = take_set_disks_offline(&store, set, &[1, 2, 3]).await;
        let result = store.vector_bucket_metadata_absent(bucket).await;
        restore_set_disks(&store, set, offline).await;
        let error = result.expect_err("a single missing reply cannot retire a saved cursor");
        assert!(matches!(error, StorageError::InsufficientReadQuorum(_, _)), "{error:?}");
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_delete_removes_identity_and_allows_recreation() {
        let (dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        store
            .make_managed_bucket(&identity, MANAGED_AES_CONFIG, &[], &MakeBucketOptions::default())
            .await
            .expect("managed bucket");
        tokio::fs::create_dir_all(dirs.path().join("pool0-disk0").join(bucket).join("prefix/nested"))
            .await
            .expect("create empty directory remnant");
        let called = AtomicUsize::new(0);
        with_expired_first_scan(store.delete_managed_bucket_with_preparation(&identity, |guard| {
            called.fetch_add(1, Ordering::SeqCst);
            std::future::ready(store.validate_bucket_incarnation_fence(&guard, bucket))
        }))
        .await
        .expect("delete exact empty bucket after scan timeout");
        assert_eq!(called.load(Ordering::SeqCst), 1, "empty bucket preparation count");
        store
            .ensure_bucket_volume_absent_on_all_sets(bucket)
            .await
            .expect("every physical volume removed");
        assert!(matches!(
            store.get_bucket_metadata_from_disk(bucket).await,
            Err(StorageError::ConfigNotFound)
        ));
        assert!(
            crate::bucket::retirement::is_retired(store.clone(), bucket, identity.incarnation().as_uuid())
                .await
                .expect("retirement")
        );
        let replacement = replacement_managed_identity(&identity);
        store
            .make_managed_bucket(&replacement, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("same-name recreation");
        store
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("replacement metadata")
            .validate_bucket_handle(&replacement)
            .expect("new incarnation");
        let result = store
            .delete_managed_bucket_with_preparation(&identity, |_| async { panic!("stale callback") })
            .await;
        assert!(matches!(result, Err(StorageError::PreconditionFailed)), "stale delete: {result:?}");
        store
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("replacement preserved")
            .validate_bucket_handle(&replacement)
            .expect("identity unchanged");
    }

    fn replacement_managed_identity(identity: &BucketHandle) -> BucketHandle {
        BucketHandle::try_from_parts(
            identity.kind(),
            identity.account_namespace_id().clone(),
            identity.region().to_owned(),
            identity.public_name().clone(),
            identity.storage_bucket_id().clone(),
            crate::storage_api_contracts::bucket::BucketIncarnation::try_new(Uuid::new_v4()).expect("new incarnation"),
        )
        .expect("replacement handle")
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_delete_rejects_changed_identity_before_preparation() {
        use crate::storage_api_contracts::bucket::{AccountNamespaceId, BucketKind, BucketPublicName};
        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        store
            .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("managed bucket");
        let variants = [
            (
                BucketKind::General,
                identity.account_namespace_id().clone(),
                identity.region().to_owned(),
                identity.public_name().clone(),
            ),
            (
                BucketKind::Vector,
                identity.account_namespace_id().clone(),
                "us-west-2".into(),
                identity.public_name().clone(),
            ),
            (
                BucketKind::Vector,
                identity.account_namespace_id().clone(),
                identity.region().to_owned(),
                BucketPublicName::try_new("another-name".into()).expect("name"),
            ),
        ];
        assert!(
            AccountNamespaceId::try_new("another-account".into()).is_err(),
            "account identity rejects unsupported values before handle construction"
        );
        for (kind, account, region, name) in variants {
            let wrong = BucketHandle::try_from_parts(
                kind,
                account,
                region,
                name,
                identity.storage_bucket_id().clone(),
                identity.incarnation(),
            )
            .expect("changed handle");
            let result = store
                .delete_managed_bucket_with_preparation(&wrong, |_| async { panic!("wrong identity callback") })
                .await;
            assert!(matches!(result, Err(StorageError::PreconditionFailed)), "identity mismatch: {result:?}");
        }
        store
            .get_bucket_metadata_from_disk(identity.storage_bucket_id().as_str())
            .await
            .expect("preserved metadata")
            .validate_bucket_handle(&identity)
            .expect("preserved identity");
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_delete_preserves_objects_and_multipart_uploads() {
        use crate::storage_api_contracts::multipart::MultipartOperations as _;
        for multipart in [false, true] {
            let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
            metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
            let identity = managed_bucket_identity();
            let bucket = identity.storage_bucket_id().as_str();
            store
                .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
                .await
                .expect("managed bucket");
            let upload = if multipart {
                Some(
                    store
                        .new_multipart_upload(bucket, "candidate", &ObjectOptions::default())
                        .await
                        .expect("incomplete upload"),
                )
            } else {
                store
                    .put_object(
                        bucket,
                        "candidate",
                        &mut PutObjReader::from_vec(b"retained".to_vec()),
                        &ObjectOptions::default(),
                    )
                    .await
                    .expect("stored object");
                None
            };
            let scenario = if multipart {
                "unfinished multipart upload"
            } else {
                "stored object"
            };
            let called = AtomicUsize::new(0);
            let result = with_expired_first_scan(store.delete_managed_bucket_with_preparation(&identity, |_| async {
                called.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }))
            .await;
            assert_eq!(called.load(Ordering::SeqCst), 0, "{scenario}: preparation ran after scan timeout");
            assert!(
                matches!(
                    result,
                    Err(StorageError::BucketNotEmpty(_)) | Err(StorageError::BucketNotEmptyWithDetails { .. })
                ),
                "{scenario}: unexpected deletion result: {result:?}"
            );
            store
                .get_bucket_metadata_from_disk(bucket)
                .await
                .expect("metadata preserved")
                .validate_bucket_handle(&identity)
                .expect("identity preserved");
            if let Some(upload) = upload {
                store
                    .abort_multipart_upload(bucket, "candidate", &upload.upload_id, &ObjectOptions::default())
                    .await
                    .expect("upload remained addressable");
            } else {
                let mut reader = store
                    .get_object_reader(bucket, "candidate", None, Default::default(), &ObjectOptions::default())
                    .await
                    .expect("open preserved object");
                let mut body = Vec::new();
                reader.stream.read_to_end(&mut body).await.expect("read preserved object");
                assert_eq!(body, b"retained");
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_delete_accepts_missing_volume_on_an_online_disk_after_scan_timeout() {
        let (dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        store
            .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("create empty managed bucket");
        tokio::fs::remove_dir(dirs.path().join("pool0-disk0").join(bucket))
            .await
            .expect("one online disk lacks its bucket directory");
        let called = AtomicUsize::new(0);
        with_expired_first_scan(store.delete_managed_bucket_with_preparation(&identity, |_| {
            called.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(()))
        }))
        .await
        .expect("delete empty bucket present on the remaining disks");
        assert_eq!(called.load(Ordering::SeqCst), 1, "preparation count");
        store
            .ensure_bucket_volume_absent_on_all_sets(bucket)
            .await
            .expect("bucket removed");
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn managed_bucket_delete_preserves_symlink_after_scan_timeout() {
        let (dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        store
            .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("create managed bucket");
        let target = dirs.path().join("empty-target");
        tokio::fs::create_dir(&target)
            .await
            .expect("create empty directory outside bucket");
        let link = dirs.path().join("pool0-disk0").join(bucket).join("link");
        tokio::fs::symlink(&target, &link)
            .await
            .expect("create symlink inside bucket");
        let result =
            with_expired_first_scan(store.delete_managed_bucket_with_preparation(&identity, |_| async {
                panic!("symlink must block catalog preparation")
            }))
            .await;
        assert!(
            matches!(result, Err(StorageError::BucketNotEmpty(ref name)) if name == bucket),
            "{result:?}"
        );
        assert_eq!(tokio::fs::read_link(link).await.expect("preserved link"), target);
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_delete_preserves_bucket_after_preparation_failure() {
        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        store
            .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("managed bucket");
        let called = Arc::new(AtomicBool::new(false));
        let observed = called.clone();
        let result = store
            .delete_managed_bucket_with_preparation(&identity, move |_| async move {
                observed.store(true, Ordering::SeqCst);
                Err(StorageError::PreconditionFailed)
            })
            .await;
        assert!(called.load(Ordering::SeqCst), "callback must supply the failure");
        assert!(matches!(result, Err(StorageError::PreconditionFailed)));
        store
            .get_bucket_info(bucket, &BucketOptions::default())
            .await
            .expect("physical bucket preserved");
        store
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("metadata preserved")
            .validate_bucket_handle(&identity)
            .expect("identity preserved");
        assert!(
            !crate::bucket::retirement::is_retired(store.clone(), bucket, identity.incarnation().as_uuid())
                .await
                .expect("not retired")
        );
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_delete_serializes_readers_and_queued_writer() {
        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        store
            .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("managed bucket");
        let first_reader = store
            .acquire_bucket_incarnation_fence(bucket, identity.incarnation().as_uuid())
            .await
            .expect("existing reader");
        let called = Arc::new(AtomicBool::new(false));
        let observed = called.clone();
        let deletion = store.delete_managed_bucket_with_preparation(&identity, move |_| async move {
            observed.store(true, Ordering::SeqCst);
            Ok(())
        });
        tokio::pin!(deletion);
        let manager = store.ctx.lock_manager();
        let manager = manager.as_fast_lock_manager().expect("local manager");
        let initial_waiters = manager.current_lock_counts().1;
        std::future::poll_fn(|cx| match std::future::Future::poll(deletion.as_mut(), cx) {
            std::task::Poll::Pending => std::task::Poll::Ready(()),
            std::task::Poll::Ready(result) => panic!("delete must wait for existing reader: {result:?}"),
        })
        .await;
        assert!(manager.current_lock_counts().1 > initial_waiters, "actual lifecycle writer queue");
        assert!(!called.load(Ordering::SeqCst), "preparation waits for readers");
        let later_reader = store.acquire_bucket_incarnation_fence(bucket, identity.incarnation().as_uuid());
        tokio::pin!(later_reader);
        assert!(futures::poll!(&mut later_reader).is_pending(), "reader cannot pass queued writer");
        drop(first_reader);
        tokio::time::timeout(Duration::from_secs(5), &mut deletion)
            .await
            .expect("delete deadline")
            .expect("empty deletion");
        assert!(called.load(Ordering::SeqCst));
        assert!(
            tokio::time::timeout(Duration::from_secs(5), &mut later_reader)
                .await
                .expect("reader deadline")
                .is_err(),
            "old reader cannot bind deleted identity"
        );
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_delete_rejects_store_replacement_while_queued() {
        let (_first_dirs, first) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(first.clone(), Vec::new()).await;
        let (_second_dirs, second) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(second.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        for store in [&first, &second] {
            store
                .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
                .await
                .expect("independent bucket");
        }
        let lock = first.new_ns_lock(bucket, bucket).await.expect("namespace blocker");
        let blocker = lock.get_read_lock(Duration::from_secs(5)).await.expect("namespace reader");
        let deletion = first.delete_managed_bucket_with_preparation(&identity, |_| async { panic!("replaced store callback") });
        tokio::pin!(deletion);
        let manager = first.ctx.lock_manager();
        let manager = manager.as_fast_lock_manager().expect("local manager");
        let before = manager.current_lock_counts().1;
        std::future::poll_fn(|cx| match std::future::Future::poll(deletion.as_mut(), cx) {
            std::task::Poll::Pending => std::task::Poll::Ready(()),
            std::task::Poll::Ready(result) => panic!("delete must wait for namespace: {result:?}"),
        })
        .await;
        assert!(manager.current_lock_counts().1 > before, "exact namespace writer queued");
        let sys = first.ctx.bucket_metadata_sys().expect("first metadata system");
        *sys.write().await = metadata_sys::BucketMetadataSys::new(second.clone());
        drop(blocker);
        let result = deletion.await;
        assert!(matches!(result, Err(StorageError::PreconditionFailed)), "changed store: {result:?}");
        for store in [&first, &second] {
            store
                .get_bucket_info(bucket, &BucketOptions::default())
                .await
                .expect("both volumes preserved");
            crate::bucket::metadata::load_bucket_metadata_parse(store.clone(), bucket, true)
                .await
                .expect("physical metadata")
                .validate_bucket_handle(&identity)
                .expect("identity preserved");
        }
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_delete_uses_the_captured_instance() {
        let (_first_dirs, first) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(first.clone(), Vec::new()).await;
        let (_second_dirs, second) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(second.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        for store in [&first, &second] {
            store
                .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
                .await
                .expect("independent bucket");
        }
        first
            .delete_managed_bucket_with_preparation(&identity, |_| async { Ok(()) })
            .await
            .expect("selected instance deleted");
        first
            .ensure_bucket_volume_absent_on_all_sets(bucket)
            .await
            .expect("first absent");
        second
            .get_bucket_info(bucket, &BucketOptions::default())
            .await
            .expect("second volume remains");
        second
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("second metadata")
            .validate_bucket_handle(&identity)
            .expect("second identity");
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_delete_reports_strict_cleanup_failure() {
        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        store
            .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("managed bucket");
        let (_pause, entered, release) = super::pause_managed_delete_cleanup(bucket);
        let delete_store = store.clone();
        let delete_identity = identity.clone();
        let mut deletion = tokio::spawn(async move {
            delete_store
                .delete_managed_bucket_with_preparation(&delete_identity, |_| async { Ok(()) })
                .await
        });
        tokio::select! {
            result = entered => result.expect("reached strict cleanup"),
            result = &mut deletion => panic!("must pause after physical deletion and retirement: {result:?}"),
        }
        store
            .ensure_bucket_volume_absent_on_all_sets(bucket)
            .await
            .expect("physical removal completed");
        assert!(
            crate::bucket::retirement::is_retired(store.clone(), bucket, identity.incarnation().as_uuid())
                .await
                .expect("retirement committed")
        );
        let set = &store.pools[0].disk_set[0];
        let offline = take_set_disks_offline(&store, set, &[0, 1, 2]).await;
        release.send(()).expect("release native cleanup");
        let result = deletion.await.expect("delete task");
        assert!(result.is_err(), "strict cleanup cannot report success with three disks unavailable");
        restore_set_disks(&store, set, offline).await;
        let replacement = replacement_managed_identity(&identity);
        assert!(
            store
                .make_managed_bucket(&replacement, &[], &[], &MakeBucketOptions::default())
                .await
                .is_err(),
            "failed cleanup retains old incarnation authority"
        );
        store
            .recover_orphaned_bucket(bucket, identity.incarnation().as_uuid())
            .await
            .expect("recover captured old incarnation");
        store
            .make_managed_bucket(&replacement, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("recreate after recovery");
        store
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("recreated metadata")
            .validate_bucket_handle(&replacement)
            .expect("new identity");
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_delete_rejects_each_expired_guard_before_preparation() {
        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        store
            .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("managed bucket");
        for expired in 0..4 {
            tokio::time::pause();
            let lock = NamespaceLock::new("managed-delete-guard-test".to_owned(), Arc::new(LocalClient::new()));
            let keys = [
                ObjectKey::new(bucket, rustfs_common::table_catalog::TABLE_BUCKET_PUBLICATION_LOCK_PATH),
                ObjectKey::new(bucket, crate::storage_api_contracts::bucket::BUCKET_LIFECYCLE_LOCK_OBJECT),
                ObjectKey::new(RUSTFS_META_BUCKET, metadata_sys::bucket_metadata_transaction_lock_key(bucket)),
                ObjectKey::new(bucket, bucket),
            ];
            let mut guards = Vec::new();
            for (index, key) in keys.into_iter().enumerate() {
                let ttl = if index == expired {
                    Duration::from_millis(20)
                } else {
                    Duration::from_secs(3600)
                };
                let request = LockRequest::new(key, LockType::Exclusive, "delete-test-owner")
                    .with_ttl(ttl)
                    .with_refresh_interval(ttl);
                guards.push(lock.acquire_guard(&request).await.expect("guard acquisition").expect("guard"));
            }
            tokio::time::advance(Duration::from_millis(21)).await;
            for (index, guard) in guards.iter().enumerate() {
                assert_eq!(guard.is_lock_lost(), index == expired, "actual guard expiry");
            }
            let namespace = Arc::new(guards.pop().expect("namespace"));
            let transaction = guards.pop().expect("metadata transaction");
            let lifecycle = Arc::new(crate::store::BucketIncarnationFenceGuard::new(
                Arc::clone(&store.bucket_fence_registry),
                bucket,
                guards.pop().expect("lifecycle"),
                false,
            ));
            let publication = guards.pop().expect("publication");
            let metadata = store.ctx.bucket_metadata_sys().expect("metadata system").read().await.clone();
            let state = super::ManagedBucketDeleteState {
                store: store.clone(),
                metadata,
                publication,
                lifecycle,
                transaction,
                namespace,
            };
            let result = store
                .delete_managed_bucket_under_guards(
                    &identity,
                    &state,
                    |_| async { Ok::<(), std::convert::Infallible>(()) },
                    |_| async { panic!("expired guard callback") },
                    || async { Ok(()) },
                )
                .await;
            assert!(
                matches!(
                    result,
                    Err(crate::storage_api_contracts::bucket::ManagedBucketPrecheckError::Storage(
                        StorageError::NamespaceLockQuorumUnavailable { .. }
                    ))
                ),
                "expired guard: {result:?}"
            );
            tokio::time::resume();
        }
        store
            .get_bucket_info(bucket, &BucketOptions::default())
            .await
            .expect("physical bucket preserved");
        store
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("metadata preserved")
            .validate_bucket_handle(&identity)
            .expect("identity preserved");
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_config_mutation_waits_for_persisting_writer() {
        use crate::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};
        use crate::storage_api_contracts::bucket::ManagedBucketConfigMutation;

        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        store
            .make_managed_bucket(&identity, MANAGED_AES_CONFIG, &[], &MakeBucketOptions::default())
            .await
            .expect("managed bucket");
        let original = store.get_bucket_metadata_from_disk(bucket).await.expect("original metadata");
        let barrier = PutObjectCommitBarrier::install(
            RUSTFS_META_BUCKET,
            &original.save_file_path(),
            PutObjectCommitPause::AfterRenameQuorum,
        );
        let policy = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();
        let first_store = store.clone();
        let first_identity = identity.clone();
        let first_policy = policy.clone();
        let mut first = tokio::spawn(async move {
            first_store
                .mutate_managed_bucket_config(
                    &first_identity,
                    ManagedBucketConfigMutation::PutPolicy {
                        policy_json: first_policy,
                    },
                )
                .await
        });
        tokio::select! {
            () = barrier.wait_until_paused() => {}
            result = &mut first => panic!("policy mutation must reach its persistence barrier: {result:?}"),
        }
        let probe = metadata_sys::ConfigWriteLockProbe::install(bucket);
        let second_store = store.clone();
        let second_identity = identity.clone();
        let mut second = tokio::spawn(async move {
            second_store
                .mutate_managed_bucket_config(
                    &second_identity,
                    ManagedBucketConfigMutation::Tag {
                        tags: BTreeMap::from([("queued".into(), "writer".into())]),
                    },
                )
                .await
        });
        tokio::select! {
            () = probe.wait_until_attempted() => {}
            result = &mut second => panic!("tag mutation must wait for the metadata transaction: {result:?}"),
        }
        assert!(!first.is_finished(), "the policy writer remains paused during persistence");
        assert!(!second.is_finished(), "the tag writer is queued behind the policy writer");
        drop(barrier);
        first.await.expect("policy task").expect("policy persisted");
        second.await.expect("tag task").expect("tag persisted after policy");
        let final_metadata = store.get_bucket_metadata_from_disk(bucket).await.expect("final metadata");
        assert_eq!(final_metadata.policy_config_json, policy);
        assert_eq!(final_metadata.bucket_identity_config_json, original.bucket_identity_config_json);
        assert_eq!(final_metadata.encryption_config_xml, original.encryption_config_xml);
        assert_eq!(
            store.get_bucket_tags_for_policy(bucket).await.expect("merged tags"),
            HashMap::from([("queued".into(), "writer".into())])
        );
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_config_mutation_rejects_recreated_bucket() {
        use crate::storage_api_contracts::bucket::{BucketIncarnation, ManagedBucketConfigMutation};

        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let old = managed_bucket_identity();
        let bucket = old.storage_bucket_id().as_str();
        store
            .make_managed_bucket(&old, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("old bucket");
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("delete old bucket");
        let replacement = BucketHandle::try_from_parts(
            old.kind(),
            old.account_namespace_id().clone(),
            old.region().to_owned(),
            old.public_name().clone(),
            old.storage_bucket_id().clone(),
            BucketIncarnation::try_new(Uuid::new_v4()).expect("new incarnation"),
        )
        .expect("replacement identity");
        store
            .make_managed_bucket(&replacement, MANAGED_AES_CONFIG, &[], &MakeBucketOptions::default())
            .await
            .expect("replacement bucket");
        let before = store
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("replacement metadata");
        assert!(
            store
                .mutate_managed_bucket_config(
                    &old,
                    ManagedBucketConfigMutation::Tag {
                        tags: BTreeMap::from([("old".into(), "request".into())])
                    }
                )
                .await
                .is_err()
        );
        let after = store
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("preserved replacement");
        after
            .validate_bucket_handle(&replacement)
            .expect("replacement identity preserved");
        assert_eq!(after.policy_config_json, before.policy_config_json);
        assert_eq!(after.tagging_config_xml, before.tagging_config_xml);
        assert_eq!(after.encryption_config_xml, before.encryption_config_xml);
        assert_eq!(after.bucket_identity_config_json, before.bucket_identity_config_json);
        assert_eq!(after.tagging_config_updated_at, before.tagging_config_updated_at);
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_config_mutation_rejects_replaced_metadata_store() {
        use crate::storage_api_contracts::bucket::ManagedBucketConfigMutation;

        let (_first_dirs, first) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(first.clone(), Vec::new()).await;
        let (_second_dirs, second) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(second.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        for store in [&first, &second] {
            store
                .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
                .await
                .expect("independent bucket");
        }
        let sys = first.ctx.bucket_metadata_sys().expect("first metadata system");
        *sys.write().await = metadata_sys::BucketMetadataSys::new(second.clone());
        assert!(
            first
                .mutate_managed_bucket_config(
                    &identity,
                    ManagedBucketConfigMutation::Tag {
                        tags: BTreeMap::from([("unexpected".into(), "write".into())])
                    }
                )
                .await
                .is_err()
        );
        for store in [first, second] {
            let metadata =
                crate::bucket::metadata::load_bucket_metadata_parse(store, identity.storage_bucket_id().as_str(), true)
                    .await
                    .expect("physical metadata remains readable");
            metadata.validate_bucket_handle(&identity).expect("identity preserved");
            assert!(metadata.tagging_config_xml.is_empty(), "neither instance accepts the misbound operation");
        }
    }

    use crate::storage_api_contracts::bucket::BucketHandle;
    use std::collections::BTreeMap;

    #[tokio::test]
    #[serial]
    async fn managed_bucket_config_mutation_preserves_identity_and_encryption() {
        use crate::storage_api_contracts::bucket::ManagedBucketConfigMutation;
        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        store
            .make_managed_bucket(&identity, MANAGED_AES_CONFIG, &[], &MakeBucketOptions::default())
            .await
            .expect("managed bucket");
        let original = store.get_bucket_metadata_from_disk(bucket).await.expect("original metadata");
        let policy = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();
        let policy_updated = store
            .mutate_managed_bucket_config(
                &identity,
                ManagedBucketConfigMutation::PutPolicy {
                    policy_json: policy.clone(),
                },
            )
            .await
            .expect("put policy");
        store
            .mutate_managed_bucket_config(
                &identity,
                ManagedBucketConfigMutation::Tag {
                    tags: BTreeMap::from([("team".into(), "search".into()), ("keep".into(), "original".into())]),
                },
            )
            .await
            .expect("add initial tags");
        store
            .mutate_managed_bucket_config(
                &identity,
                ManagedBucketConfigMutation::Tag {
                    tags: BTreeMap::from([("team".into(), "analytics".into()), ("remove".into(), "temporary".into())]),
                },
            )
            .await
            .expect("merge tags");
        let tag_updated = store
            .mutate_managed_bucket_config(
                &identity,
                ManagedBucketConfigMutation::Untag {
                    keys: ["remove".to_owned(), "absent".to_owned()].into_iter().collect(),
                },
            )
            .await
            .expect("remove requested tags");
        let metadata = store.get_bucket_metadata_from_disk(bucket).await.expect("updated metadata");
        metadata.validate_bucket_handle(&identity).expect("complete identity");
        assert_eq!(metadata.bucket_identity_config_json, original.bucket_identity_config_json);
        assert_eq!(metadata.encryption_config_xml, MANAGED_AES_CONFIG);
        assert_eq!(metadata.encryption_config_updated_at, original.encryption_config_updated_at);
        assert_eq!(metadata.policy_config_json, policy);
        assert_eq!(metadata.policy_config_updated_at, policy_updated);
        assert_eq!(metadata.tagging_config_updated_at, tag_updated);
        assert_eq!(
            store.get_bucket_tags_for_policy(bucket).await.expect("merged tags"),
            HashMap::from([("team".into(), "analytics".into()), ("keep".into(), "original".into())])
        );
        store
            .mutate_managed_bucket_config(&identity, ManagedBucketConfigMutation::DeletePolicy)
            .await
            .expect("delete policy");
        let deleted = store.get_bucket_metadata_from_disk(bucket).await.expect("deleted policy");
        assert!(deleted.policy_config_json.is_empty());
        assert_eq!(deleted.tagging_config_xml, metadata.tagging_config_xml);
        assert_eq!(deleted.encryption_config_xml, metadata.encryption_config_xml);
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_config_mutation_targets_its_store_instance() {
        use crate::storage_api_contracts::bucket::ManagedBucketConfigMutation;
        let (_first_dirs, first) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(first.clone(), Vec::new()).await;
        let (_second_dirs, second) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(second.clone(), Vec::new()).await;
        assert_ne!(first.id, second.id);
        let identity = managed_bucket_identity();
        for store in [&first, &second] {
            store
                .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
                .await
                .expect("same identity in independent stores");
        }
        let bucket = identity.storage_bucket_id().as_str();
        let first_before = first.get_bucket_metadata_from_disk(bucket).await.expect("first metadata");
        second
            .mutate_managed_bucket_config(
                &identity,
                ManagedBucketConfigMutation::Tag {
                    tags: BTreeMap::from([("instance".into(), "second".into())]),
                },
            )
            .await
            .expect("mutate the exact second store");
        let first_after = first.get_bucket_metadata_from_disk(bucket).await.expect("first unchanged");
        assert_eq!(first_after.tagging_config_xml, first_before.tagging_config_xml);
        assert_eq!(first_after.tagging_config_updated_at, first_before.tagging_config_updated_at);
        assert_eq!(
            second.get_bucket_tags_for_policy(bucket).await.expect("second tags"),
            HashMap::from([("instance".into(), "second".into())])
        );
        let (_uninitialized_dirs, uninitialized) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        assert!(
            uninitialized
                .mutate_managed_bucket_config(&identity, ManagedBucketConfigMutation::DeletePolicy)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_cors_policy_preserves_compatible_bytes_on_disk() {
        use crate::storage_api_contracts::bucket::ManagedBucketConfigMutation;

        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        store
            .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("create managed bucket");
        let policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Deny", "Principal": "*", "Resource": "*",
                "NotAction": ["s3:GetBucketCORS", "S3:putbucketcors", "s3:DeleteBucketCORS"]
            }]
        });
        let mut expected = policy.clone();
        expected["Statement"][0]["NotAction"] =
            serde_json::json!(["s3:GetBucketCors", "s3:PutBucketCors", "s3:DeleteBucketCors"]);
        let formatted = serde_json::to_vec_pretty(&expected).expect("formatted policy");
        for policy_json in [serde_json::to_vec(&policy).expect("input policy"), formatted.clone()] {
            let unchanged = policy_json == formatted;
            store
                .mutate_managed_bucket_config(&identity, ManagedBucketConfigMutation::PutPolicy { policy_json })
                .await
                .expect("write managed bucket policy");
            let stored = store
                .get_bucket_metadata_from_disk(identity.storage_bucket_id().as_str())
                .await
                .expect("reload managed bucket metadata");
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&stored.policy_config_json).expect("stored policy"),
                expected
            );
            if unchanged {
                assert_eq!(stored.policy_config_json, formatted);
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_config_mutation_serializes_policy_and_tag_merges() {
        use crate::storage_api_contracts::bucket::ManagedBucketConfigMutation;
        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        store
            .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("managed bucket");
        let policy = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();
        let (policy_result, first_tag_result, second_tag_result) = tokio::join!(
            store.mutate_managed_bucket_config(
                &identity,
                ManagedBucketConfigMutation::PutPolicy {
                    policy_json: policy.clone()
                }
            ),
            store.mutate_managed_bucket_config(
                &identity,
                ManagedBucketConfigMutation::Tag {
                    tags: BTreeMap::from([("first".into(), "one".into())])
                }
            ),
            store.mutate_managed_bucket_config(
                &identity,
                ManagedBucketConfigMutation::Tag {
                    tags: BTreeMap::from([("second".into(), "two".into())])
                }
            ),
        );
        policy_result.expect("concurrent policy update");
        first_tag_result.expect("first concurrent tag merge");
        second_tag_result.expect("second concurrent tag merge");
        let bucket = identity.storage_bucket_id().as_str();
        let metadata = store
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("concurrent metadata result");
        assert_eq!(metadata.policy_config_json, policy);
        assert_eq!(
            store.get_bucket_tags_for_policy(bucket).await.expect("both tag merges"),
            HashMap::from([("first".into(), "one".into()), ("second".into(), "two".into())])
        );
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_config_mutation_rejects_changed_identity_and_invalid_input() {
        use crate::storage_api_contracts::bucket::{BucketIncarnation, BucketPublicName, ManagedBucketConfigMutation};
        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        store
            .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("managed bucket");
        let original = store
            .get_bucket_metadata_from_disk(identity.storage_bucket_id().as_str())
            .await
            .expect("original metadata");
        for (kind, region, name, storage, incarnation) in [
            (
                identity.kind(),
                identity.region(),
                BucketPublicName::try_new("other-name".into()).expect("other public name"),
                identity.storage_bucket_id().clone(),
                identity.incarnation(),
            ),
            (
                identity.kind(),
                identity.region(),
                identity.public_name().clone(),
                identity.storage_bucket_id().clone(),
                BucketIncarnation::try_new(Uuid::new_v4()).expect("other incarnation"),
            ),
            (
                identity.kind(),
                "us-west-2",
                identity.public_name().clone(),
                identity.storage_bucket_id().clone(),
                identity.incarnation(),
            ),
            (
                crate::storage_api_contracts::bucket::BucketKind::General,
                identity.region(),
                identity.public_name().clone(),
                identity.storage_bucket_id().clone(),
                identity.incarnation(),
            ),
            (
                crate::storage_api_contracts::bucket::BucketKind::Table,
                identity.region(),
                identity.public_name().clone(),
                identity.storage_bucket_id().clone(),
                identity.incarnation(),
            ),
            (
                identity.kind(),
                identity.region(),
                identity.public_name().clone(),
                crate::storage_api_contracts::bucket::StorageBucketId::try_new("rustfs-v-other-storage".into())
                    .expect("other storage ID"),
                identity.incarnation(),
            ),
        ] {
            let wrong = BucketHandle::try_from_parts(
                kind,
                identity.account_namespace_id().clone(),
                region.into(),
                name,
                storage,
                incarnation,
            )
            .expect("syntactically valid different binding");
            assert!(
                store
                    .mutate_managed_bucket_config(
                        &wrong,
                        ManagedBucketConfigMutation::Tag {
                            tags: BTreeMap::from([("unexpected".into(), "write".into())])
                        }
                    )
                    .await
                    .is_err()
            );
        }
        for mutation in [
            ManagedBucketConfigMutation::PutPolicy {
                policy_json: b"invalid-json".to_vec(),
            },
            ManagedBucketConfigMutation::PutPolicy {
                policy_json: br#"{"Version":"invalid","Statement":[]}"#.to_vec(),
            },
            ManagedBucketConfigMutation::Untag {
                keys: [String::new()].into_iter().collect(),
            },
            ManagedBucketConfigMutation::Tag {
                tags: BTreeMap::from([("".into(), "invalid".into())]),
            },
            ManagedBucketConfigMutation::Tag {
                tags: (0..51).map(|number| (format!("tag-{number}"), "value".to_owned())).collect(),
            },
        ] {
            assert!(store.mutate_managed_bucket_config(&identity, mutation).await.is_err());
        }
        let after = store
            .get_bucket_metadata_from_disk(identity.storage_bucket_id().as_str())
            .await
            .expect("metadata after rejected updates");
        assert_eq!(after.policy_config_json, original.policy_config_json);
        assert_eq!(after.tagging_config_xml, original.tagging_config_xml);
        assert_eq!(after.bucket_identity_config_json, original.bucket_identity_config_json);
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_config_mutation_preserves_unreadable_tags() {
        use crate::storage_api_contracts::bucket::ManagedBucketConfigMutation;
        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        store
            .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("managed bucket");
        let mut damaged = (*store.get_bucket_metadata_from_disk(bucket).await.expect("committed metadata")).clone();
        damaged.tagging_config_xml = b"<Tagging><TagSet><Tag>".to_vec();
        damaged
            .save_with_store(store.clone())
            .await
            .expect("persist unreadable tag bytes");
        for mutation in [
            ManagedBucketConfigMutation::Tag {
                tags: BTreeMap::from([("replacement".into(), "value".into())]),
            },
            ManagedBucketConfigMutation::Untag {
                keys: ["replacement".to_owned()].into_iter().collect(),
            },
        ] {
            assert!(store.mutate_managed_bucket_config(&identity, mutation).await.is_err());
        }
        let preserved = store
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("unreadable source remains available");
        assert_eq!(preserved.tagging_config_xml, damaged.tagging_config_xml);
        assert_eq!(preserved.tagging_config_updated_at, damaged.tagging_config_updated_at);
        assert_eq!(preserved.bucket_identity_config_json, damaged.bucket_identity_config_json);
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_precheck_evaluates_latest_metadata_under_locks_and_aborts_before_prepare_or_save() {
        use crate::storage_api_contracts::bucket::{ManagedBucketConfigMutation, ManagedBucketPrecheckError};

        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        store
            .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("managed bucket");
        let deny_policy =
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:*","Resource":"*"}]}"#
                .to_vec();
        store
            .mutate_managed_bucket_config(
                &identity,
                ManagedBucketConfigMutation::PutPolicy {
                    policy_json: deny_policy.clone(),
                },
            )
            .await
            .expect("install policy before prechecked operations");

        let err = store
            .mutate_managed_bucket_config_with_precheck(&identity, ManagedBucketConfigMutation::DeletePolicy, |metadata| {
                let observed = metadata.policy_config_json.clone();
                async move {
                    if !observed.is_empty() {
                        return Err("denied-by-current-policy");
                    }
                    Ok(())
                }
            })
            .await
            .expect_err("precheck rejection must abort config mutation");
        assert!(matches!(err, ManagedBucketPrecheckError::Precheck("denied-by-current-policy")));
        let after_mutation = store
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("metadata after rejected mutation");
        assert_eq!(after_mutation.policy_config_json, deny_policy);

        let err = store
            .delete_managed_bucket_with_precheck_and_preparation(
                &identity,
                |metadata| {
                    let observed = metadata.policy_config_json.clone();
                    async move {
                        if !observed.is_empty() {
                            return Err("denied-delete");
                        }
                        Ok(())
                    }
                },
                |_| async { panic!("prepare callback must not run when precheck denies deletion") },
            )
            .await
            .expect_err("precheck rejection must abort bucket deletion before preparation");
        assert!(matches!(err, ManagedBucketPrecheckError::Precheck("denied-delete")));
        let after_delete = store
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("bucket must still exist after rejected deletion");
        assert_eq!(after_delete.policy_config_json, deny_policy);
    }

    fn managed_bucket_identity() -> crate::storage_api_contracts::bucket::BucketHandle {
        use crate::storage_api_contracts::bucket::{
            AccountNamespaceId, BucketHandle, BucketIncarnation, BucketKind, BucketPublicName, StorageBucketId,
        };
        let name = format!("rustfs-v-{}", Uuid::new_v4().simple());
        BucketHandle::try_from_parts(
            BucketKind::Vector,
            AccountNamespaceId::empty(),
            "us-east-1".into(),
            BucketPublicName::try_new("managed-vectors".into()).expect("public name"),
            StorageBucketId::try_new(name).expect("storage ID"),
            BucketIncarnation::try_new(Uuid::new_v4()).expect("incarnation"),
        )
        .expect("identity")
    }

    const MANAGED_AES_CONFIG: &[u8] = b"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>";

    #[tokio::test]
    #[serial]
    async fn provision_intent_has_all_protections_before_publication_and_rejects_native_adoption() {
        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let id = Uuid::new_v4();
        let bucket = "provision-intent";
        let lock = store.new_ns_lock(RUSTFS_META_BUCKET, "provision-request").await.unwrap();
        let guard = crate::object_api::WriteCommitGuard::acquire(&lock, Duration::from_secs(5))
            .await
            .unwrap();
        let config = &*crate::store::ENABLED_OBJECT_LOCK_CONFIG;
        let quota = crate::bucket::quota::BucketQuota::new_sharded(4096);
        super::fail_next_bucket_creation_after_intent(bucket);
        store
            .provision_bucket(bucket, id, true, Some(config), Some(&quota), &guard)
            .await
            .expect_err("interrupt after persisting protections");
        let pending = store.get_bucket_metadata_from_disk(bucket).await.unwrap();
        assert!(!pending.bucket_creation_committed);
        assert_eq!(pending.bucket_incarnation_id, id);
        assert!(pending.lock_enabled);
        assert!(!pending.versioning_config_xml.is_empty());
        assert_eq!(pending.object_lock_config.as_ref(), Some(config));
        assert_eq!(pending.quota_config.as_ref(), Some(&quota));
        assert_eq!(pending.quota_config_updated_at, pending.created);
        let opts = MakeBucketOptions {
            versioning_enabled: true,
            lock_enabled: true,
            ..Default::default()
        };
        store
            .make_bucket(bucket, &opts)
            .await
            .expect_err("S3 cannot adopt a pending setup");
        let unchanged = store.get_bucket_metadata_from_disk(bucket).await.unwrap();
        assert!(!unchanged.bucket_creation_committed);
        assert_eq!(unchanged.bucket_incarnation_id, id);
        assert_eq!(unchanged.quota_config, pending.quota_config);
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_creation_commits_tags_with_identity() {
        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        let tags = b"<Tagging><TagSet><Tag><Key>project</Key><Value>vectors</Value></Tag></TagSet></Tagging>";
        super::fail_next_bucket_creation_after_intent(bucket);
        store
            .make_managed_bucket(&identity, &[], tags, &MakeBucketOptions::default())
            .await
            .expect_err("interrupt after the initial metadata intent");
        let pending = store
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("persisted creation intent");
        assert!(!pending.bucket_creation_committed);
        assert_eq!(pending.tagging_config_xml, tags, "tags are part of the original intent");
        assert_eq!(pending.bucket_incarnation_id, identity.incarnation().as_uuid());
        assert!(pending.encryption_config_xml.is_empty());
        let conflicting_tags = b"<Tagging><TagSet><Tag><Key>project</Key><Value>changed</Value></Tag></TagSet></Tagging>";
        store
            .make_managed_bucket(&identity, &[], conflicting_tags, &MakeBucketOptions::default())
            .await
            .expect_err("pending creation rejects a different initial tag set");
        store
            .make_managed_bucket(&identity, &[], tags, &MakeBucketOptions::default())
            .await
            .expect("resume the exact initial configuration");
        let committed = store.get_bucket_metadata_from_disk(bucket).await.expect("committed metadata");
        committed.validate_bucket_handle(&identity).expect("full committed identity");
        assert_eq!(committed.tagging_config_xml, tags);
        assert_eq!(committed.tagging_config_updated_at, committed.created);
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_creation_retries_exact_pending_identity() {
        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        assert!(matches!(
            store.get_bucket_metadata_from_disk(bucket).await,
            Err(StorageError::ConfigNotFound)
        ));
        let (absent, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&store.ctx, bucket)
            .await
            .expect("confirmed metadata absence");
        assert!(!persisted);
        assert!(absent.bucket_kind().is_err(), "absence cannot become a General identity");
        super::fail_next_bucket_creation_after_intent(bucket);
        store
            .make_managed_bucket(&identity, MANAGED_AES_CONFIG, &[], &MakeBucketOptions::default())
            .await
            .expect_err("interrupt after the persisted intent and continuation witness");
        let pending = store.get_bucket_metadata_from_disk(bucket).await.expect("pending intent");
        assert!(!pending.bucket_creation_committed);
        assert_eq!(pending.bucket_incarnation_id, identity.incarnation().as_uuid());
        store
            .make_managed_bucket(&identity, MANAGED_AES_CONFIG, &[], &MakeBucketOptions::default())
            .await
            .expect("same identity resumes its pending creation");
        store
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("committed metadata")
            .validate_bucket_handle(&identity)
            .expect("same identity committed with its original incarnation");
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_metadata_read_rejects_uninitialized_instance_with_ambient_store() {
        let (_paths, initialized) = setup_bucket_delete_test_env().await;
        let ambient_context = crate::runtime::global::current_ctx();
        if ambient_context.bucket_metadata_sys().is_none() {
            assert!(
                ambient_context.init_bucket_metadata_sys(initialized.ctx.bucket_metadata_sys().expect("initialized metadata"))
            );
        }
        let ambient = metadata_sys::get_global_bucket_metadata_sys()
            .expect("ambient metadata system")
            .read()
            .await
            .object_store();
        let identity = managed_bucket_identity();
        ambient
            .make_managed_bucket(&identity, MANAGED_AES_CONFIG, &[], &MakeBucketOptions::default())
            .await
            .expect("ambient managed bucket");
        ambient
            .get_bucket_metadata_from_disk(identity.storage_bucket_id().as_str())
            .await
            .expect("the ambient store contains the identity");
        let (_other_dirs, uninitialized) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        assert!(uninitialized.ctx.bucket_metadata_sys().is_none());
        let error = uninitialized
            .get_bucket_metadata_from_disk(identity.storage_bucket_id().as_str())
            .await
            .expect_err("a different instance must not inherit ambient metadata");
        assert_eq!(error.to_string(), "Io error: bucket metadata sys not initialized for this instance");
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_creation_persists_identity_before_visibility() {
        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        let (_pause, entered, release) =
            super::pause_next_bucket_creation(bucket, super::BucketCreationPausePoint::AfterIntentPersistence);
        let create_store = store.clone();
        let create_identity = identity.clone();
        let create = tokio::spawn(async move {
            create_store
                .make_managed_bucket(&create_identity, MANAGED_AES_CONFIG, &[], &MakeBucketOptions::default())
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), entered)
            .await
            .expect("intent pause reached")
            .expect("creation entered pause");
        let pending = store
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("persisted creation intent");
        assert_eq!(
            pending.bucket_kind().expect("vector kind"),
            crate::storage_api_contracts::bucket::BucketKind::Vector
        );
        assert_eq!(pending.bucket_incarnation_id, identity.incarnation().as_uuid());
        assert!(!pending.bucket_creation_committed);
        assert!(pending.validate_bucket_handle(&identity).is_err());
        release.send(()).expect("resume creation");
        tokio::time::timeout(Duration::from_secs(10), create)
            .await
            .expect("creation bounded")
            .expect("creation task")
            .expect("creation commits");
        let committed = store.get_bucket_metadata_from_disk(bucket).await.expect("committed metadata");
        committed
            .validate_bucket_handle(&identity)
            .expect("complete identity and sidecar");
        assert!(committed.bucket_creation_committed);
        assert!(committed.bucket_incarnation_sidecar);
        assert!(!committed.lock_enabled);
        assert!(!committed.versioning());
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_creation_preserves_unencrypted_configuration() {
        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        store
            .make_managed_bucket(&identity, &[], &[], &MakeBucketOptions::default())
            .await
            .expect("unencrypted managed creation");
        let metadata = store.get_bucket_metadata_from_disk(bucket).await.expect("persisted metadata");
        metadata
            .validate_bucket_handle(&identity)
            .expect("committed identity and sidecar");
        assert!(metadata.encryption_config_xml.is_empty());
        assert!(metadata.sse_config.is_none());
        let mut modified = metadata.as_ref().clone();
        assert!(
            modified
                .update_config(crate::bucket::metadata::BUCKET_SSECONFIG, MANAGED_AES_CONFIG.to_vec())
                .is_err()
        );
        assert_eq!(
            store
                .make_managed_bucket(&identity, MANAGED_AES_CONFIG, &[], &MakeBucketOptions::default())
                .await
                .expect_err("existing encryption configuration is immutable"),
            StorageError::PreconditionFailed
        );
        let retained = store.get_bucket_metadata_from_disk(bucket).await.expect("retained metadata");
        assert!(retained.encryption_config_xml.is_empty());
        retained
            .validate_bucket_handle(&identity)
            .expect("identity remains unchanged");
    }

    #[tokio::test]
    #[serial]
    async fn managed_bucket_creation_rejects_conflicting_identity_and_ordinary_create() {
        use crate::storage_api_contracts::bucket::{BucketHandle, BucketPublicName};
        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let identity = managed_bucket_identity();
        let bucket = identity.storage_bucket_id().as_str();
        assert!(store.make_bucket(bucket, &MakeBucketOptions::default()).await.is_err());
        store
            .make_managed_bucket(&identity, MANAGED_AES_CONFIG, &[], &MakeBucketOptions::default())
            .await
            .expect("managed creation");
        let other = BucketHandle::try_from_parts(
            identity.kind(),
            identity.account_namespace_id().clone(),
            identity.region().to_owned(),
            BucketPublicName::try_new("other-public-name".into()).expect("other name"),
            identity.storage_bucket_id().clone(),
            identity.incarnation(),
        )
        .expect("conflicting identity");
        assert_eq!(
            store
                .make_managed_bucket(&other, MANAGED_AES_CONFIG, &[], &MakeBucketOptions::default())
                .await
                .expect_err("collision rejected"),
            StorageError::PreconditionFailed
        );
        store
            .get_bucket_metadata_from_disk(bucket)
            .await
            .expect("metadata retained")
            .validate_bucket_handle(&identity)
            .expect("original binding retained");
    }

    use super::{
        BUCKET_DELETE_DIAGNOSTIC_MAX_ELAPSED, BUCKET_DELETE_DIAGNOSTIC_MAX_ENTRIES, BUCKET_DELETE_XLMETA_DIAGNOSTIC_MAX_BYTES,
        BucketDeleteBlockerKind, BucketDeleteDiagnosticBudget, BucketMetadataLessResidue, SCANNER_BUCKET_LIST_SET_CONCURRENCY,
        await_bucket_namespace_operation, bucket_delete_metadata_cleanup_prefixes, bucket_deleted_marker_prefix,
        bucket_deleted_marker_volume, bucket_list_set_concurrency, get_lock_acquire_timeout, record_bucket_delete_blocker,
        run_bucket_usage_cleanup, run_physical_bucket_deletion, scan_metadata_less_residue,
        scan_metadata_less_residue_with_budget, should_override_created_from_metadata, validate_table_bucket_delete_allowed,
    };
    use crate::bucket::metadata::{BucketMetadata, table_bucket_catalog_metadata_prefix};
    use crate::bucket::metadata_sys;
    use crate::cluster::rpc::peer_s3_client::install_delete_bucket_empty_scan_barrier;
    use crate::disk::{BUCKET_META_PREFIX, DiskAPI, RUSTFS_META_BUCKET, STORAGE_FORMAT_FILE};
    use crate::error::StorageError;
    use crate::object_api::{ObjectOptions, PutObjReader};
    use crate::runtime::instance::InstanceContext;
    use crate::storage_api_contracts::{
        bucket::{BucketOperations as _, BucketOptions, DeleteBucketOptions, MakeBucketOptions, SRBucketDeleteOp},
        list::ListOperations as _,
        namespace::NamespaceLocking as _,
        object::{ObjectIO as _, ObjectOperations as _},
    };
    use crate::store::{ECStore, init_local_disks_with_instance_ctx};
    use crate::{
        disk::endpoint::Endpoint,
        layout::endpoints::{EndpointServerPools, Endpoints, PoolEndpoints},
    };
    use rustfs_data_usage::{BucketUsageInfo, DATA_USAGE_OBJECT_NAME, DataUsageInfo};
    use rustfs_filemeta::{FileInfo, FileMeta, TRANSITION_COMPLETE};
    use rustfs_lock::{LocalClient, LockRequest, LockType, NamespaceLock, ObjectKey};
    use serial_test::serial;
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, SystemTime};
    use time::OffsetDateTime;
    use tokio::io::AsyncReadExt;
    use tokio::sync::{Notify, OnceCell};
    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    static BUCKET_DELETE_TEST_ENV: OnceCell<(Vec<PathBuf>, Arc<ECStore>)> = OnceCell::const_new();

    #[tokio::test(start_paused = true)]
    async fn bucket_delete_diagnostic_budget_starts_with_first_scan_io_and_latches_once() {
        let mut budget = BucketDeleteDiagnosticBudget::with_limits(8, Duration::from_millis(100));
        tokio::time::advance(Duration::from_secs(10)).await;

        let first_polled = Arc::new(AtomicBool::new(false));
        let first_polled_for_io = first_polled.clone();
        let first = budget
            .run_io(async move {
                first_polled_for_io.store(true, Ordering::SeqCst);
                Ok::<_, std::io::Error>(7_u8)
            })
            .await
            .expect("the first diagnostic IO should succeed");
        assert_eq!(first, Some(7));
        assert!(first_polled.load(Ordering::SeqCst));

        tokio::time::advance(Duration::from_millis(101)).await;
        let expired_polled = Arc::new(AtomicBool::new(false));
        let expired_polled_for_io = expired_polled.clone();
        let expired = budget
            .run_io(async move {
                expired_polled_for_io.store(true, Ordering::SeqCst);
                Ok::<_, std::io::Error>(9_u8)
            })
            .await
            .expect("an expired diagnostic budget should not become an IO error");
        assert_eq!(expired, None);
        assert!(
            !expired_polled.load(Ordering::SeqCst),
            "the deadline must remain latched after the first scan IO"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn bucket_delete_diagnostic_budget_times_out_its_first_pending_io() {
        let mut budget = BucketDeleteDiagnosticBudget::with_limits(8, Duration::from_millis(100));
        let io_polled = Arc::new(AtomicBool::new(false));
        let io_polled_for_future = io_polled.clone();

        let result = budget
            .run_io(std::future::poll_fn(move |_cx| {
                io_polled_for_future.store(true, Ordering::SeqCst);
                std::task::Poll::<std::io::Result<()>>::Pending
            }))
            .await
            .expect("a diagnostic timeout should fail closed without an IO error");

        assert_eq!(result, None);
        assert!(
            io_polled.load(Ordering::SeqCst),
            "the first diagnostic IO must be polled before its timeout"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_metadata_less_scans_still_detect_orphans_and_xlmeta() {
        let root = tempfile::tempdir().expect("temporary delayed-scan roots should be created");
        let orphan_root = root.path().join("orphan-root");
        let xlmeta_root = root.path().join("xlmeta-root");
        std::fs::create_dir_all(&orphan_root).expect("orphan root should be created");
        std::fs::create_dir_all(&xlmeta_root).expect("xlmeta root should be created");
        std::fs::write(orphan_root.join("orphan-part"), b"orphan").expect("orphan fixture should be written");
        std::fs::write(xlmeta_root.join(STORAGE_FORMAT_FILE), b"invalid-xlmeta").expect("xl.meta fixture should be written");

        let mut orphan_budget = BucketDeleteDiagnosticBudget::with_limits(16, Duration::from_secs(5));
        let mut xlmeta_budget = BucketDeleteDiagnosticBudget::with_limits(16, Duration::from_secs(5));
        tokio::time::advance(Duration::from_secs(60)).await;

        let orphan = scan_metadata_less_residue_with_budget(&orphan_root, &mut orphan_budget)
            .await
            .expect("delayed orphan scan should complete");
        assert!(orphan.has_residue_without_xlmeta());
        assert!(!orphan.diagnostic_truncated);

        let xlmeta = scan_metadata_less_residue_with_budget(&xlmeta_root, &mut xlmeta_budget)
            .await
            .expect("delayed xl.meta scan should complete");
        assert!(xlmeta.xlmeta_found);
        assert!(!xlmeta.diagnostic_truncated);
    }

    #[tokio::test]
    async fn bucket_namespace_operation_keeps_nested_future_state_off_the_poll_stack() {
        let payload = std::hint::black_box([7u8; 128 * 1024]);
        let operation = super::await_bucket_lifecycle_operation(None, None, "bucket", "large metadata operation", async move {
            tokio::task::yield_now().await;
            Ok(std::hint::black_box(payload)[0])
        });
        assert!(
            std::mem::size_of_val(&operation) < 1024,
            "nested lease wrappers must not retain the concrete storage future inline"
        );
        assert_eq!(operation.await.expect("the boxed operation must still execute"), 7);
    }

    #[tokio::test(start_paused = true)]
    async fn bucket_namespace_operation_fails_closed_after_lease_expiry() {
        let ttl = Duration::from_millis(20);
        let lock = NamespaceLock::new("bucket-operation-test".to_string(), Arc::new(LocalClient::new()));
        let request = LockRequest::new(ObjectKey::new("bucket", ""), LockType::Exclusive, "test-owner")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_ttl(ttl)
            .with_refresh_interval(ttl);
        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("namespace lock acquisition should not fail")
            .expect("namespace lock should be acquired");
        tokio::time::advance(ttl + Duration::from_millis(1)).await;

        let operation_ran = Arc::new(AtomicBool::new(false));
        let operation_ran_for_future = operation_ran.clone();
        let result = await_bucket_namespace_operation(Some(&guard), "bucket", "test operation", async move {
            operation_ran_for_future.store(true, Ordering::SeqCst);
            Ok(())
        })
        .await;

        assert!(result.is_err(), "an expired namespace lease must fence the operation");
        assert!(
            !operation_ran.load(Ordering::SeqCst),
            "a fenced namespace operation must not poll its mutation future"
        );
    }

    #[tokio::test]
    #[serial]
    async fn physical_bucket_delete_fences_scanner_before_polling_storage() {
        let generation_before = crate::store::list_objects::scanner_namespace_mutation_generation();
        let storage_polled = Arc::new(AtomicBool::new(false));
        let storage_polled_for_future = storage_polled.clone();

        run_physical_bucket_deletion(None, "generation-order-bucket", async move {
            assert!(
                crate::store::list_objects::scanner_namespace_mutation_generation() > generation_before,
                "scanner generation must advance before physical deletion is polled"
            );
            storage_polled_for_future.store(true, Ordering::SeqCst);
            Ok(())
        })
        .await
        .expect("synthetic physical deletion should succeed");

        assert!(storage_polled.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn bucket_usage_cleanup_stops_after_parent_cancellation() {
        let started = Arc::new(Notify::new());
        let started_wait = started.notified();
        let release = Arc::new(Notify::new());
        let completed = Arc::new(AtomicBool::new(false));
        let started_for_cleanup = started.clone();
        let release_for_cleanup = release.clone();
        let completed_for_cleanup = completed.clone();
        let parent = tokio::spawn(run_bucket_usage_cleanup(None, "bucket", async move {
            started_for_cleanup.notify_one();
            release_for_cleanup.notified().await;
            completed_for_cleanup.store(true, Ordering::SeqCst);
            Ok(())
        }));
        started_wait.await;

        parent.abort();
        let _ = parent.await;
        tokio::task::yield_now().await;
        release.notify_waiters();
        tokio::task::yield_now().await;
        assert!(
            !completed.load(Ordering::SeqCst),
            "a cancelled cleanup future must not continue in a detached task"
        );
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn bucket_namespace_operation_stops_in_flight_work_after_lock_loss() {
        let ttl = Duration::from_millis(20);
        let lock = NamespaceLock::new("bucket-operation-in-flight-loss-test".to_string(), Arc::new(LocalClient::new()));
        let request = LockRequest::new(ObjectKey::new("bucket", ""), LockType::Exclusive, "test-owner")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_ttl(ttl)
            .with_refresh_interval(ttl);
        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("namespace lock acquisition should not fail")
            .expect("namespace lock should be acquired");

        let operation_started = Arc::new(Notify::new());
        let started_wait = operation_started.notified();
        let operation_release = Arc::new(Notify::new());
        let operation_completed = Arc::new(AtomicBool::new(false));
        let started_for_operation = operation_started.clone();
        let release_for_operation = operation_release.clone();
        let completed_for_operation = operation_completed.clone();
        let task = tokio::spawn(async move {
            await_bucket_namespace_operation(Some(&guard), "bucket", "test operation", async move {
                started_for_operation.notify_one();
                release_for_operation.notified().await;
                completed_for_operation.store(true, Ordering::SeqCst);
                Ok(())
            })
            .await
        });
        started_wait.await;

        tokio::time::advance(ttl + Duration::from_millis(1)).await;
        let err = task
            .await
            .expect("operation task should join")
            .expect_err("an operation still running after lease loss must be fenced");
        assert!(err.to_string().contains("namespace lock was lost during test operation"));
        operation_release.notify_waiters();
        tokio::task::yield_now().await;
        assert!(
            !operation_completed.load(Ordering::SeqCst),
            "lock loss must stop the old owner before a successor can acquire the namespace"
        );
    }

    #[tokio::test]
    async fn deleted_notification_snapshot_ignores_a_previous_incarnation_cache() {
        let (_dirs, store) = metadata_sys::test_support::isolated_store_over_temp_disks().await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "deleted-notification-stale-cache";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create original");
        metadata_sys::update_in(&store.ctx, bucket, crate::bucket::metadata::BUCKET_NOTIFICATION_CONFIG,
            b"<NotificationConfiguration><QueueConfiguration><Id>old</Id><Queue>arn:rustfs:sqs:us-east-1:old:webhook</Queue><Event>s3:BucketRemoved:*</Event></QueueConfiguration></NotificationConfiguration>".to_vec()).await.expect("commit the original removal subscription");
        let sys = metadata_sys::bucket_metadata_sys_of(&store.ctx).expect("metadata owner");
        let stale = sys.read().await.get(bucket).await.expect("original metadata");
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("delete original");
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create replacement");
        let replacement = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("replacement identity");
        let xml = b"<NotificationConfiguration/>".to_vec();
        metadata_sys::update_in(&store.ctx, bucket, crate::bucket::metadata::BUCKET_NOTIFICATION_CONFIG, xml.clone())
            .await
            .expect("commit replacement configuration");
        sys.read().await.set(bucket.to_string(), stale.clone()).await;
        let removed = store
            .delete_bucket_with_notification(bucket, false)
            .await
            .expect("delete replacement")
            .expect("authoritative snapshot");
        assert_ne!(replacement, stale.bucket_incarnation_id);
        assert_eq!(removed.bucket_incarnation_id, replacement);
        assert_eq!(removed.notification_config_xml, xml);
    }

    #[tokio::test]
    async fn deleted_notification_snapshot_observes_the_last_fenced_configuration() {
        let (_dirs, store) = metadata_sys::test_support::isolated_store_over_temp_disks().await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "deleted-notification-last-commit";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        metadata_sys::update_in(&store.ctx, bucket, crate::bucket::metadata::BUCKET_NOTIFICATION_CONFIG,
            b"<NotificationConfiguration><QueueConfiguration><Id>old</Id><Queue>arn:rustfs:sqs:us-east-1:old:webhook</Queue><Event>s3:BucketRemoved:*</Event></QueueConfiguration></NotificationConfiguration>".to_vec()).await.expect("commit the original removal subscription");
        let lock = store
            .new_ns_lock(bucket, rustfs_common::table_catalog::TABLE_BUCKET_PUBLICATION_LOCK_PATH)
            .await
            .expect("publication lock");
        let guard = lock
            .get_read_lock(get_lock_acquire_timeout())
            .await
            .expect("hold configuration publication");
        let other = store.clone();
        let mut deletion = tokio::spawn(async move { other.delete_bucket_with_notification(bucket, false).await });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut deletion)
                .await
                .is_err(),
            "deletion must wait for the publication fence"
        );
        let xml = b"<NotificationConfiguration/>".to_vec();
        metadata_sys::update_in(&store.ctx, bucket, crate::bucket::metadata::BUCKET_NOTIFICATION_CONFIG, xml.clone())
            .await
            .expect("withdraw subscription before deletion acquires its fence");
        drop(guard);
        let removed = deletion
            .await
            .expect("join delete")
            .expect("delete bucket")
            .expect("metadata snapshot");
        assert_eq!(removed.notification_config_xml, xml);
    }

    /// A deletion of a peer that has started and waits for the publication fence, which the caller gets.
    async fn waiting_replicated_deletion(
        store: &Arc<ECStore>,
        bucket: &'static str,
        deleted_at: OffsetDateTime,
    ) -> (rustfs_lock::NamespaceLockGuard, tokio::task::JoinHandle<crate::error::Result<bool>>) {
        let fence = store
            .new_ns_lock(bucket, rustfs_common::table_catalog::TABLE_BUCKET_PUBLICATION_LOCK_PATH)
            .await
            .expect("publication lock")
            .get_write_lock(get_lock_acquire_timeout())
            .await
            .expect("hold the publication fence");
        let other = Arc::clone(store);
        let mut deletion = tokio::spawn(async move {
            other
                .delete_replicated_bucket(bucket, false, deleted_at, Some(deleted_at))
                .await
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut deletion).await.is_err(),
            "the deletion must wait for the publication fence"
        );
        (fence, deletion)
    }

    #[tokio::test]
    async fn a_replicated_deletion_keeps_a_bucket_that_was_created_again() {
        let (_dirs, store) = metadata_sys::test_support::isolated_store_over_temp_disks().await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "created-again-during-deletion";
        let options = MakeBucketOptions::default();
        store.make_bucket(bucket, &options).await.expect("original bucket");
        let sys = metadata_sys::bucket_metadata_sys_of(&store.ctx).expect("metadata owner");
        let stale = sys.read().await.get(bucket).await.expect("original metadata");
        let deleted_at = OffsetDateTime::now_utc();

        let (fence, deletion) = waiting_replicated_deletion(&store, bucket, deleted_at).await;
        store
            .delete_bucket_with_notification_under_publication_lock(bucket, false)
            .await
            .expect("delete the original bucket");
        store.make_bucket(bucket, &options).await.expect("replacement");
        let replacement = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("replacement identity");
        // Another node made the replacement, and this one has not heard of it yet.
        sys.read().await.set(bucket.to_string(), stale.clone()).await;
        drop(fence);

        let deleted = deletion.await.expect("join deletion").expect("nothing is left to delete");
        assert!(!deleted, "the deletion was meant for the original bucket");
        assert_ne!(replacement, stale.bucket_incarnation_id);
        assert_eq!(
            store
                .bucket_incarnation_id_from_disk(bucket)
                .await
                .expect("the replacement stays"),
            replacement
        );
        assert!(
            store
                .delete_replicated_bucket(bucket, false, OffsetDateTime::now_utc(), None)
                .await
                .expect("a deletion of the replacement")
        );
        let gone = store.get_bucket_info_from_sets(bucket, &BucketOptions::default()).await;
        assert!(gone.is_err_and(|err| crate::error::is_err_bucket_not_found(&err)));
    }

    #[tokio::test]
    async fn a_replicated_deletion_keeps_a_bucket_that_was_given_a_setting() {
        let (_dirs, store) = metadata_sys::test_support::isolated_store_over_temp_disks().await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "configured-during-deletion";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let deleted_at = OffsetDateTime::now_utc();

        let (fence, deletion) = waiting_replicated_deletion(&store, bucket, deleted_at).await;
        metadata_sys::update_in(
            &store.ctx,
            bucket,
            crate::bucket::metadata::BUCKET_POLICY_CONFIG,
            br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec(),
        )
        .await
        .expect("policy");
        drop(fence);

        let refused = deletion
            .await
            .expect("join deletion")
            .expect_err("the deletion would lose the policy");
        assert!(matches!(refused, StorageError::BucketNotEmptyWithDetails { .. }), "{refused}");
        store.bucket_incarnation_id_from_disk(bucket).await.expect("the bucket stays");
    }

    /// The peer takes a bucket that is not found for deleted, and then no longer sends the deletion.
    #[tokio::test]
    async fn a_replicated_deletion_fails_when_the_bucket_cannot_be_told_from_a_later_one() {
        let (_dirs, store) = metadata_sys::test_support::isolated_store_over_temp_disks().await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "unreadable-before-deletion";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let path = BucketMetadata::new(bucket).save_file_path();
        let deleted_at = OffsetDateTime::now_utc();
        for damage in ["corrupt", "missing"] {
            match damage {
                "corrupt" => crate::config::com::save_config(store.clone(), &path, b"corrupt".to_vec()).await,
                _ => crate::config::com::delete_config(store.clone(), &path).await,
            }
            .expect(damage);
            for force in [false, true] {
                let err = store
                    .delete_replicated_bucket(bucket, force, deleted_at, None)
                    .await
                    .expect_err(damage);
                assert!(!crate::error::is_err_bucket_not_found(&err), "{damage}: {err}");
                store
                    .get_bucket_info_from_sets(bucket, &BucketOptions::default())
                    .await
                    .expect("the bucket stays");
            }
        }
    }

    /// The stored time never changes, so a refusal would leave the bucket here for good.
    #[tokio::test]
    async fn a_replicated_deletion_takes_a_bucket_without_a_creation_time_for_an_earlier_one() {
        let (_dirs, store) = metadata_sys::test_support::isolated_store_over_temp_disks().await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "without-a-creation-time";
        for force in [false, true] {
            store
                .make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("bucket");
            let (mut metadata, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&store.ctx, bucket)
                .await
                .expect("metadata");
            assert!(persisted);
            let deleted_at = OffsetDateTime::now_utc();
            metadata.created = OffsetDateTime::UNIX_EPOCH;
            metadata.policy_config_json = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();
            metadata.policy_config_updated_at = deleted_at + time::Duration::minutes(1);
            metadata
                .save_with_store(store.clone())
                .await
                .expect("metadata as an early version left it");

            let refused = store
                .delete_replicated_bucket(bucket, force, deleted_at, Some(deleted_at))
                .await
                .expect_err("the deletion would lose the policy");
            assert!(matches!(refused, StorageError::BucketNotEmptyWithDetails { .. }), "{refused}");
            let later = deleted_at + time::Duration::minutes(2);
            let deleted = store
                .delete_replicated_bucket(bucket, force, later, Some(later))
                .await
                .expect("a deletion after the last change");
            assert!(deleted);
            let gone = store.get_bucket_info_from_sets(bucket, &BucketOptions::default()).await;
            assert!(gone.is_err_and(|err| crate::error::is_err_bucket_not_found(&err)));
        }
    }

    #[tokio::test]
    async fn delete_bucket_with_notification_under_publication_lock_does_not_reacquire_the_callers_fence() {
        let (_dirs, store) = metadata_sys::test_support::isolated_store_over_temp_disks().await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "delete-under-publication-lock";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let lock = store
            .new_ns_lock(bucket, rustfs_common::table_catalog::TABLE_BUCKET_PUBLICATION_LOCK_PATH)
            .await
            .expect("publication lock");
        let guard = lock
            .get_write_lock(get_lock_acquire_timeout())
            .await
            .expect("hold the caller's publication fence");
        store
            .delete_bucket_with_notification_under_publication_lock(bucket, false)
            .await
            .expect("the delete must run under the caller's fence without re-acquiring it")
            .expect("metadata snapshot");
        drop(guard);
    }

    async fn setup_bucket_delete_test_env() -> (Vec<PathBuf>, Arc<ECStore>) {
        BUCKET_DELETE_TEST_ENV
            .get_or_init(|| async {
                let temp_dir = std::env::temp_dir().join(format!("rustfs_bucket_delete_test_{}", Uuid::new_v4()));
                tokio::fs::create_dir_all(&temp_dir)
                    .await
                    .expect("test base directory should be created");

                let disk_paths = (0..4)
                    .map(|disk_idx| temp_dir.join(format!("disk{disk_idx}")))
                    .collect::<Vec<_>>();

                for disk_path in &disk_paths {
                    tokio::fs::create_dir_all(disk_path)
                        .await
                        .expect("disk directory should be created");
                }

                let mut endpoints = Vec::with_capacity(disk_paths.len());
                for (disk_idx, disk_path) in disk_paths.iter().enumerate() {
                    let mut endpoint =
                        Endpoint::try_from(disk_path.to_str().expect("disk path should be utf8")).expect("endpoint should parse");
                    endpoint.set_pool_index(0);
                    endpoint.set_set_index(0);
                    endpoint.set_disk_index(disk_idx);
                    endpoints.push(endpoint);
                }

                let endpoint_pools = EndpointServerPools(vec![PoolEndpoints {
                    legacy: false,
                    set_count: 1,
                    drives_per_set: 4,
                    endpoints: Endpoints::from(endpoints),
                    cmd_line: "bucket-delete-test".to_string(),
                    platform: format!("OS: {} | Arch: {}", std::env::consts::OS, std::env::consts::ARCH),
                }]);

                let instance_ctx = Arc::new(InstanceContext::new());
                init_local_disks_with_instance_ctx(&instance_ctx, endpoint_pools.clone())
                    .await
                    .expect("local disks should initialize");
                let ecstore = ECStore::new_with_instance_ctx(
                    "127.0.0.1:0".parse().expect("test address"),
                    endpoint_pools,
                    CancellationToken::new(),
                    instance_ctx,
                )
                .await
                .expect("ECStore should initialize");
                let storage_class = crate::config::storageclass::lookup_config_for_pools_without_env(
                    &rustfs_config::server_config::KVS::new(),
                    &[4],
                )
                .expect("bucket test storage class should match its four-disk pool");
                for pool in &ecstore.pools {
                    for set in &pool.disk_set {
                        set.set_test_storage_class_config(storage_class.clone());
                    }
                }

                metadata_sys::init_bucket_metadata_sys(ecstore.clone(), Vec::new()).await;

                (disk_paths, ecstore)
            })
            .await
            .clone()
    }

    async fn setup_multi_pool_bucket_test_env() -> (tempfile::TempDir, Arc<ECStore>) {
        setup_bucket_quorum_test_env(&[4, 4], None).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn orphaned_bucket_recovery_requires_every_volume_absent_and_is_retryable() {
        let (temp_dir, store) = setup_multi_pool_bucket_test_env().await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("orphan-recovery-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket before simulated operator removal");
        let incarnation = store
            .bucket_incarnation_id_from_disk(&bucket)
            .await
            .expect("persisted bucket generation");

        let first_disk_volume = temp_dir.path().join("pool0-disk0").join(&bucket);
        tokio::fs::remove_dir_all(&first_disk_volume)
            .await
            .expect("simulate operator removal on one disk");
        let blocked = store
            .recover_orphaned_bucket(&bucket, incarnation)
            .await
            .expect_err("recovery must refuse while any configured disk still has the volume");
        assert!(matches!(blocked, StorageError::BucketExists(_)), "unexpected error: {blocked}");
        assert_eq!(
            crate::bucket::metadata::load_bucket_incarnation(store.clone(), &bucket)
                .await
                .expect("generation sidecar remains readable"),
            Some(incarnation),
            "a refused recovery must preserve the old generation identity"
        );

        for disk_index in 1..4 {
            tokio::fs::remove_dir_all(temp_dir.path().join(format!("pool0-disk{disk_index}")).join(&bucket))
                .await
                .expect("remove remaining volume from first set");
        }
        for disk_index in 0..4 {
            tokio::fs::remove_dir_all(temp_dir.path().join(format!("pool1-disk{disk_index}")).join(&bucket))
                .await
                .expect("remove volume from second set");
        }

        store
            .recover_orphaned_bucket(&bucket, incarnation)
            .await
            .expect("recovery should retire the exact generation and clean stale metadata");
        assert!(
            store
                .is_bucket_incarnation_retired(&bucket, incarnation)
                .await
                .expect("retirement proof remains readable")
        );
        store
            .recover_orphaned_bucket(&bucket, incarnation)
            .await
            .expect("retry after metadata cleanup should converge from durable retirement proof");
    }

    #[tokio::test]
    #[serial]
    async fn lock_creation_retry_rejects_committed_retired_and_legacy_generations() {
        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], None).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;

        for state in ["committed", "retired", "legacy"] {
            let bucket = format!("lock-retry-{state}-{}", Uuid::new_v4().simple());
            if state == "committed" {
                store
                    .make_bucket(
                        &bucket,
                        &MakeBucketOptions {
                            lock_enabled: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("create committed Object Lock bucket");
                store
                    .delete_bucket_on_sets(&bucket, &DeleteBucketOptions::default())
                    .await
                    .expect("simulate loss of physical volumes while metadata remains");
            } else {
                let mut intent = BucketMetadata::new(&bucket);
                intent.lock_enabled = true;
                metadata_sys::set_new_bucket_metadata_intent_in(&store.ctx, intent)
                    .await
                    .expect("persist uncommitted Object Lock intent");
            }
            let incarnation = crate::bucket::metadata::load_bucket_incarnation(store.clone(), &bucket)
                .await
                .expect("load fixture generation")
                .expect("fixture has an incarnation sidecar");

            if state == "retired" {
                let _guard = store
                    .acquire_bucket_lifecycle_write_lock(&bucket)
                    .await
                    .expect("fence retirement");
                crate::bucket::retirement::commit_retirement(store.clone(), &bucket, incarnation, &ObjectOptions::default())
                    .await
                    .expect("retire the pending generation");
            } else if state == "legacy" {
                let path = BucketMetadata::new(&bucket).save_file_path();
                let mut bytes = crate::config::com::read_config(store.clone(), &path)
                    .await
                    .expect("load metadata header");
                bytes.truncate(4);
                rmp::encode::write_map_len(&mut bytes, 3).expect("write legacy map");
                rmp::encode::write_str(&mut bytes, "Name").expect("write name key");
                rmp::encode::write_str(&mut bytes, &bucket).expect("write name");
                rmp::encode::write_str(&mut bytes, "LockEnabled").expect("write lock key");
                rmp::encode::write_bool(&mut bytes, true).expect("write lock state");
                rmp::encode::write_str(&mut bytes, "BucketIncarnationID").expect("write generation key");
                rmp::encode::write_bin(&mut bytes, incarnation.as_bytes()).expect("write generation");
                crate::config::com::save_config(store.clone(), &path, bytes)
                    .await
                    .expect("persist legacy metadata");
            }

            let error = store
                .make_bucket(
                    &bucket,
                    &MakeBucketOptions {
                        lock_enabled: true,
                        ..Default::default()
                    },
                )
                .await
                .expect_err("an old or retired generation must not resume as an intent");
            assert!(matches!(error, StorageError::InvalidArgument(_, _, _)), "{state}: {error}");
            assert_eq!(
                crate::bucket::metadata::load_bucket_incarnation(store.clone(), &bucket)
                    .await
                    .expect("read preserved generation"),
                Some(incarnation),
                "{state}: a refused retry must preserve metadata"
            );
            assert!(
                store.ensure_bucket_volume_absent_on_all_sets(&bucket).await.is_ok(),
                "{state}: retry must not create volumes"
            );
        }
    }

    async fn setup_bucket_quorum_test_env(
        drives_per_pool: &[usize],
        standard_parity: Option<usize>,
    ) -> (tempfile::TempDir, Arc<ECStore>) {
        setup_bucket_quorum_test_env_in(Arc::new(InstanceContext::new()), drives_per_pool, standard_parity).await
    }

    async fn setup_bucket_quorum_test_env_in(
        instance_ctx: Arc<InstanceContext>,
        drives_per_pool: &[usize],
        standard_parity: Option<usize>,
    ) -> (tempfile::TempDir, Arc<ECStore>) {
        setup_bucket_test_sets(instance_ctx, drives_per_pool, standard_parity, 1).await
    }

    async fn setup_bucket_test_sets(
        instance_ctx: Arc<InstanceContext>,
        drives_per_pool: &[usize],
        standard_parity: Option<usize>,
        set_count: usize,
    ) -> (tempfile::TempDir, Arc<ECStore>) {
        let temp_dir = tempfile::tempdir().expect("multi-pool bucket test directory should be created");
        let mut pools = Vec::new();
        for (pool_index, &drive_count) in drives_per_pool.iter().enumerate() {
            let mut endpoints = Vec::new();
            for disk_index in 0..set_count * drive_count {
                let disk_path = temp_dir.path().join(format!("pool{pool_index}-disk{disk_index}"));
                tokio::fs::create_dir_all(&disk_path)
                    .await
                    .expect("multi-pool bucket test disk should be created");
                let mut endpoint =
                    Endpoint::try_from(disk_path.to_str().expect("disk path should be utf8")).expect("endpoint should parse");
                endpoint.set_pool_index(pool_index);
                endpoint.set_set_index(disk_index / drive_count);
                endpoint.set_disk_index(disk_index % drive_count);
                endpoints.push(endpoint);
            }
            pools.push(PoolEndpoints {
                legacy: false,
                set_count,
                drives_per_set: drive_count,
                endpoints: Endpoints::from(endpoints),
                cmd_line: format!("bucket-test-pool-{pool_index}"),
                platform: format!("OS: {} | Arch: {}", std::env::consts::OS, std::env::consts::ARCH),
            });
        }

        let endpoint_pools = EndpointServerPools(pools);
        instance_ctx.set_endpoints(endpoint_pools.clone());
        init_local_disks_with_instance_ctx(&instance_ctx, endpoint_pools.clone())
            .await
            .expect("multi-pool local disks should initialize");
        let ecstore = ECStore::new_with_instance_ctx(
            "127.0.0.1:0".parse().expect("test address"),
            endpoint_pools,
            CancellationToken::new(),
            instance_ctx,
        )
        .await
        .expect("multi-pool ECStore should initialize");
        let mut storage_class_kvs = rustfs_config::server_config::KVS::new();
        if let Some(parity) = standard_parity {
            storage_class_kvs.insert(crate::config::storageclass::CLASS_STANDARD.to_string(), format!("EC:{parity}"));
        }
        let storage_class = crate::config::storageclass::lookup_config_for_pools_without_env(&storage_class_kvs, drives_per_pool)
            .expect("storage class should match every test erasure set");
        for pool in &ecstore.pools {
            for set in &pool.disk_set {
                set.set_test_storage_class_config(storage_class.clone());
            }
        }

        (temp_dir, ecstore)
    }

    const DELETED_BUCKET: &str = "deleted-bucket";

    async fn save_scanner_caches(store: &Arc<ECStore>, bucket: &str) {
        for name in [".usage-cache.bin", ".usage-cache.bin.bkp", ".usage-progress.json"] {
            crate::config::com::save_config(store.clone(), &format!("{BUCKET_META_PREFIX}/{bucket}/{name}"), b"cache".to_vec())
                .await
                .expect("scanner cache fixture");
        }
    }

    fn drive_metadata_prefix(root: &std::path::Path, drive: usize, bucket: &str) -> std::path::PathBuf {
        root.join(format!("pool0-disk{drive}"))
            .join(RUSTFS_META_BUCKET)
            .join(BUCKET_META_PREFIX)
            .join(bucket)
    }

    fn drives_with_metadata_prefix(root: &std::path::Path, bucket: &str) -> usize {
        (0..4)
            .filter(|drive| drive_metadata_prefix(root, *drive, bucket).exists())
            .count()
    }

    #[tokio::test]
    #[serial]
    async fn bucket_cache_reclaim_removes_only_scanner_caches_of_deleted_buckets() {
        let (dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        store
            .make_bucket("live-bucket", &MakeBucketOptions::default())
            .await
            .expect("live bucket");
        let kept = ["live-bucket", "unknown-content", crate::disk::HEAL_REPLACEMENT_RECOVERY_DIR];
        for bucket in kept.into_iter().chain([DELETED_BUCKET]) {
            save_scanner_caches(&store, bucket).await;
        }
        crate::config::com::save_config(
            store.clone(),
            &format!("{BUCKET_META_PREFIX}/unknown-content/other.json"),
            b"{}".to_vec(),
        )
        .await
        .expect("content the scanner does not own");
        let cancel = CancellationToken::new();

        assert_eq!(store.reclaim_deleted_bucket_metadata(&cancel).await.expect("reclaim"), 1);

        assert_eq!(drives_with_metadata_prefix(dirs.path(), DELETED_BUCKET), 0);
        for bucket in kept {
            assert_eq!(drives_with_metadata_prefix(dirs.path(), bucket), 4, "{bucket}");
        }
        assert_eq!(store.reclaim_deleted_bucket_metadata(&cancel).await.expect("a second run"), 0);
    }

    #[tokio::test]
    #[serial]
    async fn bucket_cache_reclaim_defers_while_deletion_is_unproven() {
        let (dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        save_scanner_caches(&store, DELETED_BUCKET).await;
        let cancel = CancellationToken::new();

        let in_use = store
            .acquire_bucket_lifecycle_read_lock(DELETED_BUCKET)
            .await
            .expect("another operation on the name");
        assert_eq!(
            store
                .reclaim_deleted_bucket_metadata(&cancel)
                .await
                .expect("a busy name is skipped"),
            0
        );
        assert_eq!(drives_with_metadata_prefix(dirs.path(), DELETED_BUCKET), 4);
        drop(in_use);

        let set = store.pools[0].disk_set[0].clone();
        let offline = take_set_disks_offline(&store, &set, &[0]).await;
        store
            .reclaim_deleted_bucket_metadata(&cancel)
            .await
            .expect_err("a drive that cannot answer could still hold the bucket");
        assert_eq!(drives_with_metadata_prefix(dirs.path(), DELETED_BUCKET), 4);
        restore_set_disks(&store, &set, offline).await;

        assert_eq!(store.reclaim_deleted_bucket_metadata(&cancel).await.expect("reclaim"), 1);
        assert_eq!(drives_with_metadata_prefix(dirs.path(), DELETED_BUCKET), 0);
    }

    #[tokio::test]
    #[serial]
    async fn issue_11028_bucket_cleanup_stops_after_lifecycle_writer_revocation() {
        let (dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        store
            .ctx
            .update_erasure_type(crate::layout::endpoints::SetupType::Erasure)
            .await;
        let bucket = "revoked-delete-bucket";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let manager = store.ctx.lock_manager().as_fast_lock_manager().expect("local locks");
        let (_pause, entered, release) = super::pause_managed_delete_cleanup(bucket);
        let options = DeleteBucketOptions::default();
        let mut deletion = Box::pin(store.delete_bucket(bucket, &options));
        let deadline = Duration::from_secs(10);
        tokio::select! {
            result = tokio::time::timeout(deadline, entered) => {
                result.expect("delete reached cleanup").expect("cleanup barrier");
            }
            result = &mut deletion => panic!("delete did not reach metadata cleanup: {result:?}"),
        }
        assert_eq!(drives_with_metadata_prefix(dirs.path(), bucket), 4);
        let lifecycle = ObjectKey::new(bucket, super::BUCKET_LIFECYCLE_LOCK_OBJECT);
        assert_eq!(manager.force_unlock(&lifecycle), 1, "revoke only lifecycle ownership");
        release.send(()).expect("resume cleanup");
        tokio::time::timeout(deadline, deletion)
            .await
            .expect("delete completed")
            .expect("physical delete committed");
        assert_eq!(
            drives_with_metadata_prefix(dirs.path(), bucket),
            4,
            "a former owner cannot sweep metadata"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn deleted_bucket_metadata_is_reclaimed_under_the_distributed_lock() {
        use rustfs_lock::{GlobalLockManager, LocalClient, LockClient, NamespaceLockGuard};
        let ctx = Arc::new(InstanceContext::new());
        let lockers = (0..3)
            .map(|_| Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new()))) as Arc<dyn LockClient>)
            .collect();
        let _lockers = crate::core::sets::ScopedSetLockers::install(ctx.clone(), lockers);
        let (dirs, store) = setup_bucket_quorum_test_env_in(ctx.clone(), &[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        save_scanner_caches(&store, DELETED_BUCKET).await;
        ctx.update_erasure_type(crate::layout::endpoints::SetupType::DistErasure)
            .await;
        let cancel = CancellationToken::new();

        let in_use = store
            .acquire_bucket_lifecycle_read_lock(DELETED_BUCKET)
            .await
            .expect("another operation on the name");
        assert!(
            matches!(in_use, NamespaceLockGuard::Standard(_)),
            "the fixture must use the distributed lock"
        );
        assert_eq!(
            store
                .reclaim_deleted_bucket_metadata(&cancel)
                .await
                .expect("a busy name is skipped"),
            0
        );
        assert_eq!(drives_with_metadata_prefix(dirs.path(), DELETED_BUCKET), 4);
        drop(in_use);

        assert_eq!(store.reclaim_deleted_bucket_metadata(&cancel).await.expect("reclaim"), 1);
        assert_eq!(drives_with_metadata_prefix(dirs.path(), DELETED_BUCKET), 0);
    }

    fn identity_object(bucket: &str) -> String {
        format!("{BUCKET_META_PREFIX}/{bucket}/{}", crate::bucket::metadata::BUCKET_INCARNATION_FILE)
    }

    async fn bucket_identity(store: &Arc<ECStore>, bucket: &str) -> Uuid {
        crate::bucket::metadata::load_bucket_incarnation(store.clone(), bucket)
            .await
            .expect("identity read")
            .expect("identity")
    }

    async fn repair_identity(store: &Arc<ECStore>, bucket: &str) -> Option<StorageError> {
        let opts = rustfs_heal_contracts::heal_channel::HealOpts {
            read_repair: true,
            pool: Some(0),
            set: Some(0),
            ..Default::default()
        };
        store
            .heal_object_with_proof(RUSTFS_META_BUCKET, &identity_object(bucket), "", &opts)
            .await
            .expect("repair result")
            .error
    }

    /// Delete a bucket and put its identity file back on `drives`, as a repair
    /// that outlived the deletion did. Returns the deleted generation.
    async fn leave_identity_copies(root: &std::path::Path, store: &Arc<ECStore>, drives: &[usize]) -> Uuid {
        store
            .make_bucket(DELETED_BUCKET, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let identity = bucket_identity(store, DELETED_BUCKET).await;
        let copies: Vec<_> = drives
            .iter()
            .map(|drive| {
                let path = drive_metadata_prefix(root, *drive, DELETED_BUCKET)
                    .join(crate::bucket::metadata::BUCKET_INCARNATION_FILE)
                    .join(crate::disk::STORAGE_FORMAT_FILE);
                let content = std::fs::read(&path).expect("identity copy");
                (path, content)
            })
            .collect();
        store
            .delete_bucket(DELETED_BUCKET, &DeleteBucketOptions::default())
            .await
            .expect("deletion");
        assert_eq!(drives_with_metadata_prefix(root, DELETED_BUCKET), 0);
        for (path, content) in copies {
            std::fs::create_dir_all(path.parent().expect("identity directory")).expect("identity directory");
            std::fs::write(path, content).expect("identity copy");
        }
        identity
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn fenced_metadata_write_excludes_bucket_deletion_until_its_slowest_drive_ends() {
        use crate::set_disk::rename_fanout_barrier::{PHASE_RENAME, arm};
        let (dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        store
            .make_bucket(DELETED_BUCKET, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let identity = bucket_identity(&store, DELETED_BUCKET).await;
        let object = format!("{BUCKET_META_PREFIX}/{DELETED_BUCKET}/.usage-cache.bin");
        let slow_drive = arm(&object, 0, PHASE_RENAME);
        let write = tokio::spawn({
            let store = store.clone();
            let object = object.clone();
            async move {
                let fence = store
                    .acquire_bucket_metadata_write_fence(DELETED_BUCKET, Some(identity))
                    .await?;
                let mut opts = ObjectOptions {
                    max_parity: true,
                    ..Default::default()
                };
                Arc::new(fence).attach_owner_to_object_options(&mut opts);
                crate::config::com::save_config_with_opts(store, &object, b"cache".to_vec(), &opts).await
            }
        });
        let bound = std::time::Duration::from_secs(20);
        tokio::time::timeout(bound, slow_drive.wait_until_paused())
            .await
            .expect("one drive is about to publish");
        tokio::time::timeout(bound, write)
            .await
            .expect("a write quorum acknowledges the write")
            .expect("write task")
            .expect("write");

        // The coordinator stops waiting for that drive soon after the acknowledgement.
        let mut writer = std::pin::pin!(store.acquire_bucket_lifecycle_write_lock(DELETED_BUCKET));
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), &mut writer)
                .await
                .is_err(),
            "deletion must wait for a drive that can still publish"
        );
        slow_drive.release();
        drop(
            tokio::time::timeout(bound, writer)
                .await
                .expect("the write ends")
                .expect("lifecycle writer"),
        );
        store
            .delete_bucket(DELETED_BUCKET, &DeleteBucketOptions::default())
            .await
            .expect("deletion");
        assert_eq!(drives_with_metadata_prefix(dirs.path(), DELETED_BUCKET), 0);
    }

    // Prefix removal cannot be paused on Windows; see `prepared_publication_test_hooks`.
    #[cfg(not(windows))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn identity_repair_cannot_outlive_bucket_deletion() {
        use crate::disk::os::prepared_publication_test_hooks::{Stage, install_at};
        const FINISHED: [usize; 2] = [2, 3];
        let (dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        store
            .make_bucket(DELETED_BUCKET, &MakeBucketOptions::default())
            .await
            .expect("bucket");

        // Two drives stop just before they drop the prefix, the other two drop it.
        let (arrived_tx, mut arrived) = tokio::sync::mpsc::unbounded_channel();
        let mut hooks = Vec::new();
        let mut releases = Vec::new();
        for (index, disk) in store.pools[0].disk_set[0].disks.read().await.iter().enumerate() {
            if FINISHED.contains(&index) {
                continue;
            }
            let Some(crate::disk::Disk::Local(local)) = disk.as_deref() else {
                panic!("local fixture required");
            };
            // Linux renames through the mount lease, so the plain drive path never matches.
            let prefix = local
                .get_disk()
                .get_object_path_for_io(RUSTFS_META_BUCKET, &format!("{BUCKET_META_PREFIX}/{DELETED_BUCKET}"))
                .expect("prefix path");
            let (release, released) = std::sync::mpsc::channel::<()>();
            let arrived_tx = arrived_tx.clone();
            hooks.push(install_at(Stage::Rename, &prefix, move || {
                let _ = arrived_tx.send(());
                let _ = released.recv();
            }));
            releases.push(release);
        }
        let deletion = tokio::spawn({
            let store = store.clone();
            async move { store.delete_bucket(DELETED_BUCKET, &DeleteBucketOptions::default()).await }
        });
        let bound = std::time::Duration::from_secs(20);
        for _ in 0..releases.len() {
            tokio::time::timeout(bound, arrived.recv())
                .await
                .expect("the slower drives reach their prefix removal");
        }
        tokio::time::timeout(bound, async {
            while drives_with_metadata_prefix(dirs.path(), DELETED_BUCKET) > releases.len() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the faster drives drop their prefix");

        let mut repair = tokio::spawn({
            let store = store.clone();
            async move { repair_identity(&store, DELETED_BUCKET).await }
        });
        // An unfenced repair ends here and has already restored the identity.
        let early = tokio::time::timeout(std::time::Duration::from_secs(1), &mut repair).await;
        drop(releases);
        tokio::time::timeout(bound, deletion)
            .await
            .expect("deletion ends")
            .expect("deletion task")
            .expect("deletion");
        let repaired = match early {
            Ok(repaired) => repaired,
            Err(_) => tokio::time::timeout(bound, repair)
                .await
                .expect("the repair ends after the deletion"),
        }
        .expect("repair task");

        assert_eq!(drives_with_metadata_prefix(dirs.path(), DELETED_BUCKET), 0, "{repaired:?}");
        assert!(repaired.as_ref().is_some_and(crate::error::is_err_object_not_found), "{repaired:?}");
        store
            .make_bucket(DELETED_BUCKET, &MakeBucketOptions::default())
            .await
            .expect("the name can be used again");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn cancelled_identity_repair_excludes_bucket_deletion_until_it_ends() {
        let (dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "repaired-bucket";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let lost = drive_metadata_prefix(dirs.path(), 3, bucket).join(crate::bucket::metadata::BUCKET_INCARNATION_FILE);
        std::fs::remove_dir_all(&lost).expect("lose one identity copy");

        let object = identity_object(bucket);
        let (_pause, arrived, release) = crate::set_disk::ReadRepairPauseScope::install(RUSTFS_META_BUCKET, &object);
        let caller = tokio::spawn({
            let store = store.clone();
            async move { repair_identity(&store, bucket).await }
        });
        let bound = std::time::Duration::from_secs(20);
        tokio::time::timeout(bound, arrived.notified())
            .await
            .expect("the repair reaches its commit");
        caller.abort();
        assert!(caller.await.expect_err("the caller is gone").is_cancelled());

        let mut writer = std::pin::pin!(store.acquire_bucket_lifecycle_write_lock(bucket));
        assert!(futures::poll!(&mut writer).is_pending(), "deletion must wait for the repair");
        assert!(!lost.exists());
        release.notify_one();
        let _writer = tokio::time::timeout(bound, writer)
            .await
            .expect("the repair ends")
            .expect("lifecycle writer");
        assert!(lost.exists(), "the copy of a live bucket is repaired");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn identity_repair_reuses_the_lifecycle_lock_of_its_bucket_heal() {
        let (_dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "repaired-bucket";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let identity = bucket_identity(&store, bucket).await;

        let opts = Default::default();
        let heal = store.run_bucket_heal_at_incarnation(bucket, identity, &opts, |store, bucket, _| async move {
            let mut writer = std::pin::pin!(store.acquire_bucket_lifecycle_write_lock(&bucket));
            assert!(futures::poll!(&mut writer).is_pending(), "the bucket heal holds the reader");
            let reader = store.acquire_bucket_lifecycle_read_lock(&bucket);
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(200), reader)
                    .await
                    .is_err(),
                "a new reader waits behind the queued writer until it times out"
            );
            Ok(repair_identity(&store, &bucket).await)
        });
        assert!(heal.await.expect("bucket heal").is_none());
    }

    #[tokio::test]
    #[serial]
    async fn leftover_identity_is_neither_repaired_nor_kept() {
        for drives in [&[0][..], &[0, 1]] {
            let (dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
            metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
            let retired = leave_identity_copies(dirs.path(), &store, drives).await;

            let error = repair_identity(&store, DELETED_BUCKET).await;
            assert!(error.as_ref().is_some_and(crate::error::is_err_object_not_found), "{error:?}");
            assert_eq!(drives_with_metadata_prefix(dirs.path(), DELETED_BUCKET), drives.len());

            let cancel = CancellationToken::new();
            assert_eq!(store.reclaim_deleted_bucket_metadata(&cancel).await.expect("reclaim"), 1);
            assert_eq!(drives_with_metadata_prefix(dirs.path(), DELETED_BUCKET), 0);
            assert!(
                store
                    .is_bucket_incarnation_retired(DELETED_BUCKET, retired)
                    .await
                    .expect("retirement"),
                "the retirement record outlives the reclaim"
            );
            store
                .make_bucket(DELETED_BUCKET, &MakeBucketOptions::default())
                .await
                .expect("the name can be used again");
        }
    }

    #[tokio::test]
    #[serial]
    async fn identity_of_an_unproven_deletion_is_kept() {
        let (dirs, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let cancel = CancellationToken::new();
        crate::bucket::metadata::save_bucket_incarnation(store.clone(), DELETED_BUCKET, Uuid::new_v4())
            .await
            .expect("identity without a bucket");
        assert_eq!(store.reclaim_deleted_bucket_metadata(&cancel).await.expect("reclaim"), 0);

        // The record of one generation proves nothing about another.
        crate::bucket::retirement::commit_retirement(
            store.clone(),
            DELETED_BUCKET,
            Uuid::new_v4(),
            &ObjectOptions {
                max_parity: true,
                ..Default::default()
            },
        )
        .await
        .expect("retirement of another generation");
        assert_eq!(store.reclaim_deleted_bucket_metadata(&cancel).await.expect("reclaim"), 0);
        assert_eq!(drives_with_metadata_prefix(dirs.path(), DELETED_BUCKET), 4);

        // Too few copies to read, and no record that the name was ever deleted.
        let unrecorded = "unrecorded-bucket";
        crate::bucket::metadata::save_bucket_incarnation(store.clone(), unrecorded, Uuid::new_v4())
            .await
            .expect("identity without a bucket");
        for drive in 1..4 {
            std::fs::remove_dir_all(drive_metadata_prefix(dirs.path(), drive, unrecorded)).expect("lose a copy");
        }
        assert_eq!(store.reclaim_deleted_bucket_metadata(&cancel).await.expect("reclaim"), 0);
        assert_eq!(drives_with_metadata_prefix(dirs.path(), unrecorded), 1);
    }

    async fn take_set_disks_offline(
        ecstore: &ECStore,
        set: &Arc<crate::set_disk::SetDisks>,
        disk_indexes: &[usize],
    ) -> Vec<(usize, crate::disk::DiskStore)> {
        let offline = {
            let disks = set.disks.read().await;
            disk_indexes
                .iter()
                .map(|index| (*index, disks[*index].clone().expect("fault-injection disk should start online")))
                .collect::<Vec<_>>()
        };
        for (_, disk) in &offline {
            disk.close().await.expect("fault injection should stop per-disk monitoring");
            disk.force_offline_for_test();
        }
        // Empty slots can be renewed from the still-present disk paths by the endpoint monitor.
        // Keep the original handles and prove reconnect cannot clear their injected IO failure.
        set.connect_disks().await;
        {
            let disks = set.disks.read().await;
            for (index, disk) in &offline {
                let current = disks[*index].as_ref().expect("fault-injection slot should remain populated");
                assert!(Arc::ptr_eq(current, disk), "reconnect must preserve the fault-injection handle");
                assert_eq!(disk.runtime_state(), crate::disk::health_state::RuntimeDriveHealthState::Offline);
            }
        }
        let local_disk_map = ecstore.ctx.local_disk_map();
        let mut local_disks = local_disk_map.write().await;
        for (_, disk) in &offline {
            local_disks.insert(disk.endpoint().to_string(), None);
        }
        offline
    }

    async fn restore_set_disks(
        ecstore: &ECStore,
        set: &Arc<crate::set_disk::SetDisks>,
        offline: Vec<(usize, crate::disk::DiskStore)>,
    ) {
        {
            let local_disk_map = ecstore.ctx.local_disk_map();
            let mut local_disks = local_disk_map.write().await;
            for (_, disk) in &offline {
                local_disks.insert(disk.endpoint().to_string(), Some(Arc::clone(disk)));
            }
        }
        let disks = set.disks.read().await;
        for (index, disk) in offline {
            let current = disks[index].as_ref().expect("fault-injection slot should remain populated");
            assert!(Arc::ptr_eq(current, &disk), "fault-injection disk handle should remain unchanged");
            assert_eq!(disk.runtime_state(), crate::disk::health_state::RuntimeDriveHealthState::Offline);
            disk.reset_health_for_store_init_retry();
        }
    }

    #[tokio::test]
    async fn bucket_tags_for_policy_distinguish_absence_from_corrupt_metadata() {
        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], None).await;
        metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        assert!(
            store
                .get_bucket_tags_for_policy("not-created")
                .await
                .expect("confirmed missing bucket")
                .is_empty()
        );

        let bucket = "policy-bucket-tags";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create tagged bucket");
        let original = store.get_bucket_metadata(bucket).await.expect("read bucket metadata");
        let cases = &[
            (b"".as_slice(), Some(HashMap::new())),
            (b"<Tagging><TagSet/></Tagging>", Some(HashMap::new())),
            (
                b"<Tagging><TagSet><Tag><Key>Department</Key><Value>Finance</Value></Tag><Tag><Key>note</Key><Value></Value></Tag></TagSet></Tagging>",
                Some(HashMap::from([("Department".to_string(), "Finance".to_string()), ("note".to_string(), String::new())])),
            ),
            (b"<Tagging><TagSet>", None),
            (b"<Tagging><TagSet><Tag><Value>finance</Value></Tag></TagSet></Tagging>", None),
            (b"<Tagging><TagSet><Tag><Key>department</Key></Tag></TagSet></Tagging>", None),
            (b"<Tagging><TagSet><Tag><Key></Key><Value>finance</Value></Tag></TagSet></Tagging>", None),
            (
                b"<Tagging><TagSet><Tag><Key>department</Key><Value>finance</Value></Tag><Tag><Key>department</Key><Value>engineering</Value></Tag></TagSet></Tagging>",
                None,
            ),
        ];
        for (xml, expected) in cases {
            let mut metadata = (*original).clone();
            metadata.tagging_config_xml = xml.to_vec();
            metadata.tagging_config = crate::bucket::utils::deserialize(xml).ok();
            metadata_sys::set_bucket_metadata_in(&store.ctx, metadata)
                .await
                .expect("inject persisted tag state");
            let result = store.get_bucket_tags_for_policy(bucket).await;
            match expected {
                Some(tags) => assert_eq!(&result.expect("valid tag configuration"), tags),
                None => assert!(
                    crate::bucket::metadata::unreadable_config_refusal(
                        &result.expect_err("corrupt tags must not become an untagged bucket")
                    )
                    .is_some_and(|failure| failure.config_file == super::BUCKET_TAGGING_CONFIG),
                    "corrupt tags must carry a typed tagging refusal: {xml:?}"
                ),
            }
        }
    }

    #[tokio::test]
    async fn request_metadata_methods_fail_closed_before_instance_initialization() {
        let (_temp_dir, store) = setup_multi_pool_bucket_test_env().await;

        let expected = "bucket metadata sys not initialized for this instance";
        let errors = [
            store.get_bucket_metadata("bucket").await.unwrap_err(),
            store
                .get_bucket_tags_for_policy("bucket")
                .await
                .expect_err("uninitialized metadata must deny tag lookup"),
            store.get_bucket_policy("bucket").await.unwrap_err(),
            store.get_bucket_policy_raw("bucket").await.unwrap_err(),
            store.restricts_public_bucket_access("bucket").await.unwrap_err(),
            store
                .update_bucket_metadata_config("bucket", crate::bucket::metadata::BUCKET_POLICY_CONFIG, Vec::new())
                .await
                .unwrap_err(),
        ];
        for error in errors {
            assert_eq!(error.to_string(), format!("Io error: {expected}"));
        }
    }

    async fn create_bucket_with_object(ecstore: &Arc<ECStore>, bucket: &str, object: &str) {
        let generation_before_make = ecstore.scanner_namespace_mutation_generation();
        ecstore
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        assert_eq!(
            ecstore.scanner_namespace_mutation_generation(),
            generation_before_make.saturating_add(2),
            "successful bucket creation should fence scanner namespace activity before and after creation"
        );

        let generation_before_put = ecstore.scanner_namespace_mutation_generation();
        let mut reader = PutObjReader::from_vec(b"delete bucket semantics".to_vec());
        ecstore
            .put_object(
                bucket,
                object,
                &mut reader,
                &ObjectOptions {
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("object should be written");
        assert_eq!(
            ecstore.scanner_namespace_mutation_generation(),
            generation_before_put.saturating_add(3),
            "successful object creation must observe the logical mutation and both fanout boundaries"
        );
        ecstore
            .get_object_info(bucket, object, &ObjectOptions::default())
            .await
            .expect("object should be readable before bucket delete");
    }

    async fn any_disk_path_exists(disk_paths: &[PathBuf], relative_path: impl AsRef<Path>) -> bool {
        for disk_path in disk_paths {
            if tokio::fs::try_exists(disk_path.join(relative_path.as_ref()))
                .await
                .expect("test disk path should be stat-able")
            {
                return true;
            }
        }
        false
    }

    async fn any_disk_has_object_metadata(disk_paths: &[PathBuf], bucket: &str) -> bool {
        for disk_path in disk_paths {
            if super::has_xlmeta_files(&disk_path.join(bucket))
                .await
                .expect("object metadata scan should succeed")
            {
                return true;
            }
        }
        false
    }

    async fn write_metadata_less_part_on_all_disks(disk_paths: &[PathBuf], bucket: &str, object: &str) {
        for disk_path in disk_paths {
            let data_dir = Uuid::new_v4();
            let part_path = disk_path.join(bucket).join(object).join(data_dir.to_string()).join("part.1");
            tokio::fs::create_dir_all(part_path.parent().expect("part path should have a parent"))
                .await
                .expect("metadata-less data dir should be created");
            tokio::fs::write(part_path, b"orphan shard")
                .await
                .expect("metadata-less part should be written");
        }
    }

    async fn write_bucket_metadata_marker(disk_paths: &[PathBuf], metadata_prefix: &str) {
        for disk_path in disk_paths {
            let marker_path = disk_path.join(metadata_prefix).join("config.json");
            tokio::fs::create_dir_all(marker_path.parent().expect("metadata marker path should have a parent"))
                .await
                .expect("metadata marker parent should be created");
            tokio::fs::write(marker_path, b"bucket metadata")
                .await
                .expect("metadata marker should be written");
        }
    }

    #[tokio::test]
    #[serial]
    async fn replacement_bucket_remnant_requires_empty_minority_across_all_pools() {
        let (temp, store) = setup_bucket_quorum_test_env(&[3, 3], Some(1)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "empty-replacement-candidate";
        let remaining = temp.path().join("pool0-disk2").join(bucket);
        tokio::fs::create_dir(&remaining).await.expect("seed one stale directory");
        assert!(
            store
                .is_empty_replacement_bucket_remnant(bucket)
                .await
                .expect("probe all disks")
        );
        let other = &store.pools[1].disk_set[0];
        let offline = take_set_disks_offline(&store, other, &[2]).await;
        assert!(store.is_empty_replacement_bucket_remnant(bucket).await.is_err());
        restore_set_disks(&store, other, offline).await;
        for disk in 0..2 {
            tokio::fs::create_dir(temp.path().join(format!("pool1-disk{disk}")).join(bucket))
                .await
                .expect("establish namespace read quorum on the other pool");
        }
        assert!(
            !store
                .is_empty_replacement_bucket_remnant(bucket)
                .await
                .expect("probe restored topology")
        );
    }

    #[tokio::test]
    async fn admin_bucket_discovery_preserves_completeness_and_scope() {
        use crate::storage_api_contracts::admin::DiskSetSelector;
        let (temp, store) = setup_bucket_quorum_test_env(&[2, 2], None).await;
        let empty = store
            .list_buckets_for_admin_heal(None)
            .await
            .expect("empty namespace enumeration");
        assert!(empty.buckets.is_empty());
        assert!(empty.topology_complete);
        for disk in 0..2 {
            tokio::fs::create_dir(temp.path().join(format!("pool0-disk{disk}/healthy-bucket")))
                .await
                .expect("healthy bucket");
        }
        tokio::fs::create_dir(temp.path().join("pool1-disk0/partial-bucket"))
            .await
            .expect("single surviving bucket directory");
        let global = store
            .list_buckets_for_admin_heal(None)
            .await
            .expect("online disk enumeration");
        assert!(global.topology_complete, "every disk answered the candidate inventory");
        assert_eq!(
            global.buckets.iter().map(|b| b.name.as_str()).collect::<Vec<_>>(),
            ["healthy-bucket", "partial-bucket"]
        );
        let healthy = store
            .list_buckets_for_admin_heal(Some(DiskSetSelector::new(0, 0)))
            .await
            .expect("healthy scope");
        assert!(healthy.topology_complete);
        assert_eq!(healthy.buckets.len(), 1);
        assert_eq!(healthy.set_buckets.len(), 1);
        let partial = store
            .list_buckets_for_admin_heal(Some(DiskSetSelector::new(1, 0)))
            .await
            .expect("partial scope");
        assert!(partial.topology_complete);
        assert_eq!(partial.buckets[0].name, "partial-bucket");
        let invalid = store
            .list_buckets_for_admin_heal(Some(DiskSetSelector::new(0, 1)))
            .await
            .expect("unconfigured scope");
        assert!(!invalid.topology_complete);
        assert!(invalid.buckets.is_empty());
        let offline = take_set_disks_offline(&store, &store.pools[1].disk_set[0], &[0]).await;
        assert!(store.list_buckets_for_admin_heal(None).await.is_err(), "quorum errors must remain errors");
        assert!(
            store
                .list_buckets_for_admin_heal(Some(DiskSetSelector::new(0, 0)))
                .await
                .expect("unrelated offline pool")
                .topology_complete
        );
        restore_set_disks(&store, &store.pools[1].disk_set[0], offline).await;
    }

    #[test]
    fn should_not_override_when_metadata_created_is_unix_epoch() {
        assert!(!should_override_created_from_metadata(OffsetDateTime::UNIX_EPOCH));
    }

    #[test]
    fn should_override_when_metadata_created_is_valid_time() {
        let created = OffsetDateTime::from_unix_timestamp(1704067200).expect("valid timestamp");
        assert!(should_override_created_from_metadata(created));
    }

    #[test]
    fn table_bucket_delete_guard_rejects_remaining_catalog_metadata() {
        let err = validate_table_bucket_delete_allowed("table-bucket", true, true).unwrap_err();

        assert!(matches!(err, StorageError::BucketNotEmpty(bucket) if bucket == "table-bucket"));
        assert!(validate_table_bucket_delete_allowed("table-bucket", true, false).is_ok());
        assert!(validate_table_bucket_delete_allowed("regular-bucket", false, true).is_ok());
    }

    #[tokio::test]
    #[serial]
    async fn issue_11028_strict_catalog_sweep_reaches_children_on_other_sets() {
        check_strict_bucket_sweep(Arc::new(InstanceContext::new())).await;
    }

    #[tokio::test]
    #[serial]
    async fn issue_11028_strict_catalog_sweep_preserves_lock_disabled_cleanup() {
        let ctx = InstanceContext::with_lock_manager_for_test(Arc::new(rustfs_lock::GlobalLockManager::Disabled(
            rustfs_lock::DisabledLockManager::new(),
        )));
        check_strict_bucket_sweep(Arc::new(ctx)).await;
    }

    async fn check_strict_bucket_sweep(ctx: Arc<InstanceContext>) {
        let (_dir, store) = setup_bucket_test_sets(ctx, &[4], Some(2), 2).await;
        let pool = &store.pools[0];
        let bucket = "catalog-cleanup";
        let root = table_bucket_catalog_metadata_prefix(bucket);
        let root_set = pool.get_disks_by_key(&root);
        let child = (0..64)
            .map(|i| format!("{root}/namespaces/ns{i}/namespace-entry.json"))
            .find(|key| !Arc::ptr_eq(&pool.get_disks_by_key(key), &root_set))
            .expect("select a catalog entry on the other set");
        let neighbor = format!("{}/table-bucket.json", table_bucket_catalog_metadata_prefix("unrelated"));
        let metadata_root = format!("{BUCKET_META_PREFIX}/{bucket}");
        let metadata_set = pool.get_disks_by_key(&metadata_root);
        let record = (0..64)
            .map(|i| format!("{metadata_root}/hourly-lifecycle/{i}.json"))
            .find(|key| !Arc::ptr_eq(&pool.get_disks_by_key(key), &metadata_set))
            .expect("select bucket metadata on another set");
        for key in [&child, &record, &neighbor] {
            pool.put_object(
                RUSTFS_META_BUCKET,
                key,
                &mut PutObjReader::from_vec(b"catalog".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("seed catalog record");
        }
        let options = ObjectOptions {
            delete_prefix_object: true,
            ..Default::default()
        };
        store
            .delete_bucket_metadata_prefixes_strict(bucket, false, &options)
            .await
            .expect("strict sweep");
        for (key, present) in [(&child, false), (&record, false), (&neighbor, true)] {
            let versions = pool
                .get_disks_by_key(key)
                .load_file_info_versions_exact(RUSTFS_META_BUCKET, key)
                .await
                .expect("exact lookup");
            assert_eq!(versions.is_some(), present, "{key}");
        }
    }

    #[test]
    fn bucket_delete_metadata_cleanup_removes_internal_table_catalog_prefix() {
        let prefixes = bucket_delete_metadata_cleanup_prefixes("analytics");

        assert!(prefixes.contains(&table_bucket_catalog_metadata_prefix("analytics")));
        let metadata_file_idx = prefixes
            .iter()
            .position(|p| p == "buckets/analytics/.metadata.bin")
            .expect("explicit .metadata.bin prefix");
        let root_idx = prefixes
            .iter()
            .position(|p| p == "buckets/analytics")
            .expect("bucket metadata root prefix");
        assert!(
            metadata_file_idx < root_idx,
            ".metadata.bin must be deleted before the directory sweep removes .bucket-incarnation"
        );

        let replacement_prefixes = bucket_delete_metadata_cleanup_prefixes(crate::disk::HEAL_REPLACEMENT_RECOVERY_DIR);
        let replacement_meta_idx = replacement_prefixes
            .iter()
            .position(|p| p.ends_with("/.metadata.bin"))
            .expect("replacement .metadata.bin prefix");
        let replacement_sidecar_idx = replacement_prefixes
            .iter()
            .position(|p| p.ends_with("/.bucket-incarnation"))
            .expect("replacement .bucket-incarnation prefix");
        assert!(
            replacement_meta_idx < replacement_sidecar_idx,
            "replacement bucket cleanup must delete .metadata.bin before .bucket-incarnation"
        );
    }

    #[tokio::test]
    #[serial]
    async fn replacement_named_bucket_delete_preserves_recovery_and_recreates_clean_metadata() {
        use crate::bucket::metadata::{BUCKET_QUOTA_CONFIG_FILE, BUCKET_TAGGING_CONFIG, BUCKET_VERSIONING_CONFIG};

        let (_temp, store) = setup_bucket_quorum_test_env(&[4], None).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "ahm-replacement";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create legal bucket");
        let old_incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("old incarnation");
        for (config, bytes) in [
            (BUCKET_QUOTA_CONFIG_FILE, br#"{"quota":1024,"quota_type":"Hard"}"#.as_slice()),
            (
                BUCKET_TAGGING_CONFIG,
                b"<Tagging><TagSet><Tag><Key>old</Key><Value>value</Value></Tag></TagSet></Tagging>".as_slice(),
            ),
            (
                BUCKET_VERSIONING_CONFIG,
                b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".as_slice(),
            ),
        ] {
            metadata_sys::update_in(&store.ctx, bucket, config, bytes.to_vec())
                .await
                .expect("persist old configuration");
        }
        let ledger_path = format!("config/quota-ledger/{bucket}.json");
        // V1 precharges outstanding growth: four live bytes plus the
        // crash-left reservation's 100 bytes must already be accounted.
        let ledger = serde_json::to_vec(&serde_json::json!({
            "version": 1, "bucket_incarnation": old_incarnation,
            "quota_revision_unix_nanos": 0, "accounted_usage": 104,
            "reservations": {Uuid::new_v4().to_string(): {
                "object": "crashed-put", "old_size": 0, "new_size": 100,
                "created_at": 0, "pool_index": 0, "set_index": 0, "commit_started": false
            }}, "reconcile_required": true
        }))
        .expect("encode crash-left ledger");

        // The storage API requires the same legacy-quota admission supplied
        // by the S3 handler, even for this small fixture object.
        let mut live_options = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        assert!(live_options.set_quota_admission(0, 1024));
        // Failed deletion must leave both the live incarnation and its ledger alone.
        store
            .put_object(bucket, "live", &mut PutObjReader::from_vec(b"live".to_vec()), &live_options)
            .await
            .expect("write live object");
        crate::config::com::save_config(store.clone(), &ledger_path, ledger.clone())
            .await
            .expect("persist old ledger");
        assert!(matches!(
            store.delete_bucket(bucket, &DeleteBucketOptions::default()).await,
            Err(StorageError::BucketNotEmpty(_))
        ));
        assert_eq!(
            crate::config::com::read_config(store.clone(), &ledger_path)
                .await
                .expect("live ledger remains"),
            ledger
        );
        // Remove every version; the configured bucket is otherwise still empty.
        let versions = store
            .clone()
            .list_object_versions(bucket, "", None, None, None, 100)
            .await
            .expect("list live versions");
        for object in versions.objects {
            store
                .delete_object(
                    bucket,
                    &object.name,
                    ObjectOptions {
                        version_id: object.version_id.map(|id| id.to_string()),
                        ..Default::default()
                    },
                )
                .await
                .expect("remove live version");
        }

        let root = format!("{BUCKET_META_PREFIX}/{bucket}");
        let task = Uuid::new_v4();
        let recovery_names = [
            "ahm_replacement_intent.json",
            "ahm_replacement_intent_seal",
            "ahm_replacement_completion_proof.json",
        ]
        .map(|suffix| format!("{task}_{suffix}"));
        let disk_paths = store.pools[0].disk_set[0]
            .disks
            .read()
            .await
            .iter()
            .flatten()
            .map(|disk| PathBuf::from(disk.endpoint().to_string()))
            .collect::<Vec<_>>();
        for disk in &disk_paths {
            let directory = disk.join(RUSTFS_META_BUCKET).join(&root);
            for name in &recovery_names {
                tokio::fs::write(directory.join(name), b"durable heal record")
                    .await
                    .expect("seed raw recovery record");
            }
            // Legacy standalone settings and bucket-owned subtrees must not survive.
            for name in [
                "quota.json",
                "versioning.xml",
                "policy.json",
                "bucket-targets.json",
                "integrity-jobs/job.json",
                ".replication/resync.bin",
                ".usage-cache.bin",
            ] {
                let path = directory.join(name);
                tokio::fs::create_dir_all(path.parent().expect("fixture parent"))
                    .await
                    .expect("legacy parent");
                tokio::fs::write(path, b"old bucket configuration")
                    .await
                    .expect("seed legacy configuration");
            }
        }
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("delete legal same-name bucket");
        assert!(matches!(
            crate::config::com::read_config(store.clone(), &ledger_path).await,
            Err(StorageError::ConfigNotFound)
        ));
        for disk in &disk_paths {
            let directory = disk.join(RUSTFS_META_BUCKET).join(&root);
            for name in &recovery_names {
                assert_eq!(
                    tokio::fs::read(directory.join(name)).await.expect("recovery record survives"),
                    b"durable heal record"
                );
            }
            for prefix in bucket_delete_metadata_cleanup_prefixes(bucket)
                .into_iter()
                .filter(|p| p.starts_with(&root))
            {
                assert!(
                    !disk.join(RUSTFS_META_BUCKET).join(prefix).exists(),
                    "bucket-owned metadata must be removed"
                );
            }
        }
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("recreate legal bucket");
        let fresh = metadata_sys::get_in(&store.ctx, bucket).await.expect("fresh metadata");
        assert_ne!(fresh.bucket_incarnation_id, old_incarnation);
        assert!(fresh.quota_config_json.is_empty());
        assert!(fresh.tagging_config_xml.is_empty());
        assert!(fresh.versioning_config_xml.is_empty());
        assert!(fresh.policy_config_json.is_empty());
        // The strict purge/recovery cleanup must share the same ownership boundary.
        store
            .cleanup_deleted_bucket_metadata_strict(bucket, true)
            .await
            .expect("strict metadata cleanup");
        for disk in &disk_paths {
            for name in &recovery_names {
                assert_eq!(
                    tokio::fs::read(disk.join(RUSTFS_META_BUCKET).join(&root).join(name))
                        .await
                        .expect("strict cleanup preserves recovery"),
                    b"durable heal record"
                );
            }
        }
    }

    #[test]
    fn bucket_delete_marker_path_uses_internal_deleted_bucket_metadata_prefix() {
        assert_eq!(bucket_deleted_marker_prefix("analytics"), "buckets/.deleted/analytics");
        assert_eq!(
            bucket_deleted_marker_volume("analytics"),
            format!("{RUSTFS_META_BUCKET}/{BUCKET_META_PREFIX}/.deleted/analytics")
        );
    }

    #[test]
    fn bucket_listing_selects_request_and_scanner_fanout() {
        assert_eq!(bucket_list_set_concurrency(0, SCANNER_BUCKET_LIST_SET_CONCURRENCY), 1);
        assert_eq!(bucket_list_set_concurrency(2, SCANNER_BUCKET_LIST_SET_CONCURRENCY), 2);
        assert_eq!(
            bucket_list_set_concurrency(100, SCANNER_BUCKET_LIST_SET_CONCURRENCY),
            SCANNER_BUCKET_LIST_SET_CONCURRENCY
        );
        assert_eq!(bucket_list_set_concurrency(100, usize::MAX), 100);
        assert_eq!(ECStore::bucket_sets_concurrency_limit(16), None);
        assert_eq!(ECStore::bucket_sets_concurrency_limit(32), None);
        assert_eq!(ECStore::bucket_sets_concurrency_limit(64), Some(32));
        assert_eq!(ECStore::bucket_sets_concurrency_limit(256), Some(16));
    }

    #[tokio::test]
    async fn metadata_less_residue_scan_ignores_empty_dirs_and_reports_uuid_data() {
        let root = tempfile::tempdir().expect("temporary bucket root should be created");
        let bucket_path = root.path().join("bucket");
        tokio::fs::create_dir_all(bucket_path.join("empty/child"))
            .await
            .expect("empty directory residue should be created");

        let empty = scan_metadata_less_residue(&bucket_path)
            .await
            .expect("empty residue scan should succeed");
        assert!(!empty.has_residue_without_xlmeta());

        let data_dir = Uuid::new_v4();
        let part_path = bucket_path.join("object").join(data_dir.to_string()).join("part.1");
        tokio::fs::create_dir_all(part_path.parent().expect("part path should have a parent"))
            .await
            .expect("data dir should be created");
        tokio::fs::write(&part_path, b"orphan shard")
            .await
            .expect("part file should be written");

        let residue = scan_metadata_less_residue(&bucket_path)
            .await
            .expect("metadata-less residue scan should succeed");
        assert!(residue.has_residue_without_xlmeta());
        assert_eq!(residue.files, 1);
        assert_eq!(residue.uuid_data_dirs, 1);
        let sample = residue.sample.as_deref().expect("part sample should be recorded");
        assert!(sample.starts_with("object/"));
        assert!(sample.ends_with("/part.1"));
    }

    #[tokio::test]
    async fn metadata_less_residue_scan_shares_one_entry_budget_across_roots() {
        let root = tempfile::tempdir().expect("temporary diagnostic roots should be created");
        let first_root = root.path().join("disk-a");
        let second_root = root.path().join("disk-b");
        tokio::fs::create_dir_all(&first_root)
            .await
            .expect("first diagnostic root should be created");
        tokio::fs::create_dir_all(&second_root)
            .await
            .expect("second diagnostic root should be created");
        for index in 0..3 {
            std::fs::write(first_root.join(format!("first-{index}")), b"").expect("first-root fixture should be written");
            std::fs::write(second_root.join(format!("second-{index}")), b"").expect("second-root fixture should be written");
        }

        let mut budget = BucketDeleteDiagnosticBudget::with_limits(4, Duration::from_secs(5));
        let first = scan_metadata_less_residue_with_budget(&first_root, &mut budget)
            .await
            .expect("first root should fit the shared budget");
        assert!(!first.diagnostic_truncated);
        let second = scan_metadata_less_residue_with_budget(&second_root, &mut budget)
            .await
            .expect("second root should stop at the remaining shared budget");
        assert!(second.diagnostic_truncated);
        assert!(first.entries_scanned + second.entries_scanned <= 4);
    }

    #[tokio::test]
    async fn metadata_less_residue_scan_honors_an_expired_request_deadline() {
        let root = tempfile::tempdir().expect("temporary diagnostic root should be created");
        std::fs::write(root.path().join("orphan"), b"").expect("deadline fixture should be written");
        let mut budget = BucketDeleteDiagnosticBudget::with_limits(8, Duration::ZERO);

        let scan = scan_metadata_less_residue_with_budget(root.path(), &mut budget)
            .await
            .expect("an expired diagnostic budget should fail closed without an IO error");

        assert!(scan.diagnostic_truncated);
        assert_eq!(scan.entries_scanned, 0);
        assert_eq!(scan.diagnostic_bytes_read, 0);
    }

    #[tokio::test]
    async fn metadata_less_residue_scan_stops_at_diagnostic_budget() {
        let root = tempfile::tempdir().expect("temporary bucket root should be created");
        let bucket_path = root.path().join("bucket");
        tokio::fs::create_dir_all(&bucket_path)
            .await
            .expect("budget fixture directory should be created");
        for index in 0..(BUCKET_DELETE_DIAGNOSTIC_MAX_ENTRIES + 32) {
            std::fs::write(bucket_path.join(format!("orphan-{index:05}")), b"").expect("budget fixture file should be created");
        }

        let residue = scan_metadata_less_residue(&bucket_path)
            .await
            .expect("budgeted residue scan should fail closed without an IO error");
        assert!(residue.diagnostic_truncated);
        assert!(residue.has_residue_without_xlmeta());
        assert!(!residue.xlmeta_found);
        assert!(residue.entries_scanned <= BUCKET_DELETE_DIAGNOSTIC_MAX_ENTRIES);
        assert!(residue.files <= BUCKET_DELETE_DIAGNOSTIC_MAX_ENTRIES);
        assert_eq!(residue.diagnostic_bytes_read, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn bucket_residue_scan_distinguishes_visible_and_tier_free_xlmeta() {
        // Classification keeps the production budget, but real filesystem
        // scheduling must not advance the clock before classification finishes.
        let (clock_guard_tx, clock_guard_rx) = std::sync::mpsc::channel::<()>();
        let clock_guard = tokio::task::spawn_blocking(move || clock_guard_rx.recv());
        let root = tempfile::tempdir().expect("temporary bucket root should be created");
        let bucket_path = root.path().join("bucket");
        let visible_path = bucket_path.join("visible").join(STORAGE_FORMAT_FILE);
        tokio::fs::create_dir_all(visible_path.parent().expect("visible xl.meta should have a parent"))
            .await
            .expect("visible object directory should be created");
        let mut visible = FileMeta::new();
        visible
            .add_version(FileInfo {
                version_id: Some(Uuid::new_v4()),
                mod_time: Some(OffsetDateTime::now_utc()),
                ..Default::default()
            })
            .expect("visible version should encode");
        tokio::fs::write(&visible_path, visible.marshal_msg().expect("visible xl.meta should marshal"))
            .await
            .expect("visible xl.meta should be written");

        let visible_scan = scan_metadata_less_residue(&bucket_path)
            .await
            .expect("visible xl.meta scan should succeed");
        assert!(!visible_scan.diagnostic_truncated, "{visible_scan:?}");
        assert_eq!(visible_scan.xlmeta_blocker, Some(BucketDeleteBlockerKind::VisibleVersion));

        tokio::fs::remove_dir_all(bucket_path.join("visible"))
            .await
            .expect("visible fixture should be removed");
        let free_path = bucket_path.join("free").join(STORAGE_FORMAT_FILE);
        tokio::fs::create_dir_all(free_path.parent().expect("free xl.meta should have a parent"))
            .await
            .expect("free-version object directory should be created");
        let source_version_id = Uuid::new_v4();
        let mut free = FileMeta::new();
        free.add_version(FileInfo {
            version_id: Some(source_version_id),
            transition_status: TRANSITION_COMPLETE.to_string(),
            transitioned_objname: "remote/object".to_string(),
            transition_version_id: Some(Uuid::new_v4()),
            transition_tier: "WARM".to_string(),
            mod_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        })
        .expect("transitioned source should encode");
        let mut delete = FileInfo {
            version_id: Some(source_version_id),
            mod_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        };
        delete.set_tier_free_version_id(&Uuid::new_v4().to_string());
        free.delete_version(&delete)
            .expect("transitioned source delete should create a free-version");
        tokio::fs::write(&free_path, free.marshal_msg().expect("free-version xl.meta should marshal"))
            .await
            .expect("free-version xl.meta should be written");

        let free_scan = scan_metadata_less_residue(&bucket_path)
            .await
            .expect("free-version xl.meta scan should succeed");
        assert!(!free_scan.diagnostic_truncated, "{free_scan:?}");
        assert_eq!(free_scan.xlmeta_blocker, Some(BucketDeleteBlockerKind::TierFreeVersion));

        tokio::fs::remove_dir_all(bucket_path.join("free"))
            .await
            .expect("free-version fixture should be removed");

        let exact_limit_path = bucket_path.join("exact-limit").join(STORAGE_FORMAT_FILE);
        tokio::fs::create_dir_all(exact_limit_path.parent().expect("exact-limit xl.meta should have a parent"))
            .await
            .expect("exact-limit object directory should be created");
        let exact_limit = tokio::fs::File::create(&exact_limit_path)
            .await
            .expect("exact-limit xl.meta should be created");
        exact_limit
            .set_len(BUCKET_DELETE_XLMETA_DIAGNOSTIC_MAX_BYTES)
            .await
            .expect("exact-limit xl.meta should be extended without allocating its contents");
        let exact_limit_scan = scan_metadata_less_residue(&bucket_path)
            .await
            .expect("exact-limit xl.meta scan should remain fail closed");
        assert!(!exact_limit_scan.diagnostic_truncated, "{exact_limit_scan:?}");
        assert_eq!(exact_limit_scan.xlmeta_blocker, Some(BucketDeleteBlockerKind::UnknownXlMeta));
        assert_eq!(exact_limit_scan.diagnostic_bytes_read, BUCKET_DELETE_XLMETA_DIAGNOSTIC_MAX_BYTES);
        tokio::fs::remove_dir_all(bucket_path.join("exact-limit"))
            .await
            .expect("exact-limit fixture should be removed");

        let oversized_path = bucket_path.join("oversized").join(STORAGE_FORMAT_FILE);
        tokio::fs::create_dir_all(oversized_path.parent().expect("oversized xl.meta should have a parent"))
            .await
            .expect("oversized object directory should be created");
        let oversized = tokio::fs::File::create(&oversized_path)
            .await
            .expect("oversized xl.meta should be created");
        oversized
            .set_len(BUCKET_DELETE_XLMETA_DIAGNOSTIC_MAX_BYTES + 1)
            .await
            .expect("oversized xl.meta should be extended without allocating its contents");
        let oversized_scan = scan_metadata_less_residue(&bucket_path)
            .await
            .expect("oversized xl.meta scan should remain fail closed");
        assert!(!oversized_scan.diagnostic_truncated, "{oversized_scan:?}");
        assert_eq!(oversized_scan.xlmeta_blocker, Some(BucketDeleteBlockerKind::UnknownXlMeta));
        assert_eq!(oversized_scan.diagnostic_bytes_read, 0);
        assert!(oversized_scan.diagnostic_bytes_read <= BUCKET_DELETE_XLMETA_DIAGNOSTIC_MAX_BYTES);

        drop(clock_guard_tx);
        let _ = clock_guard
            .await
            .expect("classification clock guard should exit after its sender is dropped");

        // An exhausted diagnostic budget may return before observing xl.meta.
        // It must report truncation rather than inventing a classification.
        let first_io_started = Arc::new(AtomicBool::new(false));
        let mut budget = BucketDeleteDiagnosticBudget::new().with_first_io_delay(
            BUCKET_DELETE_DIAGNOSTIC_MAX_ELAPSED + Duration::from_millis(100),
            first_io_started.clone(),
        );
        let truncated = scan_metadata_less_residue_with_budget(&bucket_path, &mut budget)
            .await
            .expect("a diagnostic timeout should return a partial scan");
        assert!(first_io_started.load(Ordering::SeqCst));
        assert!(truncated.diagnostic_truncated, "{truncated:?}");
        assert_eq!(truncated.xlmeta_blocker, None);
        assert_eq!(truncated.entries_scanned, 0);
        assert_eq!(truncated.diagnostic_bytes_read, 0);
    }

    #[tokio::test]
    #[serial]
    async fn bucket_namespace_reads_keep_pre_expansion_bucket_visible() {
        let (_temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
        let bucket = format!("pre-expansion-{}", Uuid::new_v4().simple());
        let object = "existing-object";
        ecstore.pools[0].disk_set[0]
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created in the original pool only");
        let mut reader = PutObjReader::from_vec(b"object written before pool expansion".to_vec());
        ecstore.pools[0]
            .put_object(&bucket, object, &mut reader, &ObjectOptions::default())
            .await
            .expect("object should be written in the original pool only");

        let buckets = ecstore
            .list_bucket(&BucketOptions::default())
            .await
            .expect("S3 bucket listing should remain available after adding an empty pool");
        assert!(buckets.iter().any(|entry| entry.name == bucket));

        let info = ecstore
            .get_bucket_info(&bucket, &BucketOptions::default())
            .await
            .expect("bucket validation should accept a bucket present in the original pool");
        assert_eq!(info.name, bucket);

        metadata_sys::init_bucket_metadata_sys(ecstore.clone(), vec![bucket.clone()]).await;
        let listed = ecstore
            .clone()
            .list_objects_v2(&bucket, "", None, None, 1000, false, None, false)
            .await
            .expect("ListObjectsV2 should remain available after adding an empty pool");
        assert!(listed.objects.iter().any(|entry| entry.name == object));
        ecstore.pools[1].disk_set[0]
            .get_bucket_info(&bucket, &BucketOptions::default())
            .await
            .expect("metadata initialization should heal the bucket volume into the expansion pool");

        let object_info = ecstore
            .get_object_info(&bucket, object, &ObjectOptions::default())
            .await
            .expect("an object in the original pool should remain readable after expansion");
        assert_eq!(object_info.name, object);
    }

    #[tokio::test]
    #[serial]
    async fn bucket_creation_accepts_exact_quorum_in_every_set() {
        let (_temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
        let bucket = format!("exact-set-quorum-{}", Uuid::new_v4().simple());
        let original_set = Arc::clone(&ecstore.pools[0].disk_set[0]);
        let offline = take_set_disks_offline(&ecstore, &original_set, &[0]).await;

        ecstore
            .make_bucket_on_sets(&bucket, &MakeBucketOptions::default())
            .await
            .expect("three of four disks should satisfy the original set quorum");

        restore_set_disks(&ecstore, &original_set, offline).await;
        for pool in &ecstore.pools {
            pool.disk_set[0]
                .get_bucket_info(&bucket, &BucketOptions::default())
                .await
                .expect("every set should expose a bucket created at its exact quorum");
        }
    }

    #[tokio::test]
    #[serial]
    async fn bucket_creation_rejects_cross_pool_quorum_subsidy() {
        let (_temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
        metadata_sys::init_bucket_metadata_sys(ecstore.clone(), Vec::new()).await;
        let bucket = format!("create-set-quorum-minus-one-{}", Uuid::new_v4().simple());
        let original_set = Arc::clone(&ecstore.pools[0].disk_set[0]);
        let offline = take_set_disks_offline(&ecstore, &original_set, &[0, 1]).await;

        let err = ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect_err("a healthy expansion pool must not subsidize a failed original set");
        restore_set_disks(&ecstore, &original_set, offline).await;
        assert!(
            matches!(&err, StorageError::InsufficientWriteQuorum(name, object) if name == &bucket && object.is_empty()),
            "unexpected error: {err}"
        );
        for pool in &ecstore.pools {
            assert_eq!(
                pool.disk_set[0]
                    .get_bucket_info(&bucket, &BucketOptions::default())
                    .await
                    .expect_err("failed creation must not leave an authoritative bucket"),
                StorageError::VolumeNotFound
            );
        }
    }

    #[tokio::test]
    #[serial]
    async fn bucket_creation_prioritizes_hard_set_error_over_existing_bucket() {
        let (_temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
        metadata_sys::init_bucket_metadata_sys(ecstore.clone(), Vec::new()).await;
        let bucket = format!("create-hard-error-{}", Uuid::new_v4().simple());
        ecstore.pools[0].disk_set[0]
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("the original pool should contain the bucket");
        let expansion_set = Arc::clone(&ecstore.pools[1].disk_set[0]);
        let offline = take_set_disks_offline(&ecstore, &expansion_set, &[0, 1]).await;

        let err = ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect_err("a hard set failure must outrank BucketExists from another set");
        restore_set_disks(&ecstore, &expansion_set, offline).await;
        assert!(
            matches!(&err, StorageError::InsufficientWriteQuorum(name, object) if name == &bucket && object.is_empty()),
            "unexpected error: {err}"
        );
        ecstore.pools[0].disk_set[0]
            .get_bucket_info(&bucket, &BucketOptions::default())
            .await
            .expect("failure in another set must not roll back a pre-existing bucket");
    }

    #[cfg(unix)]
    #[derive(Clone, Copy, Debug)]
    enum NativeRetryPublicationFault {
        ExistingDirectory,
        SymlinkLoop,
        NotADirectory,
    }

    #[cfg(unix)]
    async fn check_native_retry_error_reduction(
        width: usize,
        faults: &[(usize, usize, NativeRetryPublicationFault)],
        force_create: bool,
        check: impl FnOnce(&str, crate::error::Result<()>),
    ) {
        use crate::disk::os::prepared_publication_test_hooks;
        use futures::FutureExt;

        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[width, width], None).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("retry-reduction-{}", Uuid::new_v4().simple());
        let opts = MakeBucketOptions {
            lock_enabled: true,
            force_create,
            ..Default::default()
        };
        super::fail_next_bucket_creation_after_intent(&bucket);
        let initial_error = store
            .make_bucket(&bucket, &opts)
            .await
            .expect_err("interrupt the real producer after granting its native continuation witness");
        assert!(
            initial_error
                .to_string()
                .contains("injected failure after bucket creation intent persistence")
        );
        let (original, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&store.ctx, &bucket)
            .await
            .expect("read the producer's complete persisted intent");
        assert!(persisted && original.lock_enabled && !original.bucket_creation_committed);
        assert!(!original.bucket_incarnation_id.is_nil());
        let original_bytes = original.marshal_msg().expect("encode the original intent");
        assert_eq!(
            store
                .bucket_incarnation_id_from_disk(&bucket)
                .await
                .expect("read the original sidecar"),
            original.bucket_incarnation_id
        );

        let mut roots = Vec::new();
        for pool in &store.pools {
            roots.push(
                pool.disk_set[0]
                    .disks
                    .read()
                    .await
                    .iter()
                    .map(|disk| disk.as_ref().expect("all real native disks must start online").path())
                    .collect::<Vec<_>>(),
            );
        }
        assert_eq!(roots.iter().map(Vec::len).collect::<Vec<_>>(), [width, width]);
        let observations = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut hooks = Vec::new();
        let mut owned_paths = Vec::new();
        for (pool_index, pool_roots) in roots.iter().enumerate() {
            for (disk_index, root) in pool_roots.iter().enumerate() {
                let path = root.join(&bucket);
                let blocker = root.join(format!("{bucket}-file"));
                owned_paths.extend([path.clone(), blocker.clone()]);
                let fault = faults
                    .iter()
                    .find(|(pool, disk, _)| (*pool, *disk) == (pool_index, disk_index))
                    .map(|(_, _, fault)| *fault);
                let callback_path = path.clone();
                let callback_observations = observations.clone();
                hooks.push(prepared_publication_test_hooks::install_at(
                    prepared_publication_test_hooks::Stage::CreateDirectory,
                    &path,
                    move || {
                        // This hook runs inside actual make_volume, after the verified proof is consumed.
                        let installed = match fault {
                            Some(NativeRetryPublicationFault::ExistingDirectory) => std::fs::create_dir(&callback_path),
                            Some(NativeRetryPublicationFault::SymlinkLoop) => {
                                std::os::unix::fs::symlink(&callback_path, &callback_path)
                            }
                            Some(NativeRetryPublicationFault::NotADirectory) => std::fs::write(&blocker, b"not a directory")
                                .and_then(|()| std::os::unix::fs::symlink(blocker.join("child"), &callback_path)),
                            None => Ok(()),
                        };
                        let observed = std::fs::metadata(&callback_path).map(|_| ());
                        callback_observations
                            .lock()
                            .expect("publication observations mutex")
                            .push((pool_index, disk_index, fault, installed, observed));
                    },
                ));
            }
        }

        let outcome = std::panic::AssertUnwindSafe(async {
            let result = store.make_bucket(&bucket, &opts).await;
            {
                let observations = observations.lock().expect("publication observations mutex");
                assert_eq!(observations.len(), 2 * width, "every disk must reach real continuation fanout");
                for (pool, disk, fault, installed, observed) in observations.iter() {
                    assert!(installed.is_ok(), "pool {pool}, disk {disk}: cannot install real fault: {installed:?}");
                    match fault {
                        Some(NativeRetryPublicationFault::ExistingDirectory) => {
                            assert!(observed.is_ok(), "the actual metadata syscall must see the directory");
                        }
                        Some(NativeRetryPublicationFault::SymlinkLoop) => {
                            assert_eq!(
                                observed
                                    .as_ref()
                                    .expect_err("the actual metadata syscall must hit the loop")
                                    .raw_os_error(),
                                Some(libc::ELOOP)
                            );
                        }
                        Some(NativeRetryPublicationFault::NotADirectory) => {
                            assert_eq!(
                                observed
                                    .as_ref()
                                    .expect_err("the actual metadata syscall must traverse the file")
                                    .kind(),
                                std::io::ErrorKind::NotADirectory
                            );
                        }
                        None => assert_eq!(
                            observed
                                .as_ref()
                                .expect_err("the unfaulted volume must still be absent at publication")
                                .kind(),
                            std::io::ErrorKind::NotFound
                        ),
                    }
                }
            }
            let succeeded = result.is_ok();
            check(&bucket, result);
            let (after, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&store.ctx, &bucket)
                .await
                .expect("read metadata after the public retry and its normal rollback");
            if succeeded {
                let mut expected = original.clone();
                expected.bucket_creation_committed = true;
                assert!(persisted);
                assert_eq!(
                    after.marshal_msg().expect("encode the committed retry"),
                    expected
                        .marshal_msg()
                        .expect("encode the original intent with its commit bit"),
                    "success must commit the original complete intent and generation"
                );
            } else if persisted {
                assert_eq!(
                    after.marshal_msg().expect("encode the retained intent after failed rollback"),
                    original_bytes,
                    "a failed retry must not replace or commit an intent left by normal rollback"
                );
            } else {
                for path in roots.iter().flatten().map(|root| root.join(&bucket)) {
                    assert_eq!(
                        std::fs::symlink_metadata(path)
                            .expect_err("completed rollback must remove physical volumes")
                            .kind(),
                        std::io::ErrorKind::NotFound
                    );
                }
            }
            if persisted {
                assert_eq!(
                    store
                        .bucket_incarnation_id_from_disk(&bucket)
                        .await
                        .expect("read the retained sidecar"),
                    original.bucket_incarnation_id,
                    "the retry must preserve the producer's generation"
                );
            }
        })
        .catch_unwind()
        .await;

        drop(hooks);
        let mut cleanup_errors = Vec::new();
        for path in owned_paths {
            let removed = match std::fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.is_dir() => std::fs::remove_dir_all(&path),
                Ok(_) => std::fs::remove_file(&path),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(error),
            };
            if let Err(error) = removed {
                cleanup_errors.push((path, error));
            }
        }
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
        assert!(
            cleanup_errors.is_empty(),
            "owned publication faults must be cleaned up: {cleanup_errors:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn native_creation_retry_requires_each_sets_actual_majority() {
        for (width, first_faults, second_faults, succeeds) in
            [(4, 1, 1, true), (4, 2, 0, false), (6, 2, 2, true), (6, 0, 3, false)]
        {
            let faults = [(0, first_faults), (1, second_faults)]
                .into_iter()
                .flat_map(|(pool, count)| (0..count).map(move |disk| (pool, disk, NativeRetryPublicationFault::SymlinkLoop)))
                .collect::<Vec<_>>();
            check_native_retry_error_reduction(width, &faults, false, |bucket, result| {
                if succeeds {
                    result.expect("an exact majority of successful publications in each set must suffice");
                } else {
                    assert!(
                        matches!(&result, Err(StorageError::InsufficientWriteQuorum(name, object)) if name == bucket && object.is_empty()),
                        "a healthy set cannot subsidize the other set's actual quorum: {result:?}"
                    );
                }
            })
            .await;
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn native_creation_retry_prioritizes_hard_error_over_volume_exists_in_both_set_orders() {
        for hard_pool in [0, 1] {
            for force_create in [false, true] {
                let faults = [(0, 3), (1, 3)]
                    .into_iter()
                    .flat_map(|(pool, count)| {
                        (0..count).map(move |disk| {
                            (
                                pool,
                                disk,
                                if pool == hard_pool {
                                    NativeRetryPublicationFault::SymlinkLoop
                                } else {
                                    NativeRetryPublicationFault::ExistingDirectory
                                },
                            )
                        })
                    })
                    .collect::<Vec<_>>();
                check_native_retry_error_reduction(4, &faults, force_create, |_, result| {
                    assert!(
                        matches!(
                            &result,
                            Err(StorageError::Io(error))
                                if error.kind() == std::io::Error::from_raw_os_error(libc::ELOOP).kind()
                                    && error.to_string() == std::io::Error::from_raw_os_error(libc::ELOOP).to_string()
                        ),
                        "the real hard syscall error must outrank the other set's VolumeExists: {result:?}"
                    );
                })
                .await;
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn native_creation_retry_force_create_normalizes_volume_exists() {
        let faults = [(0, 3), (1, 3)]
            .into_iter()
            .flat_map(|(pool, count)| (0..count).map(move |disk| (pool, disk, NativeRetryPublicationFault::ExistingDirectory)))
            .collect::<Vec<_>>();
        for force_create in [false, true] {
            check_native_retry_error_reduction(4, &faults, force_create, |bucket, result| {
                if force_create {
                    result.expect("force_create must accept real VolumeExists at both sets' quorums");
                } else {
                    assert!(
                        matches!(&result, Err(StorageError::BucketExists(name)) if name == bucket),
                        "the same real directories must report BucketExists without force_create: {result:?}"
                    );
                }
            })
            .await;
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn native_creation_retry_preserves_first_hard_error_in_set_order() {
        for first_is_loop in [false, true] {
            let faults = [(0, 3), (1, 3)]
                .into_iter()
                .flat_map(|(pool, count)| {
                    (0..count).map(move |disk| {
                        (
                            pool,
                            disk,
                            if (pool == 0) == first_is_loop {
                                NativeRetryPublicationFault::SymlinkLoop
                            } else {
                                NativeRetryPublicationFault::NotADirectory
                            },
                        )
                    })
                })
                .collect::<Vec<_>>();
            check_native_retry_error_reduction(4, &faults, false, |bucket, result| {
                if first_is_loop {
                    assert!(
                        matches!(
                            &result,
                            Err(StorageError::Io(error))
                                if error.kind() == std::io::Error::from_raw_os_error(libc::ELOOP).kind()
                                    && error.to_string() == std::io::Error::from_raw_os_error(libc::ELOOP).to_string()
                        ),
                        "the first set's actual ELOOP must win over later ENOTDIR: {result:?}"
                    );
                } else {
                    assert!(
                        matches!(&result, Err(StorageError::ObjectExistsAsDirectory(name, object)) if name == bucket && object.is_empty()),
                        "the first set's mapped ENOTDIR must win over later ELOOP: {result:?}"
                    );
                }
            })
            .await;
        }
    }

    #[tokio::test]
    #[serial]
    async fn bucket_delete_rejects_cross_pool_quorum_subsidy_before_mutation() {
        let (_temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
        metadata_sys::init_bucket_metadata_sys(ecstore.clone(), Vec::new()).await;
        let bucket = format!("delete-set-quorum-minus-one-{}", Uuid::new_v4().simple());
        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created in every set before deletion");
        let original_set = Arc::clone(&ecstore.pools[0].disk_set[0]);
        let offline = take_set_disks_offline(&ecstore, &original_set, &[0, 1, 2]).await;

        let err = ecstore
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect_err("a healthy expansion pool must not subsidize a failed original set deletion");
        restore_set_disks(&ecstore, &original_set, offline).await;
        assert!(
            matches!(&err, StorageError::InsufficientWriteQuorum(name, object) if name == &bucket && object.is_empty()),
            "unexpected error: {err}"
        );
        for pool in &ecstore.pools {
            pool.disk_set[0]
                .get_bucket_info(&bucket, &BucketOptions::default())
                .await
                .expect("failed deletion preflight must preserve every bucket volume");
        }
        let (_, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&ecstore.ctx, &bucket)
            .await
            .expect("failed deletion must preserve bucket metadata");
        assert!(persisted);
    }

    #[tokio::test]
    #[serial]
    async fn bucket_delete_rolls_back_sets_after_partial_failure() {
        let (_temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
        let bucket = format!("delete-set-rollback-{}", Uuid::new_v4().simple());
        ecstore
            .make_bucket_on_sets(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created in every set before deletion");
        let original_set = Arc::clone(&ecstore.pools[0].disk_set[0]);
        let offline = take_set_disks_offline(&ecstore, &original_set, &[0, 1]).await;

        let err = ecstore
            .delete_bucket_on_sets(&bucket, &DeleteBucketOptions::default())
            .await
            .expect_err("a failed set must fail the complete bucket deletion");
        restore_set_disks(&ecstore, &original_set, offline).await;
        assert_eq!(err, StorageError::ErasureWriteQuorum);
        for pool in &ecstore.pools {
            pool.disk_set[0]
                .get_bucket_info(&bucket, &BucketOptions::default())
                .await
                .expect("delete rollback should restore the bucket namespace in every set");
        }
    }

    #[tokio::test]
    #[serial]
    async fn bucket_config_update_accepts_pre_expansion_bucket() {
        let (_temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
        metadata_sys::init_bucket_metadata_sys(ecstore.clone(), Vec::new()).await;
        let bucket = format!("config-pre-expansion-{}", Uuid::new_v4().simple());
        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created with authoritative metadata");
        ecstore.pools[1].disk_set[0]
            .delete_bucket(&bucket, &DeleteBucketOptions::default())
            .await
            .expect("the expansion pool bucket volume should be removed for the regression state");

        let policy = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();
        ecstore
            .update_bucket_metadata_config(&bucket, crate::bucket::metadata::BUCKET_POLICY_CONFIG, policy.clone())
            .await
            .expect("config mutation should validate existence per erasure set");
        let (stored, _) = ecstore
            .get_bucket_policy_raw(&bucket)
            .await
            .expect("updated bucket policy should remain readable");
        assert_eq!(stored.as_bytes(), policy);
    }

    #[tokio::test]
    #[serial]
    async fn bucket_metadata_init_recreates_pre_expansion_bucket_in_new_pool() {
        let (_temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
        let bucket = format!("metadata-expansion-{}", Uuid::new_v4().simple());
        ecstore.pools[0].disk_set[0]
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created in the original pool only");
        assert_eq!(
            ecstore.pools[1].disk_set[0]
                .get_bucket_info(&bucket, &BucketOptions::default())
                .await
                .expect_err("new pool should initially have no bucket volume"),
            StorageError::VolumeNotFound
        );

        metadata_sys::init_bucket_metadata_sys(ecstore.clone(), vec![bucket.clone()]).await;

        ecstore.pools[1].disk_set[0]
            .get_bucket_info(&bucket, &BucketOptions::default())
            .await
            .expect("metadata initialization should recreate the bucket volume in the new pool");
    }

    #[tokio::test]
    #[serial]
    async fn bucket_metadata_init_repairs_half_created_expansion_pool() {
        // Check both pool orders: an incomplete set must not hide a later
        // complete set, and a complete set must not weaken request validation.
        for complete_pool in 0..2 {
            let (temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
            let bucket = format!("partial-expansion-{}", Uuid::new_v4().simple());
            for pool_index in 0..2 {
                let present_disks = if pool_index == complete_pool { 4 } else { 2 };
                for disk_index in 0..present_disks {
                    tokio::fs::create_dir(
                        temp_dir
                            .path()
                            .join(format!("pool{pool_index}-disk{disk_index}"))
                            .join(&bucket),
                    )
                    .await
                    .expect("fixture bucket volume should be created");
                }
            }
            assert_eq!(
                ecstore
                    .get_bucket_info_from_sets(&bucket, &BucketOptions::default())
                    .await
                    .expect_err("request validation must reject a half-created expansion set"),
                StorageError::ErasureWriteQuorum
            );

            metadata_sys::init_bucket_metadata_sys(ecstore.clone(), vec![bucket.clone()]).await;

            for pool_index in 0..2 {
                for disk_index in 0..4 {
                    assert!(
                        temp_dir
                            .path()
                            .join(format!("pool{pool_index}-disk{disk_index}"))
                            .join(&bucket)
                            .is_dir(),
                        "metadata initialization must heal every missing expansion volume"
                    );
                }
            }
            ecstore
                .get_bucket_info_from_sets(&bucket, &BucketOptions::default())
                .await
                .expect("strict request validation should succeed after volume repair");
        }
    }

    #[tokio::test]
    #[serial]
    async fn bucket_metadata_init_does_not_combine_partial_set_evidence() {
        let (temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
        let bucket = format!("no-quorum-expansion-{}", Uuid::new_v4().simple());
        for pool_index in 0..2 {
            for disk_index in 0..2 {
                tokio::fs::create_dir(
                    temp_dir
                        .path()
                        .join(format!("pool{pool_index}-disk{disk_index}"))
                        .join(&bucket),
                )
                .await
                .expect("fixture bucket volume should be created");
            }
        }
        assert_eq!(
            ecstore
                .bucket_exists_for_heal(&bucket)
                .await
                .expect_err("repair must require a complete quorum within one set"),
            StorageError::ErasureWriteQuorum
        );

        metadata_sys::init_bucket_metadata_sys(ecstore.clone(), vec![bucket.clone()]).await;

        for pool_index in 0..2 {
            for disk_index in 0..4 {
                assert_eq!(
                    temp_dir
                        .path()
                        .join(format!("pool{pool_index}-disk{disk_index}"))
                        .join(&bucket)
                        .is_dir(),
                    disk_index < 2,
                    "unproven bucket generations must not recreate missing volumes"
                );
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn bucket_metadata_init_does_not_recreate_stale_bucket_name() {
        let (_temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
        let bucket = format!("stale-expansion-{}", Uuid::new_v4().simple());

        metadata_sys::init_bucket_metadata_sys(ecstore.clone(), vec![bucket.clone()]).await;

        for pool in &ecstore.pools {
            let err = pool.disk_set[0]
                .get_bucket_info(&bucket, &BucketOptions::default())
                .await
                .expect_err("a stale startup listing must not recreate a deleted bucket");
            assert_eq!(err, StorageError::VolumeNotFound);
        }
    }

    #[tokio::test]
    #[serial]
    async fn bucket_info_read_quorum_tracks_erasure_layout() {
        for (drive_count, parity) in [(2, 1), (3, 1), (4, 2), (5, 2), (6, 3), (8, 4), (6, 2), (12, 6)] {
            let (_temp_dir, store) = setup_bucket_quorum_test_env(&[drive_count], Some(parity)).await;
            metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
            let bucket = format!("read-quorum-{drive_count}-{parity}");
            let object = "uncached-object";
            let body = b"erasure read quorum must follow the persisted layout".repeat(32_768);
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("healthy namespace should accept bucket creation");
            store
                .put_object(&bucket, object, &mut PutObjReader::from_vec(body.clone()), &ObjectOptions::default())
                .await
                .expect("healthy erasure set should accept the seed object");
            let set = &store.pools[0].disk_set[0];
            let lock = set
                .new_ns_lock(&bucket, object)
                .await
                .expect("seed namespace lock should resolve");
            drop(
                lock.get_write_lock(Duration::from_secs(30))
                    .await
                    .expect("seed physical fanout must finish before taking disks offline"),
            );
            if (drive_count, parity) == (6, 3) {
                let mut kvs = rustfs_config::server_config::KVS::new();
                kvs.insert(crate::config::storageclass::CLASS_STANDARD.to_string(), "EC:2".to_string());
                set.set_test_storage_class_config(
                    crate::config::storageclass::lookup_config_for_pools_without_env(&kvs, &[drive_count])
                        .expect("a later storage-class change must not raise old objects' read quorum"),
                );
            }

            let offline_indexes = (0..parity).collect::<Vec<_>>();
            let offline = take_set_disks_offline(&store, set, &offline_indexes).await;
            let info = store
                .get_bucket_info(&bucket, &BucketOptions::default())
                .await
                .expect("bucket validation must admit the object's exact read quorum");
            assert_eq!(info.name, bucket);

            let mut reader = store
                .get_object_reader(&bucket, object, None, Default::default(), &ObjectOptions::default())
                .await
                .expect("the persisted layout should remain readable at its exact data-shard quorum");
            let mut restored = Vec::new();
            reader
                .stream
                .read_to_end(&mut restored)
                .await
                .expect("quorum read should reconstruct the body");
            assert_eq!(restored, body, "layout {drive_count}/{parity} must retain exact object contents");
            drop(reader);

            if drive_count - parity == drive_count / 2 {
                let error = store
                    .get_bucket_info_from_sets(&bucket, &BucketOptions::default())
                    .await
                    .expect_err("bucket mutations must retain their majority namespace check");
                assert_eq!(error, StorageError::ErasureWriteQuorum);
            }

            let below_quorum = take_set_disks_offline(&store, set, &[parity]).await;
            let read = store
                .get_object_reader(&bucket, object, None, Default::default(), &ObjectOptions::default())
                .await;
            match read {
                Ok(mut reader) => assert!(
                    reader.stream.read_to_end(&mut Vec::new()).await.is_err(),
                    "layout {drive_count}/{parity} must reject fewer than its data-shard quorum"
                ),
                Err(error) => assert!(
                    matches!(error, StorageError::ErasureReadQuorum | StorageError::InsufficientReadQuorum(_, _)),
                    "a missing shard must report read quorum loss, got {error}"
                ),
            }
            restore_set_disks(&store, set, below_quorum).await;
            restore_set_disks(&store, set, offline).await;
        }
    }

    #[tokio::test]
    #[serial]
    async fn lazy_metadata_load_uses_read_quorum_for_non_lock_bucket() {
        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("lazy-read-quorum-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("healthy namespace should accept bucket creation");

        // Replace the instance metadata system with a cold cache while keeping the
        // persisted metadata and physical bucket in place.
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let set = &store.pools[0].disk_set[0];
        let offline = take_set_disks_offline(&store, set, &[0, 1]).await;

        metadata_sys::get_on_demand_migration_config_in(&store, &bucket)
            .await
            .expect("cold metadata load should admit the exact namespace read quorum");
        assert!(
            metadata_sys::get_in(&store.ctx, &bucket).await.is_ok(),
            "the lazy load should publish authoritative metadata"
        );
        assert_eq!(
            store
                .get_bucket_info_from_sets(&bucket, &BucketOptions::default())
                .await
                .expect_err("bucket mutations must retain their majority namespace check"),
            StorageError::ErasureWriteQuorum
        );

        restore_set_disks(&store, set, offline).await;
    }

    /// EC 2+2 with two disks offline still has object read quorum and has lost
    /// write quorum. A node that has not cached the bucket must still serve
    /// HEAD bucket, GET, HEAD object, and List; a write must fail.
    #[tokio::test]
    #[serial]
    async fn cold_bucket_reads_succeed_below_write_quorum() {
        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("cold-read-quorum-{}", Uuid::new_v4().simple());
        let object = "seed-object";
        let body = b"cold bucket reads must survive lost write quorum".to_vec();
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("healthy namespace should accept bucket creation");
        store
            .put_object(&bucket, object, &mut PutObjReader::from_vec(body.clone()), &ObjectOptions::default())
            .await
            .expect("healthy erasure set should accept the seed object");

        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        assert!(
            metadata_sys::get_in(&store.ctx, &bucket).await.is_err(),
            "the replacement metadata system must start without this bucket"
        );
        let set = &store.pools[0].disk_set[0];
        let lock = set
            .new_ns_lock(&bucket, object)
            .await
            .expect("seed namespace lock should resolve");
        drop(
            lock.get_write_lock(Duration::from_secs(30))
                .await
                .expect("seed physical fanout must finish before taking disks offline"),
        );
        let offline = take_set_disks_offline(&store, set, &[0, 1]).await;

        let info = store
            .get_bucket_info(&bucket, &BucketOptions::default())
            .await
            .expect("HEAD bucket must succeed at read quorum before the bucket is cached");
        assert_eq!(info.name, bucket);

        let mut reader = store
            .get_object_reader(&bucket, object, None, Default::default(), &ObjectOptions::default())
            .await
            .expect("GET must succeed for a bucket that was not loaded at startup");
        let mut restored = Vec::new();
        reader
            .stream
            .read_to_end(&mut restored)
            .await
            .expect("quorum read should reconstruct the body");
        assert_eq!(restored, body);
        drop(reader);

        let object_info = store
            .get_object_info(&bucket, object, &ObjectOptions::default())
            .await
            .expect("HEAD object must succeed at read quorum");
        assert_eq!(object_info.name, object);
        assert_eq!(object_info.size, i64::try_from(body.len()).expect("body length fits i64"));

        let listed = store
            .clone()
            .list_objects_v2(&bucket, "", None, None, 100, false, None, false)
            .await
            .expect("List must succeed at read quorum");
        assert!(
            listed.objects.iter().any(|item| item.name == object),
            "list should include the seed object, got {:?}",
            listed.objects.iter().map(|item| item.name.clone()).collect::<Vec<_>>()
        );
        assert!(
            metadata_sys::get_in(&store.ctx, &bucket).await.is_ok(),
            "the cold load should publish authoritative metadata"
        );

        let write_error = store
            .put_object(&bucket, "rejected-object", &mut PutObjReader::from_vec(body), &ObjectOptions::default())
            .await
            .expect_err("writes must still fail without write quorum");
        assert!(
            matches!(
                write_error,
                StorageError::InsufficientWriteQuorum(_, _) | StorageError::ErasureWriteQuorum
            ),
            "writes must fail with a write-quorum error, got {write_error}"
        );

        restore_set_disks(&store, set, offline).await;
    }

    #[tokio::test]
    #[serial]
    async fn lazy_metadata_load_rejects_below_read_quorum() {
        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("lazy-below-quorum-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("healthy namespace should accept bucket creation");

        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let set = &store.pools[0].disk_set[0];
        let offline = take_set_disks_offline(&store, set, &[0, 1, 2]).await;

        let error = metadata_sys::get_on_demand_migration_config_in(&store, &bucket)
            .await
            .expect_err("cold metadata load must reject read quorum minus one");
        assert!(
            matches!(error, StorageError::ErasureReadQuorum | StorageError::InsufficientReadQuorum(_, _)),
            "below read quorum must fail with a read-quorum error, got {error}"
        );
        assert!(
            metadata_sys::get_in(&store.ctx, &bucket).await.is_err(),
            "a below-quorum load must not publish metadata"
        );

        restore_set_disks(&store, set, offline).await;
    }

    #[tokio::test]
    #[serial]
    async fn lazy_metadata_load_keeps_lock_creation_intent_fail_closed() {
        let (temp_dir, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("lazy-lock-intent-{}", Uuid::new_v4().simple());
        let mut intent = BucketMetadata::new(&bucket);
        intent.lock_enabled = true;
        metadata_sys::set_new_bucket_metadata_intent_in(&store.ctx, intent)
            .await
            .expect("Object Lock creation intent should persist metadata and its incarnation sidecar");

        let set = &store.pools[0].disk_set[0];
        let offline = take_set_disks_offline(&store, set, &[0, 1]).await;
        assert_eq!(
            store
                .make_bucket_on_sets(&bucket, &MakeBucketOptions::default())
                .await
                .expect_err("physical creation must not commit below write quorum"),
            StorageError::ErasureWriteQuorum
        );
        assert!(!temp_dir.path().join("pool0-disk0").join(&bucket).exists());
        assert!(!temp_dir.path().join("pool0-disk1").join(&bucket).exists());
        assert!(temp_dir.path().join("pool0-disk2").join(&bucket).is_dir());
        assert!(temp_dir.path().join("pool0-disk3").join(&bucket).is_dir());

        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let error = metadata_sys::get_on_demand_migration_config_in(&store, &bucket)
            .await
            .expect_err("Object Lock intent must not become visible at read quorum");
        assert_eq!(error, StorageError::ErasureWriteQuorum);
        assert!(
            metadata_sys::get_in(&store.ctx, &bucket).await.is_err(),
            "the rejected Object Lock intent must not enter the metadata cache"
        );
        assert_eq!(
            store
                .get_bucket_info(&bucket, &BucketOptions::default())
                .await
                .expect_err("bucket-info read fallback must also reject a pending Object Lock intent"),
            StorageError::ErasureWriteQuorum
        );

        restore_set_disks(&store, set, offline).await;
    }

    #[tokio::test]
    #[serial]
    async fn published_uncommitted_generation_requires_recovery_after_volume_loss() {
        let (temp_dir, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("published-intent-{}", Uuid::new_v4().simple());
        let created = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("fixed creation time");
        let opts = MakeBucketOptions {
            lock_enabled: true,
            versioning_enabled: true,
            created_at: Some(created),
            ..Default::default()
        };
        let mut intent = BucketMetadata::new_with_default_durability(&bucket);
        intent.set_created(Some(created));
        intent.lock_enabled = true;
        intent.object_lock_config_xml =
            crate::bucket::utils::serialize(&*crate::store::ENABLED_OBJECT_LOCK_CONFIG).expect("original Object Lock intent");
        intent.versioning_config_xml =
            crate::bucket::utils::serialize(&*crate::store::ENABLED_VERSIONING_CONFIG).expect("original versioning intent");
        let incarnation = intent.bucket_incarnation_id;
        // These are the same real storage phases used by handle_make_bucket and
        // creation_commit_backfill_runs_under_the_config_write_fence. Stop before
        // commitment to model abrupt process death after physical publication.
        metadata_sys::set_new_bucket_metadata_intent_in(&store.ctx, intent.clone())
            .await
            .expect("real pre-physical intent write and incarnation sidecar");
        store
            .make_bucket_on_sets(&bucket, &opts)
            .await
            .expect("real physical publication at full write quorum");
        store
            .get_bucket_info_from_sets(&bucket, &BucketOptions::default())
            .await
            .expect("published bucket is observable without triggering lazy commit migration");
        let (published_metadata, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&store.ctx, &bucket)
            .await
            .expect("read actual persisted pre-commit state after physical publication");
        assert!(persisted && published_metadata.bucket_creation_commit_record_present);
        assert!(!published_metadata.bucket_creation_committed);
        assert_eq!(published_metadata.bucket_incarnation_id, incarnation);
        for index in 0..4 {
            let path = temp_dir.path().join(format!("pool0-disk{index}")).join(&bucket);
            assert!(path.is_dir(), "physical publication was observed on disk {index}");
            tokio::fs::remove_dir_all(path)
                .await
                .expect("simulate external loss of the previously published empty volume");
        }
        store
            .ensure_bucket_volume_absent_on_all_sets(&bucket)
            .await
            .expect("every configured real disk now proves absence");
        assert!(
            !crate::bucket::retirement::is_retired(store.clone(), &bucket, incarnation)
                .await
                .expect("read real retirement state"),
            "external directory loss must not invent an administrative retirement record"
        );
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let retry = store.make_bucket(&bucket, &opts).await;
        let (after, after_persisted) = metadata_sys::get_config_from_disk_with_presence_in(&store.ctx, &bucket)
            .await
            .expect("read result of real retry after metadata-system restart");
        assert!(after_persisted);
        assert_eq!(after.bucket_incarnation_id, incarnation);
        assert_eq!(after.created, created, "this repro uses the identical creation time");
        assert_eq!(after.object_lock_config_xml, intent.object_lock_config_xml);
        assert_eq!(after.versioning_config_xml, intent.versioning_config_xml);
        eprintln!(
            "previous publication proved on all 4 disks; all-disk absence proved; same intent retry={retry:?}; same incarnation={}; committed={}",
            after.bucket_incarnation_id == incarnation,
            after.bucket_creation_committed
        );
        assert!(
            matches!(retry, Err(StorageError::InvalidArgument(_, _, _))),
            "a previously published generation must require administrator recovery even after every volume disappears; observed {retry:?}"
        );
    }

    #[tokio::test]
    #[serial]
    async fn lazy_metadata_load_admits_committed_lock_bucket_at_read_quorum() {
        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("lazy-committed-lock-{}", Uuid::new_v4().simple());
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    lock_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("healthy namespace should accept Object Lock bucket creation");
        let (metadata, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&store.ctx, &bucket)
            .await
            .expect("read committed Object Lock metadata");
        assert!(persisted && metadata.bucket_creation_committed);

        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let set = &store.pools[0].disk_set[0];
        let offline = take_set_disks_offline(&store, set, &[0, 1]).await;

        metadata_sys::get_on_demand_migration_config_in(&store, &bucket)
            .await
            .expect("committed Object Lock metadata should load at read quorum");
        assert!(
            metadata_sys::get_in(&store.ctx, &bucket).await.is_ok(),
            "committed Object Lock metadata should be published"
        );

        restore_set_disks(&store, set, offline).await;
    }

    #[tokio::test]
    #[serial]
    async fn creation_commit_backfill_runs_under_the_config_write_fence() {
        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("lazy-commit-backfill-{}", Uuid::new_v4().simple());
        let mut intent = BucketMetadata::new(&bucket);
        intent.lock_enabled = true;
        metadata_sys::set_new_bucket_metadata_intent_in(&store.ctx, intent)
            .await
            .expect("persist pending Object Lock intent");
        store
            .make_bucket_on_sets(&bucket, &MakeBucketOptions::default())
            .await
            .expect("physical creation should commit at full write quorum");

        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        metadata_sys::get_object_lock_config_state_in(&store.ctx, &bucket)
            .await
            .expect("the fenced authority path should backfill the creation commit");
        let (metadata, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&store.ctx, &bucket)
            .await
            .expect("read backfilled creation commit");
        assert!(persisted && metadata.bucket_creation_committed);

        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let set = &store.pools[0].disk_set[0];
        let offline = take_set_disks_offline(&store, set, &[0, 1]).await;
        metadata_sys::get_on_demand_migration_config_in(&store, &bucket)
            .await
            .expect("backfilled Object Lock bucket should load at read quorum");
        restore_set_disks(&store, set, offline).await;
    }

    #[tokio::test]
    #[serial]
    async fn enabling_object_lock_on_existing_bucket_establishes_commitment() {
        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("enable-lock-legacy-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create a versioned non-lock bucket");

        // Simulate a bucket persisted by a build before the commit field existed.
        let mut legacy = metadata_sys::get_in(&store.ctx, &bucket)
            .await
            .expect("cached metadata")
            .as_ref()
            .clone();
        legacy.lock_enabled = false;
        legacy.object_lock_config_xml = Vec::new();
        legacy.object_lock_config = None;
        legacy.bucket_creation_committed = false;
        metadata_sys::set_new_bucket_metadata_intent_in(&store.ctx, legacy)
            .await
            .expect("persist legacy-shaped metadata");

        let lock_xml = crate::bucket::utils::serialize(&*crate::store::ENABLED_OBJECT_LOCK_CONFIG)
            .expect("serialize Object Lock configuration");
        metadata_sys::update_in(&store.ctx, &bucket, "object-lock.xml", lock_xml)
            .await
            .expect("enabling Object Lock on an existing bucket must succeed");

        assert!(
            matches!(
                metadata_sys::get_object_lock_config_state_in(&store.ctx, &bucket)
                    .await
                    .expect("read the freshly enabled Object Lock state"),
                metadata_sys::ObjectLockConfigState::Configured { .. }
            ),
            "a healthy cluster must not report ErasureWriteQuorum after enabling Object Lock"
        );
        let (metadata, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&store.ctx, &bucket)
            .await
            .expect("read persisted metadata");
        assert!(persisted && metadata.bucket_creation_committed);
    }

    #[tokio::test]
    #[serial]
    async fn creation_commit_backfill_preserves_concurrent_config_update() {
        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("commit-backfill-pack-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");

        // The cached snapshot on the migrating node still predates another
        // node's acknowledged configuration update.
        let mut stale = metadata_sys::get_in(&store.ctx, &bucket)
            .await
            .expect("cached metadata")
            .as_ref()
            .clone();
        stale.bucket_creation_committed = false;
        metadata_sys::set_new_bucket_metadata_intent_in(&store.ctx, stale.clone())
            .await
            .expect("persist the stale pre-upgrade snapshot");

        // A newer, still-uncommitted copy carrying an acknowledged Object Lock
        // update lands on disk after the migrating node read its snapshot.
        let mut newer = stale.clone();
        newer.lock_enabled = true;
        newer.object_lock_config_xml = crate::bucket::utils::serialize(&*crate::store::ENABLED_OBJECT_LOCK_CONFIG)
            .expect("serialize Object Lock configuration");
        newer
            .save_with_store(store.clone())
            .await
            .expect("persist the newer configuration");

        // A cold node must re-read the newest authoritative metadata under the
        // fence instead of rewriting its stale snapshot.
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        metadata_sys::get_object_lock_config_state_in(&store.ctx, &bucket)
            .await
            .expect("fenced commit migration");

        let (metadata, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&store.ctx, &bucket)
            .await
            .expect("read persisted metadata");
        assert!(persisted && metadata.bucket_creation_committed);
        assert!(
            metadata.lock_enabled && !metadata.object_lock_config_xml.is_empty(),
            "the acknowledged Object Lock update must survive the backfill"
        );
    }

    #[tokio::test]
    #[serial]
    async fn creation_commit_backfill_keeps_recreated_generation() {
        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("commit-backfill-recreate-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let old_incarnation = store.bucket_incarnation_id_from_disk(&bucket).await.expect("old incarnation");

        // A node that still holds the pre-recreation snapshot must never let it
        // outlive the replacement generation.
        let mut stale = metadata_sys::get_in(&store.ctx, &bucket)
            .await
            .expect("cached metadata")
            .as_ref()
            .clone();
        stale.lock_enabled = true;
        stale.object_lock_config_xml = crate::bucket::utils::serialize(&*crate::store::ENABLED_OBJECT_LOCK_CONFIG)
            .expect("serialize Object Lock configuration");
        stale.bucket_creation_committed = false;
        stale.save_with_store(store.clone()).await.expect("persist stale metadata");

        store
            .delete_bucket(&bucket, &crate::storage_api_contracts::bucket::DeleteBucketOptions::default())
            .await
            .expect("delete bucket");
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    lock_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("recreate bucket with Object Lock");
        let new_incarnation = store.bucket_incarnation_id_from_disk(&bucket).await.expect("new incarnation");
        assert_ne!(old_incarnation, new_incarnation);

        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        metadata_sys::get_object_lock_config_state_in(&store.ctx, &bucket)
            .await
            .expect("fenced backfill on the replacement generation");

        let (metadata, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&store.ctx, &bucket)
            .await
            .expect("read persisted metadata");
        assert!(persisted);
        assert_eq!(
            metadata.bucket_incarnation_id, new_incarnation,
            "the replacement generation must stay authoritative"
        );
        assert!(metadata.bucket_creation_committed);
    }

    #[tokio::test]
    #[serial]
    async fn bucket_info_read_quorum_is_scoped_to_each_erasure_set() {
        let (_temp_dir, store) = setup_multi_pool_bucket_test_env().await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "read-quorum-multi-pool";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("healthy pools should accept bucket creation");

        let first_set = &store.pools[0].disk_set[0];
        let second_set = &store.pools[1].disk_set[0];
        let first_offline = take_set_disks_offline(&store, first_set, &[0, 1]).await;
        let second_offline = take_set_disks_offline(&store, second_set, &[0, 1]).await;
        store
            .get_bucket_info(bucket, &BucketOptions::default())
            .await
            .expect("each set independently satisfies its namespace read quorum");

        restore_set_disks(&store, first_set, first_offline).await;
        restore_set_disks(&store, second_set, second_offline).await;

        for set in [first_set, second_set] {
            let offline = take_set_disks_offline(&store, set, &[0, 1, 2]).await;
            assert_eq!(
                store
                    .get_bucket_info(bucket, &BucketOptions::default())
                    .await
                    .expect_err("another pool must not subsidize a set below its read quorum"),
                StorageError::ErasureReadQuorum
            );
            restore_set_disks(&store, set, offline).await;
        }
    }

    #[tokio::test]
    #[serial]
    async fn bucket_info_read_quorum_requires_authoritative_metadata() {
        for state in ["missing", "corrupt", "foreign", "incarnation"] {
            let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], None).await;
            metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
            let bucket = format!("read-quorum-{state}-metadata");
            let mut metadata = if state == "missing" {
                store
                    .make_bucket_on_sets(&bucket, &MakeBucketOptions::default())
                    .await
                    .expect("simulate directories left before bucket metadata is published");
                BucketMetadata::new(&bucket)
            } else {
                store
                    .make_bucket(&bucket, &MakeBucketOptions::default())
                    .await
                    .expect("healthy bucket should publish metadata");
                metadata_sys::get_in(&store.ctx, &bucket)
                    .await
                    .expect("seed metadata should be cached")
                    .as_ref()
                    .clone()
            };
            let path = metadata.save_file_path();
            match state {
                "corrupt" => crate::config::com::save_config(store.clone(), &path, b"corrupt".to_vec())
                    .await
                    .expect("persist corrupt metadata while the cached copy remains valid"),
                "foreign" => {
                    metadata.name = "different-bucket".to_string();
                    let mut encoded = vec![1, 0, 1, 0];
                    encoded.extend(metadata.marshal_msg().expect("foreign metadata should encode"));
                    crate::config::com::save_config(store.clone(), &path, encoded)
                        .await
                        .expect("persist metadata for a different bucket at the requested path");
                }
                "incarnation" => crate::bucket::metadata::save_bucket_incarnation(store.clone(), &bucket, Uuid::new_v4())
                    .await
                    .expect("persist a different bucket generation"),
                _ => {}
            }

            let set = &store.pools[0].disk_set[0];
            let offline = take_set_disks_offline(&store, set, &[0, 1]).await;
            let error = store
                .get_bucket_info(&bucket, &BucketOptions::default())
                .await
                .expect_err("read admission must not trust residual directories or cached metadata");
            match state {
                "missing" => assert_eq!(error, StorageError::ErasureReadQuorum),
                "foreign" => assert_eq!(error, StorageError::FileCorrupt),
                "incarnation" => assert!(error.to_string().contains("sidecar does not match bucket metadata")),
                "corrupt" => assert!(error.to_string().contains("format invalid"), "unexpected corruption error: {error}"),
                _ => unreachable!(),
            }
            restore_set_disks(&store, set, offline).await;
        }
    }

    #[tokio::test]
    #[serial]
    async fn bucket_info_read_quorum_accepts_persisted_legacy_metadata() {
        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], None).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "interop";
        store
            .make_bucket_on_sets(bucket, &MakeBucketOptions::default())
            .await
            .expect("legacy bucket directories should exist");
        let hex = include_str!("../../tests/fixtures/minio/bucket_metadata.blob.hex")
            .split_whitespace()
            .collect::<String>();
        let body = (0..hex.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).expect("pinned MinIO metadata fixture"))
            .collect();
        crate::config::com::save_config(store.clone(), &BucketMetadata::new(bucket).save_file_path(), body)
            .await
            .expect("legacy metadata should be persisted without an incarnation sidecar");

        let set = &store.pools[0].disk_set[0];
        let offline = take_set_disks_offline(&store, set, &[0, 1]).await;
        let info = store
            .get_bucket_info(bucket, &BucketOptions::default())
            .await
            .expect("persisted MinIO metadata should authorize reads at the namespace read quorum");
        assert_eq!(info.name, bucket);
        assert!(info.versioning);
        assert!(info.object_locking);
        restore_set_disks(&store, set, offline).await;
    }

    #[tokio::test]
    #[serial]
    async fn bucket_namespace_reads_report_missing_when_every_set_is_absent() {
        let (_temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
        let bucket = format!("absent-{}", Uuid::new_v4().simple());

        let buckets = ecstore
            .list_bucket(&BucketOptions::default())
            .await
            .expect("an empty healthy namespace should remain listable");
        assert!(buckets.iter().all(|entry| entry.name != bucket));

        let err = ecstore
            .get_bucket_info(&bucket, &BucketOptions::default())
            .await
            .expect_err("a bucket absent from every set must remain missing");
        assert_eq!(err, StorageError::VolumeNotFound);
    }

    #[tokio::test]
    #[serial]
    async fn bucket_namespace_reads_fail_closed_when_any_set_loses_quorum() {
        let (_temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
        metadata_sys::init_bucket_metadata_sys(ecstore.clone(), Vec::new()).await;
        let bucket = format!("degraded-expansion-{}", Uuid::new_v4().simple());
        ecstore.pools[0].disk_set[0]
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created in the original pool only");
        ecstore.pools[1].disk_set[0].disks.write().await[0] = None;
        ecstore.pools[1].disk_set[0].disks.write().await[1] = None;
        ecstore.pools[1].disk_set[0].disks.write().await[2] = None;

        let list_err = ecstore
            .list_bucket(&BucketOptions::default())
            .await
            .expect_err("listing must not hide an unavailable expansion pool");
        assert_eq!(list_err, StorageError::ErasureWriteQuorum);

        let info_err = ecstore
            .get_bucket_info(&bucket, &BucketOptions::default())
            .await
            .expect_err("bucket validation must fail when an expansion pool is unavailable");
        assert_eq!(info_err, StorageError::ErasureReadQuorum);
    }

    #[tokio::test]
    #[serial]
    async fn metadata_startup_listing_uses_each_sets_read_quorum() {
        for drives_per_pool in [vec![2], vec![3], vec![4], vec![6], vec![8], vec![4, 4]] {
            let (_temp_dir, store) = setup_bucket_quorum_test_env(&drives_per_pool, None).await;
            let bucket = "metadata-startup-read-quorum";
            for pool in &store.pools {
                pool.disk_set[0]
                    .make_bucket(bucket, &MakeBucketOptions::default())
                    .await
                    .expect("healthy set should create the startup candidate");
            }
            let mut offline = Vec::new();
            for (pool_index, &width) in drives_per_pool.iter().enumerate() {
                let set = &store.pools[pool_index].disk_set[0];
                let indexes = (width.div_ceil(2)..width).collect::<Vec<_>>();
                offline.push(take_set_disks_offline(&store, set, &indexes).await);
            }
            let listing = store
                .list_buckets_for_metadata_startup()
                .await
                .expect("startup must discover buckets at every set's read quorum");
            assert_eq!(listing.len(), 1);
            assert_eq!(listing[0].name, bucket);
            if drives_per_pool.iter().any(|width| width % 2 == 0) {
                let error = store
                    .list_bucket_for_scanner(&BucketOptions::default())
                    .await
                    .expect_err("startup discovery must not weaken scanner quorum");
                assert_eq!(error, StorageError::ErasureWriteQuorum);
                let error = store
                    .list_bucket(&BucketOptions {
                        no_metadata: true,
                        ..Default::default()
                    })
                    .await
                    .expect_err("ordinary listing must retain its existing quorum");
                assert_eq!(error, StorageError::ErasureWriteQuorum);
            }
            // A healthy earlier pool must not hide read-quorum loss in a later pool.
            let last_pool = store.pools.len() - 1;
            let set = &store.pools[last_pool].disk_set[0];
            let extra = take_set_disks_offline(&store, set, &[0]).await;
            let error = store
                .list_buckets_for_metadata_startup()
                .await
                .expect_err("every set must retain read quorum for startup discovery");
            assert_eq!(error, StorageError::ErasureReadQuorum);
            restore_set_disks(&store, set, extra).await;
            for (pool_index, disks) in offline.into_iter().enumerate() {
                restore_set_disks(&store, &store.pools[pool_index].disk_set[0], disks).await;
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn metadata_startup_listing_does_not_accept_single_disk_bucket_remnants() {
        let (temp_dir, store) = setup_bucket_quorum_test_env(&[4], None).await;
        let bucket = "incomplete-startup-bucket";
        tokio::fs::create_dir(temp_dir.path().join("pool0-disk0").join(bucket))
            .await
            .expect("create one uncommitted directory remnant");
        let set = &store.pools[0].disk_set[0];
        let offline = take_set_disks_offline(&store, set, &[2, 3]).await;
        let listing = store
            .list_buckets_for_metadata_startup()
            .await
            .expect("two responsive disks satisfy discovery quorum");
        assert!(listing.iter().all(|info| info.name != bucket));
        restore_set_disks(&store, set, offline).await;
    }

    #[tokio::test]
    #[serial]
    async fn scanner_bucket_listing_unions_every_erasure_set() {
        let (_temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
        let bucket = format!("second-pool-only-{}", Uuid::new_v4().simple());
        ecstore.pools[1].disk_set[0]
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created in the second pool only");

        let listing = ecstore
            .list_bucket_for_scanner(&crate::storage_api_contracts::bucket::BucketOptions {
                no_metadata: true,
                ..Default::default()
            })
            .await
            .expect("scanner should enumerate every pool and set");

        assert!(listing.topology_complete);
        assert!(listing.buckets.iter().any(|entry| entry.name == bucket));
        assert_eq!(listing.set_buckets.len(), 2);
        assert!(
            listing
                .set_buckets
                .iter()
                .find(|scope| scope.pool_index == 0 && scope.set_index == 0)
                .is_some_and(|scope| scope.buckets.is_empty())
        );
        assert!(
            listing
                .set_buckets
                .iter()
                .find(|scope| scope.pool_index == 1 && scope.set_index == 0)
                .is_some_and(|scope| scope.buckets.iter().any(|entry| entry.name == bucket))
        );
    }

    #[tokio::test]
    async fn scanner_bucket_listing_marks_degraded_set_incomplete() {
        let (_temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
        let bucket = format!("degraded-set-{}", Uuid::new_v4().simple());
        let set = &ecstore.pools[0].disk_set[0];
        set.make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created before a disk is removed");
        set.disks.write().await[0] = None;

        let listing = ecstore
            .list_bucket_for_scanner(&crate::storage_api_contracts::bucket::BucketOptions {
                no_metadata: true,
                ..Default::default()
            })
            .await
            .expect("a degraded set with quorum should still return candidate buckets");

        assert!(listing.buckets.iter().any(|entry| entry.name == bucket));
        assert!(!listing.topology_complete);
        assert!(
            listing.divergent_buckets.is_empty(),
            "offline drives must not emit divergent bucket heal candidates"
        );
    }

    #[tokio::test]
    async fn scanner_bucket_listing_marks_divergent_disk_views_incomplete() {
        let (temp_dir, ecstore) = setup_multi_pool_bucket_test_env().await;
        let bucket = format!("divergent-set-{}", Uuid::new_v4().simple());
        ecstore.pools[0].disk_set[0]
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created before disk views diverge");
        for disk_index in 0..2 {
            tokio::fs::remove_dir_all(temp_dir.path().join(format!("pool0-disk{disk_index}")).join(&bucket))
                .await
                .expect("test bucket directory should be removed from a minority disk view");
        }

        let listing = ecstore
            .list_bucket_for_scanner(&crate::storage_api_contracts::bucket::BucketOptions {
                no_metadata: true,
                ..Default::default()
            })
            .await
            .expect("responsive disks should still produce a scanner candidate listing");

        assert!(listing.buckets.iter().all(|entry| entry.name != bucket));
        assert!(!listing.topology_complete);
        assert_eq!(listing.divergent_buckets, vec![bucket]);
    }

    #[tokio::test]
    #[serial]
    async fn scanner_divergent_minority_bucket_remnant_heals_empty_and_restores_topology_complete() {
        let (temp_dir, ecstore) = setup_bucket_quorum_test_env(&[4], None).await;
        let bucket = format!("minority-delete-remnant-{}", Uuid::new_v4().simple());
        // Simulate a degraded DeleteBucket that succeeded at write quorum (3/4) while leaving
        // an empty bucket directory remnant on one straggler drive.
        tokio::fs::create_dir_all(temp_dir.path().join("pool0-disk0").join(&bucket))
            .await
            .expect("create empty minority bucket remnant");

        let before = ecstore
            .list_bucket_for_scanner(&crate::storage_api_contracts::bucket::BucketOptions {
                no_metadata: true,
                ..Default::default()
            })
            .await
            .expect("all responsive drives should list");
        assert!(!before.topology_complete);
        assert!(before.buckets.iter().all(|entry| entry.name != bucket));
        assert_eq!(before.divergent_buckets, vec![bucket.clone()]);

        let changed = ecstore
            .heal_divergent_bucket_for_scanner(&bucket)
            .await
            .expect("bucket heal should remove empty minority remnant safely");
        assert!(
            changed,
            "removing empty minority remnant must report volume presence change so scanner relists"
        );

        let after = ecstore
            .list_bucket_for_scanner(&crate::storage_api_contracts::bucket::BucketOptions {
                no_metadata: true,
                ..Default::default()
            })
            .await
            .expect("post-heal scanner listing should succeed");
        assert!(
            after.topology_complete,
            "removing empty minority remnant must restore scanner topology_complete"
        );
        assert!(after.divergent_buckets.is_empty());
        assert!(!temp_dir.path().join("pool0-disk0").join(&bucket).exists());

        // Presence-diff helper must detect local or remote Present<->Missing transitions
        // while ignoring unchanged slots or transient offline (`Unavailable`) flaps.
        use super::{BucketVolumePresence, bucket_volume_presence_changed};
        assert!(bucket_volume_presence_changed(
            &[BucketVolumePresence::Missing, BucketVolumePresence::Present],
            &[BucketVolumePresence::Missing, BucketVolumePresence::Missing],
        ));
        assert!(bucket_volume_presence_changed(
            &[BucketVolumePresence::Present, BucketVolumePresence::Missing],
            &[BucketVolumePresence::Present, BucketVolumePresence::Present],
        ));
        assert!(!bucket_volume_presence_changed(
            &[BucketVolumePresence::Present, BucketVolumePresence::Missing],
            &[BucketVolumePresence::Present, BucketVolumePresence::Missing],
        ));
        assert!(!bucket_volume_presence_changed(
            &[BucketVolumePresence::Present, BucketVolumePresence::Missing],
            &[BucketVolumePresence::Unavailable, BucketVolumePresence::Unavailable],
        ));
    }

    #[tokio::test]
    #[serial]
    async fn scanner_divergent_minority_bucket_heal_preserves_non_empty_directory() {
        let (temp_dir, ecstore) = setup_bucket_quorum_test_env(&[4], None).await;
        let bucket = format!("minority-nonempty-remnant-{}", Uuid::new_v4().simple());
        let remnant_dir = temp_dir.path().join("pool0-disk0").join(&bucket);
        let payload = remnant_dir.join("preserved-object-shard");
        tokio::fs::create_dir_all(&remnant_dir)
            .await
            .expect("create non-empty minority bucket remnant");
        tokio::fs::write(&payload, b"keep-me")
            .await
            .expect("write file inside minority remnant");

        let before = ecstore
            .list_bucket_for_scanner(&crate::storage_api_contracts::bucket::BucketOptions {
                no_metadata: true,
                ..Default::default()
            })
            .await
            .expect("all responsive drives should list");
        assert!(!before.topology_complete);
        assert_eq!(before.divergent_buckets, vec![bucket.clone()]);

        let changed = ecstore
            .heal_divergent_bucket_for_scanner(&bucket)
            .await
            .expect("non-force bucket heal should preserve non-empty remnant without panicking");
        assert!(
            !changed,
            "preserving a non-empty minority bucket remnant must report unchanged so scanner skips relist churn"
        );

        assert!(
            payload.exists(),
            "non-force bucket heal must never delete a non-empty minority bucket directory"
        );
        let after = ecstore
            .list_bucket_for_scanner(&crate::storage_api_contracts::bucket::BucketOptions {
                no_metadata: true,
                ..Default::default()
            })
            .await
            .expect("post-heal listing should remain fail-closed");
        assert!(!after.topology_complete);
        assert_eq!(after.divergent_buckets, vec![bucket]);
    }

    // These tests share one isolated instance and mutate its bucket metadata;
    // serialize them so their assertions cannot observe each other's operations.
    #[tokio::test]
    #[serial]
    async fn bucket_delete_mark_delete_removes_empty_bucket_and_keeps_deleted_marker() {
        let (disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-mark-delete-{}", Uuid::new_v4().simple());

        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        for disk_path in &disk_paths {
            tokio::fs::create_dir_all(disk_path.join(&bucket).join("empty-directory/nested/leaf"))
                .await
                .expect("empty directory remnant should be created");
        }
        assert!(metadata_sys::get_in(&ecstore.ctx, &bucket).await.is_ok());

        let generation_before_delete = ecstore.scanner_namespace_mutation_generation();
        ecstore
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    srdelete_op: SRBucketDeleteOp::MarkDelete,
                    ..Default::default()
                },
            )
            .await
            .expect("MarkDelete should remove an empty bucket");
        assert_eq!(
            ecstore.scanner_namespace_mutation_generation(),
            generation_before_delete.saturating_add(2),
            "successful bucket deletion should fence scanner namespace activity before and after deletion"
        );

        assert!(
            !any_disk_path_exists(&disk_paths, &bucket).await,
            "MarkDelete should remove the bucket volume"
        );
        assert!(
            any_disk_path_exists(&disk_paths, bucket_deleted_marker_volume(&bucket)).await,
            "MarkDelete should persist the deleted-bucket marker"
        );
        assert!(
            metadata_sys::get_in(&ecstore.ctx, &bucket).await.is_err(),
            "deleted bucket metadata must be removed from the local cache"
        );
        let buckets = ecstore
            .list_bucket(&BucketOptions::default())
            .await
            .expect("bucket listing should succeed after MarkDelete");
        assert!(!buckets.iter().any(|info| info.name == bucket));
        ecstore
            .delete_all(RUSTFS_META_BUCKET, &bucket_deleted_marker_prefix(&bucket))
            .await
            .expect("deleted-bucket marker should be removed to simulate a partial failure");
        assert!(!any_disk_path_exists(&disk_paths, bucket_deleted_marker_volume(&bucket)).await);
        ecstore
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    srdelete_op: SRBucketDeleteOp::MarkDelete,
                    ..Default::default()
                },
            )
            .await
            .expect("retried MarkDelete should recreate a missing tombstone");
        assert!(any_disk_path_exists(&disk_paths, bucket_deleted_marker_volume(&bucket)).await);
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial]
    async fn bucket_delete_waits_for_table_publication_readers() {
        let (_disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-delete-publication-{}", Uuid::new_v4().simple());
        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");

        let publication_lock = ecstore
            .new_ns_lock(&bucket, rustfs_common::table_catalog::TABLE_BUCKET_PUBLICATION_LOCK_PATH)
            .await
            .expect("publication lock should be created");
        let publication_reader = publication_lock
            .get_read_lock(get_lock_acquire_timeout())
            .await
            .expect("publication reader should be acquired");

        let delete_store = Arc::clone(&ecstore);
        let mut delete = tokio::spawn(async move { delete_store.delete_bucket(&bucket, &DeleteBucketOptions::default()).await });
        assert!(
            tokio::time::timeout(Duration::from_millis(250), &mut delete).await.is_err(),
            "bucket deletion must remain behind the table publication reader"
        );

        drop(publication_reader);
        tokio::time::timeout(Duration::from_secs(10), &mut delete)
            .await
            .expect("bucket deletion should proceed after publication reader release")
            .expect("bucket deletion task should join")
            .expect("empty bucket deletion should succeed");
    }

    #[tokio::test]
    #[serial]
    async fn bucket_delete_mark_delete_rejects_non_empty_bucket_without_force() {
        let (disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-mark-delete-non-empty-{}", Uuid::new_v4().simple());

        create_bucket_with_object(&ecstore, &bucket, "object.txt").await;

        let err = ecstore
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    srdelete_op: SRBucketDeleteOp::MarkDelete,
                    ..Default::default()
                },
            )
            .await
            .expect_err("MarkDelete should reject a non-empty bucket without force");

        assert!(matches!(err, StorageError::BucketNotEmpty(name) if name == bucket));
        assert!(any_disk_has_object_metadata(&disk_paths, &bucket).await);
        assert!(!any_disk_path_exists(&disk_paths, bucket_deleted_marker_volume(&bucket)).await);
    }

    #[tokio::test]
    #[serial]
    async fn force_bucket_delete_preserves_object_lock_versions() {
        let (_temp_dir, store) = setup_bucket_quorum_test_env(&[4], Some(2)).await;
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("force-delete-worm-{}", Uuid::new_v4().simple());
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    lock_enabled: true,
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create Object Lock bucket");
        let until = (OffsetDateTime::now_utc() + time::Duration::days(365))
            .format(&time::format_description::well_known::Rfc3339)
            .expect("format future retention date");
        let written = store
            .put_object(
                &bucket,
                "retained",
                &mut PutObjReader::from_vec(b"retained bytes".to_vec()),
                &ObjectOptions {
                    versioned: true,
                    user_defined: HashMap::from([
                        ("x-amz-object-lock-mode".to_owned(), "COMPLIANCE".to_owned()),
                        ("x-amz-object-lock-retain-until-date".to_owned(), until),
                    ]),
                    ..Default::default()
                },
            )
            .await
            .expect("write retained object");
        for operation in [SRBucketDeleteOp::NoOp, SRBucketDeleteOp::MarkDelete, SRBucketDeleteOp::Purge] {
            let err = store
                .delete_bucket(
                    &bucket,
                    &DeleteBucketOptions {
                        force: true,
                        srdelete_op: operation,
                        ..Default::default()
                    },
                )
                .await
                .expect_err("force deletion must not bypass Object Lock");
            assert!(matches!(err, StorageError::PrefixAccessDenied(_, _)), "unexpected denial: {err}");
            let info = store
                .get_object_info(
                    &bucket,
                    "retained",
                    &ObjectOptions {
                        version_id: written.version_id.map(|version| version.to_string()),
                        ..Default::default()
                    },
                )
                .await
                .expect("retained version must survive the rejected bucket deletion");
            assert_eq!(info.etag, written.etag);
            assert_eq!(info.size, written.size);
            assert_eq!(info.version_id, written.version_id);
        }
        metadata_sys::inject_object_lock_disk_read_error_in(&store.ctx, &bucket)
            .await
            .expect("inject authoritative metadata read failure");
        let error = store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect_err("an unreadable Object Lock configuration must fail closed");
        assert!(error.to_string().contains("injected Object Lock metadata disk read failure"));
        let info = store
            .get_object_info(&bucket, "retained", &ObjectOptions::default())
            .await
            .expect("metadata read failure must leave the retained object intact");
        assert_eq!(info.version_id, written.version_id);

        let unlocked = format!("force-delete-unlocked-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&unlocked, &MakeBucketOptions::default())
            .await
            .expect("create unlocked control bucket");
        store
            .put_object(
                &unlocked,
                "ordinary",
                &mut PutObjReader::from_vec(b"ordinary bytes".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("write ordinary control object");
        store
            .delete_bucket(
                &unlocked,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("force deletion must still work for an unlocked bucket");
    }

    #[tokio::test]
    #[serial]
    async fn bucket_delete_mark_delete_rejects_hidden_object_paths_without_force() {
        let (disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-mark-delete-hidden-{}", Uuid::new_v4().simple());

        create_bucket_with_object(&ecstore, &bucket, ".well-known/acme-challenge").await;
        let mut reader = PutObjReader::from_vec(b"delete bucket semantics".to_vec());
        ecstore
            .put_object(&bucket, ".rustfs.sys/object", &mut reader, &ObjectOptions::default())
            .await
            .expect("second hidden object should be written");

        let err = ecstore
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    srdelete_op: SRBucketDeleteOp::MarkDelete,
                    ..Default::default()
                },
            )
            .await
            .expect_err("MarkDelete should reject a hidden object path without force");

        assert!(matches!(err, StorageError::BucketNotEmpty(name) if name == bucket));
        assert!(any_disk_has_object_metadata(&disk_paths, &bucket).await);
    }

    #[tokio::test]
    #[serial]
    async fn bucket_delete_purge_removes_bucket_data_and_internal_metadata() {
        let (disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-purge-{}", Uuid::new_v4().simple());
        let object = "object.txt";
        let metadata_prefix = format!("{RUSTFS_META_BUCKET}/{BUCKET_META_PREFIX}/{bucket}");

        create_bucket_with_object(&ecstore, &bucket, object).await;
        write_bucket_metadata_marker(&disk_paths, &metadata_prefix).await;
        ecstore
            .mark_bucket_deleted(&bucket)
            .await
            .expect("deleted-bucket marker should be created");
        assert!(any_disk_path_exists(&disk_paths, &metadata_prefix).await);
        assert!(any_disk_path_exists(&disk_paths, bucket_deleted_marker_volume(&bucket)).await);

        let generation_before_delete = ecstore.scanner_namespace_mutation_generation();
        ecstore
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    srdelete_op: SRBucketDeleteOp::Purge,
                    ..Default::default()
                },
            )
            .await
            .expect("Purge should force-delete bucket data");
        assert_eq!(
            ecstore.scanner_namespace_mutation_generation(),
            generation_before_delete.saturating_add(2),
            "successful bucket purge should fence scanner namespace activity before and after deletion"
        );

        assert!(!any_disk_path_exists(&disk_paths, &bucket).await, "Purge should remove the bucket volume");
        assert!(
            !any_disk_path_exists(&disk_paths, &metadata_prefix).await,
            "Purge should remove bucket metadata prefix"
        );
        assert!(
            !any_disk_path_exists(&disk_paths, bucket_deleted_marker_volume(&bucket)).await,
            "Purge should remove the deleted-bucket marker"
        );
        assert!(
            metadata_sys::get_in(&ecstore.ctx, &bucket).await.is_err(),
            "purged bucket metadata must be removed from the local cache"
        );
        write_bucket_metadata_marker(&disk_paths, &metadata_prefix).await;
        ecstore
            .mark_bucket_deleted(&bucket)
            .await
            .expect("stale deleted-bucket marker should be recreated");
        ecstore
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    srdelete_op: SRBucketDeleteOp::Purge,
                    ..Default::default()
                },
            )
            .await
            .expect("retried Purge should remove stale metadata without a bucket volume");
        assert!(!any_disk_path_exists(&disk_paths, &metadata_prefix).await);
        assert!(!any_disk_path_exists(&disk_paths, bucket_deleted_marker_volume(&bucket)).await);
    }

    /// Site replication replays make-with-versioning carrying the source's
    /// `lockEnabled` against a destination bucket that already exists. Gating the
    /// lock enable on `confirmed_missing` returned success while leaving the
    /// replica unlocked, so replicated versions could be deleted without the
    /// retention the source enforces.
    #[tokio::test(flavor = "multi_thread")]
    #[serial]
    async fn force_create_enables_object_lock_on_an_existing_bucket() {
        let (_disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-force-lock-{}", Uuid::new_v4().simple());

        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("plain bucket should be created");
        assert!(
            !metadata_sys::get_in(&ecstore.ctx, &bucket)
                .await
                .expect("metadata should load")
                .lock_enabled,
            "test setup: the bucket must start unlocked"
        );

        ecstore
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    force_create: true,
                    lock_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("force create with lock_enabled should succeed on an existing bucket");

        let meta = metadata_sys::get_in(&ecstore.ctx, &bucket)
            .await
            .expect("metadata should load after the lock enable");
        assert!(meta.lock_enabled, "Object Lock must be enabled on the existing bucket");
        assert!(
            !meta.object_lock_config_xml.is_empty(),
            "the Object Lock configuration must be persisted, not just the flag"
        );
        assert!(
            !meta.versioning_config_xml.is_empty(),
            "Object Lock requires versioning, so that must be persisted too"
        );
    }

    /// rustfs/rustfs#8003: a force-create (site replication replay, admin
    /// import) against a bucket whose legacy migration stopped after the
    /// sidecar write must persist `.metadata.bin` under the stored incarnation
    /// rather than fail closed or replace the published identity.
    #[tokio::test(flavor = "multi_thread")]
    #[serial]
    async fn issue_8003_force_create_adopts_existing_incarnation_sidecar() {
        let (disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-8003-sidecar-{}", Uuid::new_v4().simple());

        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let stored = metadata_sys::get_in(&ecstore.ctx, &bucket)
            .await
            .expect("metadata should load")
            .bucket_incarnation_id;
        assert!(!stored.is_nil());

        let metadata_path = format!("{BUCKET_META_PREFIX}/{bucket}/{}", crate::bucket::metadata::BUCKET_METADATA_FILE);
        crate::config::com::delete_config(ecstore.clone(), &metadata_path)
            .await
            .expect("simulate the interrupted migration by removing only .metadata.bin");
        assert!(!any_disk_path_exists(&disk_paths, format!("{RUSTFS_META_BUCKET}/{metadata_path}")).await);
        metadata_sys::remove_bucket_metadata_in(&ecstore.ctx, &bucket)
            .await
            .expect("drop the cached copy so the next read hits disk");

        ecstore
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    force_create: true,
                    ..Default::default()
                },
            )
            .await
            .expect("force create must repair the sidecar-only bucket");

        let (repaired, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&ecstore.ctx, &bucket)
            .await
            .expect("repaired metadata should load");
        assert!(persisted, "force create must persist .metadata.bin again");
        assert!(repaired.bucket_incarnation_sidecar);
        assert_eq!(
            repaired.bucket_incarnation_id, stored,
            "the repair must keep the incarnation the sidecar already published"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial]
    async fn make_bucket_inherits_default_durability() {
        temp_env::async_with_vars([(crate::bucket::durability::ENV_NEW_BUCKET_DURABILITY_MODE, None::<&str>)], async {
            let (_disk_paths, ecstore) = setup_bucket_delete_test_env().await;
            let bucket = format!("bucket-default-durability-{}", Uuid::new_v4().simple());

            ecstore
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("new bucket should be created");

            let metadata = metadata_sys::get_in(&ecstore.ctx, &bucket)
                .await
                .expect("metadata should load for the new bucket");
            assert!(metadata.durability_config().is_none());
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial]
    async fn force_create_existing_bucket_keeps_durability_override() {
        let (_disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-force-durability-{}", Uuid::new_v4().simple());

        temp_env::async_with_vars([(crate::bucket::durability::ENV_NEW_BUCKET_DURABILITY_MODE, Some("inherit"))], async {
            ecstore
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("plain bucket should be created without a durability override");
        })
        .await;
        assert!(
            metadata_sys::get_in(&ecstore.ctx, &bucket)
                .await
                .expect("metadata should load after initial create")
                .durability_config()
                .is_none(),
            "test setup: the existing bucket must start without an override"
        );

        temp_env::async_with_vars([(crate::bucket::durability::ENV_NEW_BUCKET_DURABILITY_MODE, None::<&str>)], async {
            ecstore
                .make_bucket(
                    &bucket,
                    &MakeBucketOptions {
                        force_create: true,
                        lock_enabled: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("force create should update existing bucket metadata");
        })
        .await;

        let metadata = metadata_sys::get_in(&ecstore.ctx, &bucket)
            .await
            .expect("metadata should load after force create");
        assert!(metadata.lock_enabled, "force create sanity check: Object Lock should be enabled");
        assert!(
            metadata.durability_config().is_none(),
            "force create must not apply the new-bucket default to existing bucket metadata"
        );
    }

    /// `DeleteBucket`'s emptiness check is a raw disk scan (`has_xlmeta_files`),
    /// not an S3-level listing, so "the client drained the bucket" and "the
    /// bucket is deletable" are two different contracts. Nothing pinned the
    /// second one, which is how the s3-tests lane ended up failing 219 cases on
    /// `nuke_prefixed_buckets` while every test body passed.
    #[tokio::test(flavor = "multi_thread")]
    #[serial]
    async fn bucket_delete_succeeds_after_the_last_object_version_is_deleted() {
        let (disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-delete-after-drain-{}", Uuid::new_v4().simple());
        let object = "object.txt";

        create_bucket_with_object(&ecstore, &bucket, object).await;

        ecstore
            .delete_object(&bucket, object, ObjectOptions::default())
            .await
            .expect("client delete of the only object should succeed");

        assert!(
            !any_disk_has_object_metadata(&disk_paths, &bucket).await,
            "deleting the last version must not leave xl.meta on disk: DeleteBucket scans the raw \
             bucket directory, so residue here is reported to clients as BucketNotEmpty"
        );

        ecstore
            .delete_bucket(&bucket, &DeleteBucketOptions::default())
            .await
            .expect("DeleteBucket must succeed once the client has drained the bucket");
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial]
    async fn bucket_delete_defers_zero_evidence_diagnostic_timeout_to_physical_empty_check() {
        let (disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-del-diag-{}", Uuid::new_v4().simple());

        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("empty bucket should be created");
        let first_io_started = Arc::new(AtomicBool::new(false));
        let diagnostic_budget = BucketDeleteDiagnosticBudget::new().with_first_io_delay(
            BUCKET_DELETE_DIAGNOSTIC_MAX_ELAPSED + Duration::from_millis(100),
            first_io_started.clone(),
        );

        ecstore
            .handle_delete_bucket_with_diagnostic_budget(&bucket, &DeleteBucketOptions::default(), diagnostic_budget)
            .await
            .expect("a zero-evidence diagnostic timeout must defer to the physical empty check");

        assert!(
            first_io_started.load(Ordering::SeqCst),
            "the regression must delay the first diagnostic read_dir"
        );
        assert!(
            !any_disk_path_exists(&disk_paths, &bucket).await,
            "the physical empty check should allow deletion of the actually empty bucket"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial]
    async fn bucket_delete_preserves_unobserved_residue_after_diagnostic_timeout() {
        let (disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-del-residue-{}", Uuid::new_v4().simple());
        let object = "object.txt";

        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        write_metadata_less_part_on_all_disks(&disk_paths, &bucket, object).await;
        let first_io_started = Arc::new(AtomicBool::new(false));
        let diagnostic_budget = BucketDeleteDiagnosticBudget::new().with_first_io_delay(
            BUCKET_DELETE_DIAGNOSTIC_MAX_ELAPSED + Duration::from_millis(100),
            first_io_started.clone(),
        );

        let err = ecstore
            .handle_delete_bucket_with_diagnostic_budget(&bucket, &DeleteBucketOptions::default(), diagnostic_budget)
            .await
            .expect_err("physical empty-bucket enforcement must reject unobserved residue");
        assert!(
            first_io_started.load(Ordering::SeqCst),
            "the regression must time out before observing the residue"
        );
        match &err {
            StorageError::BucketNotEmpty(err_bucket) | StorageError::BucketNotEmptyWithDetails { bucket: err_bucket, .. } => {
                assert_eq!(err_bucket, &bucket)
            }
            other => panic!("expected an S3-compatible BucketNotEmpty error, got {other:?}"),
        }
        assert!(
            any_disk_path_exists(&disk_paths, Path::new(&bucket).join(object)).await,
            "physical empty-bucket enforcement must preserve unobserved residue"
        );

        ecstore
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("explicit force should clean up the test-owned residue");
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial]
    async fn bucket_delete_succeeds_after_listing_and_deleting_an_unversioned_overwrite() {
        let (disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-delete-after-overwrite-{}", Uuid::new_v4().simple());
        let object = "object.txt";

        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("unversioned bucket should be created");

        let mut first_reader = PutObjReader::from_vec(b"version A".to_vec());
        let first = ecstore
            .put_object(&bucket, object, &mut first_reader, &ObjectOptions::default())
            .await
            .expect("version A should be written");
        let mut second_reader = PutObjReader::from_vec(b"version B".to_vec());
        let second = ecstore
            .put_object(&bucket, object, &mut second_reader, &ObjectOptions::default())
            .await
            .expect("version B should overwrite version A");
        assert_ne!(first.data_dir, second.data_dir, "the overwrite must publish a new body generation");

        let listing = ecstore
            .clone()
            .list_object_versions(&bucket, "", None, None, None, 1000)
            .await
            .expect("the overwritten object should remain listable for teardown");
        assert_eq!(listing.objects.len(), 1, "an unversioned overwrite should expose one current version");
        let current = &listing.objects[0];
        assert_eq!(current.name, object);
        assert!(current.is_latest, "the listed null version must be current");
        assert_eq!(current.version_id, None, "an unversioned object must be exposed as the null version");
        assert_eq!(
            current.data_dir, second.data_dir,
            "listing must expose version B, not the overwritten body"
        );

        for version in listing.objects {
            let version_id = version.version_id.map(|version_id| version_id.to_string());
            ecstore
                .delete_object(
                    &bucket,
                    &version.name,
                    ObjectOptions {
                        version_id,
                        ..Default::default()
                    },
                )
                .await
                .expect("each version returned by teardown listing should be deletable");
        }

        assert!(
            !any_disk_has_object_metadata(&disk_paths, &bucket).await,
            "deleting the listed null version must remove every xl.meta"
        );
        ecstore
            .delete_bucket(&bucket, &DeleteBucketOptions::default())
            .await
            .expect("DeleteBucket should succeed after the listed overwrite is deleted");
    }

    #[tokio::test]
    #[serial]
    async fn bucket_delete_default_s3_delete_still_rejects_non_empty_bucket() {
        let (disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-s3-delete-{}", Uuid::new_v4().simple());
        let object = "object.txt";

        create_bucket_with_object(&ecstore, &bucket, object).await;

        let generation_before_delete = ecstore.scanner_namespace_mutation_generation();
        let err = ecstore
            .delete_bucket(&bucket, &DeleteBucketOptions::default())
            .await
            .expect_err("default S3 DeleteBucket should reject non-empty buckets");

        assert!(matches!(err, StorageError::BucketNotEmpty(name) if name == bucket));
        assert_eq!(
            ecstore.scanner_namespace_mutation_generation(),
            generation_before_delete,
            "failed bucket deletion must not advance scanner namespace activity"
        );
        assert!(
            any_disk_has_object_metadata(&disk_paths, &bucket).await,
            "failed default S3 DeleteBucket must keep object data"
        );
        assert!(
            metadata_sys::get_in(&ecstore.ctx, &bucket).await.is_ok(),
            "failed default S3 DeleteBucket must keep metadata cache"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial]
    async fn bucket_delete_reports_metadata_less_residue_without_removing_it() {
        let (disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-delete-orphan-datadir-{}", Uuid::new_v4().simple());
        let object = "object.txt";

        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        write_metadata_less_part_on_all_disks(&disk_paths, &bucket, object).await;
        assert!(
            !any_disk_has_object_metadata(&disk_paths, &bucket).await,
            "test setup must reproduce a bucket with data dirs but no xl.meta"
        );

        let err = ecstore
            .delete_bucket(&bucket, &DeleteBucketOptions::default())
            .await
            .expect_err("metadata-less data dirs must block ordinary DeleteBucket");

        match err {
            StorageError::BucketNotEmptyWithDetails {
                bucket: err_bucket,
                details,
            } => {
                assert_eq!(err_bucket, bucket);
                assert!(
                    details.contains("metadata-less on-disk residue"),
                    "diagnostic should identify metadata-less residue, got: {details}"
                );
                assert!(details.contains("files="), "diagnostic should include a bounded count");
                assert!(details.contains("uuid_data_dirs="), "diagnostic should include data-dir count");
            }
            other => panic!("expected detailed BucketNotEmpty, got {other:?}"),
        }
        assert!(
            any_disk_path_exists(&disk_paths, Path::new(&bucket).join(object)).await,
            "ordinary DeleteBucket must preserve metadata-less data until an explicit operator action"
        );
    }

    #[tokio::test]
    #[serial]
    async fn bucket_delete_fences_put_started_after_empty_scan() {
        let (_, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-delete-empty-scan-race-{}", Uuid::new_v4().simple());
        let object = "committed-after-empty-scan";
        let payload = b"object started after DeleteBucket empty scan".to_vec();

        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");

        let barrier = install_delete_bucket_empty_scan_barrier();
        let delete_store = ecstore.clone();
        let delete_bucket = bucket.clone();
        let delete = tokio::spawn(async move {
            delete_store
                .delete_bucket(&delete_bucket, &DeleteBucketOptions::default())
                .await
        });
        barrier.wait_until_paused().await;

        let put_store = ecstore.clone();
        let put_bucket = bucket.clone();
        let mut put = tokio::spawn(async move {
            let mut put_reader = PutObjReader::from_vec(payload);
            put_store
                .put_object(&put_bucket, object, &mut put_reader, &ObjectOptions::default())
                .await
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut put).await.is_err(),
            "PUT must wait behind the DeleteBucket lifecycle fence"
        );

        barrier.release();
        delete
            .await
            .expect("DeleteBucket task should join")
            .expect("DeleteBucket should commit while holding the lifecycle fence");
        let err = put
            .await
            .expect("PUT task should join")
            .expect_err("PUT must not recreate an object in the deleted bucket");
        assert!(matches!(err, StorageError::BucketNotFound(name) if name == bucket));
    }

    #[tokio::test]
    #[serial]
    async fn bucket_recreation_does_not_publish_unverified_usage() {
        let (_, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-usage-generation-{}", Uuid::new_v4().simple());
        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");

        let mut snapshot = DataUsageInfo {
            last_update: Some(SystemTime::now()),
            buckets_count: 1,
            ..Default::default()
        };
        snapshot.buckets_usage.insert(
            bucket.clone(),
            BucketUsageInfo {
                size: 42,
                objects_count: 1,
                versions_count: 1,
                ..Default::default()
            },
        );
        snapshot.usage_snapshot_complete = true;
        snapshot.bucket_sizes.insert(bucket.clone(), 42);
        snapshot.calculate_totals();
        crate::data_usage::store_data_usage_in_backend(snapshot, ecstore.clone())
            .await
            .expect("usage snapshot should be stored");

        ecstore
            .delete_bucket(&bucket, &DeleteBucketOptions::default())
            .await
            .expect("empty bucket should be deleted");
        let deleted = crate::data_usage::load_data_usage_from_backend(ecstore.clone())
            .await
            .expect("usage snapshot should remain readable");
        assert!(!deleted.buckets_usage.contains_key(&bucket));

        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("same bucket name should be recreated after delete returns");
        crate::data_usage::record_bucket_object_write_memory(&bucket, None, 84).await;

        let mut recreated = crate::data_usage::load_data_usage_from_backend(ecstore.clone())
            .await
            .expect("recreated bucket usage base should load");
        crate::data_usage::apply_bucket_usage_memory_overlay(&mut recreated).await;
        assert!(
            !recreated.buckets_usage.contains_key(&bucket),
            "a request-path delta without an authoritative baseline must remain unavailable"
        );
        assert_eq!(crate::data_usage::get_bucket_usage_memory(&bucket).await, None);
    }

    #[tokio::test]
    #[serial]
    async fn bucket_create_removes_stale_usage_before_physical_creation() {
        let (_, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-create-stale-usage-{}", Uuid::new_v4().simple());
        let mut snapshot = DataUsageInfo {
            last_update: Some(SystemTime::now()),
            buckets_count: 1,
            ..Default::default()
        };
        snapshot.buckets_usage.insert(
            bucket.clone(),
            BucketUsageInfo {
                size: 42,
                objects_count: 1,
                versions_count: 1,
                ..Default::default()
            },
        );
        snapshot.usage_snapshot_complete = true;
        snapshot.bucket_sizes.insert(bucket.clone(), 42);
        snapshot.calculate_totals();
        crate::data_usage::store_data_usage_in_backend(snapshot, ecstore.clone())
            .await
            .expect("stale usage fixture should be stored");

        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("CreateBucket should succeed");

        let persisted = crate::data_usage::load_data_usage_from_backend(ecstore.clone())
            .await
            .expect("usage snapshot should remain readable");
        assert!(
            !persisted.buckets_usage.contains_key(&bucket),
            "a newly created bucket must not inherit the predecessor generation's usage"
        );
        assert!(
            ecstore.get_bucket_info(&bucket, &BucketOptions::default()).await.is_ok(),
            "physical creation should happen after the usage fence succeeds"
        );
    }

    #[tokio::test]
    #[serial]
    async fn failed_create_rollback_does_not_run_unfenced_usage_cleanup() {
        let (_, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-create-rollback-{}", Uuid::new_v4().simple());
        ecstore
            .peer_sys
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("the partial-create fixture should expose a physical bucket");

        let mut snapshot = DataUsageInfo {
            last_update: Some(SystemTime::now()),
            buckets_count: 1,
            ..Default::default()
        };
        snapshot.buckets_usage.insert(
            bucket.clone(),
            BucketUsageInfo {
                size: 42,
                objects_count: 1,
                versions_count: 1,
                ..Default::default()
            },
        );
        snapshot.usage_snapshot_complete = true;
        snapshot.bucket_sizes.insert(bucket.clone(), 42);
        snapshot.calculate_totals();
        crate::data_usage::store_data_usage_in_backend(snapshot, ecstore.clone())
            .await
            .expect("the usage fixture should be stored");
        crate::bucket::metadata::save_bucket_incarnation(ecstore.clone(), &bucket, Uuid::new_v4())
            .await
            .expect("partial create should have an incarnation sidecar");

        ecstore.rollback_failed_bucket_creation(&bucket, None, None, None).await;

        assert!(
            ecstore
                .peer_sys
                .get_bucket_info(&bucket, &BucketOptions::default())
                .await
                .is_err(),
            "failed-create rollback should remove the partial physical bucket"
        );
        assert!(
            crate::bucket::metadata::load_bucket_incarnation(ecstore.clone(), &bucket)
                .await
                .expect("rollback sidecar lookup should succeed")
                .is_none(),
            "failed-create rollback must remove the orphan incarnation sidecar"
        );
        let persisted = crate::data_usage::load_data_usage_from_backend(ecstore.clone())
            .await
            .expect("the usage snapshot should remain readable");
        assert!(
            persisted.buckets_usage.contains_key(&bucket),
            "failed-create rollback must not start an unfenced usage cleanup"
        );

        crate::data_usage::store_data_usage_in_backend(DataUsageInfo::default(), ecstore.clone())
            .await
            .expect("the rollback usage fixture should be cleared");
    }

    #[tokio::test]
    #[serial]
    async fn bucket_create_fails_closed_when_usage_snapshot_cannot_be_fenced() {
        let (_, ecstore) = setup_bucket_delete_test_env().await;
        let deleted_bucket = format!("bucket-delete-corrupt-usage-{}", Uuid::new_v4().simple());
        ecstore
            .make_bucket(&deleted_bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created before corrupting usage");

        let usage_path = format!("{BUCKET_META_PREFIX}/{DATA_USAGE_OBJECT_NAME}");
        crate::config::com::save_config(ecstore.clone(), &usage_path, b"{".to_vec())
            .await
            .expect("corrupt usage fixture should be stored");

        ecstore
            .delete_bucket(&deleted_bucket, &DeleteBucketOptions::default())
            .await
            .expect("usage snapshot corruption must not block DeleteBucket");
        assert!(
            ecstore
                .get_bucket_info(&deleted_bucket, &crate::storage_api_contracts::bucket::BucketOptions::default())
                .await
                .is_err(),
            "successful DeleteBucket must remove the physical bucket"
        );

        let new_bucket = format!("bucket-create-corrupt-usage-{}", Uuid::new_v4().simple());
        let create_err = ecstore
            .make_bucket(&new_bucket, &MakeBucketOptions::default())
            .await
            .expect_err("MakeBucket must fail when stale usage cannot be fenced");
        assert!(!create_err.to_string().is_empty(), "the usage snapshot failure should be surfaced");
        assert!(
            ecstore
                .get_bucket_info(&new_bucket, &crate::storage_api_contracts::bucket::BucketOptions::default())
                .await
                .is_err(),
            "failed MakeBucket must not expose a new physical bucket"
        );

        let restored = serde_json::to_vec(&DataUsageInfo {
            last_update: Some(SystemTime::now()),
            ..Default::default()
        })
        .expect("restored usage fixture should encode");
        crate::config::com::save_config(ecstore, &usage_path, restored)
            .await
            .expect("usage fixture should be restored after the failure-path test");
    }

    /// Capture this module's log the way a stock deployment filters it.
    fn bucket_logs_at_default_level(emit: impl FnOnce()) -> String {
        use std::sync::{Arc, Mutex};
        use tracing_subscriber::EnvFilter;
        use tracing_subscriber::fmt::MakeWriter;
        use tracing_subscriber::layer::SubscriberExt;

        #[derive(Clone, Default)]
        struct CapturedLogs {
            buffer: Arc<Mutex<Vec<u8>>>,
        }
        struct CapturedLogWriter {
            buffer: Arc<Mutex<Vec<u8>>>,
        }
        impl std::io::Write for CapturedLogWriter {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.buffer
                    .lock()
                    .expect("captured logs mutex should not be poisoned")
                    .extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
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

        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::registry()
            .with(EnvFilter::new(rustfs_config::DEFAULT_LOG_LEVEL))
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(logs.clone())
                    .with_ansi(false)
                    .without_time(),
            );
        let _guard = tracing::subscriber::set_default(subscriber);
        let _callsite_pin = crate::test_tracing::pin_callsite_interest_for_test();

        emit();

        let buffer = logs
            .buffer
            .lock()
            .expect("captured logs mutex should not be poisoned")
            .clone();
        String::from_utf8(buffer).expect("captured logs should be valid UTF-8")
    }

    fn residue_sample(sample: &str) -> BucketMetadataLessResidue {
        BucketMetadataLessResidue {
            files: 1,
            entries_scanned: 3,
            sample: Some(sample.to_string()),
            ..Default::default()
        }
    }

    /// `DeleteBucket` answers from a raw per-disk residue scan, so it can refuse
    /// for a reason no S3 request can observe. When that happens the server's
    /// own record of which residue blocked it must survive the default log
    /// filter — otherwise a client that drained the bucket sees `BucketNotEmpty`
    /// and the server log holds no trace of the refusal at all.
    #[test]
    fn unreachable_residue_is_reported_at_the_default_log_level() {
        for kind in [
            BucketDeleteBlockerKind::UnknownXlMeta,
            BucketDeleteBlockerKind::OrphanDirectory,
            BucketDeleteBlockerKind::DiagnosticBudgetExceeded,
        ] {
            let logs = bucket_logs_at_default_level(|| {
                record_bucket_delete_blocker("drained-bucket", kind, &residue_sample("obj/8f2c/xl.meta"));
            });

            assert!(logs.contains("drained-bucket"), "the bucket must be named for {kind:?}: {logs}");
            assert!(logs.contains(kind.as_str()), "the blocker kind must be named for {kind:?}: {logs}");
            assert!(
                logs.contains("obj/8f2c/xl.meta"),
                "the residue sample is the only pointer to the leftover state for {kind:?}: {logs}"
            );
        }
    }

    /// A bucket that genuinely still holds a version is an ordinary 409: the
    /// client can list and delete what is left, so this must not be reported as
    /// a server-side fault.
    #[test]
    fn client_visible_blockers_stay_below_the_default_log_level() {
        for kind in [
            BucketDeleteBlockerKind::VisibleVersion,
            BucketDeleteBlockerKind::TierFreeVersion,
        ] {
            let logs = bucket_logs_at_default_level(|| {
                record_bucket_delete_blocker("still-full-bucket", kind, &residue_sample("obj/xl.meta"));
            });

            assert!(logs.is_empty(), "an ordinary non-empty bucket must not log an error for {kind:?}: {logs}");
        }
    }

    #[test]
    fn blocker_kinds_split_by_whether_the_client_can_reach_the_residue() {
        assert!(BucketDeleteBlockerKind::VisibleVersion.is_client_visible());
        assert!(BucketDeleteBlockerKind::TierFreeVersion.is_client_visible());
        assert!(!BucketDeleteBlockerKind::UnknownXlMeta.is_client_visible());
        assert!(!BucketDeleteBlockerKind::OrphanDirectory.is_client_visible());
        assert!(!BucketDeleteBlockerKind::DiagnosticBudgetExceeded.is_client_visible());
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial]
    async fn bucket_delete_settles_unsettled_delete_recovery_residue_before_failing() {
        let (_disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-delete-settle-recovery-{}", Uuid::new_v4().simple());
        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");

        // Cover both a nested key (`storm/k-3`) and a key equal to the bucket name
        // (verifying `DeleteBucket` reuses its `(bucket, bucket)` namespace lock without self-deadlocking).
        for object in ["storm/k-3", bucket.as_str()] {
            ecstore
                .put_object(
                    &bucket,
                    object,
                    &mut PutObjReader::from_vec(b"payload-before-partition".to_vec()),
                    &ObjectOptions::default(),
                )
                .await
                .expect("put object");
        }

        // Partition disk 3 while quorum-deleting both objects so disks 0..3 hold
        // committed delete-recovery receipts (`<tx>/xl.meta.bkp` + `delete-quorum-committed`)
        // and disk 3 still holds stale `xl.meta`.
        let set = &ecstore.pools[0].disk_set[0];
        let full_inventory = set.disks.read().await.clone();
        assert!(full_inventory.len() >= 4, "test env should provide 4 disks");
        let partitioned_disk = {
            let mut disks = set.disks.write().await;
            disks[3].take()
        };
        for object in ["storm/k-3", bucket.as_str()] {
            ecstore
                .delete_object(&bucket, object, ObjectOptions::default())
                .await
                .expect("quorum delete while disk 3 partitioned");
        }

        // Heal disk 3 and immediately call ordinary `DeleteBucket` without waiting for
        // background delete recovery to sweep.
        set.disks.write().await[3] = partitioned_disk;
        ecstore
            .delete_bucket(&bucket, &DeleteBucketOptions::default())
            .await
            .expect("ordinary DeleteBucket must settle pending delete-recovery residue cleanly");
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial]
    async fn bucket_delete_recovery_settlement_propagates_conflict_and_locks_non_zero_sets() {
        use crate::disk::{DeleteOptions, DeleteRecoveryAction};

        // 1. A conflicting live null generation on a returning disk must propagate
        // `DeleteRecoveryGenerationConflict` instead of being swallowed as `Ok(false)`.
        let (_disk_paths, ecstore) = setup_bucket_delete_test_env().await;
        let bucket = format!("bucket-del-conflict-{}", Uuid::new_v4().simple());
        ecstore
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let conflict_key = "conflict-key";
        ecstore
            .put_object(
                &bucket,
                conflict_key,
                &mut PutObjReader::from_vec(b"v1-before-delete".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("put v1 on pool 0");
        let pool0_set0 = Arc::clone(&ecstore.pools[0].disk_set[0]);
        let disks = pool0_set0.disks.read().await.clone();
        assert!(disks.len() >= 4, "test env should provide 4 disks");
        let incarnation = ecstore.bucket_incarnation_id(&bucket).await.expect("bucket incarnation");
        let tx = Uuid::new_v4();
        // Prepare + publish commit on disks 0..3 while leaving disk 3 with a strictly NEWER
        // live null generation written after the delete so adoption conflicts!
        for disk in disks.iter().take(3).flatten() {
            disk.delete_version_recoverable(
                &bucket,
                conflict_key,
                rustfs_filemeta::FileInfo {
                    name: conflict_key.to_owned(),
                    ..Default::default()
                },
                false,
                DeleteOptions {
                    old_data_dir: Some(tx),
                    delete_recovery_bucket_incarnation: Some(incarnation),
                    ..Default::default()
                },
            )
            .await
            .expect("prepare delete");
            let prepared = disk
                .inspect_delete_transaction(&bucket, conflict_key, tx)
                .await
                .expect("inspect prepared");
            disk.settle_delete_transaction(&bucket, conflict_key, tx, prepared.fingerprint, DeleteRecoveryAction::PublishCommit)
                .await
                .expect("publish commit");
        }
        // Advance disk 3's live null generation to a newer timestamp so it conflicts with `tx`.
        let disk3 = disks[3].as_ref().expect("disk 3");
        let mut live_fi = disk3
            .read_version(&bucket, &bucket, conflict_key, "", &crate::disk::ReadOptions::default())
            .await
            .expect("read live xl.meta on disk 3");
        live_fi.mod_time = Some(live_fi.mod_time.unwrap_or_else(time::OffsetDateTime::now_utc) + time::Duration::seconds(60));
        live_fi.data_dir = Some(Uuid::new_v4());
        disk3
            .write_metadata(&bucket, &bucket, conflict_key, live_fi)
            .await
            .expect("write newer conflicting null generation on disk 3");

        let err = ecstore
            .delete_bucket(&bucket, &DeleteBucketOptions::default())
            .await
            .expect_err("DeleteBucket must propagate generation conflict rather than swallowing settlement error");
        assert!(
            matches!(err, StorageError::DeleteRecoveryGenerationConflict { .. }),
            "expected DeleteRecoveryGenerationConflict, got: {err:?}"
        );

        // 2. `bucket_ns_guard` covers only `(pool 0, set 0)`. On `(pool 1, set 0)` with
        // `object == bucket`, `recover_delete_object_with_bucket_ns_lock` must still acquire
        // pool 1's own write lock rather than bypassing locking.
        let (_temp_dirs, store, _other) = crate::services::rebalance::test_two_pool_stores(None).await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let lock_bucket = format!("bucket-del-lock-domain-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&lock_bucket, &MakeBucketOptions::default())
            .await
            .expect("create two-pool bucket");
        let ns_lock = store.new_ns_lock(&lock_bucket, &lock_bucket).await.expect("bucket ns lock");
        let ns_guard = Arc::new(
            ns_lock
                .get_write_lock(get_lock_acquire_timeout())
                .await
                .expect("acquire bucket ns lock"),
        );
        let pool1_set0 = Arc::clone(&store.pools[1].disk_set[0]);
        assert_eq!(pool1_set0.pool_index, 1);
        let competing_lock = pool1_set0
            .new_ns_lock(&lock_bucket, &lock_bucket)
            .await
            .expect("pool 1 namespace lock");
        let competing_guard = competing_lock
            .get_write_lock(get_lock_acquire_timeout())
            .await
            .expect("hold competing write lock on pool 1");

        let set_for_task = Arc::clone(&pool1_set0);
        let bucket_for_task = lock_bucket.clone();
        let ns_for_task = Arc::clone(&ns_guard);
        let recover_task = tokio::spawn(async move {
            let can_commit = || true;
            let ctx = crate::set_disk::DeleteRecoveryContext::new(None, &can_commit);
            set_for_task
                .recover_delete_object_with_bucket_ns_lock(&bucket_for_task, &bucket_for_task, Some(&ns_for_task), ctx)
                .await
        });
        // While pool 1's write lock is held by a competing writer, recovery on pool 1 MUST wait.
        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
        assert!(
            !recover_task.is_finished(),
            "non-(0,0) set must acquire its own write lock for object == bucket instead of bypassing it"
        );
        drop(competing_guard);
        tokio::time::timeout(std::time::Duration::from_secs(5), recover_task)
            .await
            .expect("recovery should finish once pool 1 lock is released")
            .expect("recovery task should not panic")
            .expect("recovery on empty pool 1 key should succeed");
    }
}
