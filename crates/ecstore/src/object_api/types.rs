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
use crate::erasure::codec::shard_emit::ShardEmitter;
use crate::storage_api_contracts::{
    list::VersionMarker,
    object::{
        HTTPPreconditions, ObjectLockRetentionOptions, ObjectPreconditionError, ObjectPreconditionPart, ObjectPreconditionState,
    },
};
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::collections::HashSet;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use tokio::sync::{Mutex, Notify, OwnedRwLockReadGuard};
use tokio_util::sync::CancellationToken;

/// Internal metadata suffix preserving an object's initial logical body revision
/// across pool data movement (`rebalance` / `decommission`).
pub const LOGICAL_BODY_REVISION_SUFFIX: &str = "logical-body-revision-v1";
pub(crate) const TAG_REVISION_SUFFIX: &str = "tag-revision-v1";

#[derive(Clone)]
pub struct NamespaceLockFence {
    signals: Arc<Vec<Arc<rustfs_lock::distributed_lock::LockLostSignal>>>,
    #[cfg(test)]
    forced_lost: Arc<Vec<Arc<std::sync::atomic::AtomicBool>>>,
}

impl Debug for NamespaceLockFence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NamespaceLockFence")
            .field("signal_count", &self.signals.len())
            .finish()
    }
}

impl NamespaceLockFence {
    pub(crate) fn new() -> Self {
        Self {
            signals: Arc::default(),
            #[cfg(test)]
            forced_lost: Arc::new(vec![Arc::new(std::sync::atomic::AtomicBool::new(false))]),
        }
    }

    pub(crate) fn is_lock_lost(&self) -> bool {
        #[cfg(test)]
        if self
            .forced_lost
            .iter()
            .any(|lost| lost.load(std::sync::atomic::Ordering::Acquire))
        {
            return true;
        }
        self.signals.iter().any(|signal| signal.is_lost())
    }

    pub(crate) fn add_signal(&mut self, signal: Arc<rustfs_lock::distributed_lock::LockLostSignal>) {
        Arc::make_mut(&mut self.signals).push(signal);
    }

    fn extend(&mut self, other: &Self) {
        if !Arc::ptr_eq(&self.signals, &other.signals) {
            Arc::make_mut(&mut self.signals).extend(other.signals.iter().cloned());
        }
        #[cfg(test)]
        if !Arc::ptr_eq(&self.forced_lost, &other.forced_lost) {
            Arc::make_mut(&mut self.forced_lost).extend(other.forced_lost.iter().cloned());
        }
    }

    #[cfg(test)]
    pub(crate) fn lost_for_test() -> Self {
        let fence = Self::new();
        fence.forced_lost[0].store(true, std::sync::atomic::Ordering::Release);
        fence
    }

    #[cfg(test)]
    pub(crate) fn loss_handle_for_test() -> (Self, Arc<std::sync::atomic::AtomicBool>) {
        let fence = Self::new();
        (fence.clone(), Arc::clone(&fence.forced_lost[0]))
    }
}

#[cfg(test)]
static NAMESPACE_LOCK_SIGNAL_TEST_FENCES: std::sync::OnceLock<std::sync::Mutex<Vec<(usize, NamespaceLockFence)>>> =
    std::sync::OnceLock::new();

#[cfg(test)]
pub(crate) struct NamespaceLockSignalTestFence {
    signal_key: usize,
}

#[cfg(test)]
impl NamespaceLockSignalTestFence {
    pub(crate) fn install_with_loss_handle(
        signal: &Arc<rustfs_lock::distributed_lock::LockLostSignal>,
        loss_handle: Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        let fence = NamespaceLockFence {
            signals: Arc::default(),
            forced_lost: Arc::new(vec![loss_handle]),
        };
        let signal_key = Arc::as_ptr(signal) as usize;
        let mut fences = NAMESPACE_LOCK_SIGNAL_TEST_FENCES
            .get_or_init(|| std::sync::Mutex::new(Vec::new()))
            .lock()
            .expect("namespace lock signal test fence should not be poisoned");
        assert!(
            !fences.iter().any(|(key, _)| *key == signal_key),
            "namespace lock signal test fence must be unique"
        );
        fences.push((signal_key, fence));
        Self { signal_key }
    }
}

#[cfg(test)]
impl Drop for NamespaceLockSignalTestFence {
    fn drop(&mut self) {
        let mut fences = NAMESPACE_LOCK_SIGNAL_TEST_FENCES
            .get_or_init(|| std::sync::Mutex::new(Vec::new()))
            .lock()
            .expect("namespace lock signal test fence should not be poisoned");
        fences.retain(|(key, _)| *key != self.signal_key);
    }
}

#[cfg(test)]
pub(crate) fn namespace_lock_signal_test_fence_is_lost(signal: &Arc<rustfs_lock::distributed_lock::LockLostSignal>) -> bool {
    NAMESPACE_LOCK_SIGNAL_TEST_FENCES
        .get_or_init(|| std::sync::Mutex::new(Vec::new()))
        .lock()
        .expect("namespace lock signal test fence should not be poisoned")
        .iter()
        .find(|(key, _)| *key == Arc::as_ptr(signal) as usize)
        .is_some_and(|(_, fence)| fence.is_lock_lost())
}

type FreshPutQuota = std::result::Result<(Option<crate::bucket::quota::BucketQuota>, Uuid, OffsetDateTime), String>;

#[derive(Debug)]
pub struct ObjectLockConfigSnapshot {
    store_id: Option<Uuid>,
    bucket: Option<String>,
    bucket_incarnation_id: Option<Uuid>,
    config_revision: Option<OffsetDateTime>,
    state: crate::bucket::metadata_sys::ObjectLockConfigState,
    lifecycle_fence: NamespaceLockFence,
    _lifecycle_guard: Option<rustfs_lock::NamespaceLockGuard>,
    metadata_transaction_guard: Option<Arc<rustfs_lock::NamespaceLockGuard>>,
    fresh_put_quota: std::sync::Mutex<Option<FreshPutQuota>>,
}

impl ObjectLockConfigSnapshot {
    pub(crate) fn new(state: crate::bucket::metadata_sys::ObjectLockConfigState) -> Self {
        Self {
            store_id: None,
            bucket: None,
            bucket_incarnation_id: None,
            config_revision: None,
            state,
            lifecycle_fence: NamespaceLockFence::new(),
            _lifecycle_guard: None,
            metadata_transaction_guard: None,
            fresh_put_quota: std::sync::Mutex::new(None),
        }
    }

    #[cfg(test)]
    pub(crate) fn for_store_bucket(
        store_id: Uuid,
        bucket: &str,
        bucket_incarnation_id: Uuid,
        config_revision: OffsetDateTime,
        state: crate::bucket::metadata_sys::ObjectLockConfigState,
    ) -> Self {
        Self {
            store_id: Some(store_id),
            bucket: Some(bucket.to_string()),
            bucket_incarnation_id: Some(bucket_incarnation_id),
            config_revision: Some(config_revision),
            state,
            lifecycle_fence: NamespaceLockFence::new(),
            _lifecycle_guard: None,
            metadata_transaction_guard: None,
            fresh_put_quota: std::sync::Mutex::new(None),
        }
    }

    pub(crate) fn for_guarded_store_bucket(
        store_id: Uuid,
        bucket: &str,
        bucket_incarnation_id: Uuid,
        config_revision: OffsetDateTime,
        state: crate::bucket::metadata_sys::ObjectLockConfigState,
        lifecycle_guard: rustfs_lock::NamespaceLockGuard,
        metadata_transaction_guard: rustfs_lock::NamespaceLockGuard,
    ) -> Self {
        let mut lifecycle_fence = NamespaceLockFence::new();
        if let Some(signal) = lifecycle_guard.lock_lost_signal() {
            lifecycle_fence.add_signal(signal);
        }
        Self {
            store_id: Some(store_id),
            bucket: Some(bucket.to_string()),
            bucket_incarnation_id: Some(bucket_incarnation_id),
            config_revision: Some(config_revision),
            state,
            lifecycle_fence,
            _lifecycle_guard: Some(lifecycle_guard),
            metadata_transaction_guard: Some(Arc::new(metadata_transaction_guard)),
            fresh_put_quota: std::sync::Mutex::new(None),
        }
    }

    pub(crate) fn for_store_bucket_under_lifecycle_fence(
        store_id: Uuid,
        bucket: &str,
        bucket_incarnation_id: Uuid,
        config_revision: OffsetDateTime,
        state: crate::bucket::metadata_sys::ObjectLockConfigState,
        lifecycle_fence: NamespaceLockFence,
        metadata_transaction_guard: Arc<rustfs_lock::NamespaceLockGuard>,
    ) -> Self {
        Self {
            store_id: Some(store_id),
            bucket: Some(bucket.to_string()),
            bucket_incarnation_id: Some(bucket_incarnation_id),
            config_revision: Some(config_revision),
            state,
            lifecycle_fence,
            _lifecycle_guard: None,
            metadata_transaction_guard: Some(metadata_transaction_guard),
            fresh_put_quota: std::sync::Mutex::new(None),
        }
    }

    pub(crate) fn set_fresh_put_quota(&self, quota: FreshPutQuota) {
        if self._lifecycle_guard.is_some() && self.metadata_transaction_guard.is_some() {
            *self.fresh_put_quota.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(quota);
        }
    }

    pub(crate) fn take_fresh_put_quota(&self) -> Option<FreshPutQuota> {
        self.fresh_put_quota
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    #[allow(dead_code, reason = "snapshot-scope predicate asserted by this file's tests (backlog#1823)")]
    pub(crate) fn is_for_store_bucket(
        &self,
        store_id: Uuid,
        bucket: &str,
        bucket_incarnation_id: Uuid,
        config_revision: OffsetDateTime,
    ) -> bool {
        self.store_id == Some(store_id)
            && self.bucket.as_deref() == Some(bucket)
            && self.bucket_incarnation_id == Some(bucket_incarnation_id)
            && self.config_revision == Some(config_revision)
    }

    pub fn state(&self) -> &crate::bucket::metadata_sys::ObjectLockConfigState {
        &self.state
    }

    pub(crate) fn is_valid_for_destructive_put(&self, store_id: Uuid, bucket: &str, bucket_incarnation_id: Uuid) -> bool {
        self.store_id == Some(store_id)
            && self.bucket.as_deref() == Some(bucket)
            && self.bucket_incarnation_id == Some(bucket_incarnation_id)
            && self.config_revision.is_some()
            && !self.lifecycle_fence.is_lock_lost()
            && self
                .metadata_transaction_guard
                .as_ref()
                .is_some_and(|guard| !guard.is_lock_lost())
    }

    /// Share the held transaction lock without queuing another reader behind
    /// a metadata writer that is itself waiting for this snapshot to drop.
    pub(crate) fn metadata_transaction_guard_for(
        &self,
        store_id: Uuid,
        bucket: &str,
        expected_incarnation_id: Option<Uuid>,
    ) -> Option<Arc<rustfs_lock::NamespaceLockGuard>> {
        let bucket_incarnation_id = self.bucket_incarnation_id?;
        if expected_incarnation_id.is_some_and(|expected| expected != bucket_incarnation_id)
            || !self.is_valid_for_destructive_put(store_id, bucket, bucket_incarnation_id)
        {
            return None;
        }
        self.metadata_transaction_guard.clone()
    }

    /// Returns the snapshot's validated bucket incarnation ID only while both the
    /// lifecycle read fence and the metadata-transaction guard remain active and
    /// unreleased for `(store_id, bucket)`.
    pub(crate) fn validated_bucket_incarnation_for(
        &self,
        store_id: Uuid,
        bucket: &str,
        expected_incarnation_id: Option<Uuid>,
    ) -> Option<Uuid> {
        let guard = self.metadata_transaction_guard_for(store_id, bucket, expected_incarnation_id)?;
        if guard.is_released() {
            return None;
        }
        self.bucket_incarnation_id
    }

    pub(crate) fn add_lock_fences(&self, opts: &mut ObjectOptions) {
        opts.bucket_lifecycle_lock_fence
            .get_or_insert_with(NamespaceLockFence::new)
            .extend(&self.lifecycle_fence);
        if let Some(guard) = self.metadata_transaction_guard.as_ref() {
            opts.add_namespace_lock_guard(guard);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuotaAdmission {
    current_usage: u64,
    quota_limit: u64,
}

/// The object identity and filter inputs observed by a queued expiration rule.
/// Never serialized or logged. The worker compares these under the write lock.
#[doc(hidden)]
pub struct HourlyExpiryTarget {
    version_id: Option<Uuid>,
    data_dir: Option<Uuid>,
    mod_time: Option<OffsetDateTime>,
    etag: Option<String>,
    user_tags: Arc<String>,
    logical_size: Option<i64>,
    tier: TransitionedObject,
}

impl From<&ObjectInfo> for HourlyExpiryTarget {
    fn from(object: &ObjectInfo) -> Self {
        Self {
            version_id: object.version_id.filter(|id| !id.is_nil()),
            data_dir: object.data_dir,
            mod_time: object.mod_time,
            etag: object.etag.clone(),
            user_tags: Arc::clone(&object.user_tags),
            logical_size: object.get_actual_size().ok(),
            tier: object.transitioned_object.clone(),
        }
    }
}

impl HourlyExpiryTarget {
    pub(crate) fn matches(&self, current: &ObjectInfo) -> bool {
        !current.delete_marker
            && current.version_id.filter(|id| !id.is_nil()) == self.version_id
            && current.data_dir == self.data_dir
            && current.mod_time == self.mod_time
            && current.etag == self.etag
            && current.user_tags == self.user_tags
            && current.get_actual_size().ok() == self.logical_size
            && current.transitioned_object.status == self.tier.status
            && current.transitioned_object.tier == self.tier.tier
            && current.transitioned_object.name == self.tier.name
            && current.transitioned_object.version_id == self.tier.version_id
    }
}

/// The object generation and Swift `X-Delete-At` value observed before an
/// expiration deletion. Compared under the object write lock so same-ETag
/// overwrites and metadata updates cannot delete a renewed object.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SwiftExpirationTarget {
    version_id: Option<Uuid>,
    data_dir: Option<Uuid>,
    mod_time: Option<OffsetDateTime>,
    etag: Option<String>,
    expires_at: u64,
}

impl SwiftExpirationTarget {
    pub fn new(
        version_id: Option<Uuid>,
        data_dir: Option<Uuid>,
        mod_time: Option<OffsetDateTime>,
        etag: Option<String>,
        expires_at: u64,
    ) -> Self {
        Self {
            version_id: version_id.filter(|id| !id.is_nil()),
            data_dir,
            mod_time,
            etag,
            expires_at,
        }
    }

    pub fn etag(&self) -> Option<&str> {
        self.etag.as_deref()
    }

    pub fn version_id(&self) -> Option<Uuid> {
        self.version_id
    }

    pub fn expires_at(&self) -> u64 {
        self.expires_at
    }

    pub(crate) fn matches(&self, current: &ObjectInfo) -> bool {
        !current.delete_marker
            && current.version_id.filter(|id| !id.is_nil()) == self.version_id
            && current.data_dir == self.data_dir
            && current.mod_time == self.mod_time
            && current.etag == self.etag
            && current
                .user_defined
                .get("x-delete-at")
                .and_then(|value| value.parse::<u64>().ok())
                == Some(self.expires_at)
    }
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LifecycleDeleteAllRequest {
    pub(crate) version_id: Option<Uuid>,
    pub(crate) delete_marker: bool,
    pub(crate) action: rustfs_scanner_metrics::metrics::IlmAction,
    pub(crate) rule_id: String,
    pub(crate) phase: LifecycleDeleteAllPhase,
}

#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifecycleDeleteAllPhase {
    Preflight,
    History,
    FinalPreflight,
    Trigger,
}

#[doc(hidden)]
#[derive(Default)]
pub struct LifecycleDeleteAllJournalState {
    mutation_started: bool,
}

impl Debug for LifecycleDeleteAllJournalState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LifecycleDeleteAllJournalState")
            .field("mutation_started", &self.mutation_started)
            .finish()
    }
}

impl LifecycleDeleteAllJournalState {
    pub(crate) fn mark_mutation_started(&mut self) {
        self.mutation_started = true;
    }

    #[cfg(test)]
    pub(crate) fn mutation_started(&self) -> bool {
        self.mutation_started
    }
}

impl QuotaAdmission {
    pub(crate) fn current_usage(self) -> u64 {
        self.current_usage
    }

    pub(crate) fn quota_limit(self) -> u64 {
        self.quota_limit
    }

    pub(crate) fn remaining(self) -> u64 {
        self.quota_limit - self.current_usage
    }
}

const SCANNER_PUBLICATION_SCOPE_ADMITTED: u8 = 0;
const SCANNER_PUBLICATION_SCOPE_IN_FLIGHT: u8 = 1;
const SCANNER_PUBLICATION_SCOPE_COMMITTED: u8 = 2;
const SCANNER_PUBLICATION_SCOPE_ABORTED_BEFORE_COMMIT: u8 = 3;
const SCANNER_PUBLICATION_SCOPE_INDETERMINATE: u8 = 4;

/// The terminal result of a storage-owned scanner publication mutation.
///
/// This state is deliberately not serialized. It is the ownership hand-off
/// between the scanner coordinator and the storage mutation task, so a
/// detached rename/cleanup task can retain the movement permit until it has
/// reported a definitive result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScannerPublicationCommitState {
    Admitted,
    InFlight,
    Committed,
    AbortedBeforeCommit,
    Indeterminate,
}

impl ScannerPublicationCommitState {
    fn as_u8(self) -> u8 {
        match self {
            Self::Admitted => SCANNER_PUBLICATION_SCOPE_ADMITTED,
            Self::InFlight => SCANNER_PUBLICATION_SCOPE_IN_FLIGHT,
            Self::Committed => SCANNER_PUBLICATION_SCOPE_COMMITTED,
            Self::AbortedBeforeCommit => SCANNER_PUBLICATION_SCOPE_ABORTED_BEFORE_COMMIT,
            Self::Indeterminate => SCANNER_PUBLICATION_SCOPE_INDETERMINATE,
        }
    }

    fn from_u8(value: u8) -> Self {
        match value {
            SCANNER_PUBLICATION_SCOPE_IN_FLIGHT => Self::InFlight,
            SCANNER_PUBLICATION_SCOPE_COMMITTED => Self::Committed,
            SCANNER_PUBLICATION_SCOPE_ABORTED_BEFORE_COMMIT => Self::AbortedBeforeCommit,
            SCANNER_PUBLICATION_SCOPE_INDETERMINATE => Self::Indeterminate,
            _ => Self::Admitted,
        }
    }

    /// A caller may release its remote lease only after one of these states.
    /// `Indeterminate` is intentionally excluded: the mutation may have
    /// committed after cancellation or a transport failure.
    pub fn permits_lease_release(self) -> bool {
        matches!(self, Self::Committed | Self::AbortedBeforeCommit)
    }
}

/// Why a storage-owned publication scope could not start its mutation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScannerPublicationCommitStartError {
    Cancelled,
    DeadlineExceeded,
    AlreadyStarted,
    Terminal,
}

struct ScannerPublicationCommitScopeInner {
    expected_movement_epoch: u64,
    safe_deadline: tokio::time::Instant,
    remote_lease_tokens: Arc<[Uuid]>,
    cancellation: CancellationToken,
    state: AtomicU8,
    completed: Notify,
    /// Set once a storage mutation task has taken ownership of the scope.
    /// The caller-side RAII guard must not classify cancellation as
    /// indeterminate while that owner can still report a definitive result.
    owner_attached: AtomicBool,
    /// The permit is storage-owned rather than borrowed from the scanner
    /// future. A detached mutation task keeps the scope alive and therefore
    /// keeps this guard alive until it reports a terminal state.
    movement_permit: Mutex<Option<OwnedRwLockReadGuard<()>>>,
    lease_release_safe: Arc<AtomicBool>,
}

/// Storage-owned ownership scope for one fenced scanner metadata mutation.
///
/// The scope is an in-memory capability. It is intentionally carried through
/// [`ObjectOptions`] as a hidden field and never participates in serde, object
/// metadata, RPC wire structures, or on-disk formats.
#[derive(Clone)]
pub struct ScannerPublicationCommitScope {
    inner: Arc<ScannerPublicationCommitScopeInner>,
    owns_completion: bool,
}

/// RAII fallback for storage paths that return before their commit closure
/// takes ownership. An in-flight scope is never guessed to be aborted: it is
/// marked indeterminate so remote lease release remains blocked.
pub(crate) struct ScannerPublicationCommitScopeGuard {
    scope: Option<ScannerPublicationCommitScope>,
}

impl ScannerPublicationCommitScopeGuard {
    pub(crate) fn new(scope: ScannerPublicationCommitScope) -> Self {
        Self { scope: Some(scope) }
    }

    pub(crate) fn disarm(&mut self) {
        self.scope = None;
    }
}

impl Drop for ScannerPublicationCommitScopeGuard {
    fn drop(&mut self) {
        let Some(scope) = self.scope.as_ref() else {
            return;
        };
        if scope.owner_attached() {
            return;
        }
        match scope.state() {
            ScannerPublicationCommitState::Admitted => {
                let _ = scope.mark_aborted_before_commit();
            }
            ScannerPublicationCommitState::InFlight => {
                let _ = scope.mark_indeterminate();
            }
            ScannerPublicationCommitState::Committed
            | ScannerPublicationCommitState::AbortedBeforeCommit
            | ScannerPublicationCommitState::Indeterminate => {}
        }
    }
}

impl Debug for ScannerPublicationCommitScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScannerPublicationCommitScope")
            .field("expected_movement_epoch", &self.expected_movement_epoch())
            .field("safe_deadline", &self.safe_deadline())
            .field("remote_lease_token_count", &self.remote_lease_tokens().len())
            .field("state", &self.state())
            .finish()
    }
}

impl ScannerPublicationCommitScope {
    /// Construct a scope after the storage layer has acquired its movement
    /// read permit. Callers must keep the scope attached to the actual
    /// mutation owner until [`Self::wait_for_completion`] has resolved.
    pub(crate) fn new_storage_owned(
        expected_movement_epoch: u64,
        safe_deadline: tokio::time::Instant,
        remote_lease_tokens: Vec<Uuid>,
        movement_permit: OwnedRwLockReadGuard<()>,
    ) -> Self {
        Self::new_storage_owned_with_release_flag(
            expected_movement_epoch,
            safe_deadline,
            remote_lease_tokens,
            movement_permit,
            Arc::new(AtomicBool::new(true)),
        )
    }

    pub(crate) fn new_storage_owned_with_release_flag(
        expected_movement_epoch: u64,
        safe_deadline: tokio::time::Instant,
        remote_lease_tokens: Vec<Uuid>,
        movement_permit: OwnedRwLockReadGuard<()>,
        lease_release_safe: Arc<AtomicBool>,
    ) -> Self {
        lease_release_safe.store(false, Ordering::Release);
        Self {
            inner: Arc::new(ScannerPublicationCommitScopeInner {
                expected_movement_epoch,
                safe_deadline,
                remote_lease_tokens: remote_lease_tokens.into(),
                cancellation: CancellationToken::new(),
                state: AtomicU8::new(SCANNER_PUBLICATION_SCOPE_ADMITTED),
                completed: Notify::new(),
                owner_attached: AtomicBool::new(false),
                movement_permit: Mutex::new(Some(movement_permit)),
                lease_release_safe,
            }),
            owns_completion: true,
        }
    }

    /// A pool may use the shared fence, but only the enclosing operation may
    /// report completion and authorize release of its leases.
    pub(crate) fn pool_delete_participant(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            owns_completion: false,
        }
    }

    pub fn expected_movement_epoch(&self) -> u64 {
        self.inner.expected_movement_epoch
    }

    pub fn safe_deadline(&self) -> tokio::time::Instant {
        self.inner.safe_deadline
    }

    pub fn is_expired(&self) -> bool {
        tokio::time::Instant::now() >= self.safe_deadline()
    }

    pub fn remote_lease_tokens(&self) -> &[Uuid] {
        &self.inner.remote_lease_tokens
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.inner.cancellation.clone()
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancellation.is_cancelled()
    }

    /// Whether a mutation that has already begun may still enter its durable
    /// commit boundary. The storage owner must check this immediately before
    /// starting each irreversible fan-out/rename operation.
    pub fn can_commit(&self) -> bool {
        self.state() == ScannerPublicationCommitState::InFlight && !self.is_cancelled() && !self.is_expired()
    }

    /// Transfer terminal-state responsibility from the caller to a detached
    /// storage mutation owner. Once set, dropping a scanner waiter leaves the
    /// scope in-flight until that owner reports committed or indeterminate.
    pub fn attach_mutation_owner(&self) {
        if self.owns_completion {
            self.inner.owner_attached.store(true, Ordering::Release);
        }
    }

    fn owner_attached(&self) -> bool {
        self.inner.owner_attached.load(Ordering::Acquire)
    }

    pub fn state(&self) -> ScannerPublicationCommitState {
        ScannerPublicationCommitState::from_u8(self.inner.state.load(Ordering::Acquire))
    }

    /// Request cancellation without claiming that a mutation has stopped.
    /// The owner must still report `AbortedBeforeCommit` or `Indeterminate`.
    pub fn cancel(&self) {
        self.inner.cancellation.cancel();
    }

    pub fn try_begin(&self) -> std::result::Result<(), ScannerPublicationCommitStartError> {
        if self.inner.cancellation.is_cancelled() {
            return Err(ScannerPublicationCommitStartError::Cancelled);
        }
        if self.is_expired() {
            return Err(ScannerPublicationCommitStartError::DeadlineExceeded);
        }
        self.inner
            .state
            .compare_exchange(
                SCANNER_PUBLICATION_SCOPE_ADMITTED,
                SCANNER_PUBLICATION_SCOPE_IN_FLIGHT,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(|_| ())
            .map_err(|state| {
                if ScannerPublicationCommitState::from_u8(state).permits_lease_release() {
                    ScannerPublicationCommitStartError::Terminal
                } else {
                    ScannerPublicationCommitStartError::AlreadyStarted
                }
            })
    }

    pub fn mark_committed(&self) -> bool {
        self.mark_terminal(ScannerPublicationCommitState::Committed)
    }

    pub fn mark_aborted_before_commit(&self) -> bool {
        if self.owns_completion
            && self
                .inner
                .state
                .compare_exchange(
                    SCANNER_PUBLICATION_SCOPE_ADMITTED,
                    SCANNER_PUBLICATION_SCOPE_ABORTED_BEFORE_COMMIT,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
        {
            self.inner.lease_release_safe.store(true, Ordering::Release);
            self.inner.completed.notify_waiters();
            return true;
        }
        false
    }

    pub fn mark_indeterminate(&self) -> bool {
        self.mark_terminal(ScannerPublicationCommitState::Indeterminate)
    }

    fn mark_terminal(&self, terminal: ScannerPublicationCommitState) -> bool {
        if !self.owns_completion {
            return false;
        }
        self.inner
            .state
            .compare_exchange(SCANNER_PUBLICATION_SCOPE_IN_FLIGHT, terminal.as_u8(), Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
            .then(|| {
                if terminal.permits_lease_release() {
                    self.inner.lease_release_safe.store(true, Ordering::Release);
                }
                self.inner.completed.notify_waiters()
            })
            .is_some()
    }

    /// Wait until the mutation owner has reported a definitive terminal
    /// state. The permit remains owned by this scope until all scope clones are
    /// dropped or [`Self::release_movement_permit`] is called safely.
    pub async fn wait_for_completion(&self) -> ScannerPublicationCommitState {
        loop {
            let notified = self.inner.completed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let state = self.state();
            if state != ScannerPublicationCommitState::Admitted && state != ScannerPublicationCommitState::InFlight {
                return state;
            }
            notified.await;
        }
    }

    /// Release the storage-owned movement permit only after a known-safe
    /// terminal result. Returns `false` for in-flight or indeterminate work.
    pub async fn release_movement_permit(&self) -> bool {
        if !self.owns_completion || !self.state().permits_lease_release() {
            return false;
        }
        self.inner.movement_permit.lock().await.take().is_some()
    }
}

impl Drop for ScannerPublicationCommitScopeInner {
    fn drop(&mut self) {
        if !ScannerPublicationCommitState::from_u8(self.state.load(Ordering::Acquire)).permits_lease_release() {
            self.lease_release_safe.store(false, Ordering::Release);
        }
    }
}

#[derive(Clone, Default)]
#[doc(hidden)]
pub struct DecommissionCapacityOptions {
    pub(crate) expected_data_bytes: Option<usize>,
    pub(crate) operation_id: Option<Uuid>,
    pub(crate) generation: Option<u64>,
    pub(crate) owner_nonce: Option<Uuid>,
    pub(crate) mutation_id: Option<Uuid>,
}

/// Opaque storage-owned collection point for post-commit tier free-version
/// cleanup receipts. This type is public only because workspace crates build
/// [`ObjectOptions`] with struct literals; callers outside `ecstore` must leave
/// the corresponding option unset.
#[doc(hidden)]
#[derive(Clone)]
pub struct TierFreeVersionReceiptSink {
    inner: Arc<parking_lot::Mutex<TierFreeVersionReceiptSinkState>>,
}

struct TierFreeVersionReceiptSinkState {
    receipts: Option<HashMap<TierFreeVersionReceiptIdentity, TierFreeVersionReceiptPayload>>,
}

#[derive(PartialEq, Eq, Hash)]
struct TierFreeVersionReceiptIdentity {
    bucket: String,
    logical_name: String,
    tier: String,
    remote_name: String,
    remote_version_state: TierFreeVersionReceiptVersionState,
    remote_version: String,
    backend_identity: crate::services::tier::tier::TierDestinationId,
}

struct TierFreeVersionReceiptPayload {
    local_free_version_id: Uuid,
    mod_time: Option<OffsetDateTime>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum TierFreeVersionReceiptVersionState {
    KnownDisabled,
    SuspendedNull,
    Exact,
}

impl TierFreeVersionReceiptSink {
    /// Only the delete wrapper may originate a sink. The public type exists so
    /// workspace struct literals can carry it, but external crates cannot
    /// create an undrainable collector accidentally.
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(parking_lot::Mutex::new(TierFreeVersionReceiptSinkState {
                receipts: Some(HashMap::new()),
            })),
        }
    }
}

impl std::fmt::Debug for TierFreeVersionReceiptSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.inner.lock();
        f.debug_struct("TierFreeVersionReceiptSink")
            .field("drained", &state.receipts.is_none())
            .field("receipt_count", &state.receipts.as_ref().map(HashMap::len).unwrap_or_default())
            .finish()
    }
}

impl TierFreeVersionReceiptVersionState {
    fn persisted(self) -> rustfs_filemeta::TransitionVersionState {
        match self {
            Self::KnownDisabled => rustfs_filemeta::TransitionVersionState::KnownDisabled,
            Self::SuspendedNull => rustfs_filemeta::TransitionVersionState::SuspendedNull,
            Self::Exact => rustfs_filemeta::TransitionVersionState::Exact,
        }
    }
}

impl TierFreeVersionReceiptIdentity {
    fn into_object_info(self, payload: TierFreeVersionReceiptPayload) -> ObjectInfo {
        let mut metadata = HashMap::with_capacity(2);
        rustfs_utils::http::metadata_compat::insert_str(
            &mut metadata,
            rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
            rustfs_utils::crypto::hex(self.backend_identity),
        );
        ObjectInfo {
            bucket: self.bucket,
            name: self.logical_name,
            mod_time: payload.mod_time,
            user_defined: Arc::new(metadata),
            version_id: Some(payload.local_free_version_id),
            delete_marker: true,
            transitioned_object: TransitionedObject {
                name: self.remote_name,
                version_id: self.remote_version,
                tier: self.tier,
                free_version: true,
                status: String::new(),
            },
            transition_version_state: self.remote_version_state.persisted(),
            ..Default::default()
        }
    }
}

fn tier_free_version_scheduling_receipt_from_source(
    source: &ObjectInfo,
    local_free_version_id: Uuid,
) -> io::Result<Option<(TierFreeVersionReceiptIdentity, TierFreeVersionReceiptPayload)>> {
    if source.transitioned_object.status != rustfs_filemeta::TRANSITION_COMPLETE
        || source.transitioned_object.free_version
        || source.delete_marker
        || source.bucket.is_empty()
        || source.name.is_empty()
        || source.transitioned_object.tier.is_empty()
        || source.transitioned_object.name.is_empty()
    {
        return Ok(None);
    }
    if local_free_version_id.is_nil() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "tier free-version receipt has a nil local version identity",
        ));
    }

    let remote_version = source.transitioned_object.version_id.as_str();
    let remote_version_state = match source.transition_version_state {
        rustfs_filemeta::TransitionVersionState::Unknown => return Ok(None),
        rustfs_filemeta::TransitionVersionState::KnownDisabled if remote_version.is_empty() => {
            TierFreeVersionReceiptVersionState::KnownDisabled
        }
        rustfs_filemeta::TransitionVersionState::SuspendedNull if remote_version == "null" => {
            TierFreeVersionReceiptVersionState::SuspendedNull
        }
        rustfs_filemeta::TransitionVersionState::Exact if !remote_version.is_empty() && remote_version != "null" => {
            TierFreeVersionReceiptVersionState::Exact
        }
        _ => return Ok(None),
    };

    let Some(backend_identity) = crate::services::tier::tier::tier_destination_id_from_metadata(&source.user_defined)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?
    else {
        return Ok(None);
    };

    Ok(Some((
        TierFreeVersionReceiptIdentity {
            bucket: source.bucket.clone(),
            logical_name: decode_dir_object(&source.name),
            tier: source.transitioned_object.tier.clone(),
            remote_name: source.transitioned_object.name.clone(),
            remote_version_state,
            remote_version: source.transitioned_object.version_id.clone(),
            backend_identity,
        },
        TierFreeVersionReceiptPayload {
            local_free_version_id,
            mod_time: source.mod_time,
        },
    )))
}

impl TierFreeVersionReceiptSink {
    /// Record one committed free-version cleanup target. Cloned options share
    /// this sink; tuple-equivalent physical copies collapse to one worker task.
    /// `false` means the source cannot safely identify a destructive cleanup.
    pub(crate) fn record(&self, source: &ObjectInfo, local_free_version_id: Uuid) -> io::Result<bool> {
        let Some((identity, payload)) = tier_free_version_scheduling_receipt_from_source(source, local_free_version_id)? else {
            return Ok(false);
        };
        let mut state = self.inner.lock();
        let receipts = state
            .receipts
            .as_mut()
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "tier free-version receipt sink was already drained"))?;
        receipts.entry(identity).or_insert(payload);
        Ok(true)
    }

    /// Consume every receipt exactly once. A second drain is a caller bug: it
    /// could otherwise make two outer wrappers believe they own the same tasks.
    pub(crate) fn drain(&self) -> io::Result<Vec<ObjectInfo>> {
        let mut state = self.inner.lock();
        let receipts = state
            .receipts
            .take()
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "tier free-version receipt sink was already drained"))?;
        drop(state);
        Ok(receipts
            .into_iter()
            .map(|(identity, payload)| identity.into_object_info(payload))
            .collect())
    }
}

/// Internal PUT completion boundary; this does not change fsync or write quorum.
#[doc(hidden)]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum WriteCompletion {
    /// Return at write quorum when the commit owner can retain its guards.
    #[default]
    Quorum,
    /// Drain the rename fan-out before returning. Minority failures still heal
    /// after a successful quorum commit; this does not require every disk to succeed.
    TailDrained,
    /// Drain the rename fan-out and return system-metadata repair to the
    /// caller's existing deployment/transaction owner. This does not grant
    /// write or heal authority and does not change the quorum requirement.
    TailDrainedWithOwnerRepair,
}

/// Storage-owned write mode inherited by physical rewrites. This selects the
/// destination format; the source reader must still validate every source byte.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardIntegrityWriteMode {
    Legacy,
    Protected,
}

/// Bulk-delete windows share the original per-set I/O limits. Independent
/// erasure sets have separate disk queues and retain their own allowance.
#[doc(hidden)]
#[derive(Default)]
pub struct BulkDeleteIoBudget {
    sets: parking_lot::Mutex<HashMap<(usize, usize), Arc<BulkDeleteSetIo>>>,
}

impl BulkDeleteIoBudget {
    pub(crate) fn for_set(&self, pool: usize, set: usize) -> Arc<BulkDeleteSetIo> {
        Arc::clone(self.sets.lock().entry((pool, set)).or_default())
    }
}

pub(crate) const BULK_DELETE_SOURCE_READS: usize = 16;
pub(crate) const BULK_DELETE_JOURNAL_PUBLICATIONS: usize = 32;

pub(crate) struct BulkDeleteSetIo {
    pub(crate) source_reads: tokio::sync::Semaphore,
    pub(crate) journal_publications: tokio::sync::Semaphore,
}

impl Default for BulkDeleteSetIo {
    fn default() -> Self {
        Self {
            source_reads: tokio::sync::Semaphore::new(BULK_DELETE_SOURCE_READS),
            journal_publications: tokio::sync::Semaphore::new(BULK_DELETE_JOURNAL_PUBLICATIONS),
        }
    }
}

/// Shared foreground recovery allowance. Clones of ObjectOptions retain one request budget.
/// Credits cover directory entries (including a minimum charge for an empty probe) and
/// transaction inspections. Each bounded call is admitted while credits remain and is
/// charged for the entries it visited when it completes.
#[derive(Debug)]
pub struct DeleteRecoveryWorkBudget {
    remaining: std::sync::atomic::AtomicU32,
}

/// Per-drive unit a request budget is sized by (a typical discovery plus one
/// inspection). Admission charges what a call visited, not this unit, so it only
/// scales the request total with the drives a request can reach; it is kept
/// independent of the per-call caps, which may let one key's probe use more of
/// the same total on a large folder.
const DELETE_RECOVERY_RESERVATION_PER_DISK: u32 = 4096 + 65_536;

impl Default for DeleteRecoveryWorkBudget {
    /// Covers a full 16-drive set with headroom; `for_disks` scales it when a
    /// request spans more drives than that.
    fn default() -> Self {
        Self::new(16 * 1024 * 1024)
    }
}

impl DeleteRecoveryWorkBudget {
    /// A per-request budget sized for `disks` concurrently admitted recovery steps.
    pub(crate) fn for_disks(disks: usize) -> Self {
        let per_disk = u64::from(DELETE_RECOVERY_RESERVATION_PER_DISK) * 2;
        let scaled = u64::try_from(disks).unwrap_or(u64::MAX).saturating_mul(per_disk);
        let default = u64::from(Self::default().remaining());
        Self::new(u32::try_from(scaled.max(default)).unwrap_or(u32::MAX))
    }

    pub(crate) fn new(entries: u32) -> Self {
        Self {
            remaining: std::sync::atomic::AtomicU32::new(entries),
        }
    }

    pub(crate) fn reserve(&self, maximum: u32) -> crate::disk::error::Result<u32> {
        use std::sync::atomic::Ordering;
        self.remaining
            .try_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                (remaining > 0).then(|| remaining.saturating_sub(maximum))
            })
            .map(|remaining| remaining.min(maximum))
            .map_err(|_| crate::disk::error::DiskError::DeleteRecoveryWorkLimit)
    }

    pub(crate) fn remaining(&self) -> u32 {
        self.remaining.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Admit one bounded disk call: refuse once the budget is spent, otherwise
    /// cap the call at `maximum` or what remains. The work actually performed is
    /// charged on completion with `charge`, so concurrent calls never exhaust
    /// the budget by reservation alone (a bulk delete fans out dozens of
    /// inspections per key); each call is still bounded by its own cap.
    pub(crate) fn admit(&self, maximum: u32) -> crate::disk::error::Result<u32> {
        match self.remaining() {
            0 => Err(crate::disk::error::DiskError::DeleteRecoveryWorkLimit),
            remaining => Ok(remaining.min(maximum)),
        }
    }

    /// Record the entries a bounded call visited (at least one per call).
    pub(crate) fn charge(&self, visited: u32) {
        use std::sync::atomic::Ordering;
        let _ = self.remaining.try_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
            Some(remaining.saturating_sub(visited.max(1)))
        });
    }
}

/// The byte-stream half of a sink writer.
pub type GetObjectSinkStream = Box<dyn tokio::io::AsyncWrite + Send + Sync + Unpin + 'static>;

/// The writer a [`GetObjectSink`] hands to the read pipeline: the byte stream
/// the decoder writes into, plus an optional [`ShardEmitter`] that takes whole
/// data shards out of registered arena memory instead (zero-copy emit). Both
/// halves must share one byte position: bytes written through the stream and
/// shards taken by the emitter arrive in request order.
pub struct GetObjectSinkWriter {
    stream: GetObjectSinkStream,
    emitter: Option<Box<dyn ShardEmitter>>,
}

impl GetObjectSinkWriter {
    pub fn new(stream: GetObjectSinkStream) -> Self {
        Self { stream, emitter: None }
    }

    pub fn with_emitter(stream: GetObjectSinkStream, emitter: Box<dyn ShardEmitter>) -> Self {
        Self {
            stream,
            emitter: Some(emitter),
        }
    }

    /// Splits the writer into its stream and its emitter.
    pub fn into_parts(self) -> (GetObjectSinkStream, Option<Box<dyn ShardEmitter>>) {
        (self.stream, self.emitter)
    }
}

impl std::fmt::Debug for GetObjectSinkWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GetObjectSinkWriter")
            .field("emitter", &self.emitter.is_some())
            .finish()
    }
}

impl tokio::io::AsyncWrite for GetObjectSinkWriter {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// Builds the writer for one segment of a fanned-out GET: `(offset, len)` are
/// relative to the start of the requested range, in bytes.
pub type GetObjectSinkSegmentFactory = Arc<dyn Fn(u64, u64) -> GetObjectSinkWriter + Send + Sync + 'static>;

/// A sink that can take the body as several concurrently produced segments
/// (each written at its own offset) instead of one sequential stream.
#[derive(Clone)]
pub struct GetObjectSinkSegments {
    pub factory: GetObjectSinkSegmentFactory,
    /// Upper bound on concurrent segments; below 2 the sink is sequential.
    pub max_segments: usize,
    /// Smallest segment worth its own producer (rounded up to whole erasure
    /// blocks); shorter requests stay sequential.
    pub min_segment_bytes: u64,
}

impl std::fmt::Debug for GetObjectSinkSegments {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GetObjectSinkSegments")
            .field("max_segments", &self.max_segments)
            .field("min_segment_bytes", &self.min_segment_bytes)
            .finish()
    }
}

#[derive(Default)]
struct GetObjectSinkInner {
    writer: Option<GetObjectSinkWriter>,
    segments: Option<GetObjectSinkSegments>,
    max_bytes: Option<u64>,
    taken: bool,
}

/// A one-shot destination handed to the GET read pipeline through
/// [`ObjectOptions::get_object_sink`]; the pipeline takes it exactly once,
/// either as the sequential writer or (when offered and worthwhile) as a set
/// of segment writers.
#[derive(Clone, Default)]
pub struct GetObjectSink {
    inner: Arc<std::sync::Mutex<GetObjectSinkInner>>,
}

impl GetObjectSink {
    pub fn new(writer: GetObjectSinkWriter) -> Self {
        Self {
            inner: Arc::new(std::sync::Mutex::new(GetObjectSinkInner {
                writer: Some(writer),
                segments: None,
                max_bytes: None,
                taken: false,
            })),
        }
    }

    /// A sink that also offers segmented delivery.
    pub fn with_segments(writer: GetObjectSinkWriter, segments: GetObjectSinkSegments) -> Self {
        Self {
            inner: Arc::new(std::sync::Mutex::new(GetObjectSinkInner {
                writer: Some(writer),
                segments: Some(segments),
                max_bytes: None,
                taken: false,
            })),
        }
    }

    /// Bounds the resolved response byte count accepted before the sink is taken.
    #[must_use]
    pub fn with_max_bytes(self, max_bytes: u64) -> Self {
        self.lock().max_bytes = Some(max_bytes);
        self
    }

    /// Maximum response byte count this sink can hold, when bounded.
    pub fn max_bytes(&self) -> Option<u64> {
        self.lock().max_bytes
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, GetObjectSinkInner> {
        self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Takes the sequential writer; `None` once the sink has been taken in
    /// either form (or was never set).
    pub fn take(&self) -> Option<GetObjectSinkWriter> {
        let mut inner = self.lock();
        if inner.taken {
            return None;
        }
        let writer = inner.writer.take()?;
        inner.taken = true;
        inner.segments = None;
        Some(writer)
    }

    /// The segment offer, without taking the sink.
    pub fn segments(&self) -> Option<GetObjectSinkSegments> {
        let inner = self.lock();
        if inner.taken { None } else { inner.segments.clone() }
    }

    /// Takes the sink in segmented form; `None` if no segments were offered
    /// or the sink was already taken.
    pub fn take_segments(&self) -> Option<GetObjectSinkSegments> {
        let mut inner = self.lock();
        if inner.taken {
            return None;
        }
        let segments = inner.segments.take()?;
        inner.taken = true;
        inner.writer = None;
        Some(segments)
    }

    /// Whether the pipeline took the sink (in either form).
    pub fn is_taken(&self) -> bool {
        self.lock().taken
    }
}

impl std::fmt::Debug for GetObjectSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let inner = self.lock();
        f.debug_struct("GetObjectSink")
            .field("taken", &inner.taken)
            .field("segments", &inner.segments)
            .finish()
    }
}

/// In-process identity check for a tagged replica version. Never persisted or sent over RPC.
#[derive(Clone)]
pub struct ReplicaTagRepairCondition {
    pub version_id: Uuid,
    pub etag: String,
}

/// A one-use Admin admission, held only by the native object commit owner.
pub type AdminUploadCommit = Arc<dyn Fn() -> futures::future::BoxFuture<'static, bool> + Send + Sync>;

#[derive(Default, Clone)]
pub struct ObjectOptions {
    /// Exclusive per-operation read resolver. Never persisted or sent over RPC.
    /// A present resolver failure never falls back to the store resolver.
    #[doc(hidden)]
    pub read_encryption_resolver: Option<Arc<dyn ObjectEncryptionResolver>>,
    /// Part copies retain source locks and cannot queue for capped upload staging.
    pub multipart_copy_source_locked: bool,
    /// Unique trusted allocation attempt for an authenticated Admin upload.
    /// Never populated from client metadata, headers or the wire.
    #[doc(hidden)]
    pub admin_multipart_allocation: Option<Uuid>,
    /// Prepare the exact initial FileInfo without issuing a physical write.
    /// The caller must persist it with the session before claiming disk slots.
    #[doc(hidden)]
    pub admin_multipart_preparation: Option<Arc<std::sync::OnceLock<String>>>,
    /// Final compare-and-set for the authenticated zero/single-part upload.
    /// Never inherited from user metadata or transported to peers.
    #[doc(hidden)]
    pub admin_upload_commit: Option<AdminUploadCommit>,
    /// Server-assigned attempt tied to an admitted write. The metadata marker
    /// alone is not authority to publish a receipt for a different operation.
    #[doc(hidden)]
    pub admin_publication_id: Option<Uuid>,
    #[doc(hidden)]
    pub delete_recovery_work_budget: Option<Arc<DeleteRecoveryWorkBudget>>,
    /// Shared only by the windows of one bulk-delete request.
    #[doc(hidden)]
    pub bulk_delete_io_budget: Option<Arc<BulkDeleteIoBudget>>,
    /// Caller-provided destination for a GET body: when set, the legacy
    /// duplex read pipeline writes the decoded bytes straight into this sink
    /// instead of a pipe the caller drains, and the returned reader only
    /// carries the producer's completion. Paths that do not stream through the
    /// pipeline (inline bodies, cache hits, the codec streaming reader) leave
    /// the sink untaken, and the caller must then consume the reader as usual.
    pub get_object_sink: Option<GetObjectSink>,
    // Use the maximum parity (N/2), used when saving server configuration files
    pub max_parity: bool,
    pub mod_time: Option<OffsetDateTime>,
    pub part_number: Option<usize>,

    /// Exact logical versions authorized under the recursive delete bucket write lock.
    /// An empty request plan must not dispatch any disk mutation. Never serialized.
    pub recursive_delete_targets: Option<Arc<[(String, Uuid)]>>,
    pub delete_prefix: bool,
    pub delete_prefix_object: bool,
    pub version_id: Option<String>,
    /// Lifecycle-only staged purge request checked under the object write lock.
    #[doc(hidden)]
    pub lifecycle_delete_all: Option<LifecycleDeleteAllRequest>,
    /// Policy observed by lifecycle evaluation, checked under the metadata
    /// transaction lock before logical deletion. Not persisted or sent over RPC.
    #[doc(hidden)]
    pub lifecycle_expiry_policy: Option<rustfs_lifecycle::ExpiryPolicySnapshot>,
    /// Object and matching attributes observed when current-version expiry was scheduled.
    #[doc(hidden)]
    pub hourly_expiry_target: Option<Arc<HourlyExpiryTarget>>,
    /// Source observed by a copy, required to match under the delete write lock.
    #[doc(hidden)]
    pub rename_source: Option<Arc<HourlyExpiryTarget>>,
    /// Swift expiration generation and `x-delete-at` observed before deletion.
    /// Rechecked under the object write lock; never serialized or logged.
    #[doc(hidden)]
    pub swift_expiration_target: Option<Arc<SwiftExpirationTarget>>,
    #[doc(hidden)]
    pub lifecycle_delete_all_journal: Option<Arc<parking_lot::Mutex<LifecycleDeleteAllJournalState>>>,
    /// Whole-operation authorization created only by consuming a validated
    /// v6 dispatch-manifest permit. Clones share the authorization, not the
    /// one-shot permit itself.
    #[doc(hidden)]
    pub tier_delete_dispatch_authorization:
        Option<crate::bucket::lifecycle::tier_delete_journal::TierDeleteDispatchAuthorization>,
    /// RustFS-only compare-and-set condition checked under the object write lock.
    pub expected_current_version_id: Option<String>,
    /// An internal single-delete precondition. Checked against the selected
    /// version under the object write lock, never populated from HTTP headers.
    pub expected_delete_revision: Option<[u8; 32]>,
    /// Persisted bucket incarnation observed before authorization.
    pub expected_bucket_incarnation_id: Option<Uuid>,
    /// Bucket incarnation that was admitted for an externally visible event.
    /// This is kept separate from the storage fence because recovered work may
    /// be allowed to commit while its notification provenance remains unknown.
    #[doc(hidden)]
    pub notification_bucket_incarnation_id: Option<Uuid>,
    pub no_lock: bool,
    /// Require complete participant observations for internal multipart size decisions.
    /// This transient flag is never derived from client input or stored on disk.
    #[doc(hidden)]
    pub strict_multipart_part_sizes: bool,
    /// Expected logical bytes in the selected parts. Only applies to completion and its retries.
    pub expected_multipart_object_size: Option<i64>,
    /// Explicit checksum type on a completion, retained for retries after staging is gone.
    pub expected_multipart_checksum_type: Option<String>,
    /// A genuine target write guard; loss fences alone do not authorize a borrowed write.
    #[doc(hidden)]
    pub write_lock_context: Option<WriteLockContext>,
    /// In-process delete ownership for late filesystem completion. Never
    /// serialized or copied into object metadata.
    #[doc(hidden)]
    pub delete_mutation_owner: Option<Arc<dyn Send + Sync>>,
    /// Pool-local generations for admitted current-object conditional actions.
    /// Ordinary actions execute in a separate phase without this transient map.
    /// This must never be populated from client metadata.
    #[doc(hidden)]
    pub conditional_delete_generations: Option<Arc<HashMap<String, crate::disk::CurrentDeleteGeneration>>>,
    /// Internal read-only inspection must not enqueue metadata or payload repairs.
    pub suppress_read_repair: bool,
    /// Control-plane writers that immediately read or CAS the same namespace
    /// key use TailDrained without changing namespace lock ownership.
    #[doc(hidden)]
    pub write_completion: WriteCompletion,
    /// True when an upper layer already holds the object read lock before
    /// forwarding a no_lock read to the set layer.
    pub metadata_cache_safe: bool,
    /// Read-quorum proof captured from the live distributed namespace guard.
    /// This transient value is never serialized or persisted.
    #[doc(hidden)]
    pub metadata_cache_fence_proof: Option<Arc<rustfs_lock::CacheFenceProof>>,

    pub versioned: bool,
    pub version_suspended: bool,
    pub incl_free_versions: bool,

    pub skip_decommissioned: bool,
    pub skip_rebalancing: bool,
    pub skip_free_version: bool,

    /// Storage-owned, per-request hand-off for committed tier free-version
    /// cleanup work. The outer delete wrapper installs and drains it; clones
    /// below that boundary share the same opaque sink.
    #[doc(hidden)]
    pub tier_free_version_receipt_sink: Option<TierFreeVersionReceiptSink>,

    /// Cooperative cancellation for an owned PutObject before authoritative
    /// rename begins. Storage ignores it after entering the durable commit.
    #[doc(hidden)]
    pub put_object_cancellation: Option<tokio_util::sync::CancellationToken>,

    /// Storage-owned scanner publication capability. This field is an
    /// in-memory hand-off only; it is never copied into object metadata.
    #[doc(hidden)]
    pub scanner_publication_commit_scope: Option<ScannerPublicationCommitScope>,

    pub data_movement: bool,
    pub raw_data_movement_read: bool,
    /// In-memory source manifest for preserving distinct or missing ETags.
    /// Only the storage mover can construct this context.
    #[doc(hidden)]
    pub data_movement_part_etags: Option<crate::data_movement::DataMovementPartEtags>,
    /// Data-movement source cleanup only: transitioned source versions whose
    /// committed target copy now references their remote object. Deleting one
    /// of them appends no tier free version. Storage-owned; callers outside
    /// `ecstore` must leave it unset.
    #[doc(hidden)]
    pub data_movement_transferred_tier_versions: Option<crate::data_movement::TransferredTierVersions>,
    /// Marks the physical copy-back write of a RestoreObject operation. This
    /// is in-memory request context and must not be copied into object metadata.
    #[doc(hidden)]
    pub restore_copyback: bool,
    /// Internal, in-memory protection context. Never populated from S3 metadata.
    /// None selects the rollout default only for a new write, not for a rewrite.
    #[doc(hidden)]
    pub shard_integrity_write_mode: Option<ShardIntegrityWriteMode>,
    /// Durable reservation identity carried only by decommission writes. Other
    /// data-movement users, including rebalance, leave it unset. Keep this
    /// context boxed because `ObjectOptions` is passed by value through deep
    /// storage futures.
    #[doc(hidden)]
    pub decommission_capacity: Option<Box<DecommissionCapacityOptions>>,
    /// Materialize the data-movement per-part checksum sidecar for APIs that
    /// return part checksums. Ordinary object reads leave it encoded.
    pub include_part_checksums: bool,
    pub src_pool_idx: usize,
    pub user_defined: HashMap<String, String>,
    pub preserve_etag: Option<String>,
    pub metadata_chg: bool,
    pub http_preconditions: Option<HTTPPreconditions>,
    /// Buffered IAM imports must observe a create conflict under the commit lock.
    /// An unlocked preflight can see a provisional record that later rolls back.
    #[doc(hidden)]
    pub iam_migration_create: bool,
    /// Internal create-only writes may also preserve an acknowledged deletion.
    /// Evaluated with `http_preconditions` under the namespace commit lock.
    pub preserve_delete_marker: bool,

    pub delete_replication: Option<ReplicationState>,
    pub delete_replication_config_snapshot: Option<Arc<DeleteReplicationConfigSnapshot>>,
    pub namespace_lock_fence: Option<NamespaceLockFence>,
    /// Proves an upper layer holds the bucket lifecycle sentinel. A separate
    /// fence avoids recursively acquiring the read lock behind a queued writer.
    pub bucket_lifecycle_lock_fence: Option<NamespaceLockFence>,
    /// Retains the actual lifecycle guard for an owned object or multipart
    /// commit. A lock-loss fence alone does not keep a cancelled caller's lock
    /// alive. The owner also retains the continuous incarnation-validation
    /// coverage.
    pub bucket_lifecycle_lock_owner: Option<Arc<crate::store::BucketIncarnationFenceGuard>>,
    pub replication_request: bool,
    /// True when the inbound request carried the
    /// `{x-rustfs-,x-minio-}source-proxy-request` header family with the
    /// value "true": the request was already proxied by a replication peer,
    /// so this server must not proxy a local miss onward (anti-loop,
    /// MinIO-compatible). The header only disables proxying — it grants no
    /// capability — so no authorization gate is required to honor it.
    pub proxy_request: bool,
    /// True when the `source-proxy-request` header family was present at
    /// all, regardless of value (MinIO's `ProxyHeaderSet`). A replication
    /// peer sends `source-proxy-request: false` on its worker convergence
    /// HEADs precisely so the receiver answers locally instead of proxying
    /// back — otherwise a proxied 404->200 echo makes the worker believe the
    /// object already converged and it never replicates it.
    pub proxy_header_set: bool,
    /// Source-cluster LWW timestamps carried by an authorized replication
    /// request; None when the source never modified the category. Only the
    /// replication-authorized options builders may set these.
    pub replication_tagging_timestamp: Option<OffsetDateTime>,
    /// Restricts the metadata-only repair operation to a confirmed replica.
    /// Must come from the authorized replica tag repair handler.
    pub replica_tag_repair: Option<ReplicaTagRepairCondition>,
    /// Optional compare-and-swap guard for a local, authorized tag edit.
    pub expected_tag_revision: Option<[u8; 32]>,
    /// Compare the authorized object and Object Lock state under the metadata write lock.
    pub expected_protection_revision: Option<[u8; 32]>,
    /// True when `CopyObject` carried `x-amz-tagging-directive: REPLACE`, so an
    /// in-place copy rotates `TAG_REVISION_SUFFIX` even when the resulting tag
    /// string equals the previous tag string (identical tags or repeated clear).
    pub replace_object_tags: bool,
    /// In-process only. A matching target payload and bucket incarnation are required before mutation.
    pub audited_replica_repair: Option<Arc<crate::bucket::replication::LegacyReplicaRepairEvidence>>,
    pub replication_retention_timestamp: Option<OffsetDateTime>,
    pub replication_legalhold_timestamp: Option<OffsetDateTime>,
    /// Authorized SSE-C replication passthrough: the body is already
    /// ciphertext, so the write path must not encrypt or compress it and
    /// stores the restored encryption metadata verbatim. Only the
    /// replication-authorized options builders may set this.
    pub preserve_ciphertext: bool,
    pub delete_marker: bool,
    /// An authorized replication DELETE that names the delete marker to
    /// create through the source-version headers and carries no `versionId`
    /// query. Only a marker creation has this shape: a version purge
    /// addresses the version in the query. A marker that is already present
    /// is therefore kept, so a re-delivered creation stays a creation.
    ///
    /// A request that carries both the query and the delete-marker header is
    /// not covered: that shape is also used to purge a marker version, so it
    /// keeps removing a marker that is present.
    pub replica_delete_marker_create: bool,
    pub synthetic_version_id: bool,

    pub transition: TransitionOptions,
    pub expiration: ExpirationOptions,
    pub lifecycle_audit_event: LcAuditEvent,

    /// In-process request gate evaluated on authoritative completion metadata.
    /// Not persisted or sent over RPC. The trait deliberately has no Debug bound:
    /// implementations may own customer encryption keys.
    #[doc(hidden)]
    pub multipart_completion_authorization:
        Option<Arc<dyn crate::storage_api_contracts::multipart::MultipartCompletionAuthorization<Error = Error>>>,
    /// In-process authorization against the selected upload, while Abort holds its write lock.
    #[doc(hidden)]
    pub multipart_abort_authorization:
        Option<Arc<dyn crate::storage_api_contracts::multipart::MultipartAbortAuthorization<Error = Error>>>,
    pub eval_metadata: Option<HashMap<String, String>>,
    /// Internal compare-and-set condition for replication workers publishing
    /// terminal status after remote I/O. Storage validates it while holding
    /// the object write lock so an older worker cannot overwrite a newer
    /// mutation's PENDING state. Keep the condition boxed because
    /// `ObjectOptions` is passed by value through deep storage futures.
    #[doc(hidden)]
    pub replication_status_writeback: Option<Box<ReplicationStatusWritebackCondition>>,
    pub object_lock_retention: Option<ObjectLockRetentionOptions>,
    pub object_lock_delete: Option<crate::storage_api_contracts::object::ObjectLockDeleteOptions>,
    /// Authoritative bucket Object Lock snapshot installed inside `ECStore`
    /// before a destructive commit reaches the set layer.
    pub object_lock_config_snapshot: Option<Arc<ObjectLockConfigSnapshot>>,
    /// ECStore single PUTs acquire their destructive-write configuration guards
    /// only after staging the client body. External lock owners supply a snapshot.
    #[doc(hidden)]
    pub defer_put_object_lock_snapshot: bool,

    pub want_checksum: Option<Checksum>,
    pub skip_verify_bitrot: bool,
    pub capacity_scope_token: Option<Uuid>,
    /// Server-derived bucket-quota snapshot for commit-boundary admission.
    pub quota_admission: Option<QuotaAdmission>,
    /// Storage-owned journal writer used by the atomic delete path. This is
    /// populated only by the `ECStore` wrapper that holds the namespace locks.
    pub tier_delete_journal_api: Option<Arc<crate::store::ECStore>>,
    /// Internal staged-mutation admission supplied by `ECStore`; each local
    /// publish is fenced namespace-first and then by decommission capacity.
    #[doc(hidden)]
    pub decommission_capacity_admission: Option<Arc<crate::store::ECStore>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct ReplicationWritebackStateExpectation {
    /// Per-target replication statuses that were stored before the attempt.
    pub(crate) target_statuses: HashMap<String, ReplicationStatusType>,
    /// Pre-attempt resync stamp for each target whose stamp the writeback sets.
    /// `None` means the stamp was absent.
    pub(crate) resync_stamps: HashMap<String, Option<String>>,
    /// Pre-attempt target version ledger value for each target whose ledger
    /// the writeback sets. `None` means the ledger entry was absent.
    pub(crate) target_version_ledger: HashMap<String, Option<String>>,
    /// Pre-attempt expired-retention rejection value for each target whose
    /// rejection the writeback sets. `None` means the entry was absent.
    pub(crate) expired_retention_rejections: HashMap<String, Option<String>>,
    /// The targets the bucket owes replication now, `None` when that is not
    /// known (see [`merge_replication_target_statuses`]).
    pub(crate) owed_targets: Option<HashSet<String>>,
}

/// What a writeback leaves on a version; see [`merge_replication_target_statuses`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct MergedTargetStatuses {
    /// The per-target statuses that the version records afterwards.
    pub(crate) statuses: HashMap<String, ReplicationStatusType>,
    /// The targets whose result is superseded (see
    /// [`replication_result_superseded`]), whether or not they keep a status.
    /// None of the stamps of such a result is written.
    pub(crate) superseded: HashSet<String>,
}

/// A stamp that a replication result writes for a target beside its status:
/// the resync stamp, the version id the target assigned, or the expired-
/// retention rejection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum ReplicationStamp<'a> {
    #[default]
    Absent,
    Value(&'a str),
    /// The version's aliases disagree, or nothing says what the stamp was when
    /// the attempt started. It never matches.
    Unknown,
}

/// One value of a target as the version records it now, as it recorded it when
/// the attempt started, and as the result writes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReplicationTargetValue<T> {
    pub(crate) current: T,
    pub(crate) expected: T,
    pub(crate) result: T,
}

/// Whether the version records something for a target that is newer than the
/// result an attempt is about to write for it.
///
/// That is the case when, for the target, the version records now
///
/// - a status that is neither the one it recorded when the attempt started nor
///   the result's. A result without a status for the target expects the status
///   to be unchanged. A status that is gone is not newer: the target was given
///   up, and whether it gets one back is for [`merge_replication_target_statuses`]
///   to decide.
/// - for any stamp the result writes, a value that is neither the expected one
///   nor the result's. A stamp that is gone is newer, and so is one whose
///   current or expected value is unknown.
///
/// Stamps that the result does not write are not compared. A status and the
/// stamps written with it belong together, so a superseded result writes none
/// of its stamps for the target, whatever becomes of its status.
pub(crate) fn replication_result_superseded<'a>(
    status: ReplicationTargetValue<Option<&ReplicationStatusType>>,
    written_stamps: impl IntoIterator<Item = ReplicationTargetValue<ReplicationStamp<'a>>>,
) -> bool {
    let newer_status = status
        .current
        .is_some_and(|current| Some(current) != status.expected && Some(current) != status.result);
    newer_status
        || written_stamps.into_iter().any(|stamp| {
            let unchanged = stamp.current == stamp.expected && stamp.current != ReplicationStamp::Unknown;
            let written = matches!(stamp.result, ReplicationStamp::Value(_)) && stamp.current == stamp.result;
            !unchanged && !written
        })
}

/// Merge the result of a replication attempt into the per-target statuses of
/// the version.
///
/// `current` is what the version records now, `expected` what it recorded when
/// the attempt started, `next` what the attempt wants to record, `stamps` the
/// stamps it writes for each target, and `owed` the targets the bucket owes
/// replication now, if that could be read. Every target is decided on its own,
/// whatever becomes of the others:
///
/// - A target whose result is superseded (see [`replication_result_superseded`])
///   keeps the status the version records, if any; a stamp alone settles
///   nothing, so a target without a status is decided as below.
/// - One that is known not to be owed is left out: it neither gets a result nor
///   keeps its status.
/// - in `current` and `next`: `next` is recorded.
/// - in `current` only: the attempt left the target out because the bucket had
///   given it up, or never knew it. Its rule may have been restored, so its
///   status stays.
/// - in `next` only: recorded, unless the version recorded the target when the
///   attempt started. Then another writeback has given it up since, and only a
///   target known to be owed again is put back.
///
/// The last status is never dropped: a version written back without one would
/// look as if it had never been replicated. Where the targets that are not owed
/// are the only ones with a status, they keep it and take their results.
pub(crate) fn merge_replication_target_statuses<'a>(
    current: &HashMap<String, ReplicationStatusType>,
    expected: &HashMap<String, ReplicationStatusType>,
    next: &HashMap<String, ReplicationStatusType>,
    stamps: &HashMap<&str, Vec<ReplicationTargetValue<ReplicationStamp<'a>>>>,
    owed: Option<&HashSet<String>>,
) -> MergedTargetStatuses {
    let given_up = |arn: &str| owed.is_some_and(|owed| !owed.contains(arn));
    let superseded: HashSet<String> = next
        .keys()
        .map(String::as_str)
        .chain(stamps.keys().copied())
        .filter(|arn| {
            let status = ReplicationTargetValue {
                current: current.get(*arn),
                expected: expected.get(*arn),
                result: next.get(*arn),
            };
            replication_result_superseded(status, stamps.get(arn).into_iter().flatten().copied())
        })
        .map(str::to_owned)
        .collect();
    let settled: Vec<(&String, &ReplicationStatusType)> = current
        .iter()
        .map(|(arn, status)| match next.get(arn) {
            Some(result) if !superseded.contains(arn) => (arn, result),
            _ => (arn, status),
        })
        .collect();
    let mut statuses: HashMap<String, ReplicationStatusType> = settled
        .iter()
        .filter(|(arn, _)| !given_up(arn))
        .map(|(arn, status)| ((*arn).clone(), (*status).clone()))
        .collect();
    for (arn, result) in next {
        if !given_up(arn)
            && !current.contains_key(arn)
            && (!expected.contains_key(arn) || owed.is_some_and(|owed| owed.contains(arn)))
        {
            statuses.insert(arn.clone(), result.clone());
        }
    }
    if statuses.is_empty() {
        statuses = settled
            .into_iter()
            .map(|(arn, status)| (arn.clone(), status.clone()))
            .collect();
    }
    MergedTargetStatuses { statuses, superseded }
}

#[derive(Clone, Debug, Default)]
#[doc(hidden)]
pub struct ReplicationStatusWritebackCondition {
    pub(crate) expected_generation: ReplicationGenerationSnapshot,
    pub(crate) mode: ReplicationStatusWritebackMode,
    /// When set, the result for a target is superseded if a same-generation
    /// commit changed its status or a stamp that it is about to overwrite, and
    /// the writeback is rejected if nothing else of it is left to record. The
    /// target statuses are those of exactly the targets `expected_generation`
    /// covers.
    pub(crate) expected_state: Option<ReplicationWritebackStateExpectation>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[doc(hidden)]
pub enum ReplicationStatusWritebackMode {
    #[default]
    Update,
    ValidateOnly,
}

impl ObjectOptions {
    pub(crate) fn ensure_delete_recovery_work_budget(&mut self) {
        self.delete_recovery_work_budget
            .get_or_insert_with(|| Arc::new(DeleteRecoveryWorkBudget::default()));
    }

    pub(crate) fn shard_integrity_write_enabled(&self) -> bool {
        fn read_env() -> bool {
            rustfs_utils::get_env_bool(rustfs_config::ENV_SHARD_INTEGRITY_WRITE, rustfs_config::DEFAULT_SHARD_INTEGRITY_WRITE)
                && rustfs_utils::get_env_bool(
                    rustfs_config::ENV_SHARD_INTEGRITY_FLEET_CONFIRMED,
                    rustfs_config::DEFAULT_SHARD_INTEGRITY_FLEET_CONFIRMED,
                )
        }
        match self.shard_integrity_write_mode {
            Some(ShardIntegrityWriteMode::Protected) => true,
            Some(ShardIntegrityWriteMode::Legacy) => false,
            None if self.data_movement => false,
            None => {
                #[cfg(test)]
                {
                    read_env()
                }
                #[cfg(not(test))]
                {
                    static ENABLED: std::sync::LazyLock<bool> = std::sync::LazyLock::new(read_env);
                    *ENABLED
                }
            }
        }
    }

    pub(crate) fn inherit_shard_integrity(&mut self, source: &ObjectInfo) {
        self.shard_integrity_write_mode = Some(source.shard_integrity_write_mode());
    }

    /// Internal record writes drain rename fan-out at maximum parity. Callers
    /// retain responsibility for locks, commit guards and ETag validation.
    pub(crate) fn conditional_record_write(http_preconditions: HTTPPreconditions) -> Self {
        Self {
            max_parity: true,
            write_completion: WriteCompletion::TailDrained,
            http_preconditions: Some(http_preconditions),
            ..Default::default()
        }
    }

    pub(crate) fn record_write_if_absent() -> Self {
        Self::conditional_record_write(HTTPPreconditions {
            if_none_match: Some("*".to_owned()),
            ..Default::default()
        })
    }

    pub(crate) fn record_write_if_match(etag: String) -> Self {
        Self::conditional_record_write(HTTPPreconditions {
            if_match: Some(etag),
            ..Default::default()
        })
    }

    pub(crate) fn with_capacity_expected_data_bytes(expected_data_bytes: Option<usize>) -> Self {
        Self {
            decommission_capacity: expected_data_bytes.map(|expected_data_bytes| {
                Box::new(DecommissionCapacityOptions {
                    expected_data_bytes: Some(expected_data_bytes),
                    ..Default::default()
                })
            }),
            ..Default::default()
        }
    }

    pub(crate) fn capacity_expected_data_bytes(&self) -> Option<usize> {
        self.decommission_capacity
            .as_deref()
            .and_then(|capacity| capacity.expected_data_bytes)
    }

    pub(crate) fn has_decommission_capacity_reservation(&self) -> bool {
        self.decommission_capacity
            .as_deref()
            .is_some_and(|capacity| capacity.operation_id.is_some())
    }
}

impl std::fmt::Debug for ObjectOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectOptions")
            .field("read_encryption_resolver", &self.read_encryption_resolver.is_some())
            .field("max_parity", &self.max_parity)
            .field("mod_time", &self.mod_time)
            .field("part_number", &self.part_number)
            .field("delete_prefix", &self.delete_prefix)
            .field("delete_prefix_object", &self.delete_prefix_object)
            .field("version_id", &self.version_id.is_some())
            .field("lifecycle_delete_all", &self.lifecycle_delete_all.is_some())
            .field("swift_expiration_target", &self.swift_expiration_target.is_some())
            .field("lifecycle_delete_all_journal", &self.lifecycle_delete_all_journal.is_some())
            .field("tier_delete_dispatch_authorization", &self.tier_delete_dispatch_authorization.is_some())
            .field("expected_current_version_id", &self.expected_current_version_id.is_some())
            .field("expected_bucket_incarnation_id", &self.expected_bucket_incarnation_id)
            .field("no_lock", &self.no_lock)
            .field("metadata_cache_safe", &self.metadata_cache_safe)
            .field("metadata_cache_fence_proof", &self.metadata_cache_fence_proof.is_some())
            .field("versioned", &self.versioned)
            .field("version_suspended", &self.version_suspended)
            .field("incl_free_versions", &self.incl_free_versions)
            .field("skip_decommissioned", &self.skip_decommissioned)
            .field("skip_rebalancing", &self.skip_rebalancing)
            .field("skip_free_version", &self.skip_free_version)
            .field("tier_free_version_receipt_sink", &self.tier_free_version_receipt_sink)
            .field("put_object_cancellation", &self.put_object_cancellation.is_some())
            .field("scanner_publication_commit_scope", &self.scanner_publication_commit_scope)
            .field("data_movement", &self.data_movement)
            .field("raw_data_movement_read", &self.raw_data_movement_read)
            .field("data_movement_transferred_tier_versions", &self.data_movement_transferred_tier_versions)
            .field("include_part_checksums", &self.include_part_checksums)
            .field("src_pool_idx", &self.src_pool_idx)
            .field("user_defined_count", &self.user_defined.len())
            .field("preserve_etag", &self.preserve_etag.is_some())
            .field("metadata_chg", &self.metadata_chg)
            .field("http_preconditions", &self.http_preconditions.is_some())
            .field("delete_replication", &self.delete_replication.is_some())
            .field("delete_replication_config_snapshot", &self.delete_replication_config_snapshot)
            .field("delete_mutation_owner", &self.delete_mutation_owner.is_some())
            .field("conditional_delete_generations", &self.conditional_delete_generations.is_some())
            .field("namespace_lock_fence", &self.namespace_lock_fence.is_some())
            .field("bucket_lifecycle_lock_fence", &self.bucket_lifecycle_lock_fence.is_some())
            .field("bucket_lifecycle_lock_owner", &self.bucket_lifecycle_lock_owner.is_some())
            .field("replication_request", &self.replication_request)
            .field("proxy_request", &self.proxy_request)
            .field("proxy_header_set", &self.proxy_header_set)
            .field("replication_tagging_timestamp", &self.replication_tagging_timestamp)
            .field("replication_retention_timestamp", &self.replication_retention_timestamp)
            .field("replication_legalhold_timestamp", &self.replication_legalhold_timestamp)
            .field("preserve_ciphertext", &self.preserve_ciphertext)
            .field("delete_marker", &self.delete_marker)
            .field("replica_delete_marker_create", &self.replica_delete_marker_create)
            .field("synthetic_version_id", &self.synthetic_version_id)
            .field(
                "transition",
                &(self.data_movement
                    || !self.transition.status.is_empty()
                    || !self.transition.tier.is_empty()
                    || self.transition.expected_data_dir.is_some()),
            )
            .field("expiration", &self.expiration)
            .field(
                "lifecycle_audit_event",
                &(!self.lifecycle_audit_event.event.rule_id.is_empty()
                    || !self.lifecycle_audit_event.event.storage_class.is_empty()),
            )
            .field("eval_metadata_count", &self.eval_metadata.as_ref().map(HashMap::len))
            .field("replication_status_writeback", &self.replication_status_writeback.is_some())
            .field("object_lock_retention", &self.object_lock_retention.is_some())
            .field("object_lock_delete", &self.object_lock_delete)
            .field("object_lock_config_snapshot", &self.object_lock_config_snapshot.is_some())
            .field("want_checksum", &self.want_checksum)
            .field("skip_verify_bitrot", &self.skip_verify_bitrot)
            .field("capacity_scope_token", &self.capacity_scope_token)
            .field("quota_admission", &self.quota_admission)
            .field("tier_delete_journal_api", &self.tier_delete_journal_api.is_some())
            .finish()
    }
}

/// Transient scanner-only carrier for target-side publication lease tokens.
/// SetDisks consumes and removes this key before constructing durable
/// FileInfo metadata; it must never appear in an S3-visible object.
pub const SCANNER_PUBLICATION_LEASE_FENCE_METADATA_KEY: &str = "x-rustfs-internal-scanner-publication-lease-fence-v1";

impl ObjectOptions {
    /// Create a new ObjectOptions with modified no_lock field.
    pub fn with_no_lock(&self, no_lock: bool) -> Self {
        let mut opts = self.clone();
        opts.no_lock = no_lock;
        opts
    }

    /// Create commit options from base options (optimized clone).
    pub fn as_commit_opts(&self) -> Self {
        let mut opts = self.clone();
        opts.no_lock = true;
        opts.metadata_cache_safe = false;
        opts.metadata_cache_fence_proof = None;
        opts.include_part_checksums = true;
        opts
    }

    /// Create read options with include_part_checksums enabled.
    pub fn as_read_opts(&self) -> Self {
        let mut opts = self.clone();
        opts.include_part_checksums = true;
        opts
    }

    pub fn set_quota_admission(&mut self, current_usage: u64, quota_limit: u64) -> bool {
        self.quota_admission = (current_usage <= quota_limit).then_some(QuotaAdmission {
            current_usage,
            quota_limit,
        });
        self.quota_admission.is_some()
    }

    pub(crate) fn should_preflight_put(&self) -> bool {
        self.http_preconditions.is_some() && !self.iam_migration_create
    }

    pub(crate) fn overwrites_existing_version(&self) -> bool {
        self.version_id.is_some() || !self.versioned || self.version_suspended
    }

    /// Version slot replaced by a PUT. A fresh named version has no predecessor.
    pub(crate) fn replaced_version_id(&self) -> crate::error::Result<Option<Uuid>> {
        if let Some(id) = self.version_id.as_deref() {
            return Ok(Some(Uuid::parse_str(id)?));
        }
        Ok(self.overwrites_existing_version().then(Uuid::nil))
    }

    #[doc(hidden)]
    pub fn add_namespace_lock_lost_signal(&mut self, signal: Arc<rustfs_lock::distributed_lock::LockLostSignal>) {
        #[cfg(test)]
        let test_fence = NAMESPACE_LOCK_SIGNAL_TEST_FENCES
            .get_or_init(|| std::sync::Mutex::new(Vec::new()))
            .lock()
            .expect("namespace lock signal test fence should not be poisoned")
            .iter()
            .find(|(key, _)| *key == Arc::as_ptr(&signal) as usize)
            .map(|(_, fence)| fence.clone());
        self.namespace_lock_fence
            .get_or_insert_with(NamespaceLockFence::new)
            .add_signal(signal);
        #[cfg(test)]
        if let Some(test_fence) = test_fence {
            self.namespace_lock_fence
                .get_or_insert_with(NamespaceLockFence::new)
                .extend(&test_fence);
        }
    }

    pub(crate) fn ensure_namespace_lock_fence(&mut self) {
        self.namespace_lock_fence.get_or_insert_with(NamespaceLockFence::new);
    }

    #[cfg(test)]
    pub(crate) fn add_namespace_lock_fence(&mut self, fence: &NamespaceLockFence) {
        self.namespace_lock_fence
            .get_or_insert_with(NamespaceLockFence::new)
            .extend(fence);
    }

    pub(crate) fn ensure_lifecycle_delete_all_journal(&mut self) {
        self.lifecycle_delete_all_journal
            .get_or_insert_with(|| Arc::new(parking_lot::Mutex::new(LifecycleDeleteAllJournalState::default())));
    }

    pub(crate) fn lifecycle_delete_all_journal(&self) -> Option<&Arc<parking_lot::Mutex<LifecycleDeleteAllJournalState>>> {
        self.lifecycle_delete_all_journal.as_ref()
    }

    pub fn add_namespace_lock_guard(&mut self, guard: &rustfs_lock::NamespaceLockGuard) {
        if let Some(signal) = guard.lock_lost_signal() {
            self.add_namespace_lock_lost_signal(signal);
        }
    }

    pub(crate) fn add_metadata_cache_read_guard(&mut self, guard: &rustfs_lock::NamespaceLockGuard) {
        self.add_namespace_lock_guard(guard);
        self.metadata_cache_fence_proof = guard.cache_fence_proof().cloned().map(Arc::new);
    }

    pub fn add_bucket_lifecycle_lock_guard(&mut self, guard: &rustfs_lock::NamespaceLockGuard) {
        let fence = self.bucket_lifecycle_lock_fence.get_or_insert_with(NamespaceLockFence::new);
        if let Some(signal) = guard.lock_lost_signal() {
            fence.add_signal(signal);
        }
    }

    pub fn set_delete_replication_state(&mut self, dsc: ReplicateDecision) {
        let mut rs = ReplicationState {
            replicate_decision_str: dsc.to_string(),
            ..Default::default()
        };
        if self.version_id.is_none() {
            rs.replication_status_internal = dsc.pending_status();
            rs.targets = replication_statuses_map(rs.replication_status_internal.as_deref().unwrap_or_default());
        } else {
            rs.version_purge_status_internal = dsc.pending_status();
            rs.purge_targets = version_purge_statuses_map(rs.version_purge_status_internal.as_deref().unwrap_or_default());
        }

        self.delete_replication = Some(rs)
    }

    pub fn set_replica_status(&mut self, status: ReplicationStatusType) {
        if let Some(rs) = self.delete_replication.as_mut() {
            rs.replica_status = status;
            rs.replica_timestamp = Some(OffsetDateTime::now_utc());
        } else {
            self.delete_replication = Some(ReplicationState {
                replica_status: status,
                replica_timestamp: Some(OffsetDateTime::now_utc()),
                ..Default::default()
            });
        }
    }

    pub fn version_purge_status(&self) -> VersionPurgeStatusType {
        self.delete_replication
            .as_ref()
            .map(|v| v.composite_version_purge_status())
            .unwrap_or(VersionPurgeStatusType::Empty)
    }

    pub fn delete_marker_replication_status(&self) -> ReplicationStatusType {
        self.delete_replication
            .as_ref()
            .map(|v| v.composite_replication_status())
            .unwrap_or(ReplicationStatusType::Empty)
    }

    pub(crate) fn is_inbound_multipart_replica(&self) -> bool {
        self.replication_request || self.delete_marker_replication_status() == ReplicationStatusType::Replica
    }

    pub fn put_replication_state(&self) -> ReplicationState {
        self.put_replication_state_ref().into_owned()
    }

    pub(crate) fn put_replication_state_ref(&self) -> Cow<'_, ReplicationState> {
        if let Some(state) = self
            .delete_replication
            .as_ref()
            .filter(|state| !state.replica_status.is_empty())
        {
            return Cow::Borrowed(state);
        }

        let rs = match rustfs_utils::http::get_str(&self.user_defined, rustfs_utils::http::SUFFIX_REPLICATION_STATUS) {
            Some(v) => v,
            None => return Cow::Owned(ReplicationState::default()),
        };

        Cow::Owned(ReplicationState {
            replication_status_internal: Some(rs.to_string()),
            targets: replication_statuses_map(rs.as_str()),
            ..Default::default()
        })
    }

    pub fn precondition_check(&self, obj_info: &ObjectInfo) -> Result<()> {
        let requested_part = self.part_number.and_then(|part_number| {
            if part_number > 1 && !obj_info.parts.is_empty() {
                Some(ObjectPreconditionPart {
                    number: part_number,
                    exists: obj_info.parts.iter().any(|pi| pi.number == part_number),
                })
            } else {
                None
            }
        });
        let state = ObjectPreconditionState {
            etag: obj_info.etag.as_deref(),
            mod_time: obj_info.mod_time,
            requested_part,
        };

        state.check(self.http_preconditions.as_ref()).map_err(|err| match err {
            ObjectPreconditionError::InvalidPartNumber(part_number) => Error::InvalidPartNumber(part_number),
            ObjectPreconditionError::NotModified => Error::NotModified,
            ObjectPreconditionError::PreconditionFailed => Error::PreconditionFailed,
        })
    }
}

fn replication_snapshot_internal_value(
    metadata: &HashMap<String, String>,
    suffix: &str,
) -> std::result::Result<Option<String>, ()> {
    match rustfs_utils::http::get_consistent_str(metadata, suffix) {
        Some(value) => Ok(Some(value.to_string())),
        None if rustfs_utils::http::contains_key_str(metadata, suffix) => Err(()),
        None => Ok(None),
    }
}

fn update_replication_fingerprint_bytes(hasher: &mut Sha256, value: &[u8]) {
    let len = u64::try_from(value.len()).unwrap_or(u64::MAX);
    hasher.update(len.to_le_bytes());
    hasher.update(value);
}

fn update_replication_fingerprint_optional_str(hasher: &mut Sha256, value: Option<&str>) {
    if let Some(value) = value {
        hasher.update([1]);
        update_replication_fingerprint_bytes(hasher, value.as_bytes());
    } else {
        hasher.update([0]);
    }
}

static EMPTY_USER_DEFINED: std::sync::LazyLock<Arc<HashMap<String, String>>> =
    std::sync::LazyLock::new(|| Arc::new(HashMap::new()));
static EMPTY_USER_TAGS: std::sync::LazyLock<Arc<String>> = std::sync::LazyLock::new(|| Arc::new(String::new()));
static EMPTY_PARTS: std::sync::LazyLock<Arc<Vec<ObjectPartInfo>>> = std::sync::LazyLock::new(|| Arc::new(Vec::new()));

#[inline]
fn empty_user_defined() -> Arc<HashMap<String, String>> {
    Arc::clone(&EMPTY_USER_DEFINED)
}

#[inline]
fn empty_user_tags() -> Arc<String> {
    Arc::clone(&EMPTY_USER_TAGS)
}

#[inline]
fn empty_parts() -> Arc<Vec<ObjectPartInfo>> {
    Arc::clone(&EMPTY_PARTS)
}

#[derive(Debug)]
pub struct ObjectInfo {
    pub bucket: String,
    pub name: String,
    pub storage_class: Option<String>,
    pub mod_time: Option<OffsetDateTime>,
    pub size: i64,
    // Actual size is the real size of the object uploaded by client.
    pub actual_size: i64,
    pub is_dir: bool,
    pub user_defined: Arc<HashMap<String, String>>,
    pub parity_blocks: usize,
    pub data_blocks: usize,
    pub version_id: Option<Uuid>,
    /// xl.meta directory UUID for this version, regenerated on every body write.
    /// A write-unique token: the object data cache keys on it so an overwrite
    /// cannot be served the previous body under an MD5 collision (backlog#1111).
    pub data_dir: Option<Uuid>,
    pub delete_marker: bool,
    pub transitioned_object: TransitionedObject,
    pub transition_version_state: rustfs_filemeta::TransitionVersionState,
    pub restore_ongoing: bool,
    pub restore_expires: Option<OffsetDateTime>,
    pub user_tags: Arc<String>,
    /// A legacy DELETE stores an empty tag field. An untouched object has none.
    pub explicit_tag_clear: bool,
    pub parts: Arc<Vec<ObjectPartInfo>>,
    pub is_latest: bool,
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    pub expires: Option<OffsetDateTime>,
    pub num_versions: usize,
    pub successor_mod_time: Option<OffsetDateTime>,
    pub put_object_reader: Option<PutObjReader>,
    pub etag: Option<String>,
    pub inlined: bool,
    pub metadata_only: bool,
    pub version_only: bool,
    pub replication_status_internal: Option<String>,
    pub replication_status: ReplicationStatusType,
    pub version_purge_status_internal: Option<String>,
    pub version_purge_status: VersionPurgeStatusType,
    pub replication_decision: String,
    pub checksum: Option<Bytes>,
    /// True when this `CompleteMultipartUpload` result is the object already
    /// published by the same upload. Callers must not repeat quota, replication,
    /// lifecycle, or object-created side effects for that response.
    pub multipart_completion_replayed: bool,
    /// Logical usage observed under the object locks for this PUT.
    pub put_usage: Option<crate::data_usage::PutUsageReceipt>,
    /// On the result of a delete, the time of the version that was deleted, read
    /// under the object lock. `mod_time` is the time of the delete itself.
    pub deleted_version_time: Option<OffsetDateTime>,
    /// Previous current version's size observed during `rename_data` commit.
    pub backfilled_old_current_size: Option<crate::disk::OldCurrentSize>,
    /// Persisted EC block size of a local version, projected from its erasure
    /// layout for response headers. It is deliberately not part of
    /// `user_defined`: every writer that turns `user_defined` back into stored
    /// metadata would otherwise persist it. Read it through
    /// [`ObjectInfo::effective_ec_block_size`].
    pub ec_block_size: Option<usize>,
}

impl Default for ObjectInfo {
    fn default() -> Self {
        Self {
            bucket: String::new(),
            name: String::new(),
            storage_class: None,
            mod_time: None,
            size: 0,
            actual_size: 0,
            is_dir: false,
            user_defined: empty_user_defined(),
            parity_blocks: 0,
            data_blocks: 0,
            version_id: None,
            data_dir: None,
            delete_marker: false,
            transitioned_object: TransitionedObject::default(),
            transition_version_state: rustfs_filemeta::TransitionVersionState::default(),
            restore_ongoing: false,
            restore_expires: None,
            user_tags: empty_user_tags(),
            explicit_tag_clear: false,
            parts: empty_parts(),
            is_latest: false,
            content_type: None,
            content_encoding: None,
            expires: None,
            num_versions: 0,
            successor_mod_time: None,
            put_object_reader: None,
            etag: None,
            inlined: false,
            metadata_only: false,
            version_only: false,
            replication_status_internal: None,
            replication_status: ReplicationStatusType::default(),
            version_purge_status_internal: None,
            version_purge_status: VersionPurgeStatusType::default(),
            replication_decision: String::new(),
            checksum: None,
            multipart_completion_replayed: false,
            put_usage: None,
            deleted_version_time: None,
            backfilled_old_current_size: None,
            ec_block_size: None,
        }
    }
}

impl Clone for ObjectInfo {
    fn clone(&self) -> Self {
        Self {
            bucket: self.bucket.clone(),
            name: self.name.clone(),
            storage_class: self.storage_class.clone(),
            mod_time: self.mod_time,
            size: self.size,
            actual_size: self.actual_size,
            is_dir: self.is_dir,
            user_defined: self.user_defined.clone(),
            parity_blocks: self.parity_blocks,
            data_blocks: self.data_blocks,
            version_id: self.version_id,
            data_dir: self.data_dir,
            delete_marker: self.delete_marker,
            transitioned_object: self.transitioned_object.clone(),
            transition_version_state: self.transition_version_state,
            restore_ongoing: self.restore_ongoing,
            restore_expires: self.restore_expires,
            user_tags: self.user_tags.clone(),
            explicit_tag_clear: self.explicit_tag_clear,
            parts: self.parts.clone(),
            is_latest: self.is_latest,
            content_type: self.content_type.clone(),
            content_encoding: self.content_encoding.clone(),
            num_versions: self.num_versions,
            successor_mod_time: self.successor_mod_time,
            put_object_reader: None, // reader can not clone
            etag: self.etag.clone(),
            inlined: self.inlined,
            metadata_only: self.metadata_only,
            version_only: self.version_only,
            replication_status_internal: self.replication_status_internal.clone(),
            replication_status: self.replication_status.clone(),
            version_purge_status_internal: self.version_purge_status_internal.clone(),
            version_purge_status: self.version_purge_status.clone(),
            replication_decision: self.replication_decision.clone(),
            checksum: self.checksum.clone(),
            multipart_completion_replayed: self.multipart_completion_replayed,
            put_usage: self.put_usage,
            deleted_version_time: self.deleted_version_time,
            backfilled_old_current_size: self.backfilled_old_current_size,
            ec_block_size: self.ec_block_size,
            expires: self.expires,
        }
    }
}

impl ObjectInfo {
    /// A pending replicated purge is a local deletion of the selected data version.
    pub fn replication_purge_read_error(&self, explicit_version: bool) -> Option<crate::error::StorageError> {
        (!self.version_purge_status.is_empty()).then_some(crate::error::StorageError::ObjectVersionPurged { explicit_version })
    }

    /// Return the persisted EC block size exposed by the response-side
    /// projection.  Callers must not infer this value from request metadata.
    pub fn effective_ec_block_size(&self) -> Option<usize> {
        self.ec_block_size
    }

    pub(crate) fn shard_integrity_write_mode(&self) -> ShardIntegrityWriteMode {
        // Any declaration requires protection. Malformed declarations remain
        // errors in the source reader and must never select the legacy path.
        if self.parts.iter().any(|part| part.integrity.is_some())
            || [
                rustfs_filemeta::shard_integrity::SUFFIX_SHARD_INTEGRITY,
                rustfs_filemeta::shard_integrity::SUFFIX_INLINE_INTEGRITY,
            ]
            .iter()
            .any(|suffix| rustfs_utils::http::contains_key_str(&self.user_defined, suffix))
        {
            ShardIntegrityWriteMode::Protected
        } else {
            ShardIntegrityWriteMode::Legacy
        }
    }

    /// Capture the source mutation snapshot used by replication workers when
    /// publishing terminal status. The semantic fingerprint is recomputed at
    /// the storage CAS boundary, so an older writer that preserves an unknown
    /// UUID and collides on the timestamp still cannot hide a payload change.
    pub(crate) fn replication_generation_snapshot(&self) -> ReplicationGenerationSnapshot {
        let target_arns = self
            .replication_status_internal
            .as_deref()
            .map(replication_statuses_map)
            .unwrap_or_default()
            .into_keys()
            .collect();
        self.replication_generation_snapshot_for_targets(target_arns)
    }

    /// Whether `generation`, taken while this version recorded a status for
    /// exactly `recorded_targets`, is still its generation.
    ///
    /// Every decision about recording a result compares generations here. (The
    /// in-flight key compares snapshots as they are: a mismatch there only
    /// admits a second task, which the version's replication lock serializes.)
    /// A change of the payload, the mutation or the metadata timestamps starts
    /// a new generation. The snapshot also covers the set of recorded targets,
    /// but writebacks change that set without one: they drop the status of a
    /// target the bucket has given up and add that of a target it owes now.
    /// What became of each target is for [`merge_replication_target_statuses`]
    /// to weigh, not a reason to discard the results for all of them.
    pub(crate) fn is_replication_generation<'a>(
        &self,
        generation: &ReplicationGenerationSnapshot,
        recorded_targets: impl IntoIterator<Item = &'a String>,
    ) -> bool {
        let current = self.replication_generation_snapshot();
        if generation.invalid || current.invalid {
            return false;
        }
        if current == *generation {
            return true;
        }
        // A writeback never drops the last status, so a version without any
        // did not get there by losing targets.
        !replication_statuses_map(self.replication_status_internal.as_deref().unwrap_or_default()).is_empty()
            && self.replication_generation_snapshot_for_targets(recorded_targets.into_iter().cloned().collect()) == *generation
    }

    /// The generation this version would have if it recorded a status for
    /// exactly `target_arns`.
    fn replication_generation_snapshot_for_targets(&self, target_arns: Vec<String>) -> ReplicationGenerationSnapshot {
        let timestamp = replication_snapshot_internal_value(&self.user_defined, rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP);
        let mutation_id =
            replication_snapshot_internal_value(&self.user_defined, rustfs_utils::http::SUFFIX_REPLICATION_GENERATION);
        let tagging_timestamp =
            replication_snapshot_internal_value(&self.user_defined, rustfs_utils::http::SUFFIX_TAGGING_TIMESTAMP);
        let retention_timestamp =
            replication_snapshot_internal_value(&self.user_defined, rustfs_utils::http::SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP);
        let legalhold_timestamp =
            replication_snapshot_internal_value(&self.user_defined, rustfs_utils::http::SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP);

        let invalid = timestamp.is_err()
            || mutation_id.is_err()
            || tagging_timestamp.is_err()
            || retention_timestamp.is_err()
            || legalhold_timestamp.is_err();
        let timestamp = timestamp.unwrap_or_default();
        let mutation_id = mutation_id.unwrap_or_default();
        let tagging_timestamp = tagging_timestamp.unwrap_or_default();
        let retention_timestamp = retention_timestamp.unwrap_or_default();
        let legalhold_timestamp = legalhold_timestamp.unwrap_or_default();
        let opaque_timestamp_is_invalid = [
            timestamp.as_deref(),
            tagging_timestamp.as_deref(),
            retention_timestamp.as_deref(),
            legalhold_timestamp.as_deref(),
        ]
        .into_iter()
        .flatten()
        .any(str::is_empty);
        let mutation_id_is_invalid = mutation_id.as_deref().is_some_and(|value| {
            Uuid::parse_str(value)
                .ok()
                .filter(|generation| !generation.is_nil())
                .is_none()
        });
        let invalid =
            invalid || opaque_timestamp_is_invalid || mutation_id_is_invalid || (mutation_id.is_some() && timestamp.is_none());

        let payload_fingerprint = (!invalid).then(|| {
            self.replication_payload_fingerprint(
                target_arns,
                tagging_timestamp.as_deref(),
                retention_timestamp.as_deref(),
                legalhold_timestamp.as_deref(),
            )
        });

        ReplicationGenerationSnapshot {
            timestamp,
            mutation_id,
            payload_fingerprint,
            invalid,
        }
    }

    fn replication_payload_fingerprint(
        &self,
        mut target_arns: Vec<String>,
        tagging_timestamp: Option<&str>,
        retention_timestamp: Option<&str>,
        legalhold_timestamp: Option<&str>,
    ) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(b"rustfs-replication-payload-v1");

        // A suspended bucket's current null version is represented as
        // `Some(Uuid::nil())` at the request/queue boundary and as `None`
        // when the same xl.meta is reread without versioning flags. They are
        // one persisted identity, so do not let that representation detail
        // make a worker permanently supersede its own terminal write-back.
        if let Some(version_id) = self.version_id.filter(|version_id| !version_id.is_nil()) {
            hasher.update([1]);
            hasher.update(version_id.as_bytes());
        } else {
            hasher.update([0]);
        }
        if let Some(data_dir) = self.data_dir {
            hasher.update([1]);
            hasher.update(data_dir.as_bytes());
        } else {
            hasher.update([0]);
        }
        if let Some(mod_time) = self.mod_time {
            hasher.update([1]);
            hasher.update(mod_time.unix_timestamp_nanos().to_le_bytes());
        } else {
            hasher.update([0]);
        }

        update_replication_fingerprint_optional_str(&mut hasher, self.content_type.as_deref());
        update_replication_fingerprint_optional_str(&mut hasher, self.content_encoding.as_deref());
        update_replication_fingerprint_optional_str(&mut hasher, self.storage_class.as_deref());
        if let Some(expires) = self.expires {
            hasher.update([1]);
            hasher.update(expires.unix_timestamp_nanos().to_le_bytes());
        } else {
            hasher.update([0]);
        }
        update_replication_fingerprint_bytes(&mut hasher, self.user_tags.as_bytes());
        update_replication_fingerprint_optional_str(&mut hasher, tagging_timestamp);
        update_replication_fingerprint_optional_str(&mut hasher, retention_timestamp);
        update_replication_fingerprint_optional_str(&mut hasher, legalhold_timestamp);

        target_arns.sort_unstable();
        hasher.update(u64::try_from(target_arns.len()).unwrap_or(u64::MAX).to_le_bytes());
        for arn in target_arns {
            update_replication_fingerprint_bytes(&mut hasher, arn.as_bytes());
        }
        update_replication_fingerprint_bytes(&mut hasher, self.replication_decision.as_bytes());

        let mut user_metadata = self
            .user_defined
            .iter()
            .filter(|(key, _)| {
                !rustfs_utils::http::is_internal_key(key) && !key.eq_ignore_ascii_case(metadata_keys::REPLICATION_STATUS)
            })
            .collect::<Vec<_>>();
        user_metadata.sort_unstable_by(|left, right| left.0.cmp(right.0).then_with(|| left.1.cmp(right.1)));
        hasher.update(u64::try_from(user_metadata.len()).unwrap_or(u64::MAX).to_le_bytes());
        for (key, value) in user_metadata {
            update_replication_fingerprint_bytes(&mut hasher, key.as_bytes());
            update_replication_fingerprint_bytes(&mut hasher, value.as_bytes());
        }

        hasher.finalize().into()
    }

    pub fn is_compressed(&self) -> bool {
        rustfs_utils::http::contains_key_str(&self.user_defined, rustfs_utils::http::SUFFIX_COMPRESSION)
    }

    pub fn is_compressed_ok(&self) -> Result<(CompressionAlgorithm, bool)> {
        let (algorithm, _, compressed) = self.compression_read_plan()?;
        Ok((algorithm, compressed))
    }

    pub fn compression_read_plan(&self) -> Result<(CompressionAlgorithm, crate::io_support::rio::ReadCompressionBackend, bool)> {
        let scheme = rustfs_utils::http::get_str_ref(&self.user_defined, rustfs_utils::http::SUFFIX_COMPRESSION);

        if let Some(scheme) = scheme {
            let (algorithm, backend) = crate::io_support::rio::compression_scheme_to_read_plan(scheme)?;
            Ok((algorithm, backend, true))
        } else {
            Ok((CompressionAlgorithm::None, crate::io_support::rio::ReadCompressionBackend::Legacy, false))
        }
    }

    pub fn is_multipart(&self) -> bool {
        self.parts.len() > 1 || self.etag.as_ref().is_some_and(|v| v.len() != 32)
    }

    pub fn is_encrypted(&self) -> bool {
        self.user_defined
            .keys()
            .any(|key| rustfs_utils::http::is_object_encryption_marker(key))
    }

    /// Historical non-versioned inline size reference.
    ///
    /// Inline admission is layout-specific now; callers must not use this
    /// constant to decide whether an object is eligible for the fast path.
    #[deprecated(note = "inline eligibility is layout-specific; use persisted metadata and the read-path policy")]
    pub const INLINE_MAX_SIZE: i64 = 128 * 1024;

    /// Historical versioned inline size reference.
    ///
    /// Inline admission is layout-specific now; callers must not use this
    /// constant to decide whether an object is eligible for the fast path.
    #[deprecated(note = "inline eligibility is layout-specific; use persisted metadata and the read-path policy")]
    pub const INLINE_MAX_SIZE_VERSIONED: i64 = 16 * 1024;

    /// Returns `true` when this object qualifies for the inline data fast path.
    ///
    /// The inline fast path decodes erasure-coded data entirely in memory,
    /// bypassing disk I/O, duplex pipes, and the disk-read semaphore.
    ///
    /// The persisted `inlined` flag is the canonical size-policy decision. PUT
    /// sets it through the captured storage-class snapshot's effective policy,
    /// which is layout- and version-aware. Reapplying a fixed object-size limit
    /// here would disagree with that policy for wider EC layouts and explicit
    /// inline configurations. The direct-memory reader retains its own bounded
    /// 128 KiB allocation gate at the call site.
    ///
    /// Additional conditions:
    /// - Single part
    /// - Not encrypted
    /// - Not compressed
    /// - Not transitioned to remote tier
    pub fn is_inline_fast_path_eligible(&self) -> bool {
        if !self.inlined {
            return false;
        }
        self.parts.len() == 1
            && self.size >= 0
            && !self.is_encrypted()
            && !self.is_compressed()
            && self.transitioned_object.tier.is_empty()
    }

    /// The plaintext size of an encrypted object, when it can be known without
    /// decrypting: recorded in metadata, or implied by a stored layout this
    /// build reads.
    ///
    /// # Errors
    ///
    /// When the recorded size is malformed, or the stored sizes cannot belong
    /// to the layout the metadata names.
    pub fn encryption_original_size(&self) -> std::io::Result<Option<i64>> {
        if let Some(size) = rustfs_utils::http::get_object_encryption_original_size(&self.user_defined)? {
            return Ok(Some(size));
        }

        super::readers::unrecorded_plaintext_size(self)
    }

    pub fn decrypted_size(&self) -> std::io::Result<i64> {
        Ok(self.encryption_original_size()?.unwrap_or(self.size))
    }

    pub fn get_actual_size(&self) -> std::io::Result<i64> {
        self.resolve_actual_size(false)
    }

    /// Resolve the plaintext size once the read plan has validated compression.
    pub(super) fn compressed_actual_size(&self) -> std::io::Result<i64> {
        self.resolve_actual_size(true)
    }

    fn resolve_actual_size(&self, known_compressed: bool) -> std::io::Result<i64> {
        if self.actual_size > 0 {
            return Ok(self.actual_size);
        }
        if self.actual_size < -1 {
            return Err(std::io::Error::other("invalid negative actual size"));
        }

        if known_compressed || self.is_compressed() {
            if let Some(size_str) = rustfs_utils::http::get_str_ref(&self.user_defined, rustfs_utils::http::SUFFIX_ACTUAL_SIZE)
                && !size_str.is_empty()
            {
                let size = size_str.parse::<i64>().map_err(|e| std::io::Error::other(e.to_string()))?;
                return Ok(size);
            }
            if self.actual_size == -1 && self.parts.is_empty() {
                return Ok(-1);
            }
            let mut actual_size = 0_i64;
            let mut unknown = false;
            for part in self.parts.iter() {
                match part.actual_size {
                    -1 => unknown = true,
                    size if size >= 0 => {
                        actual_size = actual_size
                            .checked_add(size)
                            .ok_or_else(|| std::io::Error::other("compressed actual size overflow"))?;
                    }
                    _ => return Err(std::io::Error::other("invalid negative compressed part size")),
                }
            }
            if unknown {
                return Ok(-1);
            }
            if actual_size == 0 && actual_size != self.size {
                return Err(std::io::Error::other(format!("invalid decompressed size {} {}", actual_size, self.size)));
            }

            return Ok(actual_size);
        }

        if self.actual_size == -1 {
            return Err(std::io::Error::other("invalid negative actual size"));
        }
        if let Some(size) = self.encryption_original_size()? {
            return Ok(size);
        }

        Ok(self.size)
    }

    /// Returns a non-negative size for client and replication boundaries.
    ///
    /// Compressed legacy metadata can retain the internal `-1` unknown-size
    /// sentinel. Those boundaries cannot emit a negative length, so they use
    /// the persisted physical size while quota accounting keeps the sentinel
    /// distinction in [`crate::data_usage::quota_object_size`].
    pub fn get_actual_size_or_physical(&self) -> i64 {
        self.get_actual_size()
            .map(|size| if size >= 0 { size } else { self.size.max(0) })
            .unwrap_or_else(|_| self.size.max(0))
    }

    /// Logical body revision preserved across pool data movement (`rebalance` /
    /// `decommission`), falling back to physical `data_dir` when no internal
    /// logical revision marker is present.
    pub fn logical_body_revision(&self) -> Option<Uuid> {
        rustfs_utils::http::get_consistent_str(&self.user_defined, LOGICAL_BODY_REVISION_SUFFIX)
            .and_then(|value| Uuid::parse_str(value.trim()).ok())
            .filter(|id| !id.is_nil())
            .or_else(|| self.data_dir.filter(|id| !id.is_nil()))
    }

    /// Reconstruct the stored tag field when retaining the same object identity.
    pub(crate) fn persisted_user_tags(&self) -> Option<&str> {
        (self.explicit_tag_clear || !self.user_tags.is_empty()).then_some(self.user_tags.as_str())
    }

    /// Revision of the exact tag set within one bucket incarnation and object version.
    /// An initial S3 tag assignment uses the legacy layout. Conflicting aliases
    /// or a malformed marker must never be mistaken for an unmarked object.
    pub fn tag_revision(&self, incarnation: Uuid) -> Option<[u8; 32]> {
        if incarnation.is_nil() || self.delete_marker {
            return None;
        }
        let body = self
            .logical_body_revision()
            .or_else(|| self.version_id.filter(|id| !id.is_nil()))?;
        let generation = match rustfs_utils::http::try_get_consistent_str(&self.user_defined, TAG_REVISION_SUFFIX).ok()? {
            Some(value) => Uuid::parse_str(value).ok().filter(|id| !id.is_nil())?,
            None => Uuid::nil(),
        };
        let mut hash = Sha256::new();
        hash.update(b"rustfs-object-tags-v1");
        hash.update(incarnation.as_bytes());
        hash.update(body.as_bytes());
        hash.update(self.version_id.unwrap_or_default().as_bytes());
        hash.update(generation.as_bytes());
        if generation.is_nil() {
            // Older writers can clear tags by DELETE (empty field) or by
            // self-copy (absent field and a new modification time).
            hash.update([u8::from(self.explicit_tag_clear)]);
            hash.update(self.mod_time.map_or(0, |time| time.unix_timestamp_nanos()).to_be_bytes());
        }
        hash.update(self.user_tags.as_bytes());
        Some(hash.finalize().into())
    }

    /// Internal compare-and-swap identity. A lock update must not follow a
    /// same-content replacement, a change to authorization tags or a concurrent
    /// lock update. This value includes private metadata and is never returned.
    pub fn protection_revision(&self, incarnation: Uuid) -> Option<[u8; 32]> {
        use rustfs_utils::http::{
            SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, try_get_consistent_str,
        };

        let mut hash = Sha256::new();
        hash.update(b"rustfs-object-protection-v1");
        hash.update(self.tag_revision(incarnation)?);
        for value in [
            self.user_defined
                .get(metadata_keys::OBJECT_LOCK_LEGAL_HOLD)
                .map(String::as_str),
            self.user_defined.get(metadata_keys::OBJECT_LOCK_MODE).map(String::as_str),
            self.user_defined
                .get(metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE)
                .map(String::as_str),
            try_get_consistent_str(&self.user_defined, SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP).ok()?,
            try_get_consistent_str(&self.user_defined, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP).ok()?,
        ] {
            let bytes = value.unwrap_or_default().as_bytes();
            hash.update(u64::try_from(bytes.len()).ok()?.to_be_bytes());
            hash.update(bytes);
        }
        Some(hash.finalize().into())
    }

    /// Identity of a version selected for a conditional delete. A marker has
    /// no body or tags; its write time distinguishes successive null markers.
    pub fn deletion_revision(&self, incarnation: Uuid) -> Option<[u8; 32]> {
        if !self.delete_marker {
            return self.tag_revision(incarnation);
        }
        if incarnation.is_nil() {
            return None;
        }
        let mut hash = Sha256::new();
        hash.update(b"rustfs-object-delete-marker-v1");
        hash.update(incarnation.as_bytes());
        hash.update(self.version_id.unwrap_or_default().as_bytes());
        hash.update(self.mod_time?.unix_timestamp_nanos().to_be_bytes());
        Some(hash.finalize().into())
    }

    pub fn from_file_info(fi: &FileInfo, bucket: &str, object: &str, versioned: bool) -> ObjectInfo {
        let mut version_id = fi.version_id;

        if versioned && version_id.is_none() {
            version_id = Some(Uuid::nil())
        }

        Self::from_file_info_with_version_id(fi, bucket, object, version_id)
    }

    pub fn from_owned_file_info(mut fi: FileInfo, bucket: &str, object: &str, versioned: bool) -> ObjectInfo {
        let mut version_id = fi.version_id;

        if versioned && version_id.is_none() {
            version_id = Some(Uuid::nil())
        }

        let inlined = fi.inline_data();
        let free_version = fi.tier_free_version();
        let is_remote = fi.is_remote();
        let metadata = std::mem::take(&mut fi.metadata);
        let parts = std::mem::take(&mut fi.parts);
        Self::from_file_info_parts(&fi, inlined, free_version, is_remote, metadata, parts, bucket, object, version_id)
    }

    pub(crate) fn from_file_info_with_version_id(
        fi: &FileInfo,
        bucket: &str,
        object: &str,
        version_id: Option<Uuid>,
    ) -> ObjectInfo {
        Self::from_file_info_parts(
            fi,
            fi.inline_data(),
            fi.tier_free_version(),
            fi.is_remote(),
            fi.metadata.clone(),
            fi.parts.clone(),
            bucket,
            object,
            version_id,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn from_file_info_parts(
        fi: &FileInfo,
        inlined: bool,
        free_version: bool,
        is_remote: bool,
        mut metadata: HashMap<String, String>,
        parts: Vec<ObjectPartInfo>,
        bucket: &str,
        object: &str,
        version_id: Option<Uuid>,
    ) -> ObjectInfo {
        let name = decode_dir_object(object);

        // etag
        let (content_type, content_encoding, etag) = {
            let content_type = metadata.get("content-type").cloned();
            let content_encoding = metadata.get("content-encoding").cloned();
            let etag = metadata.remove("etag");

            (content_type, content_encoding, etag)
        };

        // tags
        let tags = metadata.remove(AMZ_OBJECT_TAGGING);
        let explicit_tag_clear = tags.as_ref().is_some_and(String::is_empty);
        let user_tags = tags.map(Arc::new).unwrap_or_else(empty_user_tags);

        // Parse expires from metadata (HTTP date format RFC 7231 or ISO 8601)
        let expires = metadata.remove("expires").and_then(|s| {
            // Try parsing as ISO 8601 first
            OffsetDateTime::parse(&s, &time::format_description::well_known::Iso8601::DEFAULT)
                .or_else(|_| {
                    // Try RFC 2822 format
                    OffsetDateTime::parse(&s, &time::format_description::well_known::Rfc2822)
                })
                .or_else(|_| {
                    // Try RFC 3339 format
                    OffsetDateTime::parse(&s, &time::format_description::well_known::Rfc3339)
                })
                .ok()
        });

        let replication_status_internal = fi
            .replication_state_internal
            .as_ref()
            .and_then(|v| v.replication_status_internal.clone());
        let version_purge_status_internal = fi
            .replication_state_internal
            .as_ref()
            .and_then(|v| v.version_purge_status_internal.clone());
        let replication_decision = fi
            .replication_state_internal
            .as_ref()
            .map(|v| v.replicate_decision_str.clone())
            .unwrap_or_default();

        let replication_status = object_replication_status(fi, &metadata);

        let version_purge_status = version_purge_status_from_filemeta(fi.version_purge_status());

        let transitioned_object = TransitionedObject {
            name: fi.transitioned_objname.clone(),
            version_id: fi
                .transition_version
                .clone()
                .or_else(|| fi.transition_version_id.map(|version_id| version_id.to_string()))
                .unwrap_or_default(),
            status: fi.transition_status.clone(),
            free_version,
            tier: fi.transition_tier.clone(),
        };

        // ETag, expiration, and tags have already been taken from the map.
        metadata.retain(|key, value| match key.as_str() {
            "md5Sum" | "last-modified" => false,
            metadata_keys::STORAGE_CLASS => value != storageclass::STANDARD,
            _ => rustfs_utils::http::metadata_compat::strip_internal_prefix_preserving_case(key).is_none_or(|suffix| {
                !suffix.eq_ignore_ascii_case(crate::object_api::EC_READ_QUANTUM_INFO_INTERNAL_SUFFIX)
                    && !suffix.eq_ignore_ascii_case(crate::object_api::EC_BLOCK_SIZE_INFO_INTERNAL_SUFFIX)
            }),
        });
        let ec_block_size = (!fi.deleted && !is_remote && fi.erasure.block_size > 0).then_some(fi.erasure.block_size);

        let storage_class = Some(
            storageclass::effective_class(
                metadata.get(metadata_keys::STORAGE_CLASS).map(String::as_str),
                (fi.transition_status == rustfs_filemeta::TRANSITION_COMPLETE && !fi.transition_tier.is_empty())
                    .then_some(fi.transition_tier.as_str()),
            )
            .to_string(),
        );

        let mut restore_ongoing = false;
        let mut restore_expires = None;
        if let Some(restore_status) = metadata.get(metadata_keys::RESTORE)
            && let Ok(restore_status) = parse_restore_obj_status(restore_status)
        {
            restore_ongoing = restore_status.on_going();
            restore_expires = restore_status.expiry();
        }

        let user_defined = if metadata.is_empty() {
            empty_user_defined()
        } else {
            Arc::new(metadata)
        };
        let parts = if parts.is_empty() { empty_parts() } else { Arc::new(parts) };

        ObjectInfo {
            bucket: bucket.to_string(),
            name,
            is_dir: object.starts_with('/'),
            parity_blocks: fi.erasure.parity_blocks,
            data_blocks: fi.erasure.data_blocks,
            version_id,
            data_dir: fi.data_dir,
            delete_marker: fi.deleted,
            mod_time: fi.mod_time,
            size: fi.size,
            parts,
            is_latest: fi.is_latest,
            user_tags,
            explicit_tag_clear,
            content_type,
            content_encoding,
            expires,
            num_versions: fi.num_versions,
            successor_mod_time: fi.successor_mod_time,
            etag,
            inlined,
            user_defined,
            transitioned_object,
            transition_version_state: fi.transition_version_state,
            checksum: fi.checksum.clone(),
            storage_class,
            restore_ongoing,
            restore_expires,
            replication_status_internal,
            replication_status,
            version_purge_status_internal,
            version_purge_status,
            replication_decision,
            ec_block_size,
            ..Default::default()
        }
    }

    pub async fn from_meta_cache_entries_sorted_versions(
        entries: &MetaCacheEntriesSorted,
        bucket: &str,
        prefix: &str,
        delimiter: Option<String>,
        after_version_marker: Option<VersionMarker>,
    ) -> Vec<ObjectInfo> {
        Self::from_meta_cache_entries_sorted_versions_with_purge(
            entries,
            bucket,
            prefix,
            delimiter,
            after_version_marker,
            VersionProjectionOptions::default(),
        )
        .await
        .0
    }

    pub(crate) async fn from_meta_cache_entries_sorted_versions_bounded(
        entries: &MetaCacheEntriesSorted,
        bucket: &str,
        prefix: &str,
        delimiter: Option<String>,
        after_version_marker: Option<VersionMarker>,
        max_objects: Option<usize>,
    ) -> Vec<ObjectInfo> {
        Self::from_meta_cache_entries_sorted_versions_with_purge(
            entries,
            bucket,
            prefix,
            delimiter,
            after_version_marker,
            VersionProjectionOptions {
                max_objects,
                ..Default::default()
            },
        )
        .await
        .0
    }

    pub(crate) async fn from_meta_cache_entries_sorted_versions_for_lifecycle(
        entries: &MetaCacheEntriesSorted,
        bucket: &str,
        prefix: &str,
        delimiter: Option<String>,
        after_version_marker: Option<VersionMarker>,
    ) -> Vec<ObjectInfo> {
        Self::from_meta_cache_entries_sorted_versions_with_purge(
            entries,
            bucket,
            prefix,
            delimiter,
            after_version_marker,
            VersionProjectionOptions {
                include_version_purge: true,
                ..Default::default()
            },
        )
        .await
        .0
    }

    pub(crate) async fn from_meta_cache_entries_sorted_versions_for_recursive_delete(
        entries: &MetaCacheEntriesSorted,
        bucket: &str,
        prefix: &str,
        delimiter: Option<String>,
        after_version_marker: Option<VersionMarker>,
    ) -> Result<Vec<ObjectInfo>> {
        let (objects, error) = Self::from_meta_cache_entries_sorted_versions_with_purge(
            entries,
            bucket,
            prefix,
            delimiter,
            after_version_marker,
            VersionProjectionOptions {
                include_version_purge: true,
                fail_on_decode_error: true,
                ..Default::default()
            },
        )
        .await;
        match error {
            Some(error) => Err(error),
            None => Ok(objects),
        }
    }

    async fn from_meta_cache_entries_sorted_versions_with_purge(
        entries: &MetaCacheEntriesSorted,
        bucket: &str,
        prefix: &str,
        delimiter: Option<String>,
        after_version_marker: Option<VersionMarker>,
        options: VersionProjectionOptions,
    ) -> (Vec<ObjectInfo>, Option<Error>) {
        // Common-prefix listings filter prefixes against KeyMarker after projection,
        // so only delimiter-free projections may stop at `max_keys + 1`.
        let max_objects = options.max_objects.filter(|_| delimiter.is_none());
        if max_objects == Some(0) {
            return (Vec::new(), None);
        }

        let vcfg = get_versioning_config(bucket).await.ok();
        let initial_capacity = max_objects.map_or(entries.entries().len(), |limit| entries.entries().len().min(limit));
        let mut objects = Vec::with_capacity(initial_capacity);
        let mut prev_prefix = "";
        let mut after_version_marker = after_version_marker;
        for entry in entries.entries() {
            if entry.is_object() {
                if let Some(delimiter) = &delimiter {
                    let remaining = if entry.name.starts_with(prefix) {
                        &entry.name[prefix.len()..]
                    } else {
                        entry.name.as_str()
                    };
                    if let Some(idx) = remaining.find(delimiter.as_str()) {
                        let idx = prefix.len() + idx + delimiter.len();
                        if let Some(curr_prefix) = entry.name.get(0..idx) {
                            if curr_prefix == prev_prefix {
                                continue;
                            }

                            prev_prefix = curr_prefix;

                            objects.push(ObjectInfo {
                                is_dir: true,
                                bucket: bucket.to_owned(),
                                name: curr_prefix.to_owned(),
                                ..Default::default()
                            });
                        }
                        continue;
                    }
                }

                let file_infos = match entry.file_info_versions(bucket) {
                    Ok(res) => res,
                    Err(err) => {
                        if options.fail_on_decode_error {
                            return (objects, Some(err.into()));
                        }
                        warn!("file_info_versions err {:?}", err);
                        continue;
                    }
                };

                let start_idx = after_version_marker
                    .take()
                    .and_then(|marker| version_marker_index(&file_infos, marker))
                    .map_or(0, |idx| idx + 1);
                let versioned = vcfg.as_ref().is_some_and(|(v, _)| v.versioned(&entry.name));

                for fi in file_infos.versions.into_iter().skip(start_idx) {
                    if !options.include_version_purge && !fi.version_purge_status().is_empty() {
                        continue;
                    }

                    objects.push(ObjectInfo::from_owned_file_info(fi, bucket, &entry.name, versioned));
                    if max_objects.is_some_and(|limit| objects.len() >= limit) {
                        return (objects, None);
                    }
                }
                continue;
            }

            if entry.is_dir()
                && let Some(delimiter) = &delimiter
                && let Some(idx) = {
                    let remaining = if entry.name.starts_with(prefix) {
                        &entry.name[prefix.len()..]
                    } else {
                        entry.name.as_str()
                    };
                    remaining.find(delimiter.as_str())
                }
            {
                let idx = prefix.len() + idx + delimiter.len();
                if let Some(curr_prefix) = entry.name.get(0..idx) {
                    if curr_prefix == prev_prefix {
                        continue;
                    }

                    prev_prefix = curr_prefix;

                    objects.push(ObjectInfo {
                        is_dir: true,
                        bucket: bucket.to_owned(),
                        name: curr_prefix.to_owned(),
                        ..Default::default()
                    });
                }
            }
        }

        (objects, None)
    }

    pub async fn from_meta_cache_entries_sorted_infos(
        entries: &MetaCacheEntriesSorted,
        bucket: &str,
        prefix: &str,
        delimiter: Option<String>,
    ) -> Vec<ObjectInfo> {
        let vcfg = get_versioning_config(bucket).await.ok();
        let mut objects = Vec::with_capacity(entries.entries().len());
        let mut prev_prefix = "";
        for entry in entries.entries() {
            if entry.is_object() {
                let matched_delimiter = delimiter.as_ref().and_then(|delimiter| {
                    let remaining = if entry.name.starts_with(prefix) {
                        &entry.name[prefix.len()..]
                    } else {
                        entry.name.as_str()
                    };
                    remaining.find(delimiter.as_str()).map(|idx| {
                        let idx = prefix.len() + idx + delimiter.len();
                        entry.name.get(0..idx)
                    })
                });
                if let Some(Some(curr_prefix)) = matched_delimiter
                    && curr_prefix == prev_prefix
                {
                    continue;
                }

                let fi = match entry.to_fileinfo(bucket) {
                    Ok(res) => Some(res),
                    Err(err) => {
                        warn!("file_info_versions err {:?}", err);
                        None
                    }
                };

                if fi.as_ref().is_some_and(|fi| !fi.version_purge_status().is_empty()) {
                    continue;
                }

                if let Some(maybe_prefix) = matched_delimiter {
                    if let Some(curr_prefix) = maybe_prefix {
                        prev_prefix = curr_prefix;

                        objects.push(ObjectInfo {
                            is_dir: true,
                            bucket: bucket.to_owned(),
                            name: curr_prefix.to_owned(),
                            ..Default::default()
                        });
                    }
                    continue;
                }

                let Some(fi) = fi else {
                    continue;
                };

                let versioned = vcfg.as_ref().is_some_and(|(v, _)| v.versioned(&entry.name));
                objects.push(ObjectInfo::from_owned_file_info(fi, bucket, &entry.name, versioned));

                continue;
            }

            if entry.is_dir()
                && let Some(delimiter) = &delimiter
                && let Some(idx) = {
                    let remaining = if entry.name.starts_with(prefix) {
                        &entry.name[prefix.len()..]
                    } else {
                        entry.name.as_str()
                    };
                    remaining.find(delimiter.as_str())
                }
            {
                let idx = prefix.len() + idx + delimiter.len();
                if let Some(curr_prefix) = entry.name.get(0..idx) {
                    if curr_prefix == prev_prefix {
                        continue;
                    }

                    prev_prefix = curr_prefix;

                    objects.push(ObjectInfo {
                        is_dir: true,
                        bucket: bucket.to_owned(),
                        name: curr_prefix.to_owned(),
                        ..Default::default()
                    });
                }
            }
        }

        objects
    }

    pub fn replication_state(&self) -> ReplicationState {
        // Derived from the durable internal keys, not from the wire form: the
        // state's positional encoding skips this map.
        let (target_delete_marker_version_ids, target_delete_marker_version_ids_corrupt) =
            rustfs_utils::http::target_delete_marker_versions(&self.user_defined);
        ReplicationState {
            replication_status_internal: self.replication_status_internal.clone(),
            version_purge_status_internal: self.version_purge_status_internal.clone(),
            replicate_decision_str: self.replication_decision.clone(),
            targets: replication_statuses_map(self.replication_status_internal.as_deref().unwrap_or_default()),
            purge_targets: version_purge_statuses_map(self.version_purge_status_internal.as_deref().unwrap_or_default()),
            reset_statuses_map: self
                .user_defined
                .iter()
                .filter_map(|(k, v)| {
                    rustfs_utils::http::internal_key_strip_suffix_prefix(
                        k,
                        rustfs_utils::http::SUFFIX_REPLICATION_RESET_ARN_PREFIX,
                    )
                    .map(|arn| (arn, v.clone()))
                })
                .collect(),
            target_delete_marker_version_ids,
            target_delete_marker_version_ids_corrupt,
            ..Default::default()
        }
    }

    pub fn target_replication_status(&self, arn: &str) -> ReplicationStatusType {
        self.replication_status_internal
            .as_deref()
            .unwrap_or_default()
            .split(';')
            .find_map(|entry| {
                let (target_arn, status) = entry.split_once('=')?;
                (!target_arn.is_empty() && target_arn == arn).then(|| ReplicationStatusType::from(status))
            })
            .unwrap_or_default()
    }

    fn readable_checksum_record(&self) -> Option<&[u8]> {
        let data = self.checksum.as_deref()?;
        // Encrypted checksum bytes need decrypt material unless the writer explicitly
        // marked the record as plaintext. Apply the same rule to listings and reads.
        if self.is_encrypted() && get_consistent_str(&self.user_defined, SUFFIX_PLAINTEXT_CHECKSUM) != Some("true") {
            return None;
        }
        Some(data)
    }

    /// Return readable algorithm names and the COMPOSITE flag without encoding digest values.
    pub fn listed_checksum_algorithms(&self) -> (impl Iterator<Item = &'static str>, bool) {
        rustfs_rio::read_checksum_algorithms(self.readable_checksum_record().unwrap_or_default())
    }

    pub fn decrypt_checksums(&self, part: usize, _headers: &HeaderMap) -> Result<(HashMap<String, String>, bool)> {
        if part > 0
            && let Some(checksums) = self.parts.iter().find(|p| p.number == part).and_then(|p| p.checksums.clone())
        {
            return Ok((checksums, true));
        }

        if let Some(data) = self.readable_checksum_record() {
            if part == 0 {
                return Ok(rustfs_rio::read_checksums(data, 0));
            }
            return Ok(self.part_checksum_from_record(data, part));
        }

        // The response uses false to disable its COMPOSITE fallback. Check
        // is_multipart() instead for routing when the record is unavailable.
        Ok((HashMap::new(), false))
    }

    /// The checksum of part number `part` (1-based) in the object's checksum
    /// record. A completed multipart upload records the digest of each part in
    /// completion order, so the part is looked up by its position, which is not
    /// its number when the upload skipped numbers. The checksum type reported
    /// is the object's. A record that does not list its parts has no checksum
    /// for a part of a multipart object.
    fn part_checksum_from_record(&self, record: &[u8], part: usize) -> (HashMap<String, String>, bool) {
        let position = match self.parts.iter().position(|p| p.number == part) {
            Some(index) => index + 1,
            None if self.parts.is_empty() => part,
            None => return (HashMap::new(), false),
        };
        let Ok(position) = i32::try_from(position) else {
            return (HashMap::new(), false);
        };
        let (mut checksums, is_multipart) = rustfs_rio::read_checksums(record, position);
        if checksums.is_empty() || (!is_multipart && self.parts.len() > 1) {
            return (HashMap::new(), false);
        }
        // `read_checksums` reports FULL_OBJECT for the whole object only.
        if let Some(object_type) = rustfs_rio::read_checksums(record, 0)
            .0
            .remove(rustfs_utils::http::headers::AMZ_CHECKSUM_TYPE)
        {
            checksums.insert(rustfs_utils::http::headers::AMZ_CHECKSUM_TYPE.to_string(), object_type);
        }
        (checksums, is_multipart)
    }
}

#[derive(Clone, Copy, Default)]
struct VersionProjectionOptions {
    include_version_purge: bool,
    fail_on_decode_error: bool,
    max_objects: Option<usize>,
}

fn version_marker_index(file_infos: &rustfs_filemeta::FileInfoVersions, marker: VersionMarker) -> Option<usize> {
    match marker {
        VersionMarker::Null => file_infos.versions.iter().position(|version| version.version_id.is_none()),
        VersionMarker::Version(vid) => file_infos.find_version_index(vid),
    }
}

#[cfg(test)]
fn versions_after_marker(file_infos: &rustfs_filemeta::FileInfoVersions, marker: VersionMarker) -> &[FileInfo] {
    version_marker_index(file_infos, marker)
        .map(|idx| &file_infos.versions[idx + 1..])
        .unwrap_or(&file_infos.versions)
}
#[cfg(test)]
mod tests {
    use super::*;

    // Tests of code only one build variant compiles live in a module of their own.
    #[cfg(feature = "m-compatible")]
    mod m_compatible;
    #[cfg(not(feature = "m-compatible"))]
    mod native;

    /// A version whose writebacks dropped or added targets keeps its
    /// replication generation; nothing else that changes it does.
    #[test]
    fn a_replication_generation_outlives_its_recorded_targets_only() {
        let version = |statuses: &str, time: &str, mutation: u128, tags: &str| {
            let mut metadata = HashMap::new();
            rustfs_utils::http::insert_str(&mut metadata, rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP, time.to_owned());
            rustfs_utils::http::insert_str(
                &mut metadata,
                rustfs_utils::http::SUFFIX_REPLICATION_GENERATION,
                uuid::Uuid::from_u128(mutation).to_string(),
            );
            ObjectInfo {
                replication_status_internal: Some(statuses.to_owned()),
                user_tags: Arc::new(tags.to_owned()),
                user_defined: Arc::new(metadata),
                ..Default::default()
            }
        };
        let queued = version("arn:a=PENDING;arn:b=PENDING;arn:c=PENDING;", "t", 1, "");
        let generation = queued.replication_generation_snapshot();
        let recorded = ["arn:a", "arn:b", "arn:c"].map(str::to_owned);
        for (case, now, same) in [
            ("unchanged", queued, true),
            ("newer statuses", version("arn:a=COMPLETED;arn:b=FAILED;arn:c=PENDING;", "t", 1, ""), true),
            ("lost one", version("arn:a=COMPLETED;arn:b=PENDING;", "t", 1, ""), true),
            ("lost two", version("arn:b=PENDING;", "t", 1, ""), true),
            ("lost all", version("", "t", 1, ""), false),
            (
                "gained one",
                version("arn:a=PENDING;arn:b=PENDING;arn:c=PENDING;arn:d=PENDING;", "t", 1, ""),
                true,
            ),
            (
                "lost one, gained one",
                version("arn:a=PENDING;arn:b=PENDING;arn:d=PENDING;", "t", 1, ""),
                true,
            ),
            ("lost one, new tags", version("arn:a=PENDING;", "t", 1, "k=v"), false),
            ("lost one, new timestamp", version("arn:a=PENDING;", "u", 1, ""), false),
            ("lost one, new mutation", version("arn:a=PENDING;", "t", 2, ""), false),
            ("invalid", version("arn:a=PENDING;", "", 1, ""), false),
        ] {
            assert_eq!(now.is_replication_generation(&generation, &recorded), same, "{case}");
        }
        // Without the set the snapshot covers, a loss cannot be told apart.
        let lost = version("arn:a=PENDING;", "t", 1, "");
        assert!(!lost.is_replication_generation(&generation, &recorded[..2]));
    }

    /// Every combination of three targets, each absent or PENDING, COMPLETED
    /// or FAILED when the attempt started, now and in its result, with the
    /// owed targets unreadable or any subset. The targets are interchangeable,
    /// so each combination is checked in one order only.
    #[test]
    fn replication_target_statuses_merge_target_by_target() {
        use ReplicationStatusType::{Completed, Failed, Pending};

        #[derive(Clone)]
        struct Target {
            expected: Option<ReplicationStatusType>,
            current: Option<ReplicationStatusType>,
            next: Option<ReplicationStatusType>,
            owed: Option<bool>,
        }

        let arns = ["arn:a", "arn:b", "arn:c"];
        let statuses = [None, Some(Pending), Some(Completed), Some(Failed)];
        let (mut checked, mut superseded) = (0, 0);
        for readable in [true, false] {
            let mut cases = Vec::new();
            for expected in &statuses {
                for current in &statuses {
                    for next in &statuses {
                        for owed in if readable {
                            &[Some(true), Some(false)][..]
                        } else {
                            &[None][..]
                        } {
                            cases.push(Target {
                                expected: expected.clone(),
                                current: current.clone(),
                                next: next.clone(),
                                owed: *owed,
                            });
                        }
                    }
                }
            }
            for a in 0..cases.len() {
                for b in a..cases.len() {
                    for c in b..cases.len() {
                        let targets = [&cases[a], &cases[b], &cases[c]];
                        let map =
                            |status: fn(&Target) -> &Option<ReplicationStatusType>| -> HashMap<String, ReplicationStatusType> {
                                arns.iter()
                                    .zip(targets)
                                    .filter_map(|(arn, target)| Some(((*arn).to_owned(), status(target).clone()?)))
                                    .collect()
                            };
                        let current = map(|target| &target.current);
                        let owed: Option<HashSet<String>> = readable.then(|| {
                            arns.iter()
                                .zip(targets)
                                .filter(|(_, target)| target.owed == Some(true))
                                .map(|(arn, _)| (*arn).to_owned())
                                .collect()
                        });
                        let merged = merge_replication_target_statuses(
                            &current,
                            &map(|target| &target.expected),
                            &map(|target| &target.next),
                            &HashMap::new(),
                            owed.as_ref(),
                        );
                        let case = || {
                            targets
                                .map(|target| {
                                    format!(
                                        "expected {:?}, current {:?}, next {:?}, owed {:?}",
                                        target.expected, target.current, target.next, target.owed
                                    )
                                })
                                .join(" | ")
                        };

                        // The status that stays or is written for one target,
                        // and whether a newer one supersedes the result (the
                        // result writes no stamps here).
                        let settle = |target: &Target| match (&target.current, &target.next) {
                            (Some(current), Some(next)) if target.current == target.expected || current == next => {
                                (Some(next.clone()), false)
                            }
                            (Some(current), next) => (Some(current.clone()), next.is_some()),
                            (None, Some(next)) if target.expected.is_none() || target.owed == Some(true) => {
                                (Some(next.clone()), false)
                            }
                            (None, _) => (None, false),
                        };
                        let served = |target: &Target| target.owed != Some(false);
                        // Targets that are not owed count only if no other one
                        // has a status, and then only those already recorded.
                        let others = targets.iter().any(|target| served(target) && settle(target).0.is_some());
                        for (arn, target) in arns.iter().zip(targets) {
                            // A newer status supersedes the result whether or
                            // not the target keeps one.
                            let newer = settle(target).1;
                            let status = if served(target) || (!others && target.current.is_some()) {
                                settle(target).0
                            } else {
                                None
                            };
                            assert_eq!(merged.statuses.get(*arn), status.as_ref(), "{arn}: {}", case());
                            assert_eq!(merged.superseded.contains(*arn), newer, "{arn}: {}", case());

                            if target.current.is_some() && served(target) {
                                assert!(status.is_some(), "{arn} may be owed and vanished: {}", case());
                            }
                            if target.current.is_none() && target.expected.is_some() && target.owed != Some(true) {
                                assert!(status.is_none(), "{arn} was given up and is back: {}", case());
                            }
                            if target.current.is_some() && target.current != target.expected {
                                let kept = status.is_none() || status == target.current;
                                assert!(kept, "newer status of {arn} overwritten: {}", case());
                            }
                            superseded += usize::from(newer);
                        }
                        assert!(current.is_empty() || !merged.statuses.is_empty(), "last status dropped: {}", case());
                        // A target that is not owed cannot take a version back
                        // from completed.
                        let served_statuses: Vec<_> = targets
                            .iter()
                            .filter(|target| served(target))
                            .filter_map(|target| settle(target).0)
                            .collect();
                        if others && served_statuses.iter().all(|status| *status == Completed) {
                            assert!(merged.statuses.values().all(|status| *status == Completed), "{}", case());
                        }
                        checked += 1;
                    }
                }
            }
        }
        assert!(checked > 0 && superseded > 0);
    }

    #[test]
    fn bulk_delete_windows_share_io_permits_only_for_the_same_erasure_set_and_request() {
        let first_window = ObjectOptions {
            bulk_delete_io_budget: Some(Arc::default()),
            ..Default::default()
        };
        let second_window = first_window.clone();
        let first_set = first_window
            .bulk_delete_io_budget
            .as_ref()
            .expect("window I/O budget")
            .for_set(0, 1);
        let same_set = second_window
            .bulk_delete_io_budget
            .as_ref()
            .expect("window I/O budget")
            .for_set(0, 1);
        let _reads = first_set
            .source_reads
            .try_acquire_many(BULK_DELETE_SOURCE_READS as u32)
            .expect("reserve all permits for this set");
        let _journals = first_set
            .journal_publications
            .try_acquire_many(BULK_DELETE_JOURNAL_PUBLICATIONS as u32)
            .expect("reserve all permits for this set");
        assert!(same_set.source_reads.try_acquire().is_err());
        assert!(same_set.journal_publications.try_acquire().is_err());
        let options = second_window.bulk_delete_io_budget.expect("second window I/O budget");
        for independent in [
            options.for_set(0, 2),
            options.for_set(1, 1),
            BulkDeleteIoBudget::default().for_set(0, 1),
        ] {
            assert!(independent.source_reads.try_acquire().is_ok());
            assert!(independent.journal_publications.try_acquire().is_ok());
        }
    }

    #[test]
    fn legacy_tag_removals_do_not_restore_the_untagged_deletion_revision() {
        let incarnation = Uuid::new_v4();
        let mut fi = FileInfo {
            data_dir: Some(Uuid::new_v4()),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };
        let revision = |fi: &FileInfo| {
            let info = ObjectInfo::from_file_info(fi, "bucket", "object", false);
            assert!(info.user_tags.is_empty());
            info.deletion_revision(incarnation).unwrap()
        };
        let original = revision(&fi);
        fi.metadata.insert(AMZ_OBJECT_TAGGING.to_owned(), String::new());
        assert_ne!(revision(&fi), original);
        fi.metadata.remove(AMZ_OBJECT_TAGGING);
        fi.mod_time = Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1));
        assert_ne!(revision(&fi), original);
    }

    #[test]
    fn protection_revision_binds_body_policy_tags_and_both_lock_sections() {
        let bucket = Uuid::new_v4();
        let info = ObjectInfo {
            data_dir: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let original = info.protection_revision(bucket).expect("initial protection revision");
        assert_ne!(info.protection_revision(Uuid::new_v4()), Some(original));
        for field in [
            metadata_keys::OBJECT_LOCK_LEGAL_HOLD,
            metadata_keys::OBJECT_LOCK_MODE,
            metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE,
        ] {
            let mut changed = info.clone();
            Arc::make_mut(&mut changed.user_defined).insert(field.to_owned(), "changed".to_owned());
            assert_ne!(changed.protection_revision(bucket), Some(original));
        }
        let mut changed = info.clone();
        changed.user_tags = Arc::new("policy=denied".into());
        assert_ne!(changed.protection_revision(bucket), Some(original));
        let mut replacement = info;
        replacement.data_dir = Some(Uuid::new_v4());
        assert_ne!(replacement.protection_revision(bucket), Some(original));
        replacement.delete_marker = true;
        assert_eq!(replacement.protection_revision(bucket), None);
    }

    #[test]
    fn tag_revision_requires_consistent_generation_and_binds_the_exact_object_version() {
        let bucket = Uuid::new_v4();
        let mut info = ObjectInfo {
            data_dir: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let original = info.tag_revision(bucket).unwrap();
        info.version_id = Some(Uuid::nil());
        assert_eq!(info.tag_revision(bucket), Some(original));
        info.version_id = Some(Uuid::new_v4());
        assert_ne!(info.tag_revision(bucket), Some(original));
        info.version_id = None;
        info.user_tags = Arc::new("a=b".into());
        assert_ne!(info.tag_revision(bucket), Some(original));
        info.user_tags = Arc::default();
        info.data_dir = Some(Uuid::new_v4());
        assert_ne!(info.tag_revision(bucket), Some(original));
        assert!(info.tag_revision(Uuid::nil()).is_none());
        info.delete_marker = true;
        assert!(info.tag_revision(bucket).is_none());
        info.delete_marker = false;
        let suffix = TAG_REVISION_SUFFIX;
        for malformed in [String::new(), Uuid::nil().to_string(), "invalid".to_owned()] {
            rustfs_utils::http::insert_str(Arc::make_mut(&mut info.user_defined), suffix, malformed);
            assert!(info.tag_revision(bucket).is_none());
        }
        rustfs_utils::http::insert_str(Arc::make_mut(&mut info.user_defined), suffix, Uuid::new_v4().to_string());
        assert!(info.tag_revision(bucket).is_some());
        Arc::make_mut(&mut info.user_defined).insert(
            format!("{}{}", rustfs_utils::http::MINIO_INTERNAL_PREFIX, suffix),
            Uuid::new_v4().to_string(),
        );
        assert!(info.tag_revision(bucket).is_none());
    }

    #[test]
    fn hourly_expiry_recognizes_both_null_version_representations() {
        let mut current = ObjectInfo {
            mod_time: Some(OffsetDateTime::now_utc()),
            version_id: Some(Uuid::nil()),
            ..Default::default()
        };
        let expected = HourlyExpiryTarget::from(&current);
        current.version_id = None;
        assert!(expected.matches(&current));
        current.version_id = Some(Uuid::new_v4());
        assert!(!expected.matches(&current));
    }

    #[test]
    fn swift_expiration_target_requires_observed_generation_and_delete_at() {
        let mod_time = OffsetDateTime::now_utc();
        let data_dir = Uuid::new_v4();
        let mut current = ObjectInfo {
            mod_time: Some(mod_time),
            data_dir: Some(data_dir),
            version_id: Some(Uuid::nil()),
            etag: Some("\"etag\"".to_string()),
            user_defined: Arc::new(HashMap::from([("x-delete-at".to_string(), "100".to_string())])),
            ..Default::default()
        };
        let expected =
            SwiftExpirationTarget::new(current.version_id, current.data_dir, current.mod_time, current.etag.clone(), 100);
        assert!(expected.matches(&current));
        current.version_id = None;
        assert!(expected.matches(&current), "nil and absent version IDs are equivalent");

        let mut extended = current.clone();
        extended.user_defined = Arc::new(HashMap::from([("x-delete-at".to_string(), "200".to_string())]));
        assert!(!expected.matches(&extended), "renewed x-delete-at must invalidate the deletion");

        let mut same_etag_new_generation = current.clone();
        same_etag_new_generation.data_dir = Some(Uuid::new_v4());
        assert!(
            !expected.matches(&same_etag_new_generation),
            "same-ETag overwrite must invalidate the deletion"
        );

        let mut remodified = current.clone();
        remodified.mod_time = Some(mod_time + time::Duration::seconds(1));
        assert!(!expected.matches(&remodified));

        let mut reversioned = current.clone();
        reversioned.version_id = Some(Uuid::new_v4());
        assert!(!expected.matches(&reversioned));

        let mut reetagged = current.clone();
        reetagged.etag = Some("\"other\"".to_string());
        assert!(!expected.matches(&reetagged));

        let mut deleted = current;
        deleted.delete_marker = true;
        assert!(!expected.matches(&deleted));
    }

    #[test]
    fn replication_status_writeback_condition_remains_indirected() {
        fn assert_indirected(_: &Option<Box<ReplicationStatusWritebackCondition>>) {}

        assert_indirected(&ObjectOptions::default().replication_status_writeback);
    }

    #[test]
    fn object_lock_config_snapshot_is_bound_to_store_bucket_and_incarnation() {
        let store_id = Uuid::new_v4();
        let incarnation_id = Uuid::new_v4();
        let snapshot = ObjectLockConfigSnapshot::for_store_bucket(
            store_id,
            "source-bucket",
            incarnation_id,
            OffsetDateTime::UNIX_EPOCH,
            crate::bucket::metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
        );

        assert!(snapshot.is_for_store_bucket(store_id, "source-bucket", incarnation_id, OffsetDateTime::UNIX_EPOCH));
        assert!(!snapshot.is_for_store_bucket(Uuid::new_v4(), "source-bucket", incarnation_id, OffsetDateTime::UNIX_EPOCH));
        assert!(!snapshot.is_for_store_bucket(store_id, "other-bucket", incarnation_id, OffsetDateTime::UNIX_EPOCH));
        assert!(!snapshot.is_for_store_bucket(store_id, "source-bucket", Uuid::new_v4(), OffsetDateTime::UNIX_EPOCH));
        assert!(!snapshot.is_for_store_bucket(store_id, "source-bucket", incarnation_id, OffsetDateTime::now_utc()));
    }
    use rustfs_filemeta::{FileInfo, FileMeta, MetaCacheEntry, TRANSITION_COMPLETE};

    #[test]
    fn multipart_identity_uses_stored_parts_and_preserves_the_etag_fallback() {
        let plain_etag = "0123456789abcdef0123456789abcdef";
        let multipart_etag = "0123456789abcdef0123456789abcdef-1";
        for (case, part_count, etag, expected) in [
            ("preserved source ETag", 2, Some(plain_etag), true),
            ("missing ETag", 2, None, true),
            ("ordinary PUT", 1, Some(plain_etag), false),
            ("ordinary PUT without ETag", 1, None, false),
            ("single-part MPU", 1, Some(multipart_etag), true),
            ("legacy MPU without parts", 0, Some(multipart_etag), true),
        ] {
            let object = ObjectInfo {
                etag: etag.map(str::to_string),
                parts: Arc::new(
                    (1..=part_count)
                        .map(|number| ObjectPartInfo {
                            number,
                            ..Default::default()
                        })
                        .collect(),
                ),
                ..Default::default()
            };

            assert_eq!(object.is_multipart(), expected, "{case}");
        }
    }

    fn inline_fast_path_object(size: i64, versioned: bool) -> ObjectInfo {
        ObjectInfo {
            size,
            inlined: true,
            version_id: versioned.then(|| Uuid::from_u128(1)),
            parts: Arc::new(vec![ObjectPartInfo::default()]),
            ..Default::default()
        }
    }

    #[test]
    fn inline_fast_path_eligibility_follows_persisted_marker() {
        for (case, size, versioned, expected) in [
            ("unversioned below", 128 * 1024 - 1, false, true),
            ("unversioned exact", 128 * 1024, false, true),
            ("unversioned above", 128 * 1024 + 1, false, true),
            ("versioned below", 16 * 1024 - 1, true, true),
            ("versioned exact", 16 * 1024, true, true),
            ("versioned above", 16 * 1024 + 1, true, true),
        ] {
            assert_eq!(
                inline_fast_path_object(size, versioned).is_inline_fast_path_eligible(),
                expected,
                "{case}: object_size={size}, versioned={versioned}"
            );
        }
    }

    #[test]
    fn inline_fast_path_marker_allows_ec8_and_ec12_layout_specific_256kib_objects() {
        for data_blocks in [8, 12] {
            let object = ObjectInfo {
                size: 256 * 1024,
                data_blocks,
                parity_blocks: 4,
                inlined: true,
                version_id: Some(Uuid::from_u128(1)),
                parts: Arc::new(vec![ObjectPartInfo::default()]),
                ..Default::default()
            };

            assert!(
                object.is_inline_fast_path_eligible(),
                "the persisted inline marker must be authoritative for EC{data_blocks}+4"
            );
        }
    }

    #[test]
    fn inline_fast_path_eligibility_rejects_incompatible_object_shapes() {
        let mut object = inline_fast_path_object(128 * 1024, false);

        object.inlined = false;
        assert!(!object.is_inline_fast_path_eligible(), "non-inline objects must fall back");

        object.inlined = true;
        object.parts = Arc::new(vec![ObjectPartInfo::default(), ObjectPartInfo::default()]);
        assert!(!object.is_inline_fast_path_eligible(), "multipart objects must fall back");

        object.parts = Arc::new(vec![ObjectPartInfo::default()]);
        object.user_defined = Arc::new(HashMap::from([("x-amz-server-side-encryption".to_string(), "AES256".to_string())]));
        assert!(!object.is_inline_fast_path_eligible(), "encrypted objects must fall back");

        object.user_defined = Arc::new(HashMap::from([(
            rustfs_utils::http::internal_key_rustfs(rustfs_utils::http::SUFFIX_COMPRESSION),
            "zstd".to_string(),
        )]));
        assert!(!object.is_inline_fast_path_eligible(), "compressed objects must fall back");

        object.user_defined = Arc::default();
        object.transitioned_object.tier = "remote-tier".to_string();
        assert!(!object.is_inline_fast_path_eligible(), "transitioned objects must fall back");
    }

    #[test]
    fn minio_internal_encryption_metadata_is_not_treated_as_plaintext() {
        let object = ObjectInfo {
            user_defined: Arc::new(HashMap::from([(
                "X-Minio-Internal-Server-Side-Encryption-Sealed-Key".to_string(),
                "sealed".to_string(),
            )])),
            ..Default::default()
        };

        assert!(object.is_encrypted());
    }

    #[test]
    fn versions_after_marker_handles_null_version_marker() {
        let first_version = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
        let last_version = Uuid::parse_str("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").unwrap();
        let file_infos = rustfs_filemeta::FileInfoVersions {
            versions: vec![
                FileInfo {
                    version_id: Some(first_version),
                    ..Default::default()
                },
                FileInfo {
                    version_id: None,
                    ..Default::default()
                },
                FileInfo {
                    version_id: Some(last_version),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let versions = versions_after_marker(&file_infos, VersionMarker::Null);

        assert_eq!(versions.len(), 1);
        assert_eq!(versions[0].version_id, Some(last_version));
    }

    #[test]
    fn put_replication_state_preserves_replica_status() {
        let opts = ObjectOptions {
            delete_replication: Some(ReplicationState {
                replica_status: ReplicationStatusType::Replica,
                ..Default::default()
            }),
            ..Default::default()
        };

        let state = opts.put_replication_state();

        assert_eq!(state.composite_replication_status(), ReplicationStatusType::Replica);
        let borrowed = opts.put_replication_state_ref();
        assert!(matches!(&borrowed, Cow::Borrowed(value) if std::ptr::eq(*value, opts.delete_replication.as_ref().unwrap())));
        let filemeta = crate::bucket::replication::replication_state_to_filemeta(&borrowed);
        assert_eq!(filemeta.replica_status.as_str(), ReplicationStatusType::Replica.as_str());
    }

    #[test]
    fn object_info_replication_helpers_parse_target_status_and_reset_headers() {
        let reset_key = rustfs_utils::http::internal_key_rustfs("replication-reset-arn:target-a");
        let user_defined = HashMap::from([(reset_key, "reset-id".to_string())]);
        let object = ObjectInfo {
            replication_status_internal: Some("arn:target-a=COMPLETED;arn:target-b=FAILED;".to_string()),
            version_purge_status_internal: Some("arn:target-a=PENDING;".to_string()),
            user_defined: Arc::new(user_defined),
            ..Default::default()
        };

        let state = object.replication_state();

        assert_eq!(object.target_replication_status("arn:target-a"), ReplicationStatusType::Completed);
        assert_eq!(object.target_replication_status("arn:target-b"), ReplicationStatusType::Failed);
        assert_eq!(object.target_replication_status("arn:missing"), ReplicationStatusType::Empty);
        assert_eq!(state.targets.get("arn:target-b"), Some(&ReplicationStatusType::Failed));
        assert_eq!(state.purge_targets.get("arn:target-a"), Some(&VersionPurgeStatusType::Pending));
        assert_eq!(state.reset_statuses_map.get("arn:target-a"), Some(&"reset-id".to_string()));
    }

    #[test]
    fn versions_after_marker_handles_uuid_version_marker() {
        let first_version = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
        let last_version = Uuid::parse_str("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").unwrap();
        let file_infos = rustfs_filemeta::FileInfoVersions {
            versions: vec![
                FileInfo {
                    version_id: Some(first_version),
                    ..Default::default()
                },
                FileInfo {
                    version_id: None,
                    ..Default::default()
                },
                FileInfo {
                    version_id: Some(last_version),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let versions = versions_after_marker(&file_infos, VersionMarker::Version(first_version));

        assert_eq!(versions.len(), 2);
        assert_eq!(versions[0].version_id, None);
        assert_eq!(versions[1].version_id, Some(last_version));
    }

    #[test]
    fn versions_after_marker_preserves_stale_marker_compatibility() {
        let existing_version =
            Uuid::parse_str("11111111-2222-3333-4444-555555555555").expect("existing version UUID should parse");
        let deleted_marker = Uuid::parse_str("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").expect("delete marker UUID should parse");
        let file_infos = rustfs_filemeta::FileInfoVersions {
            versions: vec![FileInfo {
                version_id: Some(existing_version),
                ..Default::default()
            }],
            ..Default::default()
        };

        let versions = versions_after_marker(&file_infos, VersionMarker::Version(deleted_marker));

        assert_eq!(versions.len(), 1);
        assert_eq!(versions[0].version_id, Some(existing_version));
    }

    #[tokio::test]
    async fn versions_listing_applies_version_marker_only_to_first_entry() {
        let metadata = rustfs_filemeta::test_data::create_real_xlmeta().expect("test metadata should be valid");
        let entries = MetaCacheEntriesSorted {
            o: rustfs_filemeta::MetaCacheEntries(vec![
                Some(rustfs_filemeta::MetaCacheEntry {
                    name: "obj-a".to_owned(),
                    metadata: metadata.clone(),
                    ..Default::default()
                }),
                Some(rustfs_filemeta::MetaCacheEntry {
                    name: "obj-b".to_owned(),
                    metadata,
                    ..Default::default()
                }),
            ]),
            ..Default::default()
        };
        let marker_version = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();

        let objects = ObjectInfo::from_meta_cache_entries_sorted_versions(
            &entries,
            "bucket",
            "",
            None,
            Some(VersionMarker::Version(marker_version)),
        )
        .await;

        let obj_a_count = objects.iter().filter(|object| object.name == "obj-a").count();
        let obj_b_count = objects.iter().filter(|object| object.name == "obj-b").count();

        assert_eq!(obj_a_count, 2);
        assert_eq!(obj_b_count, 3);
        assert_eq!(objects.len(), 5);
    }

    #[tokio::test]
    async fn versions_listing_excludes_tier_free_versions_from_delete_marker_count() {
        let object_version_id = Uuid::new_v4();
        let remote_version_id = Uuid::new_v4();
        let free_version_id = Uuid::new_v4();
        let delete_marker_id = Uuid::new_v4();
        let base_time = OffsetDateTime::now_utc();
        let mut fm = FileMeta::new();

        fm.add_version(FileInfo {
            volume: "bucket".to_string(),
            name: "object".to_string(),
            version_id: Some(object_version_id),
            transition_status: TRANSITION_COMPLETE.to_string(),
            transitioned_objname: "remote/object".to_string(),
            transition_version_id: Some(remote_version_id),
            transition_tier: "WARM".to_string(),
            mod_time: Some(base_time),
            ..Default::default()
        })
        .expect("transitioned object version should be added");

        let mut delete_fi = FileInfo {
            volume: "bucket".to_string(),
            name: "object".to_string(),
            version_id: Some(object_version_id),
            mod_time: Some(base_time),
            ..Default::default()
        };
        delete_fi.set_tier_free_version_id(&free_version_id.to_string());
        fm.delete_version(&delete_fi)
            .expect("transitioned delete should create a free-version record");

        fm.add_version(FileInfo {
            volume: "bucket".to_string(),
            name: "object".to_string(),
            version_id: Some(delete_marker_id),
            deleted: true,
            mod_time: Some(base_time + time::Duration::seconds(1)),
            ..Default::default()
        })
        .expect("delete marker should be added");

        let entries = MetaCacheEntriesSorted {
            o: rustfs_filemeta::MetaCacheEntries(vec![Some(MetaCacheEntry {
                name: "object".to_string(),
                metadata: fm.marshal_msg().expect("metadata should marshal"),
                ..Default::default()
            })]),
            ..Default::default()
        };

        let objects = ObjectInfo::from_meta_cache_entries_sorted_versions(&entries, "bucket", "", None, None).await;

        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].name, "object");
        assert!(objects[0].delete_marker);
        assert!(objects[0].is_latest);
        assert_eq!(objects[0].num_versions, 1);
    }

    #[tokio::test]
    async fn lifecycle_versions_listing_preserves_purge_pending_versions() {
        let visible_version_id = Uuid::new_v4();
        let purge_version_id = Uuid::new_v4();
        let base_time = OffsetDateTime::now_utc();
        let mut fm = FileMeta::new();

        fm.add_version(FileInfo {
            volume: "bucket".to_string(),
            name: "object".to_string(),
            version_id: Some(purge_version_id),
            mod_time: Some(base_time),
            ..Default::default()
        })
        .expect("version pending purge should be added");
        fm.add_version(FileInfo {
            volume: "bucket".to_string(),
            name: "object".to_string(),
            version_id: Some(visible_version_id),
            mod_time: Some(base_time + time::Duration::seconds(1)),
            ..Default::default()
        })
        .expect("visible version should be added");
        fm.delete_version(&FileInfo {
            volume: "bucket".to_string(),
            name: "object".to_string(),
            version_id: Some(purge_version_id),
            replication_state_internal: Some(crate::bucket::replication::replication_state_to_filemeta(&ReplicationState {
                version_purge_status_internal: Some("arn:target-a=PENDING;".to_string()),
                purge_targets: version_purge_statuses_map("arn:target-a=PENDING;"),
                ..Default::default()
            })),
            ..Default::default()
        })
        .expect("version purge status should be persisted");

        let entries = MetaCacheEntriesSorted {
            o: rustfs_filemeta::MetaCacheEntries(vec![Some(MetaCacheEntry {
                name: "object".to_string(),
                metadata: fm.marshal_msg().expect("metadata should marshal"),
                ..Default::default()
            })]),
            ..Default::default()
        };

        let public_objects = ObjectInfo::from_meta_cache_entries_sorted_versions(&entries, "bucket", "", None, None).await;
        let lifecycle_objects =
            ObjectInfo::from_meta_cache_entries_sorted_versions_for_lifecycle(&entries, "bucket", "", None, None).await;

        assert_eq!(public_objects.len(), 1);
        assert_eq!(public_objects[0].version_id, Some(visible_version_id));
        assert_eq!(public_objects[0].num_versions, 2);
        assert_eq!(lifecycle_objects.len(), 2);
        assert!(
            lifecycle_objects
                .iter()
                .any(|object| object.version_purge_status == VersionPurgeStatusType::Pending)
        );
        assert!(lifecycle_objects.iter().all(|object| object.num_versions == 2));
    }

    #[tokio::test]
    async fn list_objects_v2_hides_objects_pending_version_purge() {
        let purge_version_id = Uuid::new_v4();
        let base_time = OffsetDateTime::now_utc();
        let mut fm = FileMeta::new();
        let object = "folder/object";

        fm.add_version(FileInfo {
            volume: "bucket".to_string(),
            name: object.to_string(),
            version_id: Some(purge_version_id),
            mod_time: Some(base_time),
            ..Default::default()
        })
        .expect("version pending purge should be added");
        fm.delete_version(&FileInfo {
            volume: "bucket".to_string(),
            name: object.to_string(),
            version_id: Some(purge_version_id),
            replication_state_internal: Some(crate::bucket::replication::replication_state_to_filemeta(&ReplicationState {
                version_purge_status_internal: Some("arn:target-a=PENDING;".to_string()),
                purge_targets: version_purge_statuses_map("arn:target-a=PENDING;"),
                ..Default::default()
            })),
            ..Default::default()
        })
        .expect("version purge status should be persisted");

        let entries = MetaCacheEntriesSorted {
            o: rustfs_filemeta::MetaCacheEntries(vec![Some(MetaCacheEntry {
                name: object.to_string(),
                metadata: fm.marshal_msg().expect("metadata should marshal"),
                ..Default::default()
            })]),
            ..Default::default()
        };

        let list_objects = ObjectInfo::from_meta_cache_entries_sorted_infos(&entries, "bucket", "", None).await;
        let delimiter_objects =
            ObjectInfo::from_meta_cache_entries_sorted_infos(&entries, "bucket", "", Some("/".to_string())).await;
        let public_versions = ObjectInfo::from_meta_cache_entries_sorted_versions(&entries, "bucket", "", None, None).await;
        let lifecycle_versions =
            ObjectInfo::from_meta_cache_entries_sorted_versions_for_lifecycle(&entries, "bucket", "", None, None).await;

        assert!(
            list_objects.is_empty(),
            "ListObjectsV2 must not publish a key hidden from public versions"
        );
        assert!(
            delimiter_objects.is_empty(),
            "delimiter ListObjectsV2 must not synthesize a prefix from a hidden key"
        );
        assert!(
            public_versions.is_empty(),
            "public ListObjectVersions hides pending version-purge records"
        );
        assert_eq!(lifecycle_versions.len(), 1, "lifecycle cleanup still needs the pending purge record");
        assert_eq!(lifecycle_versions[0].version_purge_status, VersionPurgeStatusType::Pending);
    }

    fn assert_object_info_fields_equal(left: &ObjectInfo, right: &ObjectInfo) {
        assert_eq!(left.bucket, right.bucket);
        assert_eq!(left.name, right.name);
        assert_eq!(left.storage_class, right.storage_class);
        assert_eq!(left.mod_time, right.mod_time);
        assert_eq!(left.size, right.size);
        assert_eq!(left.actual_size, right.actual_size);
        assert_eq!(left.is_dir, right.is_dir);
        assert_eq!(left.user_defined, right.user_defined);
        assert_eq!(left.parity_blocks, right.parity_blocks);
        assert_eq!(left.data_blocks, right.data_blocks);
        assert_eq!(left.version_id, right.version_id);
        assert_eq!(left.data_dir, right.data_dir);
        assert_eq!(left.delete_marker, right.delete_marker);
        assert_eq!(left.transition_version_state, right.transition_version_state);
        assert_eq!(left.restore_ongoing, right.restore_ongoing);
        assert_eq!(left.restore_expires, right.restore_expires);
        assert_eq!(left.user_tags, right.user_tags);
        assert_eq!(left.parts.len(), right.parts.len());
        assert_eq!(left.is_latest, right.is_latest);
        assert_eq!(left.content_type, right.content_type);
        assert_eq!(left.content_encoding, right.content_encoding);
        assert_eq!(left.expires, right.expires);
        assert_eq!(left.num_versions, right.num_versions);
        assert_eq!(left.successor_mod_time, right.successor_mod_time);
        assert_eq!(left.etag, right.etag);
        assert_eq!(left.inlined, right.inlined);
        assert_eq!(left.replication_status_internal, right.replication_status_internal);
        assert_eq!(left.replication_status, right.replication_status);
        assert_eq!(left.version_purge_status_internal, right.version_purge_status_internal);
        assert_eq!(left.version_purge_status, right.version_purge_status);
        assert_eq!(left.replication_decision, right.replication_decision);
        assert_eq!(left.checksum, right.checksum);
        assert_eq!(left.ec_block_size, right.ec_block_size);
    }

    fn build_multi_version_entry(bucket: &str, key: &str, versions_per_key: usize, key_index: usize) -> MetaCacheEntry {
        let base_time = OffsetDateTime::from_unix_timestamp(1_705_312_000).expect("valid base timestamp");
        let mut fm = FileMeta::new();
        for v in 0..versions_per_key {
            let vid = Uuid::from_u128(((key_index as u128 + 1) << 32) | (v as u128 + 1));
            fm.add_version(FileInfo {
                volume: bucket.to_string(),
                name: key.to_string(),
                version_id: Some(vid),
                mod_time: Some(base_time + time::Duration::seconds(v as i64)),
                size: 4096 + v as i64,
                metadata: HashMap::from([
                    ("etag".to_string(), format!("{key_index:08x}{v:08x}")),
                    ("content-type".to_string(), "application/octet-stream".to_string()),
                ]),
                ..Default::default()
            })
            .expect("test version should be added");
        }
        MetaCacheEntry {
            name: key.to_string(),
            metadata: fm.marshal_msg().expect("test metadata should marshal"),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn bounded_versions_projection_caps_materialization_to_max_keys_plus_one_and_matches_unbounded() {
        const KEYS: usize = 1_001;
        const VERSIONS_PER_KEY: usize = 100;
        const MAX_KEYS: usize = 1_000;
        const LOOKAHEAD_LIMIT: usize = MAX_KEYS + 1;

        let bucket = "bounded-versions-bench";
        let raw_entries: Vec<Option<MetaCacheEntry>> = (0..KEYS)
            .map(|idx| Some(build_multi_version_entry(bucket, &format!("key-{idx:04}"), VERSIONS_PER_KEY, idx)))
            .collect();
        let entries = MetaCacheEntriesSorted {
            o: rustfs_filemeta::MetaCacheEntries(raw_entries),
            ..Default::default()
        };

        let unbounded = ObjectInfo::from_meta_cache_entries_sorted_versions(&entries, bucket, "", None, None).await;
        let bounded =
            ObjectInfo::from_meta_cache_entries_sorted_versions_bounded(&entries, bucket, "", None, None, Some(LOOKAHEAD_LIMIT))
                .await;

        assert_eq!(unbounded.len(), KEYS * VERSIONS_PER_KEY);
        assert_eq!(bounded.len(), LOOKAHEAD_LIMIT);
        assert_eq!(bounded.capacity(), LOOKAHEAD_LIMIT);
        assert!(
            bounded.capacity() * std::mem::size_of::<ObjectInfo>()
                < unbounded.capacity() * std::mem::size_of::<ObjectInfo>() / 100
        );
        for (left, right) in bounded.iter().zip(unbounded.iter().take(LOOKAHEAD_LIMIT)) {
            assert_object_info_fields_equal(left, right);
        }
    }

    #[tokio::test]
    async fn bounded_versions_projection_skips_decoding_entries_past_limit() {
        let bucket = "bounded-skip-decode";
        let mut raw_entries = Vec::with_capacity(15);
        for idx in 0..11 {
            raw_entries.push(Some(build_multi_version_entry(bucket, &format!("key-{idx:04}"), 100, idx)));
        }
        // Entries after the 11th key are intentionally unreadable; failing on
        // decode proves bounded projection never decodes them.
        for idx in 11..15 {
            raw_entries.push(Some(MetaCacheEntry {
                name: format!("key-{idx:04}"),
                metadata: vec![0xFF, 0x00, 0xFE],
                ..Default::default()
            }));
        }
        let entries = MetaCacheEntriesSorted {
            o: rustfs_filemeta::MetaCacheEntries(raw_entries),
            ..Default::default()
        };

        let (objects, error) = ObjectInfo::from_meta_cache_entries_sorted_versions_with_purge(
            &entries,
            bucket,
            "",
            None,
            None,
            VersionProjectionOptions {
                fail_on_decode_error: true,
                max_objects: Some(1_001),
                ..Default::default()
            },
        )
        .await;
        assert!(error.is_none(), "entries beyond max_keys + 1 must not be decoded");
        assert_eq!(objects.len(), 1_001);
        assert_eq!(objects.last().expect("lookahead entry must exist").name, "key-0010");
    }

    #[tokio::test]
    async fn bounded_versions_projection_handles_zero_markers_delete_markers_null_and_purged() {
        let bucket = "bounded-mixed";
        let base_time = OffsetDateTime::from_unix_timestamp(1_705_312_000).expect("valid base timestamp");
        let purge_status = || {
            Some(crate::bucket::replication::replication_state_to_filemeta(&ReplicationState {
                version_purge_status_internal: Some("arn:target-a=PENDING;".to_string()),
                purge_targets: version_purge_statuses_map("arn:target-a=PENDING;"),
                ..Default::default()
            }))
        };

        // k0: newest -> oldest: purged_top, delete_marker_v, null version, regular_v, purged_bottom
        let purged_bottom = Uuid::from_u128(10);
        let regular_v = Uuid::from_u128(11);
        let delete_marker_v = Uuid::from_u128(12);
        let purged_top = Uuid::from_u128(13);
        let mut fm0 = FileMeta::new();
        fm0.add_version(FileInfo {
            volume: bucket.to_string(),
            name: "k0".to_string(),
            version_id: Some(purged_bottom),
            mod_time: Some(base_time),
            ..Default::default()
        })
        .expect("add purged_bottom");
        fm0.delete_version(&FileInfo {
            volume: bucket.to_string(),
            name: "k0".to_string(),
            version_id: Some(purged_bottom),
            replication_state_internal: purge_status(),
            ..Default::default()
        })
        .expect("mark purged_bottom");
        fm0.add_version(FileInfo {
            volume: bucket.to_string(),
            name: "k0".to_string(),
            version_id: Some(regular_v),
            mod_time: Some(base_time + time::Duration::seconds(1)),
            size: 111,
            ..Default::default()
        })
        .expect("add regular_v");
        fm0.add_version(FileInfo {
            volume: bucket.to_string(),
            name: "k0".to_string(),
            version_id: None,
            mod_time: Some(base_time + time::Duration::seconds(2)),
            size: 222,
            ..Default::default()
        })
        .expect("add null version");
        fm0.add_version(FileInfo {
            volume: bucket.to_string(),
            name: "k0".to_string(),
            version_id: Some(delete_marker_v),
            deleted: true,
            mod_time: Some(base_time + time::Duration::seconds(3)),
            ..Default::default()
        })
        .expect("add delete marker");
        fm0.add_version(FileInfo {
            volume: bucket.to_string(),
            name: "k0".to_string(),
            version_id: Some(purged_top),
            mod_time: Some(base_time + time::Duration::seconds(4)),
            ..Default::default()
        })
        .expect("add purged_top");
        fm0.delete_version(&FileInfo {
            volume: bucket.to_string(),
            name: "k0".to_string(),
            version_id: Some(purged_top),
            replication_state_internal: purge_status(),
            ..Default::default()
        })
        .expect("mark purged_top");

        // k1: all versions pending purge (0 visible)
        let k1_purged = Uuid::from_u128(20);
        let mut fm1 = FileMeta::new();
        fm1.add_version(FileInfo {
            volume: bucket.to_string(),
            name: "k1".to_string(),
            version_id: Some(k1_purged),
            mod_time: Some(base_time),
            ..Default::default()
        })
        .expect("add k1_purged");
        fm1.delete_version(&FileInfo {
            volume: bucket.to_string(),
            name: "k1".to_string(),
            version_id: Some(k1_purged),
            replication_state_internal: purge_status(),
            ..Default::default()
        })
        .expect("mark k1_purged");

        // k2: 2 visible versions under a slash-prefixed key to also test delimiter path
        let mut fm2 = FileMeta::new();
        for (i, id) in [30u128, 31u128].into_iter().enumerate() {
            fm2.add_version(FileInfo {
                volume: bucket.to_string(),
                name: "dir/k2".to_string(),
                version_id: Some(Uuid::from_u128(id)),
                mod_time: Some(base_time + time::Duration::seconds(i as i64)),
                size: 300 + i as i64,
                ..Default::default()
            })
            .expect("add k2 version");
        }

        let entries = MetaCacheEntriesSorted {
            o: rustfs_filemeta::MetaCacheEntries(vec![
                Some(MetaCacheEntry {
                    name: "k0".to_string(),
                    metadata: fm0.marshal_msg().expect("marshal fm0"),
                    ..Default::default()
                }),
                Some(MetaCacheEntry {
                    name: "k1".to_string(),
                    metadata: fm1.marshal_msg().expect("marshal fm1"),
                    ..Default::default()
                }),
                Some(MetaCacheEntry {
                    name: "dir/k2".to_string(),
                    metadata: fm2.marshal_msg().expect("marshal fm2"),
                    ..Default::default()
                }),
            ]),
            ..Default::default()
        };

        // max_objects = Some(0) short-circuits without materializing any ObjectInfo.
        let zero = ObjectInfo::from_meta_cache_entries_sorted_versions_bounded(&entries, bucket, "", None, None, Some(0)).await;
        assert!(zero.is_empty());

        for marker in [
            None,
            Some(VersionMarker::Version(delete_marker_v)),
            Some(VersionMarker::Null),
            Some(VersionMarker::Version(regular_v)),
        ] {
            let unbounded = ObjectInfo::from_meta_cache_entries_sorted_versions(&entries, bucket, "", None, marker).await;
            for limit in [1, 2, 3, 4, 5, 10] {
                let bounded =
                    ObjectInfo::from_meta_cache_entries_sorted_versions_bounded(&entries, bucket, "", None, marker, Some(limit))
                        .await;
                let expected_len = unbounded.len().min(limit);
                assert_eq!(bounded.len(), expected_len, "bounded length mismatch for marker={marker:?} limit={limit}");
                for (left, right) in bounded.iter().zip(unbounded.iter().take(expected_len)) {
                    assert_object_info_fields_equal(left, right);
                }
            }
        }

        // Delimiter requests keep unbounded projection even if a limit is supplied.
        let delim_unbounded =
            ObjectInfo::from_meta_cache_entries_sorted_versions(&entries, bucket, "", Some("/".to_string()), None).await;
        let delim_with_limit = ObjectInfo::from_meta_cache_entries_sorted_versions_bounded(
            &entries,
            bucket,
            "",
            Some("/".to_string()),
            None,
            Some(1),
        )
        .await;
        assert_eq!(delim_with_limit.len(), delim_unbounded.len());
        for (left, right) in delim_with_limit.iter().zip(delim_unbounded.iter()) {
            assert_object_info_fields_equal(left, right);
        }
    }

    #[test]
    fn get_actual_size_prefers_actual_size_field() {
        let info = ObjectInfo {
            size: 5,
            actual_size: 10,
            ..Default::default()
        };

        assert_eq!(info.get_actual_size().unwrap(), 10);
    }

    #[test]
    fn get_actual_size_uses_compressed_metadata_size() {
        let user_defined = {
            let mut map = HashMap::new();
            rustfs_utils::http::insert_str(&mut map, rustfs_utils::http::SUFFIX_COMPRESSION, "zstd".to_string());
            rustfs_utils::http::insert_str(&mut map, rustfs_utils::http::SUFFIX_ACTUAL_SIZE, "42".to_string());
            map
        };

        let info = ObjectInfo {
            size: 100,
            actual_size: 0,
            user_defined: Arc::new(user_defined),
            ..Default::default()
        };

        assert_eq!(info.get_actual_size().unwrap(), 42);
    }

    #[test]
    fn get_actual_size_falls_back_to_encrypted_original_size_metadata() {
        let user_defined = {
            let mut map = HashMap::new();
            map.insert("x-amz-server-side-encryption-customer-original-size".to_string(), "77".to_string());
            map
        };

        let info = ObjectInfo {
            size: 100,
            actual_size: 0,
            user_defined: Arc::new(user_defined),
            ..Default::default()
        };

        assert_eq!(info.get_actual_size().unwrap(), 77);
    }

    /// Metadata of an SSE object under MinIO's sealed object key, with nothing
    /// that records a plaintext size.
    fn minio_sealed_object_metadata(multipart: bool) -> Arc<HashMap<String, String>> {
        let mut metadata = HashMap::from([
            (
                rustfs_utils::http::MINIO_INTERNAL_ENCRYPTION_ALGORITHM_HEADER.to_string(),
                rustfs_utils::http::MINIO_INTERNAL_ENCRYPTION_SEAL_ALGORITHM.to_string(),
            ),
            (
                rustfs_utils::http::MINIO_INTERNAL_ENCRYPTION_S3_SEALED_KEY_HEADER.to_string(),
                "sealed-object-key".to_string(),
            ),
        ]);
        if multipart {
            metadata.insert(rustfs_utils::http::MINIO_INTERNAL_ENCRYPTION_MULTIPART_HEADER.to_string(), String::new());
        }
        Arc::new(metadata)
    }

    #[test]
    fn precondition_check_ignores_empty_etag_conditions() {
        let opts = ObjectOptions {
            http_preconditions: Some(HTTPPreconditions {
                if_match: Some(String::new()),
                if_none_match: Some(" ".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let info = ObjectInfo {
            mod_time: Some(OffsetDateTime::now_utc()),
            etag: Some("\"abc\"".to_string()),
            ..Default::default()
        };

        assert!(opts.precondition_check(&info).is_ok());
    }

    #[test]
    fn from_file_info_preserves_replication_decision() {
        let fi = FileInfo {
            replication_state_internal: Some(crate::bucket::replication::replication_state_to_filemeta(&ReplicationState {
                replicate_decision_str: "arn=true;false;arn:replication::1:dest;rule-id".to_string(),
                ..Default::default()
            })),
            ..Default::default()
        };

        let info = ObjectInfo::from_file_info(&fi, "bucket", "object", true);

        assert_eq!(info.replication_decision, "arn=true;false;arn:replication::1:dest;rule-id");
    }

    #[test]
    fn from_file_info_with_version_id_keeps_normalized_absent_version() {
        let fi = FileInfo {
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };

        let info = ObjectInfo::from_file_info_with_version_id(&fi, "bucket", "object", None);

        assert_eq!(info.version_id, None, "a normalized absent version must not be rewritten to nil");
    }

    #[test]
    fn from_file_info_projects_persisted_ec_block_size_for_responses() {
        let mut fi = FileInfo::new("bucket/object", 4, 2);
        fi.size = 1;
        fi.erasure.block_size = 64 * 1024;
        rustfs_utils::http::metadata_compat::insert_str(
            &mut fi.metadata,
            crate::object_api::EC_BLOCK_SIZE_INFO_INTERNAL_SUFFIX,
            "1".into(),
        );

        let quantum_keys = ["X-RustFS-Internal-EC-Read-Quantum", "x-minio-INTERNAL-ec-read-quantum"];
        for key in quantum_keys {
            fi.metadata.insert(key.to_owned(), "4096".into());
        }
        fi.metadata.insert("x-amz-meta-ec-read-quantum".into(), "public".into());

        let info = ObjectInfo::from_file_info(&fi, "bucket", "object", false);

        assert_eq!(info.effective_ec_block_size(), Some(64 * 1024));
        for key in ["x-rustfs-internal-ec-block-size", "x-minio-internal-ec-block-size"]
            .into_iter()
            .chain(quantum_keys)
        {
            assert!(
                !info.user_defined.contains_key(key),
                "the projection must not enter metadata that writers persist: {key}"
            );
        }

        assert_eq!(info.user_defined.get("x-amz-meta-ec-read-quantum").map(String::as_str), Some("public"));

        fi.erasure.block_size = 131_072;
        let info = ObjectInfo::from_file_info(&fi, "bucket", "object", false);
        assert_eq!(info.effective_ec_block_size(), Some(131_072));

        fi.transition_status = rustfs_filemeta::TRANSITION_COMPLETE.to_string();
        let info = ObjectInfo::from_file_info(&fi, "bucket", "remote-object", false);
        assert_eq!(info.effective_ec_block_size(), None);
    }

    #[test]
    fn from_owned_file_info_preserves_restored_ec_block_size_projection() {
        let mut fi = FileInfo::new("bucket/object", 4, 2);
        fi.size = 1;
        fi.erasure.block_size = 64 * 1024;
        fi.transition_status = rustfs_filemeta::TRANSITION_COMPLETE.to_string();
        let restore = rustfs_filemeta::RestoreStatus {
            is_restore_in_progress: Some(false),
            restore_expiry_date: Some(OffsetDateTime::now_utc() + time::Duration::days(1)),
        };
        fi.metadata.insert(metadata_keys::RESTORE.to_string(), restore.to_string());
        assert!(!fi.is_remote(), "the restored source has a local copy");

        let borrowed = ObjectInfo::from_file_info(&fi, "bucket", "object", false);
        let owned = ObjectInfo::from_owned_file_info(fi, "bucket", "object", false);

        assert_eq!(owned.effective_ec_block_size(), Some(64 * 1024));
        assert_eq!(borrowed.effective_ec_block_size(), Some(64 * 1024));
        assert_eq!(owned.user_defined, borrowed.user_defined);
        for key in ["x-rustfs-internal-ec-block-size", "x-minio-internal-ec-block-size"] {
            assert!(!owned.user_defined.contains_key(key), "{key}");
        }
    }

    #[test]
    fn from_file_info_reports_effective_storage_class_for_legacy_metadata() {
        for legacy_label in [
            storageclass::STANDARD_IA,
            storageclass::ONEZONE_IA,
            storageclass::INTELLIGENT_TIERING,
            storageclass::GLACIER,
        ] {
            let fi = FileInfo {
                metadata: HashMap::from([(metadata_keys::STORAGE_CLASS.to_string(), legacy_label.to_string())]),
                ..Default::default()
            };

            let info = ObjectInfo::from_file_info(&fi, "bucket", "legacy-object", true);

            assert_eq!(
                info.storage_class.as_deref(),
                Some(storageclass::STANDARD),
                "{legacy_label} was only a label and must report the effective STANDARD layout"
            );
            assert_eq!(
                info.user_defined.get(metadata_keys::STORAGE_CLASS).map(String::as_str),
                Some(legacy_label)
            );
        }
    }

    #[test]
    fn from_file_info_preserves_transitioned_tier_storage_class() {
        let fi = FileInfo {
            metadata: HashMap::from([(metadata_keys::STORAGE_CLASS.to_string(), storageclass::STANDARD_IA.to_string())]),
            transition_tier: "WARM-TIER".to_string(),
            transition_status: TRANSITION_COMPLETE.to_string(),
            ..Default::default()
        };

        let info = ObjectInfo::from_file_info(&fi, "bucket", "transitioned-object", true);

        assert_eq!(info.storage_class.as_deref(), Some("WARM-TIER"));
        assert_eq!(info.transitioned_object.tier, "WARM-TIER");
    }

    #[test]
    fn from_file_info_ignores_a_tier_name_without_a_completed_transition() {
        let fi = FileInfo {
            metadata: HashMap::from([(metadata_keys::STORAGE_CLASS.to_string(), storageclass::STANDARD_IA.to_string())]),
            transition_tier: "WARM-TIER".to_string(),
            ..Default::default()
        };

        let info = ObjectInfo::from_file_info(&fi, "bucket", "incomplete-transition", true);

        assert_eq!(info.storage_class.as_deref(), Some(storageclass::STANDARD));
        assert_eq!(info.transitioned_object.tier, "WARM-TIER");
    }

    #[test]
    fn get_actual_size_uses_compressed_parts_actual_size_when_metadata_missing() {
        let user_defined = {
            let mut map = HashMap::new();
            rustfs_utils::http::insert_str(&mut map, rustfs_utils::http::SUFFIX_COMPRESSION, "zstd".to_string());
            map
        };

        let mut info = ObjectInfo {
            size: 12,
            actual_size: 0,
            user_defined: Arc::new(user_defined),
            parts: Arc::new(vec![
                ObjectPartInfo {
                    actual_size: 4,
                    ..Default::default()
                },
                ObjectPartInfo {
                    actual_size: 5,
                    ..Default::default()
                },
            ]),
            ..Default::default()
        };

        assert_eq!(info.get_actual_size().unwrap(), 9);
        assert_eq!(info.compressed_actual_size().unwrap(), 9);

        info.actual_size = -1;
        assert_eq!(info.get_actual_size().unwrap(), 9);
        assert_eq!(info.compressed_actual_size().unwrap(), 9);

        info.user_defined = Arc::default();
        assert!(info.get_actual_size().is_err());

        info.actual_size = -2;
        assert!(info.compressed_actual_size().is_err());
    }

    #[test]
    fn get_actual_size_returns_error_when_compressed_parts_missing_and_size_mismatch() {
        let user_defined = {
            let mut map = HashMap::new();
            rustfs_utils::http::insert_str(&mut map, rustfs_utils::http::SUFFIX_COMPRESSION, "zstd".to_string());
            map
        };

        let info = ObjectInfo {
            size: 12,
            actual_size: 0,
            user_defined: Arc::new(user_defined),
            ..Default::default()
        };

        assert!(info.get_actual_size().is_err());
    }

    #[test]
    fn is_encrypted_correct_for_old_version_fileinfo() {
        let mut user_defined: HashMap<String, String> = HashMap::new();

        let metadata = vec![
            ("content-type", "text/plain"),
            ("etag", "e4336b5de4e2180a53fe2e17d03abe4f-4"),
            ("x-minio-internal-actual-size", "67108864"),
            ("x-rustfs-encryption-original-size", "67108864"),
            ("x-rustfs-internal-actual-size", "67108864"),
        ];

        metadata.into_iter().for_each(|(key, value)| {
            user_defined.insert(key.to_string(), value.to_string());
        });

        let info = ObjectInfo {
            user_defined: Arc::new(user_defined),
            ..Default::default()
        };

        assert!(!info.is_encrypted());
    }

    #[test]
    fn is_encrypted_returns_true_when_encryption_metadata_present() {
        let mut user_defined: HashMap<String, String> = HashMap::new();

        let metadata = vec![
            ("content-type", "text/plain"),
            ("etag", "f1c9645dbc14efddc7d8a322685f26eb"),
            ("x-amz-server-side-encryption", "AES256"),
            ("x-rustfs-encryption-algorithm", "AES256"),
            ("x-rustfs-encryption-iv", "Fb9moBlEBRE0D14F"),
            (
                "x-rustfs-encryption-key",
                "QUFBQUFBQUFBQUFBQUFBQTpZQk5sNnNJdmJHWWl3QmxZbCtsMTJlVlZCeXVoVml4UlV4b3JPbTNoRk5odUlYVnBPdlpXNWVyT0FTcklXMWJr",
            ),
            ("x-rustfs-encryption-key-id", "default"),
            ("x-rustfs-encryption-original-size", "10485760"),
        ];

        metadata.into_iter().for_each(|(key, value)| {
            user_defined.insert(key.to_string(), value.to_string());
        });

        let info = ObjectInfo {
            user_defined: Arc::new(user_defined),
            ..Default::default()
        };

        assert!(info.is_encrypted());
    }

    #[test]
    fn is_encrypted_handles_case_insensitive_rustfs_metadata_keys() {
        let mut user_defined: HashMap<String, String> = HashMap::new();
        user_defined.insert("X-Rustfs-Encryption-Key".to_string(), "encrypted-key".to_string());

        let info = ObjectInfo {
            user_defined: Arc::new(user_defined),
            ..Default::default()
        };

        assert!(info.is_encrypted());
    }

    #[test]
    fn decrypt_checksums_reads_plain_object_checksum() {
        let checksum = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, b"plain-object")
            .expect("test checksum should be valid");
        let checksum_key = checksum.checksum_type.to_string();
        let expected_checksum = checksum.encoded.clone();
        let info = ObjectInfo {
            checksum: Some(checksum.to_bytes(&[])),
            ..Default::default()
        };

        let (checksums, is_multipart) = info
            .decrypt_checksums(0, &HeaderMap::new())
            .expect("plain checksum should decode");

        assert!(!is_multipart);
        assert_eq!(checksums.get(&checksum_key), Some(&expected_checksum));
    }

    /// A completed upload's checksum record and the checksums of its parts, as
    /// `complete_multipart_upload` writes them, with `parts` numbered as given.
    fn multipart_checksum_info(
        checksum_type: rustfs_rio::ChecksumType,
        part_numbers: &[usize],
    ) -> (ObjectInfo, Vec<rustfs_rio::Checksum>, String) {
        let mut running = rustfs_rio::Checksum {
            checksum_type,
            ..Default::default()
        };
        let mut combined = Vec::new();
        let mut part_checksums = Vec::new();
        for number in part_numbers {
            let data = format!("payload of part {number}");
            let part = rustfs_rio::Checksum::new_from_data(checksum_type, data.as_bytes()).expect("part checksum");
            if checksum_type.full_object_requested() {
                running
                    .add_part(&part, i64::try_from(data.len()).expect("part size"))
                    .expect("add part to the full-object checksum");
            }
            combined.extend_from_slice(&part.raw);
            part_checksums.push(part);
        }
        // The record `multipart_object_checksum_record` writes.
        let mut record_type = checksum_type;
        record_type
            .merge(rustfs_rio::ChecksumType::MULTIPART)
            .merge(rustfs_rio::ChecksumType::INCLUDES_MULTIPART);
        let record = if checksum_type.full_object_requested() {
            running.checksum_type = record_type;
            running
        } else {
            rustfs_rio::Checksum::new_from_data(record_type, &combined).expect("record")
        };
        let info = ObjectInfo {
            checksum: Some(record.to_bytes(&combined)),
            parts: Arc::new(
                part_numbers
                    .iter()
                    .map(|&number| ObjectPartInfo {
                        number,
                        ..Default::default()
                    })
                    .collect(),
            ),
            ..Default::default()
        };
        (info, part_checksums, checksum_type.to_string())
    }

    #[test]
    fn decrypt_checksums_reads_each_part_checksum_of_a_multipart_record() {
        let (info, parts, key) = multipart_checksum_info(rustfs_rio::ChecksumType::from_string("sha256"), &[1, 2, 3]);

        for (index, part) in parts.iter().enumerate() {
            let (checksums, is_multipart) = info
                .decrypt_checksums(index + 1, &HeaderMap::new())
                .expect("part checksum should decode");
            assert!(is_multipart);
            assert_eq!(checksums.get(&key), Some(&part.encoded), "part {}", index + 1);
            assert_eq!(checksums.get(rustfs_utils::http::headers::AMZ_CHECKSUM_TYPE), None);
        }

        let (checksums, _) = info
            .decrypt_checksums(0, &HeaderMap::new())
            .expect("object checksum should decode");
        assert!(checksums.get(&key).is_some_and(|object| object.ends_with("-3")));
    }

    #[test]
    fn decrypt_checksums_finds_a_part_by_number_when_the_upload_skipped_numbers() {
        let (info, parts, key) = multipart_checksum_info(rustfs_rio::ChecksumType::from_string("sha256"), &[1, 3, 4]);

        for (number, part) in [1, 3, 4].into_iter().zip(&parts) {
            let (checksums, _) = info
                .decrypt_checksums(number, &HeaderMap::new())
                .expect("part checksum should decode");
            assert_eq!(checksums.get(&key), Some(&part.encoded), "part {number}");
        }

        let (checksums, is_multipart) = info
            .decrypt_checksums(2, &HeaderMap::new())
            .expect("a missing part should decode");
        assert!(checksums.is_empty());
        assert!(!is_multipart);
    }

    #[test]
    fn decrypt_checksums_keeps_the_full_object_type_for_a_part() {
        let checksum_type = rustfs_rio::ChecksumType::from_string_with_obj_type("crc32", "FULL_OBJECT");
        let (info, parts, key) = multipart_checksum_info(checksum_type, &[1, 2]);

        let (checksums, is_multipart) = info
            .decrypt_checksums(2, &HeaderMap::new())
            .expect("part checksum should decode");
        assert!(is_multipart);
        assert_eq!(checksums.get(&key), Some(&parts[1].encoded));
        assert_eq!(
            checksums
                .get(rustfs_utils::http::headers::AMZ_CHECKSUM_TYPE)
                .map(String::as_str),
            Some("FULL_OBJECT")
        );
    }

    #[test]
    fn decrypt_checksums_has_no_part_checksum_in_a_record_without_parts() {
        // A record without the MULTIPART flag, on an object of two parts.
        let checksum = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, b"whole object").expect("checksum");
        let info = ObjectInfo {
            checksum: Some(checksum.to_bytes(&[])),
            parts: Arc::new(
                [1, 2]
                    .map(|number| ObjectPartInfo {
                        number,
                        ..Default::default()
                    })
                    .to_vec(),
            ),
            ..Default::default()
        };

        for part in [1, 2] {
            let (checksums, is_multipart) = info.decrypt_checksums(part, &HeaderMap::new()).expect("record should decode");
            assert!(checksums.is_empty(), "part {part}");
            assert!(!is_multipart);
        }
    }

    #[test]
    fn decrypt_checksums_hides_encrypted_object_checksum_without_decrypt_material() {
        let checksum = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, b"encrypted-object")
            .expect("test checksum should be valid");
        let info = ObjectInfo {
            checksum: Some(checksum.to_bytes(&[])),
            user_defined: Arc::new(HashMap::from([(
                rustfs_utils::http::headers::AMZ_SERVER_SIDE_ENCRYPTION.to_string(),
                "AES256".to_string(),
            )])),
            ..Default::default()
        };

        let (checksums, is_multipart) = info
            .decrypt_checksums(0, &HeaderMap::new())
            .expect("encrypted checksum should fail closed");

        assert!(!is_multipart);
        assert!(checksums.is_empty());
        let (mut names, composite) = info.listed_checksum_algorithms();
        assert!(names.next().is_none());
        assert!(!composite);
    }

    #[test]
    fn decrypt_checksums_reads_marked_rustfs_encrypted_object_checksum() {
        let checksum = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, b"encrypted-object")
            .expect("test checksum should be valid");
        let checksum_key = checksum.checksum_type.to_string();
        let expected_checksum = checksum.encoded.clone();
        let mut user_defined =
            HashMap::from([(rustfs_utils::http::headers::AMZ_SERVER_SIDE_ENCRYPTION.to_string(), "AES256".to_string())]);
        rustfs_utils::http::insert_str(&mut user_defined, SUFFIX_PLAINTEXT_CHECKSUM, "true".to_string());
        assert_eq!(user_defined.get("x-rustfs-internal-plaintext-checksum").map(String::as_str), Some("true"));
        assert_eq!(user_defined.get("x-minio-internal-plaintext-checksum").map(String::as_str), Some("true"));
        let info = ObjectInfo {
            checksum: Some(checksum.to_bytes(&[])),
            user_defined: Arc::new(user_defined),
            ..Default::default()
        };

        let (checksums, is_multipart) = info
            .decrypt_checksums(0, &HeaderMap::new())
            .expect("marked RustFS checksum should decode");

        assert!(!is_multipart);
        assert_eq!(checksums.get(&checksum_key), Some(&expected_checksum));
        let (names, composite) = info.listed_checksum_algorithms();
        assert!(names.eq([checksum_key.as_str()]));
        assert!(!composite);
    }

    #[test]
    fn decrypt_checksums_keeps_encrypted_multipart_flag_false_for_response_paths() {
        let checksum = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, b"encrypted-object")
            .expect("test checksum should be valid");
        let info = ObjectInfo {
            checksum: Some(checksum.to_bytes(&[])),
            // Multipart ETag shape: md5-of-md5s with a part-count suffix.
            etag: Some("0123456789abcdef0123456789abcdef-3".to_string()),
            user_defined: Arc::new(HashMap::from([(
                rustfs_utils::http::headers::AMZ_SERVER_SIDE_ENCRYPTION.to_string(),
                "AES256".to_string(),
            )])),
            ..Default::default()
        };

        let (checksums, is_multipart) = info
            .decrypt_checksums(0, &HeaderMap::new())
            .expect("encrypted checksum should fail closed");

        // The response path infers COMPOSITE from is_multipart=true when the
        // checksum type is unreadable, so encrypted objects must keep the
        // flag false here even when the object itself is multipart. Callers
        // that need routing (replication) consult is_multipart() directly.
        assert!(checksums.is_empty());
        assert!(!is_multipart);
        assert!(info.is_multipart());
    }

    #[test]
    fn decrypt_checksums_keeps_encrypted_part_checksum_metadata() {
        let checksum = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, b"encrypted-object")
            .expect("test checksum should be valid");
        let part_checksums = HashMap::from([("x-amz-checksum-crc32".to_string(), "AAAAAA==".to_string())]);
        let info = ObjectInfo {
            checksum: Some(checksum.to_bytes(&[])),
            user_defined: Arc::new(HashMap::from([(
                rustfs_utils::http::headers::AMZ_SERVER_SIDE_ENCRYPTION.to_string(),
                "AES256".to_string(),
            )])),
            parts: Arc::new(vec![ObjectPartInfo {
                number: 2,
                checksums: Some(part_checksums.clone()),
                ..Default::default()
            }]),
            ..Default::default()
        };

        let (checksums, is_multipart) = info
            .decrypt_checksums(2, &HeaderMap::new())
            .expect("part checksum metadata should remain readable");

        assert!(is_multipart);
        assert_eq!(checksums, part_checksums);
    }

    #[test]
    fn objectinfo_clone_shares_arc_data_and_is_correct() {
        let mut ud = HashMap::new();
        ud.insert("content-type".to_string(), "application/octet-stream".to_string());
        ud.insert("x-custom-header".to_string(), "custom-value".to_string());

        let original = ObjectInfo {
            bucket: "test-bucket".to_string(),
            name: "test-object".to_string(),
            user_defined: Arc::new(ud),
            user_tags: Arc::new("env=prod&team=storage".to_string()),
            parts: Arc::new(vec![
                ObjectPartInfo {
                    number: 1,
                    size: 1024,
                    actual_size: 1024,
                    ..Default::default()
                },
                ObjectPartInfo {
                    number: 2,
                    size: 512,
                    actual_size: 512,
                    ..Default::default()
                },
            ]),
            size: 1536,
            etag: Some("abc123".to_string()),
            ..Default::default()
        };

        let cloned = original.clone();

        // Verify cloned values are correct
        assert_eq!(cloned.bucket, "test-bucket");
        assert_eq!(cloned.name, "test-object");
        assert_eq!(cloned.size, 1536);
        assert_eq!(cloned.etag, Some("abc123".to_string()));

        // Verify Arc fields share the same allocation
        assert!(Arc::ptr_eq(&original.user_defined, &cloned.user_defined));
        assert!(Arc::ptr_eq(&original.user_tags, &cloned.user_tags));
        assert!(Arc::ptr_eq(&original.parts, &cloned.parts));

        // Verify Arc-wrapped data is accessible through the clone
        assert_eq!(
            cloned.user_defined.get("content-type").map(String::as_str),
            Some("application/octet-stream")
        );
        assert_eq!(cloned.user_tags.as_str(), "env=prod&team=storage");
        assert_eq!(cloned.parts.len(), 2);
        assert_eq!(cloned.parts[0].number, 1);
        assert_eq!(cloned.parts[1].size, 512);

        // Verify default ObjectInfo clone also works
        let default_obj = ObjectInfo::default();
        let default_cloned = default_obj.clone();
        assert!(default_obj.user_defined.is_empty());
        assert!(default_cloned.user_defined.is_empty());
        assert!(default_cloned.user_tags.is_empty());
        assert!(default_cloned.parts.is_empty());
    }

    fn transitioned_receipt_source(
        bucket: &str,
        object: &str,
        remote_version: &str,
        version_state: rustfs_filemeta::TransitionVersionState,
        identity_hex: Option<&str>,
    ) -> ObjectInfo {
        let mut metadata = HashMap::new();
        if let Some(identity_hex) = identity_hex {
            rustfs_utils::http::metadata_compat::insert_str(
                &mut metadata,
                rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
                identity_hex.to_string(),
            );
        }
        ObjectInfo {
            bucket: bucket.to_string(),
            name: object.to_string(),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            user_defined: Arc::new(metadata),
            transitioned_object: TransitionedObject {
                name: format!("remote/{object}"),
                version_id: remote_version.to_string(),
                tier: "WARM".to_string(),
                status: TRANSITION_COMPLETE.to_string(),
                ..Default::default()
            },
            transition_version_state: version_state,
            ..Default::default()
        }
    }

    #[test]
    fn tier_free_version_receipt_matches_persisted_free_version_worker_fields() {
        let bucket = "receipt-bucket";
        let object = "archive/object.bin";
        let source_version_id = Uuid::from_u128(1);
        let local_free_version_id = Uuid::from_u128(2);
        let remote_version_id = Uuid::from_u128(3);
        let source_mod_time = OffsetDateTime::UNIX_EPOCH + time::Duration::hours(4);
        let identity_hex = "ab".repeat(32);
        let mut source_metadata = HashMap::from([
            ("etag".to_string(), "source-etag".to_string()),
            ("x-amz-meta-private".to_string(), "must-not-enter-receipt".to_string()),
        ]);
        rustfs_utils::http::metadata_compat::insert_str(
            &mut source_metadata,
            rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
            identity_hex.clone(),
        );
        let source_file_info = FileInfo {
            volume: bucket.to_string(),
            name: object.to_string(),
            version_id: Some(source_version_id),
            transition_status: TRANSITION_COMPLETE.to_string(),
            transitioned_objname: "remote/receipt-object".to_string(),
            transition_tier: "WARM".to_string(),
            transition_version_id: Some(remote_version_id),
            transition_version: Some(remote_version_id.to_string()),
            transition_version_state: rustfs_filemeta::TransitionVersionState::Exact,
            mod_time: Some(source_mod_time),
            size: 8192,
            data_dir: Some(Uuid::from_u128(4)),
            metadata: source_metadata,
            ..Default::default()
        };
        let source = ObjectInfo::from_file_info(&source_file_info, bucket, object, true);
        let mut persisted = FileMeta::new();
        persisted
            .add_version(source_file_info)
            .expect("transitioned receipt source should be persisted");
        let mut delete_file_info = FileInfo {
            volume: bucket.to_string(),
            name: object.to_string(),
            version_id: Some(source_version_id),
            mod_time: Some(source_mod_time + time::Duration::minutes(1)),
            ..Default::default()
        };
        delete_file_info.set_tier_free_version_id(&local_free_version_id.to_string());
        persisted
            .delete_version(&delete_file_info)
            .expect("transitioned source delete should create a free-version");

        let encoded = persisted.marshal_msg().expect("free-version metadata should encode");
        let decoded = FileMeta::load(&encoded).expect("free-version metadata should decode");
        let persisted_free_version = decoded
            .get_all_file_info_versions(bucket, object, true)
            .expect("decoded free-version should produce FileInfo")
            .versions
            .into_iter()
            .find(|version| version.tier_free_version())
            .expect("decoded metadata should contain the persisted free-version");
        let persisted_object_info = ObjectInfo::from_file_info(&persisted_free_version, bucket, object, true);

        let sink = TierFreeVersionReceiptSink::new();
        assert!(
            sink.record(&source, local_free_version_id)
                .expect("valid transitioned source should produce a receipt")
        );
        let mut receipts = sink.drain().expect("receipt owner should drain exactly once");
        assert_eq!(receipts.len(), 1);
        let receipt = receipts.pop().expect("one receipt should be present");

        assert_eq!(receipt.bucket, persisted_object_info.bucket);
        assert_eq!(receipt.name, persisted_object_info.name);
        assert_eq!(receipt.version_id, persisted_object_info.version_id);
        assert_eq!(receipt.mod_time, persisted_object_info.mod_time);
        assert_eq!(receipt.delete_marker, persisted_object_info.delete_marker);
        assert_eq!(receipt.transitioned_object.name, persisted_object_info.transitioned_object.name);
        assert_eq!(
            receipt.transitioned_object.version_id,
            persisted_object_info.transitioned_object.version_id
        );
        assert_eq!(receipt.transitioned_object.tier, persisted_object_info.transitioned_object.tier);
        assert_eq!(
            receipt.transitioned_object.free_version,
            persisted_object_info.transitioned_object.free_version
        );
        assert_eq!(receipt.transitioned_object.status, persisted_object_info.transitioned_object.status);
        assert_eq!(receipt.transition_version_state, persisted_object_info.transition_version_state);
        assert_eq!(
            crate::services::tier::tier::tier_destination_id_from_metadata(&receipt.user_defined)
                .expect("receipt identity should decode"),
            crate::services::tier::tier::tier_destination_id_from_metadata(&persisted_object_info.user_defined)
                .expect("persisted identity should decode")
        );
        assert_eq!(
            receipt.user_defined.len(),
            2,
            "receipt should carry only the two compatibility identity keys"
        );
        assert_eq!(
            receipt.user_defined.get("x-rustfs-internal-transition-tier-destination-id"),
            Some(&identity_hex)
        );
        assert_eq!(
            receipt.user_defined.get("x-minio-internal-transition-tier-destination-id"),
            Some(&identity_hex)
        );
        assert!(!receipt.user_defined.contains_key("x-amz-meta-private"));
        assert_eq!(receipt.size, 0);
        assert_eq!(receipt.actual_size, 0);
        assert!(receipt.parts.is_empty());
        assert!(receipt.etag.is_none());
        assert!(receipt.checksum.is_none());
        assert!(receipt.data_dir.is_none());
    }

    #[test]
    fn tier_free_version_receipt_sink_deduplicates_remote_target_and_drains_once() {
        let identity_hex = "11".repeat(32);
        let source = transitioned_receipt_source(
            "bucket",
            "object",
            "remote-version",
            rustfs_filemeta::TransitionVersionState::Exact,
            Some(&identity_hex),
        );
        let other_object = transitioned_receipt_source(
            "bucket",
            "other-object",
            "remote-version",
            rustfs_filemeta::TransitionVersionState::Exact,
            Some(&identity_hex),
        );
        let sink = TierFreeVersionReceiptSink::new();
        let clone = sink.clone();

        assert!(
            sink.record(&source, Uuid::from_u128(10))
                .expect("first physical receipt should record")
        );
        assert!(
            clone
                .record(&source, Uuid::from_u128(11))
                .expect("tuple-equivalent physical receipt should be represented")
        );
        assert!(
            clone
                .record(&other_object, Uuid::from_u128(12))
                .expect("a different logical key should retain its own task")
        );

        let mut receipts = sink.drain().expect("owner should drain shared receipts");
        receipts.sort_by(|left, right| left.name.cmp(&right.name));
        assert_eq!(receipts.len(), 2);
        assert_eq!(receipts[0].name, "object");
        assert_eq!(receipts[0].version_id, Some(Uuid::from_u128(10)));
        assert_eq!(receipts[1].name, "other-object");
        assert_eq!(receipts[1].version_id, Some(Uuid::from_u128(12)));
        assert_eq!(
            clone.drain().expect_err("a shared sink must drain only once").kind(),
            io::ErrorKind::BrokenPipe
        );
        assert_eq!(
            clone
                .record(&source, Uuid::from_u128(13))
                .expect_err("recording after drain must fail")
                .kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    #[test]
    fn tier_free_version_receipt_identity_covers_every_destructive_dimension() {
        let identity_hex = "44".repeat(32);
        let baseline = transitioned_receipt_source(
            "bucket",
            "directory/",
            "remote-version",
            rustfs_filemeta::TransitionVersionState::Exact,
            Some(&identity_hex),
        );
        let mut encoded_duplicate = baseline.clone();
        encoded_duplicate.name = "directory__XLDIR__".to_string();

        let mut variants = Vec::new();
        let mut changed = baseline.clone();
        changed.bucket = "other-bucket".to_string();
        variants.push(changed);
        let mut changed = baseline.clone();
        changed.name = "other-directory/".to_string();
        variants.push(changed);
        let mut changed = baseline.clone();
        changed.transitioned_object.tier = "COLD".to_string();
        variants.push(changed);
        let mut changed = baseline.clone();
        changed.transitioned_object.name = "remote/other-directory/".to_string();
        variants.push(changed);
        let mut changed = baseline.clone();
        changed.transitioned_object.version_id = "other-remote-version".to_string();
        variants.push(changed);
        let mut changed = baseline.clone();
        changed.transition_version_state = rustfs_filemeta::TransitionVersionState::SuspendedNull;
        changed.transitioned_object.version_id = "null".to_string();
        variants.push(changed);
        let mut changed = baseline.clone();
        rustfs_utils::http::metadata_compat::insert_str(
            Arc::make_mut(&mut changed.user_defined),
            rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
            "55".repeat(32),
        );
        variants.push(changed);

        let sink = TierFreeVersionReceiptSink::new();
        assert!(
            sink.record(&baseline, Uuid::from_u128(20))
                .expect("baseline receipt should record")
        );
        assert!(
            sink.record(&encoded_duplicate, Uuid::from_u128(21))
                .expect("the encoded spelling of one logical key should deduplicate")
        );
        for (offset, variant) in variants.iter().enumerate() {
            assert!(
                sink.record(variant, Uuid::from_u128(30 + offset as u128))
                    .expect("each distinct cleanup identity should record")
            );
        }

        let receipts = sink.drain().expect("identity matrix should drain once");
        assert_eq!(receipts.len(), 8, "every destructive identity dimension must prevent deduplication");
        let baseline_receipt = receipts
            .iter()
            .find(|receipt| {
                receipt.bucket == "bucket"
                    && receipt.name == "directory/"
                    && receipt.transitioned_object.tier == "WARM"
                    && receipt.transitioned_object.name == "remote/directory/"
                    && receipt.transitioned_object.version_id == "remote-version"
                    && receipt.transition_version_state == rustfs_filemeta::TransitionVersionState::Exact
                    && crate::services::tier::tier::tier_destination_id_from_metadata(&receipt.user_defined)
                        .is_ok_and(|identity| identity == Some([0x44; 32]))
            })
            .expect("baseline cleanup identity should remain present");
        assert_eq!(
            baseline_receipt.version_id,
            Some(Uuid::from_u128(20)),
            "deduplication must retain the first UUID"
        );
    }

    #[test]
    fn tier_free_version_receipt_source_validation_fails_closed() {
        let identity_hex = "22".repeat(32);
        for (state, remote_version) in [
            (rustfs_filemeta::TransitionVersionState::KnownDisabled, ""),
            (rustfs_filemeta::TransitionVersionState::SuspendedNull, "null"),
            (rustfs_filemeta::TransitionVersionState::Exact, "opaque-version"),
        ] {
            let source = transitioned_receipt_source("bucket", "object", remote_version, state, Some(&identity_hex));
            assert!(
                TierFreeVersionReceiptSink::new()
                    .record(&source, Uuid::new_v4())
                    .expect("canonical remote-version state should be eligible"),
                "state={state:?} remote_version={remote_version:?}"
            );
        }

        let unknown = transitioned_receipt_source(
            "bucket",
            "object",
            "opaque-version",
            rustfs_filemeta::TransitionVersionState::Unknown,
            Some(&identity_hex),
        );
        assert!(
            !TierFreeVersionReceiptSink::new()
                .record(&unknown, Uuid::new_v4())
                .expect("unknown remote version state should defer to recovery")
        );
        let missing_identity = transitioned_receipt_source(
            "bucket",
            "object",
            "opaque-version",
            rustfs_filemeta::TransitionVersionState::Exact,
            None,
        );
        assert!(
            !TierFreeVersionReceiptSink::new()
                .record(&missing_identity, Uuid::new_v4())
                .expect("missing durable identity should defer to recovery")
        );
        let invalid_exact = transitioned_receipt_source(
            "bucket",
            "object",
            "",
            rustfs_filemeta::TransitionVersionState::Exact,
            Some(&identity_hex),
        );
        assert!(
            !TierFreeVersionReceiptSink::new()
                .record(&invalid_exact, Uuid::new_v4())
                .expect("conflicting remote state should defer to recovery")
        );

        let mut conflicting = transitioned_receipt_source(
            "bucket",
            "object",
            "opaque-version",
            rustfs_filemeta::TransitionVersionState::Exact,
            Some(&identity_hex),
        );
        Arc::make_mut(&mut conflicting.user_defined)
            .insert("x-minio-internal-transition-tier-destination-id".to_string(), "33".repeat(32));
        assert_eq!(
            TierFreeVersionReceiptSink::new()
                .record(&conflicting, Uuid::new_v4())
                .expect_err("conflicting identity aliases must fail closed")
                .kind(),
            io::ErrorKind::InvalidData
        );

        let valid = transitioned_receipt_source(
            "bucket",
            "object",
            "opaque-version",
            rustfs_filemeta::TransitionVersionState::Exact,
            Some(&identity_hex),
        );
        assert_eq!(
            TierFreeVersionReceiptSink::new()
                .record(&valid, Uuid::nil())
                .expect_err("nil local free-version identity must be rejected")
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn object_options_default_does_not_allocate_lifecycle_delete_all_journal() {
        let mut opts = ObjectOptions::default();

        assert!(opts.lifecycle_delete_all_journal().is_none());
        assert!(opts.tier_free_version_receipt_sink.is_none());
        opts.ensure_lifecycle_delete_all_journal();
        assert!(opts.lifecycle_delete_all_journal().is_some());
    }

    #[tokio::test]
    async fn from_owned_file_info_matches_borrowed_and_delimiter_skips_duplicate_prefix_decode() {
        let valid_bytes = rustfs_filemeta::test_data::create_realistic_object_xlmeta().expect("realistic xl.meta");
        let mut fi = rustfs_filemeta::FileMeta::load(&valid_bytes)
            .expect("load realistic xl.meta")
            .into_fileinfo("bucket", "photos/a.jpg", "", false, false, true)
            .expect("decode fileinfo");
        fi.metadata.insert("etag".to_string(), "etag-123".to_string());
        fi.metadata.insert("md5Sum".to_string(), "md5-123".to_string());
        fi.metadata.insert("last-modified".to_string(), "ignored".to_string());
        fi.metadata
            .insert("x-amz-meta-last-modified".to_string(), "retained".to_string());
        fi.metadata.insert("expires".to_string(), "2024-01-16T10:30:00Z".to_string());
        fi.metadata
            .insert(AMZ_OBJECT_TAGGING.to_string(), "env=prod&team=storage".to_string());
        fi.metadata
            .insert(metadata_keys::STORAGE_CLASS.to_string(), "STANDARD".to_string());

        fi.set_tier_free_version();
        let borrowed = ObjectInfo::from_file_info(&fi, "bucket", "photos/a.jpg", true);
        let owned = ObjectInfo::from_owned_file_info(fi, "bucket", "photos/a.jpg", true);
        assert!(owned.inlined);
        assert!(owned.transitioned_object.free_version);
        assert_eq!(owned.etag.as_deref(), Some("etag-123"));
        assert_eq!(owned.expires, Some(time::macros::datetime!(2024-01-16 10:30 UTC)));
        assert_eq!(owned.user_tags.as_str(), "env=prod&team=storage");
        for key in [
            "etag",
            "expires",
            AMZ_OBJECT_TAGGING,
            "md5Sum",
            "last-modified",
            metadata_keys::STORAGE_CLASS,
        ] {
            assert!(!owned.user_defined.contains_key(key), "projected metadata must omit {key}");
        }
        assert_eq!(owned.user_defined.get("x-amz-meta-last-modified").map(String::as_str), Some("retained"));
        assert_eq!(
            (
                &owned.bucket,
                &owned.name,
                owned.version_id,
                owned.size,
                owned.inlined,
                owned.transitioned_object.free_version,
                &owned.etag,
                owned.expires,
                &owned.user_tags,
                &owned.user_defined,
                &owned.parts,
                &owned.storage_class
            ),
            (
                &borrowed.bucket,
                &borrowed.name,
                borrowed.version_id,
                borrowed.size,
                borrowed.inlined,
                borrowed.transitioned_object.free_version,
                &borrowed.etag,
                borrowed.expires,
                &borrowed.user_tags,
                &borrowed.user_defined,
                &borrowed.parts,
                &borrowed.storage_class
            ),
        );

        let entries = MetaCacheEntriesSorted {
            o: rustfs_filemeta::MetaCacheEntries(vec![
                Some(rustfs_filemeta::MetaCacheEntry {
                    name: "photos/a.jpg".to_string(),
                    metadata: valid_bytes,
                    cached: None,
                    reusable: false,
                }),
                Some(rustfs_filemeta::MetaCacheEntry {
                    name: "photos/b.jpg".to_string(),
                    metadata: b"corrupt-duplicate-prefix-entry".to_vec(),
                    cached: None,
                    reusable: false,
                }),
            ]),
            ..Default::default()
        };
        let grouped = ObjectInfo::from_meta_cache_entries_sorted_infos(&entries, "bucket", "", Some("/".to_string())).await;
        assert_eq!(grouped.len(), 1);
        assert!(grouped[0].is_dir);
        assert_eq!(grouped[0].name, "photos/");
    }
}
