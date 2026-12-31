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

use crate::{
    ObjectKey,
    client::LockClient,
    distributed_lock::{DistributedLock, DistributedLockGuard},
    error::Result,
    fast_lock::{FastLockGuard, LockMode},
    local_lock::LocalLock,
    types::{LockAcquireStats, LockId, LockRequest},
};
use std::sync::Arc;
use std::time::Duration;

#[cfg(test)]
mod tests;

/// Unified guard for namespace locks
/// Supports both DistributedLockGuard (for Distributed locks) and FastLockGuard (for Local locks)
#[derive(Debug)]
pub enum NamespaceLockGuard {
    /// Standard guard for Distributed locks
    Standard(DistributedLockGuard),
    /// Fast guard for Local locks using GlobalLockManager
    Fast(FastLockGuard),
}

/// Wrapper for NamespaceLock that provides convenient lock acquisition methods
/// This wrapper holds the lock instance and resource information for easy lock acquisition
#[derive(Debug)]
pub struct NamespaceLockWrapper {
    lock: NamespaceLock,
    resource: ObjectKey,
    owner: String,
}

/// Identifies the acquisition backend without granting access to other resources.
#[derive(Clone, Debug)]
pub struct WriteLockBackend(NamespaceLock);

impl WriteLockBackend {
    pub fn matches(&self, lock: &NamespaceLockWrapper) -> bool {
        self.0.shares_write_backend(&lock.lock)
    }
}

impl NamespaceLockWrapper {
    pub fn write_backend(&self) -> WriteLockBackend {
        WriteLockBackend(self.lock.clone())
    }

    /// Create a new wrapper with the lock, resource, and owner
    pub fn new(lock: NamespaceLock, resource: ObjectKey, owner: String) -> Self {
        Self { lock, resource, owner }
    }

    /// Order distributed object PUTs at a common voter before competing for the remaining votes.
    /// The table publication fence has its own FIFO on every voter.
    pub fn order_object_writes(&mut self) {
        if let NamespaceLock::Distributed(lock) = &mut self.lock
            && !crate::fast_lock::is_publication_fence(&self.resource)
        {
            lock.order_object_writes();
        }
    }

    /// Get lock owner identifier used for acquisition.
    pub fn owner(&self) -> &str {
        &self.owner
    }

    /// The exact namespace key used by this acquisition wrapper.
    pub fn resource(&self) -> &ObjectKey {
        &self.resource
    }

    /// Logical namespace label for diagnostics; local namespaces may share a manager.
    pub fn namespace(&self) -> &str {
        self.lock.namespace()
    }

    /// Whether this namespace lock dispatches across distributed voters (>1 voter).
    pub fn is_multi_voter_distributed(&self) -> bool {
        self.lock.is_multi_voter_distributed()
    }

    /// Checks that a guard acquired through this wrapper still owns the lock.
    pub fn still_holds_write_guard(&self, guard: &NamespaceLockGuard) -> bool {
        match (&self.lock, guard) {
            (NamespaceLock::Local(lock), NamespaceLockGuard::Fast(guard)) => {
                guard.key() == &self.resource && guard.mode() == LockMode::Exclusive && lock.holds_guard(guard)
            }
            (NamespaceLock::Distributed(_), NamespaceLockGuard::Standard(distributed)) => {
                distributed.lock_id().resource == self.resource
                    && distributed.is_exclusive()
                    && !guard.is_released()
                    && !guard.is_lock_lost()
            }
            _ => false,
        }
    }

    /// Acquire write lock (exclusive lock) with timeout
    /// Returns the guard if acquisition succeeds, or an error if it fails
    pub async fn get_write_lock(&self, timeout: Duration) -> std::result::Result<NamespaceLockGuard, crate::error::LockError> {
        self.lock.get_write_lock(self.resource.clone(), &self.owner, timeout).await
    }

    /// Extend a publication's existing same-key grants to this write domain.
    ///
    /// Acquire the initial distributed guard with this method and an empty slice
    /// so that individual grants can be reused. A local guard already covering
    /// this key, or an overlapping untracked distributed guard, returns an error
    /// immediately. The caller retains ownership of every guard in `held`.
    pub async fn get_write_lock_extending(
        &self,
        timeout: Duration,
        held: &[Arc<NamespaceLockGuard>],
    ) -> crate::error::Result<NamespaceLockGuard> {
        match &self.lock {
            NamespaceLock::Distributed(lock) => lock
                .extend_write_lock(self.resource.clone(), &self.owner, timeout, held)
                .await
                .map(NamespaceLockGuard::Standard),
            NamespaceLock::Local(lock) => {
                for owner in held {
                    if let NamespaceLockGuard::Fast(guard) = owner.as_ref()
                        && guard.key() == &self.resource
                        && lock.holds_guard(guard)
                    {
                        return Err(crate::LockError::already_locked(self.resource.to_string(), guard.owner().as_ref()));
                    }
                }
                self.get_write_lock(timeout).await
            }
        }
    }

    /// Acquire write lock, hinting whether local per-object queueing already observed contention.
    pub async fn get_write_lock_with_contended_hint(
        &self,
        timeout: Duration,
        contended_hint: bool,
    ) -> std::result::Result<NamespaceLockGuard, crate::error::LockError> {
        self.lock
            .get_write_lock_with_contended_hint(self.resource.clone(), &self.owner, timeout, contended_hint)
            .await
    }

    /// Acquire write lock with expected contention logs suppressed
    pub async fn get_write_lock_quiet(
        &self,
        timeout: Duration,
    ) -> std::result::Result<NamespaceLockGuard, crate::error::LockError> {
        self.lock
            .get_write_lock_quiet(self.resource.clone(), &self.owner, timeout)
            .await
    }

    /// Non-blocking exclusive leader probe: acquires immediately or returns
    /// `LockError::AlreadyLocked` on active holder contention without waiting,
    /// while preserving `LockError::Timeout` / `LockError::QuorumNotReached`
    /// for RPC timeouts and quorum transport errors.
    pub async fn try_get_write_lock_leader(
        &self,
        rpc_timeout: Duration,
    ) -> std::result::Result<NamespaceLockGuard, crate::error::LockError> {
        self.lock
            .try_get_write_lock_leader(self.resource.clone(), &self.owner, rpc_timeout)
            .await
    }

    /// Acquire read lock (shared lock) with timeout
    /// Returns the guard if acquisition succeeds, or an error if it fails
    pub async fn get_read_lock(&self, timeout: Duration) -> std::result::Result<NamespaceLockGuard, crate::error::LockError> {
        self.lock.get_read_lock(self.resource.clone(), &self.owner, timeout).await
    }

    /// Acquire a shared lock and request cache-fence proof from capable voters.
    /// Lock admission is unchanged; legacy or insufficient proof is represented
    /// by [`NamespaceLockGuard::cache_fence_proof`] returning `None`.
    pub async fn get_read_lock_with_cache_fence(
        &self,
        timeout: Duration,
    ) -> std::result::Result<NamespaceLockGuard, crate::error::LockError> {
        self.lock
            .get_read_lock_with_cache_fence(self.resource.clone(), &self.owner, timeout)
            .await
    }

    /// Acquire write locks for `resources` in one batched round using this
    /// wrapper's owner; see [`NamespaceLock::acquire_write_locks_batch`].
    /// One guard or error per resource, in `resources` order.
    pub async fn get_write_locks_batch(
        &self,
        resources: &[ObjectKey],
        timeout: Duration,
    ) -> Vec<std::result::Result<NamespaceLockGuard, crate::error::LockError>> {
        self.lock.acquire_write_locks_batch(resources, &self.owner, timeout).await
    }
}

impl NamespaceLockGuard {
    /// Get the lock ID if available (only for Standard guards)
    pub fn lock_id(&self) -> Option<&LockId> {
        match self {
            Self::Standard(guard) => Some(guard.lock_id()),
            Self::Fast(_) => None,
        }
    }

    /// Quantitative telemetry captured during lock acquisition.
    pub fn acquire_stats(&self) -> LockAcquireStats {
        match self {
            Self::Standard(guard) => guard.acquire_stats(),
            Self::Fast(guard) => guard.acquire_stats(),
        }
    }

    /// Read-quorum cache-fence proof supplied by distributed lock voters.
    /// Local fast locks and mixed/legacy cohorts return `None`.
    pub fn cache_fence_proof(&self) -> Option<&crate::CacheFenceProof> {
        match self {
            Self::Standard(guard) => guard.cache_fence_proof(),
            Self::Fast(_) => None,
        }
    }

    /// Get the object key if available (only for Fast guards)
    pub fn key(&self) -> Option<&ObjectKey> {
        match self {
            Self::Standard(_) => None,
            Self::Fast(guard) => Some(guard.key()),
        }
    }

    /// Manually release the lock early
    pub fn release(&mut self) -> bool {
        match self {
            Self::Standard(guard) => {
                // DistributedLockGuard::release() actually releases the lock and then disarms
                guard.release()
            }
            Self::Fast(guard) => guard.release(),
        }
    }

    /// Check if the lock has been released
    pub fn is_released(&self) -> bool {
        match self {
            Self::Standard(guard) => {
                // Check if the guard has been disarmed, which indicates the lock was released
                guard.is_disarmed()
            }
            Self::Fast(guard) => guard.is_released(),
        }
    }

    /// Whether the distributed guard's refresh heartbeat has observed a
    /// refresh-quorum loss (backlog#899 Phase 2). Local (fast) locks are
    /// single-node and never lose quorum, so they always report `false`.
    pub fn is_lock_lost(&self) -> bool {
        match self {
            Self::Standard(guard) => guard.is_lock_lost(),
            Self::Fast(_) => false,
        }
    }

    /// Share the loss signal when a caller deliberately forwards a mutation
    /// under an already-held distributed lock.
    pub fn lock_lost_signal(&self) -> Option<Arc<crate::distributed_lock::LockLostSignal>> {
        match self {
            Self::Standard(guard) => Some(guard.lock_lost()),
            Self::Fast(_) => None,
        }
    }

    /// Resolves when a distributed guard loses refresh quorum.
    ///
    /// Local fast locks cannot lose distributed quorum, so their future remains pending.
    pub async fn lock_lost_notified(&self) {
        match self {
            Self::Standard(guard) => {
                let signal = guard.lock_lost();
                signal.notified().await;
            }
            Self::Fast(_) => std::future::pending().await,
        }
    }
}

/// Namespace lock for managing locks by resource namespaces
/// Supports DistributedLock and LocalLock
#[derive(Clone, Debug)]
pub enum NamespaceLock {
    /// Distributed lock (distributed use case)
    Distributed(DistributedLock),
    /// Local lock using GlobalLockManager (high-performance local locking)
    Local(LocalLock),
}

impl NamespaceLock {
    /// Whether both handles acquire the same exclusive lock for a given resource.
    fn shares_write_backend(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Local(left), Self::Local(right)) => left.shares_write_backend(right),
            (Self::Distributed(left), Self::Distributed(right)) => left.shares_write_backend(right),
            _ => false,
        }
    }

    /// Create new namespace lock with single client (local use case)
    /// Uses DistributedLock with quorum=1 for single client
    pub fn new(namespace: String, client: Arc<dyn LockClient>) -> Self {
        Self::Distributed(DistributedLock::new(namespace, vec![client], 1))
    }

    /// Create namespace lock with client (compatibility)
    /// Uses DistributedLock with quorum=1 for single client
    pub fn with_client(client: Arc<dyn LockClient>) -> Self {
        Self::Distributed(DistributedLock::new("default".to_string(), vec![client], 1))
    }

    /// Create namespace lock with GlobalLockManager (high-performance local locking)
    pub fn with_local_manager(namespace: String, manager: Arc<crate::GlobalLockManager>) -> Self {
        Self::Local(LocalLock::new(namespace, manager))
    }

    /// Create a local namespace lock that shares an existing namespace allocation.
    pub fn with_local_manager_shared(namespace: Arc<str>, manager: Arc<crate::GlobalLockManager>) -> Self {
        Self::Local(LocalLock::new_shared(namespace, manager))
    }

    /// Create namespace lock with clients
    /// Uses DistributedLock with appropriate quorum
    pub fn with_clients(namespace: String, clients: Vec<Arc<dyn LockClient>>) -> Self {
        // Multiple clients: use DistributedLock with majority quorum
        let quorum = if clients.len() > 1 { (clients.len() / 2) + 1 } else { 1 };
        Self::Distributed(DistributedLock::new(namespace, clients, quorum))
    }

    /// Create namespace lock with clients and an explicit write quorum size.
    /// Shared/read locks still use the distributed read quorum derived from client count.
    /// The write quorum will be clamped into [1, clients.len()].
    pub fn with_clients_and_quorum(namespace: String, clients: Vec<Arc<dyn LockClient>>, quorum: usize) -> Self {
        Self::Distributed(DistributedLock::new(namespace, clients, quorum))
    }

    /// Create a namespace lock that shares existing namespace and client allocations.
    pub fn with_clients_and_quorum_shared(
        namespace: Arc<str>,
        clients: impl Into<Arc<[Arc<dyn LockClient>]>>,
        quorum: usize,
    ) -> Self {
        Self::Distributed(DistributedLock::new_shared(namespace, clients.into(), quorum))
    }

    /// Enable or disable canonical-coordinator serialization for distributed exclusive locks.
    pub fn with_canonical_coordinator(self, enabled: bool) -> Self {
        match self {
            Self::Distributed(lock) => Self::Distributed(lock.with_canonical_coordinator(enabled)),
            Self::Local(lock) => Self::Local(lock),
        }
    }

    /// Set the renewable write lease for this distributed namespace handle.
    /// Read locks and explicit lease requests use their own lifetimes.
    pub fn with_distributed_write_lease_ttl(mut self, ttl: Duration) -> Self {
        if let Self::Distributed(lock) = &mut self {
            lock.default_write_lease_ttl = ttl;
        }
        self
    }

    /// Attach a deterministic simulation clock to a distributed namespace lock.
    #[cfg(feature = "dst")]
    pub fn with_dst_clock(self, clock: crate::sys::DstLockClock) -> Self {
        match self {
            Self::Distributed(lock) => Self::Distributed(lock.with_dst_clock(clock)),
            Self::Local(lock) => Self::Local(lock),
        }
    }

    /// Get namespace identifier
    pub fn namespace(&self) -> &str {
        match self {
            Self::Distributed(lock) => lock.namespace(),
            Self::Local(lock) => lock.namespace(),
        }
    }

    /// Whether this namespace lock dispatches across multiple distributed voters.
    pub fn is_multi_voter_distributed(&self) -> bool {
        match self {
            Self::Distributed(lock) => lock.clients().len() > 1,
            Self::Local(_) => false,
        }
    }

    /// Get resource key for this namespace
    pub fn get_resource_key(&self, resource: &ObjectKey) -> String {
        match self {
            Self::Distributed(lock) => lock.get_resource_key(resource),
            Self::Local(lock) => lock.get_resource_key(resource),
        }
    }

    /// Acquire a lock and return a RAII guard that will release asynchronously on Drop.
    /// This is a thin wrapper around `acquire_lock` and will only create a guard when acquisition succeeds.
    pub async fn acquire_guard(&self, request: &LockRequest) -> Result<Option<NamespaceLockGuard>> {
        match self {
            Self::Distributed(lock) => lock
                .acquire_guard(request)
                .await
                .map(|opt| opt.map(NamespaceLockGuard::Standard)),
            Self::Local(lock) => lock.acquire_guard(request).await.map(|opt| opt.map(NamespaceLockGuard::Fast)),
        }
    }

    /// Convenience: acquire exclusive lock as a guard
    pub async fn lock_guard(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
        ttl: Duration,
    ) -> Result<Option<NamespaceLockGuard>> {
        match self {
            Self::Distributed(lock) => lock
                .lock_guard(resource, owner, timeout, ttl)
                .await
                .map(|opt| opt.map(NamespaceLockGuard::Standard)),
            Self::Local(lock) => lock
                .lock_guard(resource, owner, timeout, ttl)
                .await
                .map(|opt| opt.map(NamespaceLockGuard::Fast)),
        }
    }

    /// Convenience: acquire shared lock as a guard
    pub async fn rlock_guard(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
        ttl: Duration,
    ) -> Result<Option<NamespaceLockGuard>> {
        match self {
            Self::Distributed(lock) => lock
                .rlock_guard(resource, owner, timeout, ttl)
                .await
                .map(|opt| opt.map(NamespaceLockGuard::Standard)),
            Self::Local(lock) => lock
                .rlock_guard(resource, owner, timeout, ttl)
                .await
                .map(|opt| opt.map(NamespaceLockGuard::Fast)),
        }
    }

    /// Convenience: acquire a shared guard with optional cache-fence proof.
    /// Missing proof never changes whether the underlying lock reaches quorum.
    pub async fn rlock_guard_with_cache_fence(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
        ttl: Duration,
    ) -> Result<Option<NamespaceLockGuard>> {
        match self {
            Self::Distributed(lock) => lock
                .rlock_guard_with_cache_fence(resource, owner, timeout, ttl)
                .await
                .map(|opt| opt.map(NamespaceLockGuard::Standard)),
            Self::Local(lock) => lock
                .rlock_guard(resource, owner, timeout, ttl)
                .await
                .map(|opt| opt.map(NamespaceLockGuard::Fast)),
        }
    }

    /// Acquire write lock (exclusive lock) with timeout
    /// Returns the guard if acquisition succeeds, or an error if it fails
    pub async fn get_write_lock(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
    ) -> std::result::Result<NamespaceLockGuard, crate::error::LockError> {
        self.get_write_lock_with_contended_hint(resource, owner, timeout, false).await
    }

    /// Acquire write lock with an optional initiator-side hot-key contention hint.
    /// Cold objects (`contended_hint = false`) use 1-RTT parallel fanout; objects
    /// that already queued behind a same-node writer (`contended_hint = true`)
    /// serialize directly on the canonical anchor voter to prevent cross-node split votes.
    pub async fn get_write_lock_with_contended_hint(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
        contended_hint: bool,
    ) -> std::result::Result<NamespaceLockGuard, crate::error::LockError> {
        let ttl = crate::fast_lock::DEFAULT_LOCK_TIMEOUT;
        let timeout_resource = resource.clone();
        let acquired = match self {
            Self::Distributed(lock) => lock
                .lock_guard_with_contended_hint(resource, owner, timeout, lock.default_write_lease_ttl, contended_hint)
                .await
                .map(|opt| opt.map(NamespaceLockGuard::Standard)),
            Self::Local(lock) => lock
                .lock_guard(resource, owner, timeout, ttl)
                .await
                .map(|opt| opt.map(NamespaceLockGuard::Fast)),
        };
        match acquired {
            Ok(Some(guard)) => Ok(guard),
            Ok(None) => Err(crate::error::LockError::timeout(timeout_resource.to_string(), timeout)),
            Err(e) => Err(e),
        }
    }

    /// Acquire write lock while suppressing expected contention warnings
    pub async fn get_write_lock_quiet(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
    ) -> std::result::Result<NamespaceLockGuard, crate::error::LockError> {
        let ttl = crate::fast_lock::DEFAULT_LOCK_TIMEOUT;
        let timeout_resource = resource.clone();
        match self {
            Self::Distributed(lock) => match lock
                .lock_guard_quiet(resource, owner, timeout, lock.default_write_lease_ttl)
                .await
            {
                Ok(Some(guard)) => Ok(NamespaceLockGuard::Standard(guard)),
                Ok(None) => Err(crate::error::LockError::timeout(timeout_resource.to_string(), timeout)),
                Err(e) => Err(e),
            },
            Self::Local(lock) => match lock.lock_guard(resource, owner, timeout, ttl).await {
                Ok(Some(guard)) => Ok(NamespaceLockGuard::Fast(guard)),
                Ok(None) => Err(crate::error::LockError::timeout(timeout_resource.to_string(), timeout)),
                Err(e) => Err(e),
            },
        }
    }

    /// Non-blocking exclusive leader probe distinguishing active holder contention
    /// (`LockError::AlreadyLocked`) from RPC timeouts (`LockError::Timeout`) and
    /// quorum failures (`LockError::QuorumNotReached`).
    pub async fn try_get_write_lock_leader(
        &self,
        resource: ObjectKey,
        owner: &str,
        rpc_timeout: Duration,
    ) -> std::result::Result<NamespaceLockGuard, crate::error::LockError> {
        let ttl = crate::fast_lock::DEFAULT_LOCK_TIMEOUT;
        match self {
            Self::Distributed(lock) => lock
                .try_lock_guard_leader_quiet(resource, owner, rpc_timeout, lock.default_write_lease_ttl)
                .await
                .map(NamespaceLockGuard::Standard),
            Self::Local(lock) => lock
                .try_lock_guard_leader(resource, owner, ttl)
                .await
                .map(NamespaceLockGuard::Fast),
        }
    }

    /// Acquire read lock (shared lock) with timeout
    /// Returns the guard if acquisition succeeds, or an error if it fails
    pub async fn get_read_lock(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
    ) -> std::result::Result<NamespaceLockGuard, crate::error::LockError> {
        let ttl = crate::fast_lock::DEFAULT_LOCK_TIMEOUT;
        let timeout_resource = resource.clone();
        match self.rlock_guard(resource, owner, timeout, ttl).await {
            Ok(Some(guard)) => Ok(guard),
            Ok(None) => Err(crate::error::LockError::timeout(timeout_resource.to_string(), timeout)),
            Err(e) => Err(e),
        }
    }

    /// Acquire a shared lock while requesting a cache-fence proof from the
    /// existing distributed quorum. Missing proof never changes lock success.
    pub async fn get_read_lock_with_cache_fence(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
    ) -> std::result::Result<NamespaceLockGuard, crate::error::LockError> {
        let ttl = crate::fast_lock::DEFAULT_LOCK_TIMEOUT;
        let timeout_resource = resource.clone();
        match self.rlock_guard_with_cache_fence(resource, owner, timeout, ttl).await {
            Ok(Some(guard)) => Ok(guard),
            Ok(None) => Err(crate::error::LockError::timeout(timeout_resource.to_string(), timeout)),
            Err(error) => Err(error),
        }
    }

    /// Acquire exclusive locks for many independent resources in one batched
    /// round; see [`crate::distributed_lock::DistributedLock::acquire_guard_batch`].
    /// Returns one guard or error per resource, in `resources` order.
    ///
    /// This is the lock primitive bulk mutations (S3 `DeleteObjects`) should
    /// use: per-key quorum round-trips serialize a 1000-key batch, while the
    /// batched form is one wire round per lock client and stays deadlock-free
    /// without any canonical serial fallback (every lock server orders
    /// concurrent batches by the same global key order).
    pub async fn acquire_write_locks_batch(
        &self,
        resources: &[ObjectKey],
        owner: &str,
        timeout: Duration,
    ) -> Vec<std::result::Result<NamespaceLockGuard, crate::error::LockError>> {
        let ttl = crate::fast_lock::DEFAULT_LOCK_TIMEOUT;
        match self {
            Self::Distributed(lock) => lock
                .acquire_guard_batch(resources, owner, timeout, lock.default_write_lease_ttl)
                .await
                .into_iter()
                .map(|result| result.map(NamespaceLockGuard::Standard))
                .collect(),
            Self::Local(lock) => lock
                .acquire_guard_batch(resources, owner, timeout, ttl)
                .await
                .into_iter()
                .map(|result| result.map(NamespaceLockGuard::Fast))
                .collect(),
        }
    }

    /// Get health information
    pub async fn get_health(&self) -> crate::types::HealthInfo {
        let lock_stats = self.get_stats().await;
        let namespace = self.namespace().to_string();
        let mut health = crate::types::HealthInfo {
            node_id: namespace.clone(),
            lock_stats,
            ..Default::default()
        };

        match self {
            Self::Distributed(lock) => {
                // Check client status - parallelize async calls for better performance
                let clients = lock.clients();
                let client_checks: Vec<_> = clients.iter().map(|client| client.is_online()).collect();

                let results = futures::future::join_all(client_checks).await;
                let connected_clients = results.iter().filter(|&&online| online).count();

                let quorum = if clients.len() > 1 { (clients.len() / 2) + 1 } else { 1 };

                health.status = if connected_clients >= quorum {
                    crate::types::HealthStatus::Healthy
                } else {
                    crate::types::HealthStatus::Degraded
                };
                health.connected_nodes = connected_clients;
                health.total_nodes = clients.len();
            }
            Self::Local(_) => {
                // Local locks are always healthy (they use GlobalLockManager which is always available)
                health.status = crate::types::HealthStatus::Healthy;
                health.connected_nodes = 1;
                health.total_nodes = 1;
            }
        }

        health
    }

    /// Get namespace statistics
    pub async fn get_stats(&self) -> crate::types::LockStats {
        let mut stats = crate::types::LockStats::default();

        match self {
            Self::Distributed(lock) => {
                // Parallelize stats collection for better performance
                let stats_futures: Vec<_> = lock.clients().iter().map(|client| client.get_stats()).collect();

                let results = futures::future::join_all(stats_futures).await;

                for result in results {
                    match result {
                        Ok(client_stats) => {
                            stats.successful_acquires += client_stats.successful_acquires;
                            stats.failed_acquires += client_stats.failed_acquires;
                        }
                        Err(e) => {
                            tracing::debug!("Failed to get stats from client: {}", e);
                        }
                    }
                }
            }
            Self::Local(_) => {
                // Local locks use GlobalLockManager which doesn't expose detailed stats
                // Stats are tracked internally but not exposed through the same interface
                // We leave stats at default (0) for now
            }
        }

        stats
    }
}

impl Default for NamespaceLock {
    fn default() -> Self {
        use crate::client::ClientFactory;
        Self::new("default".to_string(), ClientFactory::create_local())
    }
}
