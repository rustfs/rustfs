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
    GlobalLockManager, LockManager, ObjectKey,
    error::Result,
    fast_lock::{FastLockGuard, LockMode, LockResult, ObjectLockRequest},
    types::{LockPriority, LockRequest, LockType},
};
use std::sync::Arc;
use std::time::Duration;
use tracing::warn;

const EVENT_NAMESPACE_LOCK_ACQUIRE: &str = "namespace_lock_acquire";
const LOG_COMPONENT_LOCK: &str = "lock";
const LOG_SUBSYSTEM_NAMESPACE: &str = "namespace";

/// Local lock handler using GlobalLockManager
/// Directly uses FastObjectLockManager for high-performance local locking
#[derive(Clone, Debug)]
pub struct LocalLock {
    /// Global lock manager for fast local locks
    manager: Arc<GlobalLockManager>,
    /// Namespace identifier
    namespace: Arc<str>,
}

impl LocalLock {
    pub(crate) fn shares_write_backend(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.manager, &other.manager)
    }

    pub(crate) fn holds_guard(&self, guard: &FastLockGuard) -> bool {
        matches!(self.manager.as_ref(), GlobalLockManager::Enabled(manager) if guard.is_held_on(manager.get_shard(guard.key())))
    }

    /// Create new local lock
    pub fn new(namespace: String, manager: Arc<GlobalLockManager>) -> Self {
        Self::new_shared(namespace.into(), manager)
    }

    /// Create a local lock that shares an existing namespace allocation.
    pub(crate) fn new_shared(namespace: Arc<str>, manager: Arc<GlobalLockManager>) -> Self {
        Self { namespace, manager }
    }

    /// Get namespace identifier
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// Get resource key for this namespace
    pub fn get_resource_key(&self, resource: &ObjectKey) -> String {
        format!("{}:{}", self.namespace, resource)
    }

    /// Acquire a lock and return a RAII guard
    pub(crate) async fn acquire_guard(&self, request: &LockRequest) -> Result<Option<FastLockGuard>> {
        // Convert LockRequest to ObjectLockRequest
        let object_key = request.resource.clone();
        let mode = match request.lock_type {
            LockType::Exclusive => LockMode::Exclusive,
            LockType::Shared => LockMode::Shared,
        };
        let owner: Arc<str> = Arc::from(request.owner.as_str());

        // Convert LockPriority from types::LockPriority to fast_lock::types::LockPriority
        let fast_priority = match request.priority {
            LockPriority::Low => crate::fast_lock::types::LockPriority::Low,
            LockPriority::Normal => crate::fast_lock::types::LockPriority::Normal,
            LockPriority::High => crate::fast_lock::types::LockPriority::High,
            LockPriority::Critical => crate::fast_lock::types::LockPriority::Critical,
        };

        let object_request = ObjectLockRequest {
            key: object_key,
            mode,
            owner,
            acquire_timeout: request.acquire_timeout,
            lock_timeout: request.ttl,
            priority: fast_priority,
        };

        match self.manager.acquire_lock_fast(object_request).await {
            Ok(guard) => Ok(Some(guard)),
            Err(err) => {
                if !request.suppress_contention_logs {
                    self.log_timeout_with_holder(
                        &request.resource,
                        request.lock_type,
                        &request.owner,
                        request.acquire_timeout,
                        &err,
                    );
                }
                Ok(None)
            }
        }
    }

    fn log_timeout_with_holder(&self, resource: &ObjectKey, mode: LockType, owner: &str, timeout: Duration, err: &LockResult) {
        use crate::sys::LockClock as _;
        let local_holder = crate::client::format_lock_holder_diagnostic_at(
            self.manager.get_lock_info(resource).as_ref(),
            self.manager.runtime().now_system(),
        );
        warn!(
            event = EVENT_NAMESPACE_LOCK_ACQUIRE,
            component = LOG_COMPONENT_LOCK,
            subsystem = LOG_SUBSYSTEM_NAMESPACE,
            state = "timeout",
            namespace = %self.namespace,
            resource = %resource,
            mode = ?mode,
            owner = %owner,
            timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
            failure = ?err,
            local_holder = %local_holder,
            "Local namespace lock acquisition timed out"
        );
    }

    /// Convenience: acquire exclusive lock as a guard
    pub async fn lock_guard(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
        ttl: Duration,
    ) -> Result<Option<FastLockGuard>> {
        let diag_resource = resource.clone();
        let object_request = ObjectLockRequest::new_write(resource, owner)
            .with_acquire_timeout(timeout)
            .with_lock_timeout(ttl);
        match self.manager.acquire_lock_fast(object_request).await {
            Ok(guard) => Ok(Some(guard)),
            Err(err) => {
                self.log_timeout_with_holder(&diag_resource, LockType::Exclusive, owner, timeout, &err);
                Ok(None)
            }
        }
    }

    /// Non-blocking exclusive leader probe: acquires immediately or returns
    /// `LockError::AlreadyLocked` when another owner actively holds the lock.
    pub async fn try_lock_guard_leader(&self, resource: ObjectKey, owner: &str, ttl: Duration) -> Result<FastLockGuard> {
        let err_resource = resource.to_string();
        let object_request = ObjectLockRequest::new_write(resource, owner)
            .with_acquire_timeout(Duration::ZERO)
            .with_lock_timeout(ttl);
        self.manager
            .acquire_lock_fast(object_request)
            .await
            .map_err(|_| crate::error::LockError::already_locked(err_resource, "active-leader"))
    }

    /// Convenience: acquire shared lock as a guard
    pub async fn rlock_guard(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
        ttl: Duration,
    ) -> Result<Option<FastLockGuard>> {
        let diag_resource = resource.clone();
        let object_request = ObjectLockRequest::new_read(resource, owner)
            .with_acquire_timeout(timeout)
            .with_lock_timeout(ttl);
        match self.manager.acquire_lock_fast(object_request).await {
            Ok(guard) => Ok(Some(guard)),
            Err(err) => {
                self.log_timeout_with_holder(&diag_resource, LockType::Shared, owner, timeout, &err);
                Ok(None)
            }
        }
    }

    /// Acquire exclusive locks for many independent resources in one batched
    /// pass; see [`crate::distributed_lock::DistributedLock::acquire_guard_batch`].
    /// The manager's batch acquire sorts every request into one global
    /// (shard, key) order, so concurrent batches cannot deadlock. Returns one
    /// guard or error per resource, in `resources` order.
    pub async fn acquire_guard_batch(
        &self,
        resources: &[ObjectKey],
        owner: &str,
        timeout: Duration,
        ttl: Duration,
    ) -> Vec<Result<FastLockGuard>> {
        if resources.is_empty() {
            return Vec::new();
        }
        let batch = crate::fast_lock::BatchLockRequest {
            requests: resources
                .iter()
                .map(|resource| {
                    ObjectLockRequest::new_write(resource.clone(), owner)
                        .with_acquire_timeout(timeout)
                        .with_lock_timeout(ttl)
                })
                .collect(),
            owner: owner.into(),
            all_or_nothing: false,
        };
        let outcome = self.manager.acquire_locks_batch_fast(batch).await;
        let mut guards = outcome
            .successful_locks
            .into_iter()
            .zip(outcome.guards)
            .collect::<std::collections::HashMap<ObjectKey, FastLockGuard>>();
        let failures = outcome
            .failed_locks
            .into_iter()
            .collect::<std::collections::HashMap<ObjectKey, LockResult>>();
        let mut seen_acquired = std::collections::HashSet::with_capacity(resources.len());
        resources
            .iter()
            .map(|resource| {
                if let Some(guard) = guards.remove(resource) {
                    seen_acquired.insert(resource.clone());
                    return Ok(guard);
                }
                if seen_acquired.contains(resource) {
                    return Err(crate::error::LockError::AlreadyLocked {
                        resource: resource.to_string(),
                        owner: owner.to_string(),
                    });
                }
                match failures.get(resource) {
                    Some(LockResult::Timeout) => Err(crate::error::LockError::timeout(resource.to_string(), timeout)),
                    Some(LockResult::Conflict { current_owner, .. }) => Err(crate::error::LockError::AlreadyLocked {
                        resource: resource.to_string(),
                        owner: current_owner.to_string(),
                    }),
                    Some(LockResult::Acquired) | None => {
                        Err(crate::error::LockError::internal("batch lock acquire returned no outcome for key"))
                    }
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::LockError;

    #[tokio::test]
    async fn acquire_guard_batch_reports_timeout_or_conflict_for_every_contended_duplicate_slot() {
        let manager = Arc::new(GlobalLockManager::new());
        let local = LocalLock::new("ns".to_string(), Arc::clone(&manager));
        let k1 = ObjectKey::new("bucket", "contended-dup");

        let holder = local
            .acquire_guard_batch(std::slice::from_ref(&k1), "holder", Duration::from_millis(200), Duration::from_secs(5))
            .await;
        assert_eq!(holder.len(), 1);
        assert!(holder[0].is_ok());

        let outcomes = local
            .acquire_guard_batch(
                &[k1.clone(), k1.clone(), k1.clone()],
                "contender",
                Duration::from_millis(40),
                Duration::from_secs(5),
            )
            .await;
        assert_eq!(outcomes.len(), 3);
        for (slot, res) in outcomes.into_iter().enumerate() {
            match res {
                Err(LockError::Timeout { .. } | LockError::AlreadyLocked { .. }) => {}
                other => panic!("slot {slot} must report timeout/conflict, not internal error: {other:?}"),
            }
        }

        drop(holder);
        manager.shutdown().await;
    }
}
