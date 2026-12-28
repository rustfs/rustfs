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

use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::warn;

use crate::LockError;
use crate::fast_lock::{
    guard::FastLockGuard,
    manager_trait::LockManager,
    metrics::{AggregatedMetrics, GlobalMetrics},
    shard::LockShard,
    types::{BatchLockRequest, BatchLockResult, LockConfig, LockResult, ObjectKey, ObjectLockInfo, ObjectLockRequest},
};
use crate::sys::{LockClock as _, LockRuntime};

/// High-performance object lock manager
#[derive(Debug)]
pub struct FastObjectLockManager {
    pub shards: Vec<Arc<LockShard>>,
    shard_mask: usize,
    config: LockConfig,
    runtime: LockRuntime,
    metrics: Arc<GlobalMetrics>,
    cleanup_handle: RwLock<Option<tokio::task::JoinHandle<()>>>,
}

impl FastObjectLockManager {
    /// Create new lock manager with default config
    pub fn new() -> Self {
        Self::with_config(LockConfig::default())
    }

    /// Create new lock manager with custom config
    pub fn with_config(config: LockConfig) -> Self {
        Self::with_config_and_runtime(config, LockRuntime::default())
    }

    /// Create new lock manager with custom config, returning an explicit error for invalid input.
    pub fn try_with_config(config: LockConfig) -> crate::Result<Self> {
        Self::validate_config(&config)?;
        Ok(Self::build(config, LockRuntime::default()))
    }

    /// Create a lock manager bound to a deterministic simulation clock.
    #[cfg(feature = "dst")]
    pub fn with_dst_clock(clock: crate::sys::DstLockClock) -> Self {
        Self::with_config_and_dst_clock(LockConfig::default(), clock)
    }

    /// Create a lock manager with custom config and a deterministic simulation clock.
    #[cfg(feature = "dst")]
    pub fn with_config_and_dst_clock(config: LockConfig, clock: crate::sys::DstLockClock) -> Self {
        Self::with_config_and_runtime(config, LockRuntime::from_dst(clock))
    }

    pub(crate) fn with_config_and_runtime(config: LockConfig, runtime: LockRuntime) -> Self {
        if let Err(err) = Self::validate_config(&config) {
            warn!(
                error = %err,
                shard_count = config.shard_count,
                fallback_shard_count = crate::fast_lock::DEFAULT_SHARD_COUNT,
                "Invalid lock manager configuration, falling back to defaults"
            );
            return Self::build(LockConfig::default(), runtime);
        }

        Self::build(config, runtime)
    }

    pub(crate) fn runtime(&self) -> &LockRuntime {
        &self.runtime
    }

    fn validate_config(config: &LockConfig) -> crate::Result<()> {
        if config.shard_count == 0 || !config.shard_count.is_power_of_two() {
            return Err(LockError::configuration(format!(
                "shard count must be a non-zero power of 2, got {}",
                config.shard_count
            )));
        }
        Ok(())
    }

    fn build(config: LockConfig, runtime: LockRuntime) -> Self {
        let shard_count = config.shard_count;

        let shards: Vec<Arc<LockShard>> = (0..shard_count)
            .map(|i| Arc::new(LockShard::with_runtime(i, runtime.clone())))
            .collect();

        let metrics = Arc::new(GlobalMetrics::with_runtime(shard_count, runtime.clone()));

        let manager = Self {
            shards,
            shard_mask: shard_count - 1,
            config,
            runtime,
            metrics,
            cleanup_handle: RwLock::new(None),
        };

        // Start background cleanup task
        manager.start_cleanup_task();
        manager
    }

    /// Acquire object lock
    pub async fn acquire_lock(&self, request: ObjectLockRequest) -> Result<FastLockGuard, LockResult> {
        self.get_shard(&request.key).acquire_guard(request, false).await
    }

    /// Acquire shared (read) lock
    pub async fn acquire_read_lock(&self, key: ObjectKey, owner: impl Into<Arc<str>>) -> Result<FastLockGuard, LockResult> {
        let request = ObjectLockRequest::new_read(key, owner);
        self.acquire_lock(request).await
    }

    /// Acquire shared (read) lock for specific version
    pub async fn acquire_write_lock(&self, key: ObjectKey, owner: impl Into<Arc<str>>) -> Result<FastLockGuard, LockResult> {
        let request = ObjectLockRequest::new_write(key, owner);
        self.acquire_lock(request).await
    }

    /// Acquire high-priority read lock - optimized for database queries
    pub async fn acquire_high_priority_read_lock(
        &self,
        key: ObjectKey,
        owner: impl Into<Arc<str>>,
    ) -> Result<FastLockGuard, LockResult> {
        let request = ObjectLockRequest::new_read(key, owner).with_priority(crate::fast_lock::types::LockPriority::High);
        self.acquire_lock(request).await
    }

    /// Acquire high-priority write lock - optimized for database queries
    pub async fn acquire_high_priority_write_lock(
        &self,
        key: ObjectKey,
        owner: impl Into<Arc<str>>,
    ) -> Result<FastLockGuard, LockResult> {
        let request = ObjectLockRequest::new_write(key, owner).with_priority(crate::fast_lock::types::LockPriority::High);
        self.acquire_lock(request).await
    }

    /// Acquire critical priority read lock - for system operations
    pub async fn acquire_critical_read_lock(
        &self,
        key: ObjectKey,
        owner: impl Into<Arc<str>>,
    ) -> Result<FastLockGuard, LockResult> {
        let request = ObjectLockRequest::new_read(key, owner).with_priority(crate::fast_lock::types::LockPriority::Critical);
        self.acquire_lock(request).await
    }

    /// Acquire critical priority write lock - for system operations
    pub async fn acquire_critical_write_lock(
        &self,
        key: ObjectKey,
        owner: impl Into<Arc<str>>,
    ) -> Result<FastLockGuard, LockResult> {
        let request = ObjectLockRequest::new_write(key, owner).with_priority(crate::fast_lock::types::LockPriority::Critical);
        self.acquire_lock(request).await
    }

    /// Acquire multiple locks atomically - optimized version
    pub async fn acquire_locks_batch(&self, batch_request: BatchLockRequest) -> BatchLockResult {
        // Pre-sort requests by (shard_id, key, owner) to avoid cross-owner deadlocks
        // and place same-owner duplicate-key requests adjacent for coalescing.
        let mut sorted_requests = batch_request.requests;
        sorted_requests.sort_unstable_by(|a, b| {
            let shard_a = a.key.shard_index(self.shard_mask);
            let shard_b = b.key.shard_index(self.shard_mask);
            shard_a
                .cmp(&shard_b)
                .then_with(|| a.key.cmp(&b.key))
                .then_with(|| a.owner.cmp(&b.owner))
        });

        // Coalesce duplicate requests targeting the same (key, owner) within the batch
        // (upgrading Shared + Exclusive -> Exclusive and preserving max priority/timeouts)
        // so a single owner never self-deadlocks against its own earlier guard.
        let coalesced_requests = Self::coalesce_same_owner_requests(sorted_requests);

        // Preserve shard order so every concurrent batch acquires locks in the same global order.
        let shard_groups = self.group_requests_by_shard(coalesced_requests);

        // Choose strategy based on request type
        if batch_request.all_or_nothing {
            self.acquire_locks_two_phase_commit(&shard_groups).await
        } else {
            self.acquire_locks_best_effort(&shard_groups).await
        }
    }

    /// Coalesce adjacent requests that share the same `(key, owner)` into one strongest request.
    fn coalesce_same_owner_requests(sorted_requests: Vec<ObjectLockRequest>) -> Vec<ObjectLockRequest> {
        let mut coalesced: Vec<ObjectLockRequest> = Vec::with_capacity(sorted_requests.len());
        for req in sorted_requests {
            if let Some(prev) = coalesced.last_mut()
                && prev.key == req.key
                && prev.owner == req.owner
            {
                if req.mode == crate::fast_lock::types::LockMode::Exclusive {
                    prev.mode = crate::fast_lock::types::LockMode::Exclusive;
                }
                if req.priority > prev.priority {
                    prev.priority = req.priority;
                }
                if req.acquire_timeout > prev.acquire_timeout {
                    prev.acquire_timeout = req.acquire_timeout;
                }
                if req.lock_timeout > prev.lock_timeout {
                    prev.lock_timeout = req.lock_timeout;
                }
                continue;
            }
            coalesced.push(req);
        }
        coalesced
    }

    /// Group requests by shard with proper fallback handling
    fn group_requests_by_shard(&self, requests: Vec<ObjectLockRequest>) -> Vec<(usize, Vec<ObjectLockRequest>)> {
        let mut shard_groups: Vec<(usize, Vec<ObjectLockRequest>)> = Vec::new();

        for request in requests {
            let shard_id = request.key.shard_index(self.shard_mask);
            match shard_groups.last_mut() {
                Some((last_shard_id, grouped_requests)) if *last_shard_id == shard_id => grouped_requests.push(request),
                _ => shard_groups.push((shard_id, vec![request])),
            }
        }

        shard_groups
    }

    /// Best effort acquisition (allows partial success)
    async fn acquire_locks_best_effort(&self, shard_groups: &[(usize, Vec<ObjectLockRequest>)]) -> BatchLockResult {
        let mut all_successful = Vec::new();
        let mut all_failed = Vec::new();
        let mut guards = Vec::new();

        for (shard_id, requests) in shard_groups {
            let shard = self.shards[*shard_id].clone();

            for request in requests {
                match shard.acquire_guard(request.clone(), true).await {
                    Ok(guard) => {
                        all_successful.push(guard.key().clone());
                        guards.push(guard);
                    }
                    Err(err) => all_failed.push((request.key.clone(), err)),
                }
            }
        }

        let all_acquired = all_failed.is_empty();
        BatchLockResult {
            successful_locks: all_successful,
            failed_locks: all_failed,
            all_acquired,
            guards,
        }
    }

    /// Two-phase commit for atomic acquisition
    async fn acquire_locks_two_phase_commit(&self, shard_groups: &[(usize, Vec<ObjectLockRequest>)]) -> BatchLockResult {
        // Phase 1: Try to acquire all locks
        let mut acquired_guards = Vec::new();
        let mut failed_locks = Vec::new();

        'outer: for (shard_id, requests) in shard_groups {
            let shard = self.shards[*shard_id].clone();

            for request in requests {
                match shard.acquire_guard(request.clone(), false).await {
                    Ok(guard) => acquired_guards.push(guard),
                    Err(err) => {
                        failed_locks.push((request.key.clone(), err));
                        break 'outer; // Stop on first failure
                    }
                }
            }
        }

        // Phase 2: If any failed, release all acquired locks with error tracking
        if !failed_locks.is_empty() {
            // Drop guards to release any acquired locks.
            drop(acquired_guards);
            return BatchLockResult {
                successful_locks: Vec::new(),
                failed_locks,
                all_acquired: false,
                guards: Vec::new(),
            };
        }

        let successful_locks = acquired_guards.iter().map(|guard| guard.key().clone()).collect();
        BatchLockResult {
            successful_locks,
            failed_locks: Vec::new(),
            all_acquired: true,
            guards: acquired_guards,
        }
    }

    /// Get lock information for monitoring
    pub fn get_lock_info(&self, key: &crate::fast_lock::types::ObjectKey) -> Option<crate::fast_lock::types::ObjectLockInfo> {
        let shard = self.get_shard(key);
        shard.get_lock_info(key)
    }

    /// Enumerate every currently held lock across all shards.
    ///
    /// Powers the admin "top locks" view. Order is shard-then-insertion and is
    /// not otherwise stable across calls.
    pub fn list_locks(&self) -> Vec<crate::fast_lock::types::ObjectLockInfo> {
        self.list_locks_with_holder_counts()
            .into_iter()
            .map(|(info, _)| info)
            .collect()
    }

    /// Enumerate held locks with the number of guards represented by each owner.
    pub fn list_locks_with_holder_counts(&self) -> Vec<(crate::fast_lock::types::ObjectLockInfo, u32)> {
        let mut infos = Vec::new();
        for shard in &self.shards {
            infos.extend(shard.list_locks_with_holder_counts());
        }
        infos
    }

    /// Enumerate held locks with holder counts and stable holder identities.
    pub fn list_locks_with_holder_generations(&self) -> Vec<(crate::fast_lock::types::ObjectLockInfo, u32, Option<Vec<u64>>)> {
        let mut infos = Vec::new();
        for shard in &self.shards {
            infos.extend(shard.list_locks_with_holder_generations());
        }
        infos
    }

    /// Revoke only the observed owner and mode if its complete sorted grant
    /// set still matches the observation. Never fall back to a resource unlock.
    pub fn force_unlock_holder(&self, holder: &ObjectLockInfo, generation: &[u64]) -> bool {
        self.get_shard(&holder.key).force_release_holder(holder, generation)
    }

    /// Force-release every holder of the lock on `key`.
    ///
    /// Returns the number of owners released (0 if the resource was not locked).
    /// Revokes the registered grants before freeing the resource for another
    /// acquisition. Intended for administrative recovery of a stuck resource.
    pub fn force_unlock(&self, key: &crate::fast_lock::types::ObjectKey) -> usize {
        let shard = self.get_shard(key);
        shard.force_release_all(key)
    }

    /// Get aggregated metrics
    pub fn get_metrics(&self) -> crate::fast_lock::metrics::AggregatedMetrics {
        let shard_metrics: Vec<_> = self.shards.iter().map(|shard| shard.metrics().snapshot()).collect();

        self.metrics.aggregate_shard_metrics(&shard_metrics)
    }

    /// Get total number of active locks across all shards
    pub fn total_lock_count(&self) -> usize {
        self.shards.iter().map(|shard| shard.lock_count()).sum()
    }

    /// Return aggregate live holder and waiter counts without collecting lock names.
    pub fn current_lock_counts(&self) -> (u64, u64) {
        self.count_locks(None)
    }

    /// Return live holder and waiter counts for namespace keys in `bucket`.
    pub fn current_lock_counts_for_bucket(&self, bucket: &str) -> (u64, u64) {
        self.count_locks(Some(bucket))
    }

    fn count_locks(&self, bucket: Option<&str>) -> (u64, u64) {
        self.shards.iter().map(|shard| shard.current_lock_counts(bucket)).fold(
            (0, 0),
            |(holders, waiters), (shard_holders, shard_waiters)| {
                (holders.saturating_add(shard_holders), waiters.saturating_add(shard_waiters))
            },
        )
    }

    /// Get pool statistics from all shards
    pub fn get_pool_stats(&self) -> Vec<(u64, u64, u64, usize)> {
        self.shards.iter().map(|shard| shard.pool_stats()).collect()
    }

    /// Force cleanup of expired locks using adaptive strategy
    pub async fn cleanup_expired(&self) -> usize {
        let mut total_cleaned = 0;

        for shard in &self.shards {
            total_cleaned += shard.adaptive_cleanup();
        }

        self.metrics.record_cleanup_run(total_cleaned);
        total_cleaned
    }

    /// Force cleanup with traditional strategy (for compatibility)
    pub async fn cleanup_expired_traditional(&self) -> usize {
        let max_idle_millis = self.config.max_idle_time.as_millis() as u64;
        let mut total_cleaned = 0;

        for shard in &self.shards {
            total_cleaned += shard.cleanup_expired_millis(max_idle_millis);
        }

        self.metrics.record_cleanup_run(total_cleaned);
        total_cleaned
    }

    /// Shutdown the lock manager and cleanup resources
    pub async fn shutdown(&self) {
        if let Some(handle) = self.cleanup_handle.write().await.take() {
            handle.abort();
        }

        // Final cleanup
        self.cleanup_expired().await;
    }

    /// Get shard for object key
    pub fn get_shard(&self, key: &crate::fast_lock::types::ObjectKey) -> &Arc<LockShard> {
        let index = key.shard_index(self.shard_mask);
        &self.shards[index]
    }

    /// Start background cleanup task
    fn start_cleanup_task(&self) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            tracing::debug!("Skipping fast lock cleanup task startup because no Tokio runtime is active");
            return;
        };

        let shards = self.shards.clone();
        let metrics = self.metrics.clone();
        let cleanup_interval = self.config.cleanup_interval;
        let runtime = self.runtime.clone();
        let _max_idle_time = self.config.max_idle_time;

        let handle = handle.spawn(async move {
            let mut interval = runtime.interval_skip(cleanup_interval);

            loop {
                interval.tick().await;

                let start = runtime.now_instant();
                let mut total_cleaned = 0;

                // Use adaptive cleanup for better performance
                for shard in &shards {
                    total_cleaned += shard.adaptive_cleanup();
                }

                if total_cleaned > 0 {
                    metrics.record_cleanup_run(total_cleaned);
                    tracing::debug!("Cleanup completed: {} objects cleaned in {:?}", total_cleaned, runtime.elapsed(start));
                }
            }
        });

        // Store handle for shutdown
        if let Ok(mut cleanup_handle) = self.cleanup_handle.try_write() {
            *cleanup_handle = Some(handle);
        }
    }
}

impl Default for FastObjectLockManager {
    fn default() -> Self {
        Self::new()
    }
}

// Implement Drop to ensure cleanup
impl Drop for FastObjectLockManager {
    fn drop(&mut self) {
        // Note: We can't use async in Drop, so we just abort the cleanup task
        if let Ok(handle_guard) = self.cleanup_handle.try_read()
            && let Some(handle) = handle_guard.as_ref()
        {
            handle.abort();
        }
    }
}

impl Clone for FastObjectLockManager {
    fn clone(&self) -> Self {
        Self {
            shards: self.shards.clone(),
            shard_mask: self.shard_mask,
            config: self.config.clone(),
            runtime: self.runtime.clone(),
            metrics: self.metrics.clone(),
            cleanup_handle: RwLock::new(None), // Don't clone the cleanup task
        }
    }
}

#[async_trait::async_trait]
impl LockManager for FastObjectLockManager {
    async fn acquire_lock(&self, request: ObjectLockRequest) -> Result<FastLockGuard, LockResult> {
        self.acquire_lock(request).await
    }

    async fn acquire_read_lock(&self, key: ObjectKey, owner: impl Into<Arc<str>> + Send) -> Result<FastLockGuard, LockResult> {
        self.acquire_read_lock(key, owner).await
    }

    async fn acquire_write_lock(&self, key: ObjectKey, owner: impl Into<Arc<str>> + Send) -> Result<FastLockGuard, LockResult> {
        self.acquire_write_lock(key, owner).await
    }

    async fn acquire_locks_batch(&self, batch_request: BatchLockRequest) -> BatchLockResult {
        self.acquire_locks_batch(batch_request).await
    }

    fn get_lock_info(&self, key: &ObjectKey) -> Option<ObjectLockInfo> {
        self.get_lock_info(key)
    }

    fn get_metrics(&self) -> AggregatedMetrics {
        self.get_metrics()
    }

    fn total_lock_count(&self) -> usize {
        self.total_lock_count()
    }

    fn get_pool_stats(&self) -> Vec<(u64, u64, u64, usize)> {
        self.get_pool_stats()
    }

    async fn cleanup_expired(&self) -> usize {
        self.cleanup_expired().await
    }

    async fn cleanup_expired_traditional(&self) -> usize {
        self.cleanup_expired_traditional().await
    }

    async fn shutdown(&self) {
        self.shutdown().await
    }

    fn is_disabled(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fast_lock::types::LockMode;

    fn make_request(manager: &FastObjectLockManager, shard_id: usize, suffix: usize) -> ObjectLockRequest {
        let mut candidate = 0usize;
        loop {
            let object = format!("object-{shard_id}-{suffix}-{candidate}");
            let key = ObjectKey::new("bucket", object);
            if key.shard_index(manager.shard_mask) == shard_id {
                return ObjectLockRequest::new_write(key, "owner");
            }
            candidate += 1;
        }
    }

    #[tokio::test]
    async fn test_group_requests_by_shard_preserves_sorted_shard_order() {
        let manager = FastObjectLockManager::new();
        let mut requests = vec![
            make_request(&manager, 3, 0),
            make_request(&manager, 1, 0),
            make_request(&manager, 2, 0),
            make_request(&manager, 1, 1),
            make_request(&manager, 3, 1),
        ];

        requests.sort_unstable_by(|a, b| {
            let shard_a = a.key.shard_index(manager.shard_mask);
            let shard_b = b.key.shard_index(manager.shard_mask);
            shard_a.cmp(&shard_b).then_with(|| a.key.cmp(&b.key))
        });

        let shard_groups = manager.group_requests_by_shard(requests);
        let shard_ids: Vec<_> = shard_groups.iter().map(|(shard_id, _)| *shard_id).collect();

        assert_eq!(shard_ids, vec![1, 2, 3]);
        assert_eq!(shard_groups[0].1.len(), 2);
        assert_eq!(shard_groups[1].1.len(), 1);
        assert_eq!(shard_groups[2].1.len(), 2);

        manager.shutdown().await;
    }

    #[test]
    fn test_manager_construction_without_runtime_does_not_panic() {
        let manager = FastObjectLockManager::new();
        assert_eq!(manager.shards.len(), crate::fast_lock::DEFAULT_SHARD_COUNT);
    }

    #[tokio::test]
    async fn test_list_locks_reports_held_locks() {
        let manager = FastObjectLockManager::new();
        let write_key = ObjectKey::new("bucket", "write-object");
        let read_key = ObjectKey::new("bucket", "read-object");

        let write_guard = manager
            .acquire_write_lock(write_key.clone(), "writer")
            .await
            .expect("write lock should acquire");
        let read_guard = manager
            .acquire_read_lock(read_key.clone(), "reader")
            .await
            .expect("read lock should acquire");
        let second_read_guard = manager
            .acquire_read_lock(read_key.clone(), "reader")
            .await
            .expect("second read lock should acquire");

        let mut locks = manager.list_locks();
        locks.sort_by(|a, b| a.key.object.cmp(&b.key.object));
        assert_eq!(locks.len(), 2);

        let read = locks.iter().find(|l| l.key == read_key).expect("read lock listed");
        assert_eq!(read.mode, LockMode::Shared);
        assert_eq!(read.owner.as_ref(), "reader");

        let write = locks.iter().find(|l| l.key == write_key).expect("write lock listed");
        assert_eq!(write.mode, LockMode::Exclusive);
        assert_eq!(write.owner.as_ref(), "writer");

        let counts = manager.list_locks_with_holder_counts();
        let (_, read_holder_count) = counts
            .iter()
            .find(|(info, _)| info.key == read_key)
            .expect("read holder count listed");
        assert_eq!(*read_holder_count, 2);
        let (_, write_holder_count) = counts
            .iter()
            .find(|(info, _)| info.key == write_key)
            .expect("write holder count listed");
        assert_eq!(*write_holder_count, 1);

        let generations = manager.list_locks_with_holder_generations();
        let (_, _, read_generations) = generations
            .iter()
            .find(|(info, _, _)| info.key == read_key)
            .expect("read holder generations listed");
        let mut expected_read_generations = vec![read_guard.guard_id(), second_read_guard.guard_id()];
        expected_read_generations.sort_unstable();
        assert_eq!(read_generations.as_ref(), Some(&expected_read_generations));

        let (_, _, write_generations) = generations
            .iter()
            .find(|(info, _, _)| info.key == write_key)
            .expect("write holder generation listed");
        assert_eq!(write_generations.as_ref(), Some(&vec![write_guard.guard_id()]));

        drop(read_guard);
        let remaining = manager.list_locks_with_holder_generations();
        let (_, remaining_count, remaining_generations) = remaining
            .iter()
            .find(|(info, _, _)| info.key == read_key)
            .expect("remaining read holder generation listed");
        assert_eq!(*remaining_count, 1);
        assert_eq!(remaining_generations.as_ref(), Some(&vec![second_read_guard.guard_id()]));

        manager.shutdown().await;
    }

    #[tokio::test]
    async fn conditional_unlock_only_revokes_the_complete_selected_reader_generation() {
        let manager = FastObjectLockManager::new();
        let key = ObjectKey::with_version("bucket", "object", "v1");
        let mut first = manager.acquire_read_lock(key.clone(), "reader").await.expect("first");
        let peer = manager.acquire_read_lock(key.clone(), "other").await.expect("peer");
        let latest = manager.acquire_read_lock(key.as_latest(), "reader").await.expect("latest");
        let previous = first.guard_id();
        let (info, _, _) = manager
            .list_locks_with_holder_generations()
            .into_iter()
            .find(|(info, _, _)| info.key == key && info.owner.as_ref() == "reader")
            .expect("reader listed");
        let second = manager.acquire_read_lock(key.clone(), "reader").await.expect("another grant");
        assert!(!manager.force_unlock_holder(&info, &[]));
        assert!(!manager.force_unlock_holder(&info, &[previous]));
        assert!(!manager.force_unlock_holder(&info, &[previous, previous]));
        assert!(!manager.force_unlock_holder(&info, &[previous, peer.guard_id()]));
        assert!(first.release());
        let successor = manager.acquire_read_lock(key.clone(), "reader").await.expect("successor");
        assert!(!manager.force_unlock_holder(&info, &[previous, second.guard_id()]));
        let signal = successor.lock_lost_signal().expect("local loss signal");
        assert!(!signal.is_lost());
        assert!(manager.force_unlock_holder(&info, &[second.guard_id(), successor.guard_id()]));
        assert!(signal.is_lost());
        assert!(second.is_released());
        assert!(successor.is_released());
        assert!(!latest.is_released());
        assert!(!peer.is_released());
        assert_eq!(manager.list_locks().len(), 2);
        manager.shutdown().await;
    }

    #[tokio::test]
    async fn conditional_unlock_rejects_reacquisition_and_never_releases_a_later_writer() {
        let manager = FastObjectLockManager::new();
        let key = ObjectKey::new("bucket", "object");
        let first = manager.acquire_write_lock(key.clone(), "writer").await.expect("original");
        let info = manager.get_lock_info(&key).expect("writer");
        let id = first.guard_id();
        assert!(manager.force_unlock_holder(&info, &[id]));
        let mut successor = manager.acquire_write_lock(key.clone(), "writer").await.expect("successor");
        assert!(!manager.force_unlock_holder(&info, &[id]));
        drop(first);
        assert!(!successor.is_released());
        assert!(successor.release());
        assert!(!manager.force_unlock_holder(&info, &[id]));
        manager.shutdown().await;
    }

    #[tokio::test]
    async fn conditional_unlock_refuses_a_partially_registered_holder() {
        let manager = FastObjectLockManager::new();
        let key = ObjectKey::new("bucket", "object");
        let tracked = manager.acquire_read_lock(key.clone(), "reader").await.expect("tracked");
        let shard = manager.get_shard(&key);
        let raw = ObjectLockRequest::new_read(key.clone(), "reader");
        shard.acquire_lock(&raw).await.expect("raw");
        let (info, count, generation) = manager.list_locks_with_holder_generations().pop().expect("reader");
        assert_eq!(count, 2);
        assert!(generation.is_none());
        assert!(!manager.force_unlock_holder(&info, &[tracked.guard_id()]));
        assert!(!tracked.is_released());
        assert!(shard.release_lock(&key, &info.owner, info.mode));
        assert!(manager.force_unlock_holder(&info, &[tracked.guard_id()]));
        manager.shutdown().await;
    }

    #[tokio::test]
    async fn test_force_unlock_releases_stuck_lock() {
        let manager = FastObjectLockManager::new();
        let key = ObjectKey::new("bucket", "stuck-object");

        let guard = manager
            .acquire_write_lock(key.clone(), "owner")
            .await
            .expect("write lock should acquire");
        // Leak the guard so it cannot release on drop, mimicking a stuck lock.
        std::mem::forget(guard);
        assert_eq!(manager.total_lock_count(), 1);

        let released = manager.force_unlock(&key);
        assert_eq!(released, 1);
        assert!(manager.list_locks().is_empty());

        // Force-unlocking an already-clear resource is a no-op.
        assert_eq!(manager.force_unlock(&key), 0);

        manager.shutdown().await;
    }

    #[tokio::test]
    async fn force_unlock_revokes_all_shared_grants_for_one_owner() {
        let manager = FastObjectLockManager::new();
        let key = ObjectKey::new("bucket", "shared-object");
        let old_first = manager
            .acquire_read_lock(key.clone(), "shared-owner")
            .await
            .expect("first reader");
        let old_second = manager
            .acquire_read_lock(key.clone(), "shared-owner")
            .await
            .expect("second reader");
        let preserved_key = ObjectKey::new("bucket", "preserved");
        let preserved = manager
            .acquire_read_lock(preserved_key, "shared-owner")
            .await
            .expect("unrelated reader");

        assert_eq!(manager.force_unlock(&key), 1, "return values count distinct owners");
        assert!(old_first.is_released());
        assert!(old_second.is_released());
        assert!(!preserved.is_released());

        let mut successor = manager
            .acquire_read_lock(key.clone(), "shared-owner")
            .await
            .expect("successor reader");
        drop(old_first);
        drop(old_second);
        assert_eq!(
            manager.get_lock_info(&key).expect("successor must still hold the key").mode,
            LockMode::Shared
        );
        assert!(successor.release());
        drop(preserved);
        manager.shutdown().await;
    }

    #[tokio::test]
    async fn force_unlock_notifies_the_revoked_grant_without_invalidating_its_successor() {
        let manager = FastObjectLockManager::new();
        let key = ObjectKey::new("bucket", "revoked-grant-signal");
        let original = manager
            .acquire_write_lock(key.clone(), "owner")
            .await
            .expect("original grant");
        let signal = original.lock_lost_signal().expect("original signal");
        assert!(Arc::ptr_eq(&signal, &original.lock_lost_signal().expect("same grant's signal")));
        assert!(!signal.is_lost());
        let notified = signal.notified();
        tokio::pin!(notified);
        assert!(futures::poll!(notified.as_mut()).is_pending());

        assert_eq!(manager.force_unlock(&key), 1);
        let mut successor = manager.acquire_write_lock(key, "owner").await.expect("successor grant");
        let successor_signal = successor.lock_lost_signal().expect("successor signal");
        assert!(!successor_signal.is_lost());
        tokio::time::timeout(std::time::Duration::from_secs(1), notified)
            .await
            .expect("a registered waiter wakes on force-unlock");
        assert!(signal.is_lost());
        assert!(original.lock_lost_signal().expect("late original signal").is_lost());
        drop(original);

        assert!(!successor_signal.is_lost());
        assert!(successor.release());
        assert!(successor_signal.is_lost(), "a forwarded fence is invalid after normal release as well");
        manager.shutdown().await;
    }

    #[tokio::test]
    async fn test_acquire_locks_batch_coalesces_same_owner_duplicate_keys_without_self_deadlock() {
        use std::time::Duration;
        let manager = FastObjectLockManager::new();
        let dup_key = ObjectKey::new("bkt", "k-1");
        let other_key = ObjectKey::new("bkt", "k-2");

        // Ephyra shrunk counterexample: Write(k-1) + Read(k-1) by the same owner.
        let mut batch = BatchLockRequest::new("single-owner");
        batch
            .requests
            .push(ObjectLockRequest::new_write(dup_key.clone(), "single-owner").with_acquire_timeout(Duration::from_millis(100)));
        batch.requests.push(
            ObjectLockRequest::new_read(dup_key.clone(), "single-owner")
                .with_acquire_timeout(Duration::from_millis(250))
                .with_priority(crate::fast_lock::types::LockPriority::High),
        );
        batch.requests.push(
            ObjectLockRequest::new_read(other_key.clone(), "single-owner").with_acquire_timeout(Duration::from_millis(100)),
        );

        let started = std::time::Instant::now();
        let result = manager.acquire_locks_batch(batch).await;
        assert!(result.all_acquired, "same-owner duplicate-key batch must succeed atomically");
        assert!(result.failed_locks.is_empty());
        assert_eq!(result.guards.len(), 2);
        assert!(
            started.elapsed() < Duration::from_millis(90),
            "coalesced batch must not wait for acquire_timeout"
        );

        let info = manager.get_lock_info(&dup_key).expect("coalesced key must be locked");
        assert_eq!(info.mode, LockMode::Exclusive, "Read + Write must upgrade to Exclusive");
        assert_eq!(info.owner.as_ref(), "single-owner");

        // While held exclusively by single-owner, a distinct owner must still conflict/time out.
        let mut contender = BatchLockRequest::new("other-owner");
        contender
            .requests
            .push(ObjectLockRequest::new_read(dup_key.clone(), "other-owner").with_acquire_timeout(Duration::from_millis(30)));
        let contender_res = manager.acquire_locks_batch(contender).await;
        assert!(!contender_res.all_acquired, "distinct owner must still be blocked");

        drop(result);
        assert!(manager.get_lock_info(&dup_key).is_none());
        manager.shutdown().await;
    }
}
