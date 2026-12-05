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

use rustfs_lock::{
    BatchAcquireOutcome, GlobalLockManager, LocalClient, LockCleanupOutcome, LockClient, LockId, LockInfo, LockRequest,
    LockResponse, LockStats, NamespaceLock, Result,
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::Duration;

/// Wraps a peer's `LocalClient` with realistic internode gRPC RTT (`one_way_delay * 2`)
/// and exact RPC counting.
#[derive(Debug)]
struct SimulatedNetworkVoterClient {
    inner: Arc<LocalClient>,
    one_way_delay: Duration,
    is_local_peer: bool,
    online: Arc<AtomicBool>,
    acquire_rpcs: Arc<AtomicU64>,
    release_rpcs: Arc<AtomicU64>,
}

#[async_trait::async_trait]
impl LockClient for SimulatedNetworkVoterClient {
    async fn acquire_lock(&self, request: &LockRequest) -> Result<LockResponse> {
        self.acquire_rpcs.fetch_add(1, Ordering::Relaxed);
        if !self.online.load(Ordering::Acquire) {
            if !self.is_local_peer {
                tokio::time::sleep(self.one_way_delay).await;
            }
            return Ok(LockResponse::failure("Remote lock RPC failed: peer connection refused", Duration::ZERO));
        }
        if !self.is_local_peer && !self.one_way_delay.is_zero() {
            tokio::time::sleep(self.one_way_delay).await;
        }
        let resp = self.inner.acquire_lock(request).await;
        if !self.is_local_peer && !self.one_way_delay.is_zero() {
            tokio::time::sleep(self.one_way_delay).await;
        }
        resp
    }

    async fn acquire_locks_batch_until(
        &self,
        requests: &[LockRequest],
        deadline: tokio::time::Instant,
    ) -> Vec<BatchAcquireOutcome> {
        self.acquire_rpcs.fetch_add(requests.len() as u64, Ordering::Relaxed);
        if !self.is_local_peer && !self.one_way_delay.is_zero() {
            tokio::time::sleep(self.one_way_delay).await;
        }
        let out = self.inner.acquire_locks_batch_until(requests, deadline).await;
        if !self.is_local_peer && !self.one_way_delay.is_zero() {
            tokio::time::sleep(self.one_way_delay).await;
        }
        out
    }

    async fn release(&self, lock_id: &LockId) -> Result<bool> {
        self.release_rpcs.fetch_add(1, Ordering::Relaxed);
        if !self.is_local_peer && !self.one_way_delay.is_zero() {
            tokio::time::sleep(self.one_way_delay).await;
        }
        let res = self.inner.release(lock_id).await;
        if !self.is_local_peer && !self.one_way_delay.is_zero() {
            tokio::time::sleep(self.one_way_delay).await;
        }
        res
    }

    async fn cleanup_grant(&self, lock_id: &LockId) -> Result<LockCleanupOutcome> {
        self.release_rpcs.fetch_add(1, Ordering::Relaxed);
        if !self.is_local_peer && !self.one_way_delay.is_zero() {
            tokio::time::sleep(self.one_way_delay).await;
        }
        let res = self.inner.cleanup_grant(lock_id).await;
        if !self.is_local_peer && !self.one_way_delay.is_zero() {
            tokio::time::sleep(self.one_way_delay).await;
        }
        res
    }

    async fn refresh(&self, lock_id: &LockId) -> Result<bool> {
        self.inner.refresh(lock_id).await
    }

    async fn force_release(&self, lock_id: &LockId) -> Result<bool> {
        self.inner.force_release(lock_id).await
    }

    async fn check_status(&self, lock_id: &LockId) -> Result<Option<LockInfo>> {
        self.inner.check_status(lock_id).await
    }

    async fn get_stats(&self) -> Result<LockStats> {
        self.inner.get_stats().await
    }

    async fn close(&self) -> Result<()> {
        self.inner.close().await
    }

    async fn is_online(&self) -> bool {
        self.online.load(Ordering::Acquire)
    }

    async fn is_local(&self) -> bool {
        self.is_local_peer
    }
}

/// Optional initiator-local per-object bounded cancellable queue used by the benchmark
/// when `use_local_queue = true` so we can compare Baseline vs Lever 1 vs Lever 1 + Lever 2.
pub(super) fn simulated_lock_cluster(
    one_way_delay: Duration,
    voter_online: &[Arc<AtomicBool>; 4],
    acquire_rpcs: &Arc<AtomicU64>,
    release_rpcs: &Arc<AtomicU64>,
) -> [Arc<NamespaceLock>; 4] {
    let voters: [Arc<LocalClient>; 4] =
        std::array::from_fn(|_| Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new()))));
    std::array::from_fn(|node_idx| {
        let clients = voters
            .iter()
            .zip(voter_online)
            .enumerate()
            .map(|(voter_idx, (voter, online))| {
                Arc::new(SimulatedNetworkVoterClient {
                    inner: Arc::clone(voter),
                    one_way_delay,
                    is_local_peer: node_idx == voter_idx,
                    online: Arc::clone(online),
                    acquire_rpcs: Arc::clone(acquire_rpcs),
                    release_rpcs: Arc::clone(release_rpcs),
                }) as Arc<dyn LockClient>
            })
            .collect();
        Arc::new(NamespaceLock::with_clients_and_quorum("pool-0".into(), clients, 3))
    })
}
