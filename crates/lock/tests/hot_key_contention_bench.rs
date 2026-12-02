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

//! Quantitative 4-node hot-key write contention + non-hot cold-key control benchmark
//! for Section 二.2 remediation.

use parking_lot::Mutex;
use rand::{RngExt as _, SeedableRng as _, rngs::SmallRng};
use rustfs_lock::{
    BatchAcquireOutcome, GlobalLockManager, LocalClient, LockCleanupOutcome, LockClient, LockId, LockInfo, LockRequest,
    LockResponse, LockStats, NamespaceLock, NamespaceLockGuard, ObjectKey, Result,
};
use std::collections::HashMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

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
#[derive(Default)]
struct BenchLocalKeyQueue {
    entries: Mutex<HashMap<ObjectKey, Arc<BenchLocalKeyEntry>>>,
}

struct BenchLocalKeyEntry {
    sem: Arc<Semaphore>,
    active_or_waiting: AtomicUsize,
}

struct BenchLocalPermit {
    queue: Arc<BenchLocalKeyQueue>,
    key: ObjectKey,
    entry: Arc<BenchLocalKeyEntry>,
    permit: Option<OwnedSemaphorePermit>,
}

impl Drop for BenchLocalPermit {
    fn drop(&mut self) {
        drop(self.permit.take());
        if self.entry.active_or_waiting.fetch_sub(1, Ordering::AcqRel) == 1 {
            let mut map = self.queue.entries.lock();
            if self.entry.active_or_waiting.load(Ordering::Acquire) == 0 {
                map.remove(&self.key);
            }
        }
    }
}

impl BenchLocalKeyQueue {
    async fn acquire(
        self: &Arc<Self>,
        key: ObjectKey,
        deadline: tokio::time::Instant,
        max_waiters: usize,
    ) -> std::result::Result<(BenchLocalPermit, bool, Duration), ()> {
        let start = Instant::now();
        let (entry, local_contended) = {
            let mut map = self.entries.lock();
            let entry = map
                .entry(key.clone())
                .or_insert_with(|| {
                    Arc::new(BenchLocalKeyEntry {
                        sem: Arc::new(Semaphore::new(1)),
                        active_or_waiting: AtomicUsize::new(0),
                    })
                })
                .clone();
            let prev = entry.active_or_waiting.fetch_add(1, Ordering::AcqRel);
            if prev > max_waiters {
                entry.active_or_waiting.fetch_sub(1, Ordering::AcqRel);
                if entry.active_or_waiting.load(Ordering::Acquire) == 0 {
                    map.remove(&key);
                }
                return Err(());
            }
            (entry, prev > 0)
        };

        struct WaiterCleanup<'a> {
            queue: &'a BenchLocalKeyQueue,
            key: &'a ObjectKey,
            entry: &'a Arc<BenchLocalKeyEntry>,
            armed: bool,
        }
        impl Drop for WaiterCleanup<'_> {
            fn drop(&mut self) {
                if !self.armed {
                    return;
                }
                if self.entry.active_or_waiting.fetch_sub(1, Ordering::AcqRel) == 1 {
                    let mut map = self.queue.entries.lock();
                    if self.entry.active_or_waiting.load(Ordering::Acquire) == 0 {
                        map.remove(self.key);
                    }
                }
            }
        }

        let mut cleanup = WaiterCleanup {
            queue: self,
            key: &key,
            entry: &entry,
            armed: true,
        };

        let Ok(Ok(permit)) = tokio::time::timeout_at(deadline, entry.sem.clone().acquire_owned()).await else {
            return Err(());
        };
        cleanup.armed = false;
        drop(cleanup);
        let elapsed = start.elapsed();
        Ok((
            BenchLocalPermit {
                queue: Arc::clone(self),
                key,
                entry,
                permit: Some(permit),
            },
            local_contended,
            elapsed,
        ))
    }
}

#[derive(Default)]
struct SampleSet {
    wait_us: Vec<u64>,
    local_wait_us: Vec<u64>,
    hold_us: Vec<u64>,
    rename_us: Vec<u64>,
    vote_rpcs: Vec<u64>,
    contended_count: u64,
    succeeded: u64,
    timed_out: u64,
}

impl SampleSet {
    fn merge(&mut self, mut other: Self) {
        self.wait_us.append(&mut other.wait_us);
        self.local_wait_us.append(&mut other.local_wait_us);
        self.hold_us.append(&mut other.hold_us);
        self.rename_us.append(&mut other.rename_us);
        self.vote_rpcs.append(&mut other.vote_rpcs);
        self.contended_count += other.contended_count;
        self.succeeded += other.succeeded;
        self.timed_out += other.timed_out;
    }
}

fn percentile_ms(samples_us: &mut [u64], pct: f64) -> f64 {
    if samples_us.is_empty() {
        return 0.0;
    }
    samples_us.sort_unstable();
    let idx = ((samples_us.len() - 1) as f64 * pct).round() as usize;
    samples_us[idx.min(samples_us.len() - 1)] as f64 / 1000.0
}

fn mean_val(samples: &[u64]) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    samples.iter().sum::<u64>() as f64 / samples.len() as f64
}

struct FourNodeCluster {
    node_locks: Vec<Arc<NamespaceLock>>,
    node_queues: Vec<Arc<BenchLocalKeyQueue>>,
    voter_online: Vec<Arc<AtomicBool>>,
    acquire_rpcs: Arc<AtomicU64>,
    release_rpcs: Arc<AtomicU64>,
}

impl FourNodeCluster {
    fn new(one_way_delay: Duration) -> Self {
        let voters: Vec<Arc<LocalClient>> = (0..4)
            .map(|_| Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new()))))
            .collect();
        let voter_online: Vec<Arc<AtomicBool>> = (0..4).map(|_| Arc::new(AtomicBool::new(true))).collect();
        let acquire_rpcs = Arc::new(AtomicU64::new(0));
        let release_rpcs = Arc::new(AtomicU64::new(0));

        let mut node_locks = Vec::with_capacity(4);
        let mut node_queues = Vec::with_capacity(4);
        for node_idx in 0..4 {
            let clients: Vec<Arc<dyn LockClient>> = (0..4)
                .map(|voter_idx| {
                    Arc::new(SimulatedNetworkVoterClient {
                        inner: Arc::clone(&voters[voter_idx]),
                        one_way_delay,
                        is_local_peer: node_idx == voter_idx,
                        online: Arc::clone(&voter_online[voter_idx]),
                        acquire_rpcs: Arc::clone(&acquire_rpcs),
                        release_rpcs: Arc::clone(&release_rpcs),
                    }) as Arc<dyn LockClient>
                })
                .collect();
            node_locks.push(Arc::new(NamespaceLock::with_clients_and_quorum("pool-0".to_string(), clients, 3)));
            node_queues.push(Arc::new(BenchLocalKeyQueue::default()));
        }

        Self {
            node_locks,
            node_queues,
            voter_online,
            acquire_rpcs,
            release_rpcs,
        }
    }

    async fn acquire_write(
        &self,
        node_idx: usize,
        key: ObjectKey,
        owner: &str,
        acquire_timeout: Duration,
        use_local_queue: bool,
    ) -> std::result::Result<(NamespaceLockGuard, Option<BenchLocalPermit>, bool, Duration, Duration), ()> {
        let total_start = Instant::now();
        let deadline = tokio::time::Instant::now() + acquire_timeout;
        let (local_permit, local_contended, local_wait) = if use_local_queue {
            let (permit, contended, wait) = self.node_queues[node_idx].acquire(key.clone(), deadline, 512).await?;
            (Some(permit), contended, wait)
        } else {
            (None, false, Duration::ZERO)
        };

        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(());
        }

        let guard = self.node_locks[node_idx]
            .get_write_lock_with_contended_hint(key, owner, remaining, local_contended)
            .await
            .map_err(|_| ())?;
        let contended = local_contended || guard.acquire_stats().contended;
        Ok((guard, local_permit, contended, total_start.elapsed(), local_wait))
    }
}

async fn run_hot_key_workload(concurrency: usize, duration: Duration, acquire_timeout: Duration, use_local_queue: bool) {
    let cluster = Arc::new(FourNodeCluster::new(Duration::from_micros(500))); // 1.0ms RTT
    let hot_keys: Arc<Vec<ObjectKey>> = Arc::new(
        (0..4)
            .map(|k| ObjectKey::new("bench-bucket", format!("hot-key-{k}")))
            .collect(),
    );
    let stop_at = Instant::now() + duration;

    let mut hot_handles = Vec::with_capacity(concurrency);
    for worker_id in 0..concurrency {
        let cluster = Arc::clone(&cluster);
        let hot_keys = Arc::clone(&hot_keys);
        let node_idx = worker_id % 4;
        let owner = format!("node-{node_idx}");
        hot_handles.push(tokio::spawn(async move {
            let mut rng = SmallRng::seed_from_u64(0x9E37_79B9_7F4A_7C15u64 ^ (worker_id as u64));
            let mut put_samples = SampleSet::default();
            let mut del_samples = SampleSet::default();
            let mut get_samples = SampleSet::default();

            while Instant::now() < stop_at {
                let key = hot_keys[rng.random_range(0..hot_keys.len())].clone();
                let roll: u32 = rng.random_range(0..100);
                if roll < 45 {
                    // 45% Exclusive PUT: stage outside lock (~0.5ms), then commit lock + rename (2..4ms)
                    tokio::time::sleep(Duration::from_micros(500)).await;
                    match cluster
                        .acquire_write(node_idx, key, &owner, acquire_timeout, use_local_queue)
                        .await
                    {
                        Ok((guard, local_permit, contended, wait_dur, local_wait_dur)) => {
                            let hold_start = Instant::now();
                            tokio::time::sleep(Duration::from_micros(150)).await; // pre-rename checks
                            let rename_start = Instant::now();
                            let rename_us = rng.random_range(2000..=4000);
                            tokio::time::sleep(Duration::from_micros(rename_us)).await;
                            let rename_elapsed = rename_start.elapsed();
                            let stats = guard.acquire_stats();
                            drop(guard);
                            drop(local_permit);
                            let hold_elapsed = hold_start.elapsed();

                            put_samples.succeeded += 1;
                            put_samples.contended_count += u64::from(contended);
                            put_samples.wait_us.push(wait_dur.as_micros() as u64);
                            put_samples.local_wait_us.push(local_wait_dur.as_micros() as u64);
                            put_samples.hold_us.push(hold_elapsed.as_micros() as u64);
                            put_samples.rename_us.push(rename_elapsed.as_micros() as u64);
                            put_samples.vote_rpcs.push(u64::from(stats.vote_rpcs_dispatched));
                        }
                        Err(()) => {
                            put_samples.timed_out += 1;
                        }
                    }
                } else if roll < 53 {
                    // 8% Exclusive DELETE: object write lock + delete-transaction write lock + 2..3ms hold
                    match cluster
                        .acquire_write(node_idx, key.clone(), &owner, acquire_timeout, use_local_queue)
                        .await
                    {
                        Ok((guard, local_permit, contended, wait_dur, local_wait_dur)) => {
                            let hold_start = Instant::now();
                            let tx_key = ObjectKey::with_version(
                                key.bucket.as_ref(),
                                key.object.as_ref(),
                                "rustfs:delete-transaction:0:0",
                            );
                            match cluster.node_locks[node_idx]
                                .get_write_lock(tx_key, &owner, acquire_timeout)
                                .await
                            {
                                Ok(tx_guard) => {
                                    let del_us = rng.random_range(2000..=3000);
                                    tokio::time::sleep(Duration::from_micros(del_us)).await;
                                    let stats = guard.acquire_stats();
                                    let tx_stats = tx_guard.acquire_stats();
                                    drop(tx_guard);
                                    drop(guard);
                                    drop(local_permit);
                                    let hold_elapsed = hold_start.elapsed();

                                    del_samples.succeeded += 1;
                                    del_samples.contended_count += u64::from(contended || tx_stats.contended);
                                    del_samples.wait_us.push(wait_dur.as_micros() as u64);
                                    del_samples.local_wait_us.push(local_wait_dur.as_micros() as u64);
                                    del_samples.hold_us.push(hold_elapsed.as_micros() as u64);
                                    del_samples
                                        .vote_rpcs
                                        .push(u64::from(stats.vote_rpcs_dispatched + tx_stats.vote_rpcs_dispatched));
                                }
                                Err(_) => {
                                    del_samples.timed_out += 1;
                                }
                            }
                        }
                        Err(()) => {
                            del_samples.timed_out += 1;
                        }
                    }
                } else {
                    // 47% Shared GET/HEAD
                    let wait_start = Instant::now();
                    match cluster.node_locks[node_idx].get_read_lock(key, &owner, acquire_timeout).await {
                        Ok(guard) => {
                            let wait_dur = wait_start.elapsed();
                            let hold_start = Instant::now();
                            tokio::time::sleep(Duration::from_micros(500)).await;
                            let stats = guard.acquire_stats();
                            drop(guard);
                            get_samples.succeeded += 1;
                            get_samples.wait_us.push(wait_dur.as_micros() as u64);
                            get_samples.hold_us.push(hold_start.elapsed().as_micros() as u64);
                            get_samples.vote_rpcs.push(u64::from(stats.vote_rpcs_dispatched));
                        }
                        Err(_) => {
                            get_samples.timed_out += 1;
                        }
                    }
                }
            }

            (put_samples, del_samples, get_samples)
        }));
    }

    // Concurrent non-hot cold-key control stream (16 workers across the same 4 nodes)
    let cold_seq = Arc::new(AtomicU64::new(1));
    let mut cold_handles = Vec::with_capacity(16);
    for cold_worker in 0..16 {
        let cluster = Arc::clone(&cluster);
        let cold_seq = Arc::clone(&cold_seq);
        let node_idx = cold_worker % 4;
        let owner = format!("node-{node_idx}");
        cold_handles.push(tokio::spawn(async move {
            let mut rng = SmallRng::seed_from_u64(0xA5A5_5A5A_1234_5678u64 ^ (cold_worker as u64));
            let mut cold = SampleSet::default();
            while Instant::now() < stop_at {
                let id = cold_seq.fetch_add(1, Ordering::Relaxed);
                let key = ObjectKey::new("bench-bucket", format!("cold-object-{node_idx}-{id}"));
                tokio::time::sleep(Duration::from_micros(1000)).await; // staging + pacing
                match cluster
                    .acquire_write(node_idx, key, &owner, acquire_timeout, use_local_queue)
                    .await
                {
                    Ok((guard, local_permit, contended, wait_dur, local_wait_dur)) => {
                        let hold_start = Instant::now();
                        let rename_start = Instant::now();
                        let rename_us = rng.random_range(2000..=4000);
                        tokio::time::sleep(Duration::from_micros(rename_us)).await;
                        let rename_elapsed = rename_start.elapsed();
                        let stats = guard.acquire_stats();
                        drop(guard);
                        drop(local_permit);
                        let hold_elapsed = hold_start.elapsed();

                        cold.succeeded += 1;
                        cold.contended_count += u64::from(contended);
                        cold.wait_us.push(wait_dur.as_micros() as u64);
                        cold.local_wait_us.push(local_wait_dur.as_micros() as u64);
                        cold.hold_us.push(hold_elapsed.as_micros() as u64);
                        cold.rename_us.push(rename_elapsed.as_micros() as u64);
                        cold.vote_rpcs.push(u64::from(stats.vote_rpcs_dispatched));
                    }
                    Err(()) => {
                        cold.timed_out += 1;
                    }
                }
            }
            cold
        }));
    }

    let bench_started = Instant::now();
    let mut put = SampleSet::default();
    let mut del = SampleSet::default();
    let mut get = SampleSet::default();
    for handle in hot_handles {
        let (p, d, g) = handle.await.expect("hot worker join");
        put.merge(p);
        del.merge(d);
        get.merge(g);
    }
    let mut cold = SampleSet::default();
    for handle in cold_handles {
        cold.merge(handle.await.expect("cold worker join"));
    }
    let actual_secs = duration.as_secs_f64().max(bench_started.elapsed().as_secs_f64());

    let hot_write_ok = put.succeeded + del.succeeded;
    let hot_write_fail = put.timed_out + del.timed_out;
    let hot_write_total = (hot_write_ok + hot_write_fail).max(1);
    let hot_timeout_pct = (hot_write_fail as f64 / hot_write_total as f64) * 100.0;
    let get_total = (get.succeeded + get.timed_out).max(1);
    let get_timeout_pct = (get.timed_out as f64 / get_total as f64) * 100.0;
    let total_cluster_acquire_rpcs = cluster.acquire_rpcs.load(Ordering::Relaxed);
    let cold_acquire_rpcs: u64 = cold.vote_rpcs.iter().sum();
    let get_acquire_rpcs: u64 = get.vote_rpcs.iter().sum();
    let hot_write_cluster_rpcs = total_cluster_acquire_rpcs
        .saturating_sub(cold_acquire_rpcs)
        .saturating_sub(get_acquire_rpcs);
    let hot_cluster_rpcs_per_commit = hot_write_cluster_rpcs as f64 / hot_write_ok.max(1) as f64;

    println!(
        "\n=== 4-Node Hot-Key Benchmark (c={concurrency}, K=4, timeout={}ms, local_queue={use_local_queue}, wall={actual_secs:.2}s) ===",
        acquire_timeout.as_millis()
    );
    println!(
        "Hot PUT   : ok={:<5} timeout={:<4} ({:.2}%) | wait P50={:.2}ms P95={:.2}ms P99={:.2}ms max={:.2}ms (local_q P50={:.2}ms P99={:.2}ms) | hold P50={:.2}ms P99={:.2}ms | rename P50={:.2}ms P99={:.2}ms | vote_rpcs/commit mean={:.2} P50={:.0} P99={:.0} | contended={}/{}",
        put.succeeded,
        put.timed_out,
        (put.timed_out as f64 / (put.succeeded + put.timed_out).max(1) as f64) * 100.0,
        percentile_ms(&mut put.wait_us, 0.50),
        percentile_ms(&mut put.wait_us, 0.95),
        percentile_ms(&mut put.wait_us, 0.99),
        percentile_ms(&mut put.wait_us, 1.00),
        percentile_ms(&mut put.local_wait_us, 0.50),
        percentile_ms(&mut put.local_wait_us, 0.99),
        percentile_ms(&mut put.hold_us, 0.50),
        percentile_ms(&mut put.hold_us, 0.99),
        percentile_ms(&mut put.rename_us, 0.50),
        percentile_ms(&mut put.rename_us, 0.99),
        mean_val(&put.vote_rpcs),
        percentile_ms(&mut put.vote_rpcs.iter().map(|v| v * 1000).collect::<Vec<_>>(), 0.50),
        percentile_ms(&mut put.vote_rpcs.iter().map(|v| v * 1000).collect::<Vec<_>>(), 0.99),
        put.contended_count,
        put.succeeded,
    );
    println!(
        "Hot DELETE: ok={:<5} timeout={:<4} | wait P50={:.2}ms P99={:.2}ms | hold P50={:.2}ms P99={:.2}ms | vote_rpcs/commit mean={:.2}",
        del.succeeded,
        del.timed_out,
        percentile_ms(&mut del.wait_us, 0.50),
        percentile_ms(&mut del.wait_us, 0.99),
        percentile_ms(&mut del.hold_us, 0.50),
        percentile_ms(&mut del.hold_us, 0.99),
        mean_val(&del.vote_rpcs),
    );
    println!(
        "Hot GET   : ok={:<5} timeout={:<4} ({:.2}%) | wait P50={:.2}ms P99={:.2}ms | hold P50={:.2}ms P99={:.2}ms | throughput={:.1} ops/s",
        get.succeeded,
        get.timed_out,
        get_timeout_pct,
        percentile_ms(&mut get.wait_us, 0.50),
        percentile_ms(&mut get.wait_us, 0.99),
        percentile_ms(&mut get.hold_us, 0.50),
        percentile_ms(&mut get.hold_us, 0.99),
        get.succeeded as f64 / duration.as_secs_f64(),
    );
    println!(
        "Hot Summary: write_throughput={:.1} commits/s | write_timeout_rate={:.2}% | hot_write_cluster_rpcs={} ({:.2} RPCs/ok_commit) | total_rpcs={} (release_rpcs={})",
        hot_write_ok as f64 / duration.as_secs_f64(),
        hot_timeout_pct,
        hot_write_cluster_rpcs,
        hot_cluster_rpcs_per_commit,
        total_cluster_acquire_rpcs,
        cluster.release_rpcs.load(Ordering::Relaxed),
    );
    println!(
        "Cold Ctrl : ok={:<5} timeout={:<4} | wait P50={:.2}ms P99={:.2}ms | hold P50={:.2}ms P99={:.2}ms | rename P50={:.2}ms P99={:.2}ms | vote_rpcs/commit mean={:.2} | contended={}/{}",
        cold.succeeded,
        cold.timed_out,
        percentile_ms(&mut cold.wait_us, 0.50),
        percentile_ms(&mut cold.wait_us, 0.99),
        percentile_ms(&mut cold.hold_us, 0.50),
        percentile_ms(&mut cold.hold_us, 0.99),
        percentile_ms(&mut cold.rename_us, 0.50),
        percentile_ms(&mut cold.rename_us, 0.99),
        mean_val(&cold.vote_rpcs),
        cold.contended_count,
        cold.succeeded,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "quantitative 4-node hot-key benchmark; run explicitly with --ignored --nocapture"]
async fn benchmark_four_node_hot_key_contention_matrix() {
    let use_local_queue = std::env::var("BENCH_LOCAL_COMMIT_QUEUE")
        .ok()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    let duration_ms: u64 = std::env::var("BENCH_DURATION_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(6000);
    let timeout_ms: u64 = std::env::var("BENCH_ACQUIRE_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5000);

    for concurrency in [128usize, 256usize] {
        run_hot_key_workload(
            concurrency,
            Duration::from_millis(duration_ms),
            Duration::from_millis(timeout_ms),
            use_local_queue,
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn preferred_anchor_voter_offline_forms_quorum_sub_second() {
    let cluster = FourNodeCluster::new(Duration::from_millis(1));
    // Take preferred anchor voter clients[0] completely offline.
    cluster.voter_online[0].store(false, Ordering::Release);

    let key = ObjectKey::new("bucket", "hot-key-offline-anchor");
    // Run multiple sequential + concurrent writes across nodes 1..=3 (and even node 0!)
    // so both attempt == 1 AND contended attempt > 1 (`serialize_on_anchor = true`) are exercised!
    let mut handles = Vec::new();
    for i in 0..12usize {
        let lock = Arc::clone(&cluster.node_locks[i % 4]);
        let key = key.clone();
        handles.push(tokio::spawn(async move {
            let started = Instant::now();
            let guard = lock
                .get_write_lock(key, &format!("node-{}", i % 4), Duration::from_secs(2))
                .await
                .expect("healthy 3/4 majority must still form quorum when clients[0] is offline");
            let elapsed = started.elapsed();
            tokio::time::sleep(Duration::from_millis(2)).await;
            drop(guard);
            elapsed
        }));
    }

    for handle in handles {
        let elapsed = handle.await.expect("task join");
        assert!(
            elapsed < Duration::from_secs(1),
            "quorum acquisition with offline anchor voter took {elapsed:?} (>= 1s)"
        );
    }
}
