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

//! Deterministic Simulation Tests (DST) for `rustfs-lock`.
//!
//! Runs multi-node distributed lock clusters in-process over [`SimNetwork`] and
//! [`SimClock`] with zero wall-clock sleeps, validating:
//! 1. Quorum mutual exclusion under 3-node and 4-node network partitions;
//! 2. Virtual-clock lease expiry, NTP wall-clock jump immunity, per-node
//!    monotonic clock drift, and distributed guard heartbeat vs. partition loss;
//! 3. Post-grant reply-loss orphan cleanup and recovery (`#7363`) for both
//!    single-lock and batch acquisitions;
//! 4. Bit-identical deterministic seed reproducibility under Swizzle-Clog
//!    fault schedules and concurrent multi-key contention;
//! 5. Mid-flight acquisition cancellation and partitioned guard-drop hygiene;
//! 6. Full `DstSimRemoteLockClient` RPC transport coverage.

#![cfg(feature = "dst")]

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rustfs_dst_faults::probe::ProbeRegistry;
use rustfs_dst_faults::scheduler::{FaultAction, SwizzleClogScheduler};
use rustfs_dst_faults::{dst_assert_always, dst_assert_sometimes};
use rustfs_dst_runtime::clock::SimClock;
use rustfs_dst_runtime::network::{LinkFaultProfile, NetworkTraceEvent, SimNetwork};
use rustfs_dst_runtime::rng::{RngSource as _, SimRng};
use rustfs_lock::client::dst_sim::{DstSimRemoteLockClient, RPC_ACQUIRE, RPC_ACQUIRE_BATCH};
use rustfs_lock::distributed_lock::DistributedLock;
use rustfs_lock::sys::{DstLockClock, LockClock as _};
use rustfs_lock::{DistributedLockGuard, LocalClient, LockClient, LockError, LockType, ObjectKey};

/// Simulated multi-node RustFS lock cluster backed by production [`LocalClient`]
/// and [`DistributedLock`] instances wired over [`SimClock`] and [`SimNetwork`].
struct DstLockCluster {
    node_ids: Vec<String>,
    sim_clock: SimClock,
    root_clock: DstLockClock,
    network: SimNetwork,
    probes: ProbeRegistry,
    node_clocks: Vec<DstLockClock>,
    locals: Vec<Arc<LocalClient>>,
    locks: Vec<DistributedLock>,
}

impl DstLockCluster {
    fn new(seed: u64, node_count: usize, quorum: usize, rpc_timeout: Duration) -> Self {
        let sim_clock = SimClock::new();
        let root_rng = SimRng::from_seed(seed);
        let root_clock = DstLockClock::new(sim_clock.clone(), root_rng.fork("lock-cluster"));
        let network = SimNetwork::new(sim_clock.clone(), root_rng.fork("sim-network"));
        let probes = ProbeRegistry::new();

        let node_ids: Vec<String> = (1..=node_count).map(|idx| format!("n{idx}")).collect();
        let mut node_clocks = Vec::with_capacity(node_count);
        let mut locals = Vec::with_capacity(node_count);

        for id in &node_ids {
            let node_clock = root_clock.for_node(id);
            let local = Arc::new(LocalClient::with_dst_clock(node_clock.clone()));
            DstSimRemoteLockClient::register_node(&network, id.clone(), Arc::clone(&local));
            node_clocks.push(node_clock);
            locals.push(local);
        }

        let mut locks = Vec::with_capacity(node_count);
        for (from_idx, from_id) in node_ids.iter().enumerate() {
            let mut peers: Vec<Arc<dyn LockClient>> = Vec::with_capacity(node_count);
            for (to_idx, to_id) in node_ids.iter().enumerate() {
                if from_idx == to_idx {
                    peers.push(Arc::clone(&locals[to_idx]) as Arc<dyn LockClient>);
                } else {
                    let remote = DstSimRemoteLockClient::new(
                        from_id.clone(),
                        to_id.clone(),
                        rpc_timeout,
                        network.clone(),
                        node_clocks[from_idx].clone(),
                    )
                    .with_probes(probes.clone());
                    peers.push(Arc::new(remote) as Arc<dyn LockClient>);
                }
            }
            locks.push(DistributedLock::new_with_dst_clock(
                format!("dst-lock-{from_id}"),
                peers,
                quorum,
                node_clocks[from_idx].clone(),
            ));
        }

        Self {
            node_ids,
            sim_clock,
            root_clock,
            network,
            probes,
            node_clocks,
            locals,
            locks,
        }
    }

    fn remote_client(&self, from_idx: usize, to_idx: usize, rpc_timeout: Duration) -> DstSimRemoteLockClient {
        DstSimRemoteLockClient::new(
            self.node_ids[from_idx].clone(),
            self.node_ids[to_idx].clone(),
            rpc_timeout,
            self.network.clone(),
            self.node_clocks[from_idx].clone(),
        )
        .with_probes(self.probes.clone())
    }

    /// Deterministically drive `fut` to completion by stepping `SimClock` in
    /// increments of `step` only after draining already-ready tasks.
    ///
    /// Never calls wall-clock `tokio::time::sleep`. Fails closed if `fut` does
    /// not complete within `max_sim_time`.
    async fn drive_until<F: Future>(&self, step: Duration, max_sim_time: Duration, fut: F) -> F::Output {
        assert!(!step.is_zero(), "simulation step must be non-zero");
        tokio::pin!(fut);
        let mut elapsed = Duration::ZERO;
        loop {
            for _ in 0..16 {
                if let Poll::Ready(output) = futures::poll!(&mut fut) {
                    return output;
                }
                tokio::task::yield_now().await;
            }
            assert!(
                elapsed < max_sim_time,
                "DST future did not complete within {max_sim_time:?} of simulated time (advanced {elapsed:?}, pending_cleanups={})",
                self.root_clock.pending_cleanups()
            );
            let delta = step.min(max_sim_time.saturating_sub(elapsed));
            self.sim_clock.advance(delta);
            elapsed = elapsed.saturating_add(delta);
        }
    }

    /// Advance simulated time by `total` in `step` increments, yielding between
    /// ticks so spawned tasks (heartbeats, reapers, cleanup retries) run cleanly.
    async fn advance_steps(&self, total: Duration, step: Duration) {
        assert!(!step.is_zero(), "simulation step must be non-zero");
        let mut remaining = total;
        while !remaining.is_zero() {
            let delta = step.min(remaining);
            self.sim_clock.advance(delta);
            remaining = remaining.saturating_sub(delta);
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
        }
    }

    /// Drive all background cleanup tasks tracked by `root_clock` to zero.
    async fn drain_cleanups(&self, step: Duration, max_sim_time: Duration) {
        assert!(!step.is_zero(), "simulation step must be non-zero");
        let mut elapsed = Duration::ZERO;
        loop {
            for _ in 0..16 {
                if self.root_clock.pending_cleanups() == 0 {
                    return;
                }
                tokio::task::yield_now().await;
            }
            assert!(
                elapsed < max_sim_time,
                "background lock cleanups failed to drain within {max_sim_time:?} (remaining={})",
                self.root_clock.pending_cleanups()
            );
            let delta = step.min(max_sim_time.saturating_sub(elapsed));
            self.sim_clock.advance(delta);
            elapsed = elapsed.saturating_add(delta);
        }
    }

    /// Assert zero active lock leases, zero underlying manager holders for
    /// `keys`, and zero pending background cleanup tasks across all nodes.
    async fn assert_zero_leaked_locks(&self, keys: &[ObjectKey]) {
        assert_eq!(self.root_clock.pending_cleanups(), 0, "expected zero pending cleanup tasks");
        for (idx, local) in self.locals.iter().enumerate() {
            let leases = local.list_lock_leases().await;
            assert!(
                leases.is_empty(),
                "node {} leaked {} active lock leases: {:?}",
                self.node_ids[idx],
                leases.len(),
                leases
            );
            for key in keys {
                assert!(
                    local.local_holder_snapshot(key).is_none(),
                    "node {} leaked FastObjectLockManager holder for {}",
                    self.node_ids[idx],
                    key
                );
            }
        }
    }

    fn set_all_links_delay(&self, delay_ms: u64) {
        self.network.set_default_profile(LinkFaultProfile {
            min_delay_ms: delay_ms,
            max_delay_ms: delay_ms,
            ..Default::default()
        });
    }
}

fn unix_ms(time: SystemTime) -> i64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_millis()).unwrap_or(i64::MAX),
        Err(e) => -(i64::try_from(e.duration().as_millis()).unwrap_or(i64::MAX)),
    }
}

// ============================================================================
// 1. Quorum Mutual Exclusion Under Network Partitions (3-node and 4-node)
// ============================================================================

#[tokio::test]
async fn dst_quorum_mutual_exclusion_under_3_node_partition() {
    let cluster = DstLockCluster::new(1001, 3, 2, Duration::from_millis(200));
    let key = ObjectKey::new("dst-bucket", "partition-3n");
    let timeout = Duration::from_millis(400);
    let ttl = Duration::from_secs(30);

    // Isolate n1 -> majority is {n2, n3} (2 >= quorum 2), minority is {n1} (1 < 2).
    cluster.network.isolate_node("n1");

    // Majority node n2 acquires exclusive lock cleanly.
    let guard_n2 = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[1].lock_guard(key.clone(), "writer-n2", timeout, ttl),
        )
        .await
        .expect("majority lock acquisition must not error")
        .expect("majority partition {n2, n3} must acquire quorum lock");
    assert!(!guard_n2.is_lock_lost());

    // Minority node n1 must be denied with QuorumNotReached (never dual writers).
    let n1_attempt = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[0].lock_guard(key.clone(), "writer-n1", timeout, ttl),
        )
        .await;
    match n1_attempt {
        Err(LockError::QuorumNotReached { required, .. }) => {
            assert_eq!(required, 2);
        }
        other => panic!("expected minority n1 to fail with QuorumNotReached, got: {other:?}"),
    }

    // Majority peer n3 must also be blocked while n2 holds the exclusive lock.
    let n3_attempt = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[2].lock_guard(key.clone(), "writer-n3", Duration::from_millis(150), ttl),
        )
        .await
        .expect("contended exclusive acquire must return Ok(None)");
    assert!(n3_attempt.is_none(), "peer n3 must not acquire exclusive lock while n2 holds it");

    // Even after healing, n1 must remain blocked while n2 still holds the guard.
    cluster.network.heal_all();
    let n1_after_heal = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[0].lock_guard(key.clone(), "writer-n1-healed", Duration::from_millis(150), ttl),
        )
        .await
        .expect("contended acquire after heal must return Ok(None)");
    assert!(
        n1_after_heal.is_none(),
        "n1 must not dual-write after heal while n2 still holds exclusive lock"
    );

    // Releasing n2's guard allows n1 to acquire immediately.
    drop(guard_n2);
    cluster
        .drain_cleanups(Duration::from_millis(10), Duration::from_secs(2))
        .await;

    let guard_n1 = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[0].lock_guard(key.clone(), "writer-n1-successor", timeout, ttl),
        )
        .await
        .expect("successor acquire must not error")
        .expect("n1 must acquire exclusive lock once n2 releases");
    drop(guard_n1);
    cluster
        .drain_cleanups(Duration::from_millis(10), Duration::from_secs(2))
        .await;

    cluster.assert_zero_leaked_locks(&[key]).await;
}

#[tokio::test]
async fn dst_quorum_mutual_exclusion_under_4_node_partitions() {
    // 4-node cluster with strict write quorum = 3 (matches RustFS N/2 + 1).
    let cluster = DstLockCluster::new(1002, 4, 3, Duration::from_millis(200));
    let key = ObjectKey::new("dst-bucket", "partition-4n");
    let timeout = Duration::from_millis(350);
    let ttl = Duration::from_secs(30);

    // Symmetric 2v2 split: {n1, n2} vs {n3, n4}. Neither side can reach quorum 3.
    cluster
        .network
        .partition_groups(&["n1".into(), "n2".into()], &["n3".into(), "n4".into()]);

    let side_a = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[0].lock_guard(key.clone(), "writer-side-a", timeout, ttl),
        )
        .await;
    assert!(
        matches!(side_a, Err(LockError::QuorumNotReached { required: 3, .. })),
        "2-node half must not reach 4-node write quorum 3, got: {side_a:?}"
    );

    let side_b = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[2].lock_guard(key.clone(), "writer-side-b", timeout, ttl),
        )
        .await;
    assert!(
        matches!(side_b, Err(LockError::QuorumNotReached { required: 3, .. })),
        "other 2-node half must not reach 4-node write quorum 3, got: {side_b:?}"
    );

    cluster
        .drain_cleanups(Duration::from_millis(10), Duration::from_secs(2))
        .await;
    cluster.assert_zero_leaked_locks(std::slice::from_ref(&key)).await;

    // Heal and create a 1v3 split: {n1} vs {n2, n3, n4}.
    cluster.network.heal_all();
    cluster.network.isolate_node("n1");

    let guard_majority = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[1].lock_guard(key.clone(), "writer-majority", timeout, ttl),
        )
        .await
        .expect("3-node majority acquisition must not error")
        .expect("3-node majority {n2, n3, n4} must reach write quorum 3");

    // Minority n1 is denied.
    let minority_res = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[0].lock_guard(key.clone(), "writer-minority", timeout, ttl),
        )
        .await;
    assert!(
        matches!(minority_res, Err(LockError::QuorumNotReached { required: 3, .. })),
        "isolated minority n1 must be denied, got: {minority_res:?}"
    );

    // Majority peer n4 is blocked by mutual exclusion while n2 holds the lock.
    let peer_res = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[3].lock_guard(key.clone(), "writer-n4", Duration::from_millis(150), ttl),
        )
        .await
        .expect("contended peer acquire must return Ok(None)");
    assert!(peer_res.is_none(), "n4 must not acquire while n2 holds exclusive lock");

    cluster.network.heal_all();
    drop(guard_majority);
    cluster
        .drain_cleanups(Duration::from_millis(10), Duration::from_secs(2))
        .await;
    cluster.assert_zero_leaked_locks(&[key]).await;
}

// ============================================================================
// 2. Virtual-Clock Lease Expiry, NTP Wall-Clock Jumps, and Per-Node Skew/Drift
// ============================================================================

#[tokio::test]
async fn dst_virtual_clock_lease_expiry_and_ntp_wall_clock_jump_immunity() {
    let wall_start = std::time::Instant::now();
    let cluster = DstLockCluster::new(2001, 2, 2, Duration::from_millis(200));
    let key = ObjectKey::new("dst-bucket", "ntp-skew-lease");
    let ttl = Duration::from_secs(30);

    let holder_req = cluster.node_clocks[0]
        .new_lock_request(key.clone(), LockType::Exclusive, "holder-n1")
        .with_acquire_timeout(Duration::from_millis(100))
        .with_ttl(ttl);
    let resp = cluster.locals[0]
        .acquire_lock(&holder_req)
        .await
        .expect("initial local acquire must succeed");
    assert!(resp.success);
    assert_eq!(cluster.locals[0].list_lock_leases().await.len(), 1);

    let baseline_wall_ms = unix_ms(cluster.node_clocks[0].now_system());

    // Jump wall clock FORWARD by +2 hours (7,200,000 ms).
    // Monotonic lease expiration must NOT prematurely expire the active lease.
    cluster.sim_clock.set_node_skew_ms("n1", 7_200_000);
    assert_eq!(unix_ms(cluster.node_clocks[0].now_system()) - baseline_wall_ms, 7_200_000);
    assert_eq!(
        cluster.locals[0].reclaim_expired().await,
        0,
        "forward NTP wall-clock jump must not expire a monotonic lease"
    );
    let contender_early = cluster.node_clocks[0]
        .new_lock_request(key.clone(), LockType::Exclusive, "contender-early")
        .with_acquire_timeout(Duration::from_millis(50))
        .with_ttl(ttl);
    let early_resp = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(1),
            cluster.locals[0].acquire_lock(&contender_early),
        )
        .await
        .expect("contender acquire must complete");
    assert!(!early_resp.success, "contender must remain blocked after forward wall-clock jump");

    // Jump wall clock BACKWARD by -2 hours (-7,200,000 ms), then advance virtual
    // monotonic time instantaneously past the 30s TTL.
    cluster.sim_clock.set_node_skew_ms("n1", -7_200_000);
    assert!(unix_ms(cluster.node_clocks[0].now_system()) < baseline_wall_ms);

    cluster.sim_clock.advance(Duration::from_secs(31));
    assert_eq!(
        cluster.locals[0].reclaim_expired().await,
        1,
        "monotonic lease must expire on schedule despite backward NTP wall-clock jump"
    );
    assert!(cluster.locals[0].list_lock_leases().await.is_empty());

    // A new writer can acquire immediately without waiting in wall-clock time.
    let successor_req = cluster.node_clocks[0]
        .new_lock_request(key.clone(), LockType::Exclusive, "successor-n1")
        .with_acquire_timeout(Duration::from_millis(100))
        .with_ttl(ttl);
    let successor_resp = cluster.locals[0]
        .acquire_lock(&successor_req)
        .await
        .expect("successor acquire must succeed");
    assert!(successor_resp.success);
    assert!(cluster.locals[0].release(&successor_req.lock_id).await.expect("release"));

    cluster.assert_zero_leaked_locks(&[key]).await;
    assert!(
        wall_start.elapsed() < Duration::from_secs(2),
        "virtual-clock lease expiry must complete without wall-clock sleeps (took {:?})",
        wall_start.elapsed()
    );
}

#[tokio::test]
async fn dst_per_node_monotonic_clock_drift_expires_leases_independently() {
    let cluster = DstLockCluster::new(2002, 3, 2, Duration::from_millis(200));
    let key = ObjectKey::new("dst-bucket", "drift-lease");
    let ttl = Duration::from_secs(30);

    // n1 runs +20% fast, n2 has 0% drift, n3 runs -20% slow.
    cluster.sim_clock.set_node_drift_ppm("n1", 200_000);
    cluster.sim_clock.set_node_drift_ppm("n3", -200_000);

    for (idx, local) in cluster.locals.iter().enumerate() {
        let req = cluster.node_clocks[idx]
            .new_lock_request(key.clone(), LockType::Exclusive, format!("holder-n{}", idx + 1))
            .with_acquire_timeout(Duration::from_millis(100))
            .with_ttl(ttl);
        let resp = local.acquire_lock(&req).await.expect("local acquire");
        assert!(resp.success);
    }

    // Global +26s => n1 local=31.2s (expired), n2 local=26.0s (alive), n3 local=20.8s (alive).
    cluster.sim_clock.advance(Duration::from_secs(26));
    assert_eq!(cluster.locals[0].reclaim_expired().await, 1, "fast node n1 must expire first");
    assert_eq!(cluster.locals[1].reclaim_expired().await, 0, "nominal node n2 must remain active");
    assert_eq!(cluster.locals[2].reclaim_expired().await, 0, "slow node n3 must remain active");
    assert!(cluster.locals[0].list_lock_leases().await.is_empty());
    assert_eq!(cluster.locals[1].list_lock_leases().await.len(), 1);
    assert_eq!(cluster.locals[2].list_lock_leases().await.len(), 1);

    // Global +5s (total 31s) => n2 local=31.0s (expired), n3 local=24.8s (still alive).
    cluster.sim_clock.advance(Duration::from_secs(5));
    assert_eq!(cluster.locals[1].reclaim_expired().await, 1, "nominal node n2 must now expire");
    assert_eq!(cluster.locals[2].reclaim_expired().await, 0, "slow node n3 must still remain active");
    assert!(cluster.locals[1].list_lock_leases().await.is_empty());
    assert_eq!(cluster.locals[2].list_lock_leases().await.len(), 1);

    // Global +7s (total 38s) => n3 local=30.4s (expired).
    cluster.sim_clock.advance(Duration::from_secs(7));
    assert_eq!(cluster.locals[2].reclaim_expired().await, 1, "slow node n3 must finally expire");

    cluster.assert_zero_leaked_locks(&[key]).await;
}

#[tokio::test]
async fn dst_distributed_guard_heartbeat_renews_until_partition_causes_expiry() {
    let wall_start = std::time::Instant::now();
    let cluster = DstLockCluster::new(2003, 3, 2, Duration::from_millis(200));
    let key = ObjectKey::new("dst-bucket", "heartbeat-expiry");
    let ttl = Duration::from_secs(12);

    let guard_n1 = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[0].lock_guard(key.clone(), "writer-n1", Duration::from_millis(400), ttl),
        )
        .await
        .expect("initial lock must not error")
        .expect("initial lock must succeed");
    assert!(!guard_n1.is_lock_lost());

    // Advance 20s in 500ms steps (nearly 2x TTL) while network is healthy:
    // background heartbeats on SimClock must keep refreshing quorum.
    cluster
        .advance_steps(Duration::from_secs(20), Duration::from_millis(500))
        .await;
    assert!(
        !guard_n1.is_lock_lost(),
        "healthy heartbeat must keep guard alive across multiple TTL periods"
    );

    // Contender n2 must still be blocked because heartbeats kept leases alive.
    let blocked = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[1].lock_guard(key.clone(), "contender-n2", Duration::from_millis(150), ttl),
        )
        .await
        .expect("contended acquire must return Ok(None)");
    assert!(blocked.is_none(), "n2 must remain blocked while n1 heartbeat is healthy");

    // Isolate n1 so it cannot refresh quorum on {n2, n3}, then advance past TTL.
    cluster.network.isolate_node("n1");
    cluster
        .advance_steps(Duration::from_secs(15), Duration::from_millis(500))
        .await;
    assert!(
        guard_n1.is_lock_lost(),
        "isolated guard must signal lock_lost once refresh quorum expires"
    );

    // Majority partition {n2, n3} can now acquire after n1's unrefreshed leases expire.
    let guard_n2 = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[1].lock_guard(key.clone(), "takeover-n2", Duration::from_millis(400), ttl),
        )
        .await
        .expect("majority takeover must not error")
        .expect("majority {n2, n3} must acquire once isolated holder's lease expires");
    assert!(!guard_n2.is_lock_lost());

    cluster.network.heal_all();
    drop(guard_n1);
    drop(guard_n2);
    cluster
        .drain_cleanups(Duration::from_millis(50), Duration::from_secs(5))
        .await;
    cluster.assert_zero_leaked_locks(&[key]).await;
    assert!(
        wall_start.elapsed() < Duration::from_secs(3),
        "heartbeat & expiry simulation ran in virtual time (took {:?})",
        wall_start.elapsed()
    );
}

// ============================================================================
// 3. Post-Grant Reply-Loss Cleanup & Recovery (#7363)
// ============================================================================

#[tokio::test]
async fn dst_post_grant_reply_loss_cleans_up_orphan_grant_7363() {
    let cluster = DstLockCluster::new(3001, 3, 2, Duration::from_millis(200));
    let key_dist = ObjectKey::new("dst-bucket", "reply-loss-dist-7363");
    let key_direct = ObjectKey::new("dst-bucket", "reply-loss-direct-7363");
    let ttl = Duration::from_secs(30);

    // Part A: End-to-end DistributedLock quorum failure under post-grant reply loss.
    // Partition n1 <-> n3 and drop replies after apply on n1 -> n2.
    cluster.network.partition_groups(&["n1".into()], &["n3".into()]);
    cluster.network.set_link_profile(
        "n1",
        "n2",
        LinkFaultProfile {
            post_apply_reply_drop_prob: 1.0,
            min_delay_ms: 10,
            max_delay_ms: 10,
            ..Default::default()
        },
    );

    let failed_acquire = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(3),
            cluster.locks[0].lock_guard(key_dist.clone(), "writer-7363", Duration::from_millis(500), ttl),
        )
        .await;
    assert!(
        !matches!(failed_acquire, Ok(Some(_))),
        "quorum must fail when n3 is partitioned and n2 reply is dropped, got: {failed_acquire:?}"
    );

    // Verify non-vacuously that n2 actually executed Acquire and its reply dropped.
    let trace = cluster.network.trace_snapshot();
    assert!(
        trace.iter().any(|ev| {
            ev.from == "n1" && ev.to == "n2" && ev.method == RPC_ACQUIRE && ev.outcome == "reply_dropped_after_apply"
        }),
        "expected SimNetwork trace to record reply_dropped_after_apply for n1 -> n2 Acquire"
    );
    let reply_loss_hits = cluster
        .probes
        .snapshot()
        .get("lock.dst.post_grant_reply_lost")
        .map_or(0, |st| st.pass_count);
    assert!(reply_loss_hits >= 1, "expected lock.dst.post_grant_reply_lost probe to fire");

    // Heal network and advance virtual clock far less than the 30s TTL:
    // deferred exact-ID cleanup must reclaim every orphan grant before expiry.
    cluster.network.heal_all();
    cluster
        .drain_cleanups(Duration::from_millis(50), Duration::from_secs(5))
        .await;
    assert!(
        cluster.sim_clock.global_instant().as_millis() < 10_000,
        "cleanup must complete well before the 30s TTL"
    );
    cluster.assert_zero_leaked_locks(std::slice::from_ref(&key_dist)).await;

    // A successor writer acquires immediately with zero residual contention.
    let successor = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[1].lock_guard(key_dist.clone(), "successor-7363", Duration::from_millis(300), ttl),
        )
        .await
        .expect("successor acquire must not error")
        .expect("successor must immediately acquire after orphan cleanup");
    drop(successor);
    cluster
        .drain_cleanups(Duration::from_millis(10), Duration::from_secs(2))
        .await;

    // Part B: Direct post-grant reply loss followed by immediate full partition
    // so we prove the live orphan sits on n2, blocks contenders, and is then
    // actively reclaimed (`LockCleanupOutcome::Released`) upon link heal.
    cluster.network.set_link_profile(
        "n1",
        "n2",
        LinkFaultProfile {
            post_apply_reply_drop_prob: 1.0,
            ..Default::default()
        },
    );
    let remote_n1_to_n2 = cluster.remote_client(0, 1, Duration::from_millis(200));
    let req = cluster.node_clocks[0]
        .new_lock_request(key_direct.clone(), LockType::Exclusive, "orphan-creator")
        .with_acquire_timeout(Duration::from_millis(200))
        .with_ttl(ttl);
    let resp = remote_n1_to_n2
        .acquire_lock(&req)
        .await
        .expect("reply loss returns synthetic timeout LockResponse");
    assert!(!resp.success, "caller must observe acquire timeout on ReplyLost");

    // Immediately sever n1 <-> n2 before the spawned cleanup task runs its first tick.
    cluster.network.partition_groups(&["n1".into()], &["n2".into()]);
    cluster
        .advance_steps(Duration::from_millis(300), Duration::from_millis(50))
        .await;

    // Confirm the orphan lease is genuinely alive on n2 and blocks contenders!
    let leases_on_n2 = cluster.locals[1].list_lock_leases().await;
    assert_eq!(leases_on_n2.len(), 1, "orphan grant must reside on n2 while partitioned");
    assert_eq!(leases_on_n2[0].resource, key_direct);
    assert_eq!(leases_on_n2[0].owner, "orphan-creator");
    let orphan_status = cluster.locals[1]
        .check_status(&req.lock_id)
        .await
        .expect("check_status for orphan")
        .expect("exact orphan LockId must be active on n2");
    assert_eq!(orphan_status.id, req.lock_id);
    assert!(
        cluster.root_clock.pending_cleanups() >= 1,
        "deferred cleanup task must stay alive while n2 is unreachable"
    );
    let blocked_req = cluster.node_clocks[1]
        .new_lock_request(key_direct.clone(), LockType::Exclusive, "blocked-by-orphan")
        .with_acquire_timeout(Duration::from_millis(40))
        .with_ttl(ttl);
    let blocked_resp = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(1),
            cluster.locals[1].acquire_lock(&blocked_req),
        )
        .await
        .expect("local contention check");
    assert!(!blocked_resp.success, "orphan grant must block new contenders until cleanup heals");

    // Heal link: deferred exact-ID cleanup must actively reclaim the orphan well before 30s TTL.
    let before_heal_ms = cluster.sim_clock.global_instant().as_millis();
    cluster.network.heal_all();
    cluster
        .drain_cleanups(Duration::from_millis(50), Duration::from_secs(5))
        .await;
    let heal_recovery_ms = cluster.sim_clock.global_instant().as_millis() - before_heal_ms;
    assert!(
        heal_recovery_ms < 5_000,
        "orphan must be reclaimed by exact-ID cleanup within 5s of heal, not 30s TTL (took {heal_recovery_ms}ms)"
    );
    let reclaimed_hits = cluster
        .probes
        .snapshot()
        .get("lock.dst.indeterminate_cleanup_reclaimed")
        .map_or(0, |st| st.pass_count);
    assert!(
        reclaimed_hits >= 1,
        "expected indeterminate_cleanup_reclaimed probe to confirm Released outcome"
    );
    cluster.assert_zero_leaked_locks(&[key_dist, key_direct.clone()]).await;

    // Contender now acquires immediately on n2.
    let unblocked_req = cluster.node_clocks[1]
        .new_lock_request(key_direct.clone(), LockType::Exclusive, "unblocked-after-heal")
        .with_acquire_timeout(Duration::from_millis(100))
        .with_ttl(ttl);
    let unblocked = cluster.locals[1]
        .acquire_lock(&unblocked_req)
        .await
        .expect("post-heal acquire");
    assert!(unblocked.success);
    assert!(cluster.locals[1].release(&unblocked_req.lock_id).await.expect("release"));
    cluster.assert_zero_leaked_locks(&[key_direct]).await;
}

#[tokio::test]
async fn dst_batch_post_grant_reply_loss_cleans_up_orphan_grants_7363() {
    let cluster = DstLockCluster::new(3002, 3, 2, Duration::from_millis(200));
    let keys: Vec<ObjectKey> = (0..4)
        .map(|i| ObjectKey::new("dst-bucket", format!("batch-7363-{i}")))
        .collect();
    let ttl = Duration::from_secs(30);

    // Partition n1 <-> n3 and drop post-apply replies on n1 -> n2.
    cluster.network.partition_groups(&["n1".into()], &["n3".into()]);
    cluster.network.set_link_profile(
        "n1",
        "n2",
        LinkFaultProfile {
            post_apply_reply_drop_prob: 1.0,
            min_delay_ms: 10,
            max_delay_ms: 10,
            ..Default::default()
        },
    );

    let batch_results = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(3),
            cluster.locks[0].acquire_guard_batch(&keys, "batch-writer-7363", Duration::from_millis(500), ttl),
        )
        .await;
    assert_eq!(batch_results.len(), keys.len());
    for (idx, res) in batch_results.iter().enumerate() {
        assert!(
            res.is_err(),
            "batch key {idx} must fail quorum when n3 is partitioned and n2 reply dropped"
        );
    }

    let trace = cluster.network.trace_snapshot();
    assert!(
        trace.iter().any(|ev| {
            ev.from == "n1" && ev.to == "n2" && ev.method == RPC_ACQUIRE_BATCH && ev.outcome == "reply_dropped_after_apply"
        }),
        "expected SimNetwork trace to record batch reply_dropped_after_apply"
    );
    let batch_probe_hits = cluster
        .probes
        .snapshot()
        .get("lock.dst.batch_post_grant_reply_lost")
        .map_or(0, |st| st.pass_count);
    assert!(batch_probe_hits >= 1, "expected lock.dst.batch_post_grant_reply_lost probe to fire");

    // Heal network and drain deferred cleanups well before TTL.
    cluster.network.heal_all();
    cluster
        .drain_cleanups(Duration::from_millis(50), Duration::from_secs(5))
        .await;
    assert!(
        cluster.sim_clock.global_instant().as_millis() < 10_000,
        "batch orphan cleanup must complete well before 30s TTL"
    );
    cluster.assert_zero_leaked_locks(&keys).await;

    // Verify all 4 keys can now be batch-acquired cleanly on n2.
    let clean_guards: Vec<DistributedLockGuard> = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[1].acquire_guard_batch(&keys, "batch-successor", Duration::from_millis(400), ttl),
        )
        .await
        .into_iter()
        .map(|res| res.expect("post-cleanup batch acquire must succeed"))
        .collect();
    assert_eq!(clean_guards.len(), keys.len());
    drop(clean_guards);
    cluster
        .drain_cleanups(Duration::from_millis(10), Duration::from_secs(2))
        .await;
    cluster.assert_zero_leaked_locks(&keys).await;
}

// ============================================================================
// 4. Deterministic Seed Reproducibility Under Faults and Contention
// ============================================================================

#[derive(Clone, Debug, PartialEq, Eq)]
struct CampaignOutcome {
    round: usize,
    node_idx: usize,
    key: String,
    lock_type: &'static str,
    granted: bool,
    lock_uuid: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CampaignDigest {
    outcomes: Vec<CampaignOutcome>,
    trace: Vec<NetworkTraceEvent>,
    granted_count: usize,
    denied_count: usize,
}

fn apply_lock_fault_action(cluster: &DstLockCluster, action: &FaultAction) {
    match action {
        FaultAction::PartitionHalves { group_a, group_b } => {
            cluster.network.partition_groups(group_a, group_b);
        }
        FaultAction::AsymmetricCut { from, to } => {
            cluster.network.partition_one_way(from.clone(), to.clone());
        }
        FaultAction::IsolateNode { node } => {
            cluster.network.isolate_node(node);
        }
        FaultAction::ClogLink {
            from,
            to,
            drop_pct,
            reply_drop_pct,
            max_delay_ms,
        } => {
            cluster.network.set_link_profile(
                from.clone(),
                to.clone(),
                LinkFaultProfile {
                    partitioned: false,
                    drop_prob: f64::from(*drop_pct) / 100.0,
                    post_apply_reply_drop_prob: f64::from(*reply_drop_pct) / 100.0,
                    min_delay_ms: 1,
                    max_delay_ms: (*max_delay_ms).max(1),
                },
            );
        }
        FaultAction::CrashNode { node } => {
            cluster.network.set_node_down(node.clone(), true);
        }
        FaultAction::RestartNode { node } => {
            cluster.network.set_node_down(node.clone(), false);
        }
        FaultAction::ClockSkew { node, skew_ms } => {
            cluster.sim_clock.set_node_skew_ms(node.clone(), *skew_ms);
        }
        FaultAction::HealAll => {
            cluster.network.heal_all();
            for id in &cluster.node_ids {
                cluster.network.set_node_down(id.clone(), false);
            }
            cluster.sim_clock.clear_faults();
        }
        FaultAction::DriveOffline { .. } | FaultAction::DriveOnline { .. } | FaultAction::BitrotDrive { .. } => {}
    }
}

async fn run_seeded_lock_campaign(seed: u64) -> CampaignDigest {
    let cluster = DstLockCluster::new(seed, 3, 2, Duration::from_millis(120));
    let workload_rng = SimRng::from_seed(seed).fork("workload");
    let scheduler = SwizzleClogScheduler::new(cluster.node_ids.clone(), 0, SimRng::from_seed(seed).fork("faults"));
    let plan = scheduler.generate_plan(24);
    let keys: Vec<ObjectKey> = (0..3).map(|i| ObjectKey::new("dst-campaign", format!("k{i}"))).collect();

    let mut active_exclusive: BTreeMap<String, DistributedLockGuard> = BTreeMap::new();
    let mut active_shared: BTreeMap<String, Vec<DistributedLockGuard>> = BTreeMap::new();
    let mut outcomes = Vec::new();
    let mut granted_count = 0usize;
    let mut denied_count = 0usize;

    for (round, action) in plan.iter().enumerate() {
        apply_lock_fault_action(&cluster, action);

        // Deterministically release an existing guard on some rounds to churn ownership.
        let release_key = keys[workload_rng.gen_range_usize(keys.len())].to_string();
        if workload_rng.gen_bool(0.5) {
            if let Some(guard) = active_exclusive.remove(&release_key) {
                drop(guard);
            }
            if let Some(shared) = active_shared.remove(&release_key) {
                drop(shared);
            }
            cluster
                .advance_steps(Duration::from_millis(40), Duration::from_millis(10))
                .await;
        }

        // Pick two nodes and attempt acquisitions on deterministically chosen keys.
        for _ in 0..2 {
            let node_idx = workload_rng.gen_range_usize(cluster.node_ids.len());
            let key_idx = workload_rng.gen_range_usize(keys.len());
            let key = keys[key_idx].clone();
            let key_str = key.to_string();
            let is_exclusive = workload_rng.gen_bool(0.65);
            let lock_type_label = if is_exclusive { "exclusive" } else { "shared" };
            let owner = format!("client-r{round}-n{node_idx}");
            let acquire_timeout = Duration::from_millis(120);
            let ttl = Duration::from_secs(15);

            let res = if is_exclusive {
                cluster
                    .drive_until(
                        Duration::from_millis(10),
                        Duration::from_secs(2),
                        cluster.locks[node_idx].lock_guard(key.clone(), &owner, acquire_timeout, ttl),
                    )
                    .await
            } else {
                cluster
                    .drive_until(
                        Duration::from_millis(10),
                        Duration::from_secs(2),
                        cluster.locks[node_idx].rlock_guard(key.clone(), &owner, acquire_timeout, ttl),
                    )
                    .await
            };

            // Prune any previously held guards whose heartbeat already observed lock loss
            // (for example, after an isolated node's lease expired on the majority side).
            active_exclusive.retain(|_, g| !g.is_lock_lost());
            for list in active_shared.values_mut() {
                list.retain(|g| !g.is_lock_lost());
            }
            active_shared.retain(|_, list| !list.is_empty());

            match res {
                Ok(Some(guard)) => {
                    granted_count += 1;
                    let has_live_writer = active_exclusive.get(&key_str).is_some_and(|g| !g.is_lock_lost());
                    let has_live_readers = active_shared
                        .get(&key_str)
                        .is_some_and(|list| list.iter().any(|g| !g.is_lock_lost()));
                    let mutual_exclusion_ok = if is_exclusive {
                        !has_live_writer && !has_live_readers
                    } else {
                        !has_live_writer
                    };
                    dst_assert_always!(&cluster.probes, "lock.dst.mutual_exclusion", mutual_exclusion_ok, {
                        "round": round,
                        "key": key_str,
                        "lock_type": lock_type_label,
                        "has_live_writer": has_live_writer,
                        "has_live_readers": has_live_readers,
                    });
                    assert!(
                        mutual_exclusion_ok,
                        "mutual exclusion violation on {key_str} at round {round} (type={lock_type_label})"
                    );
                    let granted_uuid = guard.lock_id().uuid.clone();
                    if is_exclusive {
                        active_exclusive.insert(key_str.clone(), guard);
                    } else {
                        active_shared.entry(key_str.clone()).or_default().push(guard);
                    }
                    outcomes.push(CampaignOutcome {
                        round,
                        node_idx,
                        key: key_str,
                        lock_type: lock_type_label,
                        granted: true,
                        lock_uuid: Some(granted_uuid),
                    });
                }
                Ok(None) | Err(_) => {
                    denied_count += 1;
                    dst_assert_sometimes!(&cluster.probes, "lock.dst.contention_or_fault_denied", true);
                    outcomes.push(CampaignOutcome {
                        round,
                        node_idx,
                        key: key_str,
                        lock_type: lock_type_label,
                        granted: false,
                        lock_uuid: None,
                    });
                }
            }
        }
    }

    // Final convergence: heal everything, drop all held guards, drain cleanups,
    // and assert zero leaked locks and zero invariant violations.
    apply_lock_fault_action(&cluster, &FaultAction::HealAll);
    drop(active_exclusive);
    drop(active_shared);
    cluster
        .drain_cleanups(Duration::from_millis(50), Duration::from_secs(10))
        .await;
    // Advance once to let any final expired tombstones/reapers settle cleanly.
    for local in &cluster.locals {
        let _ = local.reclaim_expired().await;
    }
    cluster.assert_zero_leaked_locks(&keys).await;
    assert!(
        cluster.probes.violations().is_empty(),
        "unexpected DST safety violations: {:?}",
        cluster.probes.violations()
    );

    CampaignDigest {
        outcomes,
        trace: cluster.network.trace_snapshot(),
        granted_count,
        denied_count,
    }
}

#[tokio::test]
async fn dst_deterministic_seed_reproducibility_under_swizzle_clog_faults() {
    let run_a = run_seeded_lock_campaign(2026_3491).await;
    let run_b = run_seeded_lock_campaign(2026_3491).await;
    let run_different = run_seeded_lock_campaign(2026_9999).await;

    assert!(
        run_a.granted_count > 0 && run_a.denied_count > 0,
        "campaign must non-vacuously exercise both grants ({}) and denials ({})",
        run_a.granted_count,
        run_a.denied_count
    );
    assert_eq!(
        run_a.outcomes, run_b.outcomes,
        "same seed must produce identical lock grant/deny outcomes and LockId UUIDs"
    );
    assert_eq!(run_a.trace, run_b.trace, "same seed must produce identical SimNetwork RPC traces");
    assert_ne!(
        run_a.outcomes, run_different.outcomes,
        "distinct seeds must explore distinct fault and contention trajectories"
    );
}

// ============================================================================
// 5. Lock Cancellation & Guard Drop Hygiene
// ============================================================================

#[tokio::test]
async fn dst_mid_flight_acquire_cancellation_leaves_zero_leaked_locks() {
    let cluster = DstLockCluster::new(5001, 3, 2, Duration::from_millis(400));
    let key_early = ObjectKey::new("dst-bucket", "cancel-in-request-transit");
    let key_late = ObjectKey::new("dst-bucket", "cancel-in-reply-transit");
    let batch_keys: Vec<ObjectKey> = (0..3)
        .map(|i| ObjectKey::new("dst-bucket", format!("cancel-batch-{i}")))
        .collect();
    let key_direct_cancel = ObjectKey::new("dst-bucket", "cancel-direct-remote");
    let ttl = Duration::from_secs(30);

    // 60ms one-way transit delay on all remote links (120ms RTT).
    cluster.set_all_links_delay(60);

    // Case A: Cancel single-lock acquisition while remote requests are still in forward transit (30ms < 60ms).
    {
        let mut fut = Box::pin(cluster.locks[0].lock_guard(key_early.clone(), "cancel-early", Duration::from_millis(500), ttl));
        assert!(matches!(futures::poll!(&mut fut), Poll::Pending));
        cluster
            .advance_steps(Duration::from_millis(30), Duration::from_millis(10))
            .await;
        assert!(matches!(futures::poll!(&mut fut), Poll::Pending));
        drop(fut);
    }

    // Case B: Cancel single-lock acquisition AFTER remote peers granted (75ms: past 60ms request delay,
    // before 120ms reply arrival). Dropping the future MUST clean up the remote grants.
    {
        let mut fut = Box::pin(cluster.locks[0].lock_guard(key_late.clone(), "cancel-late", Duration::from_millis(500), ttl));
        assert!(matches!(futures::poll!(&mut fut), Poll::Pending));
        cluster
            .advance_steps(Duration::from_millis(75), Duration::from_millis(15))
            .await;
        // Remote peers n2 and n3 should have granted before the reply reaches n1.
        drop(fut);
    }

    // Case C: Cancel batch acquisition mid-flight while replies are in transit (75ms).
    {
        let mut batch_fut =
            Box::pin(cluster.locks[0].acquire_guard_batch(&batch_keys, "cancel-batch", Duration::from_millis(500), ttl));
        assert!(matches!(futures::poll!(&mut batch_fut), Poll::Pending));
        cluster
            .advance_steps(Duration::from_millis(75), Duration::from_millis(15))
            .await;
        drop(batch_fut);
    }

    // Case D: Directly cancel a DstSimRemoteLockClient::acquire_lock future while the
    // reply is in return transit after n2 already granted (exercises InFlightAcquireCleanupGuard).
    {
        let remote = cluster.remote_client(0, 1, Duration::from_millis(400));
        let req = cluster.node_clocks[0]
            .new_lock_request(key_direct_cancel.clone(), LockType::Exclusive, "cancel-direct-remote")
            .with_acquire_timeout(Duration::from_millis(400))
            .with_ttl(ttl);
        let mut remote_fut = Box::pin(remote.acquire_lock(&req));
        assert!(matches!(futures::poll!(&mut remote_fut), Poll::Pending));
        cluster
            .advance_steps(Duration::from_millis(75), Duration::from_millis(15))
            .await;
        // Poll past SimNetwork's post-delay yield_now() so handler.handle executes on n2
        // and the future parks in return-path transit delay.
        for _ in 0..4 {
            assert!(matches!(futures::poll!(&mut remote_fut), Poll::Pending));
        }
        assert!(
            cluster.locals[1]
                .check_status(&req.lock_id)
                .await
                .expect("check_status before direct drop")
                .is_some(),
            "n2 must have granted the remote request before caller drops future in return transit"
        );
        drop(remote_fut);
    }

    // Drain all cancellation cleanups well below the 30s TTL.
    cluster
        .drain_cleanups(Duration::from_millis(20), Duration::from_secs(5))
        .await;
    assert!(
        cluster.sim_clock.global_instant().as_millis() < 10_000,
        "cancellation cleanup must finish well before the 30s TTL"
    );

    let cancel_probe_hits = cluster
        .probes
        .snapshot()
        .get("lock.dst.in_flight_acquire_cancelled")
        .map_or(0, |st| st.pass_count);
    assert!(
        cancel_probe_hits >= 1,
        "expected lock.dst.in_flight_acquire_cancelled probe to record dropped remote acquires"
    );

    let mut all_keys = vec![key_early.clone(), key_late.clone(), key_direct_cancel.clone()];
    all_keys.extend(batch_keys.iter().cloned());
    cluster.assert_zero_leaked_locks(&all_keys).await;

    // Verify every single cancelled key is immediately acquirable by a fresh writer.
    cluster.set_all_links_delay(0);
    for key in &all_keys {
        let guard = cluster
            .drive_until(
                Duration::from_millis(10),
                Duration::from_secs(2),
                cluster.locks[1].lock_guard(key.clone(), "post-cancel-writer", Duration::from_millis(300), ttl),
            )
            .await
            .expect("post-cancel acquire must not error")
            .expect("cancelled key must be immediately acquirable with zero leak");
        drop(guard);
    }
    cluster
        .drain_cleanups(Duration::from_millis(10), Duration::from_secs(2))
        .await;
    cluster.assert_zero_leaked_locks(&all_keys).await;
}

#[tokio::test]
async fn dst_guard_drop_under_partition_reclaims_all_peers_on_heal() {
    let cluster = DstLockCluster::new(5002, 3, 2, Duration::from_millis(200));
    let key = ObjectKey::new("dst-bucket", "guard-drop-partition");
    let ttl = Duration::from_secs(30);

    let guard = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[0].lock_guard(key.clone(), "writer-drop", Duration::from_millis(400), ttl),
        )
        .await
        .expect("initial acquire must not error")
        .expect("initial acquire must succeed");

    // Isolate n1 and immediately drop its guard.
    cluster.network.isolate_node("n1");
    drop(guard);

    // Advance 400ms while isolated: local grant on n1 releases immediately, while
    // remote peer cleanup stays queued until links heal.
    cluster
        .advance_steps(Duration::from_millis(400), Duration::from_millis(50))
        .await;
    assert!(
        cluster.locals[0].list_lock_leases().await.is_empty(),
        "local node n1 must release immediately on guard drop"
    );
    let remote_leases_while_partitioned: usize =
        cluster.locals[1].list_lock_leases().await.len() + cluster.locals[2].list_lock_leases().await.len();
    assert!(
        remote_leases_while_partitioned >= 1,
        "at least one remote peer must still hold the lease while n1 is partitioned"
    );
    assert!(
        cluster.root_clock.pending_cleanups() >= 1,
        "deferred guard release task must stay active across partition"
    );

    // Heal network: deferred cleanup must reclaim remote peer lease well before 30s TTL.
    cluster.network.heal_all();
    cluster
        .drain_cleanups(Duration::from_millis(50), Duration::from_secs(5))
        .await;
    assert!(
        cluster.sim_clock.global_instant().as_millis() < 10_000,
        "partitioned guard drop cleanup must finish well before 30s TTL"
    );
    cluster.assert_zero_leaked_locks(std::slice::from_ref(&key)).await;

    // Successor acquires immediately on majority peers.
    let successor = cluster
        .drive_until(
            Duration::from_millis(10),
            Duration::from_secs(2),
            cluster.locks[2].lock_guard(key.clone(), "successor-after-drop", Duration::from_millis(300), ttl),
        )
        .await
        .expect("successor acquire must not error")
        .expect("successor must acquire cleanly after guard-drop cleanup");
    drop(successor);
    cluster
        .drain_cleanups(Duration::from_millis(10), Duration::from_secs(2))
        .await;
    cluster.assert_zero_leaked_locks(&[key]).await;
}

// ============================================================================
// 6. Full DstSimRemoteLockClient RPC Transport Coverage
// ============================================================================

#[tokio::test]
async fn dst_sim_rpc_transport_covers_all_lock_client_operations() {
    let cluster = DstLockCluster::new(6001, 2, 2, Duration::from_millis(200));
    let remote = cluster.remote_client(0, 1, Duration::from_millis(200));
    let key = ObjectKey::new("dst-bucket", "rpc-coverage");

    assert_eq!(remote.from_node(), "n1");
    assert_eq!(remote.to_node(), "n2");
    assert_eq!(remote.rpc_timeout(), Duration::from_millis(200));
    assert!(!remote.is_local().await);
    assert!(remote.is_online().await);

    // Shared acquire with CacheFenceStamp requested verifies wire JSON round-trip.
    let shared_req = cluster.node_clocks[0]
        .new_lock_request(key.clone(), LockType::Shared, "rpc-reader")
        .with_acquire_timeout(Duration::from_millis(200))
        .with_ttl(Duration::from_secs(10))
        .request_cache_fence_stamp();
    let shared_acquired = remote.acquire_lock(&shared_req).await.expect("remote shared acquire");
    assert!(shared_acquired.success);
    assert!(
        shared_acquired.cache_fence_stamp.is_some(),
        "CacheFenceStamp must survive DstSimRemoteLockClient wire round-trip"
    );
    assert!(remote.release(&shared_req.lock_id).await.expect("release shared"));

    // Exclusive acquire exercises status, refresh, stats, and force_release RPCs.
    let req = cluster.node_clocks[0]
        .new_lock_request(key.clone(), LockType::Exclusive, "rpc-owner")
        .with_acquire_timeout(Duration::from_millis(200))
        .with_ttl(Duration::from_secs(10));
    let acquired = remote.acquire_lock(&req).await.expect("remote acquire");
    assert!(acquired.success);

    // CheckStatus returns active LockInfo.
    let status = remote
        .check_status(&req.lock_id)
        .await
        .expect("check_status")
        .expect("lock must be active");
    assert_eq!(status.id, req.lock_id);
    assert_eq!(status.owner, "rpc-owner");

    // Refresh extends the lease across virtual time past the initial 10s TTL.
    cluster.sim_clock.advance(Duration::from_secs(7));
    assert!(remote.refresh(&req.lock_id).await.expect("refresh"));
    cluster.sim_clock.advance(Duration::from_secs(6));
    assert_eq!(
        cluster.locals[1].reclaim_expired().await,
        0,
        "refreshed lease must survive beyond original 10s TTL"
    );
    assert!(
        remote
            .check_status(&req.lock_id)
            .await
            .expect("check_status after refresh")
            .is_some(),
        "lock must still be held after refresh"
    );

    // GetStats succeeds over RPC.
    let _stats = remote.get_stats().await.expect("get_stats");

    // ForceRelease removes the active grant.
    assert!(remote.force_release(&req.lock_id).await.expect("force_release"));
    assert!(
        remote
            .check_status(&req.lock_id)
            .await
            .expect("check_status after force_release")
            .is_none()
    );

    // NodeDown causes Ping / is_online to report false and Acquire to return Network error.
    cluster.network.set_node_down("n2", true);
    assert!(!remote.is_online().await);
    let down_req = cluster.node_clocks[0]
        .new_lock_request(key.clone(), LockType::Exclusive, "rpc-down")
        .with_acquire_timeout(Duration::from_millis(100))
        .with_ttl(Duration::from_secs(10));
    let down_err = remote
        .acquire_lock(&down_req)
        .await
        .expect_err("down peer must fail with LockError::Network");
    assert!(matches!(down_err, LockError::Network { .. }));

    cluster.network.set_node_down("n2", false);
    assert!(remote.is_online().await);
    cluster.assert_zero_leaked_locks(&[key]).await;
}
