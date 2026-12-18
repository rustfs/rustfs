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

//! Ephyra-derived regression and 128-way concurrency property tests for
//! `FastObjectLockManager::acquire_locks_batch` and `LocalLock::acquire_guard_batch`.
//!
//! Covers BUG-NEW-1 discovered via coverage-guided shrinking
//! (`EPHYRA_REPLAY=4728111709203348496:0`): a single owner submitting duplicate
//! `ObjectKey`s in one `BatchLockRequest` (such as `[Write(k), Read(k)]`,
//! `[Read(k), Write(k)]`, or `[Write(k), Write(k)]`) previously self-deadlocked
//! against its own Phase-1 guard until `acquire_timeout` (10s) expired.

#[cfg(test)]
mod tests {
    use rustfs_lock::fast_lock::{BatchLockRequest, FastObjectLockManager, LockMode, LockPriority, ObjectLockRequest};
    use rustfs_lock::local_lock::LocalLock;
    use rustfs_lock::{GlobalLockManager, ObjectKey};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// Cross-platform deterministic SplitMix64 PRNG matching Ephyra's seed-replay discipline.
    struct EphyraRng(u64);

    impl EphyraRng {
        fn new(seed: u64) -> Self {
            Self(seed ^ 0x9E37_79B9_7F4A_7C15)
        }

        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        fn range_usize(&mut self, low: usize, high_inclusive: usize) -> usize {
            let span = (high_inclusive - low + 1) as u64;
            low + (self.next_u64() % span) as usize
        }

        fn chance(&mut self, numerator: u64, denominator: u64) -> bool {
            (self.next_u64() % denominator) < numerator
        }
    }

    /// Hierarchical delta-debugging (`ddmin`) shrinker following the Ephyra methodology.
    async fn ddmin_shrink<T, F, Fut>(items: Vec<T>, mut fails: F) -> Vec<T>
    where
        T: Clone,
        F: FnMut(Vec<T>) -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        let mut current = items;
        let mut n = 2usize;
        while current.len() >= 2 {
            let len = current.len();
            let parts = n;
            let chunk_size = len.div_ceil(parts);
            let mut reduced = false;

            for i in 0..parts {
                let start = i * chunk_size;
                if start >= len {
                    break;
                }
                let end = ((i + 1) * chunk_size).min(len);
                let mut complement = Vec::with_capacity(len - (end - start));
                complement.extend_from_slice(&current[..start]);
                complement.extend_from_slice(&current[end..]);
                if !complement.is_empty() && fails(complement.clone()).await {
                    current = complement;
                    n = (parts - 1).max(2);
                    reduced = true;
                    break;
                }
            }

            if !reduced {
                if n >= len {
                    break;
                }
                n = (n * 2).min(len);
            }
        }
        current
    }

    #[tokio::test]
    async fn ephyra_shrunk_counterexample_duplicate_key_batch_does_not_self_deadlock() {
        let manager = FastObjectLockManager::new();
        let k1 = ObjectKey::new("bkt", "k-1");

        // Exact minimal counterexample shrunk by Ephyra: `[(1, true), (1, false)]`
        // as well as `[Read(k), Write(k)]` and `[Write(k), Write(k)]`, across both
        // `all_or_nothing = true` (2PC) and `all_or_nothing = false` (best-effort).
        for all_or_nothing in [true, false] {
            for pattern in [
                vec![(k1.clone(), true), (k1.clone(), false)],
                vec![(k1.clone(), false), (k1.clone(), true)],
                vec![(k1.clone(), true), (k1.clone(), true)],
                vec![(k1.clone(), false), (k1.clone(), false)],
            ] {
                let expected_exclusive = pattern.iter().any(|(_, exclusive)| *exclusive);
                let mut batch = BatchLockRequest::new("single-owner").with_all_or_nothing(all_or_nothing);
                for (key, exclusive) in pattern {
                    let req = if exclusive {
                        ObjectLockRequest::new_write(key, "single-owner")
                    } else {
                        ObjectLockRequest::new_read(key, "single-owner").with_priority(LockPriority::High)
                    }
                    .with_acquire_timeout(Duration::from_millis(120));
                    batch.requests.push(req);
                }

                let started = Instant::now();
                let res = manager.acquire_locks_batch(batch).await;
                assert!(
                    res.all_acquired,
                    "same-owner duplicate-key batch (all_or_nothing={all_or_nothing}) must succeed: {:?}",
                    res.failed_locks
                );
                assert_eq!(res.guards.len(), 1);
                assert!(
                    started.elapsed() < Duration::from_millis(100),
                    "coalesced acquisition took {:?} instead of fast path",
                    started.elapsed()
                );

                let info = manager.get_lock_info(&k1).expect("lock must be active while guard held");
                assert_eq!(
                    info.mode,
                    if expected_exclusive {
                        LockMode::Exclusive
                    } else {
                        LockMode::Shared
                    }
                );
                drop(res);
                assert!(manager.get_lock_info(&k1).is_none());
            }
        }

        // Verify LocalLock::acquire_guard_batch handles duplicate keys immediately
        // without timing out or returning an internal missing-outcome error,
        // both when unlocked and when contended by another owner.
        let local = LocalLock::new("ns".to_string(), Arc::new(GlobalLockManager::new()));
        let started = Instant::now();
        let outcomes = local
            .acquire_guard_batch(&[k1.clone(), k1.clone()], "owner-a", Duration::from_millis(200), Duration::from_secs(5))
            .await;
        assert_eq!(outcomes.len(), 2);
        assert!(outcomes[0].is_ok(), "first slot acquires guard");
        assert!(
            matches!(outcomes[1], Err(rustfs_lock::error::LockError::AlreadyLocked { .. })),
            "duplicate slot reports immediate conflict without hanging: {:?}",
            outcomes[1]
        );
        assert!(started.elapsed() < Duration::from_millis(100));

        // While owner-a holds k1, a second owner requesting contended duplicate [k1, k1]
        // must receive Timeout/AlreadyLocked on EVERY slot (never LockError::Internal).
        let contended = local
            .acquire_guard_batch(&[k1.clone(), k1.clone()], "owner-b", Duration::from_millis(40), Duration::from_secs(5))
            .await;
        assert_eq!(contended.len(), 2);
        for (slot, res) in contended.into_iter().enumerate() {
            assert!(
                matches!(
                    res,
                    Err(rustfs_lock::error::LockError::Timeout { .. } | rustfs_lock::error::LockError::AlreadyLocked { .. })
                ),
                "contended duplicate slot {slot} must return Timeout/AlreadyLocked, got {res:?}"
            );
        }
        drop(outcomes);

        manager.shutdown().await;
    }

    #[tokio::test]
    async fn ephyra_seeded_property_and_128_way_concurrent_batch_lock_stress() {
        let base_seed: u64 = std::env::var("EPHYRA_SEED")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0xE941_2026_1209);

        // 1. Verify ddmin shrinker reduces a synthetic 10-item duplicate-key trace to length 2.
        let synthetic_trace = vec![
            (0u8, false),
            (2, false),
            (3, true),
            (1, true),
            (4, false),
            (5, true),
            (1, false),
            (6, false),
        ];
        let shrunk = ddmin_shrink(synthetic_trace, |candidate| async move {
            let mut seen_modes = std::collections::HashMap::<u8, Vec<bool>>::new();
            for (k, excl) in candidate {
                seen_modes.entry(k).or_default().push(excl);
            }
            seen_modes.values().any(|modes| modes.len() >= 2 && modes.iter().any(|m| *m))
        })
        .await;
        assert_eq!(shrunk.len(), 2, "ddmin must reduce duplicate-key witness to 2 operations");

        // 2. Seeded single-owner exploration across 64 randomized duplicate-heavy batches.
        let manager = Arc::new(FastObjectLockManager::new());
        for case_idx in 0..64u64 {
            let mut rng = EphyraRng::new(base_seed.wrapping_add(case_idx));
            let len = rng.range_usize(2, 16);
            let mut batch = BatchLockRequest::new("prop-owner").with_all_or_nothing(rng.chance(3, 4));
            for _ in 0..len {
                let key_id = rng.range_usize(0, 4);
                let key = ObjectKey::new("prop-bkt", format!("obj-{key_id}"));
                let exclusive = rng.chance(1, 2);
                let req = if exclusive {
                    ObjectLockRequest::new_write(key, "prop-owner")
                } else {
                    ObjectLockRequest::new_read(key, "prop-owner")
                }
                .with_acquire_timeout(Duration::from_millis(100));
                batch.requests.push(req);
            }
            let res = manager.acquire_locks_batch(batch).await;
            assert!(
                res.all_acquired,
                "seed={} case={} failed unexpectedly: {:?}",
                base_seed, case_idx, res.failed_locks
            );
            drop(res);
        }
        assert!(manager.list_locks().is_empty(), "all held locks must release after seeded property loop");

        // 3. 128-way concurrent batch lock stress (simulating 128 concurrent callers with overlapping
        // multi-shard keys and duplicate keys in each batch): global (shard, key) ordering + same-owner
        // coalescing must guarantee zero lock-order inversion or self deadlocks and zero leaked locks afterward.
        let mut tasks = tokio::task::JoinSet::new();
        for worker_id in 0..128usize {
            let mgr = Arc::clone(&manager);
            let worker_seed = base_seed ^ ((worker_id as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
            tasks.spawn(async move {
                let mut rng = EphyraRng::new(worker_seed);
                let owner = format!("owner-{worker_id:03}");
                for _round in 0..4 {
                    let mut batch = BatchLockRequest::new(owner.as_str()).with_all_or_nothing(true);
                    let count = rng.range_usize(2, 6);
                    for _ in 0..count {
                        let key_id = rng.range_usize(0, 23);
                        let key = ObjectKey::new("scale-128", format!("k-{key_id:02}"));
                        let req = if rng.chance(2, 5) {
                            ObjectLockRequest::new_write(key, owner.as_str())
                        } else {
                            ObjectLockRequest::new_read(key, owner.as_str())
                        }
                        .with_acquire_timeout(Duration::from_millis(1500));
                        batch.requests.push(req);
                    }
                    let res = mgr.acquire_locks_batch(batch).await;
                    if res.all_acquired {
                        tokio::task::yield_now().await;
                    }
                    drop(res);
                }
            });
        }

        let join_deadline = tokio::time::timeout(Duration::from_secs(20), async {
            while let Some(joined) = tasks.join_next().await {
                joined.expect("128-way batch lock worker panicked");
            }
        })
        .await;
        assert!(join_deadline.is_ok(), "128-way concurrent batch lock stress timed out (deadlock)");
        assert!(manager.list_locks().is_empty(), "all guards must release cleanly after 128-way burst");

        manager.shutdown().await;
    }
}
