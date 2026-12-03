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

#[path = "support/hot_key_cluster.rs"]
mod hot_key_cluster;

use hot_key_cluster::simulated_lock_cluster;
use rustfs_lock::ObjectKey;
use std::sync::{Arc, atomic::AtomicBool};
use std::time::{Duration, Instant};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn preferred_anchor_voter_offline_forms_quorum_sub_second() {
    let voter_online = std::array::from_fn(|idx| Arc::new(AtomicBool::new(idx != 0)));
    let node_locks = simulated_lock_cluster(Duration::from_millis(1), &voter_online, &Arc::default(), &Arc::default());

    let key = ObjectKey::new("bucket", "hot-key-offline-anchor");
    // Run multiple sequential + concurrent writes across nodes 1..=3 (and even node 0!)
    // so both attempt == 1 AND contended attempt > 1 (`serialize_on_anchor = true`) are exercised!
    let mut handles = Vec::new();
    for i in 0..12usize {
        let lock = Arc::clone(&node_locks[i % node_locks.len()]);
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
