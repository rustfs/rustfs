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

//! Exercise the production replay cache with a transient wall-clock step and correction.

use super::{
    INTERNODE_OPERATION_GRPC_READ_ALL, INTERNODE_TRANSPORT_BACKEND_GRPC, RpcNonceCache, RpcNonceRecord, RpcReplayCacheMetricScope,
};
use std::time::{Duration, Instant};
use uuid::Uuid;

pub fn fuzz_rpc_replay_clock(jump: u16, elapsed: u8) {
    let mut cache = RpcNonceCache::default();
    let start = Instant::now();
    let baseline = 1_750_000_000;
    let peak = baseline + i64::from(jump);
    let corrected = baseline + i64::from(elapsed);
    let later = start + Duration::from_secs(u64::from(elapsed));
    let request = |id, wall_time, now| RpcNonceRecord {
        nonce: Uuid::from_u128(id),
        compatibility_nonce: Some(Uuid::from_u128(id + 1)),
        signed_at: wall_time,
        wall_time,
        now,
        capacity: 4096,
        memory_budget_bytes: None,
        peer: None,
        metric_scope: RpcReplayCacheMetricScope {
            operation: INTERNODE_OPERATION_GRPC_READ_ALL,
            backend: INTERNODE_TRANSPORT_BACKEND_GRPC,
            rpc_path: "/node_service.NodeService/ReadAll",
        },
    };

    // Reserve one input class for a dense, disjoint timestamp window.
    if jump == u16::MAX {
        cache.check_and_record(request(1, baseline, start)).0.expect("baseline");
        for offset in 0..=600_u16 {
            let mut record = request(10 + 2 * u128::from(offset), peak, start);
            record.signed_at = peak - 300 + i64::from(offset);
            cache.check_and_record(record).0.expect("retained future pair");
        }
        for tick in 0..=601_u16 {
            let wall = corrected + i64::from(tick);
            let now = later + Duration::from_secs(u64::from(tick));
            cache
                .check_and_record(request(2000 + 2 * u128::from(tick), wall, now))
                .0
                .expect("corrected window");
        }
        return;
    }

    let before = request(1, baseline, start);
    let during = request(3, peak, start);
    let after = request(5, corrected, later);
    for record in [before, during, after] {
        assert!(cache.check_and_record(record).0.is_ok(), "fresh RPC at {}", record.wall_time);
    }

    // All three identities remain within the signature window at their respective wall times.
    // Revisit the peak to ensure the correction did not silently discard that bucket either.
    for (record, wall_time) in [(before, corrected), (after, corrected), (during, peak + i64::from(elapsed))] {
        for nonce in [Some(record.nonce), record.compatibility_nonce].into_iter().flatten() {
            let replay = RpcNonceRecord {
                wall_time,
                now: later,
                nonce,
                compatibility_nonce: None,
                ..record
            };
            assert!(matches!(cache.check_and_record(replay).0, Err(error) if error.to_string() == "RPC request replay detected"));
        }
    }
}
