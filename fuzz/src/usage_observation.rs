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

//! Paired controls for a pending first measurement (#10810). Exercise the
//! persisted data types directly, including a read after an epoch fence.

use rustfs_data_usage::{
    BucketUsageCertification, BucketUsageInfo, BucketUsageValueState, DATA_USAGE_BUCKET_OBSERVATION_VERSION,
    DataUsageBucketObservation, DataUsageBucketObservationSource, DataUsageInfo, DataUsageSnapshotSetState,
};
use std::collections::HashMap;
use std::time::{Duration, SystemTime};

const ID: &str = "11111111-1111-4111-8111-111111111111";
const HOT: &str = "hot";

fn reload(snapshot: &DataUsageInfo) -> DataUsageInfo {
    let bytes = serde_json::to_vec(snapshot).expect("serialize usage snapshot");
    serde_json::from_slice(&bytes).expect("restore usage snapshot")
}

fn pending(pools: u64, cycle: u64, objects: u64, size: u64) -> DataUsageInfo {
    let completed = SystemTime::UNIX_EPOCH + Duration::from_secs(cycle);
    let plan = [pools as u8; 32];
    let mut cold = BucketUsageInfo {
        objects_count: 1,
        size: 7,
        ..Default::default()
    };
    cold.certify(BucketUsageCertification {
        epoch: 1,
        cycle,
        certified_at: completed,
    });
    let mut root = DataUsageInfo {
        last_update: Some(completed),
        scanner_epoch: Some(1),
        scanner_cycle: Some(cycle),
        usage_snapshot_complete: true,
        usage_snapshot_converged: Some(false),
        usage_snapshot_pending_buckets: vec![HOT.into()],
        usage_snapshot_pending_bucket_count: 1,
        buckets_count: 1,
        buckets_usage: HashMap::from([("cold".into(), cold)]),
        bucket_sizes: HashMap::from([("cold".into(), 7)]),
        usage_snapshot_set_states: (0..pools)
            .map(|pool_index| DataUsageSnapshotSetState {
                pool_index,
                scanner_epoch: Some(1),
                scanner_cycle: Some(cycle),
                scan_plan_digest: Some(plan),
                complete: true,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let mut usage = BucketUsageInfo {
        bucket_incarnation: Some(ID.into()),
        objects_count: objects,
        size,
        ..Default::default()
    };
    usage.mark_observed();
    let observation = DataUsageBucketObservation {
        version: DATA_USAGE_BUCKET_OBSERVATION_VERSION,
        usage,
        snapshot_identity: root.snapshot_identity(),
        completed_at: completed,
        local_walk_started_at: None,
        sources: (0..pools)
            .map(|pool_index| DataUsageBucketObservationSource {
                pool_index,
                set_index: 0,
                scanner_epoch: 1,
                scanner_cycle: cycle,
                scan_plan_digest: plan,
                started_plan: [0; 32],
                requested_plan: plan,
                bucket_incarnation: ID.into(),
                completed_at: completed,
            })
            .collect(),
    };
    root.usage_snapshot_bucket_observations.insert(HOT.into(), observation);
    root.calculate_totals();
    root
}

fn check(root: &DataUsageInfo, expected: Option<(u64, u64)>) {
    let ids = HashMap::from([(HOT.into(), ID.into())]);
    let mut snapshot = reload(root);
    assert!(snapshot.is_completed_usage_baseline());
    assert_eq!((snapshot.objects_total_count, snapshot.objects_total_size), (1, 7));
    assert!(!snapshot.buckets_usage.contains_key(HOT));
    let mut rows = snapshot.verified_bucket_observations(&ids, None);
    let actual = rows.next().map(|(bucket, observation)| {
        assert_eq!(bucket, HOT);
        assert_eq!(observation.usage.usage_value_state, Some(BucketUsageValueState::Observed));
        assert_eq!(observation.usage.usage_certification, None);
        (observation.usage.objects_count, observation.usage.size)
    });
    assert_eq!(actual, expected);
    assert!(rows.next().is_none());
    drop(rows);

    // Only the response copy can overlay the estimate. Overflow must reject
    // the entire projection, even when just one of the counters overflows.
    let totals = expected.and_then(|(n, bytes)| Some((n.checked_add(1)?, bytes.checked_add(7)?)));
    let before = snapshot.clone();
    let projected = snapshot.project_bucket_observations_for_admin(&ids);
    if let Some(totals) = totals {
        assert_eq!(projected, 1);
        let response = reload(&snapshot);
        assert_eq!((response.objects_total_count, response.objects_total_size), totals);
        assert!(response.usage_snapshot_admin_projection);
        assert!(!response.is_completed_usage_baseline());
        assert!(!response.is_certified_buckets_snapshot());
        assert_eq!(response.buckets_usage[HOT].usage_certification, None);
    } else {
        assert_eq!(projected, 0);
        assert_eq!(snapshot, before);
    }
}

pub fn fuzz_usage_observation(data: &[u8]) {
    let mut input = [0; 20];
    let len = data.len().min(input.len());
    input[..len].copy_from_slice(&data[..len]);
    let pools = 1 + u64::from(input[1] % 4);
    let cycle = 1 + u64::from(input[2]);
    let mut objects = u64::from_le_bytes(input[4..12].try_into().unwrap());
    let mut size = u64::from_le_bytes(input[12..20].try_into().unwrap());
    match input[3] % 4 {
        1 => objects = u64::MAX,
        2 => size = u64::MAX,
        3 => size = u64::MAX - 7,
        _ => {}
    }
    let mut root = pending(pools, cycle, objects, size);
    check(&root, Some((objects, size)));

    // Partial observation-only companion snapshots keep full-source bucket
    // observations verifiable while never qualifying as a completed baseline.
    let mut obs_only = root.clone();
    obs_only.usage_snapshot_complete = false;
    obs_only.usage_snapshot_partial = true;
    obs_only.usage_snapshot_observational = true;
    obs_only.buckets_usage.clear();
    obs_only.bucket_sizes.clear();
    obs_only.buckets_count = 0;
    obs_only.calculate_totals();
    for state in &mut obs_only.usage_snapshot_set_states {
        state.complete = false;
        state.observation_only = true;
    }
    assert!(!obs_only.is_completed_usage_baseline());
    assert!(obs_only.is_valid_partial_snapshot());
    let ids = HashMap::from([(HOT.into(), ID.into())]);
    assert_eq!(obs_only.verified_bucket_observations(&ids, None).count(), 1);
    let mut broken_obs = obs_only.clone();
    broken_obs.usage_snapshot_bucket_observations.get_mut(HOT).unwrap().sources.pop();
    assert_eq!(broken_obs.verified_bucket_observations(&ids, None).count(), 0);

    // A new leader can rebind a complete observation to the fenced root.
    // Old source timestamps remain valid, but stale root identity does not.
    root.scanner_epoch = Some(2);
    check(&root, None);
    let fenced = root.snapshot_identity();
    let hot = root.usage_snapshot_bucket_observations.get_mut(HOT).unwrap();
    hot.snapshot_identity = fenced;
    check(&root, Some((objects, size)));

    let hot = root.usage_snapshot_bucket_observations.get_mut(HOT).unwrap();
    match input[0] % 8 {
        0 => hot.sources.clear(),
        1 => hot.sources[0].bucket_incarnation = "22222222-2222-4222-8222-222222222222".into(),
        2 => hot.sources[0].scan_plan_digest[0] ^= 1,
        3 => {
            let mut added = root.usage_snapshot_set_states[0].clone();
            added.pool_index = pools;
            root.usage_snapshot_set_states.push(added);
        }
        4 => hot.sources[0].scanner_cycle += 1,
        5 => hot.usage.certify(BucketUsageCertification {
            epoch: 1,
            cycle,
            certified_at: hot.completed_at,
        }),
        6 => root.usage_snapshot_pending_bucket_count = 0,
        _ => hot.version = DATA_USAGE_BUCKET_OBSERVATION_VERSION + 1,
    }
    check(&root, None);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_all_evidence_mutations_and_overflow_boundaries() {
        for mutation in 0..8 {
            for pools in 0..4 {
                for boundary in 0..4 {
                    fuzz_usage_observation(&[mutation, pools, 9, boundary, 7]);
                }
            }
        }
    }
}
