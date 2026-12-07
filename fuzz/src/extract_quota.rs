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

//! Fuzz target for bucket quota wire decoding and archive-extract quota boundary invariants.

use arbitrary::{Arbitrary, Unstructured};
use rustfs_ecstore::api::bucket as ecstore_bucket;
use rustfs_utils::path::{normalize_extract_entry_key, validate_extract_relative_path};

#[derive(Debug, Arbitrary)]
struct ExtractQuotaFuzzInput {
    quota_limit: Option<u64>,
    current_usage: u64,
    member_size: u64,
    cumulative_size: u64,
    sharded: bool,
    is_dir: bool,
    path: String,
    prefix: Option<String>,
    wire_json: Vec<u8>,
}

/// Exercises untrusted `BucketQuota` wire decoding, round-trip preservation,
/// quota admission monotonicity for extracted archive members, and path
/// containment invariants.
pub fn fuzz_extract_quota(data: &[u8]) {
    // 1. Raw wire JSON decoding must never panic and valid configs must round-trip.
    if let Ok(decoded) = ecstore_bucket::quota::BucketQuota::unmarshal(data) {
        if let Ok(encoded) = decoded.marshal_msg() {
            let reparsed = ecstore_bucket::quota::BucketQuota::unmarshal(&encoded).expect("marshaled BucketQuota must unmarshal");
            assert_eq!(reparsed.quota, decoded.quota);
            assert_eq!(reparsed.reservation_protocol, decoded.reservation_protocol);
            assert_eq!(reparsed.uses_durable_reservations(), decoded.uses_durable_reservations());
        }
    }

    let mut u = Unstructured::new(data);
    let Ok(input) = ExtractQuotaFuzzInput::arbitrary(&mut u) else {
        return;
    };

    if let Ok(decoded) = ecstore_bucket::quota::BucketQuota::unmarshal(&input.wire_json) {
        let _ = decoded.check_operation_allowed(input.current_usage, input.member_size);
        let _ = decoded.get_remaining_quota(input.current_usage);
    }

    // 2. Construct valid V1/V2 durable quota and verify single-member > limit is never allowed.
    let quota = match (input.quota_limit, input.sharded) {
        (Some(limit), true) => ecstore_bucket::quota::BucketQuota::new_sharded(limit),
        (limit, false) => ecstore_bucket::quota::BucketQuota::new(limit),
        (None, true) => ecstore_bucket::quota::BucketQuota::new(None),
    };
    if let Some(limit) = quota.get_quota_limit() {
        if input.member_size > limit {
            assert!(
                !quota.check_operation_allowed(0, input.member_size),
                "single member ({}) exceeding quota limit ({limit}) must never be allowed",
                input.member_size
            );
            assert!(
                !quota.check_operation_allowed(input.current_usage, input.member_size),
                "single member ({}) exceeding quota limit ({limit}) must never be allowed at usage {}",
                input.member_size,
                input.current_usage
            );
        }
        // Saturating addition must never wrap around and allow an overflowing cumulative write.
        if input.current_usage.checked_add(input.cumulative_size).is_none() && input.cumulative_size > 0 && limit < u64::MAX {
            assert!(
                !quota.check_operation_allowed(input.current_usage, input.cumulative_size),
                "overflowing cumulative growth must never be allowed below u64::MAX"
            );
        }
    }

    // 3. Path containment remains invariant alongside quota checks.
    let _ = validate_extract_relative_path(&input.path);
    if let Ok(key) = normalize_extract_entry_key(&input.path, input.prefix.as_deref(), input.is_dir) {
        assert!(!key.starts_with('/'));
        assert!(!key.split(['/', '\\']).any(|segment| segment == ".."));
    }
}
