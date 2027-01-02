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

//! Mimalloc allocation aggregates for the bounded profile contract.
//!
//! Only cumulative allocated octets and allocation counts are sampled. Heap
//! bytes, addresses, stack traces, paths, symbols, and allocator debug text are
//! excluded from the result.

use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::DeviceIdentity;

use super::capture::{check_cancel, unix_now};
use super::profile_cpu::{
    CollectorLease, MemoryProfileData, ProfileCaptureRequest, ProfileData, ProfileError, ProfileResult, ProfileTool,
    SignedProfileExport, encode_signed_profile_export,
};

const MAX_ALLOCATOR_STATS_BYTES: usize = 262_144;

/// Service-job negotiation is separate from the unchanged memory result schema.
pub const MEMORY_PROFILE_SERVICE_CAPABILITY: &str = "profile.memory.service@1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AllocationSnapshot {
    total_allocated_bytes: u64,
    allocation_count: u64,
}

pub trait AllocationProfileSource: Send + Sync {
    fn snapshot(&self) -> Result<AllocationSnapshot, ProfileError>;
}

struct MimallocProfileSource;

impl AllocationProfileSource for MimallocProfileSource {
    fn snapshot(&self) -> Result<AllocationSnapshot, ProfileError> {
        #[cfg(target_os = "windows")]
        {
            Err(ProfileError::SourceUnavailable)
        }
        #[cfg(not(target_os = "windows"))]
        {
            let stats = rustfs_mimalloc::MiMalloc::stats_json_owned().ok_or(ProfileError::SourceUnavailable)?;
            parse_allocator_stats(stats.as_str())
        }
    }
}

pub fn export_memory_profile<'a>(
    request: &'a ProfileCaptureRequest,
    key: &'a DeviceIdentity,
    cancel: &'a CancellationToken,
) -> futures::future::BoxFuture<'a, Result<SignedProfileExport, ProfileError>> {
    export_memory_profile_from(request, key, cancel, &MimallocProfileSource)
}

pub fn export_memory_profile_from<'a>(
    request: &'a ProfileCaptureRequest,
    key: &'a DeviceIdentity,
    cancel: &'a CancellationToken,
    source: &'a dyn AllocationProfileSource,
) -> futures::future::BoxFuture<'a, Result<SignedProfileExport, ProfileError>> {
    Box::pin(async move {
        request.validate(ProfileTool::Memory, unix_now()?)?;
        check_cancel(cancel)?;
        let _lease = CollectorLease::acquire()?;
        let started = Instant::now();
        let result = collect_window(request.sample_period, cancel, source);
        let (before, after) = tokio::time::timeout(request.duration, result)
            .await
            .map_err(|_| ProfileError::TimedOut)??;
        check_cancel(cancel)?;

        let allocated_bytes = after
            .total_allocated_bytes
            .checked_sub(before.total_allocated_bytes)
            .ok_or(ProfileError::CounterReset)?;
        let allocation_count = after
            .allocation_count
            .checked_sub(before.allocation_count)
            .ok_or(ProfileError::CounterReset)?;
        let elapsed = started.elapsed();
        let sample_period_micros = u64::try_from(elapsed.as_micros()).map_err(|_| ProfileError::LimitExceeded)?;
        let data = MemoryProfileData::allocation_aggregates(allocated_bytes, allocation_count, sample_period_micros.max(1));
        let result = ProfileResult::succeeded(request, ProfileTool::Memory, elapsed, ProfileData::Memory(data));

        encode_signed_profile_export(request, &result, key, cancel)
    })
}

fn collect_window<'a>(
    sample_period: Duration,
    cancel: &'a CancellationToken,
    source: &'a dyn AllocationProfileSource,
) -> AllocationWindowFuture<'a> {
    Box::pin(async move {
        let before = source.snapshot()?;
        tokio::select! {
            () = cancel.cancelled() => return Err(ProfileError::Cancelled),
            () = tokio::time::sleep(sample_period) => {}
        }
        let after = source.snapshot()?;
        Ok((before, after))
    })
}

type AllocationWindowFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(AllocationSnapshot, AllocationSnapshot), ProfileError>> + Send + 'a>>;

pub fn parse_allocator_stats(stats: &str) -> Result<AllocationSnapshot, ProfileError> {
    if stats.is_empty() || stats.len() > MAX_ALLOCATOR_STATS_BYTES {
        return Err(ProfileError::SourceUnavailable);
    }

    if let Some(snapshot) = native_allocation_totals(stats) {
        return Ok(snapshot);
    }
    let value = serde_json::from_str::<Value>(stats).map_err(|_| ProfileError::SourceUnavailable)?;
    let total_allocated_bytes = sum_metrics(&value, &["malloc_normal", "malloc_huge"], "total")?;
    let allocation_count = sum_metrics(&value, &["malloc_normal_count", "malloc_huge_count"], "total")?;
    Ok(AllocationSnapshot {
        total_allocated_bytes,
        allocation_count,
    })
}

// Avoid counting a tree of per-bin JSON allocations in the capture itself.
// Leave partial reports and overflow errors to the compatibility path.
fn native_allocation_totals(stats: &str) -> Option<AllocationSnapshot> {
    use serde_json::value::RawValue;

    #[derive(serde::Deserialize)]
    struct Count {
        total: u64,
    }

    #[derive(serde::Deserialize)]
    struct NativeStats<'a> {
        #[serde(borrow)]
        malloc_normal: &'a RawValue,
        #[serde(borrow)]
        malloc_huge: &'a RawValue,
        malloc_normal_count: u64,
        malloc_huge_count: u64,
    }

    // Struct deserialization alone would accept positional arrays too.
    if !stats.trim_start().starts_with('{') {
        return None;
    }
    let report = serde_json::from_str::<NativeStats>(stats).ok()?;
    if !report.malloc_normal.get().starts_with('{') || !report.malloc_huge.get().starts_with('{') {
        return None;
    }
    let normal = serde_json::from_str::<Count>(report.malloc_normal.get()).ok()?.total;
    let huge = serde_json::from_str::<Count>(report.malloc_huge.get()).ok()?.total;
    Some(AllocationSnapshot {
        total_allocated_bytes: normal.checked_add(huge)?,
        allocation_count: report.malloc_normal_count.checked_add(report.malloc_huge_count)?,
    })
}

fn sum_metrics(value: &Value, metrics: &[&str], field: &str) -> Result<u64, ProfileError> {
    metrics.iter().try_fold(0_u64, |sum, metric| {
        let value = metric_field(value, metric, field).ok_or(ProfileError::SourceUnavailable)?;
        sum.checked_add(value).ok_or(ProfileError::LimitExceeded)
    })
}

fn metric_field(value: &Value, metric: &str, field: &str) -> Option<u64> {
    match value {
        Value::Object(fields) => {
            if let Some(metric_value) = fields.get(metric)
                && let Some(value) = numeric_field(metric_value, field)
            {
                return Some(value);
            }
            fields.values().find_map(|value| metric_field(value, metric, field))
        }
        Value::Array(values) => values.iter().find_map(|value| metric_field(value, metric, field)),
        _ => None,
    }
}

fn numeric_field(value: &Value, field: &str) -> Option<u64> {
    match value {
        Value::Number(number) => number.as_u64(),
        Value::String(value) => value.parse().ok(),
        Value::Object(fields) => fields.get(field).and_then(|value| numeric_field(value, field)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{AllocationSnapshot, ProfileError, parse_allocator_stats};

    #[test]
    fn allocator_capture_matches_legacy_totals_and_checks_both_sums() {
        let mut stats = serde_json::json!({
            "malloc_normal": {"current": 9, "total": 23},
            "malloc_huge": {"current": 4, "total": 31},
            "malloc_normal_count": 3,
            "malloc_huge_count": 1,
            "malloc_bins": [{"total": 1000}],
        });
        let flat = parse_allocator_stats(&stats.to_string()).expect("native totals");
        assert_eq!(super::native_allocation_totals(&stats.to_string()), Some(flat));
        let wrapped = parse_allocator_stats(&format!(r#"{{"process":{stats}}}"#)).expect("legacy totals");
        assert_eq!(flat, wrapped);
        assert_eq!(
            flat,
            AllocationSnapshot {
                total_allocated_bytes: 54,
                allocation_count: 4
            }
        );

        stats["malloc_normal"] = serde_json::json!([23]);
        assert!(matches!(parse_allocator_stats(&stats.to_string()), Err(ProfileError::SourceUnavailable)));
        assert!(matches!(parse_allocator_stats("[[23],[31],3,1]"), Err(ProfileError::SourceUnavailable)));
        stats["malloc_normal"] = serde_json::json!({"total": u64::MAX});
        assert!(matches!(parse_allocator_stats(&stats.to_string()), Err(ProfileError::LimitExceeded)));
        stats["malloc_normal"]["total"] = 0.into();
        stats["malloc_huge_count"] = u64::MAX.into();
        assert!(matches!(parse_allocator_stats(&stats.to_string()), Err(ProfileError::LimitExceeded)));
        stats["malloc_huge_count"] = (-1).into();
        assert!(matches!(parse_allocator_stats(&stats.to_string()), Err(ProfileError::SourceUnavailable)));
    }
}
