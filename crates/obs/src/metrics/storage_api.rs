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

use std::collections::HashMap;
use std::time::Duration;

pub(crate) use rustfs_ecstore::api::bucket::bandwidth::monitor::Monitor as ObsBucketBandwidthMonitor;
use rustfs_ecstore::api::bucket::lifecycle::tier_last_day_stats::LastDayTierStats as ObsLastDayTierStats;
use rustfs_ecstore::api::bucket::metadata_sys::get_global_bucket_metadata_sys;
use rustfs_ecstore::api::bucket::replication::{
    BucketReplicationStats as SourceBucketReplicationStats, DurableMrfBucketBacklog, DurableMrfTargetBacklog,
    MrfBucketBacklogObservability, RuntimeReplicationTargetBacklog, durable_mrf_backlog_summary_snapshot,
    durable_mrf_target_backlog_snapshot, get_global_replication_stats, mrf_backlog_observability_snapshot,
};
pub(crate) use rustfs_ecstore::api::capacity::{
    get_total_usable_capacity as obs_get_total_usable_capacity,
    get_total_usable_capacity_free as obs_get_total_usable_capacity_free,
};
pub(crate) use rustfs_ecstore::api::compression::is_disk_compression_enabled as obs_is_disk_compression_enabled;
pub(crate) use rustfs_ecstore::api::data_usage::load_admin_data_usage_from_backend_cached as obs_load_data_usage_from_backend;
pub(crate) use rustfs_ecstore::api::data_usage::load_compression_total_from_memory as obs_load_compression_total_from_memory;
pub(crate) use rustfs_ecstore::api::runtime::{
    bucket_monitor as obs_get_global_bucket_monitor, expiry_state_handle as obs_expiry_state_handle,
    global_tier_config_mgr as obs_global_tier_config_mgr, object_store_handle as obs_resolve_object_store_handle,
    transition_state_handle as obs_transition_state_handle,
};
pub(crate) use rustfs_ecstore::api::storage::ECStore as ObsStore;
use rustfs_storage_api as storage_contracts;

use crate::metrics::collectors::{OdmBackfillBucketStats, OdmBackfillRuntimeStats, OnDemandMigrationBucketStats};

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ObsBucketReplicationTargetStatsSnapshot {
    pub(crate) target_arn: String,
    pub(crate) bandwidth_limit_bytes_per_sec: u64,
    pub(crate) current_bandwidth_bytes_per_sec: f64,
    pub(crate) latency_ms: f64,
    pub(crate) sent_bytes: u64,
    pub(crate) sent_count: u64,
    pub(crate) total_failed_bytes: u64,
    pub(crate) total_failed_count: u64,
    pub(crate) last_min_failed_bytes: u64,
    pub(crate) last_min_failed_count: u64,
    pub(crate) last_hour_failed_bytes: u64,
    pub(crate) last_hour_failed_count: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ObsBucketReplicationTargetBacklogSnapshot {
    pub(crate) target_arn: String,
    pub(crate) current_backlog_count: u64,
    pub(crate) current_backlog_bytes: u64,
    pub(crate) durable_mrf_backlog_count: u64,
    pub(crate) durable_mrf_backlog_bytes: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ObsBucketReplicationStatsSnapshot {
    pub(crate) bucket: String,
    pub(crate) total_failed_bytes: u64,
    pub(crate) total_failed_count: u64,
    pub(crate) last_min_failed_bytes: u64,
    pub(crate) last_min_failed_count: u64,
    pub(crate) last_hour_failed_bytes: u64,
    pub(crate) last_hour_failed_count: u64,
    pub(crate) sent_bytes: u64,
    pub(crate) sent_count: u64,
    pub(crate) proxied_get_requests_total: u64,
    pub(crate) proxied_get_requests_failures: u64,
    pub(crate) proxied_head_requests_total: u64,
    pub(crate) proxied_head_requests_failures: u64,
    pub(crate) proxied_put_requests_total: u64,
    pub(crate) proxied_put_requests_failures: u64,
    pub(crate) proxied_put_tagging_requests_total: u64,
    pub(crate) proxied_put_tagging_requests_failures: u64,
    pub(crate) proxied_get_tagging_requests_total: u64,
    pub(crate) proxied_get_tagging_requests_failures: u64,
    pub(crate) proxied_delete_tagging_requests_total: u64,
    pub(crate) proxied_delete_tagging_requests_failures: u64,
    pub(crate) resync_started_count: u64,
    pub(crate) resync_completed_count: u64,
    pub(crate) resync_failed_count: u64,
    pub(crate) resync_canceled_count: u64,
    pub(crate) resync_duration_ms: u64,
    pub(crate) current_backlog_count: u64,
    pub(crate) current_backlog_bytes: u64,
    pub(crate) durable_mrf_available: bool,
    pub(crate) durable_mrf_backlog_count: u64,
    pub(crate) durable_mrf_backlog_bytes: u64,
    pub(crate) mrf_pending_count: u64,
    pub(crate) mrf_pending_bytes: u64,
    pub(crate) mrf_dropped_count: u64,
    pub(crate) mrf_missed_count: u64,
    pub(crate) mrf_flush_failures: u64,
    pub(crate) mrf_last_flush_duration_millis: u64,
    pub(crate) targets: Vec<ObsBucketReplicationTargetStatsSnapshot>,
    pub(crate) target_backlogs: Vec<ObsBucketReplicationTargetBacklogSnapshot>,
}

#[derive(Debug, Clone, Default, PartialEq)]
struct ObsBucketReplicationRuntimeSnapshot {
    total_failed_bytes: u64,
    total_failed_count: u64,
    last_min_failed_bytes: u64,
    last_min_failed_count: u64,
    last_hour_failed_bytes: u64,
    last_hour_failed_count: u64,
    sent_bytes: u64,
    sent_count: u64,
    resync_started_count: u64,
    resync_completed_count: u64,
    resync_failed_count: u64,
    resync_canceled_count: u64,
    resync_duration_ms: u64,
    current_backlog_count: u64,
    current_backlog_bytes: u64,
    targets: Vec<ObsBucketReplicationTargetStatsSnapshot>,
}

#[derive(Debug, Clone, Default, PartialEq)]
struct ObsBucketReplicationProxySnapshot {
    proxied_get_requests_total: u64,
    proxied_get_requests_failures: u64,
    proxied_head_requests_total: u64,
    proxied_head_requests_failures: u64,
    proxied_put_requests_total: u64,
    proxied_put_requests_failures: u64,
    proxied_put_tagging_requests_total: u64,
    proxied_put_tagging_requests_failures: u64,
    proxied_get_tagging_requests_total: u64,
    proxied_get_tagging_requests_failures: u64,
    proxied_delete_tagging_requests_total: u64,
    proxied_delete_tagging_requests_failures: u64,
}

#[derive(Debug, Clone, Default, PartialEq)]
struct ObsBucketReplicationBacklogSnapshot {
    durable_mrf_available: bool,
    durable_bucket: DurableMrfBucketBacklog,
    runtime_targets: Vec<RuntimeReplicationTargetBacklog>,
    durable_targets: Vec<DurableMrfTargetBacklog>,
    mrf_observability: MrfBucketBacklogObservability,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct ObsReplicationSiteStatsSnapshot {
    pub(crate) average_active_workers: f64,
    pub(crate) average_queued_bytes: i64,
    pub(crate) average_queued_count: i64,
    pub(crate) average_data_transfer_rate: f64,
    pub(crate) active_workers: u64,
    pub(crate) current_data_transfer_rate: f64,
    pub(crate) last_minute_queued_bytes: u64,
    pub(crate) last_minute_queued_count: u64,
    pub(crate) max_active_workers: u64,
    pub(crate) max_queued_bytes: u64,
    pub(crate) max_queued_count: u64,
    pub(crate) max_data_transfer_rate: f64,
    pub(crate) recent_backlog_count: u64,
}

fn i64_to_u64_floor_zero(value: i64) -> u64 {
    u64::try_from(value.max(0)).unwrap_or(0)
}

fn i32_to_u64_floor_zero(value: i32) -> u64 {
    u64::try_from(value.max(0)).unwrap_or(0)
}

fn replication_backlog_count(failed_counts: impl Iterator<Item = i64>, queued_count: i64) -> u64 {
    let failed_backlog = failed_counts.map(i64_to_u64_floor_zero).sum::<u64>();

    failed_backlog.saturating_add(i64_to_u64_floor_zero(queued_count))
}

fn bucket_replication_runtime_snapshot_from_source(
    bucket_stats: Option<&SourceBucketReplicationStats>,
) -> ObsBucketReplicationRuntimeSnapshot {
    let mut runtime = ObsBucketReplicationRuntimeSnapshot {
        targets: Vec::with_capacity(bucket_stats.map(|stats| stats.stats.len()).unwrap_or(0)),
        ..Default::default()
    };

    if let Some(bucket_stats) = bucket_stats {
        for (target_arn, target_stats) in &bucket_stats.stats {
            runtime.total_failed_bytes = runtime
                .total_failed_bytes
                .saturating_add(i64_to_u64_floor_zero(target_stats.fail_stats.size));
            runtime.total_failed_count = runtime
                .total_failed_count
                .saturating_add(i64_to_u64_floor_zero(target_stats.fail_stats.count));

            let last_min = target_stats.fail_stats.recent_since(Duration::from_secs(60));
            runtime.last_min_failed_bytes = runtime
                .last_min_failed_bytes
                .saturating_add(i64_to_u64_floor_zero(last_min.size));
            runtime.last_min_failed_count = runtime
                .last_min_failed_count
                .saturating_add(i64_to_u64_floor_zero(last_min.count));

            let last_hour = target_stats.fail_stats.recent_since(Duration::from_secs(60 * 60));
            runtime.last_hour_failed_bytes = runtime
                .last_hour_failed_bytes
                .saturating_add(i64_to_u64_floor_zero(last_hour.size));
            runtime.last_hour_failed_count = runtime
                .last_hour_failed_count
                .saturating_add(i64_to_u64_floor_zero(last_hour.count));

            runtime.sent_bytes = runtime
                .sent_bytes
                .saturating_add(i64_to_u64_floor_zero(target_stats.replicated_size));
            runtime.sent_count = runtime
                .sent_count
                .saturating_add(i64_to_u64_floor_zero(target_stats.replicated_count));

            runtime.targets.push(ObsBucketReplicationTargetStatsSnapshot {
                target_arn: target_arn.clone(),
                bandwidth_limit_bytes_per_sec: i64_to_u64_floor_zero(target_stats.bandwidth_limit_bytes_per_sec),
                current_bandwidth_bytes_per_sec: target_stats.current_bandwidth_bytes_per_sec,
                latency_ms: target_stats.latency.curr,
                sent_bytes: i64_to_u64_floor_zero(target_stats.replicated_size),
                sent_count: i64_to_u64_floor_zero(target_stats.replicated_count),
                total_failed_bytes: i64_to_u64_floor_zero(target_stats.fail_stats.size),
                total_failed_count: i64_to_u64_floor_zero(target_stats.fail_stats.count),
                last_min_failed_bytes: i64_to_u64_floor_zero(last_min.size),
                last_min_failed_count: i64_to_u64_floor_zero(last_min.count),
                last_hour_failed_bytes: i64_to_u64_floor_zero(last_hour.size),
                last_hour_failed_count: i64_to_u64_floor_zero(last_hour.count),
            });
        }
        runtime.resync_started_count = i64_to_u64_floor_zero(bucket_stats.resync_started_count);
        runtime.resync_completed_count = i64_to_u64_floor_zero(bucket_stats.resync_completed_count);
        runtime.resync_failed_count = i64_to_u64_floor_zero(bucket_stats.resync_failed_count);
        runtime.resync_canceled_count = i64_to_u64_floor_zero(bucket_stats.resync_canceled_count);
        runtime.resync_duration_ms = i64_to_u64_floor_zero(bucket_stats.resync_duration_ms);
        runtime.current_backlog_count = i64_to_u64_floor_zero(bucket_stats.q_stat.curr.count);
        runtime.current_backlog_bytes = i64_to_u64_floor_zero(bucket_stats.q_stat.curr.bytes);
    }

    runtime
}

fn bucket_replication_stats_snapshot_from_parts(
    bucket: String,
    runtime: ObsBucketReplicationRuntimeSnapshot,
    proxy: ObsBucketReplicationProxySnapshot,
    backlog: ObsBucketReplicationBacklogSnapshot,
) -> ObsBucketReplicationStatsSnapshot {
    let mut target_backlogs = HashMap::with_capacity(backlog.runtime_targets.len().saturating_add(backlog.durable_targets.len()));
    for target in backlog.runtime_targets {
        let entry =
            target_backlogs
                .entry(target.target_arn.clone())
                .or_insert_with(|| ObsBucketReplicationTargetBacklogSnapshot {
                    target_arn: target.target_arn,
                    current_backlog_count: 0,
                    current_backlog_bytes: 0,
                    durable_mrf_backlog_count: 0,
                    durable_mrf_backlog_bytes: 0,
                });
        entry.current_backlog_count = target.count;
        entry.current_backlog_bytes = target.bytes;
    }
    for target in backlog.durable_targets {
        let entry =
            target_backlogs
                .entry(target.target_arn.clone())
                .or_insert_with(|| ObsBucketReplicationTargetBacklogSnapshot {
                    target_arn: target.target_arn,
                    current_backlog_count: 0,
                    current_backlog_bytes: 0,
                    durable_mrf_backlog_count: 0,
                    durable_mrf_backlog_bytes: 0,
                });
        entry.durable_mrf_backlog_count = target.count;
        entry.durable_mrf_backlog_bytes = target.bytes;
    }
    let mut target_backlogs = target_backlogs.into_values().collect::<Vec<_>>();
    target_backlogs.sort_by(|left, right| left.target_arn.cmp(&right.target_arn));

    ObsBucketReplicationStatsSnapshot {
        bucket,
        total_failed_bytes: runtime.total_failed_bytes,
        total_failed_count: runtime.total_failed_count,
        last_min_failed_bytes: runtime.last_min_failed_bytes,
        last_min_failed_count: runtime.last_min_failed_count,
        last_hour_failed_bytes: runtime.last_hour_failed_bytes,
        last_hour_failed_count: runtime.last_hour_failed_count,
        sent_bytes: runtime.sent_bytes,
        sent_count: runtime.sent_count,
        proxied_get_requests_total: proxy.proxied_get_requests_total,
        proxied_get_requests_failures: proxy.proxied_get_requests_failures,
        proxied_head_requests_total: proxy.proxied_head_requests_total,
        proxied_head_requests_failures: proxy.proxied_head_requests_failures,
        proxied_put_requests_total: proxy.proxied_put_requests_total,
        proxied_put_requests_failures: proxy.proxied_put_requests_failures,
        proxied_put_tagging_requests_total: proxy.proxied_put_tagging_requests_total,
        proxied_put_tagging_requests_failures: proxy.proxied_put_tagging_requests_failures,
        proxied_get_tagging_requests_total: proxy.proxied_get_tagging_requests_total,
        proxied_get_tagging_requests_failures: proxy.proxied_get_tagging_requests_failures,
        proxied_delete_tagging_requests_total: proxy.proxied_delete_tagging_requests_total,
        proxied_delete_tagging_requests_failures: proxy.proxied_delete_tagging_requests_failures,
        resync_started_count: runtime.resync_started_count,
        resync_completed_count: runtime.resync_completed_count,
        resync_failed_count: runtime.resync_failed_count,
        resync_canceled_count: runtime.resync_canceled_count,
        resync_duration_ms: runtime.resync_duration_ms,
        current_backlog_count: runtime.current_backlog_count,
        current_backlog_bytes: runtime.current_backlog_bytes,
        durable_mrf_available: backlog.durable_mrf_available,
        durable_mrf_backlog_count: backlog.durable_bucket.count,
        durable_mrf_backlog_bytes: backlog.durable_bucket.bytes,
        mrf_pending_count: backlog.mrf_observability.pending_count,
        mrf_pending_bytes: backlog.mrf_observability.pending_bytes,
        mrf_dropped_count: backlog.mrf_observability.dropped_count,
        mrf_missed_count: backlog.mrf_observability.missed_count,
        mrf_flush_failures: backlog.mrf_observability.flush_failure_count,
        mrf_last_flush_duration_millis: backlog.mrf_observability.last_flush_duration_millis,
        targets: runtime.targets,
        target_backlogs,
    }
}

pub(crate) async fn obs_bucket_replication_stats_snapshot() -> Vec<ObsBucketReplicationStatsSnapshot> {
    let stats = get_global_replication_stats();
    let all_bucket_stats = if let Some(stats) = &stats {
        stats.get_all().await
    } else {
        HashMap::new()
    };
    let replication_storage_available = obs_resolve_object_store_handle().is_some();
    let durable_mrf_summary = if replication_storage_available {
        durable_mrf_backlog_summary_snapshot()
    } else {
        Default::default()
    };
    let durable_mrf_available = durable_mrf_summary.available;
    let durable_buckets = durable_mrf_summary
        .buckets
        .into_iter()
        .map(|bucket| (bucket.bucket.clone(), bucket))
        .collect::<HashMap<String, DurableMrfBucketBacklog>>();
    let mut durable_targets_by_bucket: HashMap<String, Vec<DurableMrfTargetBacklog>> = HashMap::new();
    let durable_mrf_targets = if replication_storage_available && durable_mrf_available {
        durable_mrf_target_backlog_snapshot()
    } else {
        Vec::new()
    };
    for target in durable_mrf_targets {
        durable_targets_by_bucket
            .entry(target.bucket.clone())
            .or_default()
            .push(target);
    }
    let mut runtime_targets_by_bucket: HashMap<String, Vec<RuntimeReplicationTargetBacklog>> = HashMap::new();
    if let Some(stats) = &stats {
        for target in stats.runtime_target_backlog_snapshot() {
            runtime_targets_by_bucket
                .entry(target.bucket.clone())
                .or_default()
                .push(target);
        }
    }
    let mrf_observability = if replication_storage_available {
        mrf_backlog_observability_snapshot()
    } else {
        Default::default()
    };
    let mrf_observability_buckets = mrf_observability
        .buckets
        .into_iter()
        .map(|bucket| (bucket.bucket.clone(), bucket))
        .collect::<HashMap<String, MrfBucketBacklogObservability>>();
    let mut bucket_names = Vec::with_capacity(
        all_bucket_stats
            .len()
            .saturating_add(durable_buckets.len())
            .saturating_add(mrf_observability_buckets.len())
            .saturating_add(runtime_targets_by_bucket.len()),
    );
    bucket_names.extend(all_bucket_stats.keys().cloned());
    bucket_names.extend(
        durable_buckets
            .keys()
            .filter(|bucket| !all_bucket_stats.contains_key(*bucket))
            .cloned(),
    );
    bucket_names.extend(
        mrf_observability_buckets
            .keys()
            .filter(|bucket| !all_bucket_stats.contains_key(*bucket) && !durable_buckets.contains_key(*bucket))
            .cloned(),
    );
    bucket_names.extend(
        runtime_targets_by_bucket
            .keys()
            .filter(|bucket| {
                !all_bucket_stats.contains_key(*bucket)
                    && !durable_buckets.contains_key(*bucket)
                    && !mrf_observability_buckets.contains_key(*bucket)
            })
            .cloned(),
    );
    let mut buckets = Vec::with_capacity(bucket_names.len());

    for bucket in bucket_names {
        let bucket_stats = all_bucket_stats.get(&bucket);
        let proxy = if let Some(stats) = &stats {
            stats.get_proxy_stats(&bucket).await
        } else {
            Default::default()
        };
        let proxy = ObsBucketReplicationProxySnapshot {
            proxied_get_requests_total: i64_to_u64_floor_zero(proxy.get_total),
            proxied_get_requests_failures: i64_to_u64_floor_zero(proxy.get_failed),
            proxied_head_requests_total: i64_to_u64_floor_zero(proxy.head_total),
            proxied_head_requests_failures: i64_to_u64_floor_zero(proxy.head_failed),
            proxied_put_requests_total: i64_to_u64_floor_zero(proxy.put_total),
            proxied_put_requests_failures: i64_to_u64_floor_zero(proxy.put_failed),
            proxied_put_tagging_requests_total: i64_to_u64_floor_zero(proxy.put_tag_total),
            proxied_put_tagging_requests_failures: i64_to_u64_floor_zero(proxy.put_tag_failed),
            proxied_get_tagging_requests_total: i64_to_u64_floor_zero(proxy.get_tag_total),
            proxied_get_tagging_requests_failures: i64_to_u64_floor_zero(proxy.get_tag_failed),
            proxied_delete_tagging_requests_total: i64_to_u64_floor_zero(proxy.delete_tag_total),
            proxied_delete_tagging_requests_failures: i64_to_u64_floor_zero(proxy.delete_tag_failed),
        };
        let runtime = bucket_replication_runtime_snapshot_from_source(bucket_stats);
        let durable_bucket = durable_buckets.get(&bucket).cloned().unwrap_or_default();
        let runtime_targets = runtime_targets_by_bucket.remove(&bucket).unwrap_or_default();
        let durable_targets = durable_targets_by_bucket.remove(&bucket).unwrap_or_default();
        let mrf_observability = mrf_observability_buckets.get(&bucket).cloned().unwrap_or_default();
        buckets.push(bucket_replication_stats_snapshot_from_parts(
            bucket,
            runtime,
            proxy,
            ObsBucketReplicationBacklogSnapshot {
                durable_mrf_available,
                durable_bucket,
                runtime_targets,
                durable_targets,
                mrf_observability,
            },
        ));
    }

    buckets
}

struct OnDemandMigrationMetricsSource {
    snapshot: fn() -> Vec<OnDemandMigrationBucketStats>,
    backfill_snapshot: fn() -> Vec<OdmBackfillBucketStats>,
}

static ON_DEMAND_MIGRATION_METRICS_SOURCE: std::sync::OnceLock<OnDemandMigrationMetricsSource> = std::sync::OnceLock::new();

/// Register the application-owned ODM snapshots before starting the collector.
pub fn register_on_demand_migration_metrics_source(
    snapshot: fn() -> Vec<OnDemandMigrationBucketStats>,
    backfill_snapshot: fn() -> Vec<OdmBackfillBucketStats>,
) -> bool {
    ON_DEMAND_MIGRATION_METRICS_SOURCE
        .set(OnDemandMigrationMetricsSource {
            snapshot,
            backfill_snapshot,
        })
        .is_ok()
}

pub(crate) fn obs_on_demand_migration_snapshot() -> Vec<OnDemandMigrationBucketStats> {
    ON_DEMAND_MIGRATION_METRICS_SOURCE
        .get()
        .map(|source| (source.snapshot)())
        .unwrap_or_default()
}

pub(crate) fn obs_on_demand_migration_backfill_snapshot(server: String) -> OdmBackfillRuntimeStats {
    let buckets = ON_DEMAND_MIGRATION_METRICS_SOURCE
        .get()
        .map(|source| (source.backfill_snapshot)())
        .unwrap_or_default();
    OdmBackfillRuntimeStats { server, buckets }
}

pub(crate) async fn obs_replication_site_stats_snapshot(current_data_transfer_rate: f64) -> ObsReplicationSiteStatsSnapshot {
    let Some(stats) = get_global_replication_stats() else {
        return ObsReplicationSiteStatsSnapshot::default();
    };

    let site_metrics = stats.get_sr_metrics_for_node().await;
    let all_bucket_stats = stats.get_all().await;
    // These fields keep the existing metric semantics: cluster-wide sums across bucket targets.
    let average_data_transfer_rate = all_bucket_stats
        .values()
        .flat_map(|bucket| bucket.stats.values())
        .map(|stat| stat.xfer_rate_lrg.avg + stat.xfer_rate_sml.avg)
        .sum::<f64>();
    let max_data_transfer_rate = all_bucket_stats
        .values()
        .flat_map(|bucket| bucket.stats.values())
        .map(|stat| stat.xfer_rate_lrg.peak + stat.xfer_rate_sml.peak)
        .sum::<f64>();
    let recent_backlog_count = replication_backlog_count(
        all_bucket_stats
            .values()
            .flat_map(|bucket| bucket.stats.values())
            .map(|stat| stat.failed.count),
        site_metrics.queued.curr.count,
    );

    ObsReplicationSiteStatsSnapshot {
        average_active_workers: site_metrics.active_workers.avg,
        average_queued_bytes: site_metrics.queued.avg.bytes,
        average_queued_count: site_metrics.queued.avg.count,
        average_data_transfer_rate,
        active_workers: i32_to_u64_floor_zero(site_metrics.active_workers.curr),
        current_data_transfer_rate,
        last_minute_queued_bytes: i64_to_u64_floor_zero(site_metrics.queued.last_minute.bytes),
        last_minute_queued_count: i64_to_u64_floor_zero(site_metrics.queued.last_minute.count),
        max_active_workers: i32_to_u64_floor_zero(site_metrics.active_workers.max),
        max_queued_bytes: i64_to_u64_floor_zero(site_metrics.queued.max.bytes),
        max_queued_count: i64_to_u64_floor_zero(site_metrics.queued.max.count),
        max_data_transfer_rate,
        recent_backlog_count,
    }
}

/// Minimal counter tuple bridged from `ecstore` tier snapshots.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ObsTierCounter {
    pub(crate) total_size: u64,
    pub(crate) num_objects: u64,
    pub(crate) num_versions: u64,
}

/// Snapshot configured remote tiers (`name -> lowercase tier_type`) without
/// holding the tier config read lock across downstream work.
pub(crate) async fn obs_configured_remote_tier_types() -> HashMap<String, String> {
    let tier_config_mgr = obs_global_tier_config_mgr();
    let guard = tier_config_mgr.read().await;
    guard
        .list_tiers()
        .into_iter()
        .map(|tier| (tier.name, tier.tier_type.as_lowercase()))
        .collect()
}

/// Snapshot this node's rolling 24-hour tier transition counters, aged forward
/// to the current UTC hour so expired bins drop out even when no new
/// transitions have committed recently.
pub(crate) fn obs_local_tier_daily_stats() -> HashMap<String, ObsTierCounter> {
    let now_ring = ObsLastDayTierStats::default();
    age_local_tier_daily_stats(obs_transition_state_handle().get_daily_all_tier_stats(), &now_ring)
}

fn age_local_tier_daily_stats(
    stats: HashMap<String, ObsLastDayTierStats>,
    now_ring: &ObsLastDayTierStats,
) -> HashMap<String, ObsTierCounter> {
    stats
        .into_iter()
        .map(|(tier, ring)| {
            let total = ring.merge(now_ring.clone()).total();
            (
                tier,
                ObsTierCounter {
                    total_size: total.total_size,
                    num_objects: total.num_objects,
                    num_versions: total.num_versions,
                },
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn on_demand_migration_callbacks_supply_runtime_snapshots() {
        assert!(register_on_demand_migration_metrics_source(
            || vec![OnDemandMigrationBucketStats {
                bucket: "configured".into(),
                pulled_bytes_total: 4096,
                ..Default::default()
            }],
            || vec![OdmBackfillBucketStats {
                bucket: "backfill".into(),
                pulled: 3,
                ..Default::default()
            }],
        ));
        let snapshot = obs_on_demand_migration_snapshot();
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].bucket, "configured");
        assert_eq!(snapshot[0].pulled_bytes_total, 4096);
        let backfill = obs_on_demand_migration_backfill_snapshot("node-a".into());
        assert_eq!(backfill.server, "node-a");
        assert_eq!(backfill.buckets.len(), 1);
        assert_eq!(backfill.buckets[0].bucket, "backfill");
        assert_eq!(backfill.buckets[0].pulled, 3);
    }

    #[test]
    fn obs_replication_numeric_conversions_floor_negative_values() {
        assert_eq!(i64_to_u64_floor_zero(-1), 0);
        assert_eq!(i64_to_u64_floor_zero(42), 42);
        assert_eq!(i32_to_u64_floor_zero(-1), 0);
        assert_eq!(i32_to_u64_floor_zero(42), 42);
    }

    #[test]
    fn replication_backlog_count_uses_failed_targets_and_current_queue() {
        assert_eq!(replication_backlog_count([3, 5].into_iter(), 7), 15);
    }

    #[test]
    fn replication_backlog_count_floors_negative_failed_and_queue_values() {
        assert_eq!(replication_backlog_count([-3, 4].into_iter(), -2), 4);
    }

    #[test]
    fn replication_backlog_count_keeps_legacy_failed_backlog_semantics() {
        assert_eq!(replication_backlog_count([9].into_iter(), 0), 9);
    }

    #[test]
    fn bucket_replication_runtime_snapshot_maps_target_flow_fields_from_source() {
        let mut source = SourceBucketReplicationStats::new();
        let target = source.stats.entry("arn:rustfs:replication:target-a".to_string()).or_default();
        target.fail_stats.add_size::<()>(100, None);
        target.fail_stats.add_size::<()>(200, None);
        target.fail_stats.count = 7;
        target.fail_stats.size = 900;
        target.replicated_size = 1234;
        target.replicated_count = 12;
        target.bandwidth_limit_bytes_per_sec = 4096;
        target.current_bandwidth_bytes_per_sec = 512.5;
        target.latency.curr = 45.0;

        let snapshot = bucket_replication_runtime_snapshot_from_source(Some(&source));

        assert_eq!(snapshot.sent_bytes, 1234);
        assert_eq!(snapshot.sent_count, 12);
        assert_eq!(snapshot.total_failed_bytes, 900);
        assert_eq!(snapshot.total_failed_count, 7);
        assert_eq!(snapshot.last_min_failed_bytes, 300);
        assert_eq!(snapshot.last_min_failed_count, 2);
        assert_eq!(snapshot.last_hour_failed_bytes, 300);
        assert_eq!(snapshot.last_hour_failed_count, 2);

        assert_eq!(snapshot.targets.len(), 1);
        let target = &snapshot.targets[0];
        assert_eq!(target.target_arn, "arn:rustfs:replication:target-a");
        assert_eq!(target.bandwidth_limit_bytes_per_sec, 4096);
        assert_eq!(target.current_bandwidth_bytes_per_sec, 512.5);
        assert_eq!(target.latency_ms, 45.0);
        assert_eq!(target.sent_bytes, 1234);
        assert_eq!(target.sent_count, 12);
        assert_eq!(target.total_failed_bytes, 900);
        assert_eq!(target.total_failed_count, 7);
        assert_eq!(target.last_min_failed_bytes, 300);
        assert_eq!(target.last_min_failed_count, 2);
        assert_eq!(target.last_hour_failed_bytes, 300);
        assert_eq!(target.last_hour_failed_count, 2);
    }

    #[test]
    fn bucket_replication_snapshot_maps_runtime_and_durable_backlog() {
        let snapshot = bucket_replication_stats_snapshot_from_parts(
            "runtime-bucket".to_string(),
            ObsBucketReplicationRuntimeSnapshot {
                current_backlog_count: 3,
                current_backlog_bytes: 4096,
                resync_failed_count: 2,
                ..Default::default()
            },
            ObsBucketReplicationProxySnapshot {
                proxied_get_requests_total: 7,
                proxied_get_requests_failures: 1,
                ..Default::default()
            },
            ObsBucketReplicationBacklogSnapshot {
                durable_mrf_available: true,
                durable_bucket: DurableMrfBucketBacklog {
                    bucket: "runtime-bucket".to_string(),
                    count: 5,
                    bytes: 8192,
                },
                runtime_targets: vec![RuntimeReplicationTargetBacklog {
                    bucket: "runtime-bucket".to_string(),
                    target_arn: "arn:rustfs:replication:target-a".to_string(),
                    count: 3,
                    bytes: 4096,
                }],
                durable_targets: vec![DurableMrfTargetBacklog {
                    bucket: "runtime-bucket".to_string(),
                    target_arn: "arn:rustfs:replication:target-a".to_string(),
                    count: 2,
                    bytes: 4096,
                }],
                mrf_observability: MrfBucketBacklogObservability {
                    bucket: "runtime-bucket".to_string(),
                    pending_count: 1,
                    pending_bytes: 512,
                    dropped_count: 2,
                    missed_count: 3,
                    flush_failure_count: 4,
                    last_flush_duration_millis: 5,
                },
            },
        );

        assert_eq!(snapshot.bucket, "runtime-bucket");
        assert_eq!(snapshot.current_backlog_count, 3);
        assert_eq!(snapshot.current_backlog_bytes, 4096);
        assert!(snapshot.durable_mrf_available);
        assert_eq!(snapshot.durable_mrf_backlog_count, 5);
        assert_eq!(snapshot.durable_mrf_backlog_bytes, 8192);
        assert_eq!(snapshot.target_backlogs.len(), 1);
        assert_eq!(snapshot.target_backlogs[0].target_arn, "arn:rustfs:replication:target-a");
        assert_eq!(snapshot.target_backlogs[0].current_backlog_count, 3);
        assert_eq!(snapshot.target_backlogs[0].current_backlog_bytes, 4096);
        assert_eq!(snapshot.target_backlogs[0].durable_mrf_backlog_count, 2);
        assert_eq!(snapshot.target_backlogs[0].durable_mrf_backlog_bytes, 4096);
        assert_eq!(snapshot.mrf_pending_count, 1);
        assert_eq!(snapshot.mrf_pending_bytes, 512);
        assert_eq!(snapshot.mrf_dropped_count, 2);
        assert_eq!(snapshot.mrf_missed_count, 3);
        assert_eq!(snapshot.mrf_flush_failures, 4);
        assert_eq!(snapshot.mrf_last_flush_duration_millis, 5);
        assert_eq!(snapshot.resync_failed_count, 2);
        assert_eq!(snapshot.proxied_get_requests_total, 7);
        assert_eq!(snapshot.proxied_get_requests_failures, 1);
    }

    #[test]
    fn bucket_replication_snapshot_reports_durable_only_bucket() {
        let snapshot = bucket_replication_stats_snapshot_from_parts(
            "durable-only".to_string(),
            ObsBucketReplicationRuntimeSnapshot::default(),
            ObsBucketReplicationProxySnapshot::default(),
            ObsBucketReplicationBacklogSnapshot {
                durable_mrf_available: true,
                durable_bucket: DurableMrfBucketBacklog {
                    bucket: "durable-only".to_string(),
                    count: 11,
                    bytes: 2048,
                },
                ..Default::default()
            },
        );

        assert_eq!(snapshot.bucket, "durable-only");
        assert_eq!(snapshot.current_backlog_count, 0);
        assert!(snapshot.durable_mrf_available);
        assert_eq!(snapshot.durable_mrf_backlog_count, 11);
        assert_eq!(snapshot.durable_mrf_backlog_bytes, 2048);
    }

    #[test]
    fn bucket_replication_snapshot_reports_mrf_observability_only_bucket() {
        let snapshot = bucket_replication_stats_snapshot_from_parts(
            "mrf-observability-only".to_string(),
            ObsBucketReplicationRuntimeSnapshot::default(),
            ObsBucketReplicationProxySnapshot::default(),
            ObsBucketReplicationBacklogSnapshot {
                durable_mrf_available: true,
                mrf_observability: MrfBucketBacklogObservability {
                    bucket: "mrf-observability-only".to_string(),
                    pending_count: 13,
                    pending_bytes: 4096,
                    dropped_count: 1,
                    missed_count: 2,
                    flush_failure_count: 3,
                    last_flush_duration_millis: 4,
                },
                ..Default::default()
            },
        );

        assert_eq!(snapshot.bucket, "mrf-observability-only");
        assert_eq!(snapshot.current_backlog_count, 0);
        assert_eq!(snapshot.current_backlog_bytes, 0);
        assert!(snapshot.durable_mrf_available);
        assert_eq!(snapshot.durable_mrf_backlog_count, 0);
        assert_eq!(snapshot.durable_mrf_backlog_bytes, 0);
        assert_eq!(snapshot.mrf_pending_count, 13);
        assert_eq!(snapshot.mrf_pending_bytes, 4096);
        assert_eq!(snapshot.mrf_dropped_count, 1);
        assert_eq!(snapshot.mrf_missed_count, 2);
        assert_eq!(snapshot.mrf_flush_failures, 3);
        assert_eq!(snapshot.mrf_last_flush_duration_millis, 4);
    }

    #[test]
    fn bucket_replication_snapshot_preserves_durable_mrf_unavailable_state() {
        let snapshot = bucket_replication_stats_snapshot_from_parts(
            "runtime-only".to_string(),
            ObsBucketReplicationRuntimeSnapshot {
                current_backlog_count: 1,
                current_backlog_bytes: 512,
                ..Default::default()
            },
            ObsBucketReplicationProxySnapshot::default(),
            ObsBucketReplicationBacklogSnapshot::default(),
        );

        assert_eq!(snapshot.current_backlog_count, 1);
        assert_eq!(snapshot.current_backlog_bytes, 512);
        assert!(!snapshot.durable_mrf_available);
        assert_eq!(snapshot.durable_mrf_backlog_count, 0);
        assert_eq!(snapshot.durable_mrf_backlog_bytes, 0);
    }

    #[test]
    fn age_local_tier_daily_stats_expires_bins_older_than_24_hours() {
        use rustfs_ecstore::api::bucket::lifecycle::tier_last_day_stats::TierDailyStatsWire;

        let now_unix = 1_700_100_000_i64;
        let empty_bins = ObsLastDayTierStats::default().to_wire().bins;
        let now_ring = ObsLastDayTierStats::from_wire(TierDailyStatsWire {
            bins: empty_bins.clone(),
            updated_at_unix_secs: now_unix,
        })
        .expect("current reference ring should decode");

        let mut stale_bins = empty_bins.clone();
        stale_bins[0].total_size = 4096;
        stale_bins[0].num_versions = 3;
        stale_bins[0].num_objects = 2;
        let stale_ring = ObsLastDayTierStats::from_wire(TierDailyStatsWire {
            bins: stale_bins,
            updated_at_unix_secs: now_unix - 25 * 3600,
        })
        .expect("stale ring should decode");

        let fresh_updated = now_unix - 2 * 3600;
        let fresh_hour = usize::try_from((fresh_updated / 3600).rem_euclid(24)).expect("hour fits in usize");
        let mut fresh_bins = empty_bins;
        fresh_bins[fresh_hour].total_size = 2048;
        fresh_bins[fresh_hour].num_versions = 2;
        fresh_bins[fresh_hour].num_objects = 1;
        let fresh_ring = ObsLastDayTierStats::from_wire(TierDailyStatsWire {
            bins: fresh_bins,
            updated_at_unix_secs: fresh_updated,
        })
        .expect("fresh ring should decode");

        let aged = age_local_tier_daily_stats(
            HashMap::from([("STALE".to_string(), stale_ring), ("FRESH".to_string(), fresh_ring)]),
            &now_ring,
        );

        assert_eq!(
            aged.get("STALE"),
            Some(&ObsTierCounter::default()),
            "bins older than 24h must age to zero"
        );
        assert_eq!(
            aged.get("FRESH"),
            Some(&ObsTierCounter {
                total_size: 2048,
                num_objects: 1,
                num_versions: 2,
            }),
            "recent bins still inside the 24h window must be preserved"
        );
    }
}

pub(crate) async fn obs_bucket_quota_limits_for_metrics<'a>(
    buckets: impl ExactSizeIterator<Item = &'a str> + Send,
    deadline: Option<tokio::time::Instant>,
) -> Option<Vec<u64>> {
    if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
        return None;
    }
    if buckets.len() == 0 {
        return Some(Vec::new());
    }
    let Some(metadata) = get_global_bucket_metadata_sys() else {
        return Some(vec![0; buckets.len()]);
    };
    let metadata = metadata.read().await.clone();
    metadata.quota_limits_for_metrics(buckets, deadline).await
}

pub(crate) mod metrics {
    pub(crate) use super::storage_contracts::{BucketOperations, BucketOptions, StorageAdminApi};

    pub(crate) use super::{
        ObsBucketBandwidthMonitor, ObsBucketReplicationStatsSnapshot, ObsStore, ObsTierCounter,
        obs_bucket_quota_limits_for_metrics, obs_bucket_replication_stats_snapshot, obs_configured_remote_tier_types,
        obs_expiry_state_handle, obs_get_global_bucket_monitor, obs_get_total_usable_capacity,
        obs_get_total_usable_capacity_free, obs_is_disk_compression_enabled, obs_load_compression_total_from_memory,
        obs_load_data_usage_from_backend, obs_local_tier_daily_stats, obs_on_demand_migration_backfill_snapshot,
        obs_on_demand_migration_snapshot, obs_replication_site_stats_snapshot, obs_resolve_object_store_handle,
        obs_transition_state_handle,
    };
}
