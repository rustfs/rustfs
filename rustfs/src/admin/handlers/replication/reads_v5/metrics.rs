// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::super::cluster_replication_stats;
use super::*;
use crate::admin::handlers::admin_v5::single_node_deployment;
use crate::admin::runtime_sources::{app_context_from_envelope, current_notification_system_for_context};
use crate::admin::storage_api::bucket::AdminReplicationConfigExt as _;
use crate::admin::storage_api::contract::bucket::BucketOptions;
use crate::admin::storage_api::replication::BucketStats;
use rustfs_s3_types::s3_error;
use std::time::Duration;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    bucket: Option<String>,
    target: Option<String>,
}

#[derive(Default)]
struct Sample {
    pending_bytes: u64,
    failed_count: u64,
}

impl Sample {
    fn include(&mut self, source: &BucketStats, target: Option<&str>) -> S3Result<()> {
        let stats = &source.replication_stats;
        if !stats.provider_available || !stats.cluster_complete {
            return Err(unavailable());
        }
        if target.is_none() {
            let bytes = u64::try_from(stats.q_stat.curr.bytes).map_err(|_| unavailable())?;
            self.pending_bytes = self.pending_bytes.checked_add(bytes).ok_or_else(unavailable)?;
        }
        for (arn, stat) in &stats.stats {
            if target.is_some_and(|target| target != arn) {
                continue;
            }
            // Mirror the v3 rolling hour, preserving the integer count. Remote
            // samples only carry the window snapshot, not the local history.
            let failures = stat
                .fail_stats
                .last_hour
                .count
                .max(stat.fail_stats.recent_since(Duration::from_secs(3600)).count);
            self.failed_count = self
                .failed_count
                .checked_add(u64::try_from(failures).map_err(|_| unavailable())?)
                .ok_or_else(unavailable)?;
        }
        Ok(())
    }

    fn render(self, target: Option<&str>) -> S3Result<Value> {
        let sample_time = OffsetDateTime::now_utc().format(&Rfc3339).map_err(|_| unavailable())?;
        let mut result =
            json!({"name":"replicationMetrics","sampleTime":sample_time,"failedCount":self.failed_count.to_string()});
        // RustFS only attributes the live queue depth to the source bucket.
        if target.is_none() {
            result["pendingBytes"] = json!(self.pending_bytes.to_string());
        }
        Ok(result)
    }
}

async fn bucket_names(reader: &Reader<'_>, selection: &Selection) -> S3Result<Vec<String>> {
    if let Some(bucket) = &selection.bucket {
        return Ok(vec![bucket.clone()]);
    }
    let listing = reader
        .store
        .list_bucket_for_scanner(&BucketOptions {
            no_metadata: true,
            ..Default::default()
        })
        .await
        .map_err(|_| unavailable())?;
    if !listing.topology_complete {
        return Err(unavailable());
    }
    let mut buckets = Vec::new();
    for row in listing.buckets {
        if !BucketMetadata::is_canonical_vector_storage_bucket_id(&row.name) && reader.visible(&row.name, "").await? {
            buckets.push(row.name);
        }
    }
    Ok(buckets)
}

async fn sample(reader: &Reader<'_>, selection: &Selection) -> S3Result<Value> {
    let app = app_context_from_envelope(reader.req.envelope()).ok_or_else(unavailable)?;
    if !Arc::ptr_eq(&app.object_store(), &reader.store)
        || (!single_node_deployment(&reader.store) && current_notification_system_for_context(Some(&app)).is_none())
    {
        return Err(unavailable());
    }
    let generation = reader.store.topology_generation();
    let target = selection.target.as_deref();
    let mut matched = false;
    let mut sample = Sample::default();
    for bucket in bucket_names(reader, selection).await? {
        let snapshot = reader.snapshot(&bucket).await?;
        let Some(row) = configured(&snapshot, selection.bucket.is_some())? else { continue };
        if let Some(arn) = target {
            let config = row.replication_config.as_ref().ok_or_else(unavailable)?;
            if !config.filter_all_replication_target_arns().iter().any(|active| active == arn) {
                continue;
            }
        }
        let stamp = Stamp::new(row);
        let stats = cluster_replication_stats(&bucket, Some(app.clone())).await;
        reader.recheck(&bucket, &stamp).await?;
        sample.include(&stats, target)?;
        matched = true;
    }
    if reader.store.topology_generation() != generation {
        return Err(unavailable());
    }
    if target.is_some() && !matched {
        return Err(s3_error!(NoSuchResource));
    }
    sample.render(target)
}

#[async_trait::async_trait]
impl Operation for GetReplicationMetricsV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query: Query = parse_query(req.uri().query())?;
        let selection = Selection::parse(query.bucket.as_deref(), query.target.as_deref())?;
        let reader = Reader::new(&mut req, AdminAction::GetReplicationMetricsAction, selection.bucket.as_deref(), "").await?;
        let result = sample(&reader, &selection).await?;
        owned_json_response(StatusCode::OK, &result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::storage_api::replication::BucketReplicationStat;

    #[test]
    fn metrics_use_the_rolling_hour_and_never_attribute_bucket_queue_bytes_to_a_target() {
        let mut source = BucketStats::default();
        let stats = &mut source.replication_stats;
        stats.provider_available = true;
        stats.cluster_complete = true;
        stats.q_stat.curr.bytes = 42;
        for (arn, failures) in [("one", 3), ("two", 7)] {
            let mut stat = BucketReplicationStat::default();
            stat.failed.count = 99;
            stat.fail_stats.last_hour.count = failures;
            stats.stats.insert(arn.into(), stat);
        }
        let mut aggregate = Sample::default();
        aggregate.include(&source, None).unwrap();
        let value = aggregate.render(None).unwrap();
        assert_eq!(value["pendingBytes"], "42");
        assert_eq!(value["failedCount"], "10");
        let mut selected = Sample::default();
        selected.include(&source, Some("one")).unwrap();
        let value = selected.render(Some("one")).unwrap();
        assert_eq!(value["failedCount"], "3");
        assert!(value.get("pendingBytes").is_none());
    }

    #[test]
    fn a_missing_provider_partial_cluster_or_overflow_is_not_a_healthy_zero() {
        let mut sample = Sample::default();
        let mut source = BucketStats::default();
        assert!(sample.include(&source, None).is_err());
        source.replication_stats.provider_available = true;
        assert!(sample.include(&source, None).is_err());
        source.replication_stats.cluster_complete = true;
        source.replication_stats.q_stat.curr.bytes = -1;
        assert!(sample.include(&source, None).is_err());
        source.replication_stats.q_stat.curr.bytes = 1;
        sample.pending_bytes = u64::MAX;
        assert!(sample.include(&source, None).is_err());
    }
}
