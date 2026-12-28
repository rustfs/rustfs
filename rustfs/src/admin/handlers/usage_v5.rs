// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Authorized, persisted object usage for both the direct and snapshot reads.

use crate::admin::auth::usage_snapshot_access;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::object_store_from_envelope;
use crate::admin::storage_api::contract::bucket::BucketOptions;
use crate::admin::storage_api::data_usage::{AdminUsageSnapshot, load_admin_usage_snapshot};
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use jiff::Timestamp;
use matchit::Params;
use rustfs_data_usage::BucketUsageValueState;
use rustfs_s3_types::{S3Result, s3_error};
use serde::Serialize;
use std::time::Duration;

pub(super) struct GetDataUsageV5Handler;

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct DataUsage {
    name: &'static str,
    pub(super) partial: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) sample_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    current_buckets: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    measured_buckets: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    used_bytes: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    objects: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    converged: Option<bool>,
}

impl DataUsage {
    pub(super) fn has_sample(&self) -> bool {
        self.measured_buckets.is_some()
    }

    fn from_snapshot(current: Option<usize>, view: Option<AdminUsageSnapshot>, global: bool) -> Self {
        let mut result = Self {
            name: "dataUsage",
            partial: true,
            sample_time: None,
            current_buckets: current.map(|count| count.to_string()),
            measured_buckets: None,
            used_bytes: None,
            objects: None,
            converged: None,
        };
        let Some(view) = view.filter(|view| !view.usage.buckets_usage.is_empty()) else {
            return result;
        };

        // The loader verifies each visible bucket incarnation and recomputes checked
        // totals. Its global partial flag can also mean hidden buckets were removed.
        let usage = view.usage;
        let measured = usage.buckets_usage.len();
        result.partial = current != Some(measured)
            || !usage.usage_snapshot_pending_buckets.is_empty()
            || !view.observed_buckets.is_empty()
            || usage
                .buckets_usage
                .values()
                .any(|row| row.usage_value_state == Some(BucketUsageValueState::Carried));
        result.measured_buckets = Some(measured.to_string());
        result.used_bytes = Some(usage.objects_total_size.to_string());
        result.objects = Some(usage.objects_total_count.to_string());
        // Global publication time and convergence can change solely because
        // of an inaccessible bucket. A scoped timestamp requires a certificate
        // on every included row, including the oldest one.
        let publication_time = if global { usage.last_update } else { None };
        result.sample_time = usage
            .buckets_usage
            .values()
            .map(|row| row.usage_certification.map(|sample| sample.certified_at).or(publication_time))
            .min()
            .flatten()
            .and_then(|sample| Timestamp::try_from(sample).ok())
            .map(|timestamp| timestamp.to_string());
        result.converged = if result.partial {
            Some(false)
        } else if global {
            usage.usage_snapshot_converged
        } else {
            None
        };
        result
    }
}

pub(super) async fn read_usage(req: &AdminRequest) -> S3Result<DataUsage> {
    let (current, view, global) = read_authorized_snapshot(req, false).await?;
    Ok(DataUsage::from_snapshot(current, view, global))
}

// The persisted object contains cluster-only details as well as measured
// bucket rows. List-only callers get the loader's filtered rows and their
// recalculated totals, never global publication, capacity or peer metadata.
fn scoped_usage(usage: rustfs_data_usage::DataUsageInfo) -> rustfs_data_usage::DataUsageInfo {
    rustfs_data_usage::DataUsageInfo {
        objects_total_count: usage.objects_total_count,
        versions_total_count: usage.versions_total_count,
        delete_markers_total_count: usage.delete_markers_total_count,
        objects_total_size: usage.objects_total_size,
        buckets_count: usage.buckets_count,
        buckets_usage: usage.buckets_usage,
        bucket_sizes: usage.bucket_sizes,
        usage_snapshot_pending_buckets: usage.usage_snapshot_pending_buckets,
        usage_snapshot_pending_bucket_count: usage.usage_snapshot_pending_bucket_count,
        usage_snapshot_admin_projection: true,
        usage_snapshot_partial: true,
        ..Default::default()
    }
}

async fn read_authorized_snapshot(
    req: &AdminRequest,
    detail: bool,
) -> S3Result<(Option<usize>, Option<AdminUsageSnapshot>, bool)> {
    let store = object_store_from_envelope(req.envelope());
    let access = usage_snapshot_access(req).await?;
    let store = store.ok_or_else(|| s3_error!(ServiceUnavailable))?;
    if detail
        && (store.id.is_nil()
            || !object_store_from_envelope(req.envelope()).is_some_and(|active| std::sync::Arc::ptr_eq(&store, &active)))
    {
        return Err(s3_error!(ServiceUnavailable));
    }
    let generation = store.topology_generation();
    tokio::time::timeout(Duration::from_secs(5), async {
        // Only list bucket volumes. Unlike list_bucket, this also reports when
        // the namespace is incomplete and a current count would be misleading.
        let listing = store
            .list_bucket_for_scanner(&BucketOptions {
                no_metadata: true,
                ..Default::default()
            })
            .await
            .map_err(|_| s3_error!(ServiceUnavailable, "Bucket inventory unavailable"))?;
        let mut names = Vec::with_capacity(listing.buckets.len());
        for bucket in listing.buckets {
            if access.allows(req, &bucket.name).await {
                names.push(bucket.name);
            }
        }
        let mut complete = listing.topology_complete;
        // The scanner supplies divergent names only when all drives answered.
        // Hidden buckets alone must not suppress a scoped inventory count.
        if !complete && !listing.divergent_buckets.is_empty() {
            complete = true;
            for name in &listing.divergent_buckets {
                if access.allows(req, name).await {
                    complete = false;
                    break;
                }
            }
        }
        let current = complete.then_some(names.len());
        let view = if names.is_empty() && !detail {
            None
        } else {
            Some(
                load_admin_usage_snapshot(store.clone(), &names)
                    .await
                    .map_err(|_| s3_error!(ServiceUnavailable, "Usage snapshot unavailable"))?,
            )
        };
        if generation != store.topology_generation()
            || (detail
                && !object_store_from_envelope(req.envelope()).is_some_and(|active| std::sync::Arc::ptr_eq(&store, &active)))
        {
            return Err(s3_error!(ServiceUnavailable, "Bucket inventory changed"));
        }
        Ok((current, view, access.is_global()))
    })
    .await
    .map_err(|_| s3_error!(ServiceUnavailable, "Usage snapshot timed out"))?
}

#[async_trait::async_trait]
impl Operation for GetDataUsageV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if super::cluster_v5::detail::requested(&req)? {
            let (current, snapshot, global) = read_authorized_snapshot(&req, true).await?;
            let mut view = snapshot.ok_or_else(|| s3_error!(ServiceUnavailable))?;
            if !global {
                view.usage = scoped_usage(view.usage);
            }
            if current.is_none() {
                view.usage.usage_snapshot_complete = false;
                view.usage.usage_snapshot_partial = true;
                view.usage.usage_snapshot_converged = Some(false);
            }
            return owned_json_response(StatusCode::OK, &view);
        }
        if req.uri().query().is_some_and(|query| !query.is_empty()) {
            return Err(s3_error!(InvalidArgument, "dataUsage takes no query parameters"));
        }
        owned_json_response(StatusCode::OK, &read_usage(&req).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_data_usage::{BucketUsageCertification, BucketUsageInfo, DataUsageInfo};
    use std::time::UNIX_EPOCH;

    fn snapshot(state: BucketUsageValueState) -> AdminUsageSnapshot {
        let mut usage = DataUsageInfo {
            last_update: Some(UNIX_EPOCH + Duration::from_secs(100)),
            usage_snapshot_converged: Some(false),
            usage_snapshot_admin_projection: true,
            usage_snapshot_partial: true,
            ..Default::default()
        };
        usage.buckets_usage.insert(
            "visible".into(),
            BucketUsageInfo {
                size: u64::MAX,
                objects_count: 42,
                usage_value_state: Some(state),
                usage_certification: Some(BucketUsageCertification {
                    epoch: 1,
                    cycle: 1,
                    certified_at: UNIX_EPOCH + Duration::from_secs(5),
                }),
                ..Default::default()
            },
        );
        assert!(usage.checked_calculate_totals());
        AdminUsageSnapshot {
            usage,
            snapshot_view: true,
            observed_buckets: Default::default(),
            initial_scan_progress: Default::default(),
            unmeasured_buckets: Vec::new(),
        }
    }

    #[test]
    fn detail_never_exports_cluster_metadata_to_a_bucket_only_reader() {
        let mut usage = DataUsageInfo {
            last_update: Some(UNIX_EPOCH),
            total_capacity: 1000,
            objects_total_count: 5,
            usage_snapshot_converged: Some(true),
            ..Default::default()
        };
        usage.buckets_usage.insert("visible".into(), BucketUsageInfo::default());
        usage
            .usage_snapshot_noninitial_buckets
            .insert("hidden".into(), "secret".into());
        let scoped = scoped_usage(usage);
        assert_eq!(scoped.objects_total_count, 5);
        assert!(scoped.buckets_usage.contains_key("visible"));
        assert!(scoped.last_update.is_none() && scoped.usage_snapshot_converged.is_none());
        assert_eq!(scoped.total_capacity, 0);
        assert!(!serde_json::to_string(&scoped).unwrap().contains("hidden"));
    }

    #[test]
    fn scoped_usage_does_not_expose_global_publication_or_convergence() {
        let view = snapshot(BucketUsageValueState::Certified);
        let visible = DataUsage::from_snapshot(Some(1), Some(view), false);
        assert!(visible.has_sample());
        assert!(!visible.partial);
        assert_eq!(visible.sample_time.as_deref(), Some("1970-01-01T00:00:05Z"));
        assert_eq!(visible.converged, None);
        assert_eq!(visible.used_bytes, Some(u64::MAX.to_string()));

        let mut later = snapshot(BucketUsageValueState::Certified);
        later.usage.last_update = Some(UNIX_EPOCH + Duration::from_secs(200));
        later.usage.usage_snapshot_converged = Some(true);
        later.usage.usage_snapshot_admin_projection = false;
        later.usage.usage_snapshot_partial = false;
        assert_eq!(
            serde_json::to_value(visible).unwrap(),
            serde_json::to_value(DataUsage::from_snapshot(Some(1), Some(later), false)).unwrap()
        );
    }

    #[test]
    fn carried_measurements_and_incomplete_namespaces_are_partial() {
        for (current, state) in [
            (Some(1), BucketUsageValueState::Carried),
            (None, BucketUsageValueState::Certified),
        ] {
            let visible = DataUsage::from_snapshot(current, Some(snapshot(state)), false);
            assert_eq!(visible.objects.as_deref(), Some("42"));
            assert_eq!(visible.current_buckets.is_some(), current.is_some());
            assert!(visible.partial);
            assert_eq!(visible.converged, Some(false));
        }
        let empty = DataUsage::from_snapshot(Some(0), None, false);
        assert!(!empty.has_sample());
        assert!(empty.partial);
        assert!(empty.objects.is_none() && empty.used_bytes.is_none());
    }
}
