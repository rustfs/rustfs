// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read a named run without invoking the legacy recovery path. The write
//! handlers use this same manifest, revision and pagination contract.

use super::pagination_v5::{PageScope, invalid_page_token, page_size, parse_query, valid_id};
use super::site_replication::read_site_resync_status;
pub(super) use super::site_replication::resync_v5::{CancelSiteResyncV5Handler, CreateSiteResyncV5Handler};
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{
    AppContext, app_context_from_envelope, current_app_context, current_object_store_handle, object_store_from_envelope,
};
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_madmin::{ResyncBucketStatus, SRResyncOpStatus};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Result, s3_error};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use time::{OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339};
use uuid::Uuid;

pub(super) struct GetSiteResyncV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    page_size: Option<String>,
    page_token: Option<String>,
}

pub(super) fn resource_id(raw: &str) -> S3Result<&str> {
    if !valid_id(raw)
        || raw.len() > 255
        || !raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(raw)
}

// The site replication host still resolves its store from the process context.
// A request attached to another instance must never read that host's jobs.
pub(super) fn check_context(req: &AdminRequest, app: &Arc<AppContext>) -> S3Result<()> {
    let store = app.object_store();
    if req.envelope().server_context().is_none()
        || !app_context_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, app))
        || !current_app_context().is_some_and(|current| Arc::ptr_eq(&current, app))
        || !object_store_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, &store))
        || !current_object_store_handle().is_some_and(|current| Arc::ptr_eq(&current, &store))
    {
        return Err(s3_error!(ServiceUnavailable));
    }
    Ok(())
}

fn state(raw: &str) -> &'static str {
    match raw {
        "pending" => "PENDING",
        "running" | "started" => "RUNNING",
        "canceling" => "CANCELLING",
        "canceled" => "CANCELLED",
        "completed" | "success" => "COMPLETED",
        "failed" => "FAILED",
        "conflict" => "CONFLICT",
        _ => "UNKNOWN",
    }
}

fn add_update_time(row: &mut Value, time: Option<OffsetDateTime>) -> S3Result<()> {
    if let Some(time) = time {
        let formatted = time
            .to_offset(UtcOffset::UTC)
            .format(&Rfc3339)
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        row["updateTime"] = json!(formatted);
    }
    Ok(())
}

fn bucket_result(bucket: &ResyncBucketStatus) -> S3Result<Value> {
    let mut result = json!({
        "bucket": bucket.bucket,
        "state": state(&bucket.status),
        "replicatedObjects": bucket.replicated_objects.to_string(),
        "replicatedBytes": bucket.replicated_bytes.to_string(),
        "failedObjects": bucket.failed_objects.to_string(),
        "failedBytes": bucket.failed_bytes.to_string(),
    });
    // The persisted text may contain remote URLs and backend diagnostics.
    if bucket.status == "conflict" {
        result["reason"] = json!("RESYNC_CONFLICT");
    } else if bucket.status == "failed" || !bucket.err_detail.is_empty() {
        result["reason"] = json!("REPLICATION_FAILED");
    }
    add_update_time(&mut result, bucket.updated_at)?;
    Ok(result)
}

fn sort_manifest(status: &mut SRResyncOpStatus) -> S3Result<()> {
    status.buckets.sort_unstable_by(|a, b| a.bucket.cmp(&b.bucket));
    if status.buckets.iter().any(|bucket| !valid_id(&bucket.bucket))
        || status.buckets.windows(2).any(|rows| rows[0].bucket == rows[1].bucket)
    {
        return Err(s3_error!(ServiceUnavailable));
    }
    Ok(())
}

// Bind the cursor to the immutable manifest. Progress can change while the reader
// walks the same job, but a replaced job or target cannot inherit its cursor.
fn manifest_id(deployment: Uuid, peer: &str, status: &SRResyncOpStatus) -> S3Result<String> {
    let targets: Vec<_> = status
        .buckets
        .iter()
        .map(|bucket| (&bucket.bucket, &bucket.target_arn))
        .collect();
    let bytes = serde_json::to_vec(&("siteResyncs", deployment, peer, &status.resync_id, status.generation, targets))
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    Ok(faster_hex::hex_string(&Sha256::digest(bytes)))
}

fn page(peer: &str, status: &SRResyncOpStatus, manifest: &str, offset: usize, size: usize) -> S3Result<(Value, Option<usize>)> {
    if offset != 0 && offset >= status.buckets.len() {
        return Err(invalid_page_token());
    }
    let end = offset.saturating_add(size).min(status.buckets.len());
    let buckets = status.buckets[offset..end]
        .iter()
        .map(bucket_result)
        .collect::<S3Result<Vec<_>>>()?;
    let mut progress = json!({
        "state": state(&status.state),
        "completed": status.completed_buckets.to_string(),
        "total": status.buckets.len().to_string(),
    });
    add_update_time(&mut progress, status.updated_at)?;
    if status.failed_buckets > 0 {
        progress["lastError"] = json!({"field": "buckets", "reason": "REPLICATION_FAILED"});
    }
    // Bind cancellation to this generation and phase, never to a page or volatile byte counter.
    let revision = serde_json::to_vec(&(manifest, state(&status.state))).map_err(|_| s3_error!(ServiceUnavailable))?;
    let response = json!({
        "name": format!("siteResyncs/{}", status.resync_id),
        "site": format!("replicationSites/{peer}"),
        "etag": format!("\"{}\"", faster_hex::hex_string(&Sha256::digest(revision))),
        "progress": progress,
        "pendingBuckets": status.pending_buckets.to_string(),
        "runningBuckets": status.running_buckets.to_string(),
        "failedBuckets": status.failed_buckets.to_string(),
        "canceledBuckets": status.canceled_buckets.to_string(),
        "replicatedObjects": status.replicated_objects.to_string(),
        "replicatedBytes": status.replicated_bytes.to_string(),
        "failedObjects": status.failed_objects.to_string(),
        "failedBytes": status.failed_bytes.to_string(),
        "buckets": buckets,
    });
    Ok((response, (end < status.buckets.len()).then_some(end)))
}

pub(super) fn first_page(
    deployment: Uuid,
    peer: &str,
    status: &mut SRResyncOpStatus,
) -> S3Result<(String, Value, Option<usize>)> {
    sort_manifest(status)?;
    let manifest = manifest_id(deployment, peer, status)?;
    let (response, next) = page(peer, status, &manifest, 0, page_size(None)?)?;
    Ok((manifest, response, next))
}

#[async_trait::async_trait]
impl Operation for GetSiteResyncV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if !req.body_is_known_empty() {
            return Err(s3_error!(InvalidArgument));
        }
        let id = resource_id(params.get("resync").ok_or_else(|| s3_error!(InvalidArgument))?)?;
        let query: Query = parse_query(req.uri().query())?;
        let size = page_size(query.page_size.as_deref())?;
        let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        check_context(&req, &app)?;
        authorize_admin_envelope_with_context_and_scope(
            req.envelope(),
            vec![Action::AdminAction(AdminAction::SiteReplicationResyncAction)],
            AdminResourceScope::bucket_object("", ""),
        )
        .await?;
        let (peer, mut status) = read_site_resync_status(id).await?;
        check_context(&req, &app)?;
        if !valid_id(&peer) {
            return Err(s3_error!(ServiceUnavailable));
        }
        sort_manifest(&mut status)?;
        let manifest = manifest_id(app.object_store().id, &peer, &status)?;
        let scope = PageScope::new(&req, "GetSiteResync", &manifest)?;
        let offset = scope.decode::<usize>(query.page_token.as_deref())?.unwrap_or_default();
        let (mut response, next) = page(&peer, &status, &manifest, offset, size)?;
        if let Some(next) = next {
            response["nextPageToken"] = json!(scope.encode(&next)?);
        }
        owned_json_response(StatusCode::OK, &response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn fixture() -> SRResyncOpStatus {
        let mut status = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../contracts/golden/site_replication_resync.json"
        )))
        .expect("decode the v3 resync response");
        sort_manifest(&mut status).expect("unique manifest");
        status
    }

    #[test]
    fn golden_v5_site_replication_resync() {
        let status = fixture();
        let manifest = manifest_id(Uuid::from_u128(7), "site-b", &status).unwrap();
        let (result, next) = page("site-b", &status, &manifest, 0, 50).unwrap();
        assert_eq!(next, None);
        assert_eq!(result["progress"]["completed"], "0");
        assert_eq!(result["progress"]["state"], "RUNNING");
        assert_eq!(result["buckets"][0]["state"], "FAILED");
        assert_eq!(result["buckets"][0]["failedBytes"], "4096");
        assert!(!result.to_string().contains("SlowDown"));
        assert!(!result.to_string().contains("arn:"));
        super::super::assert_v5_golden("site_replication_resync.json", &result);
    }

    #[test]
    fn resync_pages_keep_aggregate_counts_across_page_sizes_and_progress_changes() {
        let mut status = fixture();
        let manifest = |row: &SRResyncOpStatus| manifest_id(Uuid::from_u128(7), "site-b", row).unwrap();
        let generation = manifest(&status);
        let (first, next) = page("site-b", &status, &generation, 0, 1).unwrap();
        assert_eq!(first["buckets"][0]["bucket"], "failed-bucket");
        status.buckets[1].replicated_bytes = u64::MAX;
        assert_eq!(generation, manifest(&status));
        let (last, next) = page("site-b", &status, &generation, next.unwrap(), 500).unwrap();
        assert!(next.is_none());
        assert_eq!(last["buckets"][0]["bucket"], "pending-bucket");
        assert_eq!(last["buckets"][0]["replicatedBytes"], u64::MAX.to_string());
        assert_eq!(last["buckets"][1]["bucket"], "running-bucket");
        assert_eq!(first["failedBuckets"], last["failedBuckets"]);
        assert_eq!(first["etag"], last["etag"]);
        status.state = "canceling".into();
        let (canceling, _) = page("site-b", &status, &generation, 0, 1).unwrap();
        assert_ne!(first["etag"], canceling["etag"]);
        assert_eq!(first["progress"]["total"], "3");
        assert!(page("site-b", &status, &generation, 3, 50).is_err());
        status.generation += 1;
        assert_ne!(generation, manifest(&status));
        status.generation -= 1;
        status.buckets[1].target_arn.push('x');
        assert_ne!(generation, manifest(&status));
        status.buckets.push(status.buckets[0].clone());
        assert!(sort_manifest(&mut status).is_err());
    }

    #[test]
    fn resync_queries_reject_duplicates_invalid_lengths_and_unknown_selectors() {
        for raw in [
            "pageSize=1&pageSize=2",
            "pageToken=x&pageToken=y",
            "peer=other",
            "pageToken=%XX",
        ] {
            assert!(parse_query::<Query>(Some(raw)).is_err());
        }
        assert_eq!(page_size(Some("0")).unwrap(), 50);
        assert_eq!(page_size(Some("501")).unwrap(), 500);
        assert!(page_size(Some("-1")).is_err());
    }

    proptest! {
        #[test]
        fn resync_resource_ids_preserve_one_unambiguous_segment(raw in ".{0,280}") {
            if let Ok(id) = resource_id(&raw) {
                prop_assert_eq!(id, raw.as_str());
                prop_assert!(id.len() <= 255);
                prop_assert!(valid_id(id));
                prop_assert!(!id.contains(['%', '?', '#', ':']));
            }
        }
    }
}
