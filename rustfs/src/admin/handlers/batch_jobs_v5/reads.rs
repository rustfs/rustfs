// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Reads observe the durable intent, never a peer's stale cache or the latest
//! run of a replacement target. Neither lookups nor listing activate workers.

use super::*;
use crate::admin::handlers::operation_claims_v5::list_operation_ids;
use crate::admin::handlers::pagination_v5::{PageScope, page_size};
use replication::{BucketReplicationResyncStatus, ResyncStatusType, TargetReplicationResyncStatus};

pub(in crate::admin::handlers) struct GetBatchJobV5Handler;
pub(in crate::admin::handlers) struct GetBatchJobStatusV5Handler;
pub(in crate::admin::handlers) struct ListBatchJobsV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ListQuery {
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Default, Serialize, Deserialize)]
struct Cursor {
    after: Option<Uuid>,
    continuation: Option<String>,
}

pub(super) fn filter(raw: Option<&str>) -> S3Result<Option<&str>> {
    let Some(raw) = raw else { return Ok(None) };
    let mut kind = false;
    let mut state = None;
    for term in raw.split(" AND ") {
        let (key, value) = term.split_once('=').ok_or_else(invalid)?;
        let value = value
            .trim()
            .strip_prefix('"')
            .and_then(|v| v.strip_suffix('"'))
            .ok_or_else(invalid)?;
        match (key.trim(), value) {
            ("kind", "REPLICATE") if !kind => kind = true,
            ("state", "PENDING" | "RUNNING" | "COMPLETED" | "CANCELED" | "FAILED" | "UNKNOWN") if state.is_none() => {
                state = Some(value)
            }
            _ => return Err(invalid()),
        }
    }
    Ok(state)
}

fn state(target: Option<&TargetReplicationResyncStatus>) -> &'static str {
    match target.map(|t| t.resync_status) {
        Some(ResyncStatusType::ResyncPending) => "PENDING",
        Some(ResyncStatusType::ResyncStarted) => "RUNNING",
        Some(ResyncStatusType::ResyncCompleted) => "COMPLETED",
        Some(ResyncStatusType::ResyncCanceled) => "CANCELED",
        Some(ResyncStatusType::ResyncFailed) => "FAILED",
        Some(ResyncStatusType::NoResync) | None => "UNKNOWN",
    }
}

pub(super) fn progress(target: Option<&TargetReplicationResyncStatus>) -> S3Result<Value> {
    let mut value = json!({"state": state(target)});
    if let Some(target) = target {
        if let Ok(done) = u64::try_from(target.replicated_count) {
            value["completed"] = json!(done.to_string());
        }
        if let Some(when) = target.last_update {
            value["updateTime"] = json!(
                when.format(&time::format_description::well_known::Rfc3339)
                    .map_err(|_| unavailable())?
            );
        }
        if target.failed_count > 0 || target.error.is_some() || target.resync_status == ResyncStatusType::ResyncFailed {
            value["lastError"] = json!({"field":"specification.targetArn","reason":"REPLICATION_FAILED"});
        }
    }
    Ok(value)
}

impl Job {
    pub(super) fn view(&self, state: &str) -> S3Result<Value> {
        let name = if state == "VALIDATED" {
            "batchJobs/-".into()
        } else {
            format!("batchJobs/{}", self.id)
        };
        Ok(json!({"name": name, "kind":"REPLICATE", "state":state, "specification":self.specification, "etag":self.etag()?}))
    }

    pub(super) fn matching(&self, mut status: BucketReplicationResyncStatus) -> Option<TargetReplicationResyncStatus> {
        status.targets_map.remove(&self.specification.target_arn).filter(|t| {
            t.resync_id == self.reset_id()
                && t.resync_before_date == Some(self.cutoff)
                && t.bucket == self.specification.bucket
                && self.started.is_none_or(|started| t.start_time == Some(started))
        })
    }

    pub(super) async fn target(&self, store: &Arc<ECStore>) -> S3Result<Option<TargetReplicationResyncStatus>> {
        let bucket = &self.specification.bucket;
        let pool = current_replication_pool_handle().ok_or_else(unavailable)?;
        let snapshot = metadata_sys::BucketSettingsSnapshot::read(store.clone(), bucket)
            .await
            .map_err(|_| unavailable())?;
        if !snapshot
            .metadata()
            .is_some_and(|row| row.bucket_incarnation_id == self.incarnation)
        {
            return Ok(None);
        }
        let status = pool
            .read_durable_bucket_resync_status(bucket)
            .await
            .map_err(|_| unavailable())?;
        if let Some(current) = self.matching(status) {
            return Ok(Some(current));
        }
        let opts = replication::resync_opts(bucket, self.specification.target_arn.clone(), &self.reset_id(), Some(self.cutoff));
        let prior = pool.read_batch_result(&opts).await.map_err(|_| unavailable())?;
        Ok(self.matching(prior))
    }

    pub(super) async fn summary(&self, store: &Arc<ECStore>) -> S3Result<Value> {
        self.view(state(self.target(store).await?.as_ref()))
    }
}

async fn detail(mut req: AdminRequest, params: Params<'_, '_>, status: bool) -> S3Result<AdminResponse> {
    let method = if status { "GetBatchJobStatus" } else { "GetBatchJob" };
    let scope = authorize(&mut req, AdminAction::DescribeBatchJobAction, method).await?;
    if !req.body_is_known_empty() || req.uri().query().is_some_and(|q| !q.is_empty()) {
        return Err(invalid());
    }
    let job = scope.lookup(job_id(params)?).await?;
    let target = job.target(&scope.store).await?;
    let value = if status {
        progress(target.as_ref())?
    } else {
        job.view(state(target.as_ref()))?
    };
    owned_json_response(StatusCode::OK, &value)
}

#[async_trait::async_trait]
impl Operation for GetBatchJobV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        detail(req, params, false).await
    }
}

#[async_trait::async_trait]
impl Operation for GetBatchJobStatusV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        detail(req, params, true).await
    }
}

#[async_trait::async_trait]
impl Operation for ListBatchJobsV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let scope = authorize(&mut req, AdminAction::ListBatchJobsAction, "ListBatchJobs").await?;
        if !req.body_is_known_empty() {
            return Err(invalid());
        }
        let query: ListQuery = parse_query(req.uri().query())?;
        let selected = filter(query.filter.as_deref())?;
        let limit = page_size(query.page_size.as_deref())?;
        let pages = PageScope::new(&req, "ListBatchJobs", &(&scope.caller, &query.filter))?;
        let cursor: Cursor = pages.decode(query.page_token.as_deref())?.unwrap_or_default();
        let (ids, continuation) = list_operation_ids(scope.store.clone(), scope.prefix(), cursor.after, cursor.continuation)
            .await
            .map_err(|_| unavailable())?;
        let mut rows = Vec::new();
        let mut next = continuation.map(|continuation| Cursor {
            after: None,
            continuation: Some(continuation),
        });
        // A sparse filter still reads at most one physical page per call.
        for (index, &id) in ids.iter().enumerate() {
            let job = match scope.lookup(id).await {
                Err(e) if e.code() == &S3ErrorCode::NoSuchKey => continue,
                result => result?,
            };
            let row = job.summary(&scope.store).await?;
            if selected.is_some_and(|s| row["state"] != s) {
                continue;
            }
            rows.push(row);
            if rows.len() == limit {
                if index + 1 < ids.len() {
                    next = Some(Cursor {
                        after: Some(id),
                        continuation: None,
                    });
                }
                break;
            }
        }
        let mut value = json!({"batchJobs":rows});
        if let Some(next) = next {
            value["nextPageToken"] = json!(pages.encode(&next)?);
        }
        owned_json_response(StatusCode::OK, &value)
    }
}
