// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The rebalance run ID and its initial progress are one commit in rebalance.bin.
//! Start has a single target and no parameters other than the optional request ID.
use super::RebalanceStart;
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::handlers::{
    admin_v5::{deployment_methods, read_limited_json_body},
    operation_cancel_v5::managed_operation,
    operation_claims_v5::{TERMINAL_RETENTION, credential_digest, list_operation_ids},
    pool_inventory_v5::inventory,
    pool_operations_v5::{current_rebalance_view, rebalance_view},
    supervise_admin_mutation,
    upload_v5::{canonical_id, request_id},
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope, object_store_from_envelope};
use crate::admin::storage_api::rebalance::RebalanceMeta;
use crate::admin::utils::owned_json_response;
use crate::storage::storage_api::{ECStore, ecstore_error::Error as StorageError};
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use time::OffsetDateTime;
use tokio::time::timeout;
use uuid::Uuid;

pub(in crate::admin::handlers) struct StartRebalanceV5Handler;
const READ_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    #[serde(default, deserialize_with = "supplied")]
    request_id: Option<String>,
}

fn supplied<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

impl Request {
    fn run_id(&self, deployment: Uuid, owner: [u8; 32]) -> S3Result<Uuid> {
        let Some(request) = request_id(self.request_id.as_deref())? else { return Ok(Uuid::new_v4()) };
        let mut hash = Sha256::new();
        hash.update(b"rustfs.admin.v5.StartRebalance.v1\0");
        hash.update(deployment.as_bytes());
        hash.update(owner);
        hash.update(request.as_bytes());
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&hash.finalize()[..16]);
        Ok(uuid::Builder::from_random_bytes(bytes).into_uuid())
    }
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}
fn not_found() -> S3Error {
    s3_error!(NoSuchKey, "operation not found")
}

async fn authorize(req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<[u8; 32]> {
    let credential = authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        vec![Action::AdminAction(AdminAction::RebalanceAdminAction)],
        AdminResourceScope::bucket_object("", ""),
    )
    .await?;
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    if store.id.is_nil()
        || !Arc::ptr_eq(&app.object_store(), store)
        || !Arc::ptr_eq(&object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?, store)
    {
        return Err(unavailable());
    }
    Ok(credential_digest(&credential))
}

fn render(id: Uuid, mut view: Value, current: bool) -> S3Result<Value> {
    let name = format!("operations/rebalance-{id}");
    if view["operation"].as_str() != Some(name.as_str()) {
        return Err(unavailable());
    }
    let pending = view["pendingTerminalReload"].as_bool().ok_or_else(unavailable)?;
    let (state, cancelable) = match view["state"].as_str() {
        Some("STOPPING") => ("STOPPING", false),
        _ if pending => ("UNKNOWN", false),
        Some("RUNNING") if current => ("RUNNING", true),
        Some("STOPPED") => ("CANCELLED", false),
        Some("COMPLETED") => ("SUCCEEDED", false),
        Some("FAILED") => ("FAILED", false),
        _ => ("UNKNOWN", false),
    };
    let pools = if state == "SUCCEEDED" {
        view["pools"].clone()
    } else {
        view["pools"].take()
    };
    let mut result = managed_operation(&name, "rebalance", view, state, cancelable);
    result["metadata"]["pools"] = pools;
    result["metadata"]["pendingTerminalReload"] = pending.into();
    Ok(result)
}

pub(in crate::admin::handlers) async fn snapshot(store: &ECStore, after_control: bool) -> S3Result<Option<RebalanceMeta>> {
    bounded_snapshot(after_control, || RebalanceMeta::read_admin_snapshot(store)).await
}

async fn bounded_snapshot<F>(after_control: bool, mut read: impl FnMut() -> F) -> S3Result<Option<RebalanceMeta>>
where
    F: std::future::Future<Output = Result<Option<RebalanceMeta>, StorageError>>,
{
    timeout(READ_TIMEOUT, async {
        match read().await {
            // Activation and worker shutdown can advance the status fence
            // during the read. Retry just that read within the original budget.
            Err(StorageError::SlowDown) if after_control => {
                tokio::time::sleep(Duration::from_millis(50)).await;
                read().await
            }
            result => result,
        }
    })
    .await
    .map_err(|_| unavailable())?
    .map_err(|_| unavailable())
}

fn admitted(meta: &RebalanceMeta, cutoff: Option<OffsetDateTime>) -> bool {
    let started = meta
        .pool_stats
        .iter()
        .filter_map(|stat| stat.info.start_time)
        .min()
        .or(meta.stopped_at);
    cutoff.is_none_or(|limit| started.is_none_or(|at| at <= limit))
}

async fn lookup(
    app: &AppContext,
    live: Option<&RebalanceMeta>,
    id: Uuid,
    cutoff: Option<OffsetDateTime>,
    replay: bool,
) -> S3Result<Option<Value>> {
    if let Some(meta) = live.filter(|meta| meta.id == id.to_string()) {
        if !admitted(meta, cutoff) {
            return Ok(None);
        }
        let view = current_rebalance_view(app, &inventory(app, false).await?.names, meta)?;
        return render(id, view, true).map(Some);
    }
    let store = app.object_store();
    let Some((meta, retired)) = timeout(READ_TIMEOUT, RebalanceMeta::read_admin_history(&store, id))
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())?
    else {
        return Ok(None);
    };
    if OffsetDateTime::now_utc() - retired >= TERMINAL_RETENTION {
        // Expiry drops visibility, never the fence against reusing this ID.
        return if replay { Err(not_found()) } else { Ok(None) };
    }
    if !admitted(&meta, cutoff) {
        return Ok(None);
    }
    render(id, rebalance_view(store.id, &[], &meta, false)?, false).map(Some)
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    authorize(req, store).await?;
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    lookup(&app, snapshot(store, false).await?.as_ref(), id, admitted_by, false).await
}

pub(in crate::admin::handlers) async fn operation(req: &AdminRequest, store: &Arc<ECStore>, id: Uuid) -> S3Result<Value> {
    visible(req, store, id, None).await?.ok_or_else(not_found)
}

fn merge_page(
    mut ids: Vec<Uuid>,
    more: bool,
    after: Option<Uuid>,
    current: Option<Uuid>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    let end = if more {
        Some(*ids.last().ok_or(StorageError::CorruptedFormat)?)
    } else {
        None
    };
    if let Some(id) = current.filter(|id| after.is_none_or(|start| *id > start) && end.is_none_or(|limit| *id <= limit))
        && let Err(index) = ids.binary_search(&id)
    {
        ids.insert(index, id);
    }
    Ok((ids, end.map(|last| last.to_string())))
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    _owner: &[u8; 32],
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    let start = match continuation {
        Some(cursor) => Some(
            canonical_id(&cursor)
                .filter(|id| after.is_none_or(|prior| *id > prior))
                .ok_or(StorageError::CorruptedFormat)?,
        ),
        None => after,
    };
    // Read the live ID first. If it is replaced during listing, the archive
    // can contain the same generation; merge it once in UUID order.
    let current = RebalanceMeta::read_admin_snapshot(&store)
        .await?
        .and_then(|meta| canonical_id(&meta.id));
    let prefix = RebalanceMeta::admin_history_prefix(store.id);
    let (ids, next) = list_operation_ids(store, prefix, start, None).await?;
    merge_page(ids, next.is_some(), start, current)
}

async fn submit(req: AdminRequest, store: Arc<ECStore>, owner: [u8; 32], id: Uuid) -> S3Result<Value> {
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    let before = snapshot(&store, false).await?;
    if let Some(original) = lookup(&app, before.as_ref(), id, None, true).await? {
        return Ok(original);
    }
    if authorize(&req, &store).await? != owner {
        return Err(s3_error!(AccessDenied));
    }
    let started = RebalanceStart::activate(&req, Some((id, before.map(|run| run.id)))).await;
    // Activation may have durably published the run even if a subsequent
    // propagation failed. Its real rollback state wins over the HTTP error.
    if authorize(&req, &store).await? != owner {
        return Err(s3_error!(AccessDenied));
    }
    let observed = async {
        let after = snapshot(&store, true).await?;
        lookup(&app, after.as_ref(), id, None, true).await
    }
    .await;
    reconcile_start(started, observed)
}

fn reconcile_start(started: S3Result<String>, observed: S3Result<Option<Value>>) -> S3Result<Value> {
    match (started, observed) {
        (_, Ok(Some(operation))) => Ok(operation),
        (Err(rejected), Err(read))
            if rejected.code() == &S3ErrorCode::OperationAborted && read.code() == &S3ErrorCode::ServiceUnavailable =>
        {
            Err(rejected)
        }
        (_, Err(error)) | (Err(error), Ok(None)) => Err(error),
        (Ok(_), Ok(None)) => Err(unavailable()),
    }
}

#[async_trait::async_trait]
impl Operation for StartRebalanceV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.method() != Method::POST {
            return Err(s3_error!(MethodNotAllowed));
        }
        if req.uri().query().is_some() {
            return Err(s3_error!(InvalidArgument));
        }
        let store = object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        let owner = authorize(&req, &store).await?;
        if !deployment_methods(&req, &store).await.contains(&"StartRebalance") {
            return Err(unavailable());
        }
        let id = read_limited_json_body::<Request>(&mut req, 16 * 1024)
            .await?
            .run_id(store.id, owner)?;
        let operation = supervise_admin_mutation("start rebalance", submit(req, store, owner, id)).await?;
        owned_json_response(StatusCode::OK, &operation)
    }
}

#[cfg(test)]
mod tests;
