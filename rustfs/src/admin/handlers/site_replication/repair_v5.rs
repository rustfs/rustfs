// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Scoped repairs use the same preflight, peer transport and durable checkpoints
//! as existing repairs. Keep selection and caller attribution out of v3 history.

use super::{
    AdminAction, AdminRequest, AdminResponse, Operation, Params, S3Error, S3Result, app_context_from_envelope,
    current_deployment_id, current_token_signing_key, load_site_replication_state, owned_json_response,
    reads_v5::{render_operation, site_rows},
    reject_site_replicator_on_public_admin, validate_site_replication_admin_request,
};
use crate::admin::handlers::{
    admin_v5::{deployment_methods, read_json_body},
    bucket_settings_v5::present_value,
    operation_claims_v5::{TERMINAL_RETENTION, caller_digest, credential_digest},
    site_resync_v5::{check_context, resource_id},
    upload_v5::{request_id, request_id_reused},
};
use crate::admin::storage_api::bucket::{metadata::BucketMetadata, utils::check_valid_bucket_name_strict};
use crate::site_replication::HOST;
use crate::storage::storage_api::{ECStore, ecstore_error::Error as StorageError, read_config};
use http::StatusCode;
use rustfs_s3_types::s3_error;
use rustfs_site_replication::{
    SITE_REPLICATION_SCOPED_REPAIR_PATH, ScopedRepairAdmission, SiteRepairBinding, SiteRepairSelection,
    SiteReplicationRepairExecutionRequest, SiteReplicationRepairOperation, SiteReplicationRepairState,
    execute_site_repair_selection, read_scoped_repair_state, selected_site_repair_plan,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, sync::Arc};
use time::OffsetDateTime;
use uuid::Uuid;

#[cfg(test)]
mod tests;

pub(crate) struct RepairSiteReplicationV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    sites: Vec<String>,
    #[serde(default, deserialize_with = "present_value")]
    buckets: Option<Vec<String>>,
    validate_only: bool,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

impl Request {
    fn prepare(self, deployment: Uuid, owner: [u8; 32]) -> S3Result<SiteRepairSelection> {
        if self.sites.is_empty() || self.buckets.as_ref().is_some_and(Vec::is_empty) {
            return Err(s3_error!(InvalidArgument));
        }
        let mut sites = BTreeSet::new();
        for name in self.sites {
            let id = resource_id(name.strip_prefix("replicationSites/").unwrap_or(&name))?;
            if id == deployment.to_string() || !sites.insert(id.to_owned()) {
                return Err(s3_error!(InvalidArgument));
            }
        }
        let mut buckets = self.buckets.as_ref().map(|_| BTreeSet::new());
        if let (Some(names), Some(selected)) = (self.buckets, &mut buckets) {
            for name in names {
                let id = name.strip_prefix("buckets/").unwrap_or(&name);
                if check_valid_bucket_name_strict(id).is_err() || BucketMetadata::is_canonical_vector_storage_bucket_id(id) {
                    return Err(s3_error!(InvalidBucketName));
                }
                if !selected.insert(id.to_owned()) {
                    return Err(s3_error!(InvalidArgument));
                }
            }
        }
        let canonical = serde_json::to_vec(&(&sites, &buckets, self.validate_only)).map_err(|_| unavailable())?;
        Ok(SiteRepairSelection {
            binding: SiteRepairBinding {
                deployment,
                owner,
                request_id: request_id(self.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4),
                digest: Sha256::digest(canonical).into(),
                bucket_scoped: buckets.is_some(),
            },
            sites,
            buckets,
        })
    }
}

fn belongs(
    id: &str,
    operation: &SiteReplicationRepairOperation,
    deployment: Uuid,
    owner: &[u8; 32],
    now: OffsetDateTime,
) -> bool {
    operation.binding.as_ref().is_some_and(|binding| {
        binding.deployment == deployment
            && &binding.owner == owner
            && id == operation.operation_id
            && binding.operation_id().to_string() == id
            && operation.completed_at.is_none_or(|end| now - end < TERMINAL_RETENTION)
    })
}

pub(super) async fn owned_ledger(req: &AdminRequest, deployment: Uuid) -> S3Result<SiteReplicationRepairState> {
    let owner = caller_digest(req)?;
    let mut ledger = read_scoped_repair_state(&HOST).await?;
    let now = OffsetDateTime::now_utc();
    ledger.operations.retain(|id, op| belongs(id, op, deployment, &owner, now));
    Ok(ledger)
}

async fn authorize(req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<[u8; 32]> {
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    check_context(req, &app)?;
    if store.id.is_nil() || !Arc::ptr_eq(&app.object_store(), store) || current_deployment_id() != Some(store.id.to_string()) {
        return Err(unavailable());
    }
    let cred = validate_site_replication_admin_request(req, AdminAction::SiteReplicationOperationAction).await?;
    reject_site_replicator_on_public_admin(&cred)?;
    Ok(credential_digest(&cred))
}

async fn reauthorize(req: &AdminRequest, store: &Arc<ECStore>, owner: [u8; 32]) -> S3Result<()> {
    if authorize(req, store).await? != owner {
        return Err(s3_error!(AccessDenied));
    }
    Ok(())
}

fn replay<'a>(
    ledger: &'a SiteReplicationRepairState,
    binding: &SiteRepairBinding,
) -> S3Result<Option<&'a SiteReplicationRepairOperation>> {
    let id = binding.operation_id().to_string();
    let Some(op) = ledger.operations.get(&id) else { return Ok(None) };
    if op.binding.as_ref() != Some(binding) || op.operation_id != id {
        return Err(request_id_reused());
    }
    if !belongs(&id, op, binding.deployment, &binding.owner, OffsetDateTime::now_utc()) {
        return Err(s3_error!(PreconditionFailed));
    }
    Ok(Some(op))
}

async fn submit(req: Arc<AdminRequest>, store: Arc<ECStore>, selection: SiteRepairSelection, preview: bool) -> S3Result<Value> {
    let binding = selection.binding.clone();
    let id = binding.operation_id().to_string();
    let ledger = read_scoped_repair_state(&HOST).await?;
    if let Some(previous) = replay(&ledger, &binding)?
        && previous.status == "success"
    {
        return render_operation(previous);
    }
    if !deployment_methods(&req, &store).await.contains(&"RepairSiteReplication") {
        return Err(unavailable());
    }
    let state = load_site_replication_state().await?;
    let local = state
        .peers
        .get(&store.id.to_string())
        .ok_or_else(|| s3_error!(InvalidRequest))?
        .clone();
    let signing_key = current_token_signing_key().ok_or_else(unavailable)?;
    if preview {
        let (_, sites) = selected_site_repair_plan(&HOST, &state, &local, &selection, signing_key.as_bytes()).await?;
        let operation = SiteReplicationRepairOperation {
            sites,
            ..Default::default()
        };
        return Ok(json!({
            "name":format!("operations/validate-site-replication-{id}"),"done":true,
            "metadata":{"state":"SUCCEEDED","target":"siteReplication/repairStatus","cancelable":false,"resultsAvailable":false},
            "response":{"completed":"0","failed":"0","sites":site_rows(&operation,true)?}
        }));
    }
    let owner = binding.owner;
    let admission = ScopedRepairAdmission {
        selection,
        authorize: Box::pin(async move { reauthorize(&req, &store, owner).await }),
    };
    // A closed response socket cannot own the admitted repair's lifetime.
    let outcome = tokio::spawn(execute_site_repair_selection(
        &HOST,
        SiteReplicationRepairExecutionRequest {
            local_peer: local,
            operation_id: id,
            signing_key,
            preflight_token: String::new(),
        },
        Some(admission),
    ))
    .await
    .map_err(|_| unavailable())?;
    // A simultaneous request may have claimed the ID while this one waited.
    // Compare the durable digest again before translating an execution error.
    let ledger = read_scoped_repair_state(&HOST).await?;
    let operation = replay(&ledger, &binding)?;
    match (outcome, operation) {
        (Ok(_), Some(op)) => render_operation(op),
        (Err(error), Some(op))
            if error.code() == &rustfs_s3_types::S3ErrorCode::ClientTokenConflict
                && matches!(op.status.as_str(), "running" | "success") =>
        {
            render_operation(op)
        }
        (Err(error), _) => Err(error),
        _ => Err(unavailable()),
    }
}

#[async_trait::async_trait]
impl Operation for RepairSiteReplicationV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = app_context_from_envelope(req.envelope())
            .ok_or_else(unavailable)?
            .object_store();
        let owner = authorize(&req, &store).await?;
        let body: Request = read_json_body(&mut req).await?;
        let preview = body.validate_only;
        let selection = body.prepare(store.id, owner)?;
        let req = Arc::new(req);
        let operation = submit(req.clone(), store.clone(), selection, preview).await?;
        reauthorize(&req, &store, owner).await?;
        owned_json_response(StatusCode::OK, &operation)
    }
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    let owner = caller_digest(req)?;
    let ledger = owned_ledger(req, store.id).await?;
    let Some(op) = ledger.operations.get(&id.to_string()) else { return Ok(None) };
    if admitted_by.is_some_and(|cutoff| op.created_at.is_none_or(|time| time > cutoff)) {
        return Ok(None);
    }
    reauthorize(req, store, owner).await?;
    render_operation(op).map(Some)
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    owner: &[u8; 32],
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    if continuation.is_some() || store.id.is_nil() {
        return Err(StorageError::other("invalid site repair list context"));
    }
    let ledger: SiteReplicationRepairState = match read_config(store.clone(), SITE_REPLICATION_SCOPED_REPAIR_PATH).await {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|_| StorageError::other("invalid site repair history"))?,
        Err(StorageError::ConfigNotFound) => return Ok((Vec::new(), None)),
        Err(error) => return Err(error),
    };
    let now = OffsetDateTime::now_utc();
    let ids = ledger
        .operations
        .iter()
        .filter(|(id, op)| belongs(id, op, store.id, owner, now))
        .filter_map(|(id, _)| Uuid::try_parse(id).ok())
        .filter(|id| after.is_none_or(|cursor| *id > cursor))
        .collect();
    Ok((ids, None))
}
