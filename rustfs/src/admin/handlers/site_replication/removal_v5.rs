// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Ordinary removal always includes the departing site. A preview binds the
//! exact protocol, caller and topology before any site starts cleanup.

use super::{
    AdminAction, AdminRequest, AdminResponse, Operation, Params, S3Error, S3ErrorCode, S3Result, SITE_REPLICATION_BUCKET_OP_LOCK,
    SITE_REPLICATOR_SERVICE_ACCOUNT, SiteRemovalPlan, SiteReplicationLifecycleGuard, SiteReplicationState,
    acquire_bucket_mutation_fence, admin_endpoint, admit_site_removal, app_context_from_envelope, current_deployment_id,
    current_token_signing_key, health_v5, load_site_replication_state, owned_json_response, pending_endpoint_refresh,
    reads_v5::removal_capabilities,
    reject_site_replicator_on_public_admin,
    removal::{drive_site_removal_v2_locked, with_removal_admission},
    site_removal_preflight_token, validate_site_replication_admin_request, with_site_replication_state_transaction,
};
use crate::admin::handlers::{
    admin_v5::{deployment_methods, etag_mismatch, read_json_body, valid_etag},
    bucket_settings_v5::present_value,
    operation_claims_v5::{TERMINAL_RETENTION, caller_digest, credential_digest},
    site_resync_v5::{check_context, resource_id},
    upload_v5::{canonical_id, request_id, request_id_reused},
};
use crate::storage::storage_api::{ECStore, ecstore_error::Error as StorageError, read_config};
use http::StatusCode;
use rustfs_s3_types::s3_error;
use rustfs_site_replication::{
    OrdinaryRemovalReceipt, SITE_REPLICATION_STATE_PATH, parse_site_replication_state, plan_ordinary_site_removal,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, sync::Arc};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

#[cfg(test)]
mod tests;

pub(crate) struct RemoveReplicationSitesV5Handler;
const PREFIX: &str = "remove-replication-sites-";
const PROTOCOL: &str = "DURABLE_ALL_PEERS_V2";
const MAX_RECEIPTS: usize = 32;

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

pub(super) async fn participant_ready(store: &Arc<ECStore>, state: &SiteReplicationState) -> bool {
    !store.id.is_nil()
        && current_deployment_id() == Some(store.id.to_string())
        && state.enabled()
        && state.peers.contains_key(&store.id.to_string())
        && !state.removal_pending()
        && state.pending_rotation.is_none()
        && pending_endpoint_refresh(state).is_none()
        && admin_endpoint::registered_peers()
            .await
            .is_ok_and(|peers| health_v5::topology(state, &peers).is_ok())
}

pub(super) fn validate_participant(access: &str, expected: Option<&str>, local: Option<&str>) -> S3Result<()> {
    if access != SITE_REPLICATOR_SERVICE_ACCOUNT {
        return Err(s3_error!(AccessDenied));
    }
    if local.is_none_or(str::is_empty) || expected != local {
        return Err(s3_error!(PreconditionFailed));
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    sites: Vec<String>,
    etag: String,
    validate_only: bool,
    #[serde(default, deserialize_with = "present_value")]
    plan_id: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

struct Command {
    sites: BTreeSet<String>,
    etag: String,
    plan_id: Option<String>,
    owner: [u8; 32],
    id: Uuid,
    digest: [u8; 32],
}

impl Request {
    fn prepare(self, deployment: Uuid, owner: [u8; 32]) -> S3Result<Command> {
        if !valid_etag(&self.etag)
            || self.sites.is_empty()
            || self.validate_only == self.plan_id.is_some()
            || self
                .plan_id
                .as_ref()
                .is_some_and(|s| s.len() != 43 || !s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')))
        {
            return Err(s3_error!(InvalidArgument));
        }
        let mut sites = BTreeSet::new();
        let local = deployment.to_string();
        for name in self.sites {
            let id = resource_id(name.strip_prefix("replicationSites/").unwrap_or(&name))?;
            if id == local || !sites.insert(id.to_owned()) {
                return Err(s3_error!(InvalidArgument));
            }
        }
        let payload = serde_json::to_vec(&(&sites, &self.etag, &self.plan_id, PROTOCOL)).map_err(|_| unavailable())?;
        Ok(Command {
            sites,
            etag: self.etag,
            plan_id: self.plan_id,
            owner,
            id: request_id(self.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4),
            digest: Sha256::digest(payload).into(),
        })
    }
}

fn confirmation(plan: &SiteRemovalPlan, signing_key: &str, owner: &[u8; 32], etag: &str) -> S3Result<String> {
    if signing_key.is_empty() {
        return Err(unavailable());
    }
    let key = Sha256::new()
        .chain_update(b"rustfs:ordinary-site-removal:v1\0")
        .chain_update(signing_key.as_bytes())
        .chain_update(owner)
        .chain_update(etag.as_bytes())
        .finalize();
    site_removal_preflight_token(plan, &key)
}

fn expired(receipt: &OrdinaryRemovalReceipt, now: OffsetDateTime) -> bool {
    receipt.completed_at.is_some_and(|end| now - end >= TERMINAL_RETENTION)
}

fn find<'a>(
    state: &'a SiteReplicationState,
    deployment: Uuid,
    owner: &[u8; 32],
    id: Uuid,
) -> Option<(&'a str, &'a OrdinaryRemovalReceipt)> {
    state
        .ordinary_removals
        .iter()
        .find(|(_, r)| r.deployment == deployment && r.owner == *owner && r.request_id == id)
        .map(|(key, r)| (key.as_str(), r))
}

impl Command {
    fn existing<'a>(
        &self,
        state: &'a SiteReplicationState,
        deployment: Uuid,
    ) -> S3Result<Option<(&'a str, &'a OrdinaryRemovalReceipt)>> {
        let Some((key, r)) = find(state, deployment, &self.owner, self.id) else { return Ok(None) };
        if self.digest != r.digest {
            return Err(request_id_reused());
        }
        if expired(r, OffsetDateTime::now_utc()) {
            return Err(s3_error!(PreconditionFailed));
        }
        Ok(Some((key, r)))
    }

    fn plan(&self, state: &SiteReplicationState, deployment: Uuid, view: &Value) -> S3Result<SiteRemovalPlan> {
        if view["etag"] != self.etag {
            return Err(etag_mismatch());
        }
        if self.sites.iter().any(|id| !state.peers.contains_key(id)) {
            return Err(s3_error!(NoSuchResource));
        }
        plan_ordinary_site_removal(state, &deployment.to_string(), self.sites.clone())
    }

    fn bind(&self, state: &mut SiteReplicationState, plan: SiteRemovalPlan, deployment: Uuid, token: &str) -> S3Result<String> {
        if self
            .plan_id
            .as_ref()
            .is_none_or(|provided| !crate::auth::constant_time_eq(provided, token))
        {
            return Err(s3_error!(PreconditionFailed));
        }
        let now = OffsetDateTime::now_utc();
        state.ordinary_removals.retain(|_, r| !expired(r, now));
        if state.ordinary_removals.len() >= MAX_RECEIPTS || state.ordinary_removals.contains_key(&plan.id) {
            return Err(unavailable());
        }
        let key = plan.id.clone();
        admit_site_removal(state, plan, &deployment.to_string(), true)?;
        state.ordinary_removals.insert(
            key.clone(),
            OrdinaryRemovalReceipt {
                deployment,
                owner: self.owner,
                request_id: self.id,
                digest: self.digest,
                admitted_at: now,
                completed_at: None,
                response: Value::Null,
            },
        );
        Ok(key)
    }
}

async fn authorize(req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<[u8; 32]> {
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    check_context(req, &app)?;
    if store.id.is_nil() || !Arc::ptr_eq(&app.object_store(), store) || current_deployment_id() != Some(store.id.to_string()) {
        return Err(unavailable());
    }
    let cred = validate_site_replication_admin_request(req, AdminAction::SiteReplicationRemoveAction).await?;
    reject_site_replicator_on_public_admin(&cred)?;
    Ok(credential_digest(&cred))
}

pub(super) fn project(mut response: Value, read: bool) -> Value {
    if !read {
        response["sites"] = json!([]);
        response["sitesStatus"] = json!({"state":"PERMISSION_DENIED"});
        if let Some(fields) = response.as_object_mut() {
            fields.remove("replicateIlmExpiry");
        }
    }
    response
}

pub(super) async fn can_read(req: &AdminRequest) -> S3Result<bool> {
    match validate_site_replication_admin_request(req, AdminAction::SiteReplicationInfoAction).await {
        Ok(_) => Ok(true),
        Err(error) if error.code() == &S3ErrorCode::AccessDenied => Ok(false),
        Err(error) => Err(error),
    }
}

fn render(state: &SiteReplicationState, key: &str, receipt: &OrdinaryRemovalReceipt, read: bool) -> S3Result<Value> {
    let done = receipt.completed_at.is_some();
    let phase = if done {
        "SUCCEEDED"
    } else if state
        .pending_remove_v2
        .as_ref()
        .is_some_and(|p| p.coordinator && p.plan.id == key)
    {
        "RUNNING"
    } else {
        "UNKNOWN"
    };
    let mut op = json!({
        "name":format!("operations/{PREFIX}{}",receipt.request_id),"done":done,
        "metadata":{"target":"siteReplication","state":phase,"resultsAvailable":false,"cancelable":false,
            "createTime":receipt.admitted_at.format(&Rfc3339).map_err(|_|unavailable())?}
    });
    if let Some(end) = receipt.completed_at {
        op["metadata"]["updateTime"] = json!(end.format(&Rfc3339).map_err(|_| unavailable())?);
        if receipt.response["name"] != "siteReplication" || receipt.response["removalProtocol"] != PROTOCOL {
            return Err(unavailable());
        }
        op["response"] = project(receipt.response.clone(), read);
    }
    Ok(op)
}

enum Admission {
    Preview(Value),
    Drive(String),
}

async fn admit(req: Arc<AdminRequest>, store: Arc<ECStore>, command: Command) -> S3Result<Admission> {
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    let state = load_site_replication_state().await?;
    if let Some((key, _)) = command.existing(&state, store.id)? {
        return Ok(Admission::Drive(key.to_owned()));
    }
    // Reject stale or unknown selections before contacting any remote site.
    // Recompute under the transaction lock after the network round trip.
    let initial = health_v5::topology(&state, &admin_endpoint::registered_peers().await?)?;
    let plan = command.plan(&state, store.id, &initial)?;
    let signing_key = current_token_signing_key().ok_or_else(unavailable)?;
    if let Some(provided) = &command.plan_id {
        let token = confirmation(&plan, &signing_key, &command.owner, &command.etag)?;
        if !crate::auth::constant_time_eq(provided, &token) {
            return Err(s3_error!(PreconditionFailed));
        }
    }
    // Probe every original participant before either accepting or confirming a
    // plan. An offline peer is never interpreted as an instruction to retire it.
    if removal_capabilities(&req, &app, "RemoveReplicationSites").await?["supported"] != true {
        return Err(unavailable());
    }
    // A preview changes no member, so a bucket change that is under way must not refuse it.
    let _bucket_mutations = match command.plan_id {
        Some(_) => Some(acquire_bucket_mutation_fence().await?),
        None => None,
    };
    let _bucket_guard = SITE_REPLICATION_BUCKET_OP_LOCK.write().await;
    with_site_replication_state_transaction(move |mut state| async move {
        if authorize(&req, &store).await? != command.owner {
            return Err(s3_error!(AccessDenied));
        }
        let endpoints = admin_endpoint::registered_peers().await?;
        let mut view = health_v5::topology(&state, &endpoints)?;
        let plan = command.plan(&state, store.id, &view)?;
        let token = confirmation(&plan, &signing_key, &command.owner, &command.etag)?;
        if command.plan_id.is_none() {
            view["planId"] = json!(token);
            view["removalProtocol"] = json!(PROTOCOL);
            return Ok((Admission::Preview(view), None));
        }
        let key = command.bind(&mut state, plan, store.id, &token)?;
        let mut result = health_v5::topology(&state, &endpoints)?;
        result["removalProtocol"] = json!(PROTOCOL);
        state.ordinary_removals.get_mut(&key).ok_or_else(unavailable)?.response = result;
        Ok((Admission::Drive(key), Some(state)))
    })
    .await
}

async fn submit(req: Arc<AdminRequest>, store: Arc<ECStore>, command: Command) -> S3Result<Value> {
    let id = command.id;
    let owner = command.owner;
    if !deployment_methods(&req, &store).await.contains(&"RemoveReplicationSites") {
        return Err(unavailable());
    }
    let _lifecycle = SiteReplicationLifecycleGuard::acquire().await?;
    let locked_req = req.clone();
    let locked_store = store.clone();
    let result = with_removal_admission(store.clone(), move || async move {
        if authorize(&locked_req, &locked_store).await? != owner {
            return Err(s3_error!(AccessDenied));
        }
        match admit(locked_req, locked_store, command).await? {
            Admission::Preview(view) => Ok(Some(view)),
            Admission::Drive(key) => {
                // The original reconciler owns retries after admission. It
                // reuses the plan and skips all acknowledged participants.
                let _ = drive_site_removal_v2_locked(&key).await;
                Ok(None)
            }
        }
    })
    .await?;
    if let Some(view) = result {
        if authorize(&req, &store).await? != owner {
            return Err(s3_error!(AccessDenied));
        }
        return Ok(json!({
            "name":format!("operations/validate-remove-replication-sites-{id}"),"done":true,
            "metadata":{"target":"siteReplication","state":"SUCCEEDED","cancelable":false,"resultsAvailable":false},
            "response":project(view,can_read(&req).await?)
        }));
    }
    visible_to(&req, &store, id, None, owner).await?.ok_or_else(unavailable)
}

#[async_trait::async_trait]
impl Operation for RemoveReplicationSitesV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = app_context_from_envelope(req.envelope())
            .ok_or_else(unavailable)?
            .object_store();
        let owner = authorize(&req, &store).await?;
        let body: Request = read_json_body(&mut req).await?;
        let command = body.prepare(store.id, owner)?;
        let response = submit(Arc::new(req), store, command).await?;
        owned_json_response(StatusCode::OK, &response)
    }
}
pub(in crate::admin::handlers) async fn get(req: &AdminRequest, store: &Arc<ECStore>, name: &str) -> S3Result<Option<Value>> {
    let Some(id) = name.strip_prefix(PREFIX).and_then(canonical_id) else { return Ok(None) };
    Ok(Some(
        visible(req, store, id, None)
            .await?
            .ok_or_else(|| s3_error!(NoSuchKey, "operation not found"))?,
    ))
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    let owner = caller_digest(req)?;
    visible_to(req, store, id, admitted_by, owner).await
}

// Get/ListOperations install request info. A direct mutation already
// authenticated its owner and must not require that extra envelope state.
async fn visible_to(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
    owner: [u8; 32],
) -> S3Result<Option<Value>> {
    let state = load_site_replication_state().await?;
    let Some((key, receipt)) = find(&state, store.id, &owner, id) else { return Ok(None) };
    if admitted_by.is_some_and(|cutoff| receipt.admitted_at > cutoff) || expired(receipt, OffsetDateTime::now_utc()) {
        return Ok(None);
    }
    if authorize(req, store).await? != owner {
        return Err(s3_error!(AccessDenied));
    }
    render(&state, key, receipt, can_read(req).await?).map(Some)
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    owner: &[u8; 32],
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    if continuation.is_some() || store.id.is_nil() {
        return Err(StorageError::other("invalid site removal list context"));
    }
    let state = match read_config(store.clone(), SITE_REPLICATION_STATE_PATH).await {
        Ok(bytes) => parse_site_replication_state(&bytes).map_err(|_| StorageError::other("invalid site removal state"))?,
        Err(StorageError::ConfigNotFound) => return Ok((Vec::new(), None)),
        Err(error) => return Err(error),
    };
    let now = OffsetDateTime::now_utc();
    let mut ids: Vec<_> = state
        .ordinary_removals
        .values()
        .filter(|receipt| {
            receipt.deployment == store.id
                && receipt.owner == *owner
                && !expired(receipt, now)
                && after.is_none_or(|cursor| receipt.request_id > cursor)
        })
        .map(|receipt| receipt.request_id)
        .collect();
    ids.sort_unstable();
    Ok((ids, None))
}
