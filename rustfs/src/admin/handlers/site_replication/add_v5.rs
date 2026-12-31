// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! V5 admission for the shared site join. The receipt precedes IAM changes
//! and every remote write. Replaying it never reuses the join credentials.

use super::{
    AdminAction, AdminRequest, AdminResponse, Operation, Params, PeerConnection, PeerSite, S3Error, S3ErrorCode, S3Result,
    SRPeerJoinResponse, SiteReplicationAddPreflightInfo, SiteReplicationLifecycleGuard, SiteReplicationState, admin_endpoint,
    app_context_from_envelope, canonical_endpoint, current_deployment_id, current_token_signing_key, execute_site_add, health_v5,
    load_site_replication_state, owned_json_response, pending_endpoint_refresh, reject_site_replicator_on_public_admin,
    removal_v5::{can_read, project},
    update_site_replication_state, validate_site_replication_admin_request, with_site_replication_state_transaction,
};
use crate::admin::handlers::{
    admin_v5::{deployment_methods, etag_mismatch, read_json_body, single_node_deployment},
    operation_claims_v5::{TERMINAL_RETENTION, caller_digest, credential_digest},
    site_resync_v5::check_context,
    upload_v5::{canonical_id, request_id_reused},
};
use crate::storage::storage_api::{ECStore, ecstore_error::Error as StorageError, read_config};
use http::StatusCode;
use rustfs_s3_types::s3_error;
use rustfs_site_replication::{
    SITE_REPLICATION_STATE_PATH, SiteAdditionReceipt, admin_endpoint::SiteAdminEndpoint, parse_site_replication_state,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, LazyLock},
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

mod input;
#[cfg(test)]
mod tests;

pub(crate) struct AddReplicationSitesV5Handler;

const MAX_RECEIPTS: usize = 32;
const PREFIX: &str = "add-replication-sites-";
static PROCESS: LazyLock<Uuid> = LazyLock::new(Uuid::new_v4);

type RegistrationTable = BTreeMap<Uuid, SiteAdminEndpoint>;
type Pins = BTreeMap<Uuid, Pin>;
#[derive(PartialEq, Eq)]
struct Pin {
    data: String,
    admin: String,
    revision: u64,
}

impl From<&SiteAdminEndpoint> for Pin {
    fn from(value: &SiteAdminEndpoint) -> Self {
        Self {
            data: canonical_endpoint(value.data_origin()),
            admin: canonical_endpoint(value.admin_origin()),
            revision: value.revision(),
        }
    }
}

pub(super) struct Admission {
    req: Arc<AdminRequest>,
    store: Arc<ECStore>,
    key: String,
    owner: [u8; 32],
    id: Uuid,
    etag: String,
    digest: [u8; 32],
    pins: Pins,
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn check_topology(state: &SiteReplicationState, endpoints: &RegistrationTable, etag: &str) -> S3Result<Value> {
    let snapshot = health_v5::topology(state, endpoints)?;
    if snapshot["etag"].as_str() != Some(etag) {
        return Err(etag_mismatch());
    }
    if state.pending_rotation.is_some()
        || state.removal_pending()
        || pending_endpoint_refresh(state).is_some()
        || state.edit_generation == u64::MAX
    {
        return Err(unavailable());
    }
    Ok(snapshot)
}

fn check_bindings(pins: &Pins, endpoints: &RegistrationTable) -> S3Result<()> {
    for (id, pin) in pins {
        if !endpoints.get(id).is_some_and(|binding| &Pin::from(binding) == pin) {
            return Err(s3_error!(PreconditionFailed));
        }
    }
    Ok(())
}

fn check_receipt(receipt: &SiteAdditionReceipt, digest: &[u8; 32]) -> S3Result<()> {
    if receipt.digest != *digest {
        return Err(request_id_reused());
    }
    Ok(())
}

impl Admission {
    pub(super) async fn connection(&self, site: &PeerSite, probe_data: bool) -> S3Result<(PeerConnection, Uuid)> {
        let origin = canonical_endpoint(&site.endpoint);
        let (&id, pin) = self
            .pins
            .iter()
            .find(|(_, pin)| pin.data == origin)
            .ok_or_else(|| s3_error!(PreconditionFailed))?;
        let binding = admin_endpoint::registered_peer(&id.to_string())
            .await?
            .ok_or_else(|| s3_error!(PreconditionFailed))?;
        if id == self.store.id || &Pin::from(&binding) != pin {
            return Err(s3_error!(PreconditionFailed));
        }
        if probe_data {
            admin_endpoint::confirm_data_origin(&PeerConnection::try_from(site)?, id, &site.access_key, &site.secret_key).await?;
        }
        Ok((binding.management_connection()?, id))
    }

    async fn revalidate(&self, state: &SiteReplicationState) -> S3Result<(RegistrationTable, Value)> {
        if authorize(&self.req, &self.store).await?.0 != self.owner {
            return Err(s3_error!(AccessDenied));
        }
        let endpoints = admin_endpoint::registered_peers().await?;
        check_bindings(&self.pins, &endpoints)?;
        let snapshot = check_topology(state, &endpoints, &self.etag)?;
        Ok((endpoints, snapshot))
    }

    pub(super) async fn begin(
        self: &Arc<Self>,
        expected: Option<OffsetDateTime>,
        infos: &[SiteReplicationAddPreflightInfo],
    ) -> S3Result<()> {
        let verified: BTreeSet<_> = infos.iter().map(|info| info.deployment_id.as_str()).collect();
        if verified.len() != infos.len()
            || verified.len() != self.pins.len()
            || !self.pins.keys().all(|id| verified.contains(id.to_string().as_str()))
        {
            return Err(s3_error!(PreconditionFailed));
        }
        let add = self.clone();
        with_site_replication_state_transaction(move |mut state| async move {
            let (_, response) = add.revalidate(&state).await?;
            if expected != state.updated_at {
                return Err(etag_mismatch());
            }
            let now = OffsetDateTime::now_utc();
            state.additions.retain(|_, r| !expired(r, now));
            if state.additions.len() >= MAX_RECEIPTS
                || state.additions.contains_key(&add.key)
                || find(&state, add.store.id, &add.owner, add.id).is_some()
            {
                return Err(unavailable());
            }
            state.additions.insert(
                add.key.clone(),
                SiteAdditionReceipt {
                    deployment: add.store.id,
                    owner: add.owner,
                    request_id: add.id,
                    digest: add.digest,
                    process: *PROCESS,
                    admitted_at: now,
                    completed_at: None,
                    service_account_ready: false,
                    joined: 0,
                    synchronized: 0,
                    remote_count: u32::try_from(add.pins.len() - 1).map_err(|_| unavailable())?,
                    topology_committed: false,
                    succeeded: false,
                    response,
                },
            );
            Ok(((), Some(state)))
        })
        .await
    }

    async fn update(&self, record: impl FnOnce(&mut SiteAdditionReceipt) + Send + 'static) -> S3Result<()> {
        let key = self.key.clone();
        update_site_replication_state(move |state| {
            let receipt = state.additions.get_mut(&key).ok_or_else(unavailable)?;
            if receipt.completed_at.is_some() {
                return Err(unavailable());
            }
            record(receipt);
            Ok(())
        })
        .await
    }

    pub(super) async fn service_account_ready(&self) -> S3Result<()> {
        self.update(|receipt| receipt.service_account_ready = true).await
    }

    pub(super) async fn acknowledge(&self, response: &SRPeerJoinResponse, joining: bool) -> S3Result<()> {
        if response.applied != Some(true) {
            return Err(s3_error!(PreconditionFailed));
        }
        let synchronized = !response.initial_sync_deferred && response.initial_sync_error_message.is_empty();
        self.update(move |receipt| {
            receipt.joined += u32::from(joining);
            receipt.synchronized += u32::from(synchronized);
        })
        .await
    }

    pub(super) async fn commit(
        self: Arc<Self>,
        commit: impl FnOnce(&mut SiteReplicationState) -> S3Result<u64> + Send + 'static,
    ) -> S3Result<(SiteReplicationState, u64)> {
        with_site_replication_state_transaction(move |mut state| async move {
            let (endpoints, _) = self.revalidate(&state).await?;
            let generation = commit(&mut state)?;
            if state.peers.len() != self.pins.len() || !self.pins.keys().all(|id| state.peers.contains_key(&id.to_string())) {
                return Err(s3_error!(PreconditionFailed));
            }
            let result = health_v5::topology(&state, &endpoints)?;
            let receipt = state.additions.get_mut(&self.key).ok_or_else(unavailable)?;
            if receipt.joined != receipt.remote_count {
                return Err(unavailable());
            }
            receipt.response = result;
            receipt.topology_committed = true;
            Ok(((state.clone(), generation), Some(state)))
        })
        .await
    }

    async fn finish(&self, success: bool) -> S3Result<()> {
        self.update(move |receipt| {
            receipt.succeeded = success && receipt.topology_committed && receipt.synchronized == receipt.remote_count;
            receipt.completed_at = Some(OffsetDateTime::now_utc().max(receipt.admitted_at));
        })
        .await
    }
}

pub(super) fn has_running_addition(state: &SiteReplicationState) -> bool {
    state
        .additions
        .values()
        .any(|receipt| receipt.completed_at.is_none() && receipt.process == *PROCESS)
}

fn render(receipt: &SiteAdditionReceipt, read: bool) -> S3Result<Value> {
    let done = receipt.completed_at.is_some();
    let phase = if receipt.succeeded {
        "SUCCEEDED"
    } else if done && receipt.service_account_ready {
        "PARTIAL"
    } else if done {
        "FAILED"
    } else if receipt.process != *PROCESS {
        "UNKNOWN"
    } else {
        "RUNNING"
    };
    let mut op = json!({
        "name":format!("operations/{PREFIX}{}",receipt.request_id),"done":done,
        "metadata":{"target":"siteReplication","state":phase,"resultsAvailable":false,"cancelable":false,
            "createTime":receipt.admitted_at.format(&Rfc3339).map_err(|_|unavailable())?}
    });
    if let Some(end) = receipt.completed_at {
        op["metadata"]["updateTime"] = json!(end.format(&Rfc3339).map_err(|_| unavailable())?);
        if receipt.service_account_ready {
            if receipt.response["name"] != "siteReplication" {
                return Err(unavailable());
            }
            let mut result = project(receipt.response.clone(), read);
            result["addProgress"] = json!({
                "serviceAccountReady":true,"joinedCount":receipt.joined,"synchronizedCount":receipt.synchronized,
                "remoteCount":receipt.remote_count,"topologyCommitted":receipt.topology_committed
            });
            op["response"] = result;
        } else {
            op["error"] = json!({"code":13,"message":"The site service account could not be confirmed.","details":[]});
        }
    }
    Ok(op)
}

async fn authorize(req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<([u8; 32], String)> {
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    check_context(req, &app)?;
    if store.id.is_nil() || !Arc::ptr_eq(&app.object_store(), store) || current_deployment_id() != Some(store.id.to_string()) {
        return Err(unavailable());
    }
    let cred = validate_site_replication_admin_request(req, AdminAction::SiteReplicationAddAction).await?;
    reject_site_replicator_on_public_admin(&cred)?;
    Ok((credential_digest(&cred), cred.access_key))
}

// Never relay peer error bodies, untrusted origins or credential details.
fn public_error(error: S3Error) -> S3Error {
    if error.code() == etag_mismatch().code() {
        return etag_mismatch();
    }
    match error.code() {
        S3ErrorCode::AccessDenied => s3_error!(AccessDenied),
        S3ErrorCode::InvalidArgument | S3ErrorCode::InvalidRequest => s3_error!(InvalidArgument),
        S3ErrorCode::PreconditionFailed => s3_error!(PreconditionFailed),
        _ => unavailable(),
    }
}

async fn submit(req: Arc<AdminRequest>, store: Arc<ECStore>, mut request: input::Request, owner: [u8; 32]) -> S3Result<Value> {
    let (id, digest) = request.prepare(&current_token_signing_key().ok_or_else(unavailable)?)?;
    let replay = async || -> S3Result<Option<Value>> {
        let state = load_site_replication_state().await?;
        let Some((_, receipt)) = find(&state, store.id, &owner, id) else { return Ok(None) };
        if expired(receipt, OffsetDateTime::now_utc()) {
            return Ok(None);
        }
        if authorize(&req, &store).await?.0 != owner {
            return Err(s3_error!(AccessDenied));
        }
        check_receipt(receipt, &digest)?;
        render(receipt, can_read(&req).await?).map(Some)
    };
    if let Some(op) = replay().await? {
        return Ok(op);
    }
    if !single_node_deployment(&store) || !deployment_methods(&req, &store).await.contains(&"AddReplicationSites") {
        return Err(unavailable());
    }
    let lifecycle = SiteReplicationLifecycleGuard::acquire().await?;
    if let Some(op) = replay().await? {
        return Ok(op);
    }
    let (current, caller) = authorize(&req, &store).await?;
    if owner != current {
        return Err(s3_error!(AccessDenied));
    }
    let state = load_site_replication_state().await?;
    let bindings = admin_endpoint::registered_peers().await?;
    check_topology(&state, &bindings, &request.etag).map_err(public_error)?;
    let etag = request.etag.clone();
    let (pins, sites) = request.bind(store.id, &state, &bindings)?;
    let origin = pins.get(&store.id).ok_or_else(unavailable)?.data.clone();
    let parent = if state.enabled() {
        if state.service_account_parent.is_empty() {
            return Err(unavailable());
        }
        state.service_account_parent
    } else {
        caller
    };
    let admission = Arc::new(Admission {
        req: req.clone(),
        store: store.clone(),
        key: Uuid::new_v4().to_string(),
        owner,
        id,
        etag,
        digest,
        pins,
    });
    // Keep progress and finalization alive if the client loses its reply.
    // A process restart can only report a nonterminal record as UNKNOWN.
    tokio::spawn(async move {
        let outcome = execute_site_add(sites, parent, origin, true, false, lifecycle, Some(admission.clone())).await;
        if !load_site_replication_state().await?.additions.contains_key(&admission.key) {
            return Err(outcome.err().map_or_else(unavailable, public_error));
        }
        admission.finish(outcome.is_ok_and(|errors| errors.is_empty())).await
    })
    .await
    .map_err(|_| unavailable())??;
    visible_to(&req, &store, id, None, owner).await?.ok_or_else(unavailable)
}

#[async_trait::async_trait]
impl Operation for AddReplicationSitesV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = app_context_from_envelope(req.envelope())
            .ok_or_else(unavailable)?
            .object_store();
        let owner = authorize(&req, &store).await?.0;
        let request: input::Request = read_json_body(&mut req).await?;
        let operation = submit(Arc::new(req), store, request, owner).await?;
        owned_json_response(StatusCode::OK, &operation)
    }
}

fn belongs(receipt: &SiteAdditionReceipt, deployment: Uuid, owner: &[u8; 32]) -> bool {
    receipt.deployment == deployment && receipt.owner == *owner
}

fn expired(receipt: &SiteAdditionReceipt, now: OffsetDateTime) -> bool {
    receipt
        .completed_at
        .is_some_and(|finished| now - finished >= TERMINAL_RETENTION)
}

fn find<'a>(
    state: &'a SiteReplicationState,
    deployment: Uuid,
    owner: &[u8; 32],
    id: Uuid,
) -> Option<(&'a str, &'a SiteAdditionReceipt)> {
    state
        .additions
        .iter()
        .find(|(_, r)| belongs(r, deployment, owner) && r.request_id == id)
        .map(|(key, receipt)| (key.as_str(), receipt))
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
    let Some((_, receipt)) = find(&state, store.id, &owner, id) else { return Ok(None) };
    if admitted_by.is_some_and(|cutoff| receipt.admitted_at > cutoff) || expired(receipt, OffsetDateTime::now_utc()) {
        return Ok(None);
    }
    if authorize(req, store).await?.0 != owner {
        return Err(s3_error!(AccessDenied));
    }
    render(receipt, can_read(req).await?).map(Some)
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    owner: &[u8; 32],
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    if continuation.is_some() || store.id.is_nil() {
        return Err(StorageError::other("invalid site addition list context"));
    }
    let state = match read_config(store.clone(), SITE_REPLICATION_STATE_PATH).await {
        Ok(bytes) => parse_site_replication_state(&bytes).map_err(|_| StorageError::other("invalid site addition state"))?,
        Err(StorageError::ConfigNotFound) => return Ok((Vec::new(), None)),
        Err(error) => return Err(error),
    };
    let now = OffsetDateTime::now_utc();
    let mut ids: Vec<_> = state
        .additions
        .values()
        .filter(|receipt| {
            belongs(receipt, store.id, owner) && !expired(receipt, now) && after.is_none_or(|cursor| receipt.request_id > cursor)
        })
        .map(|receipt| receipt.request_id)
        .collect();
    ids.sort_unstable();
    Ok((ids, None))
}

// Legacy joins do not send a destination. V5 senders bind both join phases
// to the deployment proved by the signed S3 and management reads.
pub(super) fn verify_join_destination(query: &str, here: Option<&str>) -> S3Result<()> {
    let mut targets = url::form_urlencoded::parse(query.as_bytes()).filter(|(k, _)| k == "expectedDeploymentId");
    if let Some((_, id)) = targets.next()
        && (targets.next().is_some()
            || Some(id.as_ref()) != here
            || !Uuid::parse_str(&id).is_ok_and(|uuid| !uuid.is_nil() && uuid.to_string() == id))
    {
        return Err(s3_error!(PreconditionFailed));
    }
    Ok(())
}
