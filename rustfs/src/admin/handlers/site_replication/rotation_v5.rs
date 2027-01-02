// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The site service account is shared by the entire topology. Admit the
//! caller's receipt and the existing resumable rotation in one state write.

use super::{
    AdminAction, AdminRequest, AdminResponse, Operation, Params, PeerInfo, PendingRotation, S3Error, S3Result,
    SITE_REPLICATOR_SERVICE_ACCOUNT, SRPeerJoinResponse, SiteReplicationLifecycleGuard, SiteReplicationState, admin_endpoint,
    app_context_from_envelope, current_deployment_id, drive_pending_rotation, health_v5, legacy_site_replicator_state_secret,
    load_site_replication_state, next_peer_edit_generation, owned_json_response, pending_endpoint_refresh,
    push_unique_secret_candidate, reject_site_replicator_on_public_admin, site_replicator_service_account_secret,
    validate_site_replication_admin_request, with_site_replication_state_transaction,
};
use crate::admin::handlers::{
    admin_v5::{deployment_methods, etag_mismatch, read_json_body, single_node_deployment, valid_etag},
    bucket_settings_v5::present_value,
    operation_claims_v5::{TERMINAL_RETENTION, caller_digest, credential_digest},
    site_resync_v5::{check_context, resource_id},
    upload_v5::{canonical_id, request_id, request_id_reused},
};
use crate::storage::storage_api::{ECStore, ecstore_error::Error as StorageError, read_config};
use http::StatusCode;
use rustfs_s3_types::s3_error;
use rustfs_site_replication::{SITE_REPLICATION_STATE_PATH, SiteRotationReceipt, parse_site_replication_state};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, sync::Arc};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

#[cfg(test)]
mod tests;

pub(crate) struct RotateSiteServiceAccountV5Handler;

// The state object is read on the normal site data path. Never grow it
// unboundedly or evict a live request identity to make another rotation fit.
const MAX_RECEIPTS: usize = 256;
const PREFIX: &str = "rotate-site-service-account-";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    etag: String,
    sites: Vec<String>,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

struct Rotation {
    etag: String,
    remote: BTreeSet<String>,
    receipt: SiteRotationReceipt,
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

impl Request {
    fn prepare(self, deployment: Uuid, owner: [u8; 32]) -> S3Result<Rotation> {
        if !valid_etag(&self.etag) || self.sites.is_empty() {
            return Err(s3_error!(InvalidArgument));
        }
        let mut remote = BTreeSet::new();
        for name in self.sites {
            let id = resource_id(name.strip_prefix("replicationSites/").unwrap_or(&name))?;
            if !remote.insert(id.to_owned()) {
                return Err(s3_error!(InvalidArgument));
            }
        }
        remote.remove(&deployment.to_string());
        if remote.is_empty() {
            return Err(s3_error!(InvalidArgument));
        }
        let digest = serde_json::to_vec(&(&self.etag, &remote)).map_err(|_| unavailable())?;
        Ok(Rotation {
            etag: self.etag,
            remote,
            receipt: SiteRotationReceipt {
                deployment,
                owner,
                request_id: request_id(self.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4),
                digest: Sha256::digest(digest).into(),
                admitted_at: OffsetDateTime::now_utc(),
                completed_at: None,
                abandoned: false,
            },
        })
    }
}

fn belongs(receipt: &SiteRotationReceipt, deployment: Uuid, owner: &[u8; 32]) -> bool {
    receipt.deployment == deployment && receipt.owner == *owner
}

fn expired(receipt: &SiteRotationReceipt, now: OffsetDateTime) -> bool {
    receipt
        .completed_at
        .is_some_and(|finished| now - finished >= TERMINAL_RETENTION)
}

fn find<'a>(
    state: &'a SiteReplicationState,
    deployment: Uuid,
    owner: &[u8; 32],
    id: Uuid,
) -> Option<(&'a str, &'a SiteRotationReceipt)> {
    state
        .rotation_receipts
        .iter()
        .find(|(_, r)| belongs(r, deployment, owner) && r.request_id == id)
        .map(|(key, receipt)| (key.as_str(), receipt))
}

impl Rotation {
    fn replay(&self, state: &SiteReplicationState) -> S3Result<Option<Value>> {
        let prior = find(state, self.receipt.deployment, &self.receipt.owner, self.receipt.request_id);
        let Some((key, receipt)) = prior else { return Ok(None) };
        if receipt.digest != self.receipt.digest {
            return Err(request_id_reused());
        }
        render(state, key, receipt).map(Some)
    }

    fn validate_topology(&self, state: &SiteReplicationState, etag: &Value) -> S3Result<PeerInfo> {
        if etag.as_str() != Some(self.etag.as_str()) {
            return Err(etag_mismatch());
        }
        if !state.enabled()
            || state.removal_pending()
            || state.pending_rotation.is_some()
            || pending_endpoint_refresh(state).is_some()
            || state.edit_generation == u64::MAX
            || state.service_account_access_key != SITE_REPLICATOR_SERVICE_ACCOUNT
            || state.service_account_parent.is_empty()
        {
            return Err(unavailable());
        }
        let local = self.receipt.deployment.to_string();
        let here = state.peers.get(&local).ok_or_else(unavailable)?;
        if self.remote.len() + 1 != state.peers.len() || !self.remote.iter().all(|id| state.peers.contains_key(id)) {
            return Err(s3_error!(InvalidArgument, "rotation requires every remote site"));
        }
        Ok(here.clone())
    }

    async fn admit(
        mut self,
        mut state: SiteReplicationState,
    ) -> S3Result<((PendingRotation, PeerInfo), Option<SiteReplicationState>)> {
        let endpoints = admin_endpoint::registered_peers().await?;
        let snapshot = health_v5::topology(&state, &endpoints)?;
        let here = self.validate_topology(&state, &snapshot["etag"])?;
        let now = OffsetDateTime::now_utc();
        state.rotation_receipts.retain(|_, r| !expired(r, now));
        if state.rotation_receipts.len() >= MAX_RECEIPTS {
            return Err(unavailable());
        }
        // Capture the key used to sign the first handoff before a local IAM
        // write. A restart resumes the same rotation with its original keys.
        let mut candidates: Vec<_> = legacy_site_replicator_state_secret(&state).into_iter().collect();
        if let Ok(secret) = site_replicator_service_account_secret(&state.service_account_access_key).await {
            push_unique_secret_candidate(&mut candidates, secret);
        }
        if candidates.is_empty() {
            return Err(unavailable());
        }
        let stamp = match state.updated_at {
            Some(previous) if previous >= now => previous.checked_add(time::Duration::nanoseconds(1)).ok_or_else(unavailable)?,
            _ => now,
        };
        let pending = PendingRotation {
            id: Uuid::new_v4().to_string(),
            access_key: state.service_account_access_key.clone(),
            parent: state.service_account_parent.clone(),
            new_secret_key: rustfs_credentials::gen_secret_key(40).map_err(|_| unavailable())?,
            secret_candidates: candidates,
            peers: state.peers.clone(),
            acked_deployment_ids: BTreeSet::new(),
            updated_at: Some(stamp),
        };
        self.receipt.admitted_at = now;
        state.rotation_receipts.insert(pending.id.clone(), self.receipt);
        state.pending_rotation = Some(pending.clone());
        state.updated_at = Some(stamp);
        next_peer_edit_generation(&mut state);
        Ok(((pending, here), Some(state)))
    }
}

pub(super) fn confirmed(response: &SRPeerJoinResponse, peer: &PeerInfo) -> bool {
    response.applied == Some(true) && response.peer.deployment_id == peer.deployment_id
}

fn render(state: &SiteReplicationState, key: &str, receipt: &SiteRotationReceipt) -> S3Result<Value> {
    let status = if receipt.abandoned {
        "FAILED"
    } else if receipt.completed_at.is_some() {
        "SUCCEEDED"
    } else if state.pending_rotation.as_ref().is_some_and(|p| p.id == key) {
        "RUNNING"
    } else {
        "UNKNOWN"
    };
    let mut operation = json!({
        "name":format!("operations/{PREFIX}{}",receipt.request_id),
        "done":receipt.completed_at.is_some(),
        "metadata":{
            "state":status,"target":"siteReplication","resultsAvailable":false,"cancelable":false,
            "createTime":receipt.admitted_at.format(&Rfc3339).map_err(|_|unavailable())?
        }
    });
    if let Some(finished) = receipt.completed_at {
        let completed = finished.format(&Rfc3339).map_err(|_| unavailable())?;
        operation["metadata"]["updateTime"] = json!(completed);
        if receipt.abandoned {
            operation["error"] =
                json!({"code":13,"message":"The rotation ended because this site left its replication group.","details":[]});
        } else {
            operation["response"] = json!({"name":"siteReplication/status","state":"ROTATED","sampleTime":completed});
        }
    }
    Ok(operation)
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

async fn submit(req: &AdminRequest, store: &Arc<ECStore>, command: Rotation) -> S3Result<Value> {
    let id = command.receipt.request_id;
    let owner = command.receipt.owner;
    if let Some(operation) = command.replay(&load_site_replication_state().await?)? {
        return Ok(operation);
    }
    if !single_node_deployment(store) || !deployment_methods(req, store).await.contains(&"RotateSiteServiceAccount") {
        return Err(unavailable());
    }
    let _lifecycle = SiteReplicationLifecycleGuard::acquire().await?;
    if authorize(req, store).await? != owner {
        return Err(s3_error!(AccessDenied));
    }
    // The first submitter may have committed while this request waited.
    if let Some(operation) = command.replay(&load_site_replication_state().await?)? {
        return Ok(operation);
    }
    let (pending, here) = with_site_replication_state_transaction(move |state| command.admit(state)).await?;
    // Errors after admission leave the original pending rotation for the site
    // reconciler. Only the persisted acknowledgement set can finish the job.
    let _ = drive_pending_rotation(&pending, &here, true).await;
    visible_to(req, store, id, None, owner).await?.ok_or_else(unavailable)
}

#[async_trait::async_trait]
impl Operation for RotateSiteServiceAccountV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = app_context_from_envelope(req.envelope())
            .ok_or_else(unavailable)?
            .object_store();
        let owner = authorize(&req, &store).await?;
        let body: Request = read_json_body(&mut req).await?;
        let operation = submit(&req, &store, body.prepare(store.id, owner)?).await?;
        owned_json_response(StatusCode::OK, &operation)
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
    render(&state, key, receipt).map(Some)
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    owner: &[u8; 32],
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    if continuation.is_some() || store.id.is_nil() {
        return Err(StorageError::other("invalid site rotation list context"));
    }
    let state = match read_config(store.clone(), SITE_REPLICATION_STATE_PATH).await {
        Ok(bytes) => parse_site_replication_state(&bytes).map_err(|_| StorageError::other("invalid site rotation state"))?,
        Err(StorageError::ConfigNotFound) => return Ok((Vec::new(), None)),
        Err(error) => return Err(error),
    };
    let now = OffsetDateTime::now_utc();
    let mut ids: Vec<_> = state
        .rotation_receipts
        .values()
        .filter(|receipt| {
            belongs(receipt, store.id, owner) && !expired(receipt, now) && after.is_none_or(|cursor| receipt.request_id > cursor)
        })
        .map(|receipt| receipt.request_id)
        .collect();
    ids.sort_unstable();
    Ok((ids, None))
}
