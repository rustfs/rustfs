// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional topology edits. Freeze the site configuration, management
//! revisions and generation under one state lock. Deliver after releasing it.

use super::{
    AdminAction, AdminRequest, AdminResponse, Operation, Params, PeerInfo, S3Error, S3ErrorCode, S3Result,
    SITE_REPLICATION_PEER_EDIT_PATH, SiteReplicationState, admin_endpoint, app_context_from_envelope, current_deployment_id,
    edit_state, health_v5, load_site_replication_state, next_peer_edit_generation, owned_json_response, pending_endpoint_refresh,
    reject_site_replicator_on_public_admin, site_replicator_service_account_secret, validate_site_replication_admin_request,
    with_config_object_write_lock, with_site_replication_state_transaction,
};
use crate::admin::handlers::{
    admin_v5::{deployment_methods, etag_mismatch, read_json_body, read_json_body_with_validated_query, valid_etag},
    bucket_settings_v5::{named_fields, present_value},
    operation_claims_v5::credential_digest,
    pagination_v5::parse_query,
    site_resync_v5::{check_context, resource_id},
    upload_v5::{request_id, request_id_reused},
};
use crate::site_replication::HOST;
use crate::storage::storage_api::{ECStore, ecstore_object::WriteCommitGuard};
use http::StatusCode;
use rustfs_s3_types::s3_error;
use rustfs_site_replication::{deliver_committed_peer_edit, ensure_site_replication_retry_event, retry_event_matches};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use time::OffsetDateTime;
use uuid::Uuid;

pub(in crate::admin::handlers) mod member;
mod receipt;
#[cfg(test)]
mod tests;
use receipt::{Key, Record};

pub(crate) struct UpdateSiteReplicationV5Handler;
pub(crate) struct EditSiteReplicationStateV5Handler;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct UpdateQuery {
    update_mask: String,
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Global {
    name: String,
    etag: String,
    replicate_ilm_expiry: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Edit {
    etag: String,
    #[serde(deserialize_with = "named_fields")]
    changes: Changes,
    reason: String,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Changes {
    peers: Vec<PeerChange>,
}

#[derive(Serialize, Deserialize)]
#[serde(transparent)]
struct PeerChange(#[serde(deserialize_with = "named_fields")] Flag);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Flag {
    name: String,
    replicate_ilm_expiry: bool,
}

#[derive(Serialize)]
enum Change {
    Global(bool),
    // This is deliberately narrower than the v3 state import: the caller
    // cannot create a new peer, replace an address or supply a generation.
    Local { peers: Vec<PeerChange>, reason: String },
}

impl Edit {
    fn change(mut self) -> S3Result<(Option<Uuid>, String, Change)> {
        let peers = &mut self.changes.peers;
        if peers.is_empty()
            || self.reason.trim().is_empty()
            || self.reason.len() > 512
            || self.reason.chars().any(char::is_control)
        {
            return Err(s3_error!(InvalidArgument));
        }
        for PeerChange(field) in peers.iter_mut() {
            let id = field
                .name
                .strip_prefix("replicationSites/")
                .ok_or_else(|| s3_error!(InvalidArgument))?;
            field.name = resource_id(id)?.to_owned();
        }
        peers.sort_unstable_by(|a, b| a.0.name.cmp(&b.0.name));
        if peers.windows(2).any(|pair| pair[0].0.name == pair[1].0.name) {
            return Err(s3_error!(InvalidArgument));
        }
        Ok((
            request_id(self.request_id.as_deref())?,
            self.etag,
            Change::Local {
                peers: self.changes.peers,
                reason: self.reason,
            },
        ))
    }
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Clone, Copy)]
enum Method {
    Member,
    Update,
    Edit,
}

impl Method {
    fn name(self) -> &'static str {
        match self {
            Self::Member => "UpdateReplicationSite",
            Self::Update => "UpdateSiteReplication",
            Self::Edit => "EditSiteReplicationState",
        }
    }
    async fn owner(self, req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<[u8; 32]> {
        let action = match self {
            Self::Member | Self::Update => AdminAction::SiteReplicationAddAction,
            Self::Edit => AdminAction::SiteReplicationOperationAction,
        };
        let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        check_context(req, &app)?;
        if store.id.is_nil() || !Arc::ptr_eq(&app.object_store(), store) {
            return Err(unavailable());
        }
        let cred = validate_site_replication_admin_request(req, action).await?;
        reject_site_replicator_on_public_admin(&cred)?;
        Ok(credential_digest(&cred))
    }
}

impl Change {
    fn method(&self) -> Method {
        match self {
            Self::Global(_) => Method::Update,
            Self::Local { .. } => Method::Edit,
        }
    }
    fn digest(&self, etag: &str) -> S3Result<[u8; 32]> {
        let input = serde_json::to_vec(&(etag, self)).map_err(|_| unavailable())?;
        Ok(Sha256::digest(input).into())
    }
}

struct Distribution {
    local: String,
    generation: u64,
    peers: Vec<PeerInfo>,
    member: Option<usize>,
    access_key: String,
}

impl Distribution {
    async fn deliver(self) -> S3Result<bool> {
        let secret = site_replicator_service_account_secret(&self.access_key).await?;
        let records = match self.member {
            Some(index) => std::slice::from_ref(self.peers.get(index).ok_or_else(unavailable)?),
            None => self.peers.as_slice(),
        };
        let mut delivered = true;
        for peer in &self.peers {
            if peer.deployment_id == self.local {
                continue;
            }
            let ack =
                deliver_committed_peer_edit(&HOST, &self.local, self.generation, peer, records, &self.access_key, &secret).await;
            delivered &= matches!(ack, Ok(true));
        }
        Ok(delivered)
    }
}

fn schedule(state: &mut SiteReplicationState, local: String, generation: u64) -> S3Result<Distribution> {
    let peers: Vec<_> = state.peers.values().cloned().collect();
    for peer in &peers {
        if peer.deployment_id == local {
            continue;
        }
        let queue = &mut state.retry_queue;
        let path = SITE_REPLICATION_PEER_EDIT_PATH;
        // Never displace a previously admitted task to make this edit fit.
        if !ensure_site_replication_retry_event(queue, peer, path, "site edit pending")?.is_empty() {
            return Err(unavailable());
        }
        let pending = queue
            .iter_mut()
            .find(|entry| retry_event_matches(entry, peer, path))
            .ok_or_else(unavailable)?;
        pending.id = Uuid::new_v4().to_string();
        pending.edit_generation = Some(generation);
        pending.peer_endpoint = peer.endpoint.clone();
        pending.retry_count = 0;
        pending.failed = false;
        pending.peer_unreachable = false;
        pending.updated_at = Some(OffsetDateTime::now_utc());
        pending.last_error = "site edit pending".into();
    }
    Ok(Distribution {
        local,
        generation,
        peers,
        member: None,
        access_key: state.service_account_access_key.clone(),
    })
}

fn apply(
    mut state: SiteReplicationState,
    local: String,
    change: Change,
) -> S3Result<(SiteReplicationState, Option<Distribution>)> {
    if !state.enabled()
        || !state.peers.contains_key(&local)
        || state.service_account_access_key.is_empty()
        || state.removal_pending()
        || state.pending_rotation.is_some()
        || pending_endpoint_refresh(&state).is_some()
        || state.edit_generation == u64::MAX
    {
        return Err(unavailable());
    }
    let previous = state.updated_at;
    let global = match change {
        Change::Global(value) => {
            state = edit_state(state, PeerInfo::default(), Some(value));
            true
        }
        Change::Local { peers, .. } => {
            // A pending peer edit replays the complete current snapshot, and
            // so do the final records that an add still owes a site. Do not
            // turn a local repair into a delayed cluster-wide edit.
            if state
                .retry_queue
                .iter()
                .any(|entry| entry.path == SITE_REPLICATION_PEER_EDIT_PATH)
                || state
                    .pending_initial_sync
                    .as_ref()
                    .is_some_and(|sync| !sync.owed_final_records.is_empty())
            {
                return Err(s3_error!(OperationAborted, "a site edit is still propagating"));
            }
            for PeerChange(field) in peers {
                state
                    .peers
                    .get_mut(&field.name)
                    .ok_or_else(|| s3_error!(NoSuchResource))?
                    .replicate_ilm_expiry = field.replicate_ilm_expiry;
            }
            false
        }
    };
    let now = OffsetDateTime::now_utc();
    state.updated_at = Some(match previous {
        Some(old) if old >= now => old.checked_add(time::Duration::nanoseconds(1)).ok_or_else(unavailable)?,
        _ => now,
    });
    let generation = next_peer_edit_generation(&mut state);
    let delivery = if global {
        Some(schedule(&mut state, local, generation)?)
    } else {
        None
    };
    Ok((state, delivery))
}

fn project(mut response: Value, method: Method, read: bool) -> Value {
    if !read {
        response["sites"] = json!([]);
        response["sitesStatus"] = json!({"state":"PERMISSION_DENIED"});
        if method == Method::Edit
            && let Some(fields) = response.as_object_mut()
        {
            fields.remove("replicateIlmExpiry");
        }
    }
    response
}

async fn render(req: &AdminRequest, store: &Arc<ECStore>, key: Key, response: Value) -> S3Result<Value> {
    key.check_owner(req, store).await?;
    let read = match validate_site_replication_admin_request(req, AdminAction::SiteReplicationInfoAction).await {
        Ok(_) => true,
        Err(err) if err.code() == &S3ErrorCode::AccessDenied => false,
        Err(err) => return Err(err),
    };
    Ok(project(response, key.method, read))
}

async fn execute(
    req: AdminRequest,
    store: Arc<ECStore>,
    key: Key,
    etag: String,
    change: Change,
    guard: WriteCommitGuard,
) -> S3Result<Value> {
    key.check_owner(&req, &store).await?;
    let digest = change.digest(&etag)?;
    if let Some(record) = key.read(&store).await? {
        let response = record.replay(digest).await?;
        return render(&req, &store, key, response).await;
    }
    let _lifecycle = super::SiteReplicationLifecycleGuard::acquire().await?;
    super::removal::with_removal_admission(store.clone(), move || async move {
        if !deployment_methods(&req, &store).await.contains(&key.method.name()) {
            return Err(unavailable());
        }
        let local = current_deployment_id()
            .filter(|id| id == &store.id.to_string())
            .ok_or_else(unavailable)?;
        let writer = store.clone();
        let (record, tag, delivery) = with_site_replication_state_transaction(move |state| async move {
            // Registrations take the state's read lock, so both the mapping and
            // revision floor are stable until the new topology is published.
            let endpoints = admin_endpoint::registered_peers().await?;
            if health_v5::topology(&state, &endpoints)?["etag"] != etag {
                return Err(etag_mismatch());
            }
            let (state, delivery) = apply(state, local, change)?;
            let response = health_v5::topology(&state, &endpoints)?;
            let record = Record::new(key, digest, response);
            if guard.is_lock_lost() {
                return Err(unavailable());
            }
            let tag = record.admit(&writer).await?;
            if guard.is_lock_lost() {
                return Err(unavailable());
            }
            Ok(((record, tag, delivery), Some(state)))
        })
        .await?;
        let delivered = match delivery {
            None => None,
            Some(task) => Some(matches!(tokio::time::timeout(Duration::from_secs(5), task.deliver()).await, Ok(Ok(true)))),
        };
        let response = record.finish(&store, tag, delivered).await?;
        render(&req, &store, key, response).await
    })
    .await
}

async fn submit(req: AdminRequest, id: Option<Uuid>, etag: String, change: Change) -> S3Result<AdminResponse> {
    if !valid_etag(&etag) {
        return Err(s3_error!(InvalidArgument));
    }
    let store = app_context_from_envelope(req.envelope())
        .ok_or_else(unavailable)?
        .object_store();
    let method = change.method();
    let owner = method.owner(&req, &store).await?;
    let key = Key::new(store.id, owner, id, method);
    let result =
        with_config_object_write_lock(store.clone(), key.lock(), move |guard| execute(req, store, key, etag, change, guard))
            .await
            .map_err(|_| unavailable())??;
    owned_json_response(StatusCode::OK, &result)
}

#[async_trait::async_trait]
impl Operation for UpdateSiteReplicationV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query: UpdateQuery = parse_query(req.uri().query())?;
        if query.update_mask != "replicateIlmExpiry" {
            return Err(s3_error!(InvalidArgument));
        }
        let id = request_id(query.request_id.as_deref())?;
        let body: Global = read_json_body_with_validated_query(&mut req, 16 * 1024).await?;
        if body.name != "siteReplication" {
            return Err(s3_error!(InvalidArgument));
        }
        submit(req, id, body.etag, Change::Global(body.replicate_ilm_expiry)).await
    }
}

#[async_trait::async_trait]
impl Operation for EditSiteReplicationStateV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let body: Edit = read_json_body(&mut req).await?;
        let (id, etag, change) = body.change()?;
        submit(req, id, etag, change).await
    }
}
