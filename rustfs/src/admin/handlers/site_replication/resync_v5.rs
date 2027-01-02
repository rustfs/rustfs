// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Admission uses the same site lifecycle lock and per-target commit protocol
//! as v3. Never use the legacy refresh path to check a cancellation precondition:
// it may start missing bucket work before checking the requested generation.

use super::{
    AdminAction, AdminRequest, AdminResponse, ApiError, BucketOperations, BucketOptions, Operation, Params, PeerInfo, S3Error,
    S3Result, SITE_REPL_RESYNC_CANCEL, SITE_REPL_RESYNC_START, SRResyncOpStatus, SiteReplicationLifecycleGuard,
    SiteReplicationState, app_context_from_envelope, cancel_recorded_site_bucket_resync, current_deployment_id,
    current_replication_pool_handle, load_site_replication_state, observe_open_site_resync_bucket, owned_json_response,
    persist_site_resync_status, read_site_resync_status, recorded_site_resync_status, reject_site_replicator_on_public_admin,
    settle_site_bucket_resync_cancel, settle_site_bucket_resync_start, site_bucket_resync_manifest_entry,
    site_bucket_resync_preceded, site_resync_is_active, start_site_bucket_resync, summarize_peer_error_detail,
    summarize_site_resync_progress, summarize_site_resync_status, update_site_replication_state,
    validate_site_replication_admin_request, with_config_object_write_lock,
};
use crate::admin::handlers::{
    admin_v5::{deployment_methods, etag_mismatch, read_json_body, read_json_body_with_validated_query, valid_etag},
    bucket_settings_v5::present_value,
    operation_claims_v5::credential_digest,
    pagination_v5::{PageScope, parse_query},
    site_resync_v5::{check_context, first_page, resource_id},
    upload_v5::{request_id, request_id_reused},
};
use crate::admin::storage_api::bucket::{metadata::BucketMetadata, utils::check_valid_bucket_name_strict};
use crate::storage::storage_api::{ECStore, ecstore_object::WriteCommitGuard};
use http::StatusCode;
use rustfs_s3_types::s3_error;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;

mod receipt;
#[cfg(test)]
mod tests;
use receipt::{Key, Record};

pub(crate) struct CreateSiteResyncV5Handler;
pub(crate) struct CancelSiteResyncV5Handler;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct CreateQuery {
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    site: String,
    #[serde(default, deserialize_with = "present_value")]
    buckets: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Cancel {
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

#[derive(Serialize)]
enum Command {
    Create { peer: String, buckets: Option<Vec<String>> },
    Cancel { run: String, etag: String },
}

impl Create {
    fn command(self) -> S3Result<Command> {
        let peer = resource_id(self.site.strip_prefix("replicationSites/").unwrap_or(&self.site))?.to_owned();
        let mut buckets = self.buckets;
        if let Some(names) = &mut buckets {
            if names.is_empty() {
                return Err(s3_error!(InvalidArgument));
            }
            for name in names.iter_mut() {
                if let Some(bucket) = name.strip_prefix("buckets/") {
                    *name = bucket.to_owned();
                }
                if check_valid_bucket_name_strict(name).is_err() || BucketMetadata::is_canonical_vector_storage_bucket_id(name) {
                    return Err(s3_error!(InvalidBucketName));
                }
            }
            names.sort_unstable();
            if names.windows(2).any(|pair| pair[0] == pair[1]) {
                return Err(s3_error!(InvalidArgument));
            }
        }
        Ok(Command::Create { peer, buckets })
    }
}

impl Command {
    fn method(&self) -> &'static str {
        match self {
            Self::Create { .. } => "CreateSiteResync",
            Self::Cancel { .. } => "CancelSiteResync",
        }
    }
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn digest(value: &impl Serialize) -> S3Result<[u8; 32]> {
    let bytes = serde_json::to_vec(value).map_err(|_| unavailable())?;
    Ok(Sha256::digest(bytes).into())
}

async fn authorize(req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<[u8; 32]> {
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    check_context(req, &app)?;
    if !Arc::ptr_eq(&app.object_store(), store) || store.id.is_nil() {
        return Err(unavailable());
    }
    let cred = validate_site_replication_admin_request(req, AdminAction::SiteReplicationResyncAction).await?;
    reject_site_replicator_on_public_admin(&cred)?;
    Ok(credential_digest(&cred))
}

fn peer_for<'a>(state: &'a SiteReplicationState, local: &str, peer: &str) -> S3Result<&'a PeerInfo> {
    if peer == local {
        return Err(s3_error!(InvalidArgument));
    }
    let remote = state.peers.get(peer).ok_or_else(|| s3_error!(NoSuchResource))?;
    if !state.enabled()
        || !state.peers.contains_key(local)
        || remote.deployment_id != peer
        || state.removal_pending()
        || state.pending_rotation.is_some()
        || state.pending_endpoint_refresh.is_some()
    {
        return Err(unavailable());
    }
    Ok(remote)
}

async fn bucket_names(store: &Arc<ECStore>, selected: Option<Vec<String>>) -> S3Result<Vec<String>> {
    if let Some(names) = selected {
        for name in &names {
            store
                .get_bucket_info(name, &BucketOptions::default())
                .await
                .map_err(ApiError::from)?;
        }
        return Ok(names);
    }
    let mut names: Vec<_> = store
        .list_bucket(&BucketOptions::default())
        .await
        .map_err(ApiError::from)?
        .into_iter()
        .map(|info| info.name)
        .filter(|name| !BucketMetadata::is_canonical_vector_storage_bucket_id(name))
        .collect();
    names.sort_unstable();
    Ok(names)
}

fn snapshot(state: &SiteReplicationState, local: &str, peer: &str) -> S3Result<[u8; 32]> {
    let binding = peer_for(state, local, peer)?;
    digest(&(state.edit_generation, binding, state.resync_status.get(peer)))
}

struct Plan {
    peer: String,
    previous: [u8; 32],
    status: SRResyncOpStatus,
}

async fn create(
    store: &Arc<ECStore>,
    state: &SiteReplicationState,
    local: &str,
    peer: String,
    buckets: Option<Vec<String>>,
) -> S3Result<Plan> {
    let remote = peer_for(state, local, &peer)?;
    let previous = snapshot(state, local, &peer)?;
    let mut generation = 1;
    if let Some(recorded) = state.resync_status.get(&peer) {
        let (owner, run) = read_site_resync_status(&recorded.resync_id).await?;
        if owner != peer || run.generation != recorded.generation {
            return Err(unavailable());
        }
        if !matches!(run.state.as_str(), "completed" | "success" | "failed" | "canceled") {
            return Err(s3_error!(OperationAborted, "site replication resync is already active"));
        }
        generation = run.generation.checked_add(1).ok_or_else(unavailable)?;
    }
    let names = bucket_names(store, buckets).await?;
    let now = OffsetDateTime::now_utc();
    let mut status = SRResyncOpStatus {
        op_type: SITE_REPL_RESYNC_START.to_owned(),
        resync_id: Uuid::new_v4().to_string(),
        created_at: Some(now),
        started_at: Some(now),
        generation,
        ..Default::default()
    };
    for bucket in names {
        status
            .buckets
            .push(site_bucket_resync_manifest_entry(&bucket, remote, now).await);
    }
    summarize_site_resync_status(&mut status, now);
    Ok(Plan { peer, previous, status })
}

fn prepare_cancel(deployment: Uuid, peer: &str, status: &mut SRResyncOpStatus, etag: &str) -> S3Result<()> {
    let (_, view, _) = first_page(deployment, peer, status)?;
    if view["etag"] != etag {
        return Err(etag_mismatch());
    }
    if !site_resync_is_active(status)
        || status.buckets.iter().any(|bucket| bucket.status == "conflict")
        || !status
            .buckets
            .iter()
            .any(|bucket| matches!(bucket.status.as_str(), "pending" | "running" | "started"))
    {
        return Err(s3_error!(OperationAborted, "no matching active site resync"));
    }
    status.op_type = SITE_REPL_RESYNC_CANCEL.to_owned();
    status.state = "canceling".to_owned();
    status.updated_at = Some(OffsetDateTime::now_utc());
    Ok(())
}

async fn cancel(store: &Arc<ECStore>, state: &SiteReplicationState, local: &str, run: &str, etag: &str) -> S3Result<Plan> {
    let (peer, mut status) = recorded_site_resync_status(state.clone(), local, run)?;
    let previous = snapshot(state, local, &peer)?;
    let pool = current_replication_pool_handle().ok_or_else(unavailable)?;
    let mut changed = false;
    let created = status.created_at;
    for bucket in &mut status.buckets {
        if !matches!(bucket.status.as_str(), "pending" | "running" | "started" | "conflict") {
            continue;
        }
        let live = pool
            .get_bucket_resync_status(&bucket.bucket)
            .await
            .map_err(|_| unavailable())?;
        if observe_open_site_resync_bucket(bucket, run, created, &live) {
            status.updated_at = status.updated_at.max(bucket.updated_at);
            changed = true;
            continue;
        }
        // Unlike GET, cancellation cannot proceed on a recorded snapshot while
        // a different bucket resync works on a target and is not known to have
        // come later. An open bucket passes once that resync has ended.
        if live.targets_map.get(&bucket.target_arn).is_some_and(|target| {
            (!target.resync_id.is_empty() && target.resync_id != run && !site_bucket_resync_preceded(target, created))
                || (!target.bucket.is_empty() && target.bucket != bucket.bucket)
        }) {
            return Err(etag_mismatch());
        }
    }
    if changed {
        summarize_site_resync_progress(&mut status);
    }
    prepare_cancel(store.id, &peer, &mut status, etag)?;
    Ok(Plan { peer, previous, status })
}

impl Plan {
    async fn publish(&self, local: String) -> S3Result<()> {
        let previous = self.previous;
        let peer = self.peer.clone();
        let status = self.status.clone();
        update_site_replication_state(move |state| {
            if snapshot(state, &local, &peer)? != previous {
                return Err(etag_mismatch());
            }
            state.resync_status.insert(peer, status);
            Ok(())
        })
        .await
    }

    async fn drive(&mut self, guard: &WriteCommitGuard) -> S3Result<()> {
        let cancel = self.status.op_type == SITE_REPL_RESYNC_CANCEL;
        for index in 0..self.status.buckets.len() {
            let previous = &self.status.buckets[index];
            if !matches!(previous.status.as_str(), "pending" | "running" | "started") {
                continue;
            }
            if guard.is_lock_lost() {
                return Err(unavailable());
            }
            let result = if cancel {
                let canceled = cancel_recorded_site_bucket_resync(previous, &self.status.resync_id, self.status.generation).await;
                // No later request of this API finishes the cancel, so a run that is left at work would go on to its end.
                settle_site_bucket_resync_cancel(canceled, &self.status.resync_id).await
            } else {
                let started = start_site_bucket_resync(&previous.bucket, &previous.target_arn, &self.status.resync_id).await;
                // No later request of this API starts a bucket, so one that is left waiting would keep the run open.
                let mut result = settle_site_bucket_resync_start(started, &self.status.resync_id).await;
                if result.status == "conflict" {
                    // Another run has the target. This one was not admitted, and nothing here notices the end of the other.
                    result.status = "failed".to_owned();
                }
                result.created_at = previous.created_at;
                result.started_at = Some(OffsetDateTime::now_utc());
                result.updated_at = result.started_at;
                result.generation = self.status.generation;
                result.err_detail = summarize_peer_error_detail(&result.err_detail);
                result
            };
            self.status.buckets[index] = result;
            summarize_site_resync_status(&mut self.status, OffsetDateTime::now_utc());
            persist_site_resync_status(&self.peer, &self.status).await?;
        }
        Ok(())
    }
}

async fn execute(req: AdminRequest, store: Arc<ECStore>, key: Key, command: Command, guard: WriteCommitGuard) -> S3Result<Value> {
    let _lifecycle_guard = SiteReplicationLifecycleGuard::acquire().await?;
    super::removal::with_removal_admission(
        store.clone(),
        move || async move { execute_locked(req, store, key, command, guard).await },
    )
    .await
}

async fn execute_locked(
    req: AdminRequest,
    store: Arc<ECStore>,
    key: Key,
    command: Command,
    guard: WriteCommitGuard,
) -> S3Result<Value> {
    key.authorize(&req, &store).await?;
    let fingerprint = digest(&command)?;
    if let Some(record) = key.read(&store).await? {
        return record.replay(&req, &store, fingerprint).await;
    }
    if current_replication_pool_handle().is_none() || !deployment_methods(&req, &store).await.contains(&command.method()) {
        return Err(unavailable());
    }
    let local = current_deployment_id()
        .filter(|id| id == &store.id.to_string())
        .ok_or_else(unavailable)?;
    let state = load_site_replication_state().await?;
    let mut plan = match command {
        Command::Create { peer, buckets } => create(&store, &state, &local, peer, buckets).await?,
        Command::Cancel { run, etag } => cancel(&store, &state, &local, &run, &etag).await?,
    };
    key.authorize(&req, &store).await?;
    if guard.is_lock_lost() {
        return Err(unavailable());
    }
    let intent = Record::new(key, fingerprint, &plan)?;
    let admission = intent.admit(&store).await?;
    if guard.is_lock_lost() {
        return Err(unavailable());
    }
    plan.publish(local).await?;
    plan.drive(&guard).await?;
    let result = intent.complete(&req, &store, admission, &mut plan.status).await?;
    key.authorize(&req, &store).await?;
    Ok(result)
}

async fn submit(req: AdminRequest, id: Option<Uuid>, command: Command) -> S3Result<AdminResponse> {
    let store = app_context_from_envelope(req.envelope())
        .ok_or_else(unavailable)?
        .object_store();
    let owner = authorize(&req, &store).await?;
    let key = Key::new(store.id, owner, id, &command);
    let result = with_config_object_write_lock(store.clone(), key.lock(), move |guard| execute(req, store, key, command, guard))
        .await
        .map_err(|_| unavailable())??;
    owned_json_response(StatusCode::OK, &result)
}

#[async_trait::async_trait]
impl Operation for CreateSiteResyncV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query: CreateQuery = parse_query(req.uri().query())?;
        let id = request_id(query.request_id.as_deref())?;
        let body: Create = read_json_body_with_validated_query(&mut req, 16 * 1024).await?;
        submit(req, id, body.command()?).await
    }
}

#[async_trait::async_trait]
impl Operation for CancelSiteResyncV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let run = resource_id(params.get("resync").ok_or_else(|| s3_error!(InvalidArgument))?)?.to_owned();
        let body: Cancel = read_json_body(&mut req).await?;
        if !valid_etag(&body.etag) {
            return Err(s3_error!(InvalidArgument));
        }
        let id = request_id(body.request_id.as_deref())?;
        submit(req, id, Command::Cancel { run, etag: body.etag }).await
    }
}
