// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional edits of one deployed site. Origin changes may only promote
//! an existing two-plane registration, never a dispatch address from JSON.

use super::super::{
    PeerConnection, PendingEndpointRefresh, SiteReplicationLifecycleGuard, SyncStatus, canonical_endpoint,
    drive_pending_endpoint_refresh, fetch_peer_sr_info, peer_endpoint_refresh_requested, same_identity_endpoint,
    set_pending_endpoint_refresh,
};
use super::*;
use http::Uri;
use rustfs_s3_types::s3_error;
use rustfs_site_replication::admin_endpoint::SiteAdminEndpoint;
use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
mod tests;

pub(crate) struct UpdateReplicationSiteV5Handler;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Patch {
    name: String,
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    display_name: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    admin_endpoint: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    s3_endpoint: Option<String>,
    #[serde(default, deserialize_with = "options_object")]
    options: Option<Options>,
}

fn options_object<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<Option<Options>, D::Error> {
    named_fields(decoder).map(Some)
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Options {
    #[serde(default, deserialize_with = "present_value")]
    sync: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    replicate_ilm_expiry: Option<bool>,
    #[serde(default, deserialize_with = "present_value")]
    bandwidth_limit_per_bucket: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    bandwidth_set: Option<bool>,
}

impl Options {
    fn apply(&self, peer: &mut PeerInfo) -> S3Result<()> {
        if let Some(sync) = self.sync.as_deref() {
            peer.sync_state = match sync {
                "ENABLED" => SyncStatus::Enable,
                "DISABLED" => SyncStatus::Disable,
                _ => return Err(s3_error!(InvalidArgument)),
            };
        }
        if let Some(flag) = self.replicate_ilm_expiry {
            peer.replicate_ilm_expiry = flag;
        }
        match (self.bandwidth_limit_per_bucket.as_deref(), self.bandwidth_set) {
            (Some(raw), Some(set)) => {
                let limit = raw.parse::<u64>().map_err(|_| s3_error!(InvalidArgument))?;
                if limit.to_string() != raw || (!set && limit != 0) {
                    return Err(s3_error!(InvalidArgument));
                }
                peer.default_bandwidth.limit = limit;
                peer.default_bandwidth.set = set;
                peer.default_bandwidth.updated_at = Some(OffsetDateTime::now_utc());
            }
            (None, None) if self.sync.is_some() || self.replicate_ilm_expiry.is_some() => {}
            _ => return Err(s3_error!(InvalidArgument)),
        }
        Ok(())
    }
}

fn mismatch() -> S3Error {
    s3_error!(PreconditionFailed, "site endpoints must match the verified deployment registration")
}

fn row<'a>(view: &'a Value, name: &str) -> S3Result<&'a Value> {
    view["sites"]
        .as_array()
        .and_then(|sites| sites.iter().find(|item| item["name"] == name))
        .ok_or_else(|| s3_error!(NoSuchResource))
}

impl Patch {
    fn validate(&self, id: &str, mask: &str) -> S3Result<()> {
        let mut selected = BTreeSet::new();
        for field in mask.split(',') {
            if !selected.insert(field) {
                return Err(s3_error!(InvalidArgument));
            }
        }
        for (field, present) in [
            ("displayName", self.display_name.is_some()),
            ("adminEndpoint", self.admin_endpoint.is_some()),
            ("s3Endpoint", self.s3_endpoint.is_some()),
            ("options", self.options.is_some()),
        ] {
            if selected.remove(field) != present {
                return Err(s3_error!(InvalidArgument));
            }
        }
        if !selected.is_empty()
            || self.name != format!("replicationSites/{id}")
            || !valid_etag(&self.etag)
            || self
                .display_name
                .as_ref()
                .is_some_and(|s| s.is_empty() || s.trim() != s || s.len() > 255 || s.chars().any(char::is_control))
        {
            return Err(s3_error!(InvalidArgument));
        }
        for origin in [self.s3_endpoint.as_deref(), self.admin_endpoint.as_deref()]
            .into_iter()
            .flatten()
        {
            if !url::Url::parse(origin).is_ok_and(|u| {
                matches!(u.scheme(), "http" | "https")
                    && u.has_host()
                    && u.username().is_empty()
                    && u.password().is_none()
                    && u.query().is_none()
                    && u.fragment().is_none()
                    && u.path() == "/"
                    && origin.trim() == origin
                    && (canonical_endpoint(origin) == origin || u.as_str().trim_end_matches('/') == origin)
            }) {
                return Err(s3_error!(InvalidArgument));
            }
        }
        Ok(())
    }

    fn prepare(
        &self,
        id: &str,
        state: &SiteReplicationState,
        bindings: &BTreeMap<Uuid, SiteAdminEndpoint>,
    ) -> S3Result<PeerInfo> {
        let mut peer = state.peers.get(id).ok_or_else(|| s3_error!(NoSuchResource))?.clone();
        let current = health_v5::registered_topology(state, bindings)?;
        if row(&current, &self.name)?["etag"] != self.etag {
            return Err(etag_mismatch());
        }
        if !state.enabled()
            || state.removal_pending()
            || state.pending_rotation.is_some()
            || pending_endpoint_refresh(state).is_some()
            || state.service_account_access_key.is_empty()
            || state.edit_generation == u64::MAX
        {
            return Err(unavailable());
        }
        if let Some(name) = &self.display_name {
            if state.peers.iter().any(|(other, p)| other != id && p.name == *name) {
                return Err(s3_error!(InvalidArgument));
            }
            peer.name.clone_from(name);
        }
        if let Some(options) = &self.options {
            options.apply(&mut peer)?;
        }
        if let Some(origin) = &self.s3_endpoint {
            if state
                .peers
                .iter()
                .any(|(other, p)| other != id && same_identity_endpoint(&p.endpoint, origin))
            {
                return Err(mismatch());
            }
            peer.endpoint.clone_from(origin);
        }
        let registered = Uuid::try_parse(id).ok().and_then(|key| bindings.get(&key));
        if let Some(registration) = registered {
            if self
                .admin_endpoint
                .as_deref()
                .is_some_and(|origin| canonical_endpoint(origin) != canonical_endpoint(registration.admin_origin()))
                || canonical_endpoint(&peer.endpoint) != canonical_endpoint(registration.data_origin())
            {
                return Err(mismatch());
            }
        } else if self.admin_endpoint.is_some() || self.s3_endpoint.is_some() {
            return Err(mismatch());
        }
        admin_endpoint::validate_registered_peer(bindings, &peer)?;
        // The v3 endpoint-refresh journal pins only the peer transport.
        // Keep other configuration changes separate from this migration.
        if peer_endpoint_refresh_requested(state, &peer) && (self.display_name.is_some() || self.options.is_some()) {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(peer)
    }

    fn result(&self, view: &Value, read: bool) -> S3Result<Value> {
        let item = row(view, &self.name)?;
        let mut output = if read {
            item.clone()
        } else {
            // Add can edit a site without permission to inspect its other
            // fields. Replays apply the caller's current read authorization.
            let mut limited = json!({"name":self.name,"etag":item["etag"],"detailsStatus":{"state":"PERMISSION_DENIED"}});
            if let Some(value) = &self.display_name {
                limited["displayName"] = json!(value);
            }
            if let Some(value) = &self.s3_endpoint {
                limited["s3Endpoint"] = json!(value);
            }
            if let Some(value) = &self.admin_endpoint {
                limited["adminEndpoint"] = json!(value);
            }
            if let Some(sync) = self.options.as_ref().and_then(|o| o.sync.as_ref()) {
                limited["state"] = json!(sync);
            }
            limited
        };
        if let Some(status) = view.get("propagationStatus") {
            output["propagationStatus"] = status.clone();
        }
        Ok(output)
    }
}

async fn confirm(peer: &PeerInfo, state: &SiteReplicationState) -> S3Result<()> {
    let id = Uuid::try_parse(&peer.deployment_id).map_err(|_| mismatch())?;
    let secret = site_replicator_service_account_secret(&state.service_account_access_key).await?;
    let uri = Uri::from_static("/rustfs/admin/peer/v5/siteReplication/metadata?peer-state=true");
    let info = fetch_peer_sr_info(peer, state, &secret, &uri).await.map_err(|_| mismatch())?;
    if info.deployment_id != peer.deployment_id {
        return Err(mismatch());
    }
    admin_endpoint::confirm_data_origin(&PeerConnection::try_from(peer)?, id, &state.service_account_access_key, &secret).await?;
    Ok(())
}

enum Work {
    Edit(Distribution),
    Refresh(Box<(SiteReplicationState, PendingEndpointRefresh)>),
}

impl Work {
    async fn deliver(self) -> S3Result<bool> {
        match self {
            Self::Edit(task) => Ok(matches!(tokio::time::timeout(Duration::from_secs(5), task.deliver()).await, Ok(Ok(true)))),
            Self::Refresh(work) => {
                let (state, pending) = *work;
                let (_, done) = drive_pending_endpoint_refresh(&state, &pending)
                    .await
                    .map_err(|_| unavailable())?;
                if !done {
                    return Err(unavailable());
                }
                Ok(true)
            }
        }
    }
}

fn stage(
    state: &mut SiteReplicationState,
    peer: PeerInfo,
    local: String,
    bindings: &BTreeMap<Uuid, SiteAdminEndpoint>,
) -> S3Result<(Value, Work)> {
    if !state.peers.contains_key(&local) {
        return Err(unavailable());
    }
    let generation = next_peer_edit_generation(state);
    let now = OffsetDateTime::now_utc();
    let stamp = match state.updated_at {
        Some(previous) if previous >= now => previous.checked_add(time::Duration::nanoseconds(1)).ok_or_else(unavailable)?,
        _ => now,
    };
    if peer_endpoint_refresh_requested(state, &peer) {
        let after = edit_state(state.clone(), peer.clone(), None);
        let response = health_v5::topology(&after, bindings)?;
        let pending = PendingEndpointRefresh {
            id: Uuid::new_v4().to_string(),
            peer,
            remote_peers: state.peers.clone(),
            ..Default::default()
        };
        set_pending_endpoint_refresh(state, pending.clone())?;
        state.updated_at = Some(stamp);
        return Ok((response, Work::Refresh(Box::new((state.clone(), pending)))));
    }
    // The durable v3 retry event is per destination and carries one
    // generation. Do not overwrite a previous outstanding member edit.
    if state
        .retry_queue
        .iter()
        .any(|item| item.path == SITE_REPLICATION_PEER_EDIT_PATH)
    {
        return Err(s3_error!(OperationAborted, "a site edit is still propagating"));
    }
    let edited = peer.deployment_id.clone();
    if edited == local {
        state.name.clone_from(&peer.name);
    }
    *state = edit_state(std::mem::take(state), peer, None);
    state.updated_at = Some(stamp);
    let response = health_v5::topology(state, bindings)?;
    let mut task = schedule(state, local, generation)?;
    task.member = Some(
        task.peers
            .iter()
            .position(|p| p.deployment_id == edited)
            .ok_or_else(unavailable)?,
    );
    Ok((response, Work::Edit(task)))
}

struct Update {
    id: String,
    patch: Patch,
    key: Key,
}

impl Update {
    async fn response(&self, req: &AdminRequest, store: &Arc<ECStore>, result: &Value) -> S3Result<Value> {
        self.key.check_owner(req, store).await?;
        let read = match validate_site_replication_admin_request(req, AdminAction::SiteReplicationInfoAction).await {
            Ok(_) => true,
            Err(error) if error.code() == &S3ErrorCode::AccessDenied => false,
            Err(error) => return Err(error),
        };
        self.patch.result(result, read)
    }

    async fn execute(self, req: AdminRequest, store: Arc<ECStore>, guard: WriteCommitGuard) -> S3Result<Value> {
        let key = self.key;
        key.check_owner(&req, &store).await?;
        let digest = Sha256::digest(serde_json::to_vec(&self.patch).map_err(|_| unavailable())?).into();
        if let Some(receipt) = key.read(&store).await? {
            let result = receipt.replay(digest).await?;
            return self.response(&req, &store, &result).await;
        }
        let _lifecycle = SiteReplicationLifecycleGuard::acquire().await?;
        super::super::removal::with_removal_admission(store.clone(), move || async move {
            self.execute_locked(req, store, guard, digest).await
        })
        .await
    }

    async fn execute_locked(
        self,
        req: AdminRequest,
        store: Arc<ECStore>,
        guard: WriteCommitGuard,
        digest: [u8; 32],
    ) -> S3Result<Value> {
        let key = self.key;
        if !deployment_methods(&req, &store).await.contains(&key.method.name()) {
            return Err(unavailable());
        }
        let local = current_deployment_id()
            .filter(|id| id == &store.id.to_string())
            .ok_or_else(unavailable)?;
        let state = load_site_replication_state().await?;
        let peer = self
            .patch
            .prepare(&self.id, &state, &admin_endpoint::registered_peers().await?)?;
        confirm(&peer, &state).await?;
        key.check_owner(&req, &store).await?;
        let writer = store.clone();
        let (record, tag, work, update) = with_site_replication_state_transaction(move |mut state| async move {
            // Registration holds a state read lock. Re-check both the
            // candidate's binding revision and its etag at publication.
            let bindings = admin_endpoint::registered_peers().await?;
            let peer = self.patch.prepare(&self.id, &state, &bindings)?;
            let (response, work) = stage(&mut state, peer, local, &bindings)?;
            let record = Record::new(key, digest, response);
            if guard.is_lock_lost() {
                return Err(unavailable());
            }
            let tag = record.admit(&writer).await?;
            if guard.is_lock_lost() {
                return Err(unavailable());
            }
            Ok(((record, tag, work, self), Some(state)))
        })
        .await?;
        let refresh = matches!(&work, Work::Refresh(_));
        let delivered = work.deliver().await?;
        if refresh {
            // A peer removal can settle the v3 journal without promoting
            // this endpoint. Require the exact reserved topology revision.
            record.verify_commit().await?;
        }
        let result = record.finish(&store, tag, Some(delivered)).await?;
        update.response(&req, &store, &result).await
    }
}

#[async_trait::async_trait]
impl Operation for UpdateReplicationSiteV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let id = resource_id(params.get("site").ok_or_else(|| s3_error!(InvalidArgument))?)?.to_owned();
        let query: UpdateQuery = parse_query(req.uri().query())?;
        let request = request_id(query.request_id.as_deref())?;
        let patch: Patch = read_json_body_with_validated_query(&mut req, 16 * 1024).await?;
        patch.validate(&id, &query.update_mask)?;
        let store = app_context_from_envelope(req.envelope())
            .ok_or_else(unavailable)?
            .object_store();
        let owner = Method::Member.owner(&req, &store).await?;
        let key = Key::new(store.id, owner, request, Method::Member);
        let update = Update { id, patch, key };
        let result = with_config_object_write_lock(store.clone(), key.lock(), move |guard| update.execute(req, store, guard))
            .await
            .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &result)
    }
}
