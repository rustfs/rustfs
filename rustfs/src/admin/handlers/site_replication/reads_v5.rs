// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read the existing peer-state and repair documents without copying the
//! inventories, peer credentials or repair admission tokens into Admin v5.

use super::{
    AdminAction, AdminRequest, AdminResponse, Operation, Params, PeerAdminRequest, PeerInfo, S3Result,
    SITE_REMOVE_V2_CAPABILITY_PATH, SRInfo, SiteReplicationState, admin_endpoint, app_context_from_envelope,
    current_deployment_id, fetch_peer_sr_info, load_site_replication_state, owned_json_response,
    read_site_replication_repair_state, reject_site_replicator_on_public_admin, runtime_peer_admin_connection,
    site_replicator_service_account_secret,
};
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::handlers::admin_v5::deployment_methods;
use crate::admin::handlers::operation_claims_v5::credential_digest;
use crate::admin::handlers::pagination_v5::{parse_query, valid_id};
use crate::admin::handlers::site_resync_v5::check_context;
use crate::admin::runtime_sources::AppContext;
use http::{StatusCode, Uri};
use rustfs_policy::policy::action::Action;
use rustfs_s3_types::{S3Error, s3_error};
use rustfs_site_replication::{SiteReplicationRepairOperation, SiteReplicationRepairState, build_sr_peer_state_info};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::Duration;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

#[cfg(test)]
mod tests;

pub(crate) struct GetSiteReplicationMetadataV5Handler;
pub(crate) struct GetSiteRepairStatusV5Handler;
pub(crate) struct GetSiteRemovalCapabilitiesV5Handler;

const REPAIR_PREFIX: &str = "repair-site-replication-";
const PEER_STATE: &str = "/rustfs/admin/peer/v5/siteReplication/metadata?peer-state=true";
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    site: Option<String>,
}

fn filter(raw: Option<&str>) -> S3Result<Option<String>> {
    let input: Query = parse_query(raw)?;
    input
        .site
        .map(|name| {
            let id = name.strip_prefix("replicationSites/").unwrap_or(&name);
            if !valid_id(id) || id.len() > 255 {
                return Err(s3_error!(InvalidArgument));
            }
            Ok(id.to_owned())
        })
        .transpose()
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

async fn authorize(req: &AdminRequest, action: AdminAction) -> S3Result<(Arc<AppContext>, [u8; 32])> {
    if !req.body_is_known_empty() {
        return Err(s3_error!(InvalidArgument));
    }
    let context = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    check_context(req, &context)?;
    let repair = action == AdminAction::SiteReplicationOperationAction;
    let cred = authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        vec![Action::AdminAction(action)],
        AdminResourceScope::bucket_object("", ""),
    )
    .await?;
    if repair {
        reject_site_replicator_on_public_admin(&cred)?;
    }
    Ok((context, credential_digest(&cred)))
}

fn selected<'a>(state: &'a SiteReplicationState, id: &str) -> S3Result<&'a PeerInfo> {
    let peer = state.peers.get(id).ok_or_else(|| s3_error!(NoSuchResource))?;
    if peer.deployment_id != id {
        return Err(unavailable());
    }
    Ok(peer)
}

fn timestamp(time: OffsetDateTime) -> S3Result<String> {
    time.format(&Rfc3339).map_err(|_| unavailable())
}

fn metadata_document(info: &SRInfo) -> S3Result<Value> {
    // The local deployment ID is separately protected by ServerInfo. Return
    // only a stable revision of the peer configuration, even for legacy peers
    // that include their entire metadata inventory in the response.
    let bytes = serde_json::to_vec(&(info.enabled, &info.state.peers, info.state.updated_at)).map_err(|_| unavailable())?;
    let revision = format!("\"{}\"", faster_hex::hex_string(&Sha256::digest(bytes)));
    Ok(json!({"name":"siteReplication/metadata","revision":revision,"sampleTime":timestamp(OffsetDateTime::now_utc())?}))
}

async fn metadata(state: &SiteReplicationState, site: Option<&str>) -> S3Result<Value> {
    let peer = site.map(|id| selected(state, id)).transpose()?;
    if !state.enabled() {
        return metadata_document(&build_sr_peer_state_info(state, &PeerInfo::default()));
    }
    let local_id = current_deployment_id()
        .filter(|id| state.peers.contains_key(id))
        .ok_or_else(unavailable)?;
    let local = selected(state, &local_id)?;
    let Some(peer) = peer.filter(|peer| peer.deployment_id != local_id) else {
        return metadata_document(&build_sr_peer_state_info(state, local));
    };
    let secret = site_replicator_service_account_secret(&state.service_account_access_key)
        .await
        .map_err(|_| unavailable())?;
    let uri = Uri::from_static(PEER_STATE);
    let info = tokio::time::timeout(PROBE_TIMEOUT, fetch_peer_sr_info(peer, state, &secret, &uri))
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())?;
    peer_metadata(peer, &info)
}

fn peer_metadata(peer: &PeerInfo, info: &SRInfo) -> S3Result<Value> {
    if info.deployment_id != peer.deployment_id {
        return Err(unavailable());
    }
    metadata_document(info)
}

#[async_trait::async_trait]
impl Operation for GetSiteReplicationMetadataV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let site = filter(req.uri().query())?;
        let (context, _) = authorize(&req, AdminAction::SiteReplicationInfoAction).await?;
        let state = load_site_replication_state().await?;
        let result = metadata(&state, site.as_deref()).await?;
        check_context(&req, &context)?;
        owned_json_response(StatusCode::OK, &result)
    }
}

#[derive(Default)]
struct Totals {
    planned: usize,
    succeeded: usize,
    failed: usize,
}

impl Totals {
    fn read(operation: &SiteReplicationRepairOperation, site: Option<&str>) -> S3Result<Self> {
        let mut result = Self::default();
        for (id, peer) in &operation.sites {
            if site.is_some_and(|filter| filter != id) {
                continue;
            }
            if peer.deployment_id != *id {
                return Err(unavailable());
            }
            for family in peer.families.values() {
                let planned = family.planned.checked_add(family.left_out).ok_or_else(unavailable)?;
                if family
                    .succeeded
                    .checked_add(family.failed)
                    .is_none_or(|attempted| attempted > planned)
                {
                    return Err(unavailable());
                }
                result.planned = result.planned.checked_add(planned).ok_or_else(unavailable)?;
                result.succeeded = result.succeeded.checked_add(family.succeeded).ok_or_else(unavailable)?;
                result.failed = result.failed.checked_add(family.failed).ok_or_else(unavailable)?;
            }
        }
        Ok(result)
    }

    fn state(&self, raw: &str, filtered: bool) -> &'static str {
        match raw {
            "running" => "RUNNING",
            "success" if self.succeeded == self.planned => "SUCCEEDED",
            "partial" if self.failed > 0 => "PARTIAL",
            "partial" if filtered && self.succeeded == self.planned => "SUCCEEDED",
            "partial" if filtered => "PENDING",
            "failed" => "FAILED",
            _ => "UNKNOWN",
        }
    }

    fn failure() -> Value {
        json!({"field":"sites","reason":"REPAIR_FAILED"})
    }
}

fn latest<'a>(
    ledger: &'a SiteReplicationRepairState,
    site: Option<&str>,
) -> S3Result<Option<&'a SiteReplicationRepairOperation>> {
    let latest = ledger
        .operations
        .iter()
        .filter(|(_, operation)| site.is_none_or(|site| operation.sites.contains_key(site)))
        .max_by_key(|(id, op)| (op.status == "running", op.updated_at.or(op.created_at), *id));
    let Some((id, operation)) = latest else { return Ok(None) };
    if operation.operation_id != *id || !valid_operation_id(id) {
        return Err(unavailable());
    }
    Ok(Some(operation))
}

fn valid_operation_id(raw: &str) -> bool {
    // The v3 API accepted any UUID version and normalized it to hyphenated form.
    Uuid::try_parse(raw).is_ok_and(|id| id.to_string() == raw)
}

fn repair_status(enabled: bool, operation: Option<&SiteReplicationRepairOperation>, site: Option<&str>) -> S3Result<Value> {
    let mut result = json!({"name":"siteReplication/repairStatus","progress":{"state":if enabled {"IDLE"}else{"DISABLED"}}});
    if enabled && let Some(operation) = operation {
        let totals = Totals::read(operation, site)?;
        result["operation"] = json!(format!("operations/{REPAIR_PREFIX}{}", operation.operation_id));
        let progress = &mut result["progress"];
        progress["state"] = json!(totals.state(&operation.status, site.is_some()));
        progress["completed"] = json!(totals.succeeded.to_string());
        progress["total"] = json!(totals.planned.to_string());
        if totals.failed > 0 {
            progress["lastError"] = Totals::failure();
        }
        if let Some(at) = operation.updated_at.or(operation.created_at) {
            progress["updateTime"] = json!(timestamp(at)?);
        }
    }
    Ok(result)
}

#[async_trait::async_trait]
impl Operation for GetSiteRepairStatusV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let site = filter(req.uri().query())?;
        let (context, owner) = authorize(&req, AdminAction::SiteReplicationOperationAction).await?;
        let state = load_site_replication_state().await?;
        if let Some(id) = &site {
            selected(&state, id)?;
        }
        let result = if state.enabled() {
            let mut ledger = read_site_replication_repair_state().await?;
            let scoped = super::repair_v5::owned_ledger(&owner, context.object_store().id).await?;
            ledger.operations.extend(scoped.operations);
            repair_status(true, latest(&ledger, site.as_deref())?, site.as_deref())?
        } else {
            repair_status(false, None, None)?
        };
        check_context(&req, &context)?;
        owned_json_response(StatusCode::OK, &result)
    }
}

pub(super) fn site_rows(operation: &SiteReplicationRepairOperation, preview: bool) -> S3Result<Vec<Value>> {
    operation
        .sites
        .keys()
        .map(|id| {
            let totals = Totals::read(operation, Some(id))?;
            Ok(json!({
                "site":format!("replicationSites/{id}"),"planned":totals.planned.to_string(),
                "completed":totals.succeeded.to_string(),"failed":totals.failed.to_string(),
                "state":if preview {"VALIDATED"}else{totals.state(&operation.status,true)}
            }))
        })
        .collect()
}

pub(super) fn render_operation(operation: &SiteReplicationRepairOperation) -> S3Result<Value> {
    let totals = Totals::read(operation, None)?;
    let state = totals.state(&operation.status, false);
    let mut result = json!({
        "name":format!("operations/{REPAIR_PREFIX}{}",operation.operation_id),
        "done":matches!(state,"SUCCEEDED"|"PARTIAL"|"FAILED"),
        "metadata":{"target":"siteReplication/repairStatus","state":state,"cancelable":false,"resultsAvailable":false}
    });
    if let Some(created) = operation.created_at {
        result["metadata"]["createTime"] = json!(timestamp(created)?);
    }
    if let Some(updated) = operation.updated_at {
        result["metadata"]["updateTime"] = json!(timestamp(updated)?);
    }
    if state == "FAILED" {
        let details = if operation.binding.is_some() {
            site_rows(operation, false)?
        } else {
            Vec::new()
        };
        result["error"] = json!({"code":13,"message":"The site repair failed.","details":details});
    } else if result["done"] == true {
        result["response"] = json!({"completed":totals.succeeded.to_string(),"failed":totals.failed.to_string()});
        if operation.binding.is_some() {
            result["response"]["sites"] = json!(site_rows(operation, false)?);
        }
        if totals.failed > 0 {
            result["response"]["failures"] = json!([Totals::failure()]);
        }
    }
    Ok(result)
}

/// Legacy repair records have no submitter index. Match the supplied task ID
/// exactly and reauthorize against the original global repair action.
pub(in crate::admin::handlers) async fn repair_operation(req: &AdminRequest, name: &str) -> S3Result<Option<Value>> {
    let Some(id) = name.strip_prefix(REPAIR_PREFIX) else { return Ok(None) };
    let (context, owner) = authorize(req, AdminAction::SiteReplicationOperationAction).await?;
    if !valid_operation_id(id) {
        return Err(s3_error!(NoSuchKey));
    }
    let scoped = super::repair_v5::owned_ledger(&owner, context.object_store().id).await?;
    let ledger = if scoped.operations.contains_key(id) {
        scoped
    } else {
        read_site_replication_repair_state().await?
    };
    let repair = ledger
        .operations
        .get(id)
        .filter(|op| op.operation_id == id)
        .ok_or_else(|| s3_error!(NoSuchKey))?;
    let result = render_operation(repair)?;
    check_context(req, &context)?;
    Ok(Some(result))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Capability {
    contract_version: u64,
    durable_cleanup: bool,
    #[serde(default)]
    all_peers: bool,
}

fn unsupported(status: StatusCode, body: &[u8]) -> Option<&'static str> {
    match status {
        StatusCode::OK => match serde_json::from_slice::<Capability>(body) {
            Ok(Capability {
                contract_version: 2,
                durable_cleanup: true,
                all_peers: true,
            }) => None,
            Ok(_) => Some("UNSUPPORTED"),
            Err(_) => Some("UNAVAILABLE"),
        },
        StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED => Some("UNSUPPORTED"),
        _ => Some("UNAVAILABLE"),
    }
}

async fn peer_blocker(peer: &PeerInfo, access_key: &str, secret: &str) -> S3Result<Option<&'static str>> {
    // Both probes must use the same verified management connection. A
    // registered origin may have been reassigned to another deployment.
    let connection = runtime_peer_admin_connection(peer).await?;
    let body = PeerAdminRequest::get(&connection, PEER_STATE, access_key)
        .send_get(secret)
        .await?;
    let info: SRInfo = serde_json::from_slice(&body).map_err(|_| unavailable())?;
    if info.deployment_id != peer.deployment_id {
        return Ok(Some("IDENTITY_MISMATCH"));
    }
    let path = format!("{SITE_REMOVE_V2_CAPABILITY_PATH}?all-peers=true");
    let (status, body) = PeerAdminRequest::get(&connection, &path, access_key)
        .send_raw::<()>(secret, None)
        .await?;
    Ok(unsupported(status, &body))
}

fn capabilities(reasons: impl IntoIterator<Item = &'static str>) -> Value {
    // SiteReplicationRemove alone need not grant access to peer details.
    let blockers: Vec<_> = reasons
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .map(|reason| json!({"field":"replicationSites","reason":reason}))
        .collect();
    let mut result = json!({"name":"siteReplication/removalCapabilities","supported":blockers.is_empty()});
    if !blockers.is_empty() {
        result["blockers"] = json!(blockers);
    }
    result
}

async fn registered_topology(state: &SiteReplicationState) -> S3Result<Value> {
    super::health_v5::topology(state, &admin_endpoint::registered_peers().await?)
}

pub(super) async fn removal_capabilities(req: &AdminRequest, context: &AppContext, method: &str) -> S3Result<Value> {
    let state = load_site_replication_state().await?;
    if state.removal_pending() {
        return Ok(capabilities(["REMOVAL_PENDING"]));
    }
    if !state.enabled() {
        return Ok(capabilities(["NOT_CONFIGURED"]));
    }
    let Some(local) = current_deployment_id().filter(|id| state.peers.contains_key(id)) else {
        return Ok(capabilities(["LOCAL_IDENTITY_UNAVAILABLE"]));
    };
    // Consult the cluster's capability intersection via RPC, not S3 origins.
    if !crate::admin::handlers::admin_v5::single_node_deployment(&context.object_store())
        || !deployment_methods(req, &context.object_store()).await.contains(&method)
    {
        return Ok(capabilities(["LOCAL_SUPPORT_UNCONFIRMED"]));
    }
    if state.pending_rotation.is_some() || super::pending_endpoint_refresh(&state).is_some() {
        return Ok(capabilities(["TOPOLOGY_CHANGED"]));
    }
    let Ok(snapshot) = registered_topology(&state).await else {
        return Ok(capabilities(["REGISTRATION_UNAVAILABLE"]));
    };
    let access_key = &state.service_account_access_key;
    let Ok(secret) = site_replicator_service_account_secret(access_key).await else {
        return Ok(capabilities(["UNAVAILABLE"]));
    };
    if access_key.is_empty() || secret.is_empty() {
        return Ok(capabilities(["UNAVAILABLE"]));
    }
    let remote: Vec<_> = state.peers.values().filter(|peer| peer.deployment_id != local).collect();
    let mut blockers = Vec::new();
    for chunk in remote.chunks(8) {
        let jobs = chunk
            .iter()
            .map(|peer| tokio::time::timeout(PROBE_TIMEOUT, peer_blocker(peer, access_key, &secret)));
        for probe in futures::future::join_all(jobs).await {
            match probe {
                Ok(Ok(None)) => {}
                Ok(Ok(Some(reason))) => blockers.push(reason),
                _ => blockers.push("UNAVAILABLE"),
            }
        }
    }
    let current = load_site_replication_state().await?;
    if current.removal_pending()
        || current_deployment_id().as_ref() != Some(&local)
        || !registered_topology(&current).await.is_ok_and(|value| value == snapshot)
    {
        blockers.push("TOPOLOGY_CHANGED");
    }
    Ok(capabilities(blockers))
}

#[async_trait::async_trait]
impl Operation for GetSiteRemovalCapabilitiesV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.uri().query().is_some_and(|query| !query.is_empty()) {
            return Err(s3_error!(InvalidArgument));
        }
        let (context, _) = authorize(&req, AdminAction::SiteReplicationRemoveAction).await?;
        let result = removal_capabilities(&req, &context, "GetSiteRemovalCapabilities").await?;
        check_context(&req, &context)?;
        owned_json_response(StatusCode::OK, &result)
    }
}
