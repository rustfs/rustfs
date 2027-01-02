// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read-only site topology and scoped, paginated drift across reachable sites.

use super::{
    AdminAction, AdminRequest, AdminResponse, Operation, Params, PeerInfo, S3ErrorCode, S3Result, SRInfo, SRStatusInfo,
    SiteReplicationState, SyncStatus, admin_endpoint, app_context_from_envelope, build_sr_info, canonical_endpoint,
    current_deployment_id, fetch_peer_sr_info, filter_sr_info, load_site_replication_state, merge_bucket_status_info,
    merge_policy_status_info, owned_json_response, prune_in_sync_status_details, site_replicator_service_account_secret,
    sr_status_options,
};
use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials_with_context,
    authorize_authenticated_admin_envelope_with_context_and_scope,
};
use crate::admin::handlers::pagination_v5::{PageScope, invalid_page_token, page_size, parse_query, valid_id};
use crate::admin::handlers::site_resync_v5::check_context;
use hmac::{Hmac, KeyInit, Mac};
use http::{StatusCode, Uri};
use rustfs_policy::policy::action::Action;
use rustfs_s3_types::s3_error;
use rustfs_site_replication::admin_endpoint::SiteAdminEndpoint;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

pub(crate) struct GetSiteReplicationV5Handler;
pub(crate) struct GetSiteReplicationStatusV5Handler;

#[derive(Deserialize, Default)]
#[serde(rename_all = "UPPERCASE")]
enum View {
    #[default]
    Basic,
    Health,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InfoQuery {
    #[serde(default)]
    view: View,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StatusQuery {
    site: Option<String>,
    bucket: Option<String>,
    policy: Option<String>,
    user: Option<String>,
    group: Option<String>,
    #[serde(skip_serializing)]
    page_size: Option<String>,
    #[serde(skip_serializing)]
    page_token: Option<String>,
}

impl StatusQuery {
    fn parse(raw: Option<&str>) -> S3Result<Self> {
        let mut q: Self = parse_query(raw)?;
        for (input, collection) in [
            (&mut q.site, "replicationSites/"),
            (&mut q.bucket, "buckets/"),
            (&mut q.policy, "policies/"),
            (&mut q.user, "users/"),
            (&mut q.group, "groups/"),
        ] {
            if let Some(value) = input {
                let id = value.strip_prefix(collection).unwrap_or(value);
                if !valid_id(id) || id.len() > 255 {
                    return Err(s3_error!(InvalidArgument));
                }
                *value = id.to_owned();
            }
        }
        Ok(q)
    }

    // Send only the v3 selectors understood by peer metainfo. Page tokens,
    // host-specific filters and the caller's credentials stay on this server.
    fn inventory_uri(&self) -> S3Result<Uri> {
        let selected = [
            ("bucket", self.bucket.as_deref()),
            ("policy", self.policy.as_deref()),
            ("user", self.user.as_deref()),
            ("group", self.group.as_deref()),
        ];
        let mut fields = selected.iter().filter_map(|(k, v)| v.map(|v| (*k, v)));
        let Some((kind, id)) = fields.next() else {
            return Ok(Uri::from_static(
                "/?buckets=true&policies=true&users=true&groups=true&ilm-expiry-rules=true",
            ));
        };
        let mut query = url::form_urlencoded::Serializer::new(String::new());
        if fields.next().is_none() {
            query.append_pair("entity", kind).append_pair("entityvalue", id);
        } else {
            for (option, enabled) in [
                ("buckets", self.bucket.is_some()),
                ("policies", self.policy.is_some()),
                ("users", self.user.is_some()),
                ("groups", self.group.is_some()),
            ] {
                if enabled {
                    query.append_pair(option, "true");
                }
            }
        }
        format!("/?{}", query.finish())
            .parse()
            .map_err(|_| s3_error!(InvalidArgument))
    }

    fn includes(&self, filter: &Option<String>, id: &str) -> bool {
        filter.as_deref().map_or_else(
            || self.bucket.is_none() && self.policy.is_none() && self.user.is_none() && self.group.is_none(),
            |target| target == id,
        )
    }
}

#[derive(Default)]
struct Access {
    identity: bool,
    queue: bool,
    resync: bool,
}

async fn access(req: &AdminRequest, identity: bool, health: bool) -> S3Result<Access> {
    let cred = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
    let (caller, owner) = authenticate_envelope_credentials_with_context(cred, req.envelope()).await?;
    let authorize = |action| {
        authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            &caller,
            owner,
            vec![Action::AdminAction(action)],
            AdminResourceScope::bucket_object("", ""),
        )
    };
    authorize(AdminAction::SiteReplicationInfoAction).await?;
    let granted = |decision: S3Result<()>| match decision {
        Ok(()) => Ok(true),
        Err(error) if error.code() == &S3ErrorCode::AccessDenied => Ok(false),
        Err(error) => Err(error),
    };
    Ok(Access {
        identity: identity && granted(authorize(AdminAction::ServerInfoAdminAction).await)?,
        queue: health && granted(authorize(AdminAction::SiteReplicationOperationAction).await)?,
        resync: health && granted(authorize(AdminAction::SiteReplicationResyncAction).await)?,
    })
}

fn revision(value: &impl Serialize) -> S3Result<String> {
    let bytes = serde_json::to_vec(value).map_err(|_| s3_error!(ServiceUnavailable))?;
    Ok(format!("\"{}\"", faster_hex::hex_string(&Sha256::digest(bytes))))
}

pub(super) fn topology(state: &SiteReplicationState, endpoints: &BTreeMap<Uuid, SiteAdminEndpoint>) -> S3Result<Value> {
    topology_view(state, endpoints, false)
}

// Registration proves both origins before an endpoint refresh changes the
// stored peer. Let the reader see that intermediate revision without routing
// traffic to it. All ordinary writes still use the strict topology above.
pub(super) fn registered_topology(
    state: &SiteReplicationState,
    endpoints: &BTreeMap<Uuid, SiteAdminEndpoint>,
) -> S3Result<Value> {
    topology_view(state, endpoints, true)
}

fn topology_view(
    state: &SiteReplicationState,
    endpoints: &BTreeMap<Uuid, SiteAdminEndpoint>,
    allow_staged: bool,
) -> S3Result<Value> {
    let generation = revision(&(state.edit_generation, &state.applied_edit_generations))?;
    let mut sites = Vec::with_capacity(state.peers.len());
    for (id, peer) in &state.peers {
        if !valid_id(id) || peer.deployment_id != *id {
            return Err(s3_error!(ServiceUnavailable));
        }
        let registered = Uuid::parse_str(id).ok().and_then(|id| endpoints.get(&id));
        let sync = match peer.sync_state {
            SyncStatus::Enable => "ENABLED",
            SyncStatus::Disable => "DISABLED",
            SyncStatus::Unknown => "UNKNOWN",
        };
        // Only configuration contributes to the revision. Retry progress,
        // reachability, queue counters and resync samples change independently.
        let etag = revision(&(id, peer, registered.map(SiteAdminEndpoint::revision), &generation))?;
        let data_origin = canonical_endpoint(&peer.endpoint);
        if !url::Url::parse(&data_origin).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https") && url.has_host() && url.username().is_empty() && url.password().is_none()
        }) {
            return Err(s3_error!(ServiceUnavailable));
        }
        let mut row = json!({
            "name":format!("replicationSites/{id}"),"displayName":peer.name,
            "s3Endpoint":data_origin,"state":sync,"etag":etag,
            "options":{"replicateIlmExpiry":peer.replicate_ilm_expiry,"sync":sync,
                "bandwidthLimitPerBucket":peer.default_bandwidth.limit.to_string(),"bandwidthSet":peer.default_bandwidth.set},
        });
        if let Some(endpoint) = registered {
            if allow_staged && canonical_endpoint(endpoint.data_origin()) != data_origin {
                // A verified S3 address may be staged; neither an invalid
                // management origin nor a malformed current peer is valid.
                endpoint.management_connection()?;
                super::PeerConnection::try_from(peer)?;
                row["options"]["pendingS3Endpoint"] = json!(endpoint.data_origin());
            } else {
                endpoint.admin_connection(peer)?;
            }
            row["adminEndpoint"] = json!(endpoint.admin_origin());
        }
        sites.push(row);
    }
    let mut result = json!({"name":"siteReplication","enabled":state.enabled(),"sites":sites,"etag":revision(&(state.edit_generation,&sites))?});
    if let Some(first) = state.peers.values().next()
        && state
            .peers
            .values()
            .all(|p| p.replicate_ilm_expiry == first.replicate_ilm_expiry)
    {
        result["replicateIlmExpiry"] = json!(first.replicate_ilm_expiry);
    }
    Ok(result)
}

fn identity(result: &mut Value, local: Option<&str>, access: &Access) {
    if !access.identity {
        result["identityStatus"] = json!({"state":"PERMISSION_DENIED"});
    } else if let Some(id) = local {
        result["identityStatus"] = json!({"state":"AVAILABLE"});
        result["localSite"] = json!(format!("replicationSites/{id}"));
    } else {
        result["identityStatus"] = json!({"state":"UNAVAILABLE"});
    }
}

// Only expose aggregate work on the health view. The retry queue can
// contain raw errors and peer payloads that do not belong on this wire.
fn operation_summary(state: &SiteReplicationState, local: Option<&str>, access: &Access) -> Option<Value> {
    if !access.queue || !access.identity {
        return None;
    }
    let peer = local.and_then(|id| state.peers.get(id));
    if state.enabled() && peer.is_none() {
        return None;
    }
    let failed = state.retry_queue.iter().filter(|event| event.failed).count();
    let mut summary = json!({
        "pendingRetries": (state.retry_queue.len() - failed).to_string(),
        "failedRetries": failed.to_string(),
    });
    // A durable removal receipt can retain a historical account identifier
    // after the last peer has left. It is not an active replicator.
    if state.enabled() && !state.service_account_access_key.is_empty() {
        summary["serviceAccountFingerprint"] =
            json!(faster_hex::hex_string(&Sha256::digest(state.service_account_access_key.as_bytes())));
    }
    if let Some(pending) = peer.and_then(|peer| super::pending_operation_for_state(state, peer)) {
        summary["pendingOperation"] = json!({"kind": pending.operation, "id": pending.id});
    } else if operation_pending(state) {
        summary["pendingOperation"] = json!({"kind": "PENDING"});
    }
    Some(summary)
}

fn operation_pending(state: &SiteReplicationState) -> bool {
    state.removal_pending()
        || state.pending_rotation.is_some()
        || super::pending_endpoint_refresh(state).is_some()
        || super::add_v5::has_running_addition(state)
        || state.pending_initial_sync.is_some()
}

// A local deployment ID alone cannot prove both members joined the same group.
// Expose only an equality token and aggregate flags, never credentials or errors.
fn consistency(result: &mut Value, state: &SiteReplicationState, rights: &Access, secret: Option<&str>) -> S3Result<()> {
    if rights.identity && rights.queue {
        let mut summary = json!({
            "operationPending":operation_pending(state),
            "retryQueueEmpty":state.retry_queue.is_empty(),
        });
        // Every group uses the same account name. Only the IAM credential distinguishes rotations.
        if !state.service_account_access_key.is_empty()
            && let Some(secret) = secret.filter(|value| !value.is_empty())
        {
            let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).map_err(|_| s3_error!(ServiceUnavailable))?;
            mac.update(b"rustfs:site-account:v1\0");
            mac.update(state.service_account_access_key.as_bytes());
            summary["accountRevision"] = json!(format!("\"{}\"", faster_hex::hex_string(&mac.finalize().into_bytes())));
        }
        result["consistency"] = summary;
    }
    Ok(())
}

type Inventories = BTreeMap<String, SRInfo>;

async fn inventories(
    state: &SiteReplicationState,
    local: &PeerInfo,
    q: &StatusQuery,
    secret: Option<&str>,
) -> S3Result<Inventories> {
    let uri = q.inventory_uri()?;
    let opts = sr_status_options(&uri);
    let here = filter_sr_info(build_sr_info(state, local).await?, &opts);
    let mut result = BTreeMap::from([(local.deployment_id.clone(), here)]);
    let Some(secret) = secret else {
        return Ok(result);
    };
    let selected: Vec<_> = state
        .peers
        .values()
        .filter(|peer| peer.deployment_id != local.deployment_id && q.site.as_ref().is_none_or(|id| id == &peer.deployment_id))
        .collect();
    for peers in selected.chunks(8) {
        let jobs = peers
            .iter()
            .map(|peer| tokio::time::timeout(Duration::from_secs(5), fetch_peer_sr_info(peer, state, secret, &uri)));
        for (peer, answer) in peers.iter().zip(futures::future::join_all(jobs).await) {
            if let Ok(Ok(info)) = answer
                && info.deployment_id == peer.deployment_id
            {
                result.insert(peer.deployment_id.clone(), filter_sr_info(info, &opts));
            }
        }
    }
    Ok(result)
}

fn findings(all: &Inventories, q: &StatusQuery, complete: bool) -> Vec<Value> {
    if all.len() < 2 {
        return Vec::new();
    }
    let mut result = Vec::new();
    let mut status = SRStatusInfo::default();
    // Reuse the native comparison, but never pass empty inventories for an
    // unreachable peer. Missing data is not proof of a missing resource.
    let opts = super::SRStatusOptions::default();
    merge_bucket_status_info(&mut status, all, &opts);
    merge_policy_status_info(&mut status, all, &opts);
    if !complete {
        // The v3 rule count assumes a full mesh of *all* configured peers.
        // A reachable subset cannot establish this invariant.
        for bucket in status.bucket_stats.values_mut() {
            for site in bucket.values_mut() {
                site.replication_cfg_mismatch = false;
            }
        }
    }
    prune_in_sync_status_details(&mut status, &opts);
    for id in status.bucket_stats.keys().filter(|id| q.includes(&q.bucket, id)) {
        result.push(json!({"field":format!("buckets/{id}"),"reason":"BUCKET_MISMATCH"}));
    }
    for id in status.policy_stats.keys().filter(|id| q.includes(&q.policy, id)) {
        result.push(json!({"field":format!("policies/{id}"),"reason":"POLICY_MISMATCH"}));
    }
    // v3 reports presence of accounts and policy bindings but does not set
    // the IAM mismatch flags. Compare only their non-secret policy inputs.
    let groups: BTreeSet<_> = all
        .values()
        .flat_map(|i| i.group_desc_map.keys().chain(i.group_policies.keys()))
        .collect();
    for id in groups.into_iter().filter(|id| q.includes(&q.group, id)) {
        let mut rows = all.values().map(|i| {
            let group = i
                .group_desc_map
                .get(id)
                .map(|g| (&g.status, g.members.iter().collect::<BTreeSet<_>>(), &g.policy));
            (group, i.group_policies.get(id).map(|p| &p.policy))
        });
        let first = rows.next();
        if rows.any(|value| Some(&value) != first.as_ref()) {
            result.push(json!({"field":format!("groups/{id}"),"reason":"GROUP_MISMATCH"}));
        }
    }
    let users: BTreeSet<_> = all
        .values()
        .flat_map(|i| i.user_info_map.keys().chain(i.user_policies.keys()))
        .collect();
    for id in users.into_iter().filter(|id| q.includes(&q.user, id)) {
        let mut rows = all.values().map(|i| {
            let user = i
                .user_info_map
                .get(id)
                .map(|u| (&u.status, &u.policy_name, u.member_of.iter().flatten().collect::<BTreeSet<_>>()));
            (user, i.user_policies.get(id).map(|p| &p.policy))
        });
        let first = rows.next();
        if rows.any(|value| Some(&value) != first.as_ref()) {
            result.push(json!({"field":format!("users/{id}"),"reason":"USER_MISMATCH"}));
        }
    }
    result
}

fn peer_health(state: &SiteReplicationState, id: &str, reachable: bool, access: &Access) -> Value {
    let mut value = json!({"site":format!("replicationSites/{id}"),"state":if reachable {"REACHABLE"} else {"UNREACHABLE"}});
    if !reachable {
        value["lastError"] = json!({"field":"site","reason":"PEER_UNREACHABLE"});
    }
    if access.queue {
        let (mut pending, mut failed) = (0_usize, 0_usize);
        for event in state.retry_queue.iter().filter(|event| event.peer_deployment_id == id) {
            if event.failed {
                failed += 1;
            } else {
                pending += 1;
            }
        }
        value["queue"] = json!({"pendingCount":pending.to_string(),"failedCount":failed.to_string()});
    }
    if access.resync
        && let Some(job) = state.resync_status.get(id)
        && valid_id(&job.resync_id)
        && state
            .resync_status
            .values()
            .filter(|candidate| candidate.resync_id == job.resync_id)
            .count()
            == 1
    {
        value["resync"] = json!(format!("siteResyncs/{}", job.resync_id));
    }
    value
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    snapshot: String,
    offset: usize,
}

fn page(snapshot: String, cursor: Option<Cursor>, size: usize, drift: &[Value]) -> S3Result<(&[Value], Option<Cursor>)> {
    let start = match cursor {
        None => 0,
        Some(position) if position.snapshot == snapshot && position.offset > 0 && position.offset < drift.len() => {
            position.offset
        }
        Some(_) => return Err(invalid_page_token()),
    };
    let end = start.saturating_add(size).min(drift.len());
    Ok((&drift[start..end], (end < drift.len()).then_some(Cursor { snapshot, offset: end })))
}

async fn status(
    req: &AdminRequest,
    state: &SiteReplicationState,
    local: Option<&str>,
    q: StatusQuery,
    access: &Access,
    etag: &Value,
    secret: Option<&str>,
) -> S3Result<Value> {
    let size = page_size(q.page_size.as_deref())?;
    if q.site.as_ref().is_some_and(|id| !state.peers.contains_key(id)) {
        return Err(s3_error!(NoSuchResource));
    }
    let scope = PageScope::new(req, "GetSiteReplicationStatus", &(&q, etag))?;
    let cursor: Option<Cursor> = scope.decode(q.page_token.as_deref())?;
    if !state.enabled() {
        return Ok(json!({"name":"siteReplication/status","state":"DISABLED"}));
    }
    let here = local
        .and_then(|id| state.peers.get(id))
        .ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let sources = inventories(state, here, &q, secret).await?;
    let mut peers = Vec::new();
    let mut unreachable = Vec::new();
    for id in state
        .peers
        .keys()
        .filter(|id| q.site.as_ref().is_none_or(|filter| filter == *id))
    {
        let reachable = sources.contains_key(id);
        if !reachable {
            unreachable.push(format!("replicationSites/{id}"));
        }
        peers.push(peer_health(state, id, reachable, access));
    }
    let drift = findings(&sources, &q, sources.len() == state.peers.len());
    let summary = if !unreachable.is_empty() {
        "DEGRADED"
    } else if !drift.is_empty() {
        "DRIFT"
    } else {
        "HEALTHY"
    };
    let sampled = OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    let snapshot = revision(&(&unreachable, &drift))?;
    let (rows, next) = page(snapshot, cursor, size, &drift)?;
    let mut result = json!({"name":"siteReplication/status","state":summary,"sampleTime":sampled,
        "unreachable":unreachable, "peers":peers,"drift":rows});
    if access.queue && q.bucket.is_none() && q.user.is_none() && q.group.is_none() && q.policy.is_none() && q.site.is_none() {
        result["inventoryMaxima"] = json!({
            "buckets": sources.values().map(|i| i.buckets.len()).max().unwrap_or_default().to_string(),
            "users": sources.values().map(|i| i.user_info_map.len()).max().unwrap_or_default().to_string(),
            "groups": sources.values().map(|i| i.group_desc_map.len()).max().unwrap_or_default().to_string(),
            "policies": sources.values().map(|i| i.policies.len()).max().unwrap_or_default().to_string(),
            "ilmExpiryRules": sources.values().map(|i| i.ilm_expiry_rules.len()).max().unwrap_or_default().to_string(),
        });
    }
    if let Some(position) = next {
        result["nextPageToken"] = json!(scope.encode(&position)?);
    }
    Ok(result)
}

async fn read(req: AdminRequest, detail: bool) -> S3Result<AdminResponse> {
    if !req.body_is_known_empty() {
        return Err(s3_error!(InvalidArgument));
    }
    let (health, q) = if detail {
        (true, StatusQuery::parse(req.uri().query())?)
    } else {
        let info: InfoQuery = parse_query(req.uri().query())?;
        (matches!(info.view, View::Health), StatusQuery::default())
    };
    let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    check_context(&req, &app)?;
    let rights = access(&req, !detail && health, health).await?;
    let state = load_site_replication_state().await?;
    let endpoints = if state.peers.is_empty() {
        BTreeMap::new()
    } else {
        admin_endpoint::registered_peers().await?
    };
    let mut result = if detail {
        topology(&state, &endpoints)?
    } else {
        registered_topology(&state, &endpoints)?
    };
    // The v3 helper also accepts an endpoint-derived fallback. It is not
    // evidence of the local deployment and must not be used for v5 attribution.
    let local = current_deployment_id().filter(|id| state.peers.contains_key(id));
    // Use one IAM observation for both the peer requests and the convergence token.
    let secret = if health && state.enabled() && !state.service_account_access_key.is_empty() {
        site_replicator_service_account_secret(&state.service_account_access_key)
            .await
            .ok()
    } else {
        None
    };
    if detail {
        result = status(&req, &state, local.as_deref(), q, &rights, &result["etag"], secret.as_deref()).await?;
    } else if health {
        identity(&mut result, local.as_deref(), &rights);
        if let Some(summary) = operation_summary(&state, local.as_deref(), &rights) {
            result["operationSummary"] = summary;
        }
        consistency(&mut result, &state, &rights, secret.as_deref())?;
        if !state.enabled() {
            result["healthStatus"] = json!({"state":"NOT_CONFIGURED"});
        } else {
            match status(&req, &state, local.as_deref(), q, &rights, &result["etag"], secret.as_deref()).await {
                Ok(value) => {
                    result["healthStatus"] = json!({"state":"AVAILABLE","sampleTime":value["sampleTime"]});
                    result["health"] = value;
                }
                Err(_) => result["healthStatus"] = json!({"state":"UNAVAILABLE"}),
            }
        }
    }
    check_context(&req, &app)?;
    owned_json_response(StatusCode::OK, &result)
}

#[async_trait::async_trait]
impl Operation for GetSiteReplicationV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        read(req, false).await
    }
}

#[async_trait::async_trait]
impl Operation for GetSiteReplicationStatusV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        read(req, true).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::site_replication::SiteReplicationRetryEvent;
    use proptest::prelude::*;
    use rustfs_madmin::{GroupDesc, SRBucketInfo, SRIAMPolicy, SRResyncOpStatus, UserInfo};

    fn state() -> SiteReplicationState {
        let mut state = SiteReplicationState {
            service_account_access_key: "internal-service".into(),
            service_account_secret_key: "private-service".into(),
            ..Default::default()
        };
        for id in ["east", "west"] {
            state.peers.insert(
                id.to_owned(),
                PeerInfo {
                    name: id.into(),
                    endpoint: format!("https://{id}.invalid"),
                    deployment_id: id.into(),
                    ca_cert_pem: "private-ca".into(),
                    replicate_ilm_expiry: true,
                    ..Default::default()
                },
            );
        }
        state
    }

    #[test]
    fn site_topology_excludes_health_and_secrets_and_never_guesses_local_identity() {
        let mut state = state();
        let monitor = Access {
            identity: true,
            queue: true,
            resync: false,
        };
        assert_eq!(
            operation_summary(&state, Some("east"), &monitor),
            Some(
                json!({"pendingRetries":"0","failedRetries":"0","serviceAccountFingerprint":faster_hex::hex_string(&Sha256::digest(b"internal-service"))})
            )
        );
        assert_eq!(operation_summary(&state, None, &monitor), None);
        assert_eq!(operation_summary(&state, Some("east"), &Access { queue: false, ..monitor }), None);
        assert_eq!(
            operation_summary(
                &state,
                Some("east"),
                &Access {
                    identity: false,
                    ..monitor
                }
            ),
            None
        );
        let original = topology(&state, &BTreeMap::new()).unwrap();
        let mut result = original.clone();
        assert_eq!(result["sites"][0]["name"], "replicationSites/east");
        assert_eq!(result["replicateIlmExpiry"], true);
        assert!(result.get("health").is_none());
        for secret in ["private-service", "internal-service", "private-ca"] {
            assert!(!result.to_string().contains(secret));
        }
        identity(&mut result, Some("east"), &Access::default());
        assert_eq!(result["identityStatus"]["state"], "PERMISSION_DENIED");
        assert!(result.get("localSite").is_none());
        let permitted = Access {
            identity: true,
            ..Default::default()
        };
        identity(&mut result, None, &permitted);
        assert_eq!(result["identityStatus"]["state"], "UNAVAILABLE");
        assert!(result.get("localSite").is_none());
        identity(&mut result, Some("east"), &permitted);
        assert_eq!(result["localSite"], "replicationSites/east");
        state.retry_queue.push(SiteReplicationRetryEvent::default());
        state.updated_at = Some(OffsetDateTime::now_utc());
        state.resync_status.insert("west".into(), SRResyncOpStatus::default());
        assert_eq!(original, topology(&state, &BTreeMap::new()).unwrap());
        state.peers.get_mut("east").unwrap().name = "renamed".into();
        let changed = topology(&state, &BTreeMap::new()).unwrap();
        assert_ne!(original["etag"], changed["etag"]);
        assert_ne!(original["sites"][0]["etag"], changed["sites"][0]["etag"]);
        assert_eq!(original["sites"][1]["etag"], changed["sites"][1]["etag"]);
        let disabled = topology(&SiteReplicationState::default(), &BTreeMap::new()).unwrap();
        assert_eq!(disabled["enabled"], false);
        assert!(disabled.get("health").is_none());
    }

    #[test]
    fn site_consistency_requires_both_permissions_and_never_returns_credentials_or_errors() {
        let mut state = state();
        state.service_account_access_key = super::super::SITE_REPLICATOR_SERVICE_ACCOUNT.into();
        let secret = Some("current-iam-secret");
        let mut result = json!({});
        for (identity, queue) in [(false, false), (true, false), (false, true)] {
            consistency(
                &mut result,
                &state,
                &Access {
                    identity,
                    queue,
                    resync: false,
                },
                secret,
            )
            .unwrap();
            assert!(result.get("consistency").is_none());
        }
        let rights = Access {
            identity: true,
            queue: true,
            resync: false,
        };
        consistency(&mut result, &SiteReplicationState::default(), &rights, secret).unwrap();
        assert_eq!(result["consistency"], json!({"operationPending":false,"retryQueueEmpty":true}));
        let joining = SiteReplicationState {
            pending_initial_sync: Some(rustfs_site_replication::PendingInitialSync {
                started_at: OffsetDateTime::UNIX_EPOCH,
                ran_add: false,
                attempts: 0,
                owed_final_records: Default::default(),
                added_at: None,
            }),
            ..Default::default()
        };
        consistency(&mut result, &joining, &rights, secret).unwrap();
        assert_eq!(result["consistency"], json!({"operationPending":true,"retryQueueEmpty":true}));
        consistency(&mut result, &state, &rights, secret).unwrap();
        let token = result["consistency"]["accountRevision"].as_str().unwrap().to_owned();
        assert!(!result.to_string().contains(&state.service_account_access_key));
        assert!(!result.to_string().contains("current-iam-secret"));
        assert!(!result.to_string().contains("private-service"));
        state.retry_queue.push(SiteReplicationRetryEvent {
            last_error: "private-error".into(),
            failed: true,
            ..Default::default()
        });
        consistency(&mut result, &state, &rights, secret).unwrap();
        assert_eq!(result["consistency"]["accountRevision"], token);
        assert_eq!(result["consistency"]["retryQueueEmpty"], false);
        assert!(!result.to_string().contains("private-error"));
        consistency(&mut result, &state, &rights, Some("rotated-iam-secret")).unwrap();
        assert_ne!(result["consistency"]["accountRevision"], token);
        for unavailable in [None, Some("")] {
            consistency(&mut result, &state, &rights, unavailable).unwrap();
            assert!(result["consistency"].get("accountRevision").is_none());
        }
        state.service_account_access_key = "new-identity".into();
        consistency(&mut result, &state, &rights, secret).unwrap();
        assert_ne!(result["consistency"]["accountRevision"], token);
    }

    #[test]
    fn site_health_authorizes_queue_and_resync_independently_and_redacts_peer_errors() {
        let mut state = state();
        for (peer, failed) in [("west", false), ("west", true), ("east", false)] {
            state.retry_queue.push(SiteReplicationRetryEvent {
                peer_deployment_id: peer.into(),
                failed,
                last_error: "raw failure".into(),
                ..Default::default()
            });
        }
        state.resync_status.insert(
            "west".into(),
            SRResyncOpStatus {
                resync_id: "active-run".into(),
                ..Default::default()
            },
        );
        let restricted = peer_health(&state, "west", false, &Access::default());
        assert_eq!(restricted["state"], "UNREACHABLE");
        assert!(restricted.get("queue").is_none() && restricted.get("resync").is_none());
        let operations = Access {
            queue: true,
            ..Default::default()
        };
        let queue = peer_health(&state, "west", false, &operations);
        assert_eq!(queue["queue"], json!({"pendingCount":"1","failedCount":"1"}));
        assert!(queue.get("resync").is_none() && !queue.to_string().contains("raw failure"));
        let resync = Access {
            resync: true,
            ..Default::default()
        };
        let job = peer_health(&state, "west", true, &resync);
        assert_eq!(job["resync"], "siteResyncs/active-run");
        assert!(job.get("queue").is_none());
        state.resync_status.insert(
            "east".into(),
            SRResyncOpStatus {
                resync_id: "active-run".into(),
                ..Default::default()
            },
        );
        assert!(peer_health(&state, "west", true, &resync).get("resync").is_none());
    }

    #[test]
    fn site_health_only_compares_reachable_inventories_and_paginates_exact_selectors() {
        let mut east = SRInfo::default();
        east.buckets.insert("one".into(), SRBucketInfo::default());
        east.policies.insert(
            "policy".into(),
            SRIAMPolicy {
                policy: Some(json!({"Version":"private-policy"})),
                ..Default::default()
            },
        );
        east.user_info_map.insert(
            "user".into(),
            UserInfo {
                secret_key: Some("private-user".into()),
                ..Default::default()
            },
        );
        east.group_desc_map.insert(
            "group".into(),
            GroupDesc {
                members: vec!["private-member".into()],
                ..Default::default()
            },
        );
        let mut all = BTreeMap::from([("east".to_owned(), east)]);
        let defaults = StatusQuery::default();
        assert!(findings(&all, &defaults, false).is_empty());
        all.insert("west".to_owned(), SRInfo::default());
        let rows = findings(&all, &defaults, true);
        assert_eq!(
            rows.iter().map(|v| v["field"].as_str().unwrap()).collect::<Vec<_>>(),
            ["buckets/one", "policies/policy", "groups/group", "users/user"]
        );
        assert!(!json!(rows).to_string().contains("private-"));
        let selected = StatusQuery::parse(Some("site=replicationSites%2Fwest&bucket=one&group=groups%2Fgroup")).unwrap();
        assert_eq!(selected.site.as_deref(), Some("west"));
        assert_eq!(findings(&all, &selected, false), vec![rows[0].clone(), rows[2].clone()]);
        let single = StatusQuery::parse(Some("policy=policies%2Fpolicy")).unwrap();
        assert_eq!(findings(&all, &single, true), vec![rows[1].clone()]);
        assert_eq!(super::sr_status_options(&single.inventory_uri().unwrap()).entity_value, "policy");
        let (first, cursor) = page("a".into(), None, 2, &rows).unwrap();
        assert_eq!(first, &rows[..2]);
        let (last, cursor) = page("a".into(), cursor, 5, &rows).unwrap();
        assert_eq!(last, &rows[2..]);
        assert!(cursor.is_none());
        assert!(
            page(
                "b".into(),
                Some(Cursor {
                    snapshot: "a".into(),
                    offset: 2
                }),
                2,
                &rows
            )
            .is_err()
        );
    }

    #[test]
    fn site_health_rejects_unknown_views_ambiguous_filters_and_page_overrides() {
        for raw in ["view=UNKNOWN", "view=HEALTH&view=BASIC", "site=a", "view=health"] {
            assert!(parse_query::<InfoQuery>(Some(raw)).is_err(), "{raw}");
        }
        for raw in [
            "view=HEALTH",
            "site=a&site=b",
            "site=",
            "policy=%2F",
            "group=groups%2F..",
            "bucket=two%2Fnames",
            "user=%ff",
            "pageSize=1&pageSize=2",
        ] {
            assert!(StatusQuery::parse(Some(raw)).is_err(), "{raw}");
        }
    }

    proptest! {
        #[test]
        fn site_status_selectors_do_not_modify_the_peer_query(id in "[a-zA-Z0-9_+:.&=]{1,90}") {
            let raw=url::form_urlencoded::Serializer::new(String::new()).append_pair("user",&id).finish();
            if let Ok(q)=StatusQuery::parse(Some(&raw)) {
                let uri=q.inventory_uri().unwrap();
                let opts=super::sr_status_options(&uri);
                prop_assert_eq!(opts.entity_value,id);
                prop_assert_eq!(uri.query().unwrap().split('&').count(),2);
            }
        }
    }
}
