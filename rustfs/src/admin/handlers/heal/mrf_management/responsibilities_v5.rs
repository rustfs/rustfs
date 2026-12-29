// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Read bounded owner pages and submit the same guarded actions as MRF v4.
//! The acknowledgement describes the accepted request, not a later observation.

use super::{PAGE_NODE_BUDGET, QUERY_TIMEOUT, Route, Target};
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::handlers::{
    admin_v5::{deployment_methods, etag_mismatch, read_limited_json_body},
    bucket_settings_v5::present_value,
    pagination_v5::{PageScope, invalid_page_token, page_size, parse_query},
    recovery_identity,
    upload_v5::{request_id, request_id_reused},
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use crate::storage::rpc::node_service::mrf::{
    self, MrfLegacyResponsibilityAction as Disposition, MrfLegacyResponsibilityActionRequest as Guard, MrfOperation, MrfReply,
};
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_heal::heal::mrf_queue::management::{MrfRevisionPage, MrfRevisionRow};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use tokio::time::{Duration, Instant};
use uuid::Uuid;

#[cfg(test)]
mod tests;

const STATES: [&str; 9] = [
    "ACTIVE",
    "LEGACY_GENERATION_UNOBSERVED",
    "BLOCKED_DELETE_GENERATION_CONFLICT",
    "BLOCKED_DELETE_LEGACY_AMBIGUOUS",
    "SOURCE_AND_CURRENT_GENERATION_UNKNOWN",
    "HELD_UNVERIFIED_LEGACY",
    "LEGACY_GENERATION_UNKNOWN",
    "BUCKET_INCARNATION_CHANGED",
    "OPERATOR_ACCEPTED_UNVERIFIED",
];

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn missing() -> S3Error {
    s3_error!(NoSuchKey)
}

fn canonical_id(value: &str) -> S3Result<Uuid> {
    Uuid::try_parse(value)
        .ok()
        .filter(|id| !id.is_nil() && id.to_string() == value)
        .ok_or_else(invalid)
}

fn responsibility_id(params: &Params<'_, '_>) -> S3Result<Uuid> {
    canonical_id(params.get("responsibility").ok_or_else(invalid)?)
}

async fn authorize(req: &AdminRequest, verb: Method) -> S3Result<String> {
    if req.method() != verb {
        return Err(s3_error!(MethodNotAllowed));
    }
    let credential = authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        vec![Action::AdminAction(AdminAction::HealAdminAction)],
        AdminResourceScope::bucket_object("", ""),
    )
    .await?;
    if verb == Method::GET && !req.body_is_known_empty() {
        return Err(invalid());
    }
    Ok(credential.access_key)
}

async fn prepare(req: &AdminRequest, method: &'static str) -> S3Result<Route> {
    let mut route = Route::prepare(req)?;
    let store = route.context.object_store();
    if store.id.is_nil() || !deployment_methods(req, &store).await.contains(&method) {
        return Err(unavailable());
    }
    recovery_identity::check(req.headers(), req.uri().query(), store.id)?;
    recovery_identity::require_active(req, &route.context)?;
    route.nodes.sort_unstable_by(|a, b| a.id.cmp(&b.id));
    if route.nodes.windows(2).any(|pair| pair[0].id == pair[1].id) {
        return Err(unavailable());
    }
    Ok(route)
}

fn target<'a>(nodes: &'a [Target], node: Option<&str>) -> S3Result<&'a Target> {
    if let Some(id) = node {
        if !mrf::valid_revision(id) {
            return Err(invalid());
        }
        nodes.iter().find(|target| target.id == id).ok_or_else(missing)
    } else {
        let mut local = nodes.iter().filter(|node| node.local);
        let owner = local.next().ok_or_else(unavailable)?;
        if local.next().is_some() {
            return Err(unavailable());
        }
        Ok(owner)
    }
}

fn routed_node<'a>(params: &'a Params<'_, '_>) -> S3Result<&'a str> {
    params.get("node").ok_or_else(invalid)
}

fn reply(result: Option<MrfReply>) -> S3Result<MrfReply> {
    match result {
        Some(MrfReply::Error { code }) => Err(match code.as_str() {
            "invalid_action" => invalid(),
            "request_id_conflict" => request_id_reused(),
            "stale_generation" | "revision_changed" | "incarnation_changed" => etag_mismatch(),
            "identity_unresolved" | "not_held" => {
                let mut error = s3_error!(InvalidRequest);
                error.set_status_code(StatusCode::CONFLICT);
                error
            }
            _ => unavailable(),
        }),
        Some(result) => Ok(result),
        None => Err(unavailable()),
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Responsibility {
    name: String,
    node: String,
    state: String,
    revision: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    bucket_incarnation_id: Option<Uuid>,
}

impl Responsibility {
    fn new(owner: &Target, id: Uuid, state: String, revision: String, bucket_incarnation_id: Option<Uuid>) -> Self {
        let node = format!("nodes/{}", owner.id);
        Self {
            name: format!("{node}/healResponsibilities/{id}"),
            node,
            state,
            revision,
            bucket_incarnation_id,
        }
    }

    fn observed(owner: &Target, row: MrfRevisionRow) -> S3Result<Self> {
        if !valid_row(&row) {
            return Err(unavailable());
        }
        Ok(Self::new(owner, row.id, row.state, row.revision, row.bucket_incarnation_id))
    }
}

fn valid_row(row: &MrfRevisionRow) -> bool {
    !row.id.is_nil()
        && mrf::valid_revision(&row.revision)
        && row.bucket_incarnation_id.is_none_or(|id| !id.is_nil())
        && STATES.contains(&row.state.as_str())
}

pub(super) fn valid_page(page: &MrfRevisionPage, after: Option<Uuid>, limit: usize, parked: bool) -> bool {
    if page.owner.is_nil() || page.rows.len() > limit {
        return false;
    }
    let mut previous = after;
    for row in &page.rows {
        if !valid_row(row) || (row.state == "ACTIVE") == parked || previous.is_some_and(|id| row.id <= id) {
            return false;
        }
        previous = Some(row.id);
    }
    page.next_cursor.is_none() || (!page.rows.is_empty() && page.next_cursor == previous)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

fn filter_state(expression: &str) -> S3Result<String> {
    let literal = expression
        .trim()
        .strip_prefix("state")
        .and_then(|s| s.trim_start().strip_prefix('='))
        .ok_or_else(invalid)?;
    let state: String = serde_json::from_str(literal.trim()).map_err(|_| invalid())?;
    if !STATES.contains(&state.as_str()) {
        return Err(invalid());
    }
    Ok(state)
}

#[derive(Serialize, Deserialize)]
struct Position {
    owner: Uuid,
    generation: u64,
    after: Uuid,
}

#[derive(Serialize, Deserialize)]
struct Cursor {
    node: String,
    position: Option<Position>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct List {
    heal_responsibilities: Vec<Responsibility>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

fn consume_page(
    node: &Target,
    page: MrfRevisionPage,
    position: Option<&Position>,
    filter: Option<&str>,
    rows: &mut Vec<Responsibility>,
) -> S3Result<Option<Position>> {
    if position.is_some_and(|p| p.owner != page.owner || p.generation != page.generation) {
        return Err(invalid_page_token());
    }
    for row in page.rows {
        let observed = Responsibility::observed(node, row)?;
        if filter.is_none_or(|state| state == observed.state) {
            rows.push(observed);
        }
    }
    Ok(page.next_cursor.map(|after| Position {
        owner: page.owner,
        generation: page.generation,
        after,
    }))
}

fn observation_kind(uri: &http::Uri) -> Option<super::CursorKind> {
    use super::CursorKind;
    let mut view = None;
    let mut active = false;
    for (name, value) in url::form_urlencoded::parse(uri.query()?.as_bytes()) {
        match name.as_ref() {
            "view" => view = Some(value),
            "active" => active = value == "true",
            _ => {}
        }
    }
    match view.as_deref() {
        Some("SUMMARY") => Some(CursorKind::Summary),
        Some("DETAIL") if active => Some(CursorKind::Active),
        Some("DETAIL") => Some(CursorKind::Responsibilities),
        _ => None,
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DetailQuery {
    view: String,
    request_id: Option<String>,
}

fn observation_request(raw: &str, id: Uuid) -> S3Result<MrfOperation> {
    let query: DetailQuery = parse_query(Some(raw))?;
    match (query.view.as_str(), query.request_id.as_deref()) {
        ("DETAIL", None) => Ok(MrfOperation::Get { id }),
        ("DIAGNOSTICS", None) => Ok(MrfOperation::Diagnostics { id }),
        ("RECEIPT", Some(value)) => Ok(MrfOperation::Receipt {
            id,
            request_id: canonical_id(value)?,
        }),
        _ => Err(invalid()),
    }
}

async fn list(req: AdminRequest, method: &'static str, params: Option<Params<'_, '_>>) -> S3Result<AdminResponse> {
    authorize(&req, Method::GET).await?;
    if params.is_none()
        && let Some(kind) = observation_kind(req.uri())
    {
        let route = prepare(&req, method).await?;
        return match kind {
            super::CursorKind::Summary => super::summary_observation(route, req.uri()).await,
            _ => super::page_observation(route, req.uri(), kind).await,
        };
    }
    let node = params.as_ref().map(routed_node).transpose()?;
    let query: Query = parse_query(req.uri().query())?;
    let size = page_size(query.page_size.as_deref())?;
    let filter = query.filter.as_deref().map(filter_state).transpose()?;
    let route = prepare(&req, method).await?;
    let nodes = if node == Some("-") {
        route.nodes.as_slice()
    } else {
        std::slice::from_ref(target(&route.nodes, node)?)
    };
    // A local cursor cannot follow a load balancer to a different node. An
    // explicitly selected owner is stable across entry points of the same host.
    let parent = node.unwrap_or(&nodes.first().ok_or_else(unavailable)?.id);
    let scope = PageScope::new(&req, method, &(&route.fingerprint, parent, &filter))?;
    let cursor: Option<Cursor> = scope.decode(query.page_token.as_deref())?;
    let (mut index, mut position) = match cursor {
        Some(cursor) => (
            nodes
                .iter()
                .position(|node| node.id == cursor.node)
                .ok_or_else(invalid_page_token)?,
            cursor.position,
        ),
        None => (0, None),
    };
    let deadline = Instant::now() + QUERY_TIMEOUT;
    let mut rows = Vec::with_capacity(size);
    for _ in 0..PAGE_NODE_BUDGET {
        let Some(owner) = nodes.get(index) else { break };
        if rows.len() == size {
            break;
        }
        let budget = deadline.checked_duration_since(Instant::now()).ok_or_else(unavailable)?;
        let op = MrfOperation::ListRevisions {
            cursor: position.as_ref().map(|p| p.after),
            limit: (size - rows.len()).min(256),
            parked: filter.as_deref() != Some("ACTIVE"),
        };
        let MrfReply::Revisions { page } = reply(route.observe(owner, op, budget).await.reply)? else {
            return Err(unavailable());
        };
        position = consume_page(owner, page, position.as_ref(), filter.as_deref(), &mut rows)?;
        if position.is_none() {
            index += 1;
        }
    }
    let next_page_token = nodes
        .get(index)
        .map(|owner| {
            scope.encode(&Cursor {
                node: owner.id.clone(),
                position,
            })
        })
        .transpose()?;
    owned_json_response(
        StatusCode::OK,
        &List {
            heal_responsibilities: rows,
            next_page_token,
        },
    )
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ActionBody {
    expected_revision: String,
    #[serde(default, deserialize_with = "present_value")]
    expected_bucket_incarnation_id: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    acknowledge_unverified_data_risk: Option<bool>,
    #[serde(default, deserialize_with = "present_value")]
    acknowledge_unknown_source_incarnation: Option<bool>,
    #[serde(default, deserialize_with = "present_value")]
    acknowledge_bucket_incarnation_mismatch: Option<bool>,
    #[serde(default, deserialize_with = "present_value")]
    reason: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    reference: Option<String>,
}

impl ActionBody {
    fn guard(self, action: Disposition, id: Uuid) -> S3Result<(String, Guard)> {
        let mut guard = Guard {
            action,
            responsibility_id: id,
            expected_bucket_incarnation_id: self.expected_bucket_incarnation_id.as_deref().map(canonical_id).transpose()?,
            request_id: Some(request_id(self.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4)),
            acknowledge_unverified_data_risk: self.acknowledge_unverified_data_risk,
            acknowledge_unknown_source_incarnation: self.acknowledge_unknown_source_incarnation,
            acknowledge_bucket_incarnation_mismatch: self.acknowledge_bucket_incarnation_mismatch,
            reason: self.reason,
            reference: self.reference,
        };
        if matches!(action, Disposition::AcceptUnverifiedRisk) {
            guard.acknowledge_unknown_source_incarnation.get_or_insert(false);
            guard.acknowledge_bucket_incarnation_mismatch.get_or_insert(false);
        }
        mrf::validate_guarded_action(&guard, &self.expected_revision).map_err(|_| invalid())?;
        Ok((self.expected_revision, guard))
    }
}

async fn submit(
    mut req: AdminRequest,
    params: Params<'_, '_>,
    method: &'static str,
    action: Disposition,
    routed: bool,
) -> S3Result<AdminResponse> {
    let actor = authorize(&req, Method::POST).await?;
    let id = responsibility_id(&params)?;
    let input: ActionBody = read_limited_json_body(&mut req, rustfs_protos::MRF_LIFECYCLE_MAX_COMMAND_BYTES).await?;
    let (revision, request) = input.guard(action, id)?;
    let incarnation = request.expected_bucket_incarnation_id;
    let route = prepare(&req, method).await?;
    let node = target(&route.nodes, if routed { Some(routed_node(&params)?) } else { None })?;
    let operation = MrfOperation::GuardedAction {
        actor,
        expected_revision: revision.clone(),
        request: Box::new(request),
    };
    let MrfReply::Action { action: receipt } = reply(route.observe(node, operation, Duration::from_secs(30)).await.reply)? else {
        return Err(unavailable());
    };
    // A recheck may already have completed by now. A second read would
    // conflate its receipt with an unrelated update or a missing row.
    let state = match action {
        Disposition::Refresh => "REFRESHED",
        Disposition::Recheck => "ACTIVE",
        Disposition::AcceptUnverifiedRisk => "OPERATOR_ACCEPTED_UNVERIFIED",
    };
    owned_json_response(
        StatusCode::OK,
        &Responsibility::new(node, receipt.responsibility_id, state.into(), revision, incarnation),
    )
}

pub(in crate::admin::handlers) struct ListHealResponsibilitiesV5Handler;

#[async_trait::async_trait]
impl Operation for ListHealResponsibilitiesV5Handler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        list(req, "ListHealResponsibilities", None).await
    }
}

pub(in crate::admin::handlers) struct ListNodeHealResponsibilitiesV5Handler;

#[async_trait::async_trait]
impl Operation for ListNodeHealResponsibilitiesV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        list(req, "ListNodeHealResponsibilities", Some(params)).await
    }
}

pub(in crate::admin::handlers) struct GetNodeHealResponsibilityV5Handler;

#[async_trait::async_trait]
impl Operation for GetNodeHealResponsibilityV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize(&req, Method::GET).await?;
        let id = responsibility_id(&params)?;
        let observation = req.uri().query().map(|raw| observation_request(raw, id)).transpose()?;
        let route = prepare(&req, "GetNodeHealResponsibility").await?;
        let owner = target(&route.nodes, Some(routed_node(&params)?))?;
        if let Some(operation) = observation {
            let started = mrf::now_ms();
            let reply = route.observe(owner, operation, QUERY_TIMEOUT).await;
            return super::response(&route, started, vec![reply], None);
        }
        let MrfReply::Get { observation } = reply(route.observe(owner, MrfOperation::Get { id }, QUERY_TIMEOUT).await.reply)?
        else {
            return Err(unavailable());
        };
        let row = observation.responsibility.ok_or_else(missing)?;
        let revision = observation.revision.ok_or_else(unavailable)?;
        owned_json_response(StatusCode::OK, &Responsibility::observed(owner, MrfRevisionRow::new(row, revision))?)
    }
}

pub(in crate::admin::handlers) struct RefreshHealResponsibilityV5Handler;

#[async_trait::async_trait]
impl Operation for RefreshHealResponsibilityV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        submit(req, params, "RefreshHealResponsibility", Disposition::Refresh, false).await
    }
}

pub(in crate::admin::handlers) struct RecheckHealResponsibilityV5Handler;

#[async_trait::async_trait]
impl Operation for RecheckHealResponsibilityV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        submit(req, params, "RecheckHealResponsibility", Disposition::Recheck, false).await
    }
}

pub(in crate::admin::handlers) struct AcceptHealUnverifiedRiskV5Handler;

#[async_trait::async_trait]
impl Operation for AcceptHealUnverifiedRiskV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        submit(req, params, "AcceptHealUnverifiedRisk", Disposition::AcceptUnverifiedRisk, false).await
    }
}

pub(in crate::admin::handlers) struct RefreshNodeHealResponsibilityV5Handler;

#[async_trait::async_trait]
impl Operation for RefreshNodeHealResponsibilityV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        submit(req, params, "RefreshNodeHealResponsibility", Disposition::Refresh, true).await
    }
}

pub(in crate::admin::handlers) struct RecheckNodeHealResponsibilityV5Handler;

#[async_trait::async_trait]
impl Operation for RecheckNodeHealResponsibilityV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        submit(req, params, "RecheckNodeHealResponsibility", Disposition::Recheck, true).await
    }
}

pub(in crate::admin::handlers) struct AcceptNodeHealUnverifiedRiskV5Handler;

#[async_trait::async_trait]
impl Operation for AcceptNodeHealUnverifiedRiskV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        submit(req, params, "AcceptNodeHealUnverifiedRisk", Disposition::AcceptUnverifiedRisk, true).await
    }
}
