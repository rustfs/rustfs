// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::*;
use crate::admin::handlers::recovery_identity;
use crate::storage::rpc::node_service::mrf::{self, MrfOperation, MrfReply};
use futures::future::BoxFuture;
use futures_util::{StreamExt, stream};
use rustfs_heal::heal::mrf_queue::management::MrfLifecycleSummary;
use rustfs_s3_types::s3_error;
use uuid::Uuid;

pub(in crate::admin::handlers) mod responsibilities_v5;

const ROOT: &str = "/v4/heal/mrf/cluster";
const QUERY_TIMEOUT: Duration = Duration::from_secs(5);
const SUMMARY_NODE_BUDGET: usize = 32;
const PAGE_NODE_BUDGET: usize = 4;

pub(super) fn register(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(Method::GET, &format!("{ADMIN_PREFIX}{ROOT}"), AdminOperation(&SummaryHandler))?;
    r.insert(
        Method::GET,
        &format!("{ADMIN_PREFIX}{ROOT}/responsibilities"),
        AdminOperation(&ListHandler),
    )?;
    r.insert(
        Method::GET,
        &format!("{ADMIN_PREFIX}{ROOT}/responsibilities/{{node_id}}/{{id}}"),
        AdminOperation(&GetHandler),
    )?;
    r.insert(
        Method::POST,
        &format!("{ADMIN_PREFIX}{ROOT}/responsibilities/actions"),
        AdminOperation(&ActionHandler),
    )?;
    Ok(())
}

#[derive(Clone)]
struct Target {
    id: String,
    host: String,
    local: bool,
}

struct Route {
    context: Arc<crate::admin::runtime_sources::AppContext>,
    fingerprint: String,
    nodes: Vec<Target>,
}

impl Route {
    fn prepare_v4(req: &AdminRequest) -> S3Result<Self> {
        let route = Self::prepare(req)?;
        recovery_identity::check(req.headers(), req.uri().query(), route.context.object_store().id)?;
        Ok(route)
    }

    fn prepare(req: &AdminRequest) -> S3Result<Self> {
        let context = app_context_from_envelope(req.envelope())
            .ok_or_else(|| admin_error(S3ErrorCode::ServiceUnavailable, "MRF topology unavailable"))?;
        recovery_identity::require_active(req, &context)?;
        let endpoints = context
            .endpoints()
            .handle()
            .ok_or_else(|| admin_error(S3ErrorCode::ServiceUnavailable, "MRF topology unavailable"))?;
        let fingerprint = heal_topology_fingerprint(&endpoints)
            .map_err(|_| admin_error(S3ErrorCode::ServiceUnavailable, "MRF topology unavailable"))?;
        let nodes: Vec<_> = endpoints
            .get_nodes()
            .into_iter()
            .map(|node| Target {
                id: mrf::node_id(&node.grid_host),
                host: node.grid_host,
                local: node.is_local,
            })
            .collect();
        if nodes.is_empty() {
            return Err(admin_error(S3ErrorCode::ServiceUnavailable, "MRF topology is empty"));
        }
        Ok(Self {
            context,
            fingerprint,
            nodes,
        })
    }

    fn target(&self, id: &str) -> S3Result<&Target> {
        self.nodes
            .iter()
            .find(|node| node.id == id)
            .ok_or_else(|| admin_error(S3ErrorCode::InvalidArgument, "unknown MRF nodeId; refresh topology"))
    }

    fn observe<'a>(&'a self, target: &'a Target, operation: MrfOperation, budget: Duration) -> BoxFuture<'a, NodeObservation> {
        Box::pin(async move {
            let result = timeout(budget, async {
                if target.local {
                    return Ok(Some(mrf::execute(operation.clone()).await));
                }
                let notification = self.context.notification_system().handle().ok_or("unavailable")?;
                let client = notification.peer_client_for_grid_host(&target.host).ok_or("unavailable")?;
                let command = serde_json::to_vec(&operation).map_err(|_| "unavailable")?;
                let bytes = client
                    .mrf_lifecycle(operation.protocol_version(), self.fingerprint.clone(), target.id.clone(), command, budget)
                    .await
                    .map_err(|_| "unavailable")?;
                bytes
                    .map(|bytes| serde_json::from_slice::<MrfReply>(&bytes).map_err(|_| "invalid_peer_response"))
                    .transpose()
            })
            .await;
            let (state, reply) = match result {
                Ok(Ok(Some(reply))) if !valid_reply(&operation, &reply) => ("invalid_peer_response", None),
                Ok(Ok(Some(reply))) => (if reply.is_success() { "ok" } else { "error" }, Some(reply)),
                Ok(Ok(None)) => ("unsupported", None),
                Ok(Err(state)) => (state, None),
                Err(_) => ("timed_out", None),
            };
            NodeObservation {
                node_id: target.id.clone(),
                host: target.host.clone(),
                state: state.into(),
                reply,
            }
        })
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct NodeObservation {
    node_id: String,
    host: String,
    state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    reply: Option<MrfReply>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
    contract_version: u32,
    topology_fingerprint: String,
    observation_started_at_ms: u64,
    observation_finished_at_ms: u64,
    expected_nodes: usize,
    /// Completeness is only for this response. Pages are not a frozen cluster snapshot.
    page_complete: bool,
    #[serde(rename = "pending_count", skip_serializing_if = "Option::is_none")]
    pending_count: Option<usize>,
    #[serde(rename = "total_pending", skip_serializing_if = "Option::is_none")]
    total_pending: Option<usize>,
    #[serde(rename = "recreate_failed_loops", skip_serializing_if = "Option::is_none")]
    recreate_failed_loops: Option<u64>,
    #[serde(rename = "scanner_heal_executed", skip_serializing_if = "Option::is_none")]
    scanner_heal_executed: Option<u64>,
    #[serde(rename = "read_repair_executed", skip_serializing_if = "Option::is_none")]
    read_repair_executed: Option<u64>,
    nodes: Vec<NodeObservation>,
    next_cursor: Option<String>,
}

fn add_pending(current: u64, summary: &MrfLifecycleSummary) -> Option<u64> {
    // Durable responsibilities and best-effort intents occupy separate queues.
    current
        .checked_add(u64::try_from(summary.active_responsibility_count).ok()?)?
        .checked_add(u64::try_from(summary.best_effort_queue_depth).ok()?)
}

fn summarize_cluster_mrf(nodes: &[NodeObservation]) -> Option<(usize, u64, u64, u64)> {
    let mut saw_summary = false;
    let mut pending = 0u64;
    let mut recreate_failed_loops = 0u64;
    let mut scanner_heal_executed = 0u64;
    let mut read_repair_executed = 0u64;
    for node in nodes {
        if let Some(MrfReply::Summary { summary }) = &node.reply {
            saw_summary = true;
            pending = add_pending(pending, summary).unwrap_or(u64::MAX);
            recreate_failed_loops = recreate_failed_loops.saturating_add(summary.recreate_failed_loops);
            scanner_heal_executed = scanner_heal_executed.saturating_add(summary.scanner_heal_executed);
            read_repair_executed = read_repair_executed.saturating_add(summary.read_repair_executed);
        }
    }
    let pending = usize::try_from(pending).unwrap_or(usize::MAX);
    saw_summary.then_some((pending, recreate_failed_loops, scanner_heal_executed, read_repair_executed))
}

fn response(route: &Route, started: u64, nodes: Vec<NodeObservation>, next_cursor: Option<String>) -> S3Result<AdminResponse> {
    let summary_totals = summarize_cluster_mrf(&nodes);
    let observation = Observation {
        contract_version: 1,
        topology_fingerprint: route.fingerprint.clone(),
        observation_started_at_ms: started,
        observation_finished_at_ms: mrf::now_ms(),
        expected_nodes: route.nodes.len(),
        page_complete: !nodes.is_empty() && nodes.iter().all(|node| node.state == "ok"),
        pending_count: summary_totals.map(|(pending, _, _, _)| pending),
        total_pending: summary_totals.map(|(pending, _, _, _)| pending),
        recreate_failed_loops: summary_totals.map(|(_, loops, _, _)| loops),
        scanner_heal_executed: summary_totals.map(|(_, _, scanner, _)| scanner),
        read_repair_executed: summary_totals.map(|(_, _, _, read_repair)| read_repair),
        nodes,
        next_cursor,
    };
    let body = serde_json::to_vec(&observation)
        .map_err(|_| admin_error(S3ErrorCode::InternalError, "MRF observation encoding failed"))?;
    Ok(recovery_identity::attach(
        json_response(StatusCode::OK, body),
        route.context.object_store().id,
    ))
}

fn unparked_cluster_mrf_pending(nodes: &[NodeObservation]) -> usize {
    // The consumer already excludes held responsibilities from the active count.
    // The drain decision must use the same pending count as the response.
    summarize_cluster_mrf(nodes).map_or(0, |(pending, ..)| pending)
}

async fn observe_summaries(route: &Route, index: usize, limit: usize, deadline: tokio::time::Instant) -> Vec<NodeObservation> {
    stream::iter(route.nodes.iter().skip(index).take(limit).cloned().map(|node| async move {
        let budget = deadline.saturating_duration_since(tokio::time::Instant::now());
        if budget.is_zero() {
            return NodeObservation {
                node_id: node.id,
                host: node.host,
                state: "budget_exceeded".into(),
                reply: None,
            };
        }
        route.observe(&node, MrfOperation::Summary {}, budget).await
    }))
    .buffered(4)
    .collect()
    .await
}

fn measured_pending(nodes: &[NodeObservation]) -> S3Result<(u64, Vec<String>)> {
    let mut pending = None;
    let mut unreachable = Vec::new();
    for node in nodes {
        if let Some(MrfReply::Summary { summary }) = &node.reply
            && node.state == "ok"
            && summary.checkpoint_readable
        {
            let count = add_pending(pending.unwrap_or(0), summary).ok_or_else(|| s3_error!(ServiceUnavailable))?;
            pending = Some(count);
        } else {
            unreachable.push(node.node_id.clone());
        }
    }
    Ok((pending.ok_or_else(|| s3_error!(ServiceUnavailable))?, unreachable))
}

pub(in crate::admin::handlers) async fn collect_heal_summary(req: &AdminRequest) -> S3Result<(u64, Vec<String>)> {
    let route = Route::prepare(req)?;
    // The unpaged summary has one shared deadline for the entire topology.
    let nodes = observe_summaries(&route, 0, route.nodes.len(), tokio::time::Instant::now() + QUERY_TIMEOUT).await;
    recovery_identity::require_active(req, &route.context)?;
    measured_pending(&nodes)
}

struct SummaryHandler;
#[async_trait::async_trait]
impl Operation for SummaryHandler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_heal_admin_request(&req).await?;
        let route = Route::prepare_v4(&req)?;
        summary_observation(route, req.uri()).await
    }
}

async fn summary_observation(route: Route, uri: &Uri) -> S3Result<AdminResponse> {
    let started = mrf::now_ms();
    let (index, _, limit) = parse_query(uri, &route, CursorKind::Summary)?;
    let deadline = tokio::time::Instant::now() + QUERY_TIMEOUT;
    let drain_deadline = tokio::time::Instant::now() + Duration::from_millis(3000);
    let mut nodes = loop {
        let observed = observe_summaries(&route, index, limit, deadline).await;
        let all_ok = !observed.is_empty() && observed.iter().all(|node| node.state == "ok");
        if index != 0 || !all_ok || unparked_cluster_mrf_pending(&observed) == 0 || tokio::time::Instant::now() >= drain_deadline
        {
            break observed;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let next_cursor = summary_continuation(&route, index, &mut nodes)?;
    response(&route, started, nodes, next_cursor)
}

fn summary_continuation(route: &Route, index: usize, nodes: &mut Vec<NodeObservation>) -> S3Result<Option<String>> {
    // A timed-out node has been attempted. Unstarted nodes remain resumable,
    // so a slow prefix cannot permanently hide the rest of the topology.
    let consumed = nodes
        .iter()
        .position(|node| node.state == "budget_exceeded")
        .unwrap_or(nodes.len());
    nodes.truncate((consumed + 1).min(nodes.len()));
    continuation(route, index + consumed, None, CursorKind::Summary)
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum CursorKind {
    Summary,
    Responsibilities,
    Active,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Cursor {
    kind: CursorKind,
    topology: String,
    node_id: String,
    node_index: usize,
    after: Option<Uuid>,
}

fn encode_cursor(cursor: &Cursor) -> S3Result<String> {
    serde_json::to_vec(cursor)
        .map(|bytes| base64_simd::URL_SAFE_NO_PAD.encode_to_string(bytes))
        .map_err(|_| admin_error(S3ErrorCode::InternalError, "MRF cursor encoding failed"))
}

fn parse_query(uri: &Uri, route: &Route, kind: CursorKind) -> S3Result<(usize, Option<Uuid>, usize)> {
    let mut seen = HashSet::new();
    let mut cursor = None;
    let (mut limit, maximum) = match kind {
        CursorKind::Summary => (SUMMARY_NODE_BUDGET, SUMMARY_NODE_BUDGET),
        CursorKind::Responsibilities | CursorKind::Active => {
            (MRF_RESPONSIBILITY_LIST_DEFAULT_LIMIT, MRF_RESPONSIBILITY_LIST_MAX_LIMIT)
        }
    };
    for (key, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        if !seen.insert(key.to_string()) {
            return Err(invalid_cursor());
        }
        match key.as_ref() {
            "view" if kind == CursorKind::Active && value == "active" => {}
            "view"
                if uri.path() == "/rustfs/admin/v5/healResponsibilities"
                    && matches!(
                        (kind, value.as_ref()),
                        (CursorKind::Summary, "SUMMARY") | (CursorKind::Active | CursorKind::Responsibilities, "DETAIL")
                    ) => {}
            "active"
                if uri.path() == "/rustfs/admin/v5/healResponsibilities" && kind == CursorKind::Active && value == "true" => {}
            "limit" => {
                limit = value.parse().map_err(|_| invalid_cursor())?;
                if !(1..=maximum).contains(&limit) {
                    return Err(invalid_cursor());
                }
            }
            "cursor" if value.len() <= 1024 => {
                let bytes = base64_simd::URL_SAFE_NO_PAD
                    .decode_to_vec(value.as_bytes())
                    .map_err(|_| invalid_cursor())?;
                cursor = Some(serde_json::from_slice::<Cursor>(&bytes).map_err(|_| invalid_cursor())?);
            }
            _ => return Err(invalid_cursor()),
        }
    }
    let Some(cursor) = cursor else {
        return Ok((0, None, limit));
    };
    if cursor.kind != kind || (kind == CursorKind::Summary && cursor.after.is_some()) {
        return Err(invalid_cursor());
    }
    validate_cursor(&cursor, &route.fingerprint, &route.nodes)?;
    Ok((cursor.node_index, cursor.after, limit))
}

fn continuation(route: &Route, index: usize, after: Option<Uuid>, kind: CursorKind) -> S3Result<Option<String>> {
    route
        .nodes
        .get(index)
        .map(|node| {
            encode_cursor(&Cursor {
                kind,
                topology: route.fingerprint.clone(),
                node_id: node.id.clone(),
                node_index: index,
                after,
            })
        })
        .transpose()
}

fn validate_cursor(cursor: &Cursor, fingerprint: &str, nodes: &[Target]) -> S3Result<()> {
    if cursor.topology != fingerprint
        || cursor.after.is_some_and(|id| id.is_nil())
        || nodes.get(cursor.node_index).is_none_or(|node| node.id != cursor.node_id)
    {
        return Err(invalid_cursor());
    }
    Ok(())
}

fn invalid_cursor() -> rustfs_s3_types::S3Error {
    admin_error(S3ErrorCode::InvalidArgument, "invalid MRF page or topology changed; restart observation")
}

fn list_kind(uri: &Uri) -> CursorKind {
    if url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .any(|(key, value)| key == "view" && value == "active")
    {
        CursorKind::Active
    } else {
        CursorKind::Responsibilities
    }
}

struct ListHandler;
#[async_trait::async_trait]
impl Operation for ListHandler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_heal_admin_request(&req).await?;
        let route = Route::prepare_v4(&req)?;
        page_observation(route, req.uri(), list_kind(req.uri())).await
    }
}

async fn page_observation(route: Route, uri: &Uri, kind: CursorKind) -> S3Result<AdminResponse> {
    let started = mrf::now_ms();
    let (mut index, mut after, limit) = parse_query(uri, &route, kind)?;
    let deadline = tokio::time::Instant::now() + QUERY_TIMEOUT;
    let mut remaining = limit;
    let mut nodes = Vec::new();
    while index < route.nodes.len() && nodes.len() < PAGE_NODE_BUDGET && remaining > 0 && tokio::time::Instant::now() < deadline {
        let operation = if kind == CursorKind::Active {
            MrfOperation::ListActive {
                cursor: after,
                limit: remaining,
            }
        } else {
            MrfOperation::List {
                cursor: after,
                limit: remaining,
            }
        };
        let mut node = route
            .observe(
                &route.nodes[index],
                operation,
                deadline.saturating_duration_since(tokio::time::Instant::now()),
            )
            .await;
        if let Some(MrfReply::List { snapshot, .. }) = &node.reply {
            remaining -= snapshot.responsibilities.len();
            if let Some(next) = snapshot.next_cursor {
                after = Some(next);
                nodes.push(node);
                break;
            }
        } else if node.state == "ok" {
            node.state = "invalid_peer_page".into();
            node.reply = None;
        }
        nodes.push(node);
        index += 1;
        after = None;
    }
    let next_cursor = continuation(&route, index, after, kind)?;
    response(&route, started, nodes, next_cursor)
}

fn valid_reply(operation: &MrfOperation, reply: &MrfReply) -> bool {
    match (operation, reply) {
        (_, MrfReply::Error { .. }) => true,
        (MrfOperation::Summary {}, MrfReply::Summary { summary }) => summary.contract_version == 1,
        (MrfOperation::List { cursor, limit }, MrfReply::List { snapshot, .. }) => valid_page(snapshot, *cursor, *limit),
        (MrfOperation::ListRevisions { cursor, limit, parked }, MrfReply::Revisions { page }) => {
            responsibilities_v5::valid_page(page, *cursor, *limit, *parked)
        }
        (MrfOperation::ListActive { cursor, limit }, MrfReply::List { snapshot, .. }) => {
            valid_page(snapshot, *cursor, *limit) && snapshot.responsibilities.iter().all(|row| row.status == "active")
        }
        (MrfOperation::Get { id }, MrfReply::Get { observation }) => {
            observation.contract_version == 1
                && observation
                    .responsibility
                    .as_ref()
                    .is_none_or(|row| row.responsibility_id == *id)
                && observation
                    .revision
                    .as_ref()
                    .is_none_or(|revision| observation.responsibility.is_some() && mrf::valid_revision(revision))
        }
        (MrfOperation::Action { request, .. } | MrfOperation::GuardedAction { request, .. }, MrfReply::Action { action }) => {
            action.responsibility_id == request.responsibility_id
                && action.state == request.action.acknowledged_state()
                && !action.data_verified
                && action.durable_responsibility_retained
        }
        (MrfOperation::Diagnostics { id }, MrfReply::Diagnostics { diagnostics }) => {
            diagnostics.contract_version == 1
                && diagnostics.responsibility_id == *id
                && !diagnostics.process_epoch.is_nil()
                && diagnostics.attempts.len() <= 64
                && diagnostics.attempts.iter().all(|attempt| {
                    let usable_task_id = attempt
                        .task_id
                        .as_ref()
                        .is_some_and(|task| !task.is_empty() && task.len() <= 256);
                    !attempt.source.is_empty()
                        && attempt.source.len() <= 64
                        && attempt
                            .task_source
                            .as_ref()
                            .is_none_or(|source| !source.is_empty() && source.len() <= 64)
                        && match attempt.admission.as_str() {
                            "accepted" | "merged" => usable_task_id,
                            "full" | "dropped" => attempt.task_id.is_none(),
                            _ => false,
                        }
                })
                && diagnostics.terminal.as_ref().is_none_or(|terminal| {
                    matches!(terminal.state.as_str(), "repair_evidence" | "scope_retired" | "verified_absence")
                })
        }
        (MrfOperation::Receipt { id, request_id }, MrfReply::Receipt { receipt }) => {
            receipt.contract_version == 1
                && receipt.responsibility_id == *id
                && receipt.request_id == *request_id
                && receipt.action.as_ref().is_none_or(|action| {
                    action.responsibility_id == *id
                        && matches!(action.state.as_str(), "refreshed" | "active" | "operatorAcceptedUnverified")
                        && !action.data_verified
                        && action.durable_responsibility_retained
                })
                && receipt
                    .actor
                    .as_ref()
                    .is_none_or(|actor| !actor.trim().is_empty() && actor.len() <= 256)
                && receipt.expected_revision.as_deref().is_none_or(mrf::valid_revision)
                && receipt.request_digest.as_deref().is_none_or(mrf::valid_revision)
                && (receipt.action.is_none()
                    || receipt.actor.is_some() && receipt.expected_revision.is_some() && receipt.request_digest.is_some())
        }
        _ => false,
    }
}

fn valid_page(
    snapshot: &rustfs_heal::heal::mrf_queue::MrfLegacyResponsibilitySnapshot,
    after: Option<Uuid>,
    limit: usize,
) -> bool {
    if snapshot.contract_version != 2 || !snapshot.node_local || snapshot.responsibilities.len() > limit {
        return false;
    }
    let mut previous = after;
    for row in &snapshot.responsibilities {
        if row.responsibility_id.is_nil() || previous.is_some_and(|id| row.responsibility_id <= id) {
            return false;
        }
        previous = Some(row.responsibility_id);
    }
    snapshot.next_cursor.is_none() || (!snapshot.responsibilities.is_empty() && snapshot.next_cursor == previous)
}

struct GetHandler;

fn detail_operation(uri: &Uri, id: Uuid) -> S3Result<MrfOperation> {
    let mut view = None;
    let mut request_id = None;
    for (key, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        match key.as_ref() {
            "view" if view.is_none() => view = Some(value),
            "request_id" if request_id.is_none() => {
                request_id = Some(
                    Uuid::parse_str(&value)
                        .ok()
                        .filter(|request_id| !request_id.is_nil())
                        .ok_or_else(invalid_cursor)?,
                );
            }
            _ => return Err(invalid_cursor()),
        }
    }
    match (view.as_deref(), request_id) {
        (None, None) => Ok(MrfOperation::Get { id }),
        (Some("diagnostics"), None) => Ok(MrfOperation::Diagnostics { id }),
        (Some("receipt"), Some(request_id)) => Ok(MrfOperation::Receipt { id, request_id }),
        _ => Err(invalid_cursor()),
    }
}

fn parse_id(params: &Params<'_, '_>, name: &str) -> S3Result<Uuid> {
    params
        .get(name)
        .and_then(|value| Uuid::parse_str(value).ok())
        .filter(|id| !id.is_nil())
        .ok_or_else(|| admin_error(S3ErrorCode::InvalidArgument, "invalid MRF identifier"))
}

#[async_trait::async_trait]
impl Operation for GetHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_heal_admin_request(&req).await?;
        let id = parse_id(&params, "id")?;
        let operation = detail_operation(req.uri(), id)?;
        let route = Route::prepare_v4(&req)?;
        let target = route.target(params.get("node_id").unwrap_or_default())?;
        let started = mrf::now_ms();
        let node = route.observe(target, operation, QUERY_TIMEOUT).await;
        response(&route, started, vec![node], None)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RoutedAction {
    node_id: String,
    request: MrfLegacyResponsibilityActionRequest,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RoutedGuardedAction {
    node_id: String,
    expected_revision: String,
    request: MrfLegacyResponsibilityActionRequest,
}

struct ActionHandler;

fn guarded_action_query(uri: &Uri) -> S3Result<bool> {
    match uri.query().unwrap_or_default() {
        "" => Ok(false),
        "version=2" => Ok(true),
        _ => Err(invalid_cursor()),
    }
}

#[async_trait::async_trait]
impl Operation for ActionHandler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let actor = authenticate_heal_admin_request(&req).await?;
        let guarded = guarded_action_query(req.uri())?;
        let route = Route::prepare_v4(&req)?;
        let bytes = req
            .take_body()
            .store_all_limited(rustfs_protos::MRF_LIFECYCLE_MAX_COMMAND_BYTES)
            .await
            .map_err(|_| admin_error(S3ErrorCode::InvalidRequest, "MRF action body too large or unreadable"))?;
        let invalid_body = |_| admin_error(S3ErrorCode::InvalidRequest, "invalid MRF action");
        let invalid_action = |reason| admin_error(S3ErrorCode::InvalidRequest, reason);
        let (node_id, operation) = match guarded {
            false => {
                let action: RoutedAction = serde_json::from_slice(&bytes).map_err(invalid_body)?;
                validate_mrf_legacy_responsibility_action(&action.request).map_err(invalid_action)?;
                (
                    action.node_id,
                    MrfOperation::Action {
                        actor,
                        request: Box::new(action.request),
                    },
                )
            }
            true => {
                let action: RoutedGuardedAction = serde_json::from_slice(&bytes).map_err(invalid_body)?;
                mrf::validate_guarded_action(&action.request, &action.expected_revision).map_err(invalid_action)?;
                (
                    action.node_id,
                    MrfOperation::GuardedAction {
                        actor,
                        expected_revision: action.expected_revision,
                        request: Box::new(action.request),
                    },
                )
            }
        };
        let target = route.target(&node_id)?;
        recovery_identity::require_active(&req, &route.context)?;
        let started = mrf::now_ms();
        let node = route.observe(target, operation, Duration::from_secs(30)).await;
        response(&route, started, vec![node], None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
    use rustfs_heal::heal::mrf_queue::management::MrfResponsibilityObservation;
    use rustfs_heal::heal::mrf_queue::{MrfLegacyResponsibility, MrfLegacyResponsibilitySnapshot};
    use rustfs_iam::store::{
        Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;
    use serde_json::json;

    struct ReadyIam(Arc<rustfs_iam::sys::IamSys<ObjectStore>>);

    impl IamInterface for ReadyIam {
        fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<ObjectStore>> {
            self.0.clone()
        }

        fn is_ready(&self) -> bool {
            true
        }
    }

    struct TestKms;

    impl KmsInterface for TestKms {
        fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
            Arc::new(rustfs_kms::KmsServiceManager::new())
        }
    }

    async fn test_context() -> (tempfile::TempDir, Arc<AppContext>) {
        let (directory, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        ObjectStore::new(store.clone())
            .save_iam_config(json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("persist IAM format");
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.expect("build isolated IAM");
        (directory, Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms))))
    }

    fn responsibility(id: u128) -> MrfLegacyResponsibility {
        MrfLegacyResponsibility {
            responsibility_id: Uuid::from_u128(id),
            bucket: "test-bucket".into(),
            object: "object".into(),
            source_bucket_incarnation_id: None,
            version_id: None,
            pool_index: Some(0),
            set_index: Some(0),
            bucket_incarnation_id: None,
            enqueued_at_ms: 1,
            status: "legacy_generation_unobserved".into(),
            held_since_ms: Some(1),
            delete_transaction_id: None,
            accepted: None,
            last_identity_probe_result: None,
            last_identity_probe_at_ms: None,
            next_identity_probe_at_ms: None,
        }
    }

    fn page(ids: &[u128]) -> MrfLegacyResponsibilitySnapshot {
        MrfLegacyResponsibilitySnapshot {
            contract_version: 2,
            node_local: true,
            checkpoint_owner: Some(Uuid::from_u128(100)),
            checkpoint_sequence: Some(1),
            held_count: 0,
            legacy_generation_unknown_count: ids.len(),
            bucket_incarnation_changed_count: 0,
            operator_accepted_count: 0,
            responsibilities: ids.iter().map(|id| responsibility(*id)).collect(),
            next_cursor: ids.last().map(|id| Uuid::from_u128(*id)),
        }
    }

    fn summary() -> MrfLifecycleSummary {
        MrfLifecycleSummary {
            contract_version: 1,
            sampled_at_ms: 1,
            checkpoint_readable: true,
            checkpoint_owner: Some(Uuid::from_u128(100)),
            checkpoint_sequence: Some(1),
            active_responsibility_count: 0,
            held_count: 0,
            legacy_generation_unknown_count: 1,
            bucket_incarnation_changed_count: 0,
            operator_accepted_count: 0,
            best_effort_queue_depth: 0,
            responsibility_bytes: 128,
            scanner_heal_executed: 0,
            read_repair_executed: 0,
            recreate_failed_loops: 0,
        }
    }

    fn refresh_operation() -> MrfOperation {
        MrfOperation::Action {
            actor: "test-operator".into(),
            request: Box::new(
                serde_json::from_value(json!({
                    "action": "refresh",
                    "responsibilityId": Uuid::from_u128(1)
                }))
                .expect("valid refresh request"),
            ),
        }
    }

    fn action_result(state: &str) -> mrf::MrfActionResult {
        mrf::MrfActionResult {
            responsibility_id: Uuid::from_u128(1),
            state: state.into(),
            data_verified: false,
            durable_responsibility_retained: true,
        }
    }

    fn node_observation(index: usize, state: &str) -> NodeObservation {
        NodeObservation {
            node_id: format!("node-{index}"),
            host: format!("node-{index}:9000"),
            state: state.into(),
            reply: None,
        }
    }

    #[test]
    fn cursor_cannot_switch_node_or_topology_or_use_nil_progress() {
        let nodes = vec![Target {
            id: "node-a".into(),
            host: "a".into(),
            local: true,
        }];
        let mut cursor = Cursor {
            kind: CursorKind::Summary,
            topology: "topology".into(),
            node_id: "node-a".into(),
            node_index: 0,
            after: None,
        };
        assert!(validate_cursor(&cursor, "topology", &nodes).is_ok());
        assert!(validate_cursor(&cursor, "changed", &nodes).is_err());
        cursor.node_id = "arbitrary-url".into();
        assert!(validate_cursor(&cursor, "topology", &nodes).is_err());
        cursor.node_id = "node-a".into();
        cursor.after = Some(Uuid::nil());
        assert!(validate_cursor(&cursor, "topology", &nodes).is_err());
        cursor.after = None;
        cursor.node_index = nodes.len();
        assert!(validate_cursor(&cursor, "topology", &nodes).is_err());
    }

    #[test]
    #[serial_test::serial]
    fn summary_cursor_resumes_past_32_nodes_and_timed_out_prefix() {
        crate::app::gating_test_env::run_large_stack_test("mrf-summary-cursor", || async {
            let (_directory, context) = test_context().await;
            let route = Route {
                context,
                fingerprint: "topology".into(),
                nodes: (0..65)
                    .map(|index| Target {
                        id: format!("node-{index}"),
                        host: format!("node-{index}:9000"),
                        local: false,
                    })
                    .collect(),
            };
            let expired = observe_summaries(&route, 0, route.nodes.len(), tokio::time::Instant::now()).await;
            assert_eq!(expired.len(), 65);
            assert!(
                expired
                    .iter()
                    .all(|node| node.state == "budget_exceeded" && node.reply.is_none())
            );
            assert_eq!(expired[64].node_id, route.nodes[64].id);
            let uri: Uri = ROOT.parse().expect("summary URI");
            assert_eq!(parse_query(&uri, &route, CursorKind::Summary).unwrap(), (0, None, 32));
            for (index, count, next_index) in [(0, 32, Some(32)), (32, 32, Some(64)), (64, 1, None)] {
                let mut nodes = (index..index + count).map(|index| node_observation(index, "ok")).collect();
                let cursor = summary_continuation(&route, index, &mut nodes).unwrap();
                assert_eq!(nodes.len(), count);
                if let Some(next_index) = next_index {
                    let cursor = cursor.expect("remaining topology must have a cursor");
                    let uri: Uri = format!("{ROOT}?cursor={cursor}").parse().unwrap();
                    assert_eq!(parse_query(&uri, &route, CursorKind::Summary).unwrap(), (next_index, None, 32));
                    assert!(parse_query(&uri, &route, CursorKind::Responsibilities).is_err());
                } else {
                    assert!(cursor.is_none(), "the last node ends pagination");
                }
            }

            let mut nodes = vec![
                node_observation(32, "timed_out"),
                node_observation(33, "timed_out"),
                node_observation(34, "budget_exceeded"),
                node_observation(35, "budget_exceeded"),
            ];
            let cursor = summary_continuation(&route, 32, &mut nodes).unwrap().unwrap();
            assert_eq!(
                nodes.iter().map(|node| node.node_id.as_str()).collect::<Vec<_>>(),
                ["node-32", "node-33", "node-34"]
            );
            let uri: Uri = format!("{ROOT}?cursor={cursor}").parse().unwrap();
            assert_eq!(parse_query(&uri, &route, CursorKind::Summary).unwrap(), (34, None, 32));
            let (_, _, mut body) = response(&route, 1, nodes, Some(cursor)).unwrap().into_parts();
            let observation: serde_json::Value = serde_json::from_slice(&body.store_all_limited(8192).await.unwrap()).unwrap();
            assert_eq!(observation["pageComplete"], false);
            assert_eq!(observation["expectedNodes"], 65);

            let mut unstarted = vec![
                node_observation(10, "budget_exceeded"),
                node_observation(11, "budget_exceeded"),
            ];
            let cursor = summary_continuation(&route, 10, &mut unstarted).unwrap().unwrap();
            assert_eq!(unstarted.len(), 1);
            let uri: Uri = format!("{ROOT}?cursor={cursor}").parse().unwrap();
            assert_eq!(parse_query(&uri, &route, CursorKind::Summary).unwrap(), (10, None, 32));
            let (_, _, mut body) = response(&route, 1, Vec::new(), Some(cursor)).unwrap().into_parts();
            let observation: serde_json::Value = serde_json::from_slice(&body.store_all_limited(8192).await.unwrap()).unwrap();
            assert_eq!(observation["pageComplete"], false, "no observed nodes cannot establish completeness");

            let after = Some(Uuid::from_u128(7));
            let cursor = continuation(&route, 32, after, CursorKind::Responsibilities)
                .unwrap()
                .unwrap();
            let uri: Uri = format!("{ROOT}/responsibilities?cursor={cursor}&limit=1").parse().unwrap();
            assert_eq!(parse_query(&uri, &route, CursorKind::Responsibilities).unwrap(), (32, after, 1));
            assert!(parse_query(&uri, &route, CursorKind::Summary).is_err());
            assert!(parse_query(&uri, &route, CursorKind::Active).is_err());
            let cursor = continuation(&route, 32, after, CursorKind::Active).unwrap().unwrap();
            let uri: Uri = format!("{ROOT}/responsibilities?view=active&cursor={cursor}&limit=1")
                .parse()
                .unwrap();
            assert_eq!(parse_query(&uri, &route, CursorKind::Active).unwrap(), (32, after, 1));
            assert!(parse_query(&uri, &route, CursorKind::Responsibilities).is_err());
            let cursor = continuation(&route, 32, after, CursorKind::Summary).unwrap().unwrap();
            let uri: Uri = format!("{ROOT}?cursor={cursor}").parse().unwrap();
            assert!(parse_query(&uri, &route, CursorKind::Summary).is_err());

            let valid_cursor = continuation(&route, 32, None, CursorKind::Summary).unwrap().unwrap();
            for query in [
                "limit=0".to_owned(),
                "limit=33".to_owned(),
                "limit=1&limit=2".to_owned(),
                "unknown=1".to_owned(),
                "cursor=not-json".to_owned(),
                format!("cursor={valid_cursor}&cursor={valid_cursor}"),
            ] {
                let uri: Uri = format!("{ROOT}?{query}").parse().unwrap();
                let error = parse_query(&uri, &route, CursorKind::Summary).expect_err("invalid query must fail");
                assert_eq!(error.code(), &S3ErrorCode::InvalidArgument, "query: {query}");
            }
        });
    }

    #[test]
    fn valid_reply_rejects_mismatched_operation_even_when_reply_is_successful() {
        let cases = [
            (MrfOperation::Summary {}, MrfReply::Summary { summary: summary() }),
            (
                MrfOperation::List { cursor: None, limit: 2 },
                MrfReply::List {
                    snapshot: page(&[1, 2]),
                    observed_at_ms: 1,
                },
            ),
            (
                MrfOperation::Get { id: Uuid::from_u128(1) },
                MrfReply::Get {
                    observation: Box::new(MrfResponsibilityObservation {
                        contract_version: 1,
                        observed_at_ms: 1,
                        responsibility: Some(responsibility(1)),
                        revision: None,
                    }),
                },
            ),
            (
                refresh_operation(),
                MrfReply::Action {
                    action: action_result("refreshed"),
                },
            ),
        ];
        for (operation_index, (operation, _)) in cases.iter().enumerate() {
            for (reply_index, (_, reply)) in cases.iter().enumerate() {
                assert!(reply.is_success());
                assert_eq!(valid_reply(operation, reply), operation_index == reply_index);
            }
            let error = MrfReply::Error {
                code: "unavailable".into(),
            };
            assert!(valid_reply(operation, &error));
            assert!(!error.is_success());
        }
    }

    #[test]
    fn valid_reply_rejects_unknown_versions_and_wrong_responsibility_identity() {
        let mut invalid_summary = summary();
        invalid_summary.contract_version = 2;
        assert!(!valid_reply(
            &MrfOperation::Summary {},
            &MrfReply::Summary {
                summary: invalid_summary
            }
        ));

        let unreadable = MrfReply::Summary {
            summary: MrfLifecycleSummary {
                checkpoint_readable: false,
                ..summary()
            },
        };
        assert!(valid_reply(&MrfOperation::Summary {}, &unreadable));
        assert!(!unreadable.is_success(), "unreadable cached counts must remain a partial observation");

        let operation = MrfOperation::Get { id: Uuid::from_u128(1) };
        for (version, row) in [
            (2, Some(responsibility(1))),
            (1, Some(responsibility(2))),
            (1, Some(responsibility(0))),
        ] {
            let reply = MrfReply::Get {
                observation: Box::new(MrfResponsibilityObservation {
                    contract_version: version,
                    observed_at_ms: 1,
                    responsibility: row,
                    revision: None,
                }),
            };
            assert!(!valid_reply(&operation, &reply));
        }
        let absent = MrfReply::Get {
            observation: Box::new(MrfResponsibilityObservation {
                contract_version: 1,
                observed_at_ms: 1,
                responsibility: None,
                revision: None,
            }),
        };
        assert!(valid_reply(&operation, &absent));
        let encoded = serde_json::to_value(absent).unwrap();
        assert!(encoded["observation"]["responsibility"].is_null());
        assert!(encoded["observation"].get("dataVerified").is_none());
    }

    #[test]
    fn valid_reply_rejects_invalid_peer_page_order_bounds_and_cursor() {
        let operation = MrfOperation::List {
            cursor: Some(Uuid::from_u128(1)),
            limit: 2,
        };
        let valid = page(&[2, 3]);
        assert!(valid_reply(
            &operation,
            &MrfReply::List {
                snapshot: valid.clone(),
                observed_at_ms: 1
            }
        ));

        let mut wrong_version = valid.clone();
        wrong_version.contract_version = 1;
        let mut not_node_local = valid.clone();
        not_node_local.node_local = false;
        let mut wrong_cursor = valid.clone();
        wrong_cursor.next_cursor = Some(Uuid::from_u128(4));
        let mut empty_with_cursor = page(&[]);
        empty_with_cursor.next_cursor = Some(Uuid::from_u128(1));
        for snapshot in [
            wrong_version,
            not_node_local,
            wrong_cursor,
            empty_with_cursor,
            page(&[2, 3, 4]),
            page(&[0, 2]),
            page(&[1, 2]),
            page(&[2, 2]),
            page(&[3, 2]),
        ] {
            assert!(!valid_reply(
                &operation,
                &MrfReply::List {
                    snapshot,
                    observed_at_ms: 1
                }
            ));
        }
        assert!(valid_reply(
            &operation,
            &MrfReply::List {
                snapshot: page(&[]),
                observed_at_ms: 1
            }
        ));
        let mut final_page = valid;
        final_page.next_cursor = None;
        assert!(valid_reply(
            &operation,
            &MrfReply::List {
                snapshot: final_page,
                observed_at_ms: 1
            }
        ));
    }

    #[test]
    fn valid_reply_rejects_action_identity_state_or_unverified_retention_claim_changes() {
        for (action, state) in [
            ("refresh", "refreshed"),
            ("recheck", "active"),
            ("acceptUnverifiedRisk", "operatorAcceptedUnverified"),
        ] {
            let mut value = json!({
                "action": action,
                "responsibilityId": Uuid::from_u128(1),
                "expectedBucketIncarnationId": Uuid::from_u128(2)
            });
            if action == "acceptUnverifiedRisk" {
                value["acknowledgeUnverifiedDataRisk"] = json!(true);
                value["acknowledgeUnknownSourceIncarnation"] = json!(true);
                value["acknowledgeBucketIncarnationMismatch"] = json!(false);
                value["reason"] = json!("operator accepted legacy risk");
                value["reference"] = json!("incident-1");
                value["requestId"] = json!(Uuid::from_u128(3));
            }
            let request = serde_json::from_value(value).expect("valid action fixture");
            validate_mrf_legacy_responsibility_action(&request).expect("action is accepted by production validation");
            let operation = MrfOperation::Action {
                actor: "test-operator".into(),
                request: Box::new(request),
            };
            let result = action_result(state);
            assert!(valid_reply(&operation, &MrfReply::Action { action: result.clone() }));
            let mut wrong_id = result.clone();
            wrong_id.responsibility_id = Uuid::from_u128(4);
            for other_state in ["refreshed", "active", "operatorAcceptedUnverified", "completed"] {
                if other_state != state {
                    let mut wrong_state = result.clone();
                    wrong_state.state = other_state.into();
                    assert!(!valid_reply(&operation, &MrfReply::Action { action: wrong_state }));
                }
            }
            let mut verified = result.clone();
            verified.data_verified = true;
            let mut retired = result;
            retired.durable_responsibility_retained = false;
            for action in [wrong_id, verified, retired] {
                assert!(!valid_reply(&operation, &MrfReply::Action { action }));
            }
        }
    }

    #[test]
    fn active_page_rejects_parked_rows() {
        let mut snapshot = page(&[1]);
        let operation = MrfOperation::ListActive { cursor: None, limit: 1 };
        assert!(!valid_reply(
            &operation,
            &MrfReply::List {
                snapshot: snapshot.clone(),
                observed_at_ms: 1,
            },
        ));
        snapshot.responsibilities[0].status = "active".into();
        assert!(valid_reply(
            &operation,
            &MrfReply::List {
                snapshot,
                observed_at_ms: 1,
            },
        ));
    }

    #[test]
    fn diagnostics_proves_target_and_task_admission_but_may_have_no_terminal_evidence() {
        let id = Uuid::from_u128(1);
        let operation = MrfOperation::Diagnostics { id };
        let reply = json!({
            "result": "diagnostics",
            "diagnostics": {
                "contractVersion": 1,
                "observedAtMs": 1,
                "processEpoch": Uuid::from_u128(2),
                "responsibilityId": id,
                "attempts": [
                    { "taskId": "canonical-task", "source": "mrf", "taskSource": "scanner",
                      "admission": "merged", "observedAtMs": 1 },
                    { "taskId": null, "source": "mrf", "admission": "full", "observedAtMs": 1 }
                ],
                "terminal": null
            }
        });
        for (pointer, wrong_value) in [
            ("/diagnostics/responsibilityId", json!(Uuid::from_u128(3))),
            ("/diagnostics/processEpoch", json!(Uuid::nil())),
            ("/diagnostics/attempts/0/taskId", json!(null)),
            ("/diagnostics/attempts/1/taskId", json!("never-admitted")),
        ] {
            let mut invalid = reply.clone();
            *invalid.pointer_mut(pointer).expect("test reply field") = wrong_value;
            assert!(!valid_reply(&operation, &serde_json::from_value(invalid).unwrap()));
        }
        assert!(valid_reply(&operation, &serde_json::from_value(reply).unwrap()));
    }

    #[test]
    fn disposition_receipt_is_bound_to_both_ids_and_never_certifies_data() {
        let id = Uuid::from_u128(1);
        let request_id = Uuid::from_u128(2);
        let operation = MrfOperation::Receipt { id, request_id };
        let reply = json!({
            "result": "receipt",
            "receipt": {
                "contractVersion": 1,
                "responsibilityId": id,
                "requestId": request_id,
                "actor": "storage-operator",
                "expectedRevision": "a".repeat(64),
                "requestDigest": "b".repeat(64),
                "action": action_result("refreshed")
            }
        });
        for (pointer, wrong_value) in [
            ("/receipt/requestId", json!(Uuid::from_u128(3))),
            ("/receipt/action/responsibilityId", json!(Uuid::from_u128(4))),
            ("/receipt/action/dataVerified", json!(true)),
            ("/receipt/expectedRevision", json!("invalid")),
            ("/receipt/requestDigest", json!(null)),
        ] {
            let mut invalid = reply.clone();
            *invalid.pointer_mut(pointer).expect("test reply field") = wrong_value;
            assert!(!valid_reply(&operation, &serde_json::from_value(invalid).unwrap()));
        }
        assert!(valid_reply(&operation, &serde_json::from_value(reply).unwrap()));
        let absent = json!({
            "result": "receipt",
            "receipt": { "contractVersion": 1, "responsibilityId": id, "requestId": request_id, "action": null }
        });
        assert!(valid_reply(&operation, &serde_json::from_value(absent).unwrap()));
    }

    proptest::proptest! {
        #[test]
        fn new_routed_action_rejects_unknown_fields(
            suffix in "[a-zA-Z0-9_]{1,24}",
            nested in proptest::bool::ANY,
        ) {
            let mut body = json!({
                "nodeId": "a".repeat(64),
                "expectedRevision": "b".repeat(64),
                "request": {
                    "action": "refresh",
                    "responsibilityId": Uuid::from_u128(1),
                    "requestId": Uuid::from_u128(2),
                },
            });
            let field = format!("__unknown_{suffix}");
            if nested {
                body["request"][&field] = json!(true);
            } else {
                body[&field] = json!(true);
            }
            proptest::prop_assert!(serde_json::from_value::<RoutedGuardedAction>(body).is_err());
        }
    }

    #[tokio::test]
    async fn cluster_management_routes_require_handler_authentication() {
        let mut router = S3Router::new(false);
        register(&mut router).expect("register MRF cluster routes");
        assert_eq!(router.registered_routes().len(), 4);
        for prefix in ["/rustfs/admin", "/minio/admin"] {
            let handlers: [(Method, &str, &dyn Operation); 8] = [
                (Method::GET, "", &SummaryHandler),
                (Method::GET, "/responsibilities", &ListHandler),
                (Method::GET, "/responsibilities?view=active", &ListHandler),
                (Method::GET, "/responsibilities/node/00000000-0000-4000-8000-000000000001", &GetHandler),
                (
                    Method::GET,
                    "/responsibilities/node/00000000-0000-4000-8000-000000000001?view=diagnostics",
                    &GetHandler,
                ),
                (
                    Method::GET,
                    "/responsibilities/node/00000000-0000-4000-8000-000000000001?view=receipt&request_id=00000000-0000-4000-8000-000000000002",
                    &GetHandler,
                ),
                (Method::POST, "/responsibilities/actions", &ActionHandler),
                (Method::POST, "/responsibilities/actions?version=2", &ActionHandler),
            ];
            for (method, suffix, handler) in handlers {
                let path = format!("{prefix}{ROOT}{suffix}");
                assert!(router.contains_compatible_route(method.clone(), path.split('?').next().unwrap()));
                let req = TestRequest::new(method, path).build();
                let error = handler
                    .call(req, Params::new())
                    .await
                    .expect_err("handler must require authenticated credentials");
                assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
                assert!(error.to_string().contains("authentication required"));
            }
        }
    }

    #[test]
    #[serial_test::serial]
    fn cluster_management_handlers_require_heal_permission() {
        crate::app::gating_test_env::run_large_stack_test("mrf-cluster-permission", || async {
            let previous = crate::runtime_sources::current_app_context();
            let (_directory, context) = test_context().await;
            let iam = context.iam().handle();
            for (key, action) in [("mrf-observer", "admin:ServerInfo"), ("mrf-operator", "admin:Heal")] {
                iam.create_user(
                    key,
                    &AddOrUpdateUserReq {
                        secret_key: "mrf-test-user-secret".into(),
                        policy: None,
                        status: AccountStatus::Enabled,
                    },
                )
                .await
                .expect("create real IAM user");
                let policy = Policy::parse_config(
                    &serde_json::to_vec(&json!({
                        "Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": action}]
                    }))
                    .unwrap(),
                )
                .expect("valid admin policy");
                iam.set_policy(key, policy).await.expect("save IAM policy");
                iam.policy_db_set(key, UserType::Reg, false, key)
                    .await
                    .expect("attach IAM policy");
            }
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "mrf-test-root".into(),
                secret_key: "mrf-test-root-secret".into(),
                status: "on".into(),
                ..Default::default()
            }));
            publish_test_app_context(context.clone());

            // A second embedded app can have its own IAM and server slot even
            // while recovery workers still belong to the first one.
            let slot = crate::storage::authorization::tests::fixture::server_context(context.object_store());
            let embedded = slot.installed_app_context().unwrap();
            let request = TestRequest::new(Method::GET, ROOT).extension(slot).build();
            assert_eq!(
                recovery_identity::require_active(&request, &embedded).unwrap_err().code(),
                &S3ErrorCode::ServiceUnavailable
            );
            assert_eq!(
                recovery_identity::require_active(&request, &context).unwrap_err().code(),
                &S3ErrorCode::ServiceUnavailable
            );
            recovery_identity::require_active(&TestRequest::new(Method::GET, ROOT).build(), &context).unwrap();

            let handlers: [(Method, &str, &dyn Operation); 8] = [
                (Method::GET, "", &SummaryHandler),
                (Method::GET, "/responsibilities", &ListHandler),
                (Method::GET, "/responsibilities?view=active", &ListHandler),
                (Method::GET, "/responsibilities/node/00000000-0000-4000-8000-000000000001", &GetHandler),
                (
                    Method::GET,
                    "/responsibilities/node/00000000-0000-4000-8000-000000000001?view=diagnostics",
                    &GetHandler,
                ),
                (
                    Method::GET,
                    "/responsibilities/node/00000000-0000-4000-8000-000000000001?view=receipt&request_id=00000000-0000-4000-8000-000000000002",
                    &GetHandler,
                ),
                (Method::POST, "/responsibilities/actions", &ActionHandler),
                (Method::POST, "/responsibilities/actions?version=2", &ActionHandler),
            ];
            for (method, suffix, handler) in handlers {
                let req = TestRequest::new(method, format!("{ADMIN_PREFIX}{ROOT}{suffix}"))
                    .credentials("mrf-observer", "mrf-test-user-secret", None)
                    .body("invalid body must not be inspected before authorization")
                    .build();
                let error = handler
                    .call(req, Params::new())
                    .await
                    .expect_err("ServerInfo does not authorize Heal");
                assert_eq!(error.code(), &S3ErrorCode::AccessDenied, "route: {suffix}");
            }
            use responsibilities_v5::*;
            let handlers: [(Method, &dyn Operation); 9] = [
                (Method::GET, &ListHealResponsibilitiesV5Handler),
                (Method::GET, &ListNodeHealResponsibilitiesV5Handler),
                (Method::GET, &GetNodeHealResponsibilityV5Handler),
                (Method::POST, &RefreshHealResponsibilityV5Handler),
                (Method::POST, &RefreshNodeHealResponsibilityV5Handler),
                (Method::POST, &RecheckHealResponsibilityV5Handler),
                (Method::POST, &RecheckNodeHealResponsibilityV5Handler),
                (Method::POST, &AcceptHealUnverifiedRiskV5Handler),
                (Method::POST, &AcceptNodeHealUnverifiedRiskV5Handler),
            ];
            for (method, handler) in handlers {
                let path = "/rustfs/admin/v5/healResponsibilities";
                let denied = TestRequest::new(method.clone(), path)
                    .credentials("mrf-observer", "mrf-test-user-secret", None)
                    .body("reject before inspecting the request")
                    .build();
                let error = handler
                    .call(denied, Params::new())
                    .await
                    .expect_err("ServerInfo alone is insufficient for MRF");
                assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
                let missing = TestRequest::new(method, path).build();
                let error = handler.call(missing, Params::new()).await.expect_err("missing credentials");
                assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
            }
            let authorized = TestRequest::new(Method::GET, ROOT)
                .credentials("mrf-operator", "mrf-test-user-secret", None)
                .build();
            validate_heal_admin_request(&authorized)
                .await
                .expect("Heal policy must pass the same IAM gate");
            if let Some(previous) = previous {
                publish_test_app_context(previous);
            }
        });
    }

    #[test]
    fn enhanced_views_require_an_unambiguous_selection() {
        let id = Uuid::from_u128(1);
        let receipt = Uuid::from_u128(2);
        let select = |query: &str| detail_operation(&format!("/responsibility{query}").parse().unwrap(), id);
        assert!(matches!(select("").unwrap(), MrfOperation::Get { id: found } if found == id));
        assert!(matches!(select("?view=diagnostics").unwrap(), MrfOperation::Diagnostics { id: found } if found == id));
        assert!(matches!(
            select(&format!("?request_id={receipt}&view=receipt")).unwrap(),
            MrfOperation::Receipt { id: found, request_id } if found == id && request_id == receipt
        ));
        for query in [
            "?view=receipt",
            "?view=diagnostics&view=receipt",
            "?view=diagnostics&request_id=invalid",
            "?view=other",
        ] {
            assert!(select(query).is_err(), "{query}");
        }
        assert!(!guarded_action_query(&"/actions".parse().unwrap()).unwrap());
        assert!(guarded_action_query(&"/actions?version=2".parse().unwrap()).unwrap());
        assert!(guarded_action_query(&"/actions?version=2&version=1".parse().unwrap()).is_err());
    }

    #[test]
    fn forwarded_actor_cannot_be_supplied_by_admin_client() {
        let body = r#"{"nodeId":"node","actor":"root","request":{"action":"refresh","responsibilityId":"00000000-0000-4000-8000-000000000001"}}"#;
        assert!(serde_json::from_str::<RoutedAction>(body).is_err());
        let mut body: serde_json::Value = serde_json::from_str(body).unwrap();
        body["expectedRevision"] = json!("a".repeat(64));
        body["request"]["requestId"] = json!(Uuid::from_u128(2));
        assert!(serde_json::from_value::<RoutedGuardedAction>(body.clone()).is_err());
        body.as_object_mut().unwrap().remove("actor");
        let action = serde_json::from_value::<RoutedGuardedAction>(body.clone()).unwrap();
        assert!(mrf::validate_guarded_action(&action.request, &action.expected_revision).is_ok());
        assert!(serde_json::from_value::<RoutedAction>(body).is_err(), "old action rejects new envelope");
    }

    #[test]
    fn summary_drain_keeps_active_work_pending_alongside_parked_responsibilities() {
        let node = |id: &str, active, held, queued| NodeObservation {
            node_id: id.into(),
            host: format!("{id}:9000"),
            state: "ok".into(),
            reply: Some(MrfReply::Summary {
                summary: MrfLifecycleSummary {
                    active_responsibility_count: active,
                    held_count: held,
                    best_effort_queue_depth: queued,
                    legacy_generation_unknown_count: 0,
                    ..summary()
                },
            }),
        };

        // One key is parked while another key on the same node is still being replayed.
        assert_eq!(unparked_cluster_mrf_pending(&[node("n1", 1, 1, 0)]), 1);
        assert_eq!(unparked_cluster_mrf_pending(&[node("n1", 0, 1, 0)]), 0);
        let mixed = [node("n1", 1, 2, 0), node("n2", 0, 1, 3)];
        assert_eq!(unparked_cluster_mrf_pending(&mixed), 4);
    }

    #[test]
    fn summary_observation_aggregates_pending_and_execution_counters() {
        let mut s1 = summary();
        s1.active_responsibility_count = 2;
        s1.best_effort_queue_depth = 1;
        s1.scanner_heal_executed = 5;
        s1.read_repair_executed = 3;
        s1.recreate_failed_loops = 0;

        let mut s2 = summary();
        s2.active_responsibility_count = 1;
        s2.best_effort_queue_depth = 0;
        s2.scanner_heal_executed = 7;
        s2.read_repair_executed = 4;
        s2.recreate_failed_loops = 1;

        let nodes = vec![
            NodeObservation {
                node_id: "n1".into(),
                host: "n1:9000".into(),
                state: "ok".into(),
                reply: Some(MrfReply::Summary { summary: s1 }),
            },
            NodeObservation {
                node_id: "n2".into(),
                host: "n2:9000".into(),
                state: "ok".into(),
                reply: Some(MrfReply::Summary { summary: s2 }),
            },
        ];
        assert_eq!(summarize_cluster_mrf(&nodes), Some((4, 1, 12, 7)));
        assert_eq!(measured_pending(&nodes).expect("readable nodes"), (4, vec![]));
    }

    #[test]
    fn heal_summary_distinguishes_missing_and_unreadable_reports_from_measured_zero() {
        let mut nodes = Vec::new();
        for state in [
            "timed_out",
            "unsupported",
            "invalid_peer_response",
            "budget_exceeded",
            "unavailable",
            "error",
        ] {
            let mut node = node_observation(nodes.len(), state);
            node.node_id = mrf::node_id(&node.host);
            if state == "error" {
                node.reply = Some(MrfReply::Summary {
                    summary: MrfLifecycleSummary {
                        checkpoint_readable: false,
                        active_responsibility_count: 11,
                        ..summary()
                    },
                });
            }
            nodes.push(node);
        }
        for missing in [&[][..], nodes.as_slice()] {
            let err = measured_pending(missing).expect_err("no valid reports");
            assert_eq!(err.code(), &S3ErrorCode::ServiceUnavailable);
        }
        let ids: Vec<_> = nodes.iter().map(|node| mrf::node_id(&node.host)).collect();
        let mut ready = node_observation(nodes.len(), "ok");
        ready.reply = Some(MrfReply::Summary { summary: summary() });
        nodes.push(ready);
        assert_eq!(measured_pending(&nodes).expect("partial, known zero"), (0, ids));
        assert_eq!(summarize_cluster_mrf(&nodes), Some((11, 0, 0, 0)), "v4 retains the cached count");
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn heal_summary_rejects_overflow_within_one_report_and_across_reports() {
        let report = |index, active, depth| NodeObservation {
            reply: Some(MrfReply::Summary {
                summary: MrfLifecycleSummary {
                    active_responsibility_count: active,
                    best_effort_queue_depth: depth,
                    ..summary()
                },
            }),
            ..node_observation(index, "ok")
        };
        assert_eq!(measured_pending(&[report(0, usize::MAX, 0)]).expect("maximum").0, u64::MAX);
        for nodes in [
            vec![report(0, usize::MAX, 1)],
            vec![report(0, usize::MAX, 0), report(1, 0, 1)],
        ] {
            assert_eq!(measured_pending(&nodes).expect_err("overflow").code(), &S3ErrorCode::ServiceUnavailable);
            assert_eq!(summarize_cluster_mrf(&nodes), Some((usize::MAX, 0, 0, 0)));
        }
    }
}
