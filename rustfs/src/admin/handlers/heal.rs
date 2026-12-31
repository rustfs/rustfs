// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::admin::auth::{
    AdminRequestOrigin, AdminResourceScope, authenticate_envelope_credentials_with_context, validate_admin_request,
    validate_admin_request_with_bucket_object,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope};
use crate::admin::storage_api::bucket::is_reserved_or_invalid_bucket;
use crate::admin::storage_api::bucket::utils::is_valid_object_prefix;
use crate::admin::storage_api::error::StorageError;
use crate::admin::storage_api::runtime::EndpointServerPools;
use crate::admin::storage_api::s3::{S3ErrorCode, error as admin_error};
use crate::error::ApiError;
use crate::server::ADMIN_PREFIX;
use crate::storage::rpc::node_service::heal::{
    HealControlCoordinator, NodeHealStatusSnapshot, NodeReplacementRecoveryStatusSnapshot, capture_node_heal_status,
    decode_node_heal_status, decode_node_replacement_recovery_status, heal_control_coordinator, heal_topology_fingerprint,
    validate_heal_selector,
};
#[cfg(test)]
use crate::storage::rpc::node_service::mrf::MrfLegacyResponsibilityAction;
use crate::storage::rpc::node_service::mrf::{MrfLegacyResponsibilityActionRequest, validate_mrf_legacy_responsibility_action};
mod delete_residue;
pub(super) mod jobs_v5;
mod mrf_management;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures_util::future::join_all;
use http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use http::{HeaderMap, HeaderValue, Uri};
use hyper::{Method, StatusCode};
use matchit::Params;
pub(super) use mrf_management::collect_heal_summary;
pub(super) use mrf_management::responsibilities_v5;
use percent_encoding::percent_decode_str;
use rustfs_config::MAX_HEAL_REQUEST_SIZE;
use rustfs_heal::heal::utils::format_set_disk_id;
use rustfs_heal_contracts::heal_channel::{
    HealAdmissionReceipt, HealChannelPriority, HealChannelRequest, HealOpts, HealRequestSource, HealScanMode,
};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{Body, S3Result, s3_error};
use rustfs_scanner::scanner::{BackgroundHealInfo, read_background_heal_info};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::Future;
use std::sync::Arc;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::time::{Duration, timeout};
use tracing::{info, warn};

const LOG_COMPONENT_ADMIN_API: &str = "admin_api";
const LOG_SUBSYSTEM_HEAL_ADMIN: &str = "heal_admin";
const EVENT_ADMIN_REQUEST_REJECTED: &str = "admin_request_rejected";
const EVENT_ADMIN_REQUEST_FAILED: &str = "admin_request_failed";
const EVENT_ADMIN_RESPONSE_EMITTED: &str = "admin_response_emitted";
const LEGACY_ROOT_HEAL_RESPONSE_ID: &str = ".";
const PEER_HEAL_STATUS_TIMEOUT: Duration = Duration::from_secs(5);
const MRF_RESPONSIBILITY_LIST_DEFAULT_LIMIT: usize = 100;
const MRF_RESPONSIBILITY_LIST_MAX_LIMIT: usize = 256;
pub(crate) const REPLACEMENT_RECOVERY_STATUS_ROUTE_SUFFIX: &str = "/v4/heal/replacement-recovery";
pub(crate) const MRF_LEGACY_RESPONSIBILITIES_ROUTE_SUFFIX: &str = "/v4/heal/mrf/responsibilities";
pub(crate) const MRF_LEGACY_RESPONSIBILITIES_ACTIONS_ROUTE_SUFFIX: &str = "/v4/heal/mrf/responsibilities/actions";
const REPLACEMENT_RECOVERY_STATUS_CONTRACT_VERSION: u32 = 2;

#[derive(Debug, Default, Serialize, Deserialize)]
struct HealInitParams {
    bucket: String,
    obj_prefix: String,
    hs: HealOpts,
    client_token: String,
    force_start: bool,
    force_stop: bool,
    /// Incremental result cursor (HS-06): only result items with a sequence
    /// greater than this are returned; absent means full snapshot.
    since_seq: Option<u64>,
}

fn decode_heal_target(params: &Params<'_, '_>) -> S3Result<(String, String)> {
    // Decode captured URI bytes exactly once so a literal %2F does not alias a path separator.
    let bucket = percent_decode_str(params.get("bucket").unwrap_or_default())
        .decode_utf8()
        .map_err(|_| ApiError::invalid_request("invalid bucket name encoding"))?
        .into_owned();
    let object = percent_decode_str(params.get("prefix").unwrap_or_default())
        .decode_utf8()
        .map_err(|_| ApiError::invalid_request("invalid object name encoding"))?
        .into_owned();
    validate_heal_target(&bucket, &object)?;
    Ok((bucket, object))
}

fn extract_heal_init_params(body: &Bytes, uri: &Uri, params: Params<'_, '_>) -> S3Result<HealInitParams> {
    let (bucket, obj_prefix) = decode_heal_target(&params)?;
    let mut hip = HealInitParams {
        bucket,
        obj_prefix,
        ..Default::default()
    };

    if let Some(query) = uri.query() {
        let mut seen = HashSet::with_capacity(3);
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            match key.as_ref() {
                "clientToken" => {
                    if !seen.insert("clientToken") {
                        return Err(s3_error!(InvalidArgument, "duplicate heal query parameter"));
                    }
                    hip.client_token = value.into_owned();
                }
                "forceStart" => {
                    if !seen.insert("forceStart") {
                        return Err(s3_error!(InvalidArgument, "duplicate heal query parameter"));
                    }
                    hip.force_start = parse_heal_query_bool(value.as_ref())?;
                }
                "forceStop" => {
                    if !seen.insert("forceStop") {
                        return Err(s3_error!(InvalidArgument, "duplicate heal query parameter"));
                    }
                    hip.force_stop = parse_heal_query_bool(value.as_ref())?;
                }
                "sinceSeq" => {
                    if !seen.insert("sinceSeq") {
                        return Err(s3_error!(InvalidArgument, "duplicate heal query parameter"));
                    }
                    hip.since_seq = Some(
                        value
                            .parse::<u64>()
                            .map_err(|_| s3_error!(InvalidArgument, "sinceSeq must be a non-negative integer"))?,
                    );
                }
                _ => return Err(s3_error!(InvalidArgument, "unknown heal query parameter")),
            }
        }
    }

    if hip.force_start && (hip.force_stop || !hip.client_token.is_empty()) {
        return Err(s3_error!(
            InvalidRequest,
            "invalid combination of clientToken, forceStart, and forceStop parameters"
        ));
    }

    if hip.client_token.is_empty() {
        hip.hs = serde_json::from_slice(body).map_err(|e| {
            warn!(
                event = EVENT_ADMIN_REQUEST_REJECTED,
                component = LOG_COMPONENT_ADMIN_API,
                subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
                operation = "heal_request_init",
                result = "rejected",
                reason = "request_body_parse_failed",
                error = ?e,
                "admin request rejected"
            );
            s3_error!(InvalidRequest, "err request body parse")
        })?;
    }

    Ok(hip)
}

fn parse_heal_query_bool(value: &str) -> S3Result<bool> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(s3_error!(InvalidArgument, "invalid heal query boolean")),
    }
}

fn validate_heal_target(bucket: &str, obj_prefix: &str) -> S3Result<()> {
    if bucket.is_empty() && !obj_prefix.is_empty() {
        return Err(s3_error!(InvalidRequest, "invalid bucket name"));
    }
    if !bucket.is_empty() && is_reserved_or_invalid_bucket(bucket, false) {
        return Err(s3_error!(InvalidRequest, "invalid bucket name"));
    }
    if !is_valid_object_prefix(obj_prefix) {
        return Err(s3_error!(InvalidRequest, "invalid object name"));
    }

    Ok(())
}

fn encode_heal_control_path(bucket: &str, obj_prefix: &str) -> String {
    if obj_prefix.is_empty() {
        return bucket.to_owned();
    }

    // This identifies an S3 target, not a filesystem path. In particular,
    // a leading slash in the object must not alias the sibling without it.
    format!("{bucket}/{obj_prefix}")
}

fn heal_control_response_id(heal_path: &str, client_token: &str) -> String {
    if !client_token.is_empty() {
        return client_token.to_string();
    }
    if heal_path.is_empty() {
        return LEGACY_ROOT_HEAL_RESPONSE_ID.to_string();
    }
    heal_path.to_string()
}

pub fn register_heal_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    delete_residue::register(r)?;
    mrf_management::register(r)?;
    // Some APIs are only available in EC mode
    // if is_dist_erasure().await || is_erasure().await {
    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/heal/").as_str(),
        AdminOperation(&HealHandler {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/heal/{bucket}").as_str(),
        AdminOperation(&HealHandler {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/heal/{bucket}/{*prefix}").as_str(),
        AdminOperation(&HealHandler {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/background-heal/status").as_str(),
        AdminOperation(&BackgroundHealStatusHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, MRF_LEGACY_RESPONSIBILITIES_ROUTE_SUFFIX).as_str(),
        AdminOperation(&MrfLegacyResponsibilitiesHandler {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, MRF_LEGACY_RESPONSIBILITIES_ACTIONS_ROUTE_SUFFIX).as_str(),
        AdminOperation(&MrfLegacyResponsibilitiesActionHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, REPLACEMENT_RECOVERY_STATUS_ROUTE_SUFFIX).as_str(),
        AdminOperation(&ReplacementRecoveryStatusHandler {}),
    )?;

    Ok(())
}

#[cfg(test)]
#[derive(Default)]
struct HealResp {
    resp_bytes: Vec<u8>,
    api_err: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct HealStartSuccess {
    client_token: String,
    client_address: String,
    start_time: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct HealStatusSettings {
    recursive: bool,
    dry_run: bool,
    remove: bool,
    recreate: bool,
    scan_mode: HealScanMode,
    update_parity: bool,
    #[serde(rename = "nolock")]
    no_lock: bool,
    #[serde(rename = "readRepair")]
    read_repair: bool,
    pool: Option<usize>,
    set: Option<usize>,
}

impl From<HealOpts> for HealStatusSettings {
    fn from(settings: HealOpts) -> Self {
        Self {
            recursive: settings.recursive,
            dry_run: settings.dry_run,
            remove: settings.remove,
            recreate: settings.recreate,
            scan_mode: settings.scan_mode,
            update_parity: settings.update_parity,
            no_lock: settings.no_lock,
            read_repair: settings.read_repair,
            pool: settings.pool,
            set: settings.set,
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct HealTaskStatus {
    #[serde(flatten)]
    payload: HealTaskStatusPayload,
    #[serde(rename = "detail")]
    failure_detail: String,
    start_time: String,
    #[serde(rename = "settings")]
    heal_settings: HealStatusSettings,
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct BackgroundHealStatus<'a> {
    #[serde(flatten)]
    info: &'a BackgroundHealInfo,
    state: HealRuntimeState,
    heal_queue_length: u64,
    heal_active_tasks: u64,
    heal_operations: rustfs_heal::HealOperationsSnapshot,
    #[serde(rename = "healed_items", skip_serializing_if = "is_zero_u64")]
    healed_items: u64,
    #[serde(rename = "read_repair_count", skip_serializing_if = "is_zero_u64")]
    read_repair_count: u64,
    #[serde(rename = "eexist_failures")]
    eexist_failures: u64,
    cluster_status_complete: bool,
    coverage: &'a BackgroundHealCoverage,
    #[serde(skip_serializing_if = "Option::is_none")]
    progress: Option<BackgroundHealProgress>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum HealRuntimeState {
    Disabled,
    Uninitialized,
    Idle,
    Active,
    /// One or more nodes were unreachable and the reachable ones report no
    /// active work, so no definitive cluster verdict exists. Distinct from
    /// `Idle` on purpose: an unreachable peer might be healing, and a partial
    /// answer must not read as "nothing is running".
    Degraded,
}

#[cfg(test)]
fn background_heal_runtime_state(
    services_enabled: bool,
    initialized: bool,
    operations: &rustfs_heal::HealOperationsSnapshot,
) -> HealRuntimeState {
    if !services_enabled {
        return HealRuntimeState::Disabled;
    }
    if !initialized {
        return HealRuntimeState::Uninitialized;
    }
    if operations.queue_length > 0 || operations.active_tasks > 0 || operations.retrying_tasks > 0 {
        HealRuntimeState::Active
    } else {
        HealRuntimeState::Idle
    }
}

pub type BackgroundHealProgress = rustfs_heal::HealProgress;

#[derive(Debug, Serialize)]
pub struct BackgroundHealCoverage {
    pub expected: usize,
    pub responded: usize,
    pub unknown: usize,
    pub reasons: BTreeSet<BackgroundHealCoverageReason>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BackgroundHealCoverageReason {
    NotificationSystemUnavailable,
    PeerTopologyIncomplete,
    PeerStatusUnsupported,
    PeerStatusUnavailable,
}

#[derive(Debug)]
pub(super) struct ClusterHealStatusSnapshot {
    pub(super) info: BackgroundHealInfo,
    pub(super) state: HealRuntimeState,
    pub(super) operations: rustfs_heal::HealOperationsSnapshot,
    pub(super) progress: Option<BackgroundHealProgress>,
    pub(super) completed_healed_objects: u64,
    pub(super) complete: bool,
    pub(super) coverage: BackgroundHealCoverage,
    pub(super) all_initialized: bool,
    pub(super) completed_counts_known: bool,
    pub(super) scan_mode_known: bool,
}

fn add_priority_counts(total: &mut rustfs_heal::HealPriorityCounts, next: rustfs_heal::HealPriorityCounts) {
    total.low = total.low.saturating_add(next.low);
    total.normal = total.normal.saturating_add(next.normal);
    total.high = total.high.saturating_add(next.high);
    total.urgent = total.urgent.saturating_add(next.urgent);
}

fn add_source_counts(total: &mut rustfs_heal::HealSourceCounts, next: rustfs_heal::HealSourceCounts) {
    total.scanner = total.scanner.saturating_add(next.scanner);
    total.admin = total.admin.saturating_add(next.admin);
    total.auto_heal = total.auto_heal.saturating_add(next.auto_heal);
    total.internal = total.internal.saturating_add(next.internal);
    total.read_repair = total.read_repair.saturating_add(next.read_repair);
    total.mrf = total.mrf.saturating_add(next.mrf);
}

fn add_admission_telemetry(total: &mut rustfs_heal::HealAdmissionTelemetry, next: rustfs_heal::HealAdmissionTelemetry) {
    total.accepted = total.accepted.saturating_add(next.accepted);
    total.merged = total.merged.saturating_add(next.merged);
    total.full = total.full.saturating_add(next.full);
    total.dropped = total.dropped.saturating_add(next.dropped);
    total.duplicate = total.duplicate.saturating_add(next.duplicate);
    total.overlap_rejected = total.overlap_rejected.saturating_add(next.overlap_rejected);
    total.displaced = total.displaced.saturating_add(next.displaced);
    total.force_start = total.force_start.saturating_add(next.force_start);
    total.max_start_duration_micros = total.max_start_duration_micros.max(next.max_start_duration_micros);
    total.max_lock_phase_micros = total.max_lock_phase_micros.max(next.max_lock_phase_micros);
}

fn add_operations(total: &mut rustfs_heal::HealOperationsSnapshot, next: rustfs_heal::HealOperationsSnapshot) {
    total.queue_length = total.queue_length.saturating_add(next.queue_length);
    total.active_tasks = total.active_tasks.saturating_add(next.active_tasks);
    total.retrying_tasks = total.retrying_tasks.saturating_add(next.retrying_tasks);
    add_priority_counts(&mut total.queued_by_priority, next.queued_by_priority);
    add_priority_counts(&mut total.active_by_priority, next.active_by_priority);
    add_priority_counts(&mut total.retrying_by_priority, next.retrying_by_priority);
    add_source_counts(&mut total.queued_by_source, next.queued_by_source);
    add_source_counts(&mut total.active_by_source, next.active_by_source);
    add_source_counts(&mut total.retrying_by_source, next.retrying_by_source);
    add_admission_telemetry(&mut total.admission, next.admission);
}

fn aggregate_cluster_heal_status(snapshots: Vec<NodeHealStatusSnapshot>) -> ClusterHealStatusSnapshot {
    let responded = snapshots.len();
    let mut info = BackgroundHealInfo::default();
    let mut operations = rustfs_heal::HealOperationsSnapshot::default();
    let mut progress = Vec::new();
    let mut completed_healed_objects = 0u64;
    let mut any_services_enabled = false;
    let mut any_initialized = false;
    let mut all_initialized = true;
    let mut completed_counts_known = true;
    let mut scan_mode_known = false;

    for snapshot in snapshots {
        let snapshot_info = snapshot.info();
        any_services_enabled |= snapshot.services_enabled;
        any_initialized |= snapshot.initialized;
        all_initialized &= snapshot.initialized;
        completed_counts_known &= snapshot.reports_completed_healed_objects()
            && completed_healed_objects
                .checked_add(snapshot.completed_healed_objects)
                .is_some();
        // A missing scanner record also defaults to Normal, without a bitrot window.
        scan_mode_known |= snapshot_info.current_scan_mode == HealScanMode::Deep
            || (snapshot_info.current_scan_mode == HealScanMode::Normal
                && (snapshot_info.bitrot_start_time.is_some() || snapshot_info.bitrot_start_cycle != 0));
        info.bitrot_start_cycle = info.bitrot_start_cycle.max(snapshot_info.bitrot_start_cycle);
        info.bitrot_start_time = info.bitrot_start_time.max(snapshot_info.bitrot_start_time);
        if snapshot_info.current_scan_mode == HealScanMode::Deep
            || (snapshot_info.current_scan_mode == HealScanMode::Normal && info.current_scan_mode == HealScanMode::Unknown)
        {
            info.current_scan_mode = snapshot_info.current_scan_mode;
        }
        add_operations(&mut operations, snapshot.operations);
        completed_healed_objects = completed_healed_objects.saturating_add(snapshot.completed_healed_objects);
        if let Some(next) = snapshot.progress {
            progress.push(next);
        }
    }

    let progress = rustfs_heal::aggregate_heal_progress(progress);

    let state = if operations.queue_length > 0 || operations.active_tasks > 0 || operations.retrying_tasks > 0 {
        HealRuntimeState::Active
    } else if any_initialized {
        HealRuntimeState::Idle
    } else if any_services_enabled {
        HealRuntimeState::Uninitialized
    } else {
        HealRuntimeState::Disabled
    };

    ClusterHealStatusSnapshot {
        info,
        state,
        operations,
        progress,
        completed_healed_objects,
        all_initialized,
        completed_counts_known,
        scan_mode_known,
        complete: true,
        coverage: BackgroundHealCoverage {
            expected: responded,
            responded,
            unknown: 0,
            reasons: BTreeSet::new(),
        },
    }
}

fn cluster_heal_status_unavailable(reason: &str) -> rustfs_s3_types::S3Error {
    warn!(
        event = EVENT_ADMIN_REQUEST_FAILED,
        component = LOG_COMPONENT_ADMIN_API,
        subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
        operation = "background_heal_status",
        result = "failed",
        reason = reason,
        "cluster heal status unavailable"
    );
    s3_error!(InternalError, "cluster heal status unavailable")
}

fn peer_topology_complete(
    expected_nodes: usize,
    remote_slots: usize,
    unavailable_remote_slots: usize,
    all_slots: usize,
    available_all_slots: usize,
) -> bool {
    let expected_peers = expected_nodes.saturating_sub(1);
    remote_slots == expected_peers
        && unavailable_remote_slots == 0
        && all_slots == expected_nodes
        && available_all_slots == expected_peers
}

pub(super) fn merge_peer_heal_statuses(
    mut snapshots: Vec<NodeHealStatusSnapshot>,
    peer_statuses: Vec<Result<Option<NodeHealStatusSnapshot>, String>>,
    expected_nodes: usize,
    coverage_reason: Option<BackgroundHealCoverageReason>,
) -> S3Result<ClusterHealStatusSnapshot> {
    let mut reasons: BTreeSet<_> = coverage_reason.into_iter().collect();
    for peer_status in peer_statuses {
        match peer_status {
            Ok(Some(snapshot)) => snapshots.push(snapshot),
            Ok(None) => {
                reasons.insert(BackgroundHealCoverageReason::PeerStatusUnsupported);
                warn!(
                    event = EVENT_ADMIN_REQUEST_FAILED,
                    component = LOG_COMPONENT_ADMIN_API,
                    subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
                    operation = "background_heal_status",
                    result = "degraded",
                    reason = "peer_status_unsupported",
                    "cluster heal status is partial during rolling upgrade"
                );
            }
            Err(err) => {
                reasons.insert(BackgroundHealCoverageReason::PeerStatusUnavailable);
                warn!(
                    event = EVENT_ADMIN_REQUEST_FAILED,
                    component = LOG_COMPONENT_ADMIN_API,
                    subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
                    operation = "background_heal_status",
                    result = "degraded",
                    reason = "peer_status_unavailable",
                    error = %err,
                    "cluster heal peer status unavailable"
                );
            }
        }
    }
    if snapshots.is_empty() {
        return Err(cluster_heal_status_unavailable("no_node_status_available"));
    }
    // Completeness requires every condition, not just the snapshot count: the
    // peer queries iterate `peer_clients` while the topology check also
    // examines `all_peer_clients`, and the two are populated independently —
    // so during a reconfiguration the count can equal `expected_nodes` while
    // the topology is known-incomplete. Counting alone would report a
    // definitive answer precisely when the membership itself is in doubt.
    let complete = reasons.is_empty() && snapshots.len() == expected_nodes;
    let mut status = aggregate_cluster_heal_status(snapshots);
    status.complete = complete;
    status.coverage.expected = expected_nodes;
    status.coverage.unknown = expected_nodes.saturating_sub(status.coverage.responded);
    status.coverage.reasons = reasons;
    // A partial answer must never be mistakable for a definitive verdict: an
    // unreachable peer might be mid-heal, so reporting the reachable nodes'
    // "idle" (or disabled/uninitialized) as the cluster state would falsely
    // reassure. Known-active work is safe to report as-is — it cannot
    // reassure. Everything else degrades to an explicit Degraded state so the
    // caller still gets the reachable nodes' data (queue depths, progress,
    // bitrot cycle) with an honest label, instead of the previous cluster-wide
    // 500 that carried no information at all (issue #5850).
    if !complete && status.state != HealRuntimeState::Active {
        status.state = HealRuntimeState::Degraded;
    }
    Ok(status)
}

fn query_peer_heal_status<'a, E>(
    host: &'a str,
    request: impl std::future::Future<Output = Result<Option<Vec<u8>>, E>> + Send + 'a,
    request_timeout: Duration,
) -> BoxFuture<'a, Result<Option<NodeHealStatusSnapshot>, String>>
where
    E: std::fmt::Display + 'a,
{
    Box::pin(async move {
        match timeout(request_timeout, request).await {
            Ok(Ok(Some(status))) => decode_node_heal_status(&status)
                .map(Some)
                .map_err(|err| format!("peer {host}: {err}")),
            Ok(Ok(None)) => Ok(None),
            Ok(Err(err)) => Err(format!("peer {host}: {err}")),
            Err(_) => Err(format!("peer {host}: heal status timed out")),
        }
    })
}

pub(super) async fn collect_background_heal_status(context: &AppContext) -> S3Result<ClusterHealStatusSnapshot> {
    let store = context.object_store();
    let Some(endpoints) = context.endpoints().handle() else {
        return Err(cluster_heal_status_unavailable("endpoint_topology_unavailable"));
    };
    let expected_nodes = endpoints.get_nodes().len();
    if expected_nodes == 0 {
        return Err(cluster_heal_status_unavailable("endpoint_topology_empty"));
    }
    let notification_system = context.notification_system().handle();

    let local_info = read_background_heal_info(store).await;
    read_cluster_heal_status(local_info, notification_system.as_deref(), expected_nodes).await
}

fn read_cluster_heal_status<'a>(
    local_info: BackgroundHealInfo,
    notification_system: Option<&'a crate::admin::storage_api::runtime_sources::NotificationSys>,
    expected_nodes: usize,
) -> BoxFuture<'a, S3Result<ClusterHealStatusSnapshot>> {
    Box::pin(async move {
        let snapshots = vec![capture_node_heal_status(local_info).await];
        if expected_nodes == 1 {
            return Ok(aggregate_cluster_heal_status(snapshots));
        }
        let Some(notification_system) = notification_system else {
            return merge_peer_heal_statuses(
                snapshots,
                Vec::new(),
                expected_nodes,
                Some(BackgroundHealCoverageReason::NotificationSystemUnavailable),
            );
        };
        // An incomplete peer topology (a down member's client slot, a rolling
        // upgrade) previously failed the whole endpoint here, before any peer was
        // queried. Proceed instead: the per-peer query below reports unavailable
        // slots as errors, and merge_peer_heal_statuses folds them into an
        // explicit partial answer (issue #5850).
        let topology_complete = peer_topology_complete(
            expected_nodes,
            notification_system.peer_clients.len(),
            notification_system
                .peer_clients
                .iter()
                .filter(|client| client.is_none())
                .count(),
            notification_system.all_peer_clients.len(),
            notification_system
                .all_peer_clients
                .iter()
                .filter(|client| client.is_some())
                .count(),
        );
        if !topology_complete {
            warn!(
                event = EVENT_ADMIN_REQUEST_FAILED,
                component = LOG_COMPONENT_ADMIN_API,
                subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
                operation = "background_heal_status",
                result = "degraded",
                reason = "peer_topology_incomplete",
                "cluster heal status will be partial"
            );
        }

        let peer_statuses = join_all(notification_system.peer_clients.iter().map(|client| async move {
            let Some(client) = client else {
                return Err("configured peer is unavailable".to_string());
            };
            let host = client.host.to_string();
            query_peer_heal_status(&host, client.background_heal_status(), PEER_HEAL_STATUS_TIMEOUT).await
        }))
        .await;

        merge_peer_heal_statuses(
            snapshots,
            peer_statuses,
            expected_nodes,
            (!topology_complete).then_some(BackgroundHealCoverageReason::PeerTopologyIncomplete),
        )
    })
}

fn query_peer_replacement_recovery_status<'a, E>(
    host: &'a str,
    request: impl std::future::Future<Output = Result<Option<Vec<u8>>, E>> + Send + 'a,
    request_timeout: Duration,
) -> BoxFuture<'a, Result<Option<NodeReplacementRecoveryStatusSnapshot>, String>>
where
    E: std::fmt::Display + 'a,
{
    Box::pin(async move {
        match timeout(request_timeout, request).await {
            Ok(Ok(Some(status))) => decode_node_replacement_recovery_status(&status)
                .map(Some)
                .map_err(|err| format!("peer {host}: {err}")),
            Ok(Ok(None)) => Ok(None),
            Ok(Err(err)) => Err(format!("peer {host}: {err}")),
            Err(_) => Err(format!("peer {host}: replacement recovery status timed out")),
        }
    })
}

/// A peer on protocol version 1 may predate `Transferred` and report a retired
/// generation as `Unrecoverable`, with its own reason and no successor. Every
/// identity and proof field must still match the transferred copy.
fn is_legacy_copy_of_transferred(
    legacy: &rustfs_heal::ReplacementRecoveryRecord,
    transferred: &rustfs_heal::ReplacementRecoveryRecord,
) -> bool {
    legacy.state == rustfs_heal::ReplacementRecoveryState::Unrecoverable
        && transferred.state == rustfs_heal::ReplacementRecoveryState::Transferred
        && legacy.task_id == transferred.task_id
        && legacy.generation == transferred.generation
        && legacy.set_disk_id == transferred.set_disk_id
        && legacy.target_slots == transferred.target_slots
        && legacy.verified_at == transferred.verified_at
}

/// Resolves every copy of one task into a single record, independent of the
/// order the copies arrived in. Identical copies agree. A transfer explains
/// copies that legacy peers could only report as `Unrecoverable`; any other
/// disagreement leaves the task `Unknown`.
fn resolve_replacement_recovery_copies(
    copies: &[(rustfs_heal::ReplacementRecoveryRecord, bool)],
) -> rustfs_heal::ReplacementRecoveryRecord {
    let (first, _) = &copies[0];
    if copies.iter().all(|(record, _)| record == first) {
        return first.clone();
    }
    if let Some((transfer, _)) = copies
        .iter()
        .find(|(record, _)| record.state == rustfs_heal::ReplacementRecoveryState::Transferred)
        && copies
            .iter()
            .all(|(record, legacy)| record == transfer || (*legacy && is_legacy_copy_of_transferred(record, transfer)))
    {
        return transfer.clone();
    }
    rustfs_heal::ReplacementRecoveryRecord {
        task_id: first.task_id.clone(),
        state: rustfs_heal::ReplacementRecoveryState::Unknown,
        generation: None,
        set_disk_id: None,
        target_slots: Vec::new(),
        reason: Some("peer replacement recovery records disagree".to_string()),
        successor_task_id: None,
        verified_at: None,
    }
}

/// Returns the merged records, whether peers conflict, and whether an
/// `Unrecoverable` record was reported only by legacy peers and so may be a
/// transferred generation that their protocol cannot express.
fn reconcile_replacement_recovery_records(
    snapshots: Vec<(rustfs_heal::ReplacementRecoverySnapshot, bool)>,
) -> (Vec<rustfs_heal::ReplacementRecoveryRecord>, bool, bool) {
    #[derive(Default)]
    struct Copies {
        copies: Vec<(rustfs_heal::ReplacementRecoveryRecord, bool)>,
        sources: Vec<usize>,
    }
    struct Observation {
        record: rustfs_heal::ReplacementRecoveryRecord,
        sources: Vec<usize>,
        current: bool,
    }

    let mut grouped = BTreeMap::<String, Copies>::new();
    for (source, (snapshot, legacy)) in snapshots.into_iter().enumerate() {
        for mut record in snapshot.records {
            record.target_slots.sort();
            let group = grouped.entry(record.task_id.clone()).or_default();
            // Snapshot order keeps sources sorted; repeated copies within one
            // snapshot must not duplicate a generation's provenance.
            if snapshot.definitive && group.sources.last() != Some(&source) {
                group.sources.push(source);
            }
            group.copies.push((record, legacy));
        }
    }
    let observations = grouped
        .into_values()
        .map(|group| Observation {
            record: resolve_replacement_recovery_copies(&group.copies),
            current: group.copies.iter().any(|(_, legacy)| !legacy),
            sources: group.sources,
        })
        .collect::<Vec<_>>();

    let conflict = if observations
        .iter()
        .any(|observation| observation.record.state == rustfs_heal::ReplacementRecoveryState::Unknown)
    {
        true
    } else {
        let mut target_sources = BTreeMap::<&str, Vec<&[usize]>>::new();
        for observation in &observations {
            for target in &observation.record.target_slots {
                target_sources.entry(target).or_default().push(&observation.sources);
            }
        }
        target_sources.into_values().any(|sources| {
            if sources.len() < 2 {
                return false;
            }
            // A complete retained history normally has one common anchor.
            // Checking that witness avoids comparing every historical pair.
            if sources[0]
                .iter()
                .any(|source| sources[1..].iter().all(|other| other.binary_search(source).is_ok()))
            {
                return false;
            }
            // Pairwise shared history is sufficient even without one anchor
            // containing the whole group. A transitive chain alone is not.
            sources.iter().enumerate().any(|(index, left)| {
                sources[index + 1..]
                    .iter()
                    .any(|right| !left.iter().any(|source| right.binary_search(source).is_ok()))
            })
        })
    };
    let legacy_unrecoverable = observations.iter().any(|observation| {
        !observation.current && observation.record.state == rustfs_heal::ReplacementRecoveryState::Unrecoverable
    });
    (
        observations.into_iter().map(|observation| observation.record).collect(),
        conflict,
        legacy_unrecoverable,
    )
}

fn aggregate_replacement_recovery_cluster_status(
    local: Vec<rustfs_heal::ReplacementRecoverySnapshot>,
    peer_statuses: Vec<Result<Option<NodeReplacementRecoveryStatusSnapshot>, String>>,
    expected_nodes: usize,
    topology_complete: bool,
) -> ReplacementRecoveryClusterStatus {
    let mut reason = None::<&'static str>;
    if !topology_complete {
        reason = Some("peer_topology_incomplete");
    }

    let mut snapshots = local.into_iter().map(|snapshot| (snapshot, false)).collect::<Vec<_>>();
    for status in peer_statuses {
        match status {
            Ok(Some(peer)) => {
                let legacy = peer.is_legacy();
                snapshots.push((peer.snapshot, legacy));
            }
            Ok(None) => {
                reason.get_or_insert("peer_replacement_recovery_status_unsupported");
            }
            Err(_) => {
                reason.get_or_insert("peer_replacement_recovery_status_unavailable");
            }
        }
    }

    if snapshots.len() != expected_nodes {
        reason.get_or_insert("peer_replacement_recovery_status_incomplete");
    }
    if snapshots.iter().any(|(snapshot, _)| !snapshot.definitive) {
        reason.get_or_insert("peer_replacement_recovery_status_not_definitive");
    }

    // Replacement completion proofs are anchored per generation on one
    // surviving disk, so sequential automatic generations legitimately leave
    // different completed tasks on different peers, and peers without an
    // anchor report definitive empty snapshots. Peers conflict only when they
    // disagree about one task (the merge marks those copies `Unknown`) or
    // claim overlapping targets without a shared definitive local history.
    // Retained histories and disjoint generations can be merged.
    let (records, conflict, legacy_unrecoverable) = reconcile_replacement_recovery_records(snapshots);
    if conflict {
        reason.get_or_insert("peer_replacement_recovery_status_conflict");
    }
    // During a rolling upgrade an older peer cannot tell a transferred
    // generation from an unrecoverable one; keep its records but do not
    // present that state as proven. A real conflict is reported first.
    if legacy_unrecoverable {
        reason.get_or_insert("peer_replacement_recovery_status_legacy");
    }

    ReplacementRecoveryClusterStatus {
        definitive: reason.is_none(),
        reason: reason.map(str::to_string),
        records,
    }
}

fn read_cluster_replacement_recovery_status<'a>(
    local: rustfs_heal::ReplacementRecoverySnapshot,
    notification_system: Option<&'a crate::admin::storage_api::runtime_sources::NotificationSys>,
    expected_nodes: usize,
) -> BoxFuture<'a, S3Result<ReplacementRecoveryClusterStatus>> {
    Box::pin(async move {
        if expected_nodes == 1 {
            return Ok(aggregate_replacement_recovery_cluster_status(
                vec![local],
                Vec::new(),
                expected_nodes,
                true,
            ));
        }
        let Some(notification_system) = notification_system else {
            return Ok(ReplacementRecoveryClusterStatus {
                definitive: false,
                reason: Some("notification_system_unavailable".to_string()),
                records: local.records,
            });
        };
        let topology_complete = peer_topology_complete(
            expected_nodes,
            notification_system.peer_clients.len(),
            notification_system
                .peer_clients
                .iter()
                .filter(|client| client.is_none())
                .count(),
            notification_system.all_peer_clients.len(),
            notification_system
                .all_peer_clients
                .iter()
                .filter(|client| client.is_some())
                .count(),
        );
        if !topology_complete {
            warn!(
                event = EVENT_ADMIN_REQUEST_FAILED,
                component = LOG_COMPONENT_ADMIN_API,
                subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
                operation = "replacement_recovery_status",
                result = "degraded",
                reason = "peer_topology_incomplete",
                "cluster replacement recovery status will be partial"
            );
        }

        let peer_statuses = join_all(notification_system.peer_clients.iter().map(|client| async move {
            let Some(client) = client else {
                return Err("configured peer is unavailable".to_string());
            };
            let host = client.host.to_string();
            query_peer_replacement_recovery_status(&host, client.replacement_recovery_status(), PEER_HEAL_STATUS_TIMEOUT).await
        }))
        .await;

        Ok(aggregate_replacement_recovery_cluster_status(
            vec![local],
            peer_statuses,
            expected_nodes,
            topology_complete,
        ))
    })
}

fn cluster_heal_control_unavailable(reason: &str) -> rustfs_s3_types::S3Error {
    warn!(
        event = EVENT_ADMIN_REQUEST_FAILED,
        component = LOG_COMPONENT_ADMIN_API,
        subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
        operation = "heal_control",
        result = "failed",
        reason,
        "cluster heal coordination unavailable"
    );
    s3_error!(InternalError, "cluster heal coordination unavailable")
}

struct PreparedHealControlRoute {
    endpoints: EndpointServerPools,
    remote_grid_hosts: Vec<String>,
    fingerprint: String,
    coordinator_epoch: u64,
    coordinator: HealControlCoordinator,
}

fn prepare_heal_control_route(context: &crate::admin::runtime_sources::AppContext) -> S3Result<PreparedHealControlRoute> {
    let endpoints = context
        .endpoints()
        .handle()
        .ok_or_else(|| cluster_heal_control_unavailable("endpoint_topology_unavailable"))?;
    let fingerprint = heal_topology_fingerprint(&endpoints)
        .map_err(|_| cluster_heal_control_unavailable("topology_fingerprint_unavailable"))?;
    let coordinator_epoch = rustfs_protos::heal_control_coordinator_epoch(&fingerprint)
        .map_err(|_| cluster_heal_control_unavailable("topology_epoch_unavailable"))?;
    let coordinator =
        heal_control_coordinator(&endpoints).map_err(|_| cluster_heal_control_unavailable("coordinator_unavailable"))?;
    let remote_grid_hosts = endpoints
        .get_nodes()
        .into_iter()
        .filter(|node| !node.is_local)
        .map(|node| node.grid_host)
        .collect();
    Ok(PreparedHealControlRoute {
        endpoints,
        remote_grid_hosts,
        fingerprint,
        coordinator_epoch,
        coordinator,
    })
}

fn new_heal_control_metadata(route: &PreparedHealControlRoute) -> S3Result<rustfs_protos::heal_control::RequestMetadata> {
    let now = OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000;
    let now = i64::try_from(now).map_err(|_| cluster_heal_control_unavailable("clock_out_of_range"))?;
    let lifetime_ms = i64::try_from(rustfs_protos::heal_control_execution_timeout().as_millis())
        .map_err(|_| cluster_heal_control_unavailable("execution_timeout_out_of_range"))?;
    Ok(rustfs_protos::heal_control::RequestMetadata::new(
        *uuid::Uuid::new_v4().as_bytes(),
        now,
        now.saturating_add(lifetime_ms),
        route.coordinator_epoch,
    ))
}

fn require_cluster_heal_control_capability<'a>(
    context: &'a crate::admin::runtime_sources::AppContext,
    route: &'a PreparedHealControlRoute,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        if route.remote_grid_hosts.is_empty() {
            return Ok(());
        }
        let notification_system = context
            .notification_system()
            .handle()
            .ok_or_else(|| cluster_heal_control_unavailable("notification_system_unavailable"))?;
        let clients = route
            .remote_grid_hosts
            .iter()
            .map(|grid_host| {
                notification_system
                    .peer_client_for_grid_host(grid_host)
                    .ok_or_else(|| cluster_heal_control_unavailable("peer_capability_client_unavailable"))
            })
            .collect::<S3Result<Vec<_>>>()?;
        let results = join_all(clients.into_iter().map(|client| {
            let fingerprint = route.fingerprint.clone();
            async move { client.probe_heal_control(fingerprint).await }
        }))
        .await;
        if let Some(err) = results.into_iter().find_map(Result::err) {
            warn!(
                event = EVENT_ADMIN_REQUEST_FAILED,
                component = LOG_COMPONENT_ADMIN_API,
                subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
                operation = "heal_control",
                result = "failed",
                reason = "cluster_capability_unavailable",
                error = %err,
                "cluster heal coordination failed"
            );
            return Err(cluster_heal_control_unavailable("cluster_capability_unavailable"));
        }
        Ok(())
    })
}

fn route_cluster_heal_control<'a>(
    context: &'a crate::admin::runtime_sources::AppContext,
    route: &'a PreparedHealControlRoute,
    envelope: rustfs_protos::heal_control::Envelope,
    request_id: &'a str,
    coordinator_capability_verified: bool,
) -> BoxFuture<'a, S3Result<rustfs_protos::heal_control::Outcome>> {
    Box::pin(async move {
        let response = if route.coordinator.is_local {
            crate::storage::rpc::node_service::execute_heal_control_envelope(envelope, route.coordinator_epoch, &route.endpoints)
                .await
                .map_err(|err| {
                    if err.code() == tonic::Code::InvalidArgument {
                        return admin_error(S3ErrorCode::InvalidArgument, err.message().to_owned());
                    }
                    warn!(
                        event = EVENT_ADMIN_REQUEST_FAILED,
                        component = LOG_COMPONENT_ADMIN_API,
                        subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
                        operation = "heal_control",
                        result = "failed",
                        reason = "local_coordinator_failed",
                        error = %err,
                        "cluster heal coordination failed"
                    );
                    cluster_heal_control_unavailable("local_coordinator_failed")
                })?
        } else {
            let notification_system = context
                .notification_system()
                .handle()
                .ok_or_else(|| cluster_heal_control_unavailable("notification_system_unavailable"))?;
            let client = notification_system
                .peer_client_for_grid_host(&route.coordinator.grid_host)
                .ok_or_else(|| cluster_heal_control_unavailable("coordinator_client_unavailable"))?;
            if !coordinator_capability_verified {
                client.probe_heal_control(route.fingerprint.clone()).await.map_err(|err| {
                    warn!(
                        event = EVENT_ADMIN_REQUEST_FAILED,
                        component = LOG_COMPONENT_ADMIN_API,
                        subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
                        operation = "heal_control",
                        result = "failed",
                        reason = "coordinator_capability_unavailable",
                        error = %err,
                        "cluster heal coordination failed"
                    );
                    cluster_heal_control_unavailable("coordinator_capability_unavailable")
                })?;
            }
            let command = rustfs_protos::heal_control::encode_envelope(&envelope)
                .map_err(|err| s3_error!(InternalError, "encode heal control request failed: {err}"))?;
            client
                .heal_control(rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION, route.fingerprint.clone(), command)
                .await
                .map_err(|err| {
                    if let StorageError::InvalidArgument(_, _, message) = &err {
                        return admin_error(S3ErrorCode::InvalidArgument, message.clone());
                    }
                    warn!(
                        event = EVENT_ADMIN_REQUEST_FAILED,
                        component = LOG_COMPONENT_ADMIN_API,
                        subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
                        operation = "heal_control",
                        result = "failed",
                        reason = "coordinator_request_failed",
                        error = %err,
                        "cluster heal coordination failed"
                    );
                    cluster_heal_control_unavailable("coordinator_request_failed")
                })?
        };
        rustfs_protos::heal_control::decode_result(&response)
            .and_then(|result| result.into_outcome(request_id, route.coordinator_epoch))
            .map_err(|err| {
                warn!(
                    event = EVENT_ADMIN_REQUEST_FAILED,
                    component = LOG_COMPONENT_ADMIN_API,
                    subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
                    operation = "heal_control",
                    result = "failed",
                    reason = "coordinator_response_invalid",
                    error = %err,
                    "cluster heal coordination failed"
                );
                cluster_heal_control_unavailable("coordinator_response_invalid")
            })
    })
}

fn query_heal_status_on_owner<'a, L, C, CF>(
    local: L,
    coordinator: C,
) -> BoxFuture<'a, S3Result<rustfs_heal_contracts::heal_channel::HealChannelResponse>>
where
    L: Future<Output = S3Result<Option<rustfs_heal_contracts::heal_channel::HealChannelResponse>>> + Send + 'a,
    C: FnOnce() -> CF + Send + 'a,
    CF: Future<Output = S3Result<rustfs_heal_contracts::heal_channel::HealChannelResponse>> + Send + 'a,
{
    Box::pin(async move {
        match local.await? {
            Some(response) => Ok(response),
            None => coordinator().await,
        }
    })
}

fn execute_after_heal_start_preflight<'a, P, PF, E, EF, T>(
    endpoints: &EndpointServerPools,
    options: &HealOpts,
    probe: P,
    execute: E,
) -> BoxFuture<'a, S3Result<T>>
where
    P: FnOnce() -> PF + Send + 'a,
    PF: Future<Output = S3Result<()>> + Send + 'a,
    E: FnOnce() -> EF + Send + 'a,
    EF: Future<Output = S3Result<T>> + Send + 'a,
    T: Send + 'a,
{
    let validation = validate_heal_start_options(options).and_then(|()| {
        validate_heal_selector(endpoints, options.pool, options.set)
            .map_err(|err| admin_error(S3ErrorCode::InvalidArgument, err.to_string()))
    });
    Box::pin(async move {
        validation?;
        probe().await?;
        execute().await
    })
}

fn submit_cluster_heal_start(
    context: Arc<crate::admin::runtime_sources::AppContext>,
    hip: &HealInitParams,
) -> BoxFuture<'_, S3Result<HealAdmissionReceipt>> {
    Box::pin(async move {
        let route = prepare_heal_control_route(&context)?;
        let result = execute_after_heal_start_preflight(
            &route.endpoints,
            &hip.hs,
            || require_cluster_heal_control_capability(&context, &route),
            || async {
                let heal_request = build_heal_channel_request(hip);
                let request_id = heal_request.id.clone();
                let envelope = rustfs_protos::heal_control::Envelope::start(heal_request, new_heal_control_metadata(&route)?)
                    .map_err(|err| s3_error!(InternalError, "encode heal control request failed: {err}"))?;
                route_cluster_heal_control(&context, &route, envelope, &request_id, true).await
            },
        )
        .await?;
        match result {
            rustfs_protos::heal_control::Outcome::Start { task_id, admission } => Ok(HealAdmissionReceipt {
                result: admission.into_heal_admission_result(),
                task_id,
            }),
            rustfs_protos::heal_control::Outcome::Channel { .. } => {
                Err(s3_error!(InternalError, "coordinator returned an unexpected heal result"))
            }
        }
    })
}

fn reject_heal_admission(result: rustfs_heal_contracts::heal_channel::HealAdmissionResult) -> rustfs_s3_types::S3Error {
    use rustfs_heal_contracts::heal_channel::{HealAdmissionDropReason, HealAdmissionResult};

    match result {
        HealAdmissionResult::Full | HealAdmissionResult::Dropped(HealAdmissionDropReason::QueueFull) => s3_error!(
            SlowDown,
            "heal request not admitted: admission={}, reason={}",
            result.result_label(),
            result.reason_label()
        ),
        // Overlap rejections (HS-06) share this arm: the s3s footprint
        // ratchet forbids new s3_error! sites, and the typed reason is
        // preserved through reason_label() ("already_running" /
        // "overlapping_paths") so madmin-style clients can distinguish.
        HealAdmissionResult::Dropped(
            HealAdmissionDropReason::PolicyDropped
            | HealAdmissionDropReason::AlreadyRunning
            | HealAdmissionDropReason::OverlappingPaths,
        ) => s3_error!(
            OperationAborted,
            "heal request not admitted: admission={}, reason={}",
            result.result_label(),
            result.reason_label()
        ),
        HealAdmissionResult::Accepted | HealAdmissionResult::Merged => {
            s3_error!(InternalError, "admitted heal request was rejected unexpectedly")
        }
    }
}

fn submit_cluster_heal_channel_command<'a>(
    context: Arc<crate::admin::runtime_sources::AppContext>,
    route: PreparedHealControlRoute,
    envelope: rustfs_protos::heal_control::Envelope,
    request_id: &'a str,
    response_id: String,
) -> BoxFuture<'a, S3Result<rustfs_heal_contracts::heal_channel::HealChannelResponse>> {
    Box::pin(async move {
        match route_cluster_heal_control(&context, &route, envelope, request_id, false).await? {
            rustfs_protos::heal_control::Outcome::Channel { success, data, error } => {
                Ok(rustfs_heal_contracts::heal_channel::HealChannelResponse {
                    request_id: response_id,
                    success,
                    data,
                    error,
                })
            }
            rustfs_protos::heal_control::Outcome::Start { .. } => {
                Err(s3_error!(InternalError, "coordinator returned an unexpected heal result"))
            }
        }
    })
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct HealTaskStatusPayload {
    #[serde(default, skip_serializing)]
    cancelled: bool,
    #[serde(default, skip_serializing)]
    delete_recovery_dry_run: Option<(usize, usize)>,
    #[serde(skip)]
    adapted_detail: Option<String>,
    #[serde(default, rename = "settings", skip_serializing)]
    heal_settings: Option<HealStatusSettings>,
    summary: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    items: Vec<rustfs_madmin::heal_commands::HealResultItem>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    progress: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    outcome: Option<serde_json::Value>,
    #[serde(default, rename = "nextSeq", alias = "next_seq", skip_serializing_if = "Option::is_none")]
    next_seq: Option<u64>,
    #[serde(default, rename = "minSeq", alias = "min_seq", skip_serializing_if = "Option::is_none")]
    min_seq: Option<u64>,
}

#[cfg(test)]
fn map_heal_response(result: Option<HealResp>) -> S3Result<(StatusCode, Vec<u8>)> {
    match result {
        Some(result) => {
            if let Some(err) = result.api_err {
                return Err(s3_error!(InternalError, "{err}"));
            }

            if result.resp_bytes.is_empty() {
                return Err(s3_error!(InternalError, "heal response body is empty"));
            }

            Ok((StatusCode::OK, result.resp_bytes))
        }
        None => Err(s3_error!(InternalError, "heal channel closed unexpectedly")),
    }
}

fn current_rfc3339_time() -> S3Result<String> {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .map_err(|e| s3_error!(InternalError, "failed to format heal timestamp: {e}"))
}

fn encode_json<T: Serialize>(value: &T) -> S3Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|e| s3_error!(InternalError, "failed to serialize heal response: {e}"))
}

fn encode_heal_start_success(client_token: String, client_address: String) -> S3Result<Vec<u8>> {
    encode_json(&HealStartSuccess {
        client_token,
        client_address,
        start_time: current_rfc3339_time()?,
    })
}

fn encode_heal_task_status(
    mut payload: HealTaskStatusPayload,
    failure_detail: String,
    fallback_heal_settings: HealOpts,
) -> S3Result<Vec<u8>> {
    let failure_detail = payload.adapted_detail.take().unwrap_or(failure_detail);
    let heal_settings = payload.heal_settings.take().unwrap_or_else(|| fallback_heal_settings.into());
    encode_json(&HealTaskStatus {
        payload,
        failure_detail,
        start_time: current_rfc3339_time()?,
        heal_settings,
    })
}

fn build_heal_channel_request(hip: &HealInitParams) -> HealChannelRequest {
    let root_erasure_set_target =
        hip.bucket.is_empty() && hip.obj_prefix.is_empty() && matches!((hip.hs.pool, hip.hs.set), (Some(_), Some(_)));
    let root_cluster_target = hip.bucket.is_empty() && hip.obj_prefix.is_empty() && hip.hs.pool.is_none() && hip.hs.set.is_none();
    let recursive = if (!hip.bucket.is_empty() && hip.obj_prefix.is_empty()) || root_erasure_set_target {
        true
    } else {
        hip.hs.recursive
    };
    let mut heal_request = rustfs_heal_contracts::heal_channel::create_heal_request(
        hip.bucket.clone(),
        if hip.obj_prefix.is_empty() {
            None
        } else {
            Some(hip.obj_prefix.clone())
        },
        hip.force_start,
        Some(HealChannelPriority::High),
    );

    heal_request.pool_index = hip.hs.pool;
    heal_request.set_index = hip.hs.set;
    if root_erasure_set_target && let (Some(pool), Some(set)) = (hip.hs.pool, hip.hs.set) {
        heal_request.disk = Some(format_set_disk_id(pool, set));
    }
    heal_request.scan_mode = Some(hip.hs.scan_mode);
    heal_request.remove_corrupted = Some(hip.hs.remove);
    heal_request.recreate_missing = Some(hip.hs.recreate);
    heal_request.update_parity = Some(hip.hs.update_parity);
    heal_request.recursive = Some(recursive || root_cluster_target);
    heal_request.dry_run = Some(hip.hs.dry_run);
    // `nolock` is retained in the admin wire shape for compatibility, but it
    // is not transferable lock authority. Admin heals must enter the storage
    // layer through its normal object-lock path.
    heal_request.no_lock = Some(false);
    heal_request.source = HealRequestSource::Admin;
    heal_request
}

fn heal_channel_response_status(
    response: &rustfs_heal_contracts::heal_channel::HealChannelResponse,
) -> S3Result<HealTaskStatusPayload> {
    let Some(data) = response.data.as_deref() else {
        return Ok(HealTaskStatusPayload {
            summary: "running".to_string(),
            ..Default::default()
        });
    };

    if let Ok(mut payload) = serde_json::from_slice::<HealTaskStatusPayload>(data)
        && matches!(payload.summary.as_str(), "running" | "finished" | "stopped" | "notFound")
    {
        let adapted = payload
            .outcome
            .as_ref()
            .map(|outcome| {
                rustfs_heal::heal::outcome::legacy_wire_status(&payload.summary, outcome, payload.truncated)
                    .map(|(summary, detail)| (summary.to_string(), detail))
            })
            .transpose();
        if let Ok(adapted) = adapted {
            if let Some((summary, detail)) = adapted {
                payload.summary = summary;
                payload.adapted_detail = detail;
            }
            return Ok(payload);
        }
    }

    if let Ok(summary @ ("running" | "finished" | "stopped" | "notFound")) = std::str::from_utf8(data) {
        return Ok(HealTaskStatusPayload {
            summary: summary.to_string(),
            ..Default::default()
        });
    }
    Err(rustfs_s3_types::S3Error::with_message(
        rustfs_s3_types::S3ErrorCode::InternalError,
        "invalid heal status payload or unsupported summary",
    ))
}

#[cfg(test)]
fn heal_channel_response_summary(response: &rustfs_heal_contracts::heal_channel::HealChannelResponse) -> String {
    heal_channel_response_status(response).expect("valid status fixture").summary
}

#[cfg(test)]
fn heal_channel_response_items(
    response: &rustfs_heal_contracts::heal_channel::HealChannelResponse,
) -> Vec<rustfs_madmin::heal_commands::HealResultItem> {
    heal_channel_response_status(response).expect("valid status fixture").items
}

#[cfg(test)]
fn heal_channel_response_progress(
    response: &rustfs_heal_contracts::heal_channel::HealChannelResponse,
) -> Option<serde_json::Value> {
    heal_channel_response_status(response).expect("valid status fixture").progress
}

pub fn encode_background_heal_status(
    info: &BackgroundHealInfo,
    state: HealRuntimeState,
    heal_operations: rustfs_heal::HealOperationsSnapshot,
    progress: Option<BackgroundHealProgress>,
    completed_healed_objects: u64,
    cluster_status_complete: bool,
    coverage: &BackgroundHealCoverage,
) -> S3Result<Vec<u8>> {
    let progress_healed = progress.as_ref().map_or(0, |p| p.objects_healed);
    let healed_items = completed_healed_objects.saturating_add(progress_healed);
    let read_repair_count = heal_operations
        .queued_by_source
        .read_repair
        .saturating_add(heal_operations.active_by_source.read_repair)
        .saturating_add(heal_operations.retrying_by_source.read_repair);
    let status = BackgroundHealStatus {
        info,
        state,
        heal_queue_length: heal_operations.queue_length,
        heal_active_tasks: heal_operations.active_tasks,
        heal_operations,
        healed_items,
        read_repair_count,
        eexist_failures: 0,
        cluster_status_complete,
        coverage,
        progress,
    };
    serde_json::to_vec(&status).map_err(|e| {
        warn!(
            event = EVENT_ADMIN_REQUEST_FAILED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
            operation = "background_heal_status",
            result = "failed",
            reason = "serialize_background_heal_status_failed",
            error = %e,
            "admin request failed"
        );
        s3_error!(InternalError, "failed to serialize background heal status: {e}")
    })
}

fn validate_heal_request_mode(hip: &HealInitParams) -> S3Result<()> {
    if hip.bucket.is_empty() && hip.client_token.is_empty() && !hip.force_stop {
        return match (hip.hs.pool, hip.hs.set) {
            (Some(_), Some(_)) => Ok(()),
            (Some(_), None) | (None, Some(_)) => {
                Err(s3_error!(InvalidRequest, "root heal erasure-set target requires both pool and set"))
            }
            (None, None) if hip.hs.recursive => Ok(()),
            (None, None) => Err(s3_error!(InvalidRequest, "root heal requires recursive=true or a bucket target")),
        };
    }

    Ok(())
}

fn validate_heal_start_options(options: &HealOpts) -> S3Result<()> {
    if options.read_repair {
        return Err(admin_error(
            S3ErrorCode::InvalidArgument,
            "readRepair=true is not supported for Admin Heal",
        ));
    }

    Ok(())
}

pub(super) fn json_response(status: StatusCode, body: Vec<u8>) -> AdminResponse {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    if let Ok(value) = HeaderValue::from_str(&body.len().to_string()) {
        headers.insert(CONTENT_LENGTH, value);
    }
    AdminResponse::with_headers(status, Body::from(body), headers)
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ReplacementRecoveryStatusResponse {
    pub contract_version: u32,
    pub path: String,
    pub scope: &'static str,
    pub local: rustfs_heal::ReplacementRecoverySnapshot,
    /// Generations this node's discovery could not verify or resolve, with
    /// reasons. Node-local and additive; it is not part of the peer merge.
    pub local_blocked: Vec<rustfs_heal::ReplacementRecoveryBlock>,
    pub local_diagnostics: rustfs_heal::LocalHealRecoveryDiagnostics,
    pub cluster: ReplacementRecoveryClusterStatus,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ReplacementRecoveryClusterStatus {
    pub definitive: bool,
    pub reason: Option<String>,
    pub records: Vec<rustfs_heal::ReplacementRecoveryRecord>,
}

fn build_replacement_recovery_status_response(
    local: rustfs_heal::ReplacementRecoverySnapshot,
    local_blocked: Vec<rustfs_heal::ReplacementRecoveryBlock>,
    local_diagnostics: rustfs_heal::LocalHealRecoveryDiagnostics,
    cluster: ReplacementRecoveryClusterStatus,
) -> ReplacementRecoveryStatusResponse {
    ReplacementRecoveryStatusResponse {
        contract_version: REPLACEMENT_RECOVERY_STATUS_CONTRACT_VERSION,
        path: format!("{}{}", ADMIN_PREFIX, REPLACEMENT_RECOVERY_STATUS_ROUTE_SUFFIX),
        scope: "cluster_survivor_disks",
        local,
        local_blocked,
        local_diagnostics,
        cluster,
    }
}

fn encode_replacement_recovery_status(response: &ReplacementRecoveryStatusResponse) -> S3Result<Vec<u8>> {
    serde_json::to_vec(response).map_err(|e| {
        warn!(
            event = EVENT_ADMIN_REQUEST_FAILED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
            operation = "replacement_recovery_status",
            result = "failed",
            reason = "serialize_replacement_recovery_status_failed",
            error = %e,
            "admin request failed"
        );
        s3_error!(InternalError, "failed to serialize replacement recovery status: {e}")
    })
}

fn authenticate_heal_admin_request(req: &AdminRequest) -> BoxFuture<'_, S3Result<String>> {
    Box::pin(async move {
        let Some(input_cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) = authenticate_envelope_credentials_with_context(input_cred, req.envelope()).await?;

        validate_admin_request(
            req.headers(),
            &cred,
            owner,
            false,
            vec![Action::AdminAction(AdminAction::HealAdminAction)],
            AdminRequestOrigin::with_server_context(req.envelope()),
        )
        .await?;
        Ok(cred.access_key)
    })
}

fn validate_heal_admin_request(req: &AdminRequest) -> BoxFuture<'_, S3Result<()>> {
    Box::pin(async move { authenticate_heal_admin_request(req).await.map(|_| ()) })
}

fn authenticate_heal_admin_request_with_scope<'a>(
    req: &'a AdminRequest,
    scope: AdminResourceScope<'a>,
) -> BoxFuture<'a, S3Result<String>> {
    Box::pin(async move {
        let Some(input_cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) = authenticate_envelope_credentials_with_context(input_cred, req.envelope()).await?;

        validate_admin_request_with_bucket_object(
            req.headers(),
            &cred,
            owner,
            false,
            vec![Action::AdminAction(AdminAction::HealAdminAction)],
            AdminRequestOrigin::with_server_context(req.envelope()),
            scope,
        )
        .await?;
        Ok(cred.access_key)
    })
}

pub(super) fn validate_heal_admin_request_with_scope<'a>(
    req: &'a AdminRequest,
    scope: AdminResourceScope<'a>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move { authenticate_heal_admin_request_with_scope(req, scope).await.map(|_| ()) })
}

const HISTORICAL_MARKER_RECOVERY_QUERY: &str = "historicalMarkerRecovery";

fn historical_marker_recovery_requested(uri: &Uri) -> S3Result<bool> {
    let Some(query) = uri.query() else {
        return Ok(false);
    };
    let mut params = url::form_urlencoded::parse(query.as_bytes());
    let Some((key, value)) = params.next() else {
        return Ok(false);
    };
    if key == HISTORICAL_MARKER_RECOVERY_QUERY {
        if value == "true" && params.next().is_none() {
            return Ok(true);
        }
    } else if !params.any(|(key, _)| key == HISTORICAL_MARKER_RECOVERY_QUERY) {
        return Ok(false);
    }
    Err(s3_error!(
        InvalidArgument,
        "historical marker recovery requires an exclusive true selector"
    ))
}

fn validate_historical_marker_target(bucket: &str, object: &str, request_bucket: &str, request_object: &str) -> S3Result<()> {
    if bucket.is_empty() || object.is_empty() || object.starts_with('/') || bucket != request_bucket || object != request_object {
        return Err(s3_error!(
            InvalidArgument,
            "historical marker recovery requires the exact URI object in the body"
        ));
    }
    Ok(())
}

async fn recover_historical_markers(mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
    let (bucket, object) = decode_heal_target(&params)?;
    let store = crate::admin::runtime_sources::object_store_from_envelope(req.envelope())
        .ok_or_else(|| s3_error!(ServiceUnavailable, "object store is not ready"))?;
    let body = req
        .take_body()
        .store_all_limited(16 * 1024)
        .await
        .map_err(|_| s3_error!(InvalidRequest, "marker recovery request too large or unreadable"))?;
    let target: crate::storage::storage_api::ecstore_admin::HistoricalMarkerHealRequest =
        serde_json::from_slice(&body).map_err(|_| s3_error!(InvalidRequest, "invalid marker recovery request"))?;
    validate_historical_marker_target(&bucket, &object, &target.bucket, &target.object)?;
    let result = store
        .heal_historical_marker_transactions(target)
        .await
        .map_err(ApiError::from)?;
    let bytes = serde_json::to_vec(&result).map_err(|_| s3_error!(InternalError, "failed to encode marker recovery response"))?;
    Ok(json_response(StatusCode::OK, bytes))
}

pub struct HealHandler {}

#[async_trait::async_trait]
impl Operation for HealHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        // A malformed target still authenticates first and is then rejected by
        // the existing query/body parsers below; a valid target is scoped so
        // bucket- or prefix-restricted Heal grants cannot reach another target.
        let target = decode_heal_target(&params);
        let scope = match target.as_ref() {
            Ok((bucket, prefix)) if !bucket.is_empty() && !prefix.is_empty() => AdminResourceScope::bucket_object(bucket, prefix),
            Ok((bucket, _)) => AdminResourceScope::bucket(bucket),
            Err(_) => AdminResourceScope::bucket_object("", ""),
        };
        authenticate_heal_admin_request_with_scope(&req, scope).await?;
        if historical_marker_recovery_requested(req.uri())? {
            return recover_historical_markers(req, params).await;
        }
        // All other query combinations go through the ordinary heal parser,
        // which rejects unknown selectors before creating a task.
        if req.uri().query() == Some("retryReplacement=true") {
            if params.get("bucket").is_some() || params.get("prefix").is_some() {
                return Err(s3_error!(InvalidRequest, "replacement retry requires the root heal path"));
            }
            let body = req
                .take_body()
                .store_all_limited(256)
                .await
                .map_err(|_| s3_error!(InvalidRequest, "replacement retry request too large or unreadable"))?;
            return retry_replacement(&body).await;
        }
        let client_address = req.policy_source_addr().map(|addr| addr.to_string()).unwrap_or_default();
        let app_context = app_context_from_envelope(req.envelope());
        let mut input = req.take_body();
        let bytes = match input.store_all_limited(MAX_HEAL_REQUEST_SIZE).await {
            Ok(b) => b,
            Err(e) => {
                warn!(
                    event = EVENT_ADMIN_REQUEST_REJECTED,
                    component = LOG_COMPONENT_ADMIN_API,
                    subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
                    operation = "heal_request_body",
                    result = "rejected",
                    reason = "request_body_read_failed",
                    error = ?e,
                    "admin request rejected"
                );
                return Err(s3_error!(InvalidRequest, "heal request body too large or failed to read"));
            }
        };
        let hip = extract_heal_init_params(&bytes, req.uri(), params)?;
        validate_heal_request_mode(&hip)?;
        if hip.client_token.is_empty() && !hip.force_stop {
            validate_heal_start_options(&hip.hs)?;
        }
        let response_operation = if hip.force_stop {
            "cancel_heal"
        } else if !hip.client_token.is_empty() && !hip.force_start {
            "query_heal_status"
        } else {
            "start_heal"
        };

        let heal_path = encode_heal_control_path(&hip.bucket, &hip.obj_prefix);
        if !hip.client_token.is_empty() && !hip.force_start && !hip.force_stop {
            let client_token = hip.client_token.clone();
            // Automatic workers run on their owning node. Only an exact
            // path/token/source snapshot can answer locally; Admin tokens and
            // unknown identities retain the coordinator authority boundary.
            let response = query_heal_status_on_owner(
                async {
                    let Some(manager) = rustfs_heal::get_heal_manager() else {
                        return Ok(None);
                    };
                    let processor = rustfs_heal::HealChannelProcessor::new(manager.clone());
                    timeout(
                        PEER_HEAL_STATUS_TIMEOUT,
                        processor.execute_local_automatic_query(&heal_path, &client_token, hip.since_seq),
                    )
                    .await
                    .map_err(|_| cluster_heal_control_unavailable("local_task_query_expired"))?
                    .map_err(|_| cluster_heal_control_unavailable("local_task_query_failed"))
                },
                || async {
                    let request_id = uuid::Uuid::new_v4().to_string();
                    let context = app_context
                        .clone()
                        .ok_or_else(|| cluster_heal_control_unavailable("app_context_unavailable"))?;
                    let route = prepare_heal_control_route(&context)?;
                    let envelope = rustfs_protos::heal_control::Envelope::query(
                        request_id.clone(),
                        new_heal_control_metadata(&route)?,
                        heal_path.clone(),
                        client_token.clone(),
                        hip.since_seq,
                    )
                    .map_err(|err| s3_error!(InternalError, "encode heal control query failed: {err}"))?;
                    submit_cluster_heal_channel_command(context, route, envelope, &request_id, client_token.clone()).await
                },
            )
            .await?;
            if !response.success {
                return Err(s3_error!(
                    InternalError,
                    "{}",
                    response.error.unwrap_or_else(|| "query heal status failed".to_string())
                ));
            }
            let payload = heal_channel_response_status(&response)?;
            let body = encode_heal_task_status(payload, response.error.unwrap_or_default(), HealOpts::default())?;
            info!(
                event = EVENT_ADMIN_RESPONSE_EMITTED,
                component = LOG_COMPONENT_ADMIN_API,
                subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
                operation = response_operation,
                result = "success",
                status_code = StatusCode::OK.as_u16(),
                "admin response emitted"
            );
            return Ok(json_response(StatusCode::OK, body));
        } else if hip.force_stop {
            let client_token = hip.client_token.clone();
            let request_id = uuid::Uuid::new_v4().to_string();
            let context = app_context
                .clone()
                .ok_or_else(|| cluster_heal_control_unavailable("app_context_unavailable"))?;
            let route = prepare_heal_control_route(&context)?;
            let envelope = rustfs_protos::heal_control::Envelope::cancel(
                request_id.clone(),
                new_heal_control_metadata(&route)?,
                heal_path.clone(),
                client_token.clone(),
            )
            .map_err(|err| s3_error!(InternalError, "encode heal control cancel failed: {err}"))?;
            let response_id = heal_control_response_id(&heal_path, &client_token);
            let response = submit_cluster_heal_channel_command(context, route, envelope, &request_id, response_id).await?;
            if !response.success {
                return Err(s3_error!(
                    InternalError,
                    "{}",
                    response.error.unwrap_or_else(|| "cancel heal task failed".to_string())
                ));
            }
            let body = if client_token.is_empty() {
                encode_heal_start_success(response.request_id, client_address)?
            } else {
                let payload = heal_channel_response_status(&response)?;
                encode_heal_task_status(payload, response.error.unwrap_or_default(), hip.hs)?
            };
            info!(
                event = EVENT_ADMIN_RESPONSE_EMITTED,
                component = LOG_COMPONENT_ADMIN_API,
                subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
                operation = response_operation,
                result = "success",
                status_code = StatusCode::OK.as_u16(),
                "admin response emitted"
            );
            return Ok(json_response(StatusCode::OK, body));
        } else if hip.client_token.is_empty() {
            let Some(context) = app_context else {
                return Err(cluster_heal_control_unavailable("app_context_unavailable"));
            };
            let receipt = submit_cluster_heal_start(context, &hip).await?;
            if !receipt.result.is_admitted() {
                return Err(reject_heal_admission(receipt.result));
            }
            let body = encode_heal_start_success(receipt.task_id, client_address)?;
            info!(
                event = EVENT_ADMIN_RESPONSE_EMITTED,
                component = LOG_COMPONENT_ADMIN_API,
                subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
                operation = response_operation,
                result = "success",
                status_code = StatusCode::OK.as_u16(),
                "admin response emitted"
            );
            return Ok(json_response(StatusCode::OK, body));
        }

        Err(s3_error!(InvalidRequest, "invalid heal control request"))
    }
}

pub struct BackgroundHealStatusHandler {}

fn parse_mrf_legacy_responsibility_query(uri: &Uri) -> S3Result<(Option<uuid::Uuid>, usize)> {
    let mut cursor = None;
    let mut limit = MRF_RESPONSIBILITY_LIST_DEFAULT_LIMIT;
    let mut seen = HashSet::with_capacity(2);
    if let Some(query) = uri.query() {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            match key.as_ref() {
                "cursor" if seen.insert("cursor") => {
                    cursor = Some(
                        value
                            .parse()
                            .map_err(|_| admin_error(S3ErrorCode::InvalidArgument, "cursor must be a UUID"))?,
                    );
                }
                "limit" if seen.insert("limit") => {
                    limit = value
                        .parse::<usize>()
                        .map_err(|_| admin_error(S3ErrorCode::InvalidArgument, "limit must be an integer between 1 and 256"))?;
                    if limit == 0 || limit > MRF_RESPONSIBILITY_LIST_MAX_LIMIT {
                        return Err(admin_error(S3ErrorCode::InvalidArgument, "limit must be between 1 and 256"));
                    }
                }
                "cursor" | "limit" => {
                    return Err(admin_error(S3ErrorCode::InvalidArgument, "duplicate MRF responsibility query parameter"));
                }
                _ => return Err(admin_error(S3ErrorCode::InvalidArgument, "unknown MRF responsibility query parameter")),
            }
        }
    }
    Ok((cursor, limit))
}

fn map_mrf_lifecycle_control_error(error: rustfs_heal::heal::mrf_queue::MrfLifecycleControlError) -> rustfs_s3_types::S3Error {
    use rustfs_heal::heal::mrf_queue::MrfLifecycleControlError;
    match error {
        MrfLifecycleControlError::CheckpointUnreadable => admin_error(
            S3ErrorCode::ServiceUnavailable,
            "MRF checkpoint is unreadable; retain its files and restore a compatible reader",
        ),
        MrfLifecycleControlError::Busy | MrfLifecycleControlError::Unavailable | MrfLifecycleControlError::Persistence => {
            admin_error(S3ErrorCode::ServiceUnavailable, "MRF lifecycle operation could not be completed")
        }
        MrfLifecycleControlError::StaleGeneration => {
            admin_error(S3ErrorCode::InvalidRequest, "MRF responsibility generation changed")
        }
        MrfLifecycleControlError::NotHeld => {
            admin_error(S3ErrorCode::InvalidRequest, "MRF responsibility is not held as unverified legacy")
        }
        MrfLifecycleControlError::IncarnationChanged => admin_error(
            S3ErrorCode::InvalidRequest,
            "bucket incarnation changed; refresh the MRF responsibility listing",
        ),
        MrfLifecycleControlError::BucketIdentityUnresolved => admin_error(
            S3ErrorCode::InvalidRequest,
            "current bucket identity is unresolved; the MRF responsibility remains held",
        ),
        MrfLifecycleControlError::BucketIdentityUnavailable(_) => admin_error(
            S3ErrorCode::ServiceUnavailable,
            "current bucket identity is unavailable; retry after storage recovers",
        ),
        MrfLifecycleControlError::RevisionChanged | MrfLifecycleControlError::RequestIdConflict => {
            admin_error(S3ErrorCode::InvalidRequest, "MRF action target or request changed")
        }
        MrfLifecycleControlError::InvalidAction(reason) => admin_error(S3ErrorCode::InvalidRequest, reason),
    }
}

pub struct MrfLegacyResponsibilitiesHandler {}

#[async_trait::async_trait]
impl Operation for MrfLegacyResponsibilitiesHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_heal_admin_request(&req).await?;
        let (cursor, limit) = parse_mrf_legacy_responsibility_query(req.uri())?;
        let snapshot = timeout(
            Duration::from_secs(5),
            rustfs_heal::heal::mrf_queue::list_legacy_responsibilities(cursor, limit),
        )
        .await
        .map_err(|_| admin_error(S3ErrorCode::ServiceUnavailable, "MRF responsibility listing timed out"))?
        .map_err(map_mrf_lifecycle_control_error)?;
        let body = serde_json::to_vec(&snapshot)
            .map_err(|_| admin_error(S3ErrorCode::InternalError, "failed to encode MRF responsibility listing"))?;
        Ok(json_response(StatusCode::OK, body))
    }
}

pub struct MrfLegacyResponsibilitiesActionHandler {}

#[async_trait::async_trait]
impl Operation for MrfLegacyResponsibilitiesActionHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let actor = authenticate_heal_admin_request(&req).await?;
        let bytes = req
            .take_body()
            .store_all_limited(rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE)
            .await
            .map_err(|_| admin_error(S3ErrorCode::InvalidRequest, "MRF responsibility action body is too large or unreadable"))?;
        let action: MrfLegacyResponsibilityActionRequest = serde_json::from_slice(&bytes)
            .map_err(|_| admin_error(S3ErrorCode::InvalidRequest, "invalid MRF responsibility action body"))?;
        validate_mrf_legacy_responsibility_action(&action).map_err(|reason| admin_error(S3ErrorCode::InvalidRequest, reason))?;
        let result = timeout(
            Duration::from_secs(30),
            crate::storage::rpc::node_service::mrf::execute_action(action, actor),
        )
        .await
        .map_err(|_| {
            admin_error(
                S3ErrorCode::ServiceUnavailable,
                "MRF action result unknown; query the responsibility before retrying",
            )
        })?
        .map_err(map_mrf_lifecycle_control_error)?;
        let body = serde_json::to_vec(&result)
            .map_err(|_| admin_error(S3ErrorCode::InternalError, "failed to encode MRF responsibility action response"))?;
        Ok(json_response(StatusCode::OK, body))
    }
}

#[async_trait::async_trait]
impl Operation for BackgroundHealStatusHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_heal_admin_request(&req).await?;

        let Some(context) = app_context_from_envelope(req.envelope()) else {
            warn!(
                event = EVENT_ADMIN_REQUEST_FAILED,
                component = LOG_COMPONENT_ADMIN_API,
                subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
                operation = "background_heal_status",
                result = "failed",
                reason = "server_not_initialized",
                "admin request failed"
            );
            return Err(s3_error!(InternalError, "server not initialized"));
        };
        let cluster_status = collect_background_heal_status(&context).await?;
        let body = encode_background_heal_status(
            &cluster_status.info,
            cluster_status.state,
            cluster_status.operations,
            cluster_status.progress,
            cluster_status.completed_healed_objects,
            cluster_status.complete,
            &cluster_status.coverage,
        )?;
        info!(
            event = EVENT_ADMIN_RESPONSE_EMITTED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
            operation = "background_heal_status",
            result = "success",
            "admin response emitted"
        );

        Ok(json_response(StatusCode::OK, body))
    }
}

fn replacement_retry_target(body: &[u8]) -> S3Result<(usize, usize, uuid::Uuid)> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct Retry<'a> {
        set_disk_id: &'a str,
        generation: &'a str,
    }
    // Serde also accepts a positional array for a named struct.
    if !body.trim_ascii_start().starts_with(b"{") {
        return Err(s3_error!(InvalidRequest, "replacement retry requires a JSON object"));
    }
    let Retry {
        set_disk_id,
        generation: id,
    } = serde_json::from_slice(body).map_err(|_| s3_error!(InvalidRequest, "expected setDiskId and generation"))?;
    let (pool, set) = rustfs_heal::heal::utils::parse_set_disk_id(set_disk_id)
        .map_err(|_| s3_error!(InvalidArgument, "invalid replacement set"))?;
    let generation = uuid::Uuid::parse_str(id).map_err(|_| s3_error!(InvalidArgument, "invalid replacement generation"))?;
    if format_set_disk_id(pool, set) != set_disk_id || generation.is_nil() || generation.to_string() != id {
        return Err(s3_error!(
            InvalidArgument,
            "use the exact set and generation from replacement recovery status"
        ));
    }
    Ok((pool, set, generation))
}

async fn retry_replacement(body: &[u8]) -> S3Result<AdminResponse> {
    let (pool, set, generation) = replacement_retry_target(body)?;
    let manager = rustfs_heal::get_heal_manager().ok_or_else(|| s3_error!(ServiceUnavailable, "heal manager unavailable"))?;
    match manager.retry_exhausted_replacement(pool, set, generation).await {
        Ok(true) => Ok(AdminResponse::new(StatusCode::ACCEPTED, Body::empty())),
        Ok(false) => Err(s3_error!(OperationAborted, "no matching exhausted replacement rebuild")),
        Err(
            rustfs_heal::Error::ReplacementTargetNotReady(_)
            | rustfs_heal::Error::ReplacementOwnershipConflict(_)
            | rustfs_heal::Error::ReplacementGenerationConflict { .. },
        ) => Err(s3_error!(OperationAborted, "check target node, mount identity and generation ownership")),
        Err(_) => Err(s3_error!(
            ServiceUnavailable,
            "could not confirm retry admission. Check replacement recovery status"
        )),
    }
}

pub(super) async fn collect_replacement_recovery_status(
    context: &AppContext,
) -> S3Result<(rustfs_heal::ReplacementRecoverySnapshot, ReplacementRecoveryClusterStatus)> {
    let Some(endpoints) = context.endpoints().handle() else {
        return Err(cluster_heal_status_unavailable("endpoint_topology_unavailable"));
    };
    let expected_nodes = endpoints.get_nodes().len();
    if expected_nodes == 0 {
        return Err(cluster_heal_status_unavailable("endpoint_topology_empty"));
    }
    let notification_system = context.notification_system().handle();
    let local = rustfs_heal::current_replacement_recovery_snapshot().await;
    let cluster = read_cluster_replacement_recovery_status(local.clone(), notification_system.as_deref(), expected_nodes).await?;
    Ok((local, cluster))
}

pub struct ReplacementRecoveryStatusHandler {}

#[async_trait::async_trait]
impl Operation for ReplacementRecoveryStatusHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_heal_admin_request(&req).await?;

        let Some(context) = app_context_from_envelope(req.envelope()) else {
            return Err(cluster_heal_status_unavailable("server_not_initialized"));
        };
        let (local, cluster) = collect_replacement_recovery_status(&context).await?;
        let local_blocked = rustfs_heal::current_replacement_recovery_blocks();
        let local_diagnostics = rustfs_heal::current_local_heal_recovery_diagnostics().await;
        let response = build_replacement_recovery_status_response(local, local_blocked, local_diagnostics, cluster);
        let body = encode_replacement_recovery_status(&response)?;
        info!(
            event = EVENT_ADMIN_RESPONSE_EMITTED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_HEAL_ADMIN,
            operation = "replacement_recovery_status",
            result = "success",
            "admin response emitted"
        );

        Ok(json_response(StatusCode::OK, body))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn historical_marker_recovery_is_an_explicit_exact_key_mode() {
        use super::{historical_marker_recovery_requested, validate_historical_marker_target};

        let uri = |suffix: &str| format!("/heal/bucket/key{suffix}").parse::<http::Uri>().unwrap();
        assert!(!historical_marker_recovery_requested(&uri("")).unwrap());
        assert!(!historical_marker_recovery_requested(&uri("?forceStart=true")).unwrap());
        assert!(historical_marker_recovery_requested(&uri("?historicalMarkerRecovery=true")).unwrap());
        assert!(historical_marker_recovery_requested(&uri("?historicalMarkerRecovery=false")).is_err());
        assert!(historical_marker_recovery_requested(&uri("?historicalMarkerRecovery=true&forceStop=true")).is_err());
        assert!(historical_marker_recovery_requested(&uri("?forceStop=true&historicalMarkerRecovery=true")).is_err());
        assert!(
            historical_marker_recovery_requested(&uri("?historicalMarkerRecovery=true&historicalMarkerRecovery=true")).is_err()
        );
        assert!(validate_historical_marker_target("bucket", "nested/key", "bucket", "nested/key").is_ok());
        assert!(validate_historical_marker_target("bucket", "nested/key", "bucket", "nested%2Fkey").is_err());
        assert!(validate_historical_marker_target("bucket", "", "bucket", "").is_err());
    }

    use super::extract_heal_init_params;
    use super::{
        BackgroundHealCoverage, BackgroundHealCoverageReason, BackgroundHealProgress, HealInitParams, HealResp, HealRuntimeState,
        MrfLegacyResponsibilityAction, MrfLegacyResponsibilityActionRequest, aggregate_cluster_heal_status,
        aggregate_replacement_recovery_cluster_status, background_heal_runtime_state, build_heal_channel_request,
        build_replacement_recovery_status_response, encode_background_heal_status, encode_heal_control_path,
        encode_heal_start_success, encode_heal_task_status, execute_after_heal_start_preflight, heal_channel_response_items,
        heal_channel_response_progress, heal_channel_response_summary, heal_control_response_id, json_response,
        map_heal_response, map_mrf_lifecycle_control_error, merge_peer_heal_statuses, parse_mrf_legacy_responsibility_query,
        peer_topology_complete, query_peer_heal_status, query_peer_replacement_recovery_status, read_cluster_heal_status,
        reject_heal_admission, validate_heal_request_mode, validate_heal_target, validate_mrf_legacy_responsibility_action,
    };
    use crate::admin::operation::test_support::TestRequest;
    use crate::admin::router::dispatch;
    use crate::storage::rpc::node_service::heal::{
        NodeHealProgress, NodeHealStatusSnapshot, NodeReplacementRecoveryStatusSnapshot, encode_node_replacement_recovery_status,
    };
    use bytes::Bytes;
    use http::StatusCode;
    use http::Uri;
    use http::header::{CONTENT_LENGTH, CONTENT_TYPE};
    use matchit::Router;
    use rustfs_heal_contracts::heal_channel::{
        HealAdmissionDropReason, HealAdmissionResult, HealChannelPriority, HealOpts, HealRequestSource, HealScanMode,
    };
    use rustfs_s3_types::S3ErrorCode;
    use rustfs_scanner::scanner::BackgroundHealInfo;
    use serde_json::json;
    use std::sync::atomic::{AtomicBool, Ordering};
    use uuid::Uuid;

    #[tokio::test]
    async fn local_automatic_heal_query_preserves_owner_and_coordinator_errors() {
        let response = || rustfs_heal_contracts::heal_channel::HealChannelResponse {
            request_id: "original-token".to_string(),
            success: true,
            data: Some(b"retained-owner-report".to_vec()),
            error: None,
        };
        let called = AtomicBool::new(false);
        let local = super::query_heal_status_on_owner(async { Ok(Some(response())) }, || async {
            called.store(true, Ordering::SeqCst);
            Ok(response())
        })
        .await
        .expect("local automatic owner response");
        assert!(!called.load(Ordering::SeqCst));
        assert_eq!(local.request_id, "original-token");
        assert_eq!(local.data.as_deref(), Some(b"retained-owner-report".as_slice()));

        let fallback = super::query_heal_status_on_owner(async { Ok(None) }, || async {
            called.store(true, Ordering::SeqCst);
            Ok(response())
        })
        .await
        .expect("unknown local identity uses coordinator");
        assert!(called.swap(false, Ordering::SeqCst));
        assert_eq!(fallback.data, local.data);

        let error = super::query_heal_status_on_owner(
            async { Err(super::admin_error(S3ErrorCode::InternalError, "local lookup failed")) },
            || async {
                called.store(true, Ordering::SeqCst);
                Ok(response())
            },
        )
        .await
        .expect_err("local failure must not become coordinator success");
        assert_eq!(error.code(), &S3ErrorCode::InternalError);
        assert!(!called.load(Ordering::SeqCst));

        let error = super::query_heal_status_on_owner(async { Ok(None) }, || async {
            Err(super::admin_error(S3ErrorCode::ServiceUnavailable, "coordinator unavailable"))
        })
        .await
        .expect_err("coordinator error must remain visible");
        assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
    }

    #[test]
    fn mrf_legacy_only_refresh_accepts_an_unobserved_incarnation() {
        for action in ["refresh", "recheck", "acceptUnverifiedRisk"] {
            let request: MrfLegacyResponsibilityActionRequest = serde_json::from_value(json!({
                "action": action,
                "responsibilityId": Uuid::new_v4(),
                "expectedBucketIncarnationId": null,
            }))
            .expect("decode explicit unknown observation");
            assert_eq!(validate_mrf_legacy_responsibility_action(&request).is_ok(), action == "refresh");
        }
        let request: MrfLegacyResponsibilityActionRequest = serde_json::from_value(json!({
            "action": "refresh",
            "responsibilityId": Uuid::new_v4(),
            "expectedBucketIncarnationId": Uuid::nil(),
        }))
        .expect("decode nil identity");
        assert!(validate_mrf_legacy_responsibility_action(&request).is_err());
    }

    #[test]
    fn mrf_legacy_risk_action_requires_explicit_acknowledgment_and_audit_fields() {
        let base = json!({
            "action": "acceptUnverifiedRisk",
            "responsibilityId": Uuid::new_v4(),
            "expectedBucketIncarnationId": Uuid::new_v4(),
            "acknowledgeUnverifiedDataRisk": true,
            "acknowledgeUnknownSourceIncarnation": false,
            "acknowledgeBucketIncarnationMismatch": false,
            "reason": "Verified against the retained canonical backup",
            "reference": "INC-1234",
            "requestId": Uuid::new_v4(),
        });
        let action: MrfLegacyResponsibilityActionRequest = serde_json::from_value(base.clone()).expect("valid risk action");
        assert!(validate_mrf_legacy_responsibility_action(&action).is_ok());

        let mut missing_ack = base.clone();
        missing_ack["acknowledgeUnverifiedDataRisk"] = json!(false);
        let missing_ack: MrfLegacyResponsibilityActionRequest = serde_json::from_value(missing_ack).expect("well-formed request");
        assert!(validate_mrf_legacy_responsibility_action(&missing_ack).is_err());

        let mut missing_reference = base.clone();
        missing_reference.as_object_mut().expect("request object").remove("reference");
        let missing_reference: MrfLegacyResponsibilityActionRequest =
            serde_json::from_value(missing_reference).expect("well-formed request");
        assert!(validate_mrf_legacy_responsibility_action(&missing_reference).is_err());

        let mut missing_source_ack = base.clone();
        missing_source_ack
            .as_object_mut()
            .expect("request object")
            .remove("acknowledgeUnknownSourceIncarnation");
        let missing_source_ack: MrfLegacyResponsibilityActionRequest =
            serde_json::from_value(missing_source_ack).expect("well-formed request");
        assert!(validate_mrf_legacy_responsibility_action(&missing_source_ack).is_err());

        let mut oversized_reason = base.clone();
        oversized_reason["reason"] = json!("x".repeat(1025));
        let oversized_reason: MrfLegacyResponsibilityActionRequest =
            serde_json::from_value(oversized_reason).expect("well-formed request");
        assert!(validate_mrf_legacy_responsibility_action(&oversized_reason).is_err());

        let mut unknown_field = base;
        unknown_field["clearJournal"] = json!(true);
        assert!(serde_json::from_value::<MrfLegacyResponsibilityActionRequest>(unknown_field).is_err());

        let recheck = MrfLegacyResponsibilityActionRequest {
            action: MrfLegacyResponsibilityAction::Recheck,
            responsibility_id: Uuid::new_v4(),
            expected_bucket_incarnation_id: Some(Uuid::new_v4()),
            acknowledge_unverified_data_risk: None,
            acknowledge_unknown_source_incarnation: None,
            acknowledge_bucket_incarnation_mismatch: None,
            reason: None,
            reference: None,
            request_id: None,
        };
        assert!(validate_mrf_legacy_responsibility_action(&recheck).is_ok());
        let refresh = MrfLegacyResponsibilityActionRequest {
            action: MrfLegacyResponsibilityAction::Refresh,
            ..recheck
        };
        assert!(validate_mrf_legacy_responsibility_action(&refresh).is_ok());
    }

    #[test]
    fn mrf_legacy_listing_query_is_bounded_and_rejects_ambiguous_parameters() {
        let cursor = Uuid::new_v4();
        let uri = Uri::try_from(format!("/rustfs/admin/v4/heal/mrf/responsibilities?cursor={cursor}&limit=256"))
            .expect("valid responsibility URI");
        assert_eq!(parse_mrf_legacy_responsibility_query(&uri).expect("valid query"), (Some(cursor), 256));

        for query in [
            "limit=0",
            "limit=257",
            "limit=-1",
            "cursor=bad",
            "limit=1&limit=2",
            "object=secret",
        ] {
            let uri = Uri::try_from(format!("/rustfs/admin/v4/heal/mrf/responsibilities?{query}")).expect("well-formed URI");
            assert!(parse_mrf_legacy_responsibility_query(&uri).is_err(), "accepted invalid query {query}");
        }
    }

    #[test]
    fn mrf_lifecycle_errors_distinguish_unresolved_identity_and_storage_failure() {
        use rustfs_heal::heal::mrf_queue::MrfLifecycleControlError;

        let unresolved = map_mrf_lifecycle_control_error(MrfLifecycleControlError::BucketIdentityUnresolved);
        assert_eq!(unresolved.code(), &S3ErrorCode::InvalidRequest);
        let unavailable = map_mrf_lifecycle_control_error(MrfLifecycleControlError::BucketIdentityUnavailable(Box::new(
            rustfs_heal::Error::Io(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "private storage detail")),
        )));
        assert_eq!(unavailable.code(), &S3ErrorCode::ServiceUnavailable);
        assert!(!unavailable.to_string().contains("private storage detail"));
        let unreadable = map_mrf_lifecycle_control_error(MrfLifecycleControlError::CheckpointUnreadable);
        assert_eq!(unreadable.code(), &S3ErrorCode::ServiceUnavailable);
    }
    use time::{OffsetDateTime, format_description::well_known::Rfc3339};
    use tokio::sync::mpsc;
    use tokio::time::Duration;

    fn parse_registered_heal_request(uri: &Uri) -> rustfs_s3_types::S3Result<HealInitParams> {
        let mut registered = super::S3Router::new(false);
        super::register_heal_route(&mut registered).expect("register production Heal routes");
        let mut router = Router::new();
        for route in registered.registered_routes() {
            router.insert(route.clone(), ()).expect("replay production route");
        }
        let path = format!("POST|{}", uri.path());
        let matched = router.at(&path).expect("request must match a production Heal route");
        let body = Bytes::from_static(
            br#"{"recursive":false,"dryRun":true,"remove":false,"recreate":false,"scanMode":2,"updateParity":false,"nolock":false,"readRepair":false,"pool":0,"set":0}"#,
        );
        extract_heal_init_params(&body, uri, matched.params)
    }

    #[test]
    fn test_heal_routes_accept_nested_and_encoded_object_paths() {
        let mut router = super::S3Router::new(false);
        super::register_heal_route(&mut router).expect("register production Heal routes");
        for prefix in ["/rustfs/admin", "/minio/admin"] {
            for target in [
                "",
                "test-bucket",
                "test-bucket/object.bin",
                "test-bucket/dir/sub/object.bin",
                "test-bucket/dir%2Fobject.bin",
            ] {
                let path = format!("{prefix}/v3/heal/{target}");
                assert!(router.contains_compatible_route(http::Method::POST, &path), "{path}");
                assert!(!router.contains_compatible_route(http::Method::GET, &path), "{path}");
            }
        }
    }

    #[test]
    fn test_heal_target_decodes_once_and_keeps_start_status_stop_identity() {
        for (wire, object) in [
            ("object.bin", "object.bin"),
            ("dir/sub/object.bin", "dir/sub/object.bin"),
            ("dir%2Fsub%2Fobject.bin", "dir/sub/object.bin"),
            ("dir%2fsub/object.bin", "dir/sub/object.bin"),
            ("%2Fobject.bin", "/object.bin"),
            ("dir/", "dir/"),
            ("dir%2F", "dir/"),
            ("literal%252Fslash", "literal%2Fslash"),
            ("space%20key%2Bplus", "space key+plus"),
            ("literal+plus", "literal+plus"),
            ("%E4%B8%AD%E6%96%87%2F%E6%96%87%E4%BB%B6", "中文/文件"),
            ("query%3Fhash%23percent%25", "query?hash#percent%"),
        ] {
            for query in ["", "?clientToken=task", "?clientToken=task&forceStop=true"] {
                let uri = format!("/rustfs/admin/v3/heal/test%2Dbucket/{wire}{query}")
                    .parse()
                    .expect("valid encoded URI");
                let parsed = parse_registered_heal_request(&uri).expect("valid Heal target");
                assert_eq!(parsed.bucket, "test-bucket");
                assert_eq!(parsed.obj_prefix, object, "wire target: {wire}");
                assert_eq!(
                    encode_heal_control_path(&parsed.bucket, &parsed.obj_prefix),
                    format!("test-bucket/{object}")
                );
                assert_eq!(parsed.client_token, if query.is_empty() { "" } else { "task" });
                assert_eq!(parsed.force_stop, query.ends_with("forceStop=true"));
                if query.is_empty() {
                    let request = build_heal_channel_request(&parsed);
                    assert_eq!(request.bucket, "test-bucket");
                    assert_eq!(request.object_prefix.as_deref(), Some(object));
                    assert_eq!(request.pool_index, Some(0));
                    assert_eq!(request.set_index, Some(0));
                    assert_eq!(request.dry_run, Some(true));
                    assert_eq!(request.scan_mode, Some(HealScanMode::Deep));
                }
            }
        }
    }

    #[test]
    fn test_heal_target_validates_decoded_paths_before_admission() {
        for target in [
            "test%2Fbucket/object",
            "test%00bucket/object",
            "test%FFbucket/object",
            "test-bucket/dir%2F..%2Fobject",
            "test-bucket/dir/%2e/object",
            "test-bucket/dir%5C..%5Cobject",
            "test-bucket/dir%2F%2Fobject",
            "test-bucket/object%00",
            "test-bucket/object%FF",
        ] {
            let uri = format!("/rustfs/admin/v3/heal/{target}").parse().expect("encoded URI");
            let err = parse_registered_heal_request(&uri).expect_err("decoded invalid target must fail closed");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest, "target: {target}");
        }
    }

    #[tokio::test]
    async fn test_nested_heal_routes_still_require_authentication() {
        let mut router = super::S3Router::new(false);
        super::register_heal_route(&mut router).expect("register production Heal routes");
        for prefix in ["/rustfs/admin", "/minio/admin"] {
            for object in ["dir/object.bin", "dir%2Fobject.bin", "literal%252Fslash"] {
                let request = TestRequest::new(http::Method::POST, format!("{prefix}/v3/heal/test-bucket/{object}")).build();
                let err = router
                    .admit(request.method(), request.uri(), request.headers(), false)
                    .expect_err("router must require a signature");
                assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
                let err = dispatch(&router, request.into_envelope(), rustfs_s3_types::Body::empty())
                    .await
                    .expect_err("handler must independently require authentication");
                assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
                assert!(err.to_string().contains("authentication required"));
            }
        }
    }

    proptest::proptest! {
        #[test]
        fn admin_replacement_retry_requires_exact_status_identifiers(
            pool in proptest::num::usize::ANY,
            set in proptest::num::usize::ANY,
            bits in 1_u128..=u128::MAX,
            suffix in ".{1,16}",
        ) {
            let generation = uuid::Uuid::from_u128(bits);
            let id = generation.to_string();
            let target = format!("pool_{pool}_set_{set}");
            let parse = |set: &str, generation: &str| {
                let body = serde_json::json!({"setDiskId": set, "generation": generation});
                super::replacement_retry_target(body.to_string().as_bytes())
            };
            proptest::prop_assert_eq!(parse(&target, &id).expect("canonical target"), (pool, set, generation));
            let ambiguous_set = format!("pool_0{pool}_set_{set}");
            let extended_id = format!("{id}{suffix}");
            proptest::prop_assert!(parse(&ambiguous_set, &id).is_err());
            proptest::prop_assert!(parse(&target, &extended_id).is_err());
            proptest::prop_assert!(parse(&target, &generation.simple().to_string()).is_err());
            proptest::prop_assert!(parse(&target, &uuid::Uuid::nil().to_string()).is_err());
            let extra = serde_json::json!({"setDiskId": target, "generation": id, "forceStart": true});
            proptest::prop_assert!(super::replacement_retry_target(extra.to_string().as_bytes()).is_err());
            let positional = serde_json::json!([target, id]);
            proptest::prop_assert!(super::replacement_retry_target(positional.to_string().as_bytes()).is_err());
        }

        #[test]
        fn admin_replacement_retry_rejects_malformed_json(bytes in proptest::collection::vec(proptest::num::u8::ANY, 0..=256)) {
            if let Ok((pool, set, id)) = super::replacement_retry_target(&bytes) {
                let value: serde_json::Value = serde_json::from_slice(&bytes).expect("valid JSON");
                let expected = serde_json::json!({"setDiskId": super::format_set_disk_id(pool, set), "generation": id.to_string()});
                proptest::prop_assert_eq!(value, expected);
                proptest::prop_assert!(!id.is_nil());
            }
        }
    }

    #[tokio::test]
    async fn replacement_recovery_and_delete_residue_require_authentication() {
        let mut router = super::S3Router::new(false);
        super::register_heal_route(&mut router).expect("register production Heal routes");
        for prefix in ["/rustfs/admin", "/minio/admin"] {
            let path = format!("{prefix}/v4/heal/replacement-recovery");
            let retry = format!("{prefix}/v3/heal/?retryReplacement=true");
            for (method, path) in [
                (http::Method::GET, path),
                (http::Method::POST, retry),
                (http::Method::GET, format!("{prefix}/v4/heal/delete-residue")),
                (http::Method::GET, format!("{prefix}/v4/heal/delete-residue/inspect")),
                (http::Method::POST, format!("{prefix}/v4/heal/delete-residue/discard")),
            ] {
                let request = TestRequest::new(method, path).build();
                assert!(router.contains_compatible_route(request.method().clone(), request.uri().path()));
                let err = router
                    .admit(request.method(), request.uri(), request.headers(), false)
                    .expect_err("recovery routes must require a signature");
                assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
                let err = dispatch(&router, request.into_envelope(), rustfs_s3_types::Body::empty())
                    .await
                    .expect_err("handler must authenticate before inspecting or changing local records");
                assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
                assert!(err.to_string().contains("authentication required"));
            }
        }
    }

    fn replacement_record(task_id: &str) -> rustfs_heal::ReplacementRecoveryRecord {
        rustfs_heal::ReplacementRecoveryRecord {
            task_id: task_id.to_string(),
            state: rustfs_heal::ReplacementRecoveryState::Completed,
            generation: Some(task_id.to_string()),
            set_disk_id: Some("pool_0_set_0".to_string()),
            target_slots: vec!["http://node-a:9000/mnt/disk1".to_string()],
            reason: None,
            successor_task_id: None,
            verified_at: Some(42),
        }
    }

    fn replacement_snapshot(task_id: &str) -> rustfs_heal::ReplacementRecoverySnapshot {
        rustfs_heal::ReplacementRecoverySnapshot {
            records: vec![replacement_record(task_id)],
            definitive: true,
            reason: None,
        }
    }

    fn replacement_snapshot_with_retained_history() -> rustfs_heal::ReplacementRecoverySnapshot {
        let mut snapshot = replacement_snapshot("11111111-1111-4111-8111-111111111111");
        snapshot
            .records
            .push(replacement_record("22222222-2222-4222-8222-222222222222"));
        snapshot
    }

    #[tokio::test]
    async fn heal_selector_preflight_rejects_before_probe_and_token_creation() {
        use crate::admin::storage_api::runtime::PoolEndpoints;

        let endpoints = super::EndpointServerPools::from(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 4,
            endpoints: Default::default(),
            cmd_line: String::new(),
            platform: String::new(),
        }]);
        for (pool, set) in [(99, 99), (1, 0), (0, 1)] {
            let hip = HealInitParams {
                hs: HealOpts {
                    pool: Some(pool),
                    set: Some(set),
                    recursive: true,
                    ..Default::default()
                },
                force_start: true,
                ..Default::default()
            };
            let probed = AtomicBool::new(false);
            let mut token = None;
            let error = execute_after_heal_start_preflight(
                &endpoints,
                &hip.hs,
                || async {
                    probed.store(true, Ordering::SeqCst);
                    Ok(())
                },
                || async {
                    token = Some(build_heal_channel_request(&hip).id);
                    Ok(())
                },
            )
            .await
            .expect_err("invalid selector must be rejected synchronously");
            assert_eq!(error.code(), &S3ErrorCode::InvalidArgument);
            assert_eq!(error.code().status_code(), Some(StatusCode::BAD_REQUEST));
            assert!(!probed.load(Ordering::SeqCst));
            assert!(token.is_none(), "rejected START must not allocate a client token");
        }
    }

    #[tokio::test]
    async fn cluster_capability_gate_runs_before_execution() {
        let executed = AtomicBool::new(false);
        let rejected = execute_after_heal_start_preflight(
            &super::EndpointServerPools::default(),
            &HealOpts::default(),
            || async { Err(super::cluster_heal_control_unavailable("test_capability_failure")) },
            || async {
                executed.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await;
        assert!(rejected.is_err());
        assert!(!executed.load(Ordering::SeqCst));

        execute_after_heal_start_preflight(
            &super::EndpointServerPools::default(),
            &HealOpts::default(),
            || async { Ok(()) },
            || async {
                executed.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .unwrap();
        assert!(executed.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn read_repair_admin_start_is_rejected_before_probe_or_execution() {
        let probed = AtomicBool::new(false);
        let executed = AtomicBool::new(false);
        let options = HealOpts {
            read_repair: true,
            ..Default::default()
        };

        let error = execute_after_heal_start_preflight(
            &super::EndpointServerPools::default(),
            &options,
            || async {
                probed.store(true, Ordering::SeqCst);
                Ok(())
            },
            || async {
                executed.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .expect_err("Admin Heal must reject the internal read-repair mode");

        assert_eq!(error.code(), &S3ErrorCode::InvalidArgument);
        assert_eq!(error.code().status_code(), Some(StatusCode::BAD_REQUEST));
        assert!(!probed.load(Ordering::SeqCst), "rejected options must precede capability probing");
        assert!(!executed.load(Ordering::SeqCst), "rejected options must not execute a heal");
    }

    #[tokio::test]
    async fn heal_start_retry_preflight_failures_do_not_create_request_identities() {
        let hip = HealInitParams {
            bucket: "bucket".to_string(),
            ..Default::default()
        };
        let mut request_ids = Vec::new();
        for attempt in 0..3 {
            let executed_ids = &mut request_ids;
            let request_params = &hip;
            let result = execute_after_heal_start_preflight(
                &super::EndpointServerPools::default(),
                &HealOpts::default(),
                || async {
                    if attempt < 2 {
                        Err(super::cluster_heal_control_unavailable("test_capability_failure"))
                    } else {
                        Ok(())
                    }
                },
                || async move {
                    let request = build_heal_channel_request(request_params);
                    executed_ids.push(request.id);
                    Ok(())
                },
            )
            .await;
            if attempt < 2 {
                assert!(result.is_err(), "failed capability checks must not start a heal");
                assert!(
                    request_ids.is_empty(),
                    "preflight failure must precede request construction and admission"
                );
            } else {
                result.expect("restored capabilities allow the first execution");
                assert_eq!(request_ids.len(), 1);
            }
        }
    }

    #[test]
    fn replacement_recovery_status_response_reports_cluster_proof() {
        let local = replacement_snapshot("11111111-1111-4111-8111-111111111111");
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local.clone()], Vec::new(), 1, true);
        let response = build_replacement_recovery_status_response(
            local,
            Vec::new(),
            rustfs_heal::LocalHealRecoveryDiagnostics {
                scope: "local_disks",
                definitive: true,
                reason: None,
                root_blocked: vec![rustfs_heal::RootHealRecoveryBlock {
                    task_id: "root-task".to_owned(),
                    reason: "conflicting owners".to_owned(),
                }],
                checkpoint_blocked: vec![rustfs_heal::BlockedCheckpointRecord {
                    task_id: "checkpoint-task".to_owned(),
                    disk_id: None,
                    reason: "digest mismatch".to_owned(),
                    blocked_at: Some(10),
                    revalidate_after: Some(3610),
                    validation: rustfs_heal::CheckpointValidation::default(),
                }],
            },
            cluster,
        );
        let value = serde_json::to_value(response).expect("replacement status response should serialize");

        assert_eq!(value["contractVersion"], 2);
        assert_eq!(value["path"], "/rustfs/admin/v4/heal/replacement-recovery");
        assert_eq!(value["scope"], "cluster_survivor_disks");
        assert_eq!(value["local"]["definitive"], true);
        assert_eq!(value["local"]["records"][0]["state"], "completed");
        assert_eq!(value["localBlocked"], serde_json::json!([]));
        assert_eq!(value["localDiagnostics"]["scope"], "local_disks");
        assert_eq!(value["localDiagnostics"]["rootBlocked"][0]["taskId"], "root-task");
        assert_eq!(value["localDiagnostics"]["rootBlocked"][0]["reason"], "conflicting owners");
        assert_eq!(value["localDiagnostics"]["checkpointBlocked"][0]["reason"], "digest mismatch");
        let validation = &value["localDiagnostics"]["checkpointBlocked"][0]["validation"];
        assert_eq!(validation["stage"], "read_unavailable");
        assert!(validation["schemaVersion"].is_null());
        assert!(validation["signaturePresent"].is_null());
        assert!(validation["signatureValid"].is_null());
        assert!(validation["taskIdentityMatches"].is_null());
        assert!(validation["legacyRewind"].is_null());
        assert!(validation["readerAccepted"].is_null());
        assert_eq!(validation["recoveryStatus"], "unknown");
        assert_eq!(validation["ownerFence"], "unknown");
        assert_eq!(validation["executionAuthorized"], false);
        assert_eq!(value["cluster"]["records"].as_array().expect("cluster records").len(), 1);
        assert_eq!(value["cluster"]["definitive"], true);
        assert!(value["cluster"]["reason"].is_null());
        assert_eq!(value["cluster"]["records"][0]["state"], "completed");
    }

    #[test]
    fn replacement_recovery_status_keeps_local_diagnostic_failure_separate_from_cluster_proof() {
        let local = replacement_snapshot("11111111-1111-4111-8111-111111111111");
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local.clone()], Vec::new(), 1, true);
        let diagnostics = rustfs_heal::LocalHealRecoveryDiagnostics {
            scope: "local_disks",
            definitive: false,
            reason: Some("local_recovery_inventory_unavailable".to_owned()),
            root_blocked: Vec::new(),
            checkpoint_blocked: Vec::new(),
        };
        let response = build_replacement_recovery_status_response(local, Vec::new(), diagnostics, cluster);
        let value = serde_json::to_value(response).expect("local diagnostic failure should serialize");
        assert_eq!(value["localDiagnostics"]["definitive"], false);
        assert_eq!(value["localDiagnostics"]["reason"], "local_recovery_inventory_unavailable");
        assert_eq!(value["cluster"]["definitive"], true);
        assert!(value["cluster"].get("rootBlocked").is_none());
        assert!(value["cluster"].get("checkpointBlocked").is_none());
    }

    #[test]
    fn replacement_recovery_cluster_requires_peer_capability() {
        let local = replacement_snapshot("11111111-1111-4111-8111-111111111111");
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local], vec![Ok(None)], 2, true);

        assert!(!cluster.definitive);
        assert_eq!(cluster.reason.as_deref(), Some("peer_replacement_recovery_status_unsupported"));
        assert_eq!(cluster.records[0].state, rustfs_heal::ReplacementRecoveryState::Completed);
    }

    #[test]
    fn replacement_recovery_cluster_rejects_overlapping_targets_without_shared_history() {
        // Separate anchors cannot establish that these overlapping records
        // describe compatible historical replacement instances.
        let local = replacement_snapshot("11111111-1111-4111-8111-111111111111");
        let peer = replacement_snapshot("22222222-2222-4222-8222-222222222222");
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local], vec![Ok(Some(peer.into()))], 2, true);

        assert!(!cluster.definitive);
        assert_eq!(cluster.reason.as_deref(), Some("peer_replacement_recovery_status_conflict"));
        assert_eq!(cluster.records.len(), 2);
    }

    #[test]
    fn replacement_recovery_cluster_merges_disjoint_generations_across_anchors() {
        // rustfs/rustfs#8366: sequential automatic generations anchor their
        // completion proofs on different surviving disks, so peers hold
        // disjoint completed tasks and the remaining peers hold none at all.
        let mut rebuilt_record = replacement_record("11111111-1111-4111-8111-111111111111");
        rebuilt_record.target_slots = vec!["http://node-a:9000/mnt/disk2".to_string()];
        let mut anchor_record = replacement_record("22222222-2222-4222-8222-222222222222");
        anchor_record.target_slots = vec!["http://node-a:9000/mnt/disk1".to_string()];
        let rebuilt = rustfs_heal::ReplacementRecoverySnapshot {
            records: vec![rebuilt_record],
            definitive: true,
            reason: None,
        };
        let anchor = rustfs_heal::ReplacementRecoverySnapshot {
            records: vec![anchor_record],
            definitive: true,
            reason: None,
        };
        let empty = rustfs_heal::ReplacementRecoverySnapshot {
            records: Vec::new(),
            definitive: true,
            reason: None,
        };
        let cluster = aggregate_replacement_recovery_cluster_status(
            vec![rebuilt],
            vec![Ok(Some(anchor.into())), Ok(Some(empty.into()))],
            3,
            true,
        );

        assert!(cluster.definitive);
        assert!(cluster.reason.is_none());
        assert_eq!(cluster.records.len(), 2);
        assert!(
            cluster
                .records
                .iter()
                .all(|record| matches!(record.state, rustfs_heal::ReplacementRecoveryState::Completed))
        );
    }

    #[test]
    fn replacement_recovery_cluster_rejects_peer_disagreement_about_one_task() {
        let local = replacement_snapshot("11111111-1111-4111-8111-111111111111");
        let mut disagreeing = replacement_record("11111111-1111-4111-8111-111111111111");
        disagreeing.set_disk_id = Some("pool_0_set_1".to_string());
        let peer = rustfs_heal::ReplacementRecoverySnapshot {
            records: vec![disagreeing],
            definitive: true,
            reason: None,
        };
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local], vec![Ok(Some(peer.into()))], 2, true);

        assert!(!cluster.definitive);
        assert_eq!(cluster.reason.as_deref(), Some("peer_replacement_recovery_status_conflict"));
        assert_eq!(cluster.records[0].state, rustfs_heal::ReplacementRecoveryState::Unknown);
    }

    #[test]
    fn replacement_recovery_cluster_accepts_retained_history_on_one_anchor() {
        let local = replacement_snapshot_with_retained_history();
        let empty = rustfs_heal::ReplacementRecoverySnapshot {
            records: Vec::new(),
            definitive: true,
            reason: None,
        };
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local.clone()], vec![Ok(Some(empty.into()))], 2, true);

        assert!(cluster.definitive);
        assert!(cluster.reason.is_none());
        assert_eq!(cluster.records, local.records);
    }

    #[test]
    fn replacement_recovery_cluster_accepts_matching_retained_histories() {
        let local = replacement_snapshot_with_retained_history();
        let cluster =
            aggregate_replacement_recovery_cluster_status(vec![local.clone()], vec![Ok(Some(local.clone().into()))], 2, true);

        assert!(cluster.definitive);
        assert!(cluster.reason.is_none());
        assert_eq!(cluster.records, local.records);
    }

    #[test]
    fn replacement_recovery_cluster_accepts_committed_handoff_history() {
        let local = committed_handoff_history();
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local.clone()], Vec::new(), 1, true);

        assert!(cluster.definitive);
        assert!(cluster.reason.is_none());
        assert_eq!(cluster.records, local.records);
        let value = serde_json::to_value(&cluster).expect("cluster status should serialize");
        assert_eq!(value["records"][0]["state"], "transferred");
        assert_eq!(value["records"][0]["successorTaskId"], "22222222-2222-4222-8222-222222222222");
    }

    fn committed_handoff_history() -> rustfs_heal::ReplacementRecoverySnapshot {
        let mut snapshot = replacement_snapshot_with_retained_history();
        let successor = snapshot.records[1].task_id.clone();
        let predecessor = &mut snapshot.records[0];
        predecessor.state = rustfs_heal::ReplacementRecoveryState::Transferred;
        predecessor.reason = Some(format!("replacement responsibility transferred to {successor}"));
        predecessor.successor_task_id = Some(successor);
        predecessor.verified_at = None;
        snapshot
    }

    /// The same history as a peer that predates `Transferred` reports it.
    fn legacy_handoff_history() -> rustfs_heal::ReplacementRecoverySnapshot {
        let mut snapshot = committed_handoff_history();
        let predecessor = &mut snapshot.records[0];
        predecessor.state = rustfs_heal::ReplacementRecoveryState::Unrecoverable;
        predecessor.reason = Some("replacement generation was abandoned".to_string());
        predecessor.successor_task_id = None;
        snapshot
    }

    async fn peer_reply(
        snapshot: rustfs_heal::ReplacementRecoverySnapshot,
        protocol_version: u32,
    ) -> Result<Option<NodeReplacementRecoveryStatusSnapshot>, String> {
        let payload =
            encode_node_replacement_recovery_status(&NodeReplacementRecoveryStatusSnapshot::new(snapshot), protocol_version)
                .expect("peer status should encode");
        query_peer_replacement_recovery_status("node-a", async { Ok::<_, String>(Some(payload)) }, Duration::from_secs(1)).await
    }

    fn empty_replacement_snapshot() -> rustfs_heal::ReplacementRecoverySnapshot {
        rustfs_heal::ReplacementRecoverySnapshot {
            records: Vec::new(),
            definitive: true,
            reason: None,
        }
    }

    #[tokio::test]
    async fn replacement_recovery_cluster_does_not_prove_unrecoverable_from_legacy_peers_alone() {
        let legacy = legacy_handoff_history();
        let cluster = aggregate_replacement_recovery_cluster_status(
            vec![empty_replacement_snapshot()],
            vec![peer_reply(legacy.clone(), 0).await],
            2,
            true,
        );

        assert!(!cluster.definitive);
        assert_eq!(cluster.reason.as_deref(), Some("peer_replacement_recovery_status_legacy"));
        assert_eq!(cluster.records, legacy.records);
    }

    #[tokio::test]
    async fn replacement_recovery_cluster_accepts_lossless_legacy_peers() {
        let peer = replacement_snapshot("11111111-1111-4111-8111-111111111111");
        let cluster = aggregate_replacement_recovery_cluster_status(
            vec![empty_replacement_snapshot()],
            vec![peer_reply(peer.clone(), 0).await],
            2,
            true,
        );

        assert!(cluster.definitive);
        assert!(cluster.reason.is_none());
        assert_eq!(cluster.records, peer.records);
    }

    #[tokio::test]
    async fn replacement_recovery_cluster_resolves_legacy_copies_of_a_transfer() {
        let current = committed_handoff_history();
        let current_reply = peer_reply(current.clone(), rustfs_protos::REPLACEMENT_RECOVERY_STATUS_PROTOCOL_VERSION).await;
        let legacy_reply = peer_reply(legacy_handoff_history(), 0).await;
        for peers in [
            vec![legacy_reply.clone(), current_reply.clone()],
            vec![current_reply, legacy_reply],
        ] {
            let cluster = aggregate_replacement_recovery_cluster_status(vec![empty_replacement_snapshot()], peers, 3, true);

            assert!(cluster.definitive, "{:?}", cluster.reason);
            assert!(cluster.reason.is_none());
            assert_eq!(cluster.records, current.records);
        }
    }

    #[tokio::test]
    async fn replacement_recovery_cluster_keeps_legacy_disagreement_a_conflict() {
        let mut legacy = legacy_handoff_history();
        legacy.records[0].set_disk_id = Some("pool_0_set_1".to_string());
        let cluster = aggregate_replacement_recovery_cluster_status(
            vec![committed_handoff_history()],
            vec![peer_reply(legacy, 0).await],
            2,
            true,
        );

        assert!(!cluster.definitive);
        assert_eq!(cluster.reason.as_deref(), Some("peer_replacement_recovery_status_conflict"));
        assert_eq!(cluster.records[0].state, rustfs_heal::ReplacementRecoveryState::Unknown);
    }

    const PEER_ORDERS: [[usize; 3]; 6] = [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]];

    #[tokio::test]
    async fn replacement_recovery_cluster_resolves_many_legacy_copies_in_any_order() {
        let current = committed_handoff_history();
        let mut other_legacy = legacy_handoff_history();
        other_legacy.records[0].reason = Some("replacement retry budget exhausted".to_string());
        let replies = [
            peer_reply(legacy_handoff_history(), 0).await,
            peer_reply(other_legacy, 0).await,
            peer_reply(current.clone(), rustfs_protos::REPLACEMENT_RECOVERY_STATUS_PROTOCOL_VERSION).await,
        ];
        for order in PEER_ORDERS {
            let peers = order.iter().map(|index| replies[*index].clone()).collect();
            let cluster = aggregate_replacement_recovery_cluster_status(vec![empty_replacement_snapshot()], peers, 4, true);

            assert!(cluster.definitive, "{order:?}: {:?}", cluster.reason);
            assert_eq!(cluster.records, current.records, "{order:?}");
        }
    }

    #[tokio::test]
    async fn replacement_recovery_cluster_keeps_a_mismatched_legacy_copy_a_conflict_in_any_order() {
        let mut mismatched = legacy_handoff_history();
        mismatched.records[0].target_slots = vec!["http://node-b:9000/mnt/disk1".to_string()];
        let replies = [
            peer_reply(legacy_handoff_history(), 0).await,
            peer_reply(mismatched, 0).await,
            peer_reply(committed_handoff_history(), rustfs_protos::REPLACEMENT_RECOVERY_STATUS_PROTOCOL_VERSION).await,
        ];
        for order in PEER_ORDERS {
            let peers = order.iter().map(|index| replies[*index].clone()).collect();
            let cluster = aggregate_replacement_recovery_cluster_status(vec![empty_replacement_snapshot()], peers, 4, true);

            assert!(!cluster.definitive, "{order:?}");
            assert_eq!(cluster.reason.as_deref(), Some("peer_replacement_recovery_status_conflict"), "{order:?}");
            assert_eq!(cluster.records[0].state, rustfs_heal::ReplacementRecoveryState::Unknown, "{order:?}");
        }
    }

    #[tokio::test]
    async fn replacement_recovery_cluster_reports_a_conflict_alongside_legacy_records() {
        let mut legacy_only = replacement_snapshot("33333333-3333-4333-8333-333333333333");
        legacy_only.records[0].state = rustfs_heal::ReplacementRecoveryState::Unrecoverable;
        legacy_only.records[0].target_slots = vec!["http://node-a:9000/mnt/disk2".to_string()];
        let cluster = aggregate_replacement_recovery_cluster_status(
            vec![replacement_snapshot("11111111-1111-4111-8111-111111111111")],
            vec![
                Ok(Some(replacement_snapshot("22222222-2222-4222-8222-222222222222").into())),
                peer_reply(legacy_only, 0).await,
            ],
            3,
            true,
        );

        assert!(!cluster.definitive);
        assert_eq!(cluster.reason.as_deref(), Some("peer_replacement_recovery_status_conflict"));
    }

    #[test]
    fn replacement_recovery_cluster_merges_retained_history_with_disjoint_peer_generation() {
        let local = replacement_snapshot_with_retained_history();
        let mut peer = replacement_snapshot("33333333-3333-4333-8333-333333333333");
        peer.records[0].target_slots = vec!["http://node-a:9000/mnt/disk2".to_string()];
        let mut expected = local.records.clone();
        expected.extend(peer.records.clone());
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local], vec![Ok(Some(peer.into()))], 2, true);

        assert!(cluster.definitive);
        assert!(cluster.reason.is_none());
        assert_eq!(cluster.records, expected);
    }

    #[test]
    fn replacement_recovery_cluster_accepts_retained_history_reported_only_by_peer() {
        let local = replacement_snapshot("11111111-1111-4111-8111-111111111111");
        let peer = replacement_snapshot_with_retained_history();
        let expected = peer.records.clone();
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local], vec![Ok(Some(peer.into()))], 2, true);

        assert!(cluster.definitive);
        assert!(cluster.reason.is_none());
        assert_eq!(cluster.records, expected);
    }

    #[test]
    fn replacement_recovery_cluster_rejects_overlap_outside_retained_history() {
        let local = replacement_snapshot_with_retained_history();
        let peer = replacement_snapshot("33333333-3333-4333-8333-333333333333");
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local], vec![Ok(Some(peer.into()))], 2, true);

        assert!(!cluster.definitive);
        assert_eq!(cluster.reason.as_deref(), Some("peer_replacement_recovery_status_conflict"));
        assert_eq!(cluster.records.len(), 3);
    }

    #[test]
    fn replacement_recovery_cluster_rejects_disagreeing_copies_in_retained_history() {
        let local = replacement_snapshot_with_retained_history();
        let mut peer = local.clone();
        peer.records[0].verified_at = Some(43);
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local], vec![Ok(Some(peer.into()))], 2, true);

        assert!(!cluster.definitive);
        assert_eq!(cluster.reason.as_deref(), Some("peer_replacement_recovery_status_conflict"));
        assert_eq!(cluster.records.len(), 2);
        assert_eq!(cluster.records[0].state, rustfs_heal::ReplacementRecoveryState::Unknown);
        assert_eq!(cluster.records[1].state, rustfs_heal::ReplacementRecoveryState::Completed);
    }

    #[test]
    fn replacement_recovery_cluster_reconciles_target_and_source_matrix() {
        let task_ids = [
            "11111111-1111-4111-8111-111111111111",
            "22222222-2222-4222-8222-222222222222",
            "33333333-3333-4333-8333-333333333333",
        ];
        for targets in 0u8..8 {
            let mut records = task_ids.map(replacement_record);
            for (task, record) in records.iter_mut().enumerate() {
                record.target_slots = vec![format!("http://node-a:9000/mnt/disk{}", (targets >> task) & 1)];
            }
            // All non-empty source subsets cover pairwise histories without
            // one common anchor, transitive-only histories, and empty peers.
            for a in 1u8..8 {
                for b in 1u8..8 {
                    for c in 1u8..8 {
                        let masks = [a, b, c];
                        let mut snapshots = (0..3).map(|source| rustfs_heal::ReplacementRecoverySnapshot {
                            records: records
                                .iter()
                                .enumerate()
                                .filter(|(task, _)| masks[*task] & (1 << source) != 0)
                                .map(|(_, record)| record.clone())
                                .collect(),
                            definitive: true,
                            reason: None,
                        });
                        let expected = (0..3).all(|left| {
                            (left + 1..3).all(|right| {
                                records[left].target_slots != records[right].target_slots || masks[left] & masks[right] != 0
                            })
                        });
                        let local = snapshots.next().expect("three source snapshots");
                        let cluster = aggregate_replacement_recovery_cluster_status(
                            vec![local],
                            snapshots.map(|snapshot| Ok(Some(snapshot.into()))).collect(),
                            3,
                            true,
                        );

                        assert_eq!(cluster.definitive, expected, "targets={targets}, sources={masks:?}");
                        assert_eq!(cluster.reason.is_none(), expected);
                        assert_eq!(cluster.records, records);
                    }
                }
            }
        }
    }

    #[test]
    fn replacement_recovery_cluster_rejects_overlap_on_a_secondary_target() {
        let mut local = replacement_snapshot_with_retained_history();
        local.records[0].target_slots.push("http://node-a:9000/mnt/disk2".to_string());
        let mut peer = replacement_snapshot("33333333-3333-4333-8333-333333333333");
        peer.records[0].target_slots = vec!["http://node-a:9000/mnt/disk2".to_string()];
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local], vec![Ok(Some(peer.into()))], 2, true);

        assert!(!cluster.definitive);
        assert_eq!(cluster.reason.as_deref(), Some("peer_replacement_recovery_status_conflict"));
        assert_eq!(cluster.records.len(), 3);
    }

    #[test]
    fn replacement_recovery_cluster_deduplicates_reordered_targets() {
        let mut local = replacement_snapshot("11111111-1111-4111-8111-111111111111");
        local.records[0].target_slots.push("http://node-a:9000/mnt/disk2".to_string());
        let mut peer = local.clone();
        peer.records[0].target_slots.reverse();
        let expected = local.records.clone();
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local], vec![Ok(Some(peer.into()))], 2, true);

        assert!(cluster.definitive);
        assert!(cluster.reason.is_none());
        assert_eq!(cluster.records, expected);
    }

    #[test]
    fn replacement_recovery_cluster_accepts_history_from_a_high_index_peer() {
        let empty = rustfs_heal::ReplacementRecoverySnapshot {
            records: Vec::new(),
            definitive: true,
            reason: None,
        };
        let mut peers = vec![Ok(Some(empty.clone().into())); 80];
        let history = replacement_snapshot_with_retained_history();
        let expected = history.records.clone();
        peers.push(Ok(Some(history.into())));
        let cluster = aggregate_replacement_recovery_cluster_status(vec![empty], peers, 82, true);

        assert!(cluster.definitive);
        assert!(cluster.reason.is_none());
        assert_eq!(cluster.records, expected);
    }

    #[test]
    fn replacement_recovery_cluster_accepts_definitive_empty_peers() {
        let local = rustfs_heal::ReplacementRecoverySnapshot {
            records: Vec::new(),
            definitive: true,
            reason: None,
        };
        let peer = replacement_snapshot("11111111-1111-4111-8111-111111111111");
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local], vec![Ok(Some(peer.into()))], 2, true);

        assert!(cluster.definitive);
        assert!(cluster.reason.is_none());
        assert_eq!(cluster.records.len(), 1);
        assert_eq!(cluster.records[0].state, rustfs_heal::ReplacementRecoveryState::Completed);
    }

    #[test]
    fn replacement_recovery_cluster_rejects_conflicting_records_inside_a_snapshot() {
        let mut local = replacement_snapshot("11111111-1111-4111-8111-111111111111");
        let mut conflicting = replacement_record("11111111-1111-4111-8111-111111111111");
        conflicting.set_disk_id = Some("pool_0_set_1".to_string());
        local.records.push(conflicting);
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local], Vec::new(), 1, true);

        assert!(!cluster.definitive);
        assert_eq!(cluster.reason.as_deref(), Some("peer_replacement_recovery_status_conflict"));
        assert_eq!(cluster.records[0].state, rustfs_heal::ReplacementRecoveryState::Unknown);
    }

    #[test]
    fn replacement_recovery_cluster_is_definitive_when_peers_match() {
        let local = replacement_snapshot("11111111-1111-4111-8111-111111111111");
        let peer = replacement_snapshot("11111111-1111-4111-8111-111111111111");
        let cluster = aggregate_replacement_recovery_cluster_status(vec![local], vec![Ok(Some(peer.into()))], 2, true);

        assert!(cluster.definitive);
        assert!(cluster.reason.is_none());
        assert_eq!(cluster.records.len(), 1);
        assert_eq!(cluster.records[0].state, rustfs_heal::ReplacementRecoveryState::Completed);
    }

    #[tokio::test]
    async fn peer_replacement_recovery_status_decodes_supported_peers() {
        let payload = encode_node_replacement_recovery_status(
            &NodeReplacementRecoveryStatusSnapshot::new(replacement_snapshot("11111111-1111-4111-8111-111111111111")),
            rustfs_protos::REPLACEMENT_RECOVERY_STATUS_PROTOCOL_VERSION,
        )
        .expect("peer status should encode");
        let decoded =
            query_peer_replacement_recovery_status("node-a", async { Ok::<_, String>(Some(payload)) }, Duration::from_secs(1))
                .await
                .expect("peer query should succeed")
                .expect("peer should support status");

        assert!(!decoded.is_legacy());
        assert_eq!(decoded.snapshot.records[0].state, rustfs_heal::ReplacementRecoveryState::Completed);
    }

    #[tokio::test]
    async fn peer_replacement_recovery_status_treats_missing_rpc_as_unknown() {
        let decoded = query_peer_replacement_recovery_status(
            "node-a",
            async { Ok::<Option<Vec<u8>>, String>(None) },
            Duration::from_secs(1),
        )
        .await
        .expect("missing rpc should not be a transport failure");

        assert!(decoded.is_none());
    }

    #[test]
    fn heal_start_retry_conflicts_keep_actionable_public_reasons() {
        for (reason, label) in [
            (HealAdmissionDropReason::AlreadyRunning, "already_running"),
            (HealAdmissionDropReason::OverlappingPaths, "overlapping_paths"),
        ] {
            let error = reject_heal_admission(HealAdmissionResult::Dropped(reason));
            assert_eq!(error.code(), &S3ErrorCode::OperationAborted);
            assert_eq!(error.code().status_code(), Some(StatusCode::CONFLICT));
            assert!(
                error.to_string().contains(label),
                "the caller must distinguish conflicts from transient coordination failure"
            );
        }
    }

    #[test]
    fn test_reject_heal_admission_preserves_retry_semantics() {
        for admission in [
            HealAdmissionResult::Full,
            HealAdmissionResult::Dropped(HealAdmissionDropReason::QueueFull),
        ] {
            assert_eq!(reject_heal_admission(admission).code(), &S3ErrorCode::SlowDown);
        }
        assert_eq!(
            reject_heal_admission(HealAdmissionResult::Dropped(HealAdmissionDropReason::PolicyDropped)).code(),
            &S3ErrorCode::OperationAborted
        );
        assert_eq!(reject_heal_admission(HealAdmissionResult::Accepted).code(), &S3ErrorCode::InternalError);
    }

    #[test]
    fn test_heal_opts_serialization() {
        // Test that HealOpts can be properly deserialized
        let heal_opts_json = json!({
            "recursive": true,
            "dryRun": false,
            "remove": true,
            "recreate": false,
            "scanMode": 2,
            "updateParity": true,
            "nolock": false
        });

        let json_str = serde_json::to_string(&heal_opts_json).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();

        assert_eq!(parsed["recursive"], true);
        assert_eq!(parsed["scanMode"], 2);
    }

    #[test]
    fn test_heal_opts_url_encoding() {
        // Test URL encoding/decoding of HealOpts
        let opts = HealOpts {
            recursive: true,
            dry_run: false,
            remove: true,
            recreate: false,
            scan_mode: rustfs_heal_contracts::heal_channel::HealScanMode::Normal,
            update_parity: false,
            no_lock: true,
            read_repair: false,
            pool: Some(1),
            set: Some(0),
        };

        let encoded = serde_urlencoded::to_string(opts).unwrap();
        assert!(encoded.contains("recursive=true"));
        assert!(encoded.contains("remove=true"));

        // Test round-trip
        let decoded: HealOpts = serde_urlencoded::from_str(&encoded).unwrap();
        assert_eq!(decoded.recursive, opts.recursive);
        assert_eq!(decoded.scan_mode, opts.scan_mode);
    }

    #[test]
    fn test_extract_heal_init_params_invalid_control_combination_returns_descriptive_error() {
        let uri: Uri = "/rustfs/admin/v3/heal/test-bucket?clientToken=token&forceStart=true"
            .parse()
            .expect("uri should parse");

        let mut router = Router::new();
        router
            .insert("/rustfs/admin/v3/heal/{bucket}", ())
            .expect("route should insert");
        let matched = router.at("/rustfs/admin/v3/heal/test-bucket").expect("route should match");

        let err = extract_heal_init_params(&Bytes::new(), &uri, matched.params).expect_err("must reject invalid combo");
        assert!(
            err.to_string()
                .contains("invalid combination of clientToken, forceStart, and forceStop parameters")
        );
    }

    #[test]
    fn test_extract_heal_init_params_allows_client_token_force_stop() {
        let uri: Uri = "/rustfs/admin/v3/heal/test-bucket?clientToken=token&forceStop=true"
            .parse()
            .expect("uri should parse");

        let mut router = Router::new();
        router
            .insert("/rustfs/admin/v3/heal/{bucket}", ())
            .expect("route should insert");
        let matched = router.at("/rustfs/admin/v3/heal/test-bucket").expect("route should match");

        let parsed = extract_heal_init_params(&Bytes::new(), &uri, matched.params).expect("client-token stop should be accepted");
        assert_eq!(parsed.client_token, "token");
        assert!(parsed.force_stop);
    }

    #[test]
    fn test_extract_heal_init_params_rejects_unknown_duplicate_and_invalid_bool() {
        let mut router = Router::new();
        router
            .insert("/rustfs/admin/v3/heal/{bucket}", ())
            .expect("route should insert");

        for query in [
            "forceStart=yes",
            "forceStart=true&forceStart=false",
            "clientToken=token&unexpected=true",
        ] {
            let uri: Uri = format!("/rustfs/admin/v3/heal/test-bucket?{query}")
                .parse()
                .expect("uri should parse");
            let matched = router.at("/rustfs/admin/v3/heal/test-bucket").expect("route should match");
            let err = extract_heal_init_params(&Bytes::new(), &uri, matched.params)
                .expect_err("strict heal query should reject malformed input");
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        }
    }

    #[test]
    fn test_heal_channel_request_preserves_admin_heal_options() {
        let hip = HealInitParams {
            bucket: "bucket".to_string(),
            obj_prefix: "prefix".to_string(),
            hs: HealOpts {
                recursive: true,
                dry_run: true,
                remove: true,
                recreate: true,
                scan_mode: HealScanMode::Deep,
                update_parity: true,
                pool: Some(1),
                set: Some(2),
                ..Default::default()
            },
            force_start: true,
            ..Default::default()
        };

        let request = build_heal_channel_request(&hip);

        assert_eq!(request.bucket, "bucket");
        assert_eq!(request.object_prefix.as_deref(), Some("prefix"));
        assert_eq!(request.priority, HealChannelPriority::High);
        assert!(request.force_start);
        assert_eq!(request.scan_mode, Some(HealScanMode::Deep));
        assert_eq!(request.recursive, Some(true));
        assert_eq!(request.dry_run, Some(true));
        assert_eq!(request.remove_corrupted, Some(true));
        assert_eq!(request.recreate_missing, Some(true));
        assert_eq!(request.update_parity, Some(true));
        assert_eq!(request.pool_index, Some(1));
        assert_eq!(request.set_index, Some(2));
    }

    #[test]
    fn test_root_heal_channel_request_with_pool_set_targets_erasure_set() {
        let hip = HealInitParams {
            hs: HealOpts {
                scan_mode: HealScanMode::Deep,
                recreate: true,
                pool: Some(1),
                set: Some(2),
                ..Default::default()
            },
            force_start: true,
            ..Default::default()
        };

        let request = build_heal_channel_request(&hip);

        assert_eq!(request.bucket, "");
        assert_eq!(request.disk.as_deref(), Some("pool_1_set_2"));
        assert_eq!(request.priority, HealChannelPriority::High);
        assert_eq!(request.source, HealRequestSource::Admin);
        assert_eq!(request.pool_index, Some(1));
        assert_eq!(request.set_index, Some(2));
        assert_eq!(request.scan_mode, Some(HealScanMode::Deep));
        assert_eq!(request.recursive, Some(true));
        assert_eq!(request.recreate_missing, Some(true));
    }

    #[test]
    fn test_root_recursive_heal_channel_request_targets_cluster() {
        let hip = HealInitParams {
            hs: HealOpts {
                recursive: true,
                scan_mode: HealScanMode::Deep,
                recreate: true,
                ..Default::default()
            },
            force_start: true,
            ..Default::default()
        };

        let request = build_heal_channel_request(&hip);

        assert_eq!(request.bucket, "");
        assert_eq!(request.disk, None);
        assert_eq!(request.object_prefix, None);
        assert_eq!(request.priority, HealChannelPriority::High);
        assert_eq!(request.source, HealRequestSource::Admin);
        assert_eq!(request.scan_mode, Some(HealScanMode::Deep));
        assert_eq!(request.recursive, Some(true));
        assert_eq!(request.recreate_missing, Some(true));
    }

    #[test]
    fn test_bucket_heal_channel_request_defaults_to_recursive() {
        let hip = HealInitParams {
            bucket: "bucket".to_string(),
            obj_prefix: String::new(),
            hs: HealOpts {
                recursive: false,
                scan_mode: HealScanMode::Deep,
                recreate: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let request = build_heal_channel_request(&hip);

        assert_eq!(request.bucket, "bucket");
        assert_eq!(request.object_prefix, None);
        assert_eq!(request.recursive, Some(true));
    }

    #[test]
    fn test_extract_heal_init_params_allows_root_heal_target() {
        let uri: Uri = "/rustfs/admin/v3/heal/".parse().expect("uri should parse");
        let heal_opts = json!({
            "recursive": false,
            "dryRun": false,
            "remove": false,
            "recreate": false,
            "scanMode": 1,
            "updateParity": false,
            "nolock": false
        });

        let mut router = Router::new();
        router.insert("/rustfs/admin/v3/heal/", ()).expect("route should insert");
        let matched = router.at("/rustfs/admin/v3/heal/").expect("route should match");

        let parsed = extract_heal_init_params(
            &Bytes::from(serde_json::to_vec(&heal_opts).expect("json should serialize")),
            &uri,
            matched.params,
        )
        .expect("root heal target should be accepted");

        assert!(parsed.bucket.is_empty());
        assert!(parsed.obj_prefix.is_empty());
    }

    #[test]
    fn test_validate_heal_request_mode_rejects_root_heal_start() {
        let err = validate_heal_request_mode(&HealInitParams::default()).expect_err("must reject root heal start");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert!(
            err.to_string()
                .contains("root heal requires recursive=true or a bucket target")
        );
    }

    #[test]
    fn test_validate_heal_request_mode_allows_root_recursive_heal_start() {
        validate_heal_request_mode(&HealInitParams {
            hs: HealOpts {
                recursive: true,
                ..Default::default()
            },
            ..Default::default()
        })
        .expect("root recursive heal should start tracked cluster heal");
    }

    #[test]
    fn test_validate_heal_request_mode_allows_root_erasure_set_target() {
        validate_heal_request_mode(&HealInitParams {
            hs: HealOpts {
                pool: Some(1),
                set: Some(2),
                ..Default::default()
            },
            ..Default::default()
        })
        .expect("root heal with pool and set should start tracked erasure-set rebuild");
    }

    #[test]
    fn test_validate_heal_request_mode_rejects_partial_root_erasure_set_target() {
        let err = validate_heal_request_mode(&HealInitParams {
            hs: HealOpts {
                pool: Some(1),
                ..Default::default()
            },
            ..Default::default()
        })
        .expect_err("root heal must provide both pool and set");

        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert!(
            err.to_string()
                .contains("root heal erasure-set target requires both pool and set")
        );
    }

    #[test]
    fn test_root_heal_shapes_route_through_cluster_coordination() {
        // Root heal has no direct local store path: every start shape is either
        // rejected by validate_heal_request_mode or submitted to the cluster
        // heal channel as an Admin-sourced request (see HealHandler::call).
        let accepted_root_starts = [
            HealInitParams {
                hs: HealOpts {
                    recursive: true,
                    ..Default::default()
                },
                ..Default::default()
            },
            HealInitParams {
                force_start: true,
                hs: HealOpts {
                    recursive: true,
                    ..Default::default()
                },
                ..Default::default()
            },
            HealInitParams {
                hs: HealOpts {
                    pool: Some(1),
                    set: Some(2),
                    ..Default::default()
                },
                ..Default::default()
            },
        ];
        for hip in accepted_root_starts {
            validate_heal_request_mode(&hip).expect("accepted root heal start must reach cluster coordination");
            let request = build_heal_channel_request(&hip);
            assert_eq!(request.bucket, "", "root heal must stay cluster-scoped");
            assert_eq!(request.source, HealRequestSource::Admin);
            assert!(!request.id.is_empty(), "cluster heal requests carry a dedup id");
        }

        // Shapes that cannot start a tracked heal (plain start, bare force_start
        // without recursive, bare pool) are rejected instead of falling back to
        // a direct local path.
        for hip in [
            HealInitParams::default(),
            HealInitParams {
                force_start: true,
                ..Default::default()
            },
            HealInitParams {
                hs: HealOpts {
                    pool: Some(1),
                    ..Default::default()
                },
                ..Default::default()
            },
        ] {
            let err = validate_heal_request_mode(&hip).expect_err("unscoped root heal start must be rejected");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        }
    }

    #[test]
    fn test_validate_heal_request_mode_allows_root_query_and_cancel() {
        validate_heal_request_mode(&HealInitParams {
            client_token: "heal-token".to_string(),
            ..Default::default()
        })
        .expect("root heal status query should be accepted");

        validate_heal_request_mode(&HealInitParams {
            force_stop: true,
            ..Default::default()
        })
        .expect("root heal cancel should be accepted");
    }

    #[test]
    fn test_encode_heal_control_path_keeps_root_empty() {
        assert_eq!(encode_heal_control_path("", ""), "");
        assert_eq!(encode_heal_control_path("bucket", ""), "bucket");
        assert_eq!(encode_heal_control_path("bucket", "prefix"), "bucket/prefix");
    }

    #[test]
    fn test_heal_control_response_id_preserves_existing_contract() {
        assert_eq!(heal_control_response_id("", ""), ".");
        assert_eq!(heal_control_response_id("bucket", ""), "bucket");
        assert_eq!(heal_control_response_id("", "task-id"), "task-id");
    }

    #[test]
    fn test_extract_heal_init_params_rejects_prefix_without_bucket() {
        let err = validate_heal_target("", "prefix").expect_err("must reject empty bucket");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert!(err.to_string().contains("invalid bucket name"));
    }

    #[test]
    fn test_decode() {
        // Mirror the production decode path (handler decodes the request body via
        // serde_json::from_slice), not urlencoded.
        let b = b"{\"recursive\":false,\"dryRun\":false,\"remove\":false,\"recreate\":false,\"scanMode\":1,\"updateParity\":false,\"nolock\":false}";
        let s: HealOpts = serde_json::from_slice(b).expect("HealOpts JSON body must decode");
        assert!(!s.recursive);
        assert!(!s.dry_run);
        assert!(!s.remove);
        assert!(!s.recreate);
        assert_eq!(s.scan_mode, HealScanMode::Normal);
        assert!(!s.update_parity);
        assert!(!s.no_lock);
        assert_eq!(s.pool, None);
        assert_eq!(s.set, None);
    }

    #[tokio::test]
    async fn test_map_heal_response_propagates_errors() {
        let (tx, mut rx) = mpsc::channel(1);
        drop(tx);
        let result = map_heal_response(rx.recv().await);
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().code(), &S3ErrorCode::InternalError);

        let (tx, mut rx) = mpsc::channel(1);
        tx.send(HealResp {
            resp_bytes: vec![],
            api_err: Some("channel failed".to_string()),
        })
        .await
        .unwrap();
        let result = map_heal_response(rx.recv().await);
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().code(), &S3ErrorCode::InternalError);

        let (tx, mut rx) = mpsc::channel(1);
        tx.send(HealResp {
            resp_bytes: vec![],
            api_err: None,
        })
        .await
        .unwrap();
        let result = map_heal_response(rx.recv().await);
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().code(), &S3ErrorCode::InternalError);

        let (tx, mut rx) = mpsc::channel(1);
        let _ = tx
            .send(HealResp {
                resp_bytes: vec![1, 2, 3],
                api_err: None,
            })
            .await;
        let result = map_heal_response(rx.recv().await).expect("heal response should be successful");
        assert_eq!(result.0, StatusCode::OK);
        assert_eq!(result.1, vec![1, 2, 3]);
    }

    #[test]
    fn test_encode_background_heal_status_uses_expected_shape() {
        let info = BackgroundHealInfo {
            bitrot_start_time: None,
            bitrot_start_cycle: 42,
            current_scan_mode: HealScanMode::Deep,
        };

        let operations = rustfs_heal::HealOperationsSnapshot {
            queue_length: 3,
            active_tasks: 2,
            ..Default::default()
        };

        let coverage = BackgroundHealCoverage {
            expected: 1,
            responded: 1,
            unknown: 0,
            reasons: Default::default(),
        };
        let encoded = encode_background_heal_status(&info, HealRuntimeState::Active, operations, None, 0, true, &coverage)
            .expect("background heal info should serialize");
        let json: serde_json::Value = serde_json::from_slice(&encoded).expect("json should deserialize");

        assert_eq!(json["bitrotStartCycle"], 42);
        assert_eq!(json["currentScanMode"], 2);
        assert!(json["bitrotStartTime"].is_null());
        assert!(json["healQueueLength"].is_u64());
        assert!(json["healActiveTasks"].is_u64());
        assert_eq!(json["healOperations"]["queueLength"], json["healQueueLength"]);
        assert_eq!(json["healOperations"]["activeTasks"], json["healActiveTasks"]);
        assert!(json["healOperations"]["queuedBySource"]["scanner"].is_u64());
        assert!(json["healOperations"]["queuedBySource"]["admin"].is_u64());
        assert!(json["healOperations"]["queuedByPriority"]["low"].is_u64());
        assert!(json["healOperations"]["queuedByPriority"]["high"].is_u64());
        assert!(json["healOperations"]["admission"]["accepted"].is_u64());
        assert!(json["healOperations"]["admission"]["duplicate"].is_u64());
        assert!(json["healOperations"]["admission"]["forceStart"].is_u64());
        assert!(json["healOperations"]["admission"]["maxLockPhaseMicros"].is_u64());
        assert!(json.get("healed_items").is_none());
        assert_eq!(json["state"], "active");
        assert_eq!(json["clusterStatusComplete"], true);
        assert!(json["progress"].is_null());
    }

    #[test]
    fn test_encode_background_heal_status_includes_progress() {
        let info = BackgroundHealInfo {
            bitrot_start_time: None,
            bitrot_start_cycle: 42,
            current_scan_mode: HealScanMode::Deep,
        };

        let progress = BackgroundHealProgress {
            kind: rustfs_heal::heal::progress::HealProgressKind::ObjectSweep,
            objects_scanned: 7,
            objects_healed: 3,
            objects_failed: 1,
            skipped_objects: 3,
            objects_total_count: 10,
            objects_total_size: 8192,
            bytes_processed: 4096,
            progress_percentage: 50.0,
            progress_state: rustfs_heal::heal::progress::HealProgressState::Running,
            baseline_generation: Some(42),
            baseline_known: true,
            ..Default::default()
        };

        let encoded = encode_background_heal_status(
            &info,
            HealRuntimeState::Idle,
            rustfs_heal::HealOperationsSnapshot::default(),
            Some(progress),
            0,
            true,
            &BackgroundHealCoverage {
                expected: 1,
                responded: 1,
                unknown: 0,
                reasons: Default::default(),
            },
        )
        .expect("background heal info should serialize");
        let json: serde_json::Value = serde_json::from_slice(&encoded).expect("json should deserialize");

        assert_eq!(json["healed_items"], 3);
        assert_eq!(json["progress"]["objectsScanned"], 7);
        assert_eq!(json["progress"]["objectsHealed"], 3);
        assert_eq!(json["progress"]["objectsFailed"], 1);
        assert_eq!(json["progress"]["skippedObjects"], 3);
        assert_eq!(json["progress"]["objectsTotalCount"], 10);
        assert_eq!(json["progress"]["objectsTotalSize"], 8192);
        assert_eq!(json["progress"]["bytesProcessed"], 4096);
        assert_eq!(json["progress"]["progressState"], "running");
        assert_eq!(json["progress"]["baselineGeneration"], 42);
        assert_eq!(json["progress"]["baselineKnown"], true);
        assert_eq!(json["progress"]["counterUnknown"], false);
    }

    #[test]
    fn test_encode_background_heal_status_healed_items_excludes_admission_accepted() {
        let info = BackgroundHealInfo::default();
        let coverage = BackgroundHealCoverage {
            expected: 1,
            responded: 1,
            unknown: 0,
            reasons: Default::default(),
        };
        let mut operations = rustfs_heal::HealOperationsSnapshot::default();
        operations.admission.accepted = 9;

        // Admitted tasks that are still queued, failed, or cancelled must never be reported as healed_items.
        let admitted_only = encode_background_heal_status(&info, HealRuntimeState::Active, operations, None, 0, true, &coverage)
            .expect("background heal status should serialize");
        let admitted_json: serde_json::Value = serde_json::from_slice(&admitted_only).expect("valid json");
        assert_eq!(admitted_json["healOperations"]["admission"]["accepted"], 9);
        assert!(
            admitted_json.get("healed_items").is_none(),
            "admission.accepted must not inflate healed_items when no objects were healed"
        );

        // Verified completed heal statistics populate healed_items even once active progress clears.
        let completed_only = encode_background_heal_status(&info, HealRuntimeState::Idle, operations, None, 4, true, &coverage)
            .expect("background heal status should serialize");
        let completed_json: serde_json::Value = serde_json::from_slice(&completed_only).expect("valid json");
        assert_eq!(completed_json["healed_items"], 4);

        // Active progress combines with prior verified completed heals without reading admission.accepted.
        let active_progress = BackgroundHealProgress {
            objects_healed: 3,
            ..Default::default()
        };
        let combined =
            encode_background_heal_status(&info, HealRuntimeState::Active, operations, Some(active_progress), 4, true, &coverage)
                .expect("background heal status should serialize");
        let combined_json: serde_json::Value = serde_json::from_slice(&combined).expect("valid json");
        assert_eq!(combined_json["healed_items"], 7);
    }

    #[test]
    fn test_background_heal_status_counts_retrying_read_repair_items() {
        let info = BackgroundHealInfo::default();
        let coverage = BackgroundHealCoverage {
            expected: 1,
            responded: 1,
            unknown: 0,
            reasons: std::collections::BTreeSet::new(),
        };
        let mut operations = rustfs_heal::HealOperationsSnapshot::default();
        operations.queued_by_source.read_repair = 1;
        operations.active_by_source.read_repair = 2;
        operations.retrying_by_source.read_repair = 3;

        let encoded = encode_background_heal_status(&info, HealRuntimeState::Active, operations, None, 0, true, &coverage)
            .expect("background heal status should serialize");
        let json: serde_json::Value = serde_json::from_slice(&encoded).expect("valid json");
        assert_eq!(
            json["read_repair_count"], 6,
            "read_repair_count must include queued + active + retrying read repairs"
        );
    }

    #[test]
    fn test_cluster_heal_status_aggregates_active_peer_independent_of_request_node() {
        let local = NodeHealStatusSnapshot::for_test(
            true,
            true,
            BackgroundHealInfo {
                bitrot_start_time: None,
                bitrot_start_cycle: 7,
                current_scan_mode: HealScanMode::Deep,
            },
            rustfs_heal::HealOperationsSnapshot {
                queue_length: 2,
                queued_by_source: rustfs_heal::HealSourceCounts {
                    admin: 2,
                    ..Default::default()
                },
                ..Default::default()
            },
            Some(NodeHealProgress {
                kind: rustfs_heal::heal::progress::HealProgressKind::ObjectSweep,
                objects_scanned: 3,
                objects_healed: 1,
                objects_failed: 0,
                skipped_objects: 2,
                objects_total_count: 6,
                objects_total_size: 400,
                bytes_processed: 100,
                progress_state: rustfs_heal::heal::progress::HealProgressState::Running,
                baseline_generation: Some(9),
                baseline_known: true,
                ..Default::default()
            }),
        );
        let peer = NodeHealStatusSnapshot::for_test(
            true,
            true,
            BackgroundHealInfo::default(),
            rustfs_heal::HealOperationsSnapshot {
                active_tasks: 1,
                active_by_priority: rustfs_heal::HealPriorityCounts {
                    high: 1,
                    ..Default::default()
                },
                active_by_source: rustfs_heal::HealSourceCounts {
                    admin: 1,
                    ..Default::default()
                },
                ..Default::default()
            },
            Some(NodeHealProgress {
                kind: rustfs_heal::heal::progress::HealProgressKind::ObjectSweep,
                objects_scanned: 5,
                objects_healed: 4,
                objects_failed: 1,
                objects_total_count: 4,
                objects_total_size: 1600,
                bytes_processed: 900,
                progress_state: rustfs_heal::heal::progress::HealProgressState::Running,
                baseline_generation: Some(9),
                baseline_known: true,
                ..Default::default()
            }),
        );

        let local_first = aggregate_cluster_heal_status(vec![local.clone(), peer.clone()]);
        let peer_first = aggregate_cluster_heal_status(vec![peer, local]);

        assert_eq!(local_first.state, HealRuntimeState::Active);
        assert_eq!(local_first.operations.queue_length, 2);
        assert_eq!(local_first.operations.active_tasks, 1);
        assert_eq!(local_first.operations.queued_by_source.admin, 2);
        assert_eq!(local_first.operations.active_by_source.admin, 1);
        assert_eq!(local_first.operations.active_by_priority.high, 1);
        assert_eq!(local_first.info.bitrot_start_cycle, 7);
        assert_eq!(local_first.info.current_scan_mode, HealScanMode::Deep);
        let progress = local_first.progress.expect("cluster progress should be present");
        assert_eq!(progress.objects_scanned, 8);
        assert_eq!(progress.objects_healed, 5);
        assert_eq!(progress.objects_failed, 1);
        assert_eq!(progress.skipped_objects, 2);
        assert_eq!(progress.objects_total_count, 10);
        assert_eq!(progress.objects_total_size, 2000);
        assert_eq!(progress.bytes_processed, 1000);
        assert_eq!(progress.progress_percentage, 50.0);
        assert_eq!(progress.progress_state, rustfs_heal::heal::progress::HealProgressState::Running);
        assert_eq!(progress.baseline_generation, Some(9));
        assert!(progress.baseline_known);
        assert!(!progress.counter_unknown);

        assert_eq!(peer_first.state, HealRuntimeState::Active);
        assert_eq!(peer_first.operations, local_first.operations);
        assert_eq!(peer_first.info.bitrot_start_cycle, local_first.info.bitrot_start_cycle);
        assert_eq!(peer_first.info.current_scan_mode, local_first.info.current_scan_mode);
    }

    #[test]
    fn test_cluster_heal_status_saturates_all_counter_groups() {
        let priorities = |value| rustfs_heal::HealPriorityCounts {
            low: value,
            normal: value,
            high: value,
            urgent: value,
        };
        let sources = |value| rustfs_heal::HealSourceCounts {
            scanner: value,
            admin: value,
            auto_heal: value,
            internal: value,
            read_repair: value,
            mrf: value,
        };
        let operations = |value| rustfs_heal::HealOperationsSnapshot {
            queue_length: value,
            active_tasks: value,
            retrying_tasks: value,
            queued_by_priority: priorities(value),
            active_by_priority: priorities(value),
            retrying_by_priority: priorities(value),
            queued_by_source: sources(value),
            active_by_source: sources(value),
            retrying_by_source: sources(value),
            admission: rustfs_heal::HealAdmissionTelemetry {
                accepted: value,
                merged: value,
                full: value,
                dropped: value,
                duplicate: value,
                overlap_rejected: value,
                displaced: value,
                force_start: value,
                max_start_duration_micros: value,
                max_lock_phase_micros: value,
            },
        };
        let progress = |value| NodeHealProgress {
            objects_scanned: value,
            objects_healed: value,
            objects_failed: value,
            bytes_processed: value,
            ..Default::default()
        };
        let saturated = NodeHealStatusSnapshot::for_test(
            true,
            true,
            BackgroundHealInfo::default(),
            operations(u64::MAX),
            Some(progress(u64::MAX)),
        )
        .with_completed_healed_objects(u64::MAX);
        let one = NodeHealStatusSnapshot::for_test(true, true, BackgroundHealInfo::default(), operations(1), Some(progress(1)))
            .with_completed_healed_objects(1);

        let status = aggregate_cluster_heal_status(vec![saturated, one]);
        assert_eq!(status.operations, operations(u64::MAX));
        assert_eq!(status.completed_healed_objects, u64::MAX);
        let progress = status.progress.expect("progress");
        assert_eq!(progress.objects_scanned, u64::MAX);
        assert_eq!(progress.objects_healed, u64::MAX);
        assert_eq!(progress.objects_failed, u64::MAX);
        assert_eq!(progress.bytes_processed, u64::MAX);
    }

    #[test]
    fn test_cluster_heal_status_keeps_healed_items_monotonic_when_peer_completes() {
        let local_idle = NodeHealStatusSnapshot::for_test(
            true,
            true,
            BackgroundHealInfo::default(),
            rustfs_heal::HealOperationsSnapshot::default(),
            None,
        );
        let peer_active = NodeHealStatusSnapshot::for_test(
            true,
            true,
            BackgroundHealInfo::default(),
            rustfs_heal::HealOperationsSnapshot {
                active_tasks: 1,
                ..Default::default()
            },
            Some(NodeHealProgress {
                objects_scanned: 7,
                objects_healed: 5,
                progress_state: rustfs_heal::heal::progress::HealProgressState::Running,
                ..Default::default()
            }),
        );
        let during = aggregate_cluster_heal_status(vec![local_idle.clone(), peer_active]);
        let during_body = encode_background_heal_status(
            &during.info,
            during.state,
            during.operations,
            during.progress,
            during.completed_healed_objects,
            during.complete,
            &during.coverage,
        )
        .expect("encode during-heal status");
        let during_json: serde_json::Value = serde_json::from_slice(&during_body).expect("parse during JSON");
        assert_eq!(during_json["healed_items"], 5);

        let peer_finished = NodeHealStatusSnapshot::for_test(
            true,
            true,
            BackgroundHealInfo::default(),
            rustfs_heal::HealOperationsSnapshot::default(),
            None,
        )
        .with_completed_healed_objects(5);
        let after = aggregate_cluster_heal_status(vec![local_idle, peer_finished]);
        assert_eq!(after.completed_healed_objects, 5);
        let after_body = encode_background_heal_status(
            &after.info,
            after.state,
            after.operations,
            after.progress,
            after.completed_healed_objects,
            after.complete,
            &after.coverage,
        )
        .expect("encode post-heal status");
        let after_json: serde_json::Value = serde_json::from_slice(&after_body).expect("parse after JSON");
        assert_eq!(
            after_json["healed_items"], 5,
            "healed_items must remain monotonic when peer B finishes and leaves the active progress list"
        );
    }

    #[test]
    fn test_peer_topology_validation_fails_closed_on_missing_slots() {
        assert!(peer_topology_complete(4, 3, 0, 4, 3));
        assert!(!peer_topology_complete(4, 2, 0, 4, 3));
        assert!(!peer_topology_complete(4, 3, 1, 4, 2));
        assert!(!peer_topology_complete(4, 3, 0, 3, 2));
        assert!(peer_topology_complete(1, 0, 0, 1, 0));
    }

    #[tokio::test]
    async fn test_background_heal_status_without_notification_preserves_local_snapshot() {
        let initialized = rustfs_heal::heal_runtime_initialized();
        let info = BackgroundHealInfo {
            bitrot_start_cycle: 37,
            current_scan_mode: HealScanMode::Deep,
            ..Default::default()
        };
        for expected in [1, 3] {
            let status = tokio::time::timeout(Duration::from_secs(1), read_cluster_heal_status(info.clone(), None, expected))
                .await
                .expect("local status must not wait for remote peers")
                .expect("missing notification must retain the local snapshot");
            assert_eq!(status.info.bitrot_start_cycle, 37);
            assert_eq!(status.info.current_scan_mode, HealScanMode::Deep);
            assert_eq!(status.complete, expected == 1);
            assert_eq!(status.coverage.expected, expected);
            assert_eq!(status.coverage.responded, 1);
            assert_eq!(status.coverage.unknown, expected - 1);
            if expected == 1 {
                assert!(status.coverage.reasons.is_empty());
            } else {
                assert!(matches!(status.state, HealRuntimeState::Degraded | HealRuntimeState::Active));
                assert_eq!(
                    status.coverage.reasons,
                    [BackgroundHealCoverageReason::NotificationSystemUnavailable].into()
                );
            }
            let encoded = encode_background_heal_status(
                &status.info,
                status.state,
                status.operations,
                status.progress,
                0,
                status.complete,
                &status.coverage,
            )
            .expect("fallback status must encode");
            let decoded: rustfs_madmin::client::BackgroundHealStatus =
                serde_json::from_slice(&encoded).expect("the actual madmin client must decode the server response");
            assert_eq!(decoded.cluster_status_complete, expected == 1);
            let coverage = decoded.coverage.expect("new server supplies coverage");
            assert_eq!(coverage.expected, Some(expected));
            assert_eq!(coverage.responded, Some(1));
            assert_eq!(coverage.unknown, Some(expected - 1));
            if expected > 1 {
                assert_eq!(coverage.reasons, ["notification_system_unavailable"]);
            }
        }
        assert_eq!(
            rustfs_heal::heal_runtime_initialized(),
            initialized,
            "reading status must not initialize heal"
        );
    }

    #[test]
    fn test_background_heal_status_coverage_reasons_are_bounded() {
        let local = NodeHealStatusSnapshot::for_test(true, true, BackgroundHealInfo::default(), Default::default(), None);
        let peers = (0..100)
            .map(|index| {
                if index % 2 == 0 {
                    Ok(None)
                } else {
                    Err("peer unavailable".to_owned())
                }
            })
            .collect();
        let status = merge_peer_heal_statuses(vec![local], peers, 101, None).expect("local status remains available");
        assert_eq!(status.coverage.responded, 1);
        assert_eq!(status.coverage.unknown, 100);
        assert_eq!(status.coverage.reasons.len(), 2);
        let encoded = serde_json::to_vec(&status.coverage).expect("coverage encodes");
        assert!(encoded.len() < 256, "coverage must not grow with peer failures");
        let decoded: rustfs_madmin::client::BackgroundHealCoverage =
            serde_json::from_slice(&encoded).expect("client coverage decodes");
        assert_eq!(decoded.reasons, ["peer_status_unsupported", "peer_status_unavailable"]);
    }

    #[test]
    fn test_peer_status_merge_degrades_explicitly_and_never_claims_idle() {
        let local = || {
            NodeHealStatusSnapshot::for_test(
                true,
                true,
                BackgroundHealInfo::default(),
                rustfs_heal::HealOperationsSnapshot::default(),
                None,
            )
        };
        // An unreachable peer must not fail the whole endpoint (issue #5850) —
        // but the safety property of the previous fail-closed behaviour is
        // preserved: the partial answer is labelled Degraded, never Idle, so
        // unknown peer work cannot be mistaken for "nothing is running".
        let partial = merge_peer_heal_statuses(vec![local()], vec![Err("peer timeout".to_string())], 2, None)
            .expect("an unreachable peer degrades the answer instead of destroying it");
        assert!(!partial.complete);
        assert_eq!(partial.state, HealRuntimeState::Degraded);
        assert_eq!(partial.coverage.expected, 2);
        assert_eq!(partial.coverage.responded, 1);
        assert_eq!(partial.coverage.unknown, 1);
        assert_eq!(partial.coverage.reasons, [BackgroundHealCoverageReason::PeerStatusUnavailable].into());

        let older_peer = merge_peer_heal_statuses(vec![local()], vec![Ok(None)], 2, None)
            .expect("an older peer degrades the answer instead of destroying it");
        assert!(!older_peer.complete);
        assert_eq!(older_peer.state, HealRuntimeState::Degraded);
        assert_eq!(older_peer.coverage.reasons, [BackgroundHealCoverageReason::PeerStatusUnsupported].into());

        let known_active = NodeHealStatusSnapshot::for_test(
            true,
            true,
            BackgroundHealInfo::default(),
            rustfs_heal::HealOperationsSnapshot {
                active_tasks: 1,
                ..Default::default()
            },
            None,
        );
        let partial_active = merge_peer_heal_statuses(vec![known_active], vec![Ok(None)], 2, None)
            .expect("known active work may be reported as an explicit partial status");
        assert!(!partial_active.complete);
        assert_eq!(partial_active.state, HealRuntimeState::Active);

        merge_peer_heal_statuses(Vec::new(), vec![Err("peer timeout".to_string())], 2, None)
            .expect_err("no snapshot at all still fails closed");
    }

    #[test]
    fn test_incomplete_topology_forces_partial_even_with_full_snapshot_count() {
        // peer_clients and all_peer_clients are populated independently, so
        // during a reconfiguration every queried peer can answer — snapshot
        // count == expected_nodes — while the topology check knows the
        // membership itself is in doubt. Completeness must AND in the
        // topology verdict or the answer looks definitive exactly when it
        // is not.
        let snapshot = || {
            NodeHealStatusSnapshot::for_test(
                true,
                true,
                BackgroundHealInfo::default(),
                rustfs_heal::HealOperationsSnapshot::default(),
                None,
            )
        };
        let full_count_incomplete_topology = merge_peer_heal_statuses(
            vec![snapshot()],
            vec![Ok(Some(snapshot()))],
            2,
            Some(BackgroundHealCoverageReason::PeerTopologyIncomplete),
        )
        .expect("incomplete topology degrades the answer instead of destroying it");
        assert!(!full_count_incomplete_topology.complete);
        assert_eq!(full_count_incomplete_topology.state, HealRuntimeState::Degraded);
        assert_eq!(full_count_incomplete_topology.coverage.unknown, 0);
        assert_eq!(
            full_count_incomplete_topology.coverage.reasons,
            [BackgroundHealCoverageReason::PeerTopologyIncomplete].into()
        );

        let full_count_complete_topology = merge_peer_heal_statuses(vec![snapshot()], vec![Ok(Some(snapshot()))], 2, None)
            .expect("complete topology and full count is a definitive answer");
        assert!(full_count_complete_topology.complete);
        assert_eq!(full_count_complete_topology.state, HealRuntimeState::Idle);
    }

    #[test]
    fn test_degraded_state_serializes_distinctly_from_idle() {
        let encoded = encode_background_heal_status(
            &BackgroundHealInfo::default(),
            HealRuntimeState::Degraded,
            rustfs_heal::HealOperationsSnapshot::default(),
            None,
            0,
            false,
            &BackgroundHealCoverage {
                expected: 2,
                responded: 1,
                unknown: 1,
                reasons: [BackgroundHealCoverageReason::PeerStatusUnavailable].into(),
            },
        )
        .expect("degraded status must serialize");
        let json: serde_json::Value = serde_json::from_slice(&encoded).expect("valid json");
        assert_eq!(json["state"], "degraded");
        assert_eq!(json["clusterStatusComplete"], false);
    }

    #[tokio::test]
    async fn test_peer_status_query_rejects_failure_decode_error_and_timeout() {
        let failure = query_peer_heal_status(
            "node-a",
            std::future::ready(Err::<Option<Vec<u8>>, _>(std::io::Error::other("rpc failed"))),
            Duration::from_secs(1),
        )
        .await
        .expect_err("RPC failure must fail closed");
        assert!(failure.contains("rpc failed"));

        let decode = query_peer_heal_status(
            "node-a",
            std::future::ready(Ok::<_, std::io::Error>(Some(vec![0xc1]))),
            Duration::from_secs(1),
        )
        .await
        .expect_err("invalid payload must fail closed");
        assert!(decode.contains("decode"));

        let timed_out = query_peer_heal_status(
            "node-a",
            std::future::pending::<Result<Option<Vec<u8>>, std::io::Error>>(),
            Duration::from_millis(1),
        )
        .await
        .expect_err("timeout must fail closed");
        assert!(timed_out.contains("timed out"));
    }

    #[test]
    fn test_background_heal_runtime_state_distinguishes_disabled_and_uninitialized() {
        let operations = rustfs_heal::HealOperationsSnapshot::default();

        assert_eq!(background_heal_runtime_state(false, false, &operations), HealRuntimeState::Disabled);
        assert_eq!(background_heal_runtime_state(true, false, &operations), HealRuntimeState::Uninitialized);
        assert_eq!(background_heal_runtime_state(true, true, &operations), HealRuntimeState::Idle);

        let active = rustfs_heal::HealOperationsSnapshot {
            active_tasks: 1,
            ..operations
        };
        assert_eq!(background_heal_runtime_state(true, true, &active), HealRuntimeState::Active);

        let retrying = rustfs_heal::HealOperationsSnapshot {
            retrying_tasks: 1,
            ..Default::default()
        };
        assert_eq!(background_heal_runtime_state(true, true, &retrying), HealRuntimeState::Active);
    }

    #[test]
    fn test_encode_heal_start_success_uses_client_wire_shape() {
        let encoded = encode_heal_start_success("token-1".to_string(), "127.0.0.1:9000".to_string())
            .expect("start response should serialize");
        let json: serde_json::Value = serde_json::from_slice(&encoded).expect("json should deserialize");

        assert_eq!(json["clientToken"], "token-1");
        assert_eq!(json["clientAddress"], "127.0.0.1:9000");
        let start_time = json["startTime"].as_str().expect("startTime should be a string");
        OffsetDateTime::parse(start_time, &Rfc3339).expect("startTime should be RFC3339");
    }

    #[test]
    fn test_encode_heal_task_status_uses_client_wire_shape() {
        let encoded = encode_heal_task_status(
            super::HealTaskStatusPayload {
                summary: "Heal status query accepted".to_string(),
                delete_recovery_dry_run: Some((0, 2)),
                ..Default::default()
            },
            String::new(),
            HealOpts::default(),
        )
        .expect("status response should serialize");
        let json: serde_json::Value = serde_json::from_slice(&encoded).expect("json should deserialize");

        assert_eq!(json["summary"], "Heal status query accepted");
        assert_eq!(json["detail"], "");
        assert!(json["items"].is_null());
        assert!(json.get("delete_recovery_dry_run").is_none());
        assert!(json["truncated"].is_null());
        assert!(json["settings"].is_object());
        let start_time = json["startTime"].as_str().expect("startTime should be a string");
        OffsetDateTime::parse(start_time, &Rfc3339).expect("startTime should be RFC3339");
    }

    #[test]
    fn test_encode_heal_task_status_uses_settings_from_channel_payload() {
        let response = rustfs_heal_contracts::heal_channel::HealChannelResponse {
            request_id: "token".into(),
            success: true,
            data: Some(
                br#"{"summary":"running","settings":{"recursive":true,"dryRun":true,"remove":true,"recreate":false,"scanMode":2,"updateParity":false,"nolock":false,"readRepair":false,"pool":1,"set":2}}"#
                    .to_vec(),
            ),
            error: None,
        };
        let payload = super::heal_channel_response_status(&response).expect("channel status should decode");
        let encoded =
            encode_heal_task_status(payload, String::new(), HealOpts::default()).expect("public status should serialize");
        let json: serde_json::Value = serde_json::from_slice(&encoded).expect("public status should decode");

        assert_eq!(json["settings"]["scanMode"], 2);
        assert_eq!(json["settings"]["dryRun"], true);
        assert_eq!(json["settings"]["remove"], true);
        assert_eq!(json["settings"]["recreate"], false);
        assert_eq!(json["settings"]["updateParity"], false);
        assert_eq!(json["settings"]["recursive"], true);
        assert_eq!(json["settings"]["pool"], 1);
        assert_eq!(json["settings"]["set"], 2);
    }

    #[test]
    fn test_encode_heal_task_status_defaults_settings_for_legacy_channel_payload() {
        let response = rustfs_heal_contracts::heal_channel::HealChannelResponse {
            request_id: "token".into(),
            success: true,
            data: Some(br#"{"summary":"running"}"#.to_vec()),
            error: None,
        };
        let payload = super::heal_channel_response_status(&response).expect("legacy channel status should decode");
        let encoded =
            encode_heal_task_status(payload, String::new(), HealOpts::default()).expect("legacy public status should serialize");
        let json: serde_json::Value = serde_json::from_slice(&encoded).expect("public status should decode");

        assert_eq!(json["settings"]["scanMode"], 1);
        assert_eq!(json["settings"]["dryRun"], false);
        assert_eq!(json["settings"]["remove"], false);
    }

    #[test]
    fn test_encode_heal_task_status_reports_truncated_items() {
        let encoded = encode_heal_task_status(
            super::HealTaskStatusPayload {
                summary: "running".to_string(),
                truncated: true,
                ..Default::default()
            },
            "heal result items were truncated".to_string(),
            HealOpts::default(),
        )
        .expect("truncated status response should serialize");
        let json: serde_json::Value = serde_json::from_slice(&encoded).expect("json should deserialize");

        assert_eq!(json["truncated"], true);
    }

    #[test]
    fn test_encode_heal_task_status_preserves_progress() {
        let progress = json!({
            "objectsScanned": 7,
            "objectsHealed": 3,
            "currentObject": "bucket-a/object-a"
        });
        let encoded = encode_heal_task_status(
            super::HealTaskStatusPayload {
                summary: "running".to_string(),
                progress: Some(progress.clone()),
                ..Default::default()
            },
            String::new(),
            HealOpts::default(),
        )
        .expect("status response should serialize");
        let json: serde_json::Value = serde_json::from_slice(&encoded).expect("json should deserialize");

        assert_eq!(json["progress"], progress);
    }

    #[test]
    fn outcome_v3_admin_forwards_outcome_cursors_and_progress_without_recounting() {
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../../../../crates/madmin/tests/fixtures/heal-outcome-v3.json"))
                .expect("shared fixtures");
        for case in cases.as_array().expect("cases") {
            let expected = &case["response"];
            let mut channel_payload = case.get("remoteResponse").unwrap_or(expected).clone();
            let payload = channel_payload.as_object_mut().expect("payload");
            let next_seq = payload.remove("nextSeq").expect("cursor");
            let min_seq = payload.remove("minSeq").expect("cursor");
            payload.insert("next_seq".to_string(), next_seq);
            payload.insert("min_seq".to_string(), min_seq);
            let response = rustfs_heal_contracts::heal_channel::HealChannelResponse {
                request_id: "token".into(),
                success: true,
                data: Some(serde_json::to_vec(&channel_payload).expect("channel bytes")),
                error: None,
            };
            let payload = super::heal_channel_response_status(&response).expect("valid owner payload");
            let encoded =
                encode_heal_task_status(payload, expected["detail"].as_str().expect("detail").into(), HealOpts::default())
                    .expect("public response");
            let actual: serde_json::Value = serde_json::from_slice(&encoded).expect("public JSON");
            for key in ["summary", "detail", "outcome", "progress", "truncated", "nextSeq", "minSeq"] {
                assert_eq!(actual[key], expected[key], "{}: {key}", case["name"]);
            }
            assert_eq!(actual["progress"]["objectsHealed"], 7);
            assert_eq!(actual["outcome"]["counters"]["healed"], 0);
        }
    }

    #[test]
    fn outcome_v3_rejects_corrupt_status_without_inventing_a_terminal() {
        for data in [
            br#"{"summary":"future_state"}"#.as_slice(),
            br#"{"summary":"finished","nextSeq":9,"next_seq":8}"#.as_slice(),
            br#"{"outcome":{"execution":{"state":"completed"}}}"#.as_slice(),
            b"future_state".as_slice(),
        ] {
            let response = rustfs_heal_contracts::heal_channel::HealChannelResponse {
                request_id: "token".into(),
                success: true,
                data: Some(data.to_vec()),
                error: None,
            };
            assert!(super::heal_channel_response_status(&response).is_err());
        }
    }

    #[test]
    fn outcome_v3_admin_preserves_future_nonterminal_without_validating_success() {
        let outcome = serde_json::json!({
            "execution": {"state": "future_execution", "extension": {"value": 7}},
            "futureCounter": 9
        });
        let mut wire = serde_json::json!({"summary": "running", "outcome": outcome, "next_seq": 9, "min_seq": 4});
        let mut response = rustfs_heal_contracts::heal_channel::HealChannelResponse {
            request_id: "token".into(),
            success: true,
            data: Some(serde_json::to_vec(&wire).expect("future running wire")),
            error: None,
        };
        let payload = super::heal_channel_response_status(&response).expect("future nonterminal is opaque");
        let bytes = encode_heal_task_status(payload, String::new(), HealOpts::default()).expect("public nonterminal");
        let public: serde_json::Value = serde_json::from_slice(&bytes).expect("public JSON");
        assert_eq!(public["summary"], "running");
        assert_eq!(public["outcome"], outcome);
        assert_eq!((public["nextSeq"].as_u64(), public["minSeq"].as_u64()), (Some(9), Some(4)));
        wire["summary"] = serde_json::json!("finished");
        response.data = Some(serde_json::to_vec(&wire).expect("unprovable success wire"));
        assert!(super::heal_channel_response_status(&response).is_err());
    }

    #[test]
    fn test_build_heal_channel_request_preserves_safe_client_options() {
        let hip = HealInitParams {
            bucket: "bucket-a".to_string(),
            obj_prefix: "prefix-a".to_string(),
            force_start: true,
            hs: HealOpts {
                recursive: true,
                dry_run: true,
                remove: true,
                recreate: false,
                scan_mode: HealScanMode::Deep,
                update_parity: false,
                no_lock: true,
                read_repair: false,
                pool: Some(1),
                set: Some(2),
            },
            ..Default::default()
        };

        let request = build_heal_channel_request(&hip);

        assert_eq!(request.bucket, "bucket-a");
        assert_eq!(request.object_prefix.as_deref(), Some("prefix-a"));
        assert_eq!(request.priority, HealChannelPriority::High);
        assert_eq!(request.source, HealRequestSource::Admin);
        assert!(request.force_start);
        assert_eq!(request.pool_index, Some(1));
        assert_eq!(request.set_index, Some(2));
        assert_eq!(request.scan_mode, Some(HealScanMode::Deep));
        assert_eq!(request.remove_corrupted, Some(true));
        assert_eq!(request.recreate_missing, Some(false));
        assert_eq!(request.update_parity, Some(false));
        assert_eq!(request.recursive, Some(true));
        assert_eq!(request.dry_run, Some(true));
        assert_eq!(request.no_lock, Some(false));

        let envelope = rustfs_protos::heal_control::Envelope::start(
            request,
            rustfs_protos::heal_control::RequestMetadata::new([1; 16], 1_000, 2_000, 1),
        )
        .expect("admin heal request should encode through heal-control v2");
        let encoded =
            rustfs_protos::heal_control::encode_envelope(&envelope).expect("admin heal-control envelope should serialize");
        let decoded =
            rustfs_protos::heal_control::decode_envelope(&encoded).expect("admin heal-control envelope should deserialize");
        let (
            _,
            _,
            rustfs_protos::heal_control::ExecutableCommand::Start {
                request,
                require_new: false,
            },
        ) = decoded.into_execution().expect("admin heal start should decode")
        else {
            panic!("expected admin heal start command");
        };
        assert_eq!(request.no_lock, Some(false));
    }

    #[test]
    fn test_heal_channel_response_summary_defaults_to_running() {
        let response = rustfs_heal_contracts::heal_channel::create_heal_response("token".to_string(), true, None, None);
        assert_eq!(heal_channel_response_summary(&response), "running");

        let response = rustfs_heal_contracts::heal_channel::create_heal_response(
            "token".to_string(),
            true,
            Some(b"finished".to_vec()),
            None,
        );
        assert_eq!(heal_channel_response_summary(&response), "finished");
    }

    #[test]
    fn test_heal_channel_response_status_preserves_items() {
        let payload = serde_json::json!({
            "summary": "finished",
            "items": [{
                "resultId": 0,
                "type": "object",
                "bucket": "bucket-a",
                "object": "object-a",
                "versionId": "",
                "detail": "",
                "parityBlocks": 2,
                "dataBlocks": 2,
                "diskCount": 4,
                "setCount": 1,
                "before": { "drives": [] },
                "after": { "drives": [] },
                "objectSize": 1024
            }]
        });
        let response = rustfs_heal_contracts::heal_channel::create_heal_response(
            "token".to_string(),
            true,
            Some(serde_json::to_vec(&payload).expect("payload should serialize")),
            None,
        );

        assert_eq!(heal_channel_response_summary(&response), "finished");
        let items = heal_channel_response_items(&response);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].bucket, "bucket-a");
        assert_eq!(items[0].object, "object-a");
        assert_eq!(items[0].object_size, 1024);
    }

    #[test]
    fn test_heal_channel_response_status_preserves_progress() {
        let progress = serde_json::json!({
            "objectsScanned": 4,
            "objectsHealed": 2,
            "currentObject": "bucket-a/object-a"
        });
        let payload = serde_json::json!({
            "summary": "running",
            "items": [],
            "progress": progress
        });
        let response = rustfs_heal_contracts::heal_channel::create_heal_response(
            "token".to_string(),
            true,
            Some(serde_json::to_vec(&payload).expect("payload should serialize")),
            None,
        );

        assert_eq!(heal_channel_response_summary(&response), "running");
        assert_eq!(heal_channel_response_progress(&response), Some(progress));
    }

    #[test]
    fn test_json_response_sets_application_json_content_type() {
        let (_, headers, _) = json_response(StatusCode::OK, b"{}".to_vec()).into_parts();
        let content_type = headers.get(CONTENT_TYPE).and_then(|value| value.to_str().ok());
        assert_eq!(content_type, Some("application/json"),);
        let content_length = headers.get(CONTENT_LENGTH).and_then(|value| value.to_str().ok());
        assert_eq!(content_length, Some("2"),);
    }

    #[test]
    fn ghsa_cq6h_heal_handler_scopes_authorization_to_the_request_target() {
        let src = include_str!("heal.rs");
        let handler = src
            .split("impl Operation for HealHandler")
            .nth(1)
            .and_then(|block| block.split("if historical_marker_recovery_requested").next())
            .expect("HealHandler block must precede query handling");
        assert!(handler.contains("authenticate_heal_admin_request_with_scope(&req, scope).await?;"));
        assert!(handler.contains("AdminResourceScope::bucket_object(bucket, prefix)"));
        assert!(handler.contains("AdminResourceScope::bucket(bucket)"));

        let helper = src
            .split("fn authenticate_heal_admin_request_with_scope")
            .nth(1)
            .and_then(|block| block.split("pub(super) fn validate_heal_admin_request_with_scope").next())
            .expect("scoped heal gate must exist");
        assert!(helper.contains("validate_admin_request_with_bucket_object("));
        assert!(helper.contains("AdminRequestOrigin::with_server_context(req.envelope())"));
        assert!(helper.contains("AdminAction::HealAdminAction"));
    }
}
