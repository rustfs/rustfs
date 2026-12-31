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

use crate::admin::handlers::kms_dynamic::{current_kms_config_fingerprint, reload_persisted_kms_config};
use crate::admin::service::{
    config::{reload_dynamic_config_runtime_state, reload_runtime_config_snapshot},
    site_replication::reload_site_replication_runtime_state,
};
use crate::server::MODULE_SWITCHES_SIGNAL_SUBSYSTEM;
use crate::storage::storage_api::ecstore_tier::tier_mutation_peer::{self, TierMutationPeerState as EcTierMutationPeerState};
use crate::storage::storage_api::rpc_consumer::node_service::STORAGE_CLASS_SUB_SYS;
#[cfg(test)]
use crate::storage::storage_api::rpc_consumer::node_service::{CollectMetricsOpts, MetricType, find_local_disk_by_ref};
use crate::storage::storage_api::rpc_consumer::node_service::{
    DiskStore, ECStore, Error, KMS_SIGNAL_SUBSYSTEM, LocalPeerS3Client, PEER_REST_POOL_RELOAD_OP, PEER_REST_POOL_RELOAD_PAYLOAD,
    PEER_REST_SCANNER_RESET_YIELD_OP, PEER_REST_SCANNER_RESET_YIELD_STORE_ID, PEER_REST_SCANNER_RESET_YIELD_TOKEN,
    PEER_REST_SCANNER_RESET_YIELD_TTL_MS, PEER_RESTDRY_RUN, PEER_RESTSIGNAL, PEER_RESTSUB_SYS, POOL_RELOAD_SIGNAL_SUBSYSTEM,
    RemoteBackgroundIo, SCANNER_ACTIVITY_LEGACY_PROTOCOL_VERSION, SCANNER_ACTIVITY_PREVIOUS_PROTOCOL_VERSION,
    SCANNER_ACTIVITY_V6_PROTOCOL_VERSION, SCANNER_ACTIVITY_V7_PROTOCOL_VERSION, SCANNER_PUBLICATION_LEASE_TTL_MS,
    SCANNER_RESET_YIELD_SIGNAL_SUBSYSTEM, SERVICE_SIGNAL_REFRESH_CONFIG, SERVICE_SIGNAL_RELOAD_DYNAMIC, StorageDiskRpcExt as _,
    StorageResult, all_local_disk_path, find_local_disk_by_ref_for_rpc, reload_transition_tier_config, with_remote_background_io,
};
use crate::storage::storage_api::runtime_sources_consumer::{
    EndpointServerPools, HealTopologyFingerprintCache, ServerContextSlot, runtime_sources,
};
use crate::storage::storage_api::{
    BootstrapLocalTarget, sign_tonic_rpc_response_proof, verify_tonic_canonical_body_digest, verify_tonic_mutation_body_digest,
    verify_tonic_mutation_body_digest_reject_unsigned,
};
use bytes::Bytes;
use futures::{Stream, future::BoxFuture};
use futures_util::future::join_all;
use rmp_serde::Deserializer;
use rustfs_config::audit::{AUDIT_MQTT_SUB_SYS, AUDIT_WEBHOOK_SUB_SYS};
use rustfs_config::notify::NOTIFY_SUB_SYSTEMS;
use rustfs_config::{HEAL_SUB_SYS, SCANNER_SUB_SYS};
use rustfs_filemeta::MetacacheReader;
use rustfs_iam::store::UserType;
use rustfs_lock::LockClient;
use rustfs_madmin::health::{
    get_cpus, get_mem_info, get_os_info, get_partitions, get_proc_info, get_sys_config, get_sys_errors, get_sys_services,
};
use rustfs_madmin::net::get_net_info;
use rustfs_protos::{
    CanonicalMutationBody,
    models::{PingBody, PingBodyBuilder},
    proto_gen::node_service::{node_service_server::NodeService as Node, *},
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    future::Future,
    io::Cursor,
    pin::Pin,
    sync::{Arc, LazyLock, OnceLock},
    time::Instant,
};
use time::OffsetDateTime;
use tokio::spawn;
use tokio::sync::mpsc;
use tokio::time::{Duration, timeout};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming};
use tracing::{Instrument as _, debug, error, info, warn};
use uuid::Uuid;

#[cfg(feature = "e2e-test-hooks")]
mod e2e_rpc_delay;
pub(crate) mod heal;
mod iam_cache;
pub(crate) mod mrf;

const LOG_COMPONENT_STORAGE: &str = "storage";
const HEAL_CONTROL_FINGERPRINT_MAX_SIZE: usize = 256;
const HEAL_CONTROL_PAYLOAD_MAX_SIZE: usize = 64 * 1024;
const LOG_SUBSYSTEM_RPC: &str = "rpc";
const LOG_SUBSYSTEM_REBALANCE: &str = "rebalance";
const EVENT_RPC_REQUEST_REJECTED: &str = "rpc_request_rejected";
const EVENT_RPC_REQUEST_FAILED: &str = "rpc_request_failed";
const EVENT_RPC_RESPONSE_EMITTED: &str = "rpc_response_emitted";
const EVENT_RPC_BACKGROUND_TASK_SPAWNED: &str = "rpc_background_task_spawned";
const EVENT_RPC_BACKGROUND_TASK_FAILED: &str = "rpc_background_task_failed";
const REBALANCE_START_FLEET_PROOF_MARKER: &str = "pool activation requires a live fleet capability proof";
const REBALANCE_START_FLEET_PROOF_RETRY_BUDGET: Duration = Duration::from_secs(30);
const REBALANCE_START_FLEET_PROOF_RETRY_DELAY: Duration = Duration::from_secs(5);
const HEAL_CONTROL_REPLAY_CACHE_MAX_ENTRIES: usize = 4096;
const TIER_MUTATION_PEER_STATE_UNSPECIFIED_WIRE: i32 = 0;
const TIER_MUTATION_PEER_STATE_PREPARED_WIRE: i32 = 1;
const TIER_MUTATION_PEER_STATE_COMMITTED_WIRE: i32 = 2;
const TIER_MUTATION_PEER_STATE_ABORTED_WIRE: i32 = 3;
const TIER_MUTATION_FAILURE_CLASS_UNSPECIFIED_WIRE: i32 = 0;
const TIER_MUTATION_FAILURE_CLASS_PRE_DISPATCH_REJECTED_WIRE: i32 = 1;
const TIER_MUTATION_FAILURE_CLASS_AMBIGUOUS_WIRE: i32 = 2;

// These notifications have distinct protobuf types with the same three fields.
// Only a missing runtime sets the control-plane code, even if an operation
// returns the same error text.
macro_rules! notification_reply {
    ($response:ident, not_initialized) => {
        Response::new($response {
            success: false,
            error_info: Some("errServerNotInitialized".to_string()),
            error_code: Some(ControlPlaneErrorCode::ControlPlaneErrorNotInitialized as i32),
        })
    };
    ($response:ident, error = $error:expr) => {
        Response::new($response {
            success: false,
            error_info: Some(($error).to_string()),
            error_code: None,
        })
    };
    ($response:ident, result = $result:expr) => {
        match $result {
            Ok(()) => Response::new($response {
                success: true,
                error_info: None,
                error_code: None,
            }),
            Err(err) => notification_reply!($response, error = err),
        }
    };
}

fn signal_service_response(success: bool, error_info: Option<String>) -> Response<SignalServiceResponse> {
    Response::new(SignalServiceResponse {
        success,
        error_info,
        protocol_version: rustfs_protos::DYNAMIC_CONFIG_PROTOCOL_VERSION,
        config_fingerprint: None,
    })
}

/// Answer a KMS dynamic config signal.
///
/// A dry run doubles as the cluster fingerprint probe: it reports what this
/// node is running without touching its configuration. A real signal reloads
/// the cluster-persisted configuration first, and still answers with the
/// fingerprint of whatever it ends up running so a failed reload is visible as
/// divergence rather than only as an error string.
fn kms_dynamic_config_signal_response(dry_run: bool) -> BoxFuture<'static, Response<SignalServiceResponse>> {
    Box::pin(async move {
        let outcome = if dry_run {
            Ok(())
        } else {
            reload_persisted_kms_config().await
        };
        let fingerprint = current_kms_config_fingerprint().await;
        Response::new(SignalServiceResponse {
            success: outcome.is_ok(),
            error_info: outcome.err(),
            protocol_version: rustfs_protos::DYNAMIC_CONFIG_PROTOCOL_VERSION,
            config_fingerprint: fingerprint,
        })
    })
}

fn verify_node_mutation_body<T: CanonicalMutationBody>(request: &Request<T>, operation: &'static str) -> Result<(), Status> {
    let canonical_body = request
        .get_ref()
        .canonical_body()
        .map_err(|_| Status::invalid_argument(format!("{operation} request length cannot be represented")))?;
    verify_tonic_mutation_body_digest(request, &canonical_body)
        .map_err(|err| Status::permission_denied(format!("{operation} authentication failed: {err}")))
}

fn require_incarnation_body_digest<T>(request: &Request<T>) -> Result<(), Status> {
    if request
        .metadata()
        .get("x-rustfs-content-sha256")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| !value.is_empty() && value != "UNSIGNED-PAYLOAD")
    {
        Ok(())
    } else {
        Err(Status::permission_denied("incarnation-bound mutation requires a body-bound digest"))
    }
}

fn verify_node_signal_body<T: CanonicalMutationBody>(request: &Request<T>, operation: &'static str) -> Result<(), Status> {
    let canonical_body = request
        .get_ref()
        .canonical_body()
        .map_err(|_| Status::invalid_argument(format!("{operation} request length cannot be represented")))?;
    verify_tonic_mutation_body_digest_reject_unsigned(request, &canonical_body)
        .map_err(|err| Status::permission_denied(format!("{operation} authentication failed: {err}")))
}

fn start_decommission_failure_response(err: Error) -> StartDecommissionResponse {
    match err {
        Error::InvalidArgument(_, _, reason) => StartDecommissionResponse {
            success: false,
            error_info: Some(reason),
            error_code: Some(ControlPlaneErrorCode::ControlPlaneErrorInvalidArgument as i32),
        },
        err if crate::storage_api::capacity::is_retryable_pool_activation_error(&err) => StartDecommissionResponse {
            success: false,
            error_info: Some(err.to_string()),
            error_code: Some(ControlPlaneErrorCode::ControlPlaneErrorServiceUnavailable as i32),
        },
        err => StartDecommissionResponse {
            success: false,
            error_info: Some(err.to_string()),
            error_code: None,
        },
    }
}

fn supports_dynamic_config_rpc(sub_system: &str) -> bool {
    NOTIFY_SUB_SYSTEMS.contains(&sub_system)
        || matches!(
            sub_system,
            STORAGE_CLASS_SUB_SYS | AUDIT_WEBHOOK_SUB_SYS | AUDIT_MQTT_SUB_SYS | SCANNER_SUB_SYS | HEAL_SUB_SYS
        )
}

#[derive(Debug)]
struct HealControlReplayEntry {
    command_digest: [u8; 32],
    expires_at_unix_ms: i64,
    result: tokio::sync::Mutex<Option<Vec<u8>>>,
}

fn remove_heal_control_replay(
    replay_cache: &mut HashMap<String, Arc<HealControlReplayEntry>>,
    request_id: &str,
    replay_entry: &Arc<HealControlReplayEntry>,
) {
    if replay_cache
        .get(request_id)
        .is_some_and(|cached| Arc::ptr_eq(cached, replay_entry))
    {
        replay_cache.remove(request_id);
    }
}

static HEAL_CONTROL_REPLAY_CACHE: OnceLock<tokio::sync::Mutex<HashMap<String, Arc<HealControlReplayEntry>>>> = OnceLock::new();
static NODE_CAPABILITY_SERVER_EPOCH: LazyLock<Uuid> = LazyLock::new(Uuid::new_v4);
// v3 additionally promises the v6 tier-delete dispatch-manifest policy; v4
// promises the sticky per-target decommission capacity fence; v5 supports
// conditional transition-state repair and preserves its destination binding.
// v6 additionally understands sharded quota configuration and ledger writes,
// and preserves directory pool identities and pending segment reservations.
// v7 makes named version placement immutable, checks the target before publication,
// and preserves paged directory snapshot manifests across subsequent writes.
// v8 detaches a cancelled restore copy-back in the metadata replacement.
// Normal object operations reuse the periodic topology capability probe.
const CROSS_POOL_FENCE_SUPPORTED_VERSION: u32 = crate::storage::storage_api::NotificationSys::CROSS_POOL_FENCE_POLICY_VERSION;

fn encode_heal_capability_response(
    topology_member: &str,
    remote_version_state_probe: bool,
    recovery_export_probe: bool,
    transition_transaction_compaction_probe: bool,
) -> Result<Vec<u8>, Status> {
    if recovery_export_probe {
        rustfs_protos::encode_remote_version_state_capability(
            topology_member,
            crate::storage::storage_api::ilm_recovery_export_local_process_epoch().as_bytes(),
        )
        .map_err(|_| Status::internal("ILM recovery export capability length cannot be represented"))
    } else if remote_version_state_probe || transition_transaction_compaction_probe {
        rustfs_protos::encode_remote_version_state_capability(topology_member, NODE_CAPABILITY_SERVER_EPOCH.as_bytes())
            .map_err(|_| Status::internal("remote version state capability length cannot be represented"))
    } else {
        rustfs_protos::encode_cross_pool_fence_capability(
            CROSS_POOL_FENCE_SUPPORTED_VERSION,
            topology_member,
            NODE_CAPABILITY_SERVER_EPOCH.as_bytes(),
        )
        .map_err(|_| Status::internal("cross-pool fence capability length cannot be represented"))
    }
}

fn admit_heal_control_replay(
    replay_cache: &mut HashMap<String, Arc<HealControlReplayEntry>>,
    request_id: &str,
    command_digest: &[u8; 32],
    expires_at_unix_ms: i64,
    now_unix_ms: i64,
) -> Result<Arc<HealControlReplayEntry>, Status> {
    replay_cache.retain(|_, entry| entry.expires_at_unix_ms > now_unix_ms || Arc::strong_count(entry) > 1);
    if let Some(cached) = replay_cache.get(request_id) {
        if &cached.command_digest != command_digest {
            return Err(Status::already_exists("heal control request ID was reused with a different command"));
        }
        return Ok(Arc::clone(cached));
    }
    if replay_cache.len() >= HEAL_CONTROL_REPLAY_CACHE_MAX_ENTRIES {
        return Err(Status::resource_exhausted("heal control replay cache is full"));
    }
    let entry = Arc::new(HealControlReplayEntry {
        command_digest: *command_digest,
        expires_at_unix_ms,
        result: tokio::sync::Mutex::new(None),
    });
    replay_cache.insert(request_id.to_string(), Arc::clone(&entry));
    Ok(entry)
}

fn heal_control_now_unix_ms() -> Result<i64, Status> {
    i64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000)
        .map_err(|_| Status::internal("heal control clock is out of range"))
}

fn heal_control_remaining(expires_at_unix_ms: i64, now_unix_ms: i64) -> Result<Duration, Status> {
    let remaining_ms = expires_at_unix_ms.saturating_sub(now_unix_ms);
    let remaining_ms = u64::try_from(remaining_ms).map_err(|_| Status::deadline_exceeded("heal control request expired"))?;
    if remaining_ms == 0 {
        return Err(Status::deadline_exceeded("heal control request expired"));
    }
    Ok(Duration::from_millis(remaining_ms))
}

fn validate_admin_heal_control_start(
    request: &rustfs_heal_contracts::heal_channel::HealChannelRequest,
    endpoints: &EndpointServerPools,
) -> Result<(), Status> {
    if request.source != rustfs_heal_contracts::heal_channel::HealRequestSource::Admin {
        return Err(Status::permission_denied("heal control start source must be admin"));
    }
    if !request.heal_endpoints.is_empty() {
        return Err(Status::invalid_argument(
            "admin heal control start cannot contain automatic replacement endpoints",
        ));
    }
    heal::validate_heal_selector(endpoints, request.pool_index, request.set_index)
        .map_err(|err| Status::invalid_argument(err.to_string()))?;
    if request.bucket.is_empty() {
        if request.object_prefix.as_deref().is_some_and(|prefix| !prefix.is_empty()) {
            return Err(Status::invalid_argument("root heal control start cannot contain an object prefix"));
        }
        if request.recursive != Some(true) {
            return Err(Status::invalid_argument("root heal control start must be recursive"));
        }
        let erasure_set_target = request.pool_index.is_some();
        if request.disk.is_some() != erasure_set_target {
            return Err(Status::invalid_argument("root erasure-set heal control target is inconsistent"));
        }
        if let Some(disk) = &request.disk {
            let selector = rustfs_heal::heal::utils::normalize_set_disk_id(disk)
                .and_then(|normalized| rustfs_heal::heal::utils::parse_set_disk_id(&normalized).ok())
                .ok_or_else(|| Status::invalid_argument("invalid root erasure-set heal control target"))?;
            if (Some(selector.0), Some(selector.1)) != (request.pool_index, request.set_index) {
                return Err(Status::invalid_argument("root erasure-set heal control target is inconsistent"));
            }
        }
    } else if request.disk.is_some() {
        return Err(Status::invalid_argument(
            "bucket heal control start cannot contain an erasure-set disk target",
        ));
    }
    Ok(())
}

fn scanner_activity_response(
    namespace_generation: u64,
    topology_digest: [u8; 32],
    data_movement_active: bool,
    dirty_usage: rustfs_scanner::ScannerDirtyUsageState,
) -> ScannerActivityResponse {
    ScannerActivityResponse {
        instance_id: rustfs_scanner::scanner_activity_epoch().to_string(),
        checkpoint_instance_id: Some(rustfs_scanner::scanner_checkpoint_instance_id().to_owned()),
        namespace_generation,
        maintenance_generation: rustfs_scanner::scanner_maintenance_generation(),
        protocol_version: rustfs_scanner::SCANNER_ACTIVITY_PROTOCOL_VERSION,
        topology_digest: topology_digest.to_vec().into(),
        data_movement_active,
        response_proof: Bytes::new(),
        dirty_usage_generation: dirty_usage.generation,
        dirty_usage_pending: dirty_usage.pending,
        movement_generation: None,
        publication_blocked: None,
    }
}

fn scanner_dirty_usage_snapshot_response<'a>(
    store: &'a ECStore,
    snapshot: rustfs_scanner::ScannerDirtyUsageSnapshot,
) -> BoxFuture<'a, Result<ScannerDirtyUsageSnapshotResponse, Status>> {
    Box::pin(async move {
        if store.id.is_nil() {
            return Err(Status::failed_precondition("scanner dirty usage snapshot owner is unavailable"));
        }
        let mut buckets = Vec::with_capacity(snapshot.buckets.len());
        for bucket in snapshot.buckets {
            let bucket_incarnation = store
                .bucket_incarnation_id_from_disk(&bucket.bucket)
                .await
                .map_err(|_| Status::failed_precondition("scanner dirty usage bucket incarnation is unavailable"))?;
            if bucket_incarnation.is_nil() {
                return Err(Status::failed_precondition("scanner dirty usage bucket incarnation is unavailable"));
            }
            buckets.push(ScannerDirtyUsageBucket {
                bucket: bucket.bucket,
                generation: bucket.generation,
                bucket_incarnation: bucket_incarnation.as_bytes().to_vec().into(),
            });
        }
        Ok(ScannerDirtyUsageSnapshotResponse {
            instance_id: rustfs_scanner::scanner_activity_epoch().to_string(),
            generation: snapshot.generation,
            pending_bucket_count: snapshot.pending_bucket_count,
            protocol_version: rustfs_scanner::SCANNER_DIRTY_USAGE_SNAPSHOT_PROTOCOL_VERSION,
            complete: snapshot.complete,
            buckets,
            response_proof: Bytes::new(),
            owner_id: store.id.to_string(),
        })
    })
}

fn scanner_activity_response_v7(
    namespace_generation: u64,
    topology_digest: [u8; 32],
    data_movement_active: bool,
    dirty_usage: rustfs_scanner::ScannerDirtyUsageState,
    movement_generation: u64,
    publication_blocked: bool,
) -> ScannerActivityResponse {
    let mut response = scanner_activity_response(namespace_generation, topology_digest, data_movement_active, dirty_usage);
    response.protocol_version = SCANNER_ACTIVITY_V7_PROTOCOL_VERSION;
    response.checkpoint_instance_id = None;
    response.movement_generation = Some(movement_generation);
    response.publication_blocked = Some(publication_blocked);
    response
}

fn scanner_activity_response_v8(
    namespace_generation: u64,
    topology_digest: [u8; 32],
    data_movement_active: bool,
    dirty_usage: rustfs_scanner::ScannerDirtyUsageState,
    movement_generation: u64,
    publication_blocked: bool,
) -> ScannerActivityResponse {
    let mut response = scanner_activity_response_v7(
        namespace_generation,
        topology_digest,
        data_movement_active,
        dirty_usage,
        movement_generation,
        publication_blocked,
    );
    response.protocol_version = rustfs_scanner::SCANNER_ACTIVITY_PROTOCOL_VERSION;
    response.checkpoint_instance_id = Some(rustfs_scanner::scanner_checkpoint_instance_id().to_owned());
    response
}

fn previous_scanner_activity_response(
    namespace_generation: u64,
    topology_digest: [u8; 32],
    data_movement_active: bool,
) -> ScannerActivityResponse {
    ScannerActivityResponse {
        checkpoint_instance_id: None,
        instance_id: rustfs_scanner::scanner_activity_epoch().to_string(),
        namespace_generation,
        maintenance_generation: rustfs_scanner::scanner_maintenance_generation(),
        protocol_version: SCANNER_ACTIVITY_PREVIOUS_PROTOCOL_VERSION,
        topology_digest: topology_digest.to_vec().into(),
        data_movement_active,
        response_proof: Bytes::new(),
        dirty_usage_generation: 0,
        dirty_usage_pending: false,
        movement_generation: None,
        publication_blocked: None,
    }
}

fn legacy_scanner_activity_response(namespace_generation: u64) -> ScannerActivityResponse {
    ScannerActivityResponse {
        checkpoint_instance_id: None,
        instance_id: rustfs_scanner::scanner_activity_epoch().to_string(),
        namespace_generation,
        maintenance_generation: rustfs_scanner::scanner_maintenance_generation(),
        protocol_version: SCANNER_ACTIVITY_LEGACY_PROTOCOL_VERSION,
        topology_digest: Bytes::new(),
        data_movement_active: false,
        response_proof: Bytes::new(),
        dirty_usage_generation: 0,
        dirty_usage_pending: false,
        movement_generation: None,
        publication_blocked: None,
    }
}

fn v6_scanner_activity_response(
    namespace_generation: u64,
    topology_digest: [u8; 32],
    data_movement_active: bool,
    dirty_usage: rustfs_scanner::ScannerDirtyUsageState,
) -> ScannerActivityResponse {
    ScannerActivityResponse {
        checkpoint_instance_id: None,
        instance_id: rustfs_scanner::scanner_activity_epoch().to_string(),
        namespace_generation,
        maintenance_generation: rustfs_scanner::scanner_maintenance_generation(),
        protocol_version: SCANNER_ACTIVITY_V6_PROTOCOL_VERSION,
        topology_digest: topology_digest.to_vec().into(),
        data_movement_active,
        response_proof: Bytes::new(),
        dirty_usage_generation: dirty_usage.generation,
        dirty_usage_pending: dirty_usage.pending,
        movement_generation: None,
        publication_blocked: None,
    }
}

macro_rules! log_load_rebalance_meta_rejected {
    ($reason:expr, $start_rebalance:expr) => {
        warn!(
            event = EVENT_RPC_REQUEST_REJECTED,
            component = LOG_COMPONENT_STORAGE,
            subsystem = LOG_SUBSYSTEM_REBALANCE,
            operation = "load_rebalance_meta",
            result = "rejected",
            reason = $reason,
            start_rebalance = $start_rebalance,
            "node rpc request rejected"
        );
    };
}

macro_rules! log_load_rebalance_meta_failed {
    ($reason:expr, $start_rebalance:expr, $err:expr) => {
        error!(
            event = EVENT_RPC_REQUEST_FAILED,
            component = LOG_COMPONENT_STORAGE,
            subsystem = LOG_SUBSYSTEM_REBALANCE,
            operation = "load_rebalance_meta",
            result = "failed",
            reason = $reason,
            start_rebalance = $start_rebalance,
            error = %$err,
            "node rpc request failed"
        );
    };
}

macro_rules! log_load_rebalance_meta_response_emitted {
    ($start_rebalance:expr) => {
        info!(
            event = EVENT_RPC_RESPONSE_EMITTED,
            component = LOG_COMPONENT_STORAGE,
            subsystem = LOG_SUBSYSTEM_REBALANCE,
            operation = "load_rebalance_meta",
            result = "success",
            start_rebalance = $start_rebalance,
            "node rpc response emitted"
        );
    };
}

macro_rules! log_background_rebalance_task_spawned {
    ($start_rebalance:expr) => {
        info!(
            event = EVENT_RPC_BACKGROUND_TASK_SPAWNED,
            component = LOG_COMPONENT_STORAGE,
            subsystem = LOG_SUBSYSTEM_REBALANCE,
            operation = "start_rebalance",
            state = "spawned",
            start_rebalance = $start_rebalance,
            "node rpc background task spawned"
        );
    };
}

type ResponseStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

fn unimplemented_rpc(method: &str) -> Status {
    Status::unimplemented(format!("{method} is not implemented"))
}

fn background_rebalance_start_error_message(result: StorageResult<()>) -> Option<String> {
    result.err().map(|err| format!("start_rebalance failed: {err}"))
}

fn is_rebalance_start_fleet_proof_retryable(err: &Error) -> bool {
    crate::storage::storage_api::ecstore_capacity::is_pool_activation_fleet_proof_error(err)
        && err.to_string().contains(REBALANCE_START_FLEET_PROOF_MARKER)
}

fn retry_rebalance_start_fleet_proof<'a, F, Fut>(mut operation: F) -> BoxFuture<'a, StorageResult<()>>
where
    F: FnMut() -> Fut + Send + 'a,
    Fut: Future<Output = StorageResult<()>> + Send + 'a,
{
    Box::pin(async move {
        let deadline = Instant::now() + REBALANCE_START_FLEET_PROOF_RETRY_BUDGET;
        let mut attempt = 1_u32;

        loop {
            match operation().await {
                Ok(()) => return Ok(()),
                Err(err) if is_rebalance_start_fleet_proof_retryable(&err) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(err);
                    }
                    let delay = REBALANCE_START_FLEET_PROOF_RETRY_DELAY.min(deadline.saturating_duration_since(now));
                    warn!(
                        event = EVENT_RPC_BACKGROUND_TASK_FAILED,
                        component = LOG_COMPONENT_STORAGE,
                        subsystem = LOG_SUBSYSTEM_REBALANCE,
                        operation = "start_rebalance",
                        state = "fleet_proof_retry_scheduled",
                        result = "retrying",
                        attempt,
                        retry_delay_ms = delay.as_millis(),
                        error = %err,
                        "node rpc background task retry"
                    );
                    tokio::time::sleep(delay).await;
                    attempt = attempt.saturating_add(1);
                }
                Err(err) => return Err(err),
            }
        }
    })
}

fn stop_rebalance_response(result: StorageResult<()>) -> StopRebalanceResponse {
    match result {
        Ok(_) => StopRebalanceResponse {
            error_code: None,
            success: true,
            error_info: None,
        },
        Err(err) => StopRebalanceResponse {
            error_code: None,
            success: false,
            error_info: Some(err.to_string()),
        },
    }
}

fn ensure_rpc_decommission_local_leader(store: &ECStore, idx: usize) -> StorageResult<()> {
    let endpoints = store.endpoints();
    let endpoint = endpoints
        .as_ref()
        .get(idx)
        .and_then(|pool| pool.endpoints.as_ref().first())
        .ok_or_else(|| Error::other(format!("invalid decommission pool index {idx} for {} pools", endpoints.as_ref().len())))?;

    if !endpoint.is_local {
        return Err(Error::other(format!(
            "decommission for pool {idx} must run on the pool first endpoint {endpoint}"
        )));
    }

    Ok(())
}

mod bucket;
mod disk;
mod engine;
mod event;
mod health;
mod lock;
mod metrics;
mod read_version_stream;
mod rename_stream;
pub(crate) use rename_stream::RenameStreamPeer;

pub struct NodeService {
    local_peer: LocalPeerS3Client,
    context: Option<Arc<runtime_sources::AppContext>>,
    server_ctx: Option<Arc<ServerContextSlot>>,
    quota_topology_cache: std::sync::Mutex<Option<QuotaTopologyCacheEntry>>,
    #[cfg(test)]
    quota_topology_computations: std::sync::atomic::AtomicUsize,
}

struct QuotaTopologyCacheEntry {
    store: std::sync::Weak<ECStore>,
    fingerprint: String,
}

#[derive(Clone)]
enum LocalMutationTarget {
    Ready(Arc<ECStore>),
    Bootstrap(BootstrapLocalTarget),
    Unbound,
}

#[cfg(feature = "e2e-test-hooks")]
pub(crate) mod rename_target_capture_test_hook {
    use super::LocalMutationTarget;
    use rustfs_protos::proto_gen::node_service::RenameDataRequest;
    use std::sync::{LazyLock, Mutex};
    use tokio::sync::oneshot;
    use uuid::Uuid;

    struct Hook {
        id: Uuid,
        disk: String,
        volume: String,
        path: String,
        captured: oneshot::Sender<bool>,
        release: oneshot::Receiver<()>,
    }

    static HOOK: LazyLock<Mutex<Option<Hook>>> = LazyLock::new(|| Mutex::new(None));

    /// One exact signed rename paused after its listener target was captured.
    /// Dropping the handle removes an unused hook and releases an entered one.
    pub struct RenameTargetCapturePause {
        id: Uuid,
        captured: oneshot::Receiver<bool>,
        release: Option<oneshot::Sender<()>>,
    }

    impl RenameTargetCapturePause {
        pub fn wait_until_captured<'a>(&'a mut self) -> super::BoxFuture<'a, bool> {
            Box::pin(async move {
                (&mut self.captured)
                    .await
                    .expect("matching rename must report its actual captured target")
            })
        }
    }

    impl Drop for RenameTargetCapturePause {
        fn drop(&mut self) {
            let unused = HOOK
                .lock()
                .expect("rename capture hook lock")
                .take_if(|hook| hook.id == self.id);
            drop(unused);
            if let Some(release) = self.release.take() {
                let _ = release.send(());
            }
        }
    }

    pub fn pause_rename_after_target_capture(disk: &str, volume: &str, path: &str) -> RenameTargetCapturePause {
        let id = Uuid::new_v4();
        let (captured_tx, captured) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        let mut active = HOOK.lock().expect("rename capture hook lock");
        if active.is_some() {
            drop(active);
            panic!("only one rename capture hook may be active");
        }
        *active = Some(Hook {
            id,
            disk: disk.to_owned(),
            volume: volume.to_owned(),
            path: path.to_owned(),
            captured: captured_tx,
            release: release_rx,
        });
        RenameTargetCapturePause {
            id,
            captured,
            release: Some(release),
        }
    }

    pub(super) fn wait<'a>(target: &'a LocalMutationTarget, request: &'a RenameDataRequest) -> super::BoxFuture<'a, ()> {
        Box::pin(async move {
            let hook = {
                let mut active = HOOK.lock().expect("rename capture hook lock");
                active.take_if(|hook| {
                    hook.disk == request.disk && hook.volume == request.dst_volume && hook.path == request.dst_path
                })
            };
            if let Some(hook) = hook {
                let _ = hook.captured.send(matches!(target, LocalMutationTarget::Bootstrap(_)));
                let _ = hook.release.await;
            }
        })
    }
}

impl std::fmt::Debug for NodeService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeService")
            .field("local_peer", &self.local_peer)
            .field("context_present", &self.context.is_some())
            .finish()
    }
}

#[cfg(test)]
pub(crate) fn make_scanner_control_server() -> scanner_control_service_server::ScannerControlServiceServer<NodeService> {
    let limit = rustfs_protos::scoped_dirty_usage::SCOPED_DIRTY_USAGE_MAX_REQUEST_BYTES as usize;
    scanner_control_service_server::ScannerControlServiceServer::new(make_server())
        .max_decoding_message_size(limit)
        .max_encoding_message_size(limit)
}

pub(crate) fn make_scanner_control_server_for_slot(
    server_ctx: Arc<ServerContextSlot>,
) -> scanner_control_service_server::ScannerControlServiceServer<NodeService> {
    let limit = rustfs_protos::scoped_dirty_usage::SCOPED_DIRTY_USAGE_MAX_REQUEST_BYTES as usize;
    scanner_control_service_server::ScannerControlServiceServer::new(make_server_for_slot(server_ctx))
        .max_decoding_message_size(limit)
        .max_encoding_message_size(limit)
}

pub fn make_server() -> NodeService {
    let context = runtime_sources::current_app_context();
    make_server_for_context(context)
}

pub fn make_server_for_context(context: Option<Arc<runtime_sources::AppContext>>) -> NodeService {
    let local_peer = LocalPeerS3Client::new(None, None);
    NodeService {
        local_peer,
        context,
        server_ctx: None,
        quota_topology_cache: std::sync::Mutex::new(None),
        #[cfg(test)]
        quota_topology_computations: std::sync::atomic::AtomicUsize::new(0),
    }
}

pub(crate) fn make_server_for_slot(server_ctx: Arc<ServerContextSlot>) -> NodeService {
    // Do not pin the boot AppContext in `self.context`; resolve dynamically
    // through `server_ctx` (or `current_app_context`) on every RPC so retired
    // ECStore generations are released immediately after hot-reload.
    let mut service = make_server_for_context(None);
    service.server_ctx = Some(server_ctx);
    service
}

#[derive(Clone, Debug, Default)]
pub struct HealControlRpcService {
    #[cfg(test)]
    endpoint_pools: Option<EndpointServerPools>,
    topology_fingerprint: Arc<HealTopologyFingerprintCache>,
    #[cfg(test)]
    endpoint_pools_source: Option<Arc<tokio::sync::RwLock<Option<EndpointServerPools>>>>,
}

pub fn make_heal_control_server() -> HealControlRpcService {
    make_heal_control_server_with_cache(Arc::new(HealTopologyFingerprintCache::new()))
}

pub(crate) fn make_heal_control_server_with_cache(
    topology_fingerprint: Arc<HealTopologyFingerprintCache>,
) -> HealControlRpcService {
    HealControlRpcService {
        topology_fingerprint,
        #[cfg(test)]
        endpoint_pools: None,
        #[cfg(test)]
        endpoint_pools_source: None,
    }
}

#[cfg(test)]
pub(crate) fn make_heal_control_server_for_source()
-> (HealControlRpcService, Arc<tokio::sync::RwLock<Option<EndpointServerPools>>>) {
    let source = Arc::new(tokio::sync::RwLock::new(None));
    (
        HealControlRpcService {
            endpoint_pools: None,
            topology_fingerprint: Arc::new(HealTopologyFingerprintCache::new()),
            endpoint_pools_source: Some(Arc::clone(&source)),
        },
        source,
    )
}

impl HealControlRpcService {
    fn capability_fingerprint<'a>(&'a self) -> BoxFuture<'a, Result<String, Status>> {
        Box::pin(async move {
            if let Some(fingerprint) = self.topology_fingerprint.get() {
                return Ok(fingerprint);
            }

            #[cfg(test)]
            {
                let endpoint_pools = self
                    .endpoint_pools()
                    .await
                    .ok_or_else(|| Status::failed_precondition("heal control topology is not initialized"))?;
                let fingerprint = tokio::task::spawn_blocking(move || heal::heal_topology_fingerprint(&endpoint_pools))
                    .await
                    .map_err(|_| Status::internal("heal control topology calculation failed"))?
                    .map_err(|_| Status::failed_precondition("heal control topology is invalid"))?;
                let _ = self.topology_fingerprint.set(fingerprint.clone());
                Ok(self.topology_fingerprint.get().unwrap_or(fingerprint))
            }

            #[cfg(not(test))]
            Err(Status::failed_precondition("heal control topology is not initialized"))
        })
    }

    fn endpoint_pools<'a>(&'a self) -> BoxFuture<'a, Option<EndpointServerPools>> {
        Box::pin(async move {
            #[cfg(test)]
            if let Some(source) = self.endpoint_pools_source.as_ref() {
                return source.read().await.clone();
            }
            #[cfg(test)]
            if self.endpoint_pools.is_some() {
                return self.endpoint_pools.clone();
            }
            let context = runtime_sources::current_app_context()?;
            context.endpoints().handle()
        })
    }
}

pub(crate) fn initialize_heal_topology_fingerprint(
    cache: Arc<HealTopologyFingerprintCache>,
    endpoint_pools: EndpointServerPools,
) -> BoxFuture<'static, Result<(), String>> {
    initialize_heal_topology_fingerprint_with_probe(
        cache,
        endpoint_pools,
        crate::storage::storage_api::start_remote_version_state_fleet_probe,
    )
}

/// Compute the heal-control topology fingerprint without mutating live caches,
/// allowing staged topology hot-reloads to swap caches atomically at cutover.
pub(crate) fn compute_heal_topology_fingerprint(
    endpoint_pools: EndpointServerPools,
) -> BoxFuture<'static, Result<String, String>> {
    Box::pin(async move {
        tokio::task::spawn_blocking(move || heal::heal_topology_fingerprint(&endpoint_pools))
            .await
            .map_err(|_| "heal control topology calculation task failed".to_string())?
    })
}

/// Recompute and atomically replace the server's cached heal-control topology
/// fingerprint during a live zero-downtime topology reload.
#[allow(dead_code)]
pub(crate) fn refresh_heal_topology_fingerprint(
    cache: Arc<HealTopologyFingerprintCache>,
    endpoint_pools: EndpointServerPools,
) -> BoxFuture<'static, Result<String, String>> {
    Box::pin(async move {
        let fingerprint = compute_heal_topology_fingerprint(endpoint_pools).await?;
        cache.replace(fingerprint.clone());
        Ok(fingerprint)
    })
}

fn initialize_heal_topology_fingerprint_with_probe(
    cache: Arc<HealTopologyFingerprintCache>,
    endpoint_pools: EndpointServerPools,
    start_probe: impl FnOnce(String) + Send + 'static,
) -> BoxFuture<'static, Result<(), String>> {
    Box::pin(async move {
        if cache.is_initialized() {
            return Ok(());
        }
        let fingerprint = tokio::task::spawn_blocking(move || heal::heal_topology_fingerprint(&endpoint_pools))
            .await
            .map_err(|_| "heal control topology calculation task failed".to_string())??;
        let _ = cache.set(fingerprint.clone());
        start_probe(fingerprint);
        Ok(())
    })
}

pub(crate) fn execute_heal_control_envelope<'a>(
    envelope: rustfs_protos::heal_control::Envelope,
    expected_coordinator_epoch: u64,
    endpoints: &'a EndpointServerPools,
) -> BoxFuture<'a, Result<Vec<u8>, Status>> {
    execute_heal_control_envelope_with_manager(envelope, expected_coordinator_epoch, None, endpoints)
}

fn execute_heal_control_envelope_with_manager<'a>(
    envelope: rustfs_protos::heal_control::Envelope,
    expected_coordinator_epoch: u64,
    manager: Option<Arc<rustfs_heal::HealManager>>,
    endpoints: &'a EndpointServerPools,
) -> BoxFuture<'a, Result<Vec<u8>, Status>> {
    Box::pin(async move {
        let now = heal_control_now_unix_ms()?;
        envelope
            .validate_execution(now, expected_coordinator_epoch)
            .map_err(Status::failed_precondition)?;
        let expires_at_unix_ms = envelope.expires_at_unix_ms();
        let canonical_envelope = rustfs_protos::heal_control::encode_envelope(&envelope).map_err(Status::invalid_argument)?;
        let command_digest = Sha256::digest(&canonical_envelope).into();
        let (request_id, coordinator_epoch, command) = envelope.into_execution().map_err(Status::invalid_argument)?;

        // Reject invalid targets before replay admission or forceStart can mutate
        // task ownership. Both local and forwarded starts use this boundary.
        if let rustfs_protos::heal_control::ExecutableCommand::Start { request, .. } = &command {
            validate_admin_heal_control_start(request, endpoints)?;
        }

        let replay_cache = HEAL_CONTROL_REPLAY_CACHE.get_or_init(|| tokio::sync::Mutex::new(HashMap::new()));
        let replay_entry = {
            let mut replay_cache = timeout(heal_control_remaining(expires_at_unix_ms, now)?, replay_cache.lock())
                .await
                .map_err(|_| Status::deadline_exceeded("heal control request expired while awaiting replay admission"))?;
            admit_heal_control_replay(&mut replay_cache, &request_id, &command_digest, expires_at_unix_ms, now)?
        };
        let mut replay_result = timeout(heal_control_remaining(expires_at_unix_ms, now)?, replay_entry.result.lock())
            .await
            .map_err(|_| Status::deadline_exceeded("heal control request expired while awaiting matching execution"))?;
        let now = heal_control_now_unix_ms()?;
        if expires_at_unix_ms <= now {
            return Err(Status::deadline_exceeded("heal control request expired before execution"));
        }
        if let Some(cached) = replay_result.as_ref() {
            return Ok(cached.clone());
        }

        let retain_completed_result = !matches!(&command, rustfs_protos::heal_control::ExecutableCommand::Query { .. });

        let manager = manager
            .or_else(|| rustfs_heal::get_heal_manager().cloned())
            .ok_or_else(|| Status::failed_precondition("heal manager is not initialized"))?;
        let processor = rustfs_heal::HealChannelProcessor::new(manager.clone());
        let remaining = heal_control_remaining(expires_at_unix_ms, now)?;
        let outcome = match command {
            rustfs_protos::heal_control::ExecutableCommand::Start { request, require_new } => {
                let receipt = timeout(remaining, processor.execute_start_with_admission(request, require_new))
                    .await
                    .map_err(|_| Status::deadline_exceeded("heal control start expired before admission"))?
                    .map_err(|_| Status::internal("heal control start admission failed"))?;
                rustfs_protos::heal_control::Outcome::Start {
                    task_id: receipt.task_id,
                    admission: receipt.result.into(),
                }
            }
            rustfs_protos::heal_control::ExecutableCommand::Query {
                heal_path,
                client_token,
                since_seq,
            } => {
                let response = timeout(remaining, processor.execute_query_request_since(heal_path, client_token, since_seq))
                    .await
                    .map_err(|_| Status::deadline_exceeded("heal control query expired before execution"))?
                    .map_err(|_| Status::internal("heal control query failed"))?;
                rustfs_protos::heal_control::Outcome::Channel {
                    success: response.success,
                    data: response.data,
                    error: response.error,
                }
            }
            rustfs_protos::heal_control::ExecutableCommand::Cancel { heal_path, client_token } => {
                let response = timeout(remaining, processor.execute_cancel_request(heal_path, client_token))
                    .await
                    .map_err(|_| Status::deadline_exceeded("heal control cancel expired before execution"))?
                    .map_err(|_| Status::internal("heal control cancel failed"))?;
                rustfs_protos::heal_control::Outcome::Channel {
                    success: response.success,
                    data: response.data,
                    error: response.error,
                }
            }
        };
        let result = rustfs_protos::heal_control::ResultEnvelope::new(request_id.clone(), coordinator_epoch, outcome)
            .and_then(|result| rustfs_protos::heal_control::encode_result(&result))
            .map_err(Status::internal)?;
        *replay_result = Some(result.clone());
        if !retain_completed_result {
            let mut replay_cache = replay_cache.lock().await;
            remove_heal_control_replay(&mut replay_cache, &request_id, &replay_entry);
        }
        Ok(result)
    })
}

#[derive(Clone, Default)]
pub struct TierMutationControlRpcService {
    context: Option<Arc<runtime_sources::AppContext>>,
    server_ctx: Option<Arc<ServerContextSlot>>,
}

impl std::fmt::Debug for TierMutationControlRpcService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TierMutationControlRpcService")
            .field("context_present", &(self.context.is_some() || self.server_ctx.is_some()))
            .finish()
    }
}

pub fn make_tier_mutation_control_server() -> TierMutationControlRpcService {
    TierMutationControlRpcService {
        context: runtime_sources::current_app_context(),
        server_ctx: None,
    }
}

pub(crate) fn make_tier_mutation_control_server_for_slot(server_ctx: Arc<ServerContextSlot>) -> TierMutationControlRpcService {
    TierMutationControlRpcService {
        context: None,
        server_ctx: Some(server_ctx),
    }
}

#[cfg(test)]
pub(crate) fn make_tier_mutation_control_server_for_context(
    context: Option<Arc<runtime_sources::AppContext>>,
) -> TierMutationControlRpcService {
    TierMutationControlRpcService {
        context,
        server_ctx: None,
    }
}

impl TierMutationControlRpcService {
    fn resolve_object_store(&self) -> Option<Arc<ECStore>> {
        if let Some(slot) = self.server_ctx.as_ref() {
            let store = slot.installed_object_store();
            if store.is_some() || slot.bootstrap_target().is_some() {
                return store;
            }
        }
        let context = self
            .server_ctx
            .as_ref()
            .and_then(|slot| slot.app_context())
            .or_else(|| self.context.clone())
            .or_else(runtime_sources::current_app_context);
        runtime_sources::current_object_store_handle_for_context(context.as_deref())
    }

    fn execute_tier_mutation<'a>(
        &'a self,
        request: &'a Request<()>,
        version: u32,
        phase: rustfs_protos::TierMutationRpcPhase,
        mutation_id: &'a str,
        canonical_payload: &'a Bytes,
        owner_lock_challenge: Option<Uuid>,
    ) -> BoxFuture<'a, Result<Response<TierMutationControlResponse>, Status>> {
        Box::pin(async move {
            validate_tier_mutation_payload_size(phase, canonical_payload.len())?;
            let mutation_id = parse_tier_mutation_id(mutation_id)?;
            let body = rustfs_protos::canonical_tier_mutation_rpc_body(version, phase, mutation_id, canonical_payload)
                .map_err(|_| Status::invalid_argument("tier mutation request length cannot be represented"))?;
            verify_tonic_canonical_body_digest(request, &body)
                .map_err(|err| Status::permission_denied(format!("tier mutation authentication failed: {err}")))?;
            if !tier_mutation_protocol_version_is_supported(version) {
                return Err(Status::failed_precondition(format!(
                    "unsupported tier mutation peer protocol version: {version}"
                )));
            }
            let (outcome, owner_lock_member) = if let Some(store) = self.resolve_object_store() {
                let outcome = tier_mutation_peer::handle_tier_mutation_peer_request(
                    Arc::clone(&store),
                    version,
                    phase,
                    mutation_id,
                    canonical_payload,
                )
                .await;
                let owner_lock_member = if version == rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION
                    && phase == rustfs_protos::TierMutationRpcPhase::Prepare
                    && owner_lock_challenge.is_some()
                    && outcome
                        .as_ref()
                        .is_ok_and(|result| result.state == EcTierMutationPeerState::Prepared)
                    && !rustfs_lock::get_global_lock_manager().is_disabled()
                {
                    store
                        .instance_endpoint_snapshot()
                        .map(|endpoints| endpoints.peers().1)
                        .filter(|member| !member.is_empty())
                } else {
                    None
                };
                (Some(outcome), owner_lock_member)
            } else if phase == rustfs_protos::TierMutationRpcPhase::Commit
                && let Some(target) = self.server_ctx.as_ref().and_then(|slot| slot.bootstrap_target())
            {
                (
                    target
                        .replay_tier_commit_at_startup(version, mutation_id, canonical_payload)
                        .await,
                    None,
                )
            } else {
                (None, None)
            };

            match outcome {
                Some(Ok(outcome)) => tier_mutation_control_response(TierMutationControlResponseInput {
                    version,
                    phase,
                    mutation_id,
                    canonical_payload,
                    success: true,
                    state: tier_mutation_peer_state_to_proto_wire(outcome.state),
                    applied: outcome.applied,
                    error_info: None,
                    failure_class: TIER_MUTATION_FAILURE_CLASS_UNSPECIFIED_WIRE,
                    owner_lock_claim: owner_lock_member.as_deref().zip(owner_lock_challenge),
                }),
                Some(Err(err)) => tier_mutation_control_response(TierMutationControlResponseInput {
                    version,
                    phase,
                    mutation_id,
                    canonical_payload,
                    success: false,
                    state: TIER_MUTATION_PEER_STATE_UNSPECIFIED_WIRE,
                    applied: false,
                    error_info: Some(bounded_tier_mutation_error_info(err.to_string())),
                    owner_lock_claim: None,
                    failure_class: if version == rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION {
                        TIER_MUTATION_FAILURE_CLASS_AMBIGUOUS_WIRE
                    } else {
                        TIER_MUTATION_FAILURE_CLASS_UNSPECIFIED_WIRE
                    },
                }),
                None if version == rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION => {
                    tier_mutation_control_response(TierMutationControlResponseInput {
                        version,
                        phase,
                        mutation_id,
                        canonical_payload,
                        success: false,
                        state: TIER_MUTATION_PEER_STATE_UNSPECIFIED_WIRE,
                        applied: false,
                        error_info: Some("tier mutation object store is not initialized".to_string()),
                        failure_class: TIER_MUTATION_FAILURE_CLASS_PRE_DISPATCH_REJECTED_WIRE,
                        owner_lock_claim: None,
                    })
                }
                None => Err(Status::failed_precondition("tier mutation object store is not initialized")),
            }
        })
    }
}

#[tonic::async_trait]
impl tier_mutation_control_service_server::TierMutationControlService for TierMutationControlRpcService {
    async fn prepare_tier_mutation(
        &self,
        request: Request<TierMutationPrepareRequest>,
    ) -> Result<Response<TierMutationControlResponse>, Status> {
        let (metadata, extensions, inner) = request.into_parts();
        let request = Request::from_parts(metadata, extensions, ());
        self.execute_tier_mutation(
            &request,
            inner.version,
            rustfs_protos::TierMutationRpcPhase::Prepare,
            &inner.mutation_id,
            &inner.canonical_payload,
            Uuid::from_slice(&inner.owner_lock_challenge).ok().filter(|id| !id.is_nil()),
        )
        .await
    }

    async fn commit_tier_mutation(
        &self,
        request: Request<TierMutationCommitRequest>,
    ) -> Result<Response<TierMutationControlResponse>, Status> {
        let (metadata, extensions, inner) = request.into_parts();
        let request = Request::from_parts(metadata, extensions, ());
        self.execute_tier_mutation(
            &request,
            inner.version,
            rustfs_protos::TierMutationRpcPhase::Commit,
            &inner.mutation_id,
            &inner.canonical_payload,
            None,
        )
        .await
    }

    async fn abort_tier_mutation(
        &self,
        request: Request<TierMutationAbortRequest>,
    ) -> Result<Response<TierMutationControlResponse>, Status> {
        let (metadata, extensions, inner) = request.into_parts();
        let request = Request::from_parts(metadata, extensions, ());
        self.execute_tier_mutation(
            &request,
            inner.version,
            rustfs_protos::TierMutationRpcPhase::Abort,
            &inner.mutation_id,
            &inner.canonical_payload,
            None,
        )
        .await
    }
}

fn parse_tier_mutation_id(mutation_id: &str) -> Result<Uuid, Status> {
    let parsed = Uuid::parse_str(mutation_id).map_err(|_| Status::invalid_argument("tier mutation id is invalid"))?;
    if parsed.to_string() != mutation_id {
        return Err(Status::invalid_argument("tier mutation id is not canonical"));
    }
    Ok(parsed)
}

fn tier_mutation_protocol_version_is_supported(version: u32) -> bool {
    matches!(
        version,
        rustfs_protos::TIER_MUTATION_RPC_PREVIOUS_PROTOCOL_VERSION | rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION
    )
}

fn bounded_tier_mutation_error_info(mut error_info: String) -> String {
    let limit = rustfs_protos::TIER_MUTATION_RPC_MAX_ERROR_INFO_SIZE;
    if error_info.len() <= limit {
        return error_info;
    }
    let mut boundary = limit;
    while !error_info.is_char_boundary(boundary) {
        boundary -= 1;
    }
    error_info.truncate(boundary);
    error_info
}

fn validate_tier_mutation_payload_size(phase: rustfs_protos::TierMutationRpcPhase, payload_len: usize) -> Result<(), Status> {
    let limit = match phase {
        rustfs_protos::TierMutationRpcPhase::Prepare => rustfs_protos::TIER_MUTATION_RPC_MAX_PREPARE_PAYLOAD_SIZE,
        rustfs_protos::TierMutationRpcPhase::Commit => rustfs_protos::TIER_MUTATION_RPC_MAX_COMMIT_PAYLOAD_SIZE,
        rustfs_protos::TierMutationRpcPhase::Abort => {
            if payload_len == 0 {
                return Err(Status::invalid_argument("tier mutation abort payload is empty"));
            }
            rustfs_protos::TIER_MUTATION_RPC_MAX_ABORT_PAYLOAD_SIZE
        }
        _ => return Err(Status::invalid_argument("tier mutation rpc phase is unsupported")),
    };
    if payload_len > limit {
        return Err(Status::invalid_argument("tier mutation payload exceeds size limit"));
    }
    Ok(())
}

struct TierMutationControlResponseInput<'a> {
    version: u32,
    phase: rustfs_protos::TierMutationRpcPhase,
    mutation_id: Uuid,
    canonical_payload: &'a [u8],
    success: bool,
    state: i32,
    applied: bool,
    error_info: Option<String>,
    failure_class: i32,
    owner_lock_claim: Option<(&'a str, Uuid)>,
}

fn tier_mutation_control_response(
    input: TierMutationControlResponseInput<'_>,
) -> Result<Response<TierMutationControlResponse>, Status> {
    let canonical_response =
        rustfs_protos::canonical_tier_mutation_rpc_response_body(rustfs_protos::TierMutationRpcResponseProofInput {
            version: input.version,
            phase: input.phase,
            mutation_id: input.mutation_id,
            canonical_payload: input.canonical_payload,
            success: input.success,
            state: input.state,
            applied: input.applied,
            error_info: input.error_info.as_deref(),
            failure_class: input.failure_class,
        })
        .map_err(|_| Status::internal("tier mutation response length cannot be represented"))?;
    let response_proof = sign_tonic_rpc_response_proof(&canonical_response)
        .map_err(|_| Status::internal("tier mutation response proof is unavailable"))?;
    let (owner_lock_epoch, owner_lock_proof) = input
        .owner_lock_claim
        .and_then(|(member, challenge)| {
            let epoch = *NODE_CAPABILITY_SERVER_EPOCH;
            let body =
                rustfs_protos::canonical_tier_mutation_owner_lock_capability_body(member, epoch, challenge, &response_proof)
                    .ok()?;
            let proof = sign_tonic_rpc_response_proof(&body).ok()?;
            Some((Bytes::copy_from_slice(epoch.as_bytes()), Bytes::from(proof)))
        })
        .unwrap_or_default();
    Ok(Response::new(TierMutationControlResponse {
        success: input.success,
        state: input.state,
        applied: input.applied,
        error_info: input.error_info,
        response_proof: response_proof.into(),
        failure_class: input.failure_class,
        owner_lock_epoch,
        owner_lock_proof,
    }))
}

fn tier_mutation_peer_state_to_proto_wire(state: EcTierMutationPeerState) -> i32 {
    match state {
        EcTierMutationPeerState::Prepared => TIER_MUTATION_PEER_STATE_PREPARED_WIRE,
        EcTierMutationPeerState::Committed => TIER_MUTATION_PEER_STATE_COMMITTED_WIRE,
        EcTierMutationPeerState::Aborted => TIER_MUTATION_PEER_STATE_ABORTED_WIRE,
    }
}

#[tonic::async_trait]
impl heal_control_service_server::HealControlService for HealControlRpcService {
    async fn heal_control(&self, request: Request<HealControlRequest>) -> Result<Response<HealControlResponse>, Status> {
        if request.get_ref().topology_fingerprint.len() > HEAL_CONTROL_FINGERPRINT_MAX_SIZE
            || request.get_ref().command.len() > HEAL_CONTROL_PAYLOAD_MAX_SIZE
        {
            return Err(Status::invalid_argument("heal control request exceeds size limit"));
        }
        let body = rustfs_protos::canonical_heal_control_request_body(
            request.get_ref().version,
            &request.get_ref().topology_fingerprint,
            &request.get_ref().command,
        )
        .map_err(|_| Status::invalid_argument("heal control request length cannot be represented"))?;
        verify_tonic_canonical_body_digest(&request, &body)
            .map_err(|err| Status::permission_denied(format!("heal control authentication failed: {err}")))?;
        if request.get_ref().version != rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION {
            return Err(Status::failed_precondition("unsupported heal control protocol version"));
        }
        let fingerprint = self.capability_fingerprint().await?;
        if request.get_ref().topology_fingerprint != fingerprint {
            return Err(Status::failed_precondition("heal control topology does not match"));
        }
        if rustfs_protos::is_heal_control_capability_probe(&request.get_ref().command) {
            let canonical_ack = rustfs_protos::canonical_heal_control_capability_ack(
                request.get_ref().version,
                &fingerprint,
                &request.get_ref().command,
            )
            .map_err(|_| Status::internal("heal control acknowledgement length cannot be represented"))?;
            let result = sign_tonic_rpc_response_proof(&canonical_ack)
                .map_err(|_| Status::internal("heal control response proof is unavailable"))?;
            return Ok(Response::new(HealControlResponse {
                success: true,
                result: result.into(),
                error_info: None,
                response_proof: Bytes::new(),
            }));
        }
        let remote_version_state_probe = rustfs_protos::is_remote_version_state_capability_probe(&request.get_ref().command);
        let restore_copyback_probe = rustfs_protos::is_restore_copyback_capability_probe(&request.get_ref().command);
        let cross_pool_fence_probe = rustfs_protos::is_cross_pool_fence_capability_probe(&request.get_ref().command);
        let directory_writer_probe = rustfs_protos::is_directory_writer_capability_probe(&request.get_ref().command);
        let mrf_lifecycle_reader_probe = rustfs_protos::is_mrf_lifecycle_reader_capability_probe(&request.get_ref().command);
        let recovery_export_probe = rustfs_protos::is_ilm_recovery_export_capability_probe(&request.get_ref().command);
        let hourly_lifecycle_probe = rustfs_protos::is_hourly_lifecycle_capability_probe(&request.get_ref().command);
        let transition_transaction_compaction_probe =
            rustfs_protos::is_transition_transaction_compaction_capability_probe(&request.get_ref().command);
        if remote_version_state_probe
            || restore_copyback_probe
            || cross_pool_fence_probe
            || directory_writer_probe
            || mrf_lifecycle_reader_probe
            || recovery_export_probe
            || hourly_lifecycle_probe
            || transition_transaction_compaction_probe
        {
            let endpoints = self
                .endpoint_pools()
                .await
                .ok_or_else(|| Status::failed_precondition("heal control topology is not initialized"))?;
            let topology_member = endpoints.peers().1;
            if topology_member.is_empty() {
                return Err(Status::failed_precondition("local topology member identity is unavailable"));
            }
            let result = if directory_writer_probe {
                let zones = rustfs_s3express::zones::directory_zone_digest(endpoints.0.len())
                    .ok_or_else(|| Status::failed_precondition("directory zone mapping unavailable"))?;
                let offset = rustfs_protos::DIRECTORY_WRITER_CAPABILITY_PROBE_PREFIX.len();
                if request.get_ref().command.get(offset..offset + zones.len()) != Some(zones.as_slice()) {
                    return Err(Status::failed_precondition("directory zone mapping does not match"));
                }
                rustfs_protos::encode_cross_pool_fence_capability(
                    crate::storage::storage_api::NotificationSys::DIRECTORY_WRITER_VERSION,
                    &topology_member,
                    NODE_CAPABILITY_SERVER_EPOCH.as_bytes(),
                )
                .map_err(|_| Status::internal("directory writer capability length cannot be represented"))?
            } else if mrf_lifecycle_reader_probe {
                rustfs_protos::encode_mrf_lifecycle_reader_capability(
                    rustfs_heal::heal::mrf_queue::MRF_LIFECYCLE_READER_MAX_FORMAT_VERSION,
                    &topology_member,
                    crate::storage::storage_api::mrf_lifecycle_reader_local_process_epoch().as_bytes(),
                )
                .map_err(|_| Status::internal("MRF lifecycle reader capability length cannot be represented"))?
            } else {
                encode_heal_capability_response(
                    &topology_member,
                    remote_version_state_probe || restore_copyback_probe || hourly_lifecycle_probe,
                    recovery_export_probe,
                    transition_transaction_compaction_probe,
                )?
            };
            let canonical_response = rustfs_protos::canonical_heal_control_response_body(
                request.get_ref().version,
                &request.get_ref().topology_fingerprint,
                &request.get_ref().command,
                &result,
            )
            .map_err(|_| Status::internal("heal control response length cannot be represented"))?;
            let response_proof = sign_tonic_rpc_response_proof(&canonical_response)
                .map_err(|_| Status::internal("heal control response proof is unavailable"))?;
            return Ok(Response::new(HealControlResponse {
                success: true,
                result: result.into(),
                error_info: None,
                response_proof: response_proof.into(),
            }));
        }
        let endpoints = self
            .endpoint_pools()
            .await
            .ok_or_else(|| Status::failed_precondition("heal control topology is not initialized"))?;
        if !heal::heal_control_coordinator(&endpoints)
            .map_err(Status::failed_precondition)?
            .is_local
        {
            return Err(Status::failed_precondition("heal control request reached a non-coordinator node"));
        }
        let envelope =
            rustfs_protos::heal_control::decode_envelope(&request.get_ref().command).map_err(Status::invalid_argument)?;
        let coordinator_epoch =
            rustfs_protos::heal_control_coordinator_epoch(&fingerprint).map_err(Status::failed_precondition)?;
        let result = execute_heal_control_envelope(envelope, coordinator_epoch, &endpoints).await?;
        let canonical_response = rustfs_protos::canonical_heal_control_response_body(
            request.get_ref().version,
            &request.get_ref().topology_fingerprint,
            &request.get_ref().command,
            &result,
        )
        .map_err(|_| Status::internal("heal control response length cannot be represented"))?;
        let response_proof = sign_tonic_rpc_response_proof(&canonical_response)
            .map_err(|_| Status::internal("heal control response proof is unavailable"))?;
        Ok(Response::new(HealControlResponse {
            success: true,
            result: result.into(),
            error_info: None,
            response_proof: response_proof.into(),
        }))
    }
}

impl NodeService {
    fn local_mutation_target(&self) -> LocalMutationTarget {
        if let Some(slot) = &self.server_ctx {
            // Capture exactly once per request, not at connection acceptance.
            // A captured Bootstrap request cannot upgrade across a later await.
            if let Some(store) = slot.installed_object_store() {
                LocalMutationTarget::Ready(store)
            } else if let Some(target) = slot.bootstrap_target() {
                LocalMutationTarget::Bootstrap(target)
            } else {
                LocalMutationTarget::Unbound
            }
        } else if let Some(context) = &self.context {
            LocalMutationTarget::Ready(context.object_store())
        } else {
            LocalMutationTarget::Unbound
        }
    }

    fn resolve_object_store(&self) -> Option<Arc<ECStore>> {
        if let Some(slot) = self.server_ctx.as_ref()
            && let Some(store) = slot.installed_object_store()
        {
            return Some(store);
        }
        let context = self
            .server_ctx
            .as_ref()
            .and_then(|slot| slot.app_context())
            .or_else(|| self.context.clone())
            .or_else(runtime_sources::current_app_context);
        runtime_sources::current_object_store_handle_for_context(context.as_deref())
    }

    fn find_disk<'a>(&'a self, disk_path: &'a str) -> BoxFuture<'a, Result<Option<DiskStore>, Status>> {
        Box::pin(async move {
            find_local_disk_by_ref_for_rpc(disk_path)
                .await
                .map_err(|_| Status::resource_exhausted("background storage admission deferred"))
        })
    }

    fn all_disk<'a>(&'a self) -> BoxFuture<'a, Vec<String>> {
        Box::pin(async move { all_local_disk_path().await })
    }

    /// Get the lock client, returning an error if not initialized
    fn get_lock_client(&self) -> Result<Arc<dyn LockClient>, Status> {
        runtime_sources::current_lock_client()
            .ok_or_else(|| Status::internal("Lock client not initialized. Please ensure storage is initialized first."))
    }
}

/// Bound both queued and active watch work. A brief burst may wait for one of
/// four workers, but cannot create an unbounded semaphore waiter list or gain
/// a new operation budget after admission.
fn acquire_scanner_usage_watch_admission<'a>(
    admission: &'a tokio::sync::Semaphore,
    workers: &'a tokio::sync::Semaphore,
    deadline: tokio::time::Instant,
) -> BoxFuture<'a, Result<(tokio::sync::SemaphorePermit<'a>, tokio::sync::SemaphorePermit<'a>), Status>> {
    Box::pin(async move {
        let admitted = admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("usage watch receiver is busy"))?;
        let worker = tokio::time::timeout_at(deadline, workers.acquire())
            .await
            .map_err(|_| Status::deadline_exceeded("usage watch admission timed out"))?
            .map_err(|_| Status::unavailable("usage watch receiver stopped"))?;
        if tokio::time::Instant::now() >= deadline {
            return Err(Status::deadline_exceeded("usage watch admission timed out"));
        }
        Ok((admitted, worker))
    })
}

#[tonic::async_trait]
impl scanner_control_service_server::ScannerControlService for NodeService {
    async fn scanner_usage_watch(
        &self,
        request: Request<ScannerUsageWatchRequest>,
    ) -> Result<Response<ScannerUsageWatchResponse>, Status> {
        use rustfs_protos::usage_watch::*;
        static ADMISSION: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(8);
        static WORKERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let canonical =
            canonical_usage_watch_request(request.get_ref()).map_err(|error| Status::invalid_argument(error.to_string()))?;
        verify_tonic_canonical_body_digest(&request, &canonical)
            .map_err(|_| Status::permission_denied("usage watch authentication failed"))?;
        let _admission = acquire_scanner_usage_watch_admission(&ADMISSION, &WORKERS, deadline).await?;
        let request = request.into_inner();
        let store = self
            .resolve_object_store()
            .ok_or_else(|| Status::unavailable("storage layer is not initialized"))?;
        if store.id.is_nil() || request.owner_id != store.id.to_string() {
            return Err(Status::failed_precondition("usage watch storage owner changed"));
        }
        let requests = request
            .entries
            .iter()
            .map(|entry| {
                Ok(crate::storage::storage_api::ecstore_runtime::ScannerUsageWatchRequest {
                    bucket: entry.bucket.clone(),
                    bucket_incarnation: Uuid::from_slice(entry.bucket_incarnation.as_ref())
                        .map_err(|_| Status::invalid_argument("invalid watch bucket incarnation"))?,
                    watch_id: if entry.watch_id.is_empty() {
                        None
                    } else {
                        Some(
                            Uuid::from_slice(entry.watch_id.as_ref())
                                .map_err(|_| Status::invalid_argument("invalid watch token"))?,
                        )
                    },
                    release: entry.release,
                    session_id: if entry.session_id.is_empty() {
                        None
                    } else {
                        Some(
                            Uuid::from_slice(entry.session_id.as_ref())
                                .map_err(|_| Status::invalid_argument("invalid watch session"))?,
                        )
                    },
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        let observations = tokio::time::timeout_at(deadline, store.scanner_usage_watch(&requests))
            .await
            .map_err(|_| Status::deadline_exceeded("usage watch incarnation validation timed out"))?;
        let entries = observations
            .into_iter()
            .map(|observation| {
                let mut entry = ScannerUsageWatchResult {
                    bucket: observation.bucket,
                    ..Default::default()
                };
                if let Some(known) = observation.known {
                    entry.known = true;
                    entry.bucket_incarnation = known.bucket_incarnation.as_bytes().to_vec().into();
                    entry.watch_id = known.watch_id.as_bytes().to_vec().into();
                    entry.revision = known.revision;
                    entry.inflight = known.inflight;
                    entry.coverage_version = known.coverage_version;
                    entry.coverage_epoch = known.coverage_epoch;
                    entry.lease_remaining_ms = known.lease_remaining_ms;
                }
                entry
            })
            .collect();
        let mut response = ScannerUsageWatchResponse {
            protocol_version: USAGE_WATCH_PROTOCOL_VERSION,
            owner_id: store.id.to_string(),
            session_id: store.scanner_usage_watch_session_id().as_bytes().to_vec().into(),
            entries,
            response_proof: Bytes::new(),
        };
        let body = canonical_usage_watch_response(&canonical, &response)
            .map_err(|_| Status::internal("usage watch response is too large"))?;
        response.response_proof = sign_tonic_rpc_response_proof(&body)
            .map_err(|_| Status::unavailable("usage watch response authentication is unavailable"))?
            .into();
        Ok(Response::new(response))
    }

    async fn scanner_scoped_dirty_usage_ack(
        &self,
        request: Request<ScannerScopedDirtyUsageAckRequest>,
    ) -> Result<Response<ScannerScopedDirtyUsageAckResponse>, Status> {
        use rustfs_protos::scoped_dirty_usage::*;
        static ADMISSION: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

        let canonical =
            canonical_scoped_dirty_usage_request(request.get_ref()).map_err(|err| Status::invalid_argument(err.to_string()))?;
        verify_tonic_canonical_body_digest(&request, &canonical)
            .map_err(|_| Status::permission_denied("scoped dirty usage authentication failed"))?;
        let _admission = ADMISSION
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("scoped dirty usage receiver is busy"))?;
        let request = request.into_inner();
        let store = self
            .resolve_object_store()
            .ok_or_else(|| Status::unavailable("storage layer is not initialized"))?;
        if store.id.is_nil()
            || request.owner_id != store.id.to_string()
            || request.instance_id != rustfs_scanner::scanner_activity_epoch()
        {
            return Err(Status::failed_precondition("scoped dirty usage peer or process changed"));
        }
        let cleared = timeout(Duration::from_secs(30), async {
            if request.probe_only {
                // Capability probes validate the same persistent identities
                // without reserving metadata writers behind active uploads.
                let mut guards = Vec::with_capacity(request.entries.len());
                for entry in &request.entries {
                    let incarnation = Uuid::from_slice(entry.bucket_incarnation.as_ref())
                        .map_err(|_| Status::invalid_argument("invalid bucket incarnation"))?;
                    let guard = crate::storage::storage_api::acquire_scanner_bucket_incarnation_read_fence(
                        &entry.bucket,
                        incarnation,
                        store.id,
                    )
                    .await
                    .map_err(|_| Status::failed_precondition("trusted bucket incarnation is unavailable"))?;
                    guards.push(guard);
                }
                let entries = guards
                    .iter()
                    .zip(&request.entries)
                    .map(|(guard, entry)| (guard, entry.generation))
                    .collect::<Vec<_>>();
                return rustfs_scanner::probe_scoped_dirty_usage(&request.instance_id, &entries)
                    .map_err(|err| Status::failed_precondition(err.to_string()));
            }
            // Strict bucket order is validated before admission. Acquire every
            // lifecycle/metadata fence before clearing any dirty record.
            let mut guards = Vec::with_capacity(request.entries.len());
            for entry in &request.entries {
                let incarnation = Uuid::from_slice(entry.bucket_incarnation.as_ref())
                    .map_err(|_| Status::invalid_argument("invalid bucket incarnation"))?;
                let guard =
                    crate::storage::storage_api::acquire_scanner_bucket_incarnation_fence(&entry.bucket, incarnation, store.id)
                        .await
                        .map_err(|_| Status::failed_precondition("trusted bucket incarnation is unavailable"))?;
                guards.push(guard);
            }
            let entries = guards
                .iter()
                .zip(&request.entries)
                .map(|(guard, entry)| (guard, entry.generation))
                .collect::<Vec<_>>();
            #[cfg(feature = "e2e-test-hooks")]
            observe_scoped_dirty_usage_ack("ack_before_apply", &request, None).await?;
            let cleared = rustfs_scanner::acknowledge_scoped_dirty_usage(&request.instance_id, &entries, request.probe_only)
                .map_err(|err| Status::failed_precondition(err.to_string()))?;
            #[cfg(feature = "e2e-test-hooks")]
            observe_scoped_dirty_usage_ack("ack_after_apply", &request, Some(cleared)).await?;
            Ok::<_, Status>(cleared)
        })
        .await
        .map_err(|_| Status::deadline_exceeded("scoped dirty usage incarnation validation timed out"))??;
        let mut response = ScannerScopedDirtyUsageAckResponse {
            protocol_version: SCOPED_DIRTY_USAGE_PROTOCOL_VERSION,
            owner_id: request.owner_id,
            instance_id: request.instance_id,
            supported: true,
            max_entries: SCOPED_DIRTY_USAGE_MAX_ENTRIES,
            max_request_bytes: SCOPED_DIRTY_USAGE_MAX_REQUEST_BYTES,
            cleared,
            response_proof: Bytes::new(),
        };
        let body = canonical_scoped_dirty_usage_response(&canonical, &response)
            .map_err(|_| Status::internal("scoped dirty usage response is too large"))?;
        response.response_proof = sign_tonic_rpc_response_proof(&body)
            .map_err(|_| Status::unavailable("scoped dirty usage response authentication is unavailable"))?
            .into();
        Ok(Response::new(response))
    }
}

/// Capture the real compare-and-remove boundary while the production
/// incarnation fences are still held. Capability probes never pause here.
#[cfg(feature = "e2e-test-hooks")]
fn observe_scoped_dirty_usage_ack<'a>(
    stage: &'a str,
    request: &'a ScannerScopedDirtyUsageAckRequest,
    cleared: Option<u64>,
) -> BoxFuture<'a, Result<(), Status>> {
    Box::pin(async move {
        if request.probe_only {
            return Ok(());
        }
        let dirty = rustfs_scanner::scanner_dirty_usage_snapshot(
            rustfs_protos::scoped_dirty_usage::SCOPED_DIRTY_USAGE_MAX_ENTRIES as usize,
        );
        let detail = serde_json::json!({
            "owner_id": request.owner_id,
            "instance_id": request.instance_id,
            "probe_only": request.probe_only,
            "entries": request.entries.iter().map(|entry| serde_json::json!({
                "bucket": entry.bucket,
                "bucket_incarnation": Uuid::from_slice(entry.bucket_incarnation.as_ref()).ok().map(|value| value.to_string()),
                "generation": entry.generation,
            })).collect::<Vec<_>>(),
            "cleared": cleared,
            "dirty_snapshot": {
                "generation": dirty.generation,
                "pending_bucket_count": dirty.pending_bucket_count,
                "complete": dirty.complete,
                "buckets": dirty.buckets.iter().map(|bucket| serde_json::json!({
                    "bucket": bucket.bucket,
                    "generation": bucket.generation,
                })).collect::<Vec<_>>(),
            },
        });
        rustfs_scanner::e2e_barrier::checkpoint(stage, detail)
            .await
            .map_err(|error| Status::internal(format!("scoped dirty usage test barrier failed: {error}")))
    })
}

#[tonic::async_trait]
impl Node for NodeService {
    async fn ping(&self, request: Request<PingRequest>) -> Result<Response<PingResponse>, Status> {
        let observe_worker = request.metadata().contains_key(ServerContextSlot::VECTOR_WORKER_HEADER);
        let ping_req = request.into_inner();
        if ping_req.body.is_empty() {
            debug!(
                component = LOG_COMPONENT_STORAGE,
                subsystem = LOG_SUBSYSTEM_RPC,
                event = "ping_request",
                request_type = "liveness_probe",
                "RPC ping request received"
            );
        } else {
            let ping_body = flatbuffers::root::<PingBody>(&ping_req.body);
            if let Err(e) = ping_body {
                warn!(
                    component = LOG_COMPONENT_STORAGE,
                    subsystem = LOG_SUBSYSTEM_RPC,
                    event = "ping_request_decode_failed",
                    error = %e,
                    "Failed to decode RPC ping request body"
                );
            }
        }

        let mut fbb = flatbuffers::FlatBufferBuilder::new();
        let payload = fbb.create_vector(b"hello, caller");

        let mut builder = PingBodyBuilder::new(&mut fbb);
        builder.add_payload(payload);
        let root = builder.finish();
        fbb.finish(root, None);

        let finished_data = fbb.finished_data();

        let mut response = Response::new(PingResponse {
            version: 1,
            body: Bytes::copy_from_slice(finished_data),
        });
        if observe_worker && let Some(state) = self.server_ctx.as_ref().and_then(|slot| slot.vector_worker_status()) {
            response.metadata_mut().insert(
                ServerContextSlot::VECTOR_WORKER_HEADER,
                tonic::metadata::MetadataValue::from_static(state),
            );
        }
        Ok(response)
    }

    async fn heal_bucket(&self, request: Request<HealBucketRequest>) -> Result<Response<HealBucketResponse>, Status> {
        verify_node_mutation_body(&request, "heal bucket")?;
        if !request.get_ref().bucket_incarnation_id.is_empty() {
            return Err(Status::invalid_argument("incarnation-bound heal requires HealBucketAtIncarnation"));
        }
        self.handle_heal_bucket(request).await
    }

    async fn heal_bucket_at_incarnation(
        &self,
        request: Request<HealBucketRequest>,
    ) -> Result<Response<HealBucketResponse>, Status> {
        require_incarnation_body_digest(&request)?;
        verify_node_signal_body(&request, "heal bucket at incarnation")?;
        if Uuid::from_slice(&request.get_ref().bucket_incarnation_id)
            .ok()
            .filter(|id| !id.is_nil())
            .is_none()
        {
            return Err(Status::invalid_argument("bucket incarnation must be a non-nil UUID"));
        }
        self.handle_heal_bucket(request).await
    }

    async fn list_bucket(&self, request: Request<ListBucketRequest>) -> Result<Response<ListBucketResponse>, Status> {
        self.handle_list_bucket(request).await
    }

    async fn make_bucket(&self, request: Request<MakeBucketRequest>) -> Result<Response<MakeBucketResponse>, Status> {
        verify_node_mutation_body(&request, "make bucket")?;
        self.handle_make_bucket(request).await
    }

    async fn get_bucket_info(&self, request: Request<GetBucketInfoRequest>) -> Result<Response<GetBucketInfoResponse>, Status> {
        self.handle_get_bucket_info(request).await
    }

    async fn delete_bucket(&self, request: Request<DeleteBucketRequest>) -> Result<Response<DeleteBucketResponse>, Status> {
        verify_node_mutation_body(&request, "delete bucket")?;
        self.handle_delete_bucket(request).await
    }

    async fn read_all(&self, request: Request<ReadAllRequest>) -> Result<Response<ReadAllResponse>, Status> {
        self.handle_read_all(request).await
    }

    async fn write_all(&self, request: Request<WriteAllRequest>) -> Result<Response<WriteAllResponse>, Status> {
        self.handle_write_all(request).await
    }

    async fn write_format_control(
        &self,
        request: Request<WriteFormatControlRequest>,
    ) -> Result<Response<WriteAllResponse>, Status> {
        self.handle_write_format_control(request).await
    }

    async fn compare_and_update_file(
        &self,
        request: Request<CompareAndUpdateFileRequest>,
    ) -> Result<Response<CompareAndUpdateFileResponse>, Status> {
        self.handle_compare_and_update_file(request).await
    }

    async fn delete(&self, request: Request<DeleteRequest>) -> Result<Response<DeleteResponse>, Status> {
        if !request.get_ref().bucket_incarnation_id.is_empty() {
            return Err(Status::invalid_argument("incarnation-bound mutation requires its dedicated RPC"));
        }
        self.handle_delete(request).await
    }

    async fn delete_at_incarnation(&self, request: Request<DeleteRequest>) -> Result<Response<DeleteResponse>, Status> {
        require_incarnation_body_digest(&request)?;
        if Uuid::from_slice(&request.get_ref().bucket_incarnation_id)
            .ok()
            .filter(|id| !id.is_nil())
            .is_none()
        {
            return Err(Status::invalid_argument("bucket incarnation must be a non-nil UUID"));
        }
        self.handle_delete(request).await
    }

    async fn verify_file(&self, request: Request<VerifyFileRequest>) -> Result<Response<VerifyFileResponse>, Status> {
        self.handle_verify_file(request).await
    }
    async fn read_parts(&self, request: Request<ReadPartsRequest>) -> Result<Response<ReadPartsResponse>, Status> {
        self.handle_read_parts(request).await
    }
    async fn check_parts(&self, request: Request<CheckPartsRequest>) -> Result<Response<CheckPartsResponse>, Status> {
        self.handle_check_parts(request).await
    }

    async fn prepare_part_transaction(
        &self,
        request: Request<PreparePartTransactionRequest>,
    ) -> Result<Response<PreparePartTransactionResponse>, Status> {
        self.handle_prepare_part_transaction(request).await
    }

    async fn rename_part(&self, request: Request<RenamePartRequest>) -> Result<Response<RenamePartResponse>, Status> {
        self.handle_rename_part(request).await
    }

    async fn recover_delete_transaction(
        &self,
        request: Request<RecoverDeleteTransactionRequest>,
    ) -> Result<Response<RecoverDeleteTransactionResponse>, Status> {
        self.handle_recover_delete_transaction(request).await
    }

    async fn settle_part_transaction(
        &self,
        request: Request<SettlePartTransactionRequest>,
    ) -> Result<Response<SettlePartTransactionResponse>, Status> {
        self.handle_settle_part_transaction(request).await
    }

    async fn rename_file(&self, request: Request<RenameFileRequest>) -> Result<Response<RenameFileResponse>, Status> {
        self.handle_rename_file(request).await
    }

    async fn write(&self, request: Request<WriteRequest>) -> Result<Response<WriteResponse>, Status> {
        self.handle_write(request).await
    }

    type WriteStreamStream = ResponseStream<WriteResponse>;
    async fn write_stream(&self, request: Request<Streaming<WriteRequest>>) -> Result<Response<Self::WriteStreamStream>, Status> {
        let _ = request;

        Err(unimplemented_rpc("write_stream"))
    }

    type ReadAtStream = ResponseStream<ReadAtResponse>;
    async fn read_at(&self, _request: Request<Streaming<ReadAtRequest>>) -> Result<Response<Self::ReadAtStream>, Status> {
        Err(unimplemented_rpc("read_at"))
    }

    async fn list_dir(&self, request: Request<ListDirRequest>) -> Result<Response<ListDirResponse>, Status> {
        self.handle_list_dir(request).await
    }

    type WalkDirStream = ResponseStream<WalkDirResponse>;
    async fn walk_dir(&self, request: Request<WalkDirRequest>) -> Result<Response<Self::WalkDirStream>, Status> {
        let request = request.into_inner();
        let (tx, rx) = mpsc::channel(128);
        if let Some(disk) = self.find_disk(&request.disk).await? {
            let mut buf = Deserializer::new(Cursor::new(request.walk_dir_options));
            let opts = match Deserialize::deserialize(&mut buf) {
                Ok(options) => options,
                Err(_) => {
                    return Err(Status::invalid_argument("invalid WalkDirOptions"));
                }
            };
            let resource_context = RemoteBackgroundIo::take_current();
            spawn(async move {
                let (rd, mut wr) = tokio::io::duplex(64);
                let job1 = spawn(with_remote_background_io(resource_context, async move {
                    if let Err(err) = disk.walk_dir(opts, &mut wr).await {
                        RemoteBackgroundIo::discard_current_progress();
                        error!(
                            component = LOG_COMPONENT_STORAGE,
                            subsystem = LOG_SUBSYSTEM_RPC,
                            event = "walk_dir_failed",
                            error = ?err,
                            "walk_dir RPC failed"
                        );
                    }
                }));
                let job2 = spawn(async move {
                    let mut reader = MetacacheReader::new(rd);

                    loop {
                        match reader.peek().await {
                            Ok(res) => {
                                if let Some(info) = res {
                                    match serde_json::to_string(&info) {
                                        Ok(meta_cache_entry) => {
                                            if tx
                                                .send(Ok(WalkDirResponse {
                                                    success: true,
                                                    meta_cache_entry,
                                                    error_info: None,
                                                }))
                                                .await
                                                .is_err()
                                            {
                                                warn!(
                                                    component = LOG_COMPONENT_STORAGE,
                                                    subsystem = LOG_SUBSYSTEM_RPC,
                                                    event = "walk_dir_stream_closed",
                                                    stage = "entry_send",
                                                    "walk_dir stream receiver dropped"
                                                );
                                                break;
                                            }
                                        }
                                        Err(e) => {
                                            if tx
                                                .send(Ok(WalkDirResponse {
                                                    success: false,
                                                    meta_cache_entry: "".to_string(),
                                                    error_info: Some(e.to_string()),
                                                }))
                                                .await
                                                .is_err()
                                            {
                                                warn!(
                                                    component = LOG_COMPONENT_STORAGE,
                                                    subsystem = LOG_SUBSYSTEM_RPC,
                                                    event = "walk_dir_stream_closed",
                                                    stage = "serialization_error_send",
                                                    "walk_dir stream receiver dropped"
                                                );
                                                break;
                                            }
                                        }
                                    }
                                } else {
                                    break;
                                }
                            }
                            Err(err) => {
                                if err == rustfs_filemeta::Error::Unexpected {
                                    let _ = tx
                                        .send(Ok(WalkDirResponse {
                                            success: false,
                                            meta_cache_entry: "".to_string(),
                                            error_info: Some(err.to_string()),
                                        }))
                                        .await;

                                    break;
                                }

                                if rustfs_filemeta::is_io_eof(&err) {
                                    let _ = tx
                                        .send(Ok(WalkDirResponse {
                                            success: false,
                                            meta_cache_entry: "".to_string(),
                                            error_info: Some(err.to_string()),
                                        }))
                                        .await;

                                    break;
                                }

                                warn!(
                                    component = LOG_COMPONENT_STORAGE,
                                    subsystem = LOG_SUBSYSTEM_RPC,
                                    event = "walk_dir_metacache_read_failed",
                                    error = ?err,
                                    "walk_dir metacache read failed"
                                );

                                let _ = tx
                                    .send(Ok(WalkDirResponse {
                                        success: false,
                                        meta_cache_entry: "".to_string(),
                                        error_info: Some(err.to_string()),
                                    }))
                                    .await;
                                break;
                            }
                        }
                    }
                });
                join_all(vec![job1, job2]).await;
            });
        } else {
            return Err(Status::invalid_argument(format!("invalid disk, all disk: {:?}", self.all_disk().await)));
        }

        let out_stream = ReceiverStream::new(rx);
        Ok(Response::new(Box::pin(out_stream)))
    }

    async fn rename_data(&self, request: Request<RenameDataRequest>) -> Result<Response<RenameDataResponse>, Status> {
        if !request.get_ref().bucket_incarnation_id.is_empty() {
            return Err(Status::invalid_argument("incarnation-bound rename requires RenameDataAtIncarnation"));
        }
        self.handle_rename_data(request, false, false, false).await
    }

    type RenameDataBatchStream = ResponseStream<RenameDataBatchResult>;
    async fn rename_data_batch(
        &self,
        request: Request<RenameDataBatchRequest>,
    ) -> Result<Response<Self::RenameDataBatchStream>, Status> {
        if !rustfs_utils::get_env_bool("RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH", true) {
            // The feature gate is checked before authentication or mutation so
            // mixed-version clients may safely use call-level UNIMPLEMENTED.
            return Err(unimplemented_rpc("rename_data_batch"));
        }
        self.handle_rename_data_batch(request).await
    }

    async fn rename_multipart_data(&self, request: Request<RenameDataRequest>) -> Result<Response<RenameDataResponse>, Status> {
        self.handle_rename_data(request, false, false, true).await
    }

    async fn recover_multipart_source(
        &self,
        request: Request<RecoverMultipartSourceRequest>,
    ) -> Result<Response<RecoverMultipartSourceResponse>, Status> {
        self.handle_recover_multipart_source(request).await
    }

    async fn rename_data_at_incarnation(
        &self,
        request: Request<RenameDataRequest>,
    ) -> Result<Response<RenameDataResponse>, Status> {
        require_incarnation_body_digest(&request)?;
        if Uuid::from_slice(&request.get_ref().bucket_incarnation_id)
            .ok()
            .filter(|id| !id.is_nil())
            .is_none()
        {
            return Err(Status::invalid_argument("bucket incarnation must be a non-nil UUID"));
        }
        self.handle_rename_data(request, false, false, false).await
    }

    async fn rename_data_with_quota_fence(
        &self,
        request: Request<RenameDataRequest>,
    ) -> Result<Response<RenameDataResponse>, Status> {
        self.handle_rename_data(request, true, false, false).await
    }

    async fn rename_data_with_pool_meta_cas(
        &self,
        request: Request<RenameDataRequest>,
    ) -> Result<Response<RenameDataResponse>, Status> {
        self.handle_rename_data(request, false, true, false).await
    }

    async fn undo_pool_meta_write(
        &self,
        request: Request<DeleteVersionRequest>,
    ) -> Result<Response<DeleteVersionResponse>, Status> {
        self.handle_delete_version(request, disk::DeleteVersionRpc::PoolUndo).await
    }

    async fn undo_failed_overwrite(
        &self,
        request: Request<DeleteVersionRequest>,
    ) -> Result<Response<DeleteVersionResponse>, Status> {
        self.handle_delete_version(request, disk::DeleteVersionRpc::FailedOverwrite)
            .await
    }

    async fn pool_meta_native_recovery(
        &self,
        request: Request<PoolMetaNativeRecoveryRequest>,
    ) -> Result<Response<PoolMetaNativeRecoveryResponse>, Status> {
        self.handle_pool_meta_native_recovery(request).await
    }

    async fn make_volumes(&self, request: Request<MakeVolumesRequest>) -> Result<Response<MakeVolumesResponse>, Status> {
        self.handle_make_volumes(request).await
    }

    async fn make_volume(&self, request: Request<MakeVolumeRequest>) -> Result<Response<MakeVolumeResponse>, Status> {
        self.handle_make_volume(request).await
    }

    async fn list_volumes(&self, request: Request<ListVolumesRequest>) -> Result<Response<ListVolumesResponse>, Status> {
        self.handle_list_volumes(request).await
    }

    async fn stat_volume(&self, request: Request<StatVolumeRequest>) -> Result<Response<StatVolumeResponse>, Status> {
        self.handle_stat_volume(request).await
    }

    async fn delete_paths(&self, request: Request<DeletePathsRequest>) -> Result<Response<DeletePathsResponse>, Status> {
        self.handle_delete_paths(request).await
    }
    async fn acquire_snapshot_lease(
        &self,
        request: Request<SnapshotLeaseRequest>,
    ) -> Result<Response<SnapshotLeaseResponse>, Status> {
        self.handle_acquire_snapshot_lease(request, false).await
    }
    async fn acquire_quota_mutation_fence(
        &self,
        request: Request<SnapshotLeaseRequest>,
    ) -> Result<Response<SnapshotLeaseResponse>, Status> {
        self.handle_acquire_snapshot_lease(request, true).await
    }
    async fn renew_snapshot_lease(
        &self,
        request: Request<SnapshotLeaseRenewRequest>,
    ) -> Result<Response<SnapshotLeaseResponse>, Status> {
        self.handle_renew_snapshot_lease(request).await
    }
    async fn release_snapshot_lease(
        &self,
        request: Request<SnapshotLeaseReleaseRequest>,
    ) -> Result<Response<SnapshotLeaseMutationResponse>, Status> {
        self.handle_release_snapshot_lease(request, false).await
    }
    async fn release_quota_mutation_fence(
        &self,
        request: Request<SnapshotLeaseReleaseRequest>,
    ) -> Result<Response<SnapshotLeaseMutationResponse>, Status> {
        self.handle_release_snapshot_lease(request, true).await
    }
    async fn read_metadata(&self, request: Request<ReadMetadataRequest>) -> Result<Response<ReadMetadataResponse>, Status> {
        self.handle_read_metadata(request).await
    }

    async fn update_metadata(&self, request: Request<UpdateMetadataRequest>) -> Result<Response<UpdateMetadataResponse>, Status> {
        self.handle_update_metadata(request).await
    }

    async fn write_metadata(&self, request: Request<WriteMetadataRequest>) -> Result<Response<WriteMetadataResponse>, Status> {
        if !request.get_ref().bucket_incarnation_id.is_empty() {
            return Err(Status::invalid_argument("incarnation-bound mutation requires its dedicated RPC"));
        }
        self.handle_write_metadata(request).await
    }

    async fn write_metadata_at_incarnation(
        &self,
        request: Request<WriteMetadataRequest>,
    ) -> Result<Response<WriteMetadataResponse>, Status> {
        require_incarnation_body_digest(&request)?;
        if Uuid::from_slice(&request.get_ref().bucket_incarnation_id)
            .ok()
            .filter(|id| !id.is_nil())
            .is_none()
        {
            return Err(Status::invalid_argument("bucket incarnation must be a non-nil UUID"));
        }
        self.handle_write_metadata(request).await
    }

    async fn read_version(&self, request: Request<ReadVersionRequest>) -> Result<Response<ReadVersionResponse>, Status> {
        self.handle_read_version(request).await
    }

    async fn batch_read_version(
        &self,
        request: Request<BatchReadVersionRequest>,
    ) -> Result<Response<BatchReadVersionResponse>, Status> {
        self.handle_batch_read_version(request).await
    }

    async fn read_xl(&self, request: Request<ReadXlRequest>) -> Result<Response<ReadXlResponse>, Status> {
        self.handle_read_xl(request).await
    }

    async fn delete_version(&self, request: Request<DeleteVersionRequest>) -> Result<Response<DeleteVersionResponse>, Status> {
        if !request.get_ref().bucket_incarnation_id.is_empty() {
            return Err(Status::invalid_argument("incarnation-bound delete requires DeleteVersionAtIncarnation"));
        }
        self.handle_delete_version(request, disk::DeleteVersionRpc::Ordinary).await
    }

    async fn delete_version_at_incarnation(
        &self,
        request: Request<DeleteVersionRequest>,
    ) -> Result<Response<DeleteVersionResponse>, Status> {
        require_incarnation_body_digest(&request)?;
        if Uuid::from_slice(&request.get_ref().bucket_incarnation_id)
            .ok()
            .filter(|id| !id.is_nil())
            .is_none()
        {
            return Err(Status::invalid_argument("bucket incarnation must be a non-nil UUID"));
        }
        self.handle_delete_version(request, disk::DeleteVersionRpc::Ordinary).await
    }

    async fn delete_retired_marker(
        &self,
        request: Request<DeleteVersionRequest>,
    ) -> Result<Response<DeleteVersionResponse>, Status> {
        require_incarnation_body_digest(&request)?;
        if Uuid::from_slice(&request.get_ref().bucket_incarnation_id)
            .ok()
            .filter(|id| !id.is_nil())
            .is_none()
        {
            return Err(Status::invalid_argument("bucket incarnation must be a non-nil UUID"));
        }
        self.handle_delete_version(request, disk::DeleteVersionRpc::RetiredMarker)
            .await
    }

    async fn guarded_delete_versions(
        &self,
        request: Request<GuardedDeleteVersionsRequest>,
    ) -> Result<Response<DeleteVersionsResponse>, Status> {
        self.handle_guarded_delete_versions(request).await
    }

    async fn delete_versions(&self, request: Request<DeleteVersionsRequest>) -> Result<Response<DeleteVersionsResponse>, Status> {
        self.handle_delete_versions(request).await
    }

    async fn read_multiple(&self, request: Request<ReadMultipleRequest>) -> Result<Response<ReadMultipleResponse>, Status> {
        self.handle_read_multiple(request).await
    }

    async fn delete_volume(&self, request: Request<DeleteVolumeRequest>) -> Result<Response<DeleteVolumeResponse>, Status> {
        self.handle_delete_volume(request).await
    }

    async fn disk_info(&self, request: Request<DiskInfoRequest>) -> Result<Response<DiskInfoResponse>, Status> {
        self.handle_disk_info(request).await
    }

    async fn lock(&self, request: Request<GenerallyLockRequest>) -> Result<Response<GenerallyLockResponse>, Status> {
        verify_node_mutation_body(&request, "lock")?;
        self.handle_lock(request).await
    }

    async fn un_lock(&self, request: Request<GenerallyLockRequest>) -> Result<Response<GenerallyLockResponse>, Status> {
        verify_node_mutation_body(&request, "unlock")?;
        self.handle_un_lock(request).await
    }

    async fn force_un_lock(&self, request: Request<GenerallyLockRequest>) -> Result<Response<GenerallyLockResponse>, Status> {
        verify_node_mutation_body(&request, "force unlock")?;
        self.handle_force_un_lock(request).await
    }

    async fn refresh(&self, request: Request<GenerallyLockRequest>) -> Result<Response<GenerallyLockResponse>, Status> {
        verify_node_mutation_body(&request, "refresh lock")?;
        self.handle_refresh(request).await
    }

    async fn lock_batch(
        &self,
        request: Request<BatchGenerallyLockRequest>,
    ) -> Result<Response<BatchGenerallyLockResponse>, Status> {
        verify_node_mutation_body(&request, "lock batch")?;
        self.handle_lock_batch(request).await
    }

    async fn un_lock_batch(
        &self,
        request: Request<BatchGenerallyLockRequest>,
    ) -> Result<Response<BatchGenerallyLockResponse>, Status> {
        verify_node_mutation_body(&request, "unlock batch")?;
        self.handle_un_lock_batch(request).await
    }

    async fn local_storage_info(
        &self,
        _request: Request<LocalStorageInfoRequest>,
    ) -> Result<Response<LocalStorageInfoResponse>, Status> {
        self.handle_local_storage_info(_request).await
    }

    async fn server_info(&self, _request: Request<ServerInfoRequest>) -> Result<Response<ServerInfoResponse>, Status> {
        self.handle_server_info(_request).await
    }

    async fn get_cpus(&self, request: Request<GetCpusRequest>) -> Result<Response<GetCpusResponse>, Status> {
        drop(request);
        let (success, cpus, error_info) = health::encode_info(&get_cpus());
        Ok(Response::new(GetCpusResponse {
            success,
            cpus,
            error_info,
        }))
    }

    async fn get_net_info(&self, request: Request<GetNetInfoRequest>) -> Result<Response<GetNetInfoResponse>, Status> {
        drop(request);
        let (success, net_info, error_info) = health::collect_local_info(|addr| get_net_info(addr, "")).await;
        Ok(Response::new(GetNetInfoResponse {
            success,
            net_info,
            error_info,
        }))
    }

    async fn get_partitions(&self, request: Request<GetPartitionsRequest>) -> Result<Response<GetPartitionsResponse>, Status> {
        drop(request);
        let (success, partitions, error_info) = health::encode_info(&get_partitions());
        Ok(Response::new(GetPartitionsResponse {
            success,
            partitions,
            error_info,
        }))
    }

    async fn get_os_info(&self, request: Request<GetOsInfoRequest>) -> Result<Response<GetOsInfoResponse>, Status> {
        drop(request);
        let (success, os_info, error_info) = health::encode_info(&get_os_info());
        Ok(Response::new(GetOsInfoResponse {
            success,
            os_info,
            error_info,
        }))
    }

    async fn get_se_linux_info(
        &self,
        request: Request<GetSeLinuxInfoRequest>,
    ) -> Result<Response<GetSeLinuxInfoResponse>, Status> {
        drop(request);
        let (success, sys_services, error_info) = health::collect_local_info(get_sys_services).await;
        Ok(Response::new(GetSeLinuxInfoResponse {
            success,
            sys_services,
            error_info,
        }))
    }

    async fn get_sys_config(&self, request: Request<GetSysConfigRequest>) -> Result<Response<GetSysConfigResponse>, Status> {
        drop(request);
        let (success, sys_config, error_info) = health::collect_local_info(get_sys_config).await;
        Ok(Response::new(GetSysConfigResponse {
            success,
            sys_config,
            error_info,
        }))
    }

    async fn get_sys_errors(&self, request: Request<GetSysErrorsRequest>) -> Result<Response<GetSysErrorsResponse>, Status> {
        drop(request);
        let (success, sys_errors, error_info) = health::collect_local_info(get_sys_errors).await;
        Ok(Response::new(GetSysErrorsResponse {
            success,
            sys_errors,
            error_info,
        }))
    }

    async fn get_mem_info(&self, request: Request<GetMemInfoRequest>) -> Result<Response<GetMemInfoResponse>, Status> {
        drop(request);
        let (success, mem_info, error_info) = health::collect_local_info(get_mem_info).await;
        Ok(Response::new(GetMemInfoResponse {
            success,
            mem_info,
            error_info,
        }))
    }

    async fn get_metrics(&self, request: Request<GetMetricsRequest>) -> Result<Response<GetMetricsResponse>, Status> {
        self.handle_get_metrics(request).await
    }

    async fn get_live_events(&self, request: Request<GetLiveEventsRequest>) -> Result<Response<GetLiveEventsResponse>, Status> {
        self.handle_get_live_events(request).await
    }

    async fn get_proc_info(&self, request: Request<GetProcInfoRequest>) -> Result<Response<GetProcInfoResponse>, Status> {
        drop(request);
        let (success, proc_info, error_info) = health::collect_local_info(get_proc_info).await;
        Ok(Response::new(GetProcInfoResponse {
            success,
            proc_info,
            error_info,
        }))
    }

    async fn start_profiling(
        &self,
        _request: Request<StartProfilingRequest>,
    ) -> Result<Response<StartProfilingResponse>, Status> {
        Err(unimplemented_rpc("start_profiling"))
    }

    async fn download_profile_data(
        &self,
        _request: Request<DownloadProfileDataRequest>,
    ) -> Result<Response<DownloadProfileDataResponse>, Status> {
        Err(unimplemented_rpc("download_profile_data"))
    }

    async fn get_bucket_stats(
        &self,
        request: Request<GetBucketStatsDataRequest>,
    ) -> Result<Response<GetBucketStatsDataResponse>, Status> {
        let bucket = request.into_inner().bucket;
        if bucket.is_empty() {
            return Err(Status::invalid_argument("bucket is required"));
        }
        let context = self
            .server_ctx
            .as_ref()
            .and_then(|slot| slot.app_context())
            .or_else(|| self.context.clone())
            .or_else(runtime_sources::current_app_context);
        let Some(stats) = runtime_sources::current_replication_stats_handle_for_context(context.as_deref()) else {
            return Ok(Response::new(GetBucketStatsDataResponse {
                success: false,
                bucket_stats: Bytes::new(),
                error_info: Some("replication statistics provider is unavailable".to_string()),
            }));
        };
        let bucket_stats = stats.get_latest_replication_stats(&bucket).await;
        let bucket_stats =
            rmp_serde::to_vec_named(&bucket_stats).map_err(|_| Status::internal("failed to serialize replication statistics"))?;
        Ok(Response::new(GetBucketStatsDataResponse {
            success: true,
            bucket_stats: bucket_stats.into(),
            error_info: None,
        }))
    }

    async fn get_sr_metrics(
        &self,
        _request: Request<GetSrMetricsDataRequest>,
    ) -> Result<Response<GetSrMetricsDataResponse>, Status> {
        Err(unimplemented_rpc("get_sr_metrics"))
    }

    async fn get_all_bucket_stats(
        &self,
        _request: Request<GetAllBucketStatsRequest>,
    ) -> Result<Response<GetAllBucketStatsResponse>, Status> {
        Err(unimplemented_rpc("get_all_bucket_stats"))
    }

    async fn load_bucket_metadata(
        &self,
        request: Request<LoadBucketMetadataRequest>,
    ) -> Result<Response<LoadBucketMetadataResponse>, Status> {
        verify_node_mutation_body(&request, "load bucket metadata")?;
        self.handle_load_bucket_metadata(request).await
    }

    async fn engine_call(&self, request: Request<EngineCallRequest>) -> Result<Response<EngineCallResponse>, Status> {
        // Engine calls carry object data and purge requests: always body-bound.
        verify_node_signal_body(&request, "engine call")?;
        Ok(self.handle_engine_call(request).await)
    }

    async fn delete_bucket_metadata(
        &self,
        request: Request<DeleteBucketMetadataRequest>,
    ) -> Result<Response<DeleteBucketMetadataResponse>, Status> {
        verify_node_mutation_body(&request, "delete bucket metadata")?;
        self.handle_delete_bucket_metadata(request).await
    }

    async fn delete_policy(&self, request: Request<DeletePolicyRequest>) -> Result<Response<DeletePolicyResponse>, Status> {
        verify_node_mutation_body(&request, "delete policy")?;
        let request = request.into_inner();
        let policy = request.policy_name;
        if policy.is_empty() {
            return Ok(notification_reply!(DeletePolicyResponse, error = "policy name is missing"));
        }

        let Some(iam_sys) = runtime_sources::current_iam_handle() else {
            return Ok(notification_reply!(DeletePolicyResponse, not_initialized));
        };

        let resp = iam_sys.delete_policy(&policy, false).await;
        Ok(notification_reply!(DeletePolicyResponse, result = resp))
    }

    async fn load_policy(&self, request: Request<LoadPolicyRequest>) -> Result<Response<LoadPolicyResponse>, Status> {
        verify_node_mutation_body(&request, "load policy")?;
        let span = tracing::debug_span!(target: "rustfs_diag_iam_policy", "load_policy_rpc",
            request_id = request.metadata().get(rustfs_utils::http::headers::REQUEST_ID_HEADER)
                .and_then(|id| id.to_str().ok()).unwrap_or_default(),
            policy = %request.get_ref().policy_name);
        debug!(target: "rustfs_diag_iam_policy", parent: &span, "LoadPolicy handler entered");
        let request = request.into_inner();
        let policy = request.policy_name;
        if policy.is_empty() {
            return Ok(notification_reply!(LoadPolicyResponse, error = "policy name is missing"));
        }
        let Some(iam_sys) = runtime_sources::current_iam_handle() else {
            return Ok(notification_reply!(LoadPolicyResponse, not_initialized));
        };

        let resp = iam_sys.load_policy(&policy).instrument(span.clone()).await;
        debug!(target: "rustfs_diag_iam_policy", parent: &span, ok = resp.is_ok(), "LoadPolicy handler finished");
        Ok(notification_reply!(LoadPolicyResponse, result = resp))
    }

    async fn load_policy_mapping(
        &self,
        request: Request<LoadPolicyMappingRequest>,
    ) -> Result<Response<LoadPolicyMappingResponse>, Status> {
        verify_node_mutation_body(&request, "load policy mapping")?;
        let request = request.into_inner();
        let user_or_group = request.user_or_group;
        if user_or_group.is_empty() {
            return Ok(notification_reply!(LoadPolicyMappingResponse, error = "user_or_group name is missing"));
        }
        let Some(user_type) = UserType::from_u64(request.user_type) else {
            return Ok(notification_reply!(LoadPolicyMappingResponse, error = "invalid user type"));
        };
        let is_group = request.is_group;
        let Some(iam_sys) = runtime_sources::current_iam_handle() else {
            return Ok(notification_reply!(LoadPolicyMappingResponse, not_initialized));
        };
        let resp = iam_sys.load_policy_mapping(&user_or_group, user_type, is_group).await;
        Ok(notification_reply!(LoadPolicyMappingResponse, result = resp))
    }

    async fn delete_user(&self, request: Request<DeleteUserRequest>) -> Result<Response<DeleteUserResponse>, Status> {
        verify_node_mutation_body(&request, "delete user")?;
        let request = request.into_inner();
        let access_key = request.access_key;
        if access_key.is_empty() {
            return Ok(notification_reply!(DeleteUserResponse, error = "access_key name is missing"));
        }
        let Some(iam_sys) = runtime_sources::current_iam_handle() else {
            return Ok(notification_reply!(DeleteUserResponse, not_initialized));
        };

        // The sender already committed the deletion. A delayed notification
        // must never delete an account recreated under the same name.
        let resp = iam_sys.refresh_user_revision(&access_key, None).await;
        Ok(notification_reply!(DeleteUserResponse, result = resp))
    }

    async fn delete_service_account(
        &self,
        request: Request<DeleteServiceAccountRequest>,
    ) -> Result<Response<DeleteServiceAccountResponse>, Status> {
        verify_node_mutation_body(&request, "delete service account")?;
        let request = request.into_inner();
        let access_key = request.access_key;
        if access_key.is_empty() {
            return Ok(notification_reply!(DeleteServiceAccountResponse, error = "access_key name is missing"));
        }
        let Some(iam_sys) = self
            .context
            .as_ref()
            .map(|context| context.iam().handle())
            .or_else(runtime_sources::current_iam_handle)
        else {
            return Ok(notification_reply!(DeleteServiceAccountResponse, not_initialized));
        };
        // This legacy RPC is a cache notification. Reloading shared state keeps a
        // delayed delete notification from removing a recreated service account.
        let resp = iam_sys.load_service_account(&access_key).await;
        Ok(notification_reply!(DeleteServiceAccountResponse, result = resp))
    }

    async fn load_user(&self, request: Request<LoadUserRequest>) -> Result<Response<LoadUserResponse>, Status> {
        verify_node_mutation_body(&request, "load user")?;
        let request = request.into_inner();
        let access_key = request.access_key;
        let temp = request.temp;
        if access_key.is_empty() {
            return Ok(notification_reply!(LoadUserResponse, error = "access_key name is missing"));
        }

        let Some(iam_sys) = runtime_sources::current_iam_handle() else {
            return Ok(notification_reply!(LoadUserResponse, not_initialized));
        };

        let user_type = if temp { UserType::Sts } else { UserType::Reg };

        let resp = iam_sys.load_user(&access_key, user_type).await;
        Ok(notification_reply!(LoadUserResponse, result = resp))
    }

    async fn load_service_account(
        &self,
        request: Request<LoadServiceAccountRequest>,
    ) -> Result<Response<LoadServiceAccountResponse>, Status> {
        verify_node_mutation_body(&request, "load service account")?;
        let request = request.into_inner();
        let access_key = request.access_key;
        if access_key.is_empty() {
            return Ok(notification_reply!(LoadServiceAccountResponse, error = "access_key name is missing"));
        }

        let Some(iam_sys) = runtime_sources::current_iam_handle() else {
            return Ok(notification_reply!(LoadServiceAccountResponse, not_initialized));
        };

        let resp = iam_sys.load_service_account(&access_key).await;
        Ok(notification_reply!(LoadServiceAccountResponse, result = resp))
    }

    async fn load_group(&self, request: Request<LoadGroupRequest>) -> Result<Response<LoadGroupResponse>, Status> {
        verify_node_mutation_body(&request, "load group")?;
        let request = request.into_inner();
        let group = request.group;
        if group.is_empty() {
            return Ok(notification_reply!(LoadGroupResponse, error = "group name is missing"));
        }

        let Some(iam_sys) = runtime_sources::current_iam_handle() else {
            return Ok(notification_reply!(LoadGroupResponse, not_initialized));
        };

        let resp = iam_sys.load_group(&group).await;
        Ok(notification_reply!(LoadGroupResponse, result = resp))
    }

    async fn reload_site_replication_config(
        &self,
        request: Request<ReloadSiteReplicationConfigRequest>,
    ) -> Result<Response<ReloadSiteReplicationConfigResponse>, Status> {
        verify_node_mutation_body(&request, "reload site replication config")?;
        let Some(_store) = self.resolve_object_store() else {
            return Ok(notification_reply!(ReloadSiteReplicationConfigResponse, not_initialized));
        };
        let resp = reload_site_replication_runtime_state().await;
        Ok(notification_reply!(ReloadSiteReplicationConfigResponse, result = resp))
    }

    async fn signal_service(&self, request: Request<SignalServiceRequest>) -> Result<Response<SignalServiceResponse>, Status> {
        // This signal has no legacy/digestless form. The common verifier
        // checks the complete canonical body whenever a digest is present.
        if request
            .get_ref()
            .vars
            .as_ref()
            .and_then(|vars| vars.value.get(PEER_RESTSUB_SYS))
            .is_some_and(|subsystem| subsystem == rustfs_protos::KMS_RELOAD_V5)
        {
            require_incarnation_body_digest(&request)?;
        }
        verify_node_signal_body(&request, "signal service")?;
        let request = request.into_inner();
        let vars = match request.vars {
            Some(vars) => vars.value,
            None => HashMap::new(),
        };
        let raw_signal = vars.get(PEER_RESTSIGNAL).map(String::as_str);
        let signal = raw_signal.and_then(|value| value.parse::<u64>().ok());
        let sub_system = vars.get(PEER_RESTSUB_SYS).map(String::as_str).unwrap_or_default();
        let dry_run = match vars.get(PEER_RESTDRY_RUN).map(String::as_str) {
            None => false,
            Some(value) => match value.parse::<bool>() {
                Ok(value) => value,
                Err(_) => {
                    return Ok(signal_service_response(false, Some(format!("invalid dry-run value: {value}"))));
                }
            },
        };

        match signal {
            Some(SERVICE_SIGNAL_REFRESH_CONFIG) => match reload_runtime_config_snapshot().await {
                Ok(()) => Ok(signal_service_response(true, None)),
                Err(_) => Ok(signal_service_response(false, Some("runtime config snapshot reload failed".to_string()))),
            },
            Some(SERVICE_SIGNAL_RELOAD_DYNAMIC) => {
                // KMS configuration is persisted outside the server config
                // document, so it converges through its own reload rather than
                // through the server config publication fence.
                if sub_system == rustfs_protos::KMS_RELOAD_V5 {
                    let ack = match (
                        self.server_ctx.as_deref(),
                        vars.get(rustfs_protos::KMS_RELOAD_CHALLENGE),
                        vars.get(rustfs_protos::KMS_RELOAD_PROOF),
                    ) {
                        (Some(slot), Some(challenge), Some(proof)) if !dry_run && vars.len() == 5 => {
                            match slot.kms_reload_handler() {
                                Some(reload) => reload(slot, challenge, proof).await,
                                None => None,
                            }
                        }
                        _ => None,
                    };
                    let mut response = signal_service_response(ack.is_some(), None);
                    response.get_mut().config_fingerprint = ack;
                    return Ok(response);
                }
                if sub_system == KMS_SIGNAL_SUBSYSTEM {
                    return Ok(kms_dynamic_config_signal_response(dry_run).await);
                }
                if sub_system == POOL_RELOAD_SIGNAL_SUBSYSTEM {
                    let op = vars.get(PEER_REST_POOL_RELOAD_OP).map(String::as_str).unwrap_or_default();
                    let payload = vars
                        .get(PEER_REST_POOL_RELOAD_PAYLOAD)
                        .map(String::as_str)
                        .unwrap_or_default();
                    return Ok(crate::pool_reload::handle_peer_pool_reload_signal(
                        self.server_ctx.as_ref(),
                        op,
                        payload,
                        dry_run,
                    )
                    .await);
                }
                if sub_system == SCANNER_RESET_YIELD_SIGNAL_SUBSYSTEM {
                    let op = vars
                        .get(PEER_REST_SCANNER_RESET_YIELD_OP)
                        .map(String::as_str)
                        .unwrap_or_default();
                    let Ok(token) = vars
                        .get(PEER_REST_SCANNER_RESET_YIELD_TOKEN)
                        .map(String::as_str)
                        .unwrap_or_default()
                        .parse::<Uuid>()
                    else {
                        return Ok(signal_service_response(false, Some("invalid scanner reset yield token".to_string())));
                    };
                    if token.is_nil() {
                        return Ok(signal_service_response(
                            false,
                            Some("scanner reset yield token must not be nil".to_string()),
                        ));
                    }
                    let store_id = match vars.get(PEER_REST_SCANNER_RESET_YIELD_STORE_ID).map(String::as_str) {
                        None | Some("") => Uuid::nil(),
                        Some(raw) => match raw.parse::<Uuid>() {
                            Ok(id) => id,
                            Err(_) => {
                                return Ok(signal_service_response(
                                    false,
                                    Some("invalid scanner reset yield store id".to_string()),
                                ));
                            }
                        },
                    };
                    if !store_id.is_nil()
                        && let Some(store) = self.resolve_object_store()
                        && !store.id.is_nil()
                        && store.id != store_id
                    {
                        return Ok(signal_service_response(false, Some("scanner reset yield store id mismatch".to_string())));
                    }
                    if dry_run {
                        return Ok(signal_service_response(true, None));
                    }
                    return match op {
                        "acquire" => {
                            let ttl_ms = match vars
                                .get(PEER_REST_SCANNER_RESET_YIELD_TTL_MS)
                                .map(String::as_str)
                                .unwrap_or_default()
                                .parse::<u64>()
                            {
                                Ok(ms) if ms > 0 => ms,
                                _ => {
                                    return Ok(signal_service_response(
                                        false,
                                        Some("invalid scanner reset yield ttl".to_string()),
                                    ));
                                }
                            };
                            rustfs_scanner::scanner::acquire_scanner_reset_yield(store_id, token, Duration::from_millis(ttl_ms));
                            Ok(signal_service_response(true, None))
                        }
                        "release" => {
                            rustfs_scanner::scanner::release_scanner_reset_yield(store_id, token);
                            Ok(signal_service_response(true, None))
                        }
                        _ => Ok(signal_service_response(false, Some(format!("unsupported scanner reset yield op: {op}")))),
                    };
                }
                let supported = sub_system == MODULE_SWITCHES_SIGNAL_SUBSYSTEM || supports_dynamic_config_rpc(sub_system);
                if !supported {
                    return Ok(signal_service_response(
                        false,
                        Some(format!("unsupported dynamic config subsystem: {sub_system}")),
                    ));
                }
                if dry_run {
                    return Ok(signal_service_response(true, None));
                }
                match reload_dynamic_config_runtime_state(sub_system).await {
                    Ok(()) => Ok(signal_service_response(true, None)),
                    Err(_) => Ok(signal_service_response(
                        false,
                        Some(format!("dynamic config reload failed for {sub_system}")),
                    )),
                }
            }
            Some(other) => Ok(signal_service_response(false, Some(format!("unsupported service signal: {other}")))),
            None if raw_signal.is_some() => Ok(signal_service_response(
                false,
                Some(format!("invalid service signal value: {}", raw_signal.unwrap_or_default())),
            )),
            None => Ok(signal_service_response(false, Some("missing service signal".to_string()))),
        }
    }

    async fn scanner_activity(
        &self,
        request: Request<ScannerActivityRequest>,
    ) -> Result<Response<ScannerActivityResponse>, Status> {
        let request_protocol = request.get_ref().protocol_version;
        match request_protocol {
            // RUSTFS_COMPAT_TODO(ns-scanner-rpc-v3): legacy request body is unbound. Remove after protocol v0 peers are unsupported.
            SCANNER_ACTIVITY_LEGACY_PROTOCOL_VERSION => {
                if !request.get_ref().acknowledge_instance_id.is_empty()
                    || request.get_ref().acknowledge_dirty_usage_generation != 0
                {
                    return Err(Status::invalid_argument("legacy scanner activity request cannot acknowledge dirty usage"));
                }
            }
            SCANNER_ACTIVITY_PREVIOUS_PROTOCOL_VERSION => {
                verify_tonic_canonical_body_digest(&request, request.get_ref().challenge.as_ref())
                    .map_err(|err| Status::permission_denied(format!("scanner activity authentication failed: {err}")))?;
                if !request.get_ref().acknowledge_instance_id.is_empty()
                    || request.get_ref().acknowledge_dirty_usage_generation != 0
                {
                    return Err(Status::invalid_argument("scanner activity protocol v4 cannot acknowledge dirty usage"));
                }
            }
            SCANNER_ACTIVITY_V6_PROTOCOL_VERSION
            | SCANNER_ACTIVITY_V7_PROTOCOL_VERSION
            | rustfs_scanner::SCANNER_ACTIVITY_PROTOCOL_VERSION => {
                let canonical = rustfs_protos::canonical_scanner_activity_request_body(request.get_ref())
                    .map_err(|_| Status::invalid_argument("scanner activity request is too large to authenticate"))?;
                verify_tonic_canonical_body_digest(&request, &canonical)
                    .map_err(|err| Status::permission_denied(format!("scanner activity authentication failed: {err}")))?;
                let has_acknowledgement = !request.get_ref().acknowledge_instance_id.is_empty();
                if has_acknowledgement != (request.get_ref().acknowledge_dirty_usage_generation != 0) {
                    return Err(Status::invalid_argument(
                        "scanner dirty usage acknowledgement requires both instance ID and generation",
                    ));
                }
            }
            version => {
                return Err(Status::failed_precondition(format!(
                    "unsupported scanner activity request protocol {version}"
                )));
            }
        }
        let challenge_len = request.get_ref().challenge.len();
        if challenge_len != 16 && !(request_protocol == SCANNER_ACTIVITY_LEGACY_PROTOCOL_VERSION && challenge_len == 0) {
            return Err(Status::invalid_argument("scanner activity challenge must be 16 bytes"));
        }
        let store = self
            .resolve_object_store()
            .ok_or_else(|| Status::unavailable("storage layer is not initialized"))?;
        if request.get_ref().challenge.is_empty() {
            // Older peers send an empty protocol-0 request and cannot establish
            // the topology fence required for distributed usage publication.
            return Ok(Response::new(legacy_scanner_activity_response(
                store.scanner_namespace_mutation_generation(),
            )));
        }
        let request = request.into_inner();
        let challenge: [u8; 16] = request
            .challenge
            .as_ref()
            .try_into()
            .map_err(|_| Status::invalid_argument("scanner activity challenge must be 16 bytes"))?;
        if !request.acknowledge_instance_id.is_empty() {
            rustfs_scanner::acknowledge_dirty_usage_generation(
                &request.acknowledge_instance_id,
                request.acknowledge_dirty_usage_generation,
            )
            .map_err(|err| Status::failed_precondition(err.to_string()))?;
        }
        let topology_digest = rustfs_scanner::scanner_topology_digest(store.as_ref());
        let (data_movement_active, publication_blocked, movement_generation) = store.scanner_data_movement_activity().await;
        let namespace_generation = store.scanner_namespace_mutation_generation();
        let mut response = match request_protocol {
            SCANNER_ACTIVITY_LEGACY_PROTOCOL_VERSION | SCANNER_ACTIVITY_PREVIOUS_PROTOCOL_VERSION => {
                previous_scanner_activity_response(namespace_generation, topology_digest, data_movement_active)
            }
            SCANNER_ACTIVITY_V6_PROTOCOL_VERSION => v6_scanner_activity_response(
                namespace_generation,
                topology_digest,
                data_movement_active,
                rustfs_scanner::scanner_dirty_usage_state(),
            ),
            SCANNER_ACTIVITY_V7_PROTOCOL_VERSION => scanner_activity_response_v7(
                namespace_generation,
                topology_digest,
                data_movement_active,
                rustfs_scanner::scanner_dirty_usage_state(),
                movement_generation,
                publication_blocked || store.scanner_data_movement_generation_exhausted(),
            ),
            rustfs_scanner::SCANNER_ACTIVITY_PROTOCOL_VERSION => scanner_activity_response_v8(
                namespace_generation,
                topology_digest,
                data_movement_active,
                rustfs_scanner::scanner_dirty_usage_state(),
                movement_generation,
                publication_blocked || store.scanner_data_movement_generation_exhausted(),
            ),
            version => {
                return Err(Status::failed_precondition(format!(
                    "unsupported scanner activity request protocol {version}"
                )));
            }
        };
        let canonical = match response.protocol_version {
            SCANNER_ACTIVITY_PREVIOUS_PROTOCOL_VERSION => {
                rustfs_protos::canonical_scanner_activity_v4_response_body(&challenge, &response)
            }
            SCANNER_ACTIVITY_V6_PROTOCOL_VERSION => {
                rustfs_protos::canonical_scanner_activity_response_body(&challenge, &response)
            }
            SCANNER_ACTIVITY_V7_PROTOCOL_VERSION => {
                rustfs_protos::canonical_scanner_activity_v7_response_body(&challenge, &response)
            }
            rustfs_scanner::SCANNER_ACTIVITY_PROTOCOL_VERSION => {
                rustfs_protos::canonical_scanner_activity_v8_response_body(&challenge, &response)
            }
            version => {
                return Err(Status::internal(format!(
                    "scanner activity response selected unsupported protocol {version}"
                )));
            }
        }
        .map_err(|_| Status::internal("scanner activity response is too large to authenticate"))?;
        response.response_proof = sign_tonic_rpc_response_proof(&canonical)
            .map_err(|_| Status::unavailable("scanner activity response authentication is unavailable"))?
            .into();
        Ok(Response::new(response))
    }

    async fn scanner_dirty_usage_snapshot(
        &self,
        request: Request<ScannerDirtyUsageSnapshotRequest>,
    ) -> Result<Response<ScannerDirtyUsageSnapshotResponse>, Status> {
        let canonical = rustfs_protos::canonical_scanner_dirty_usage_snapshot_request_body(request.get_ref())
            .map_err(|_| Status::invalid_argument("scanner dirty usage snapshot request is too large to authenticate"))?;
        verify_tonic_canonical_body_digest(&request, &canonical)
            .map_err(|err| Status::permission_denied(format!("scanner dirty usage snapshot authentication failed: {err}")))?;
        if request.get_ref().protocol_version != rustfs_scanner::SCANNER_DIRTY_USAGE_SNAPSHOT_PROTOCOL_VERSION {
            return Err(Status::failed_precondition(format!(
                "unsupported scanner dirty usage snapshot request protocol {}",
                request.get_ref().protocol_version
            )));
        }
        if request.get_ref().challenge.len() != 16 {
            return Err(Status::invalid_argument("scanner dirty usage snapshot challenge must be 16 bytes"));
        }
        let challenge: [u8; 16] = request
            .into_inner()
            .challenge
            .as_ref()
            .try_into()
            .map_err(|_| Status::invalid_argument("scanner dirty usage snapshot challenge must be 16 bytes"))?;
        let store = self
            .resolve_object_store()
            .ok_or_else(|| Status::unavailable("storage layer is not initialized"))?;
        let snapshot = rustfs_scanner::scanner_dirty_usage_snapshot(rustfs_scanner::SCANNER_SCOPED_DIRTY_USAGE_ACK_MAX_ENTRIES);
        if snapshot.generation == u64::MAX {
            return Err(Status::resource_exhausted("scanner dirty usage generation is exhausted"));
        }
        let mut response = scanner_dirty_usage_snapshot_response(&store, snapshot).await?;
        let canonical = rustfs_protos::canonical_scanner_dirty_usage_snapshot_response_body(&challenge, &response)
            .map_err(|_| Status::internal("scanner dirty usage snapshot response is too large to authenticate"))?;
        response.response_proof = sign_tonic_rpc_response_proof(&canonical)
            .map_err(|_| Status::unavailable("scanner dirty usage snapshot response authentication is unavailable"))?
            .into();
        Ok(Response::new(response))
    }

    async fn acquire_scanner_publication_lease(
        &self,
        request: Request<ScannerPublicationLeaseRequest>,
    ) -> Result<Response<ScannerPublicationLeaseResponse>, Status> {
        let canonical = rustfs_protos::canonical_scanner_publication_lease_request_body(request.get_ref())
            .map_err(|_| Status::invalid_argument("scanner publication lease request is too large to authenticate"))?;
        verify_tonic_canonical_body_digest(&request, &canonical)
            .map_err(|err| Status::permission_denied(format!("scanner publication lease authentication failed: {err}")))?;
        if request.get_ref().challenge.len() != 16 {
            return Err(Status::invalid_argument("scanner publication lease challenge must be 16 bytes"));
        }
        if request.get_ref().ttl_ms != SCANNER_PUBLICATION_LEASE_TTL_MS {
            return Err(Status::invalid_argument("scanner publication lease TTL is unsupported"));
        }
        let session_id = rustfs_scanner::scanner_activity_epoch().to_string();
        if request.get_ref().expected_session_id != session_id {
            return Err(Status::failed_precondition("scanner publication lease session is stale"));
        }
        let validation_token = if request.get_ref().token.is_empty() {
            None
        } else {
            Some(
                Uuid::from_slice(request.get_ref().token.as_ref())
                    .map_err(|_| Status::invalid_argument("scanner publication lease token must be a UUID"))?,
            )
        };
        let challenge = request.get_ref().challenge.clone();
        let request = request.into_inner();
        let observational_only = request.observational_only;
        let store = self
            .resolve_object_store()
            .ok_or_else(|| Status::unavailable("storage layer is not initialized"))?;
        if store.id.is_nil() {
            return Err(Status::unavailable("storage owner identity is not initialized"));
        }
        let owner_id = store.id.to_string();
        let result = match validation_token {
            Some(token) => store
                .validate_scanner_publication_lease_with_purpose(token, request.expected_movement_generation, observational_only)
                .await
                .map(|()| (token, request.expected_movement_generation)),
            None => {
                store
                    .acquire_scanner_publication_lease_with_purpose(
                        request.expected_movement_generation,
                        Duration::from_millis(request.ttl_ms),
                        observational_only,
                    )
                    .await
            }
        };
        let mut response = match result {
            Ok((token, generation)) => ScannerPublicationLeaseResponse {
                success: true,
                token: token.as_bytes().to_vec().into(),
                movement_generation: generation,
                lease_ttl_ms: request.ttl_ms,
                error: None,
                response_proof: Bytes::new(),
                owner_id: owner_id.clone(),
                session_id: session_id.clone(),
                observational_only,
            },
            Err(err) => ScannerPublicationLeaseResponse {
                success: false,
                token: Bytes::new(),
                movement_generation: store.scanner_data_movement_generation(),
                lease_ttl_ms: 0,
                error: Some(rustfs_protos::proto_gen::node_service::Error {
                    code: 1,
                    error_info: err.to_string(),
                }),
                response_proof: Bytes::new(),
                owner_id: owner_id.clone(),
                session_id: session_id.clone(),
                observational_only,
            },
        };
        let response_body = rustfs_protos::canonical_scanner_publication_lease_response_body(&challenge, &response)
            .map_err(|_| Status::internal("scanner publication lease response is too large to authenticate"))?;
        response.response_proof = sign_tonic_rpc_response_proof(&response_body)
            .map_err(|_| Status::unavailable("scanner publication lease response authentication is unavailable"))?
            .into();
        Ok(Response::new(response))
    }

    async fn release_scanner_publication_lease(
        &self,
        request: Request<ScannerPublicationLeaseReleaseRequest>,
    ) -> Result<Response<ScannerPublicationLeaseReleaseResponse>, Status> {
        let canonical = rustfs_protos::canonical_scanner_publication_lease_release_request_body(request.get_ref())
            .map_err(|_| Status::invalid_argument("scanner publication lease release request is too large to authenticate"))?;
        verify_tonic_canonical_body_digest(&request, &canonical).map_err(|err| {
            Status::permission_denied(format!("scanner publication lease release authentication failed: {err}"))
        })?;
        if request.get_ref().challenge.len() != 16 {
            return Err(Status::invalid_argument("scanner publication lease challenge must be 16 bytes"));
        }
        let store = self
            .resolve_object_store()
            .ok_or_else(|| Status::unavailable("storage layer is not initialized"))?;
        if store.id.is_nil() {
            return Err(Status::unavailable("storage owner identity is not initialized"));
        }
        let owner_id = store.id.to_string();
        let session_id = rustfs_scanner::scanner_activity_epoch().to_string();
        if request.get_ref().owner_id != owner_id || request.get_ref().session_id != session_id {
            return Err(Status::failed_precondition("scanner publication lease owner or session is stale"));
        }
        let token = Uuid::from_slice(request.get_ref().token.as_ref())
            .map_err(|_| Status::invalid_argument("scanner publication lease token must be a UUID"))?;
        let challenge = request.get_ref().challenge.clone();
        let request = request.into_inner();
        let released = store.release_scanner_publication_lease(token).await;
        let mut response = ScannerPublicationLeaseReleaseResponse {
            success: released,
            error: (!released).then(|| rustfs_protos::proto_gen::node_service::Error {
                code: 1,
                error_info: "scanner publication lease is unknown or expired".to_string(),
            }),
            response_proof: Bytes::new(),
        };
        let response_body =
            rustfs_protos::canonical_scanner_publication_lease_release_response_body(&challenge, &request, &response)
                .map_err(|_| Status::internal("scanner publication lease response is too large to authenticate"))?;
        response.response_proof = sign_tonic_rpc_response_proof(&response_body)
            .map_err(|_| Status::unavailable("scanner publication lease response authentication is unavailable"))?
            .into();
        Ok(Response::new(response))
    }

    async fn refresh_iam_cache(
        &self,
        request: Request<RefreshIamCacheRequest>,
    ) -> Result<Response<RefreshIamCacheResponse>, Status> {
        self.apply_iam_cache_refresh(request).await
    }

    async fn mrf_lifecycle(&self, request: Request<MrfLifecycleRequest>) -> Result<Response<MrfLifecycleResponse>, Status> {
        if request.get_ref().command.len() > rustfs_protos::MRF_LIFECYCLE_MAX_COMMAND_BYTES
            || request.get_ref().topology_fingerprint.len() != 64
            || request.get_ref().node_id.len() != 64
            || request.get_ref().challenge.len() != 16
        {
            return Err(Status::invalid_argument("invalid MRF request bounds"));
        }
        let canonical = request
            .get_ref()
            .canonical_body()
            .map_err(|_| Status::invalid_argument("invalid MRF request size"))?;
        verify_tonic_canonical_body_digest(&request, &canonical)
            .map_err(|_| Status::permission_denied("MRF body authentication failed"))?;
        let request = request.into_inner();
        if !matches!(request.protocol_version, mrf::LEGACY_PROTOCOL_VERSION | mrf::MANAGEMENT_PROTOCOL_VERSION) {
            return Err(Status::unimplemented("unsupported MRF protocol version"));
        }
        let store = self
            .resolve_object_store()
            .ok_or_else(|| Status::unavailable("storage not initialized"))?;
        let endpoints = store
            .instance_endpoints()
            .ok_or_else(|| Status::unavailable("topology unavailable"))?;
        let fingerprint = heal::heal_topology_fingerprint(&endpoints).map_err(|_| Status::unavailable("topology unavailable"))?;
        if fingerprint != request.topology_fingerprint
            || !endpoints
                .get_nodes()
                .iter()
                .any(|node| node.is_local && mrf::node_id(&node.grid_host) == request.node_id)
        {
            return Err(Status::failed_precondition("MRF target topology changed"));
        }
        let operation: mrf::MrfOperation =
            serde_json::from_slice(&request.command).map_err(|_| Status::invalid_argument("invalid MRF command"))?;
        if operation.protocol_version() != request.protocol_version {
            return Err(Status::invalid_argument("MRF command does not match the protocol version"));
        }
        let result = mrf::execute(operation).await;
        let bytes = serde_json::to_vec(&result).map_err(|_| Status::internal("MRF result encoding failed"))?;
        if bytes.len() > rustfs_protos::MRF_LIFECYCLE_MAX_MESSAGE_BYTES / 2 {
            return Err(Status::resource_exhausted("MRF response exceeds budget"));
        }
        let mut response = MrfLifecycleResponse {
            protocol_version: request.protocol_version,
            result: bytes.into(),
            response_proof: Bytes::new(),
        };
        let canonical = rustfs_protos::canonical_mrf_lifecycle_response_body(&request, &response)
            .map_err(|_| Status::internal("MRF result authentication failed"))?;
        response.response_proof = sign_tonic_rpc_response_proof(&canonical)
            .map_err(|_| Status::unavailable("MRF result authentication unavailable"))?
            .into();
        Ok(Response::new(response))
    }

    async fn background_heal_status(
        &self,
        request: Request<BackgroundHealStatusRequest>,
    ) -> Result<Response<BackgroundHealStatusResponse>, Status> {
        if self.resolve_object_store().is_none() {
            return Ok(Response::new(BackgroundHealStatusResponse {
                success: false,
                bg_heal_state: Bytes::new(),
                error_info: Some("storage layer not initialized".to_string()),
                error_code: Some(ControlPlaneErrorCode::ControlPlaneErrorNotInitialized as i32),
            }));
        }
        let snapshot = heal::capture_node_heal_status(rustfs_scanner::scanner::BackgroundHealInfo::default()).await;
        match heal::encode_node_heal_status(&snapshot, request.into_inner().protocol_version) {
            Ok(bg_heal_state) => Ok(Response::new(BackgroundHealStatusResponse {
                success: true,
                bg_heal_state: bg_heal_state.into(),
                error_info: None,
                error_code: None,
            })),
            Err(err) => Ok(Response::new(BackgroundHealStatusResponse {
                success: false,
                bg_heal_state: Bytes::new(),
                error_info: Some(err),
                error_code: None,
            })),
        }
    }

    async fn replacement_recovery_status(
        &self,
        request: Request<ReplacementRecoveryStatusRequest>,
    ) -> Result<Response<ReplacementRecoveryStatusResponse>, Status> {
        if self.resolve_object_store().is_none() {
            return Ok(Response::new(ReplacementRecoveryStatusResponse {
                success: false,
                recovery_status: Bytes::new(),
                error_info: Some("storage layer not initialized".to_string()),
                error_code: Some(ControlPlaneErrorCode::ControlPlaneErrorNotInitialized as i32),
            }));
        }
        let snapshot = heal::capture_node_replacement_recovery_status().await;
        match heal::encode_node_replacement_recovery_status(&snapshot, request.into_inner().protocol_version) {
            Ok(recovery_status) => Ok(Response::new(ReplacementRecoveryStatusResponse {
                error_code: None,
                success: true,
                recovery_status: recovery_status.into(),
                error_info: None,
            })),
            Err(err) => Ok(Response::new(ReplacementRecoveryStatusResponse {
                error_code: None,
                success: false,
                recovery_status: Bytes::new(),
                error_info: Some(err),
            })),
        }
    }

    async fn peer_drive_admission(
        &self,
        request: Request<PeerDriveAdmissionRequest>,
    ) -> Result<Response<PeerDriveAdmissionResponse>, Status> {
        let host = request.into_inner().host;
        match crate::server::observe_peer_drive_admission(&host).await {
            Ok(drives) => Ok(Response::new(PeerDriveAdmissionResponse {
                success: true,
                drives: drives
                    .into_iter()
                    .map(|drive| PeerDriveAdmission {
                        pool_index: drive.pool_index,
                        set_index: drive.set_index,
                        disk_index: drive.disk_index,
                        online: drive.online,
                        runtime_state: drive.runtime_state,
                        host_online: drive.host_online,
                    })
                    .collect(),
                error_info: None,
                error_code: None,
            })),
            Err(err) => Ok(Response::new(PeerDriveAdmissionResponse {
                success: false,
                drives: Vec::new(),
                error_info: Some(err.to_string()),
                error_code: err
                    .not_initialized()
                    .then_some(ControlPlaneErrorCode::ControlPlaneErrorNotInitialized as i32),
            })),
        }
    }

    async fn get_metacache_listing(
        &self,
        _request: Request<GetMetacacheListingRequest>,
    ) -> Result<Response<GetMetacacheListingResponse>, Status> {
        Err(unimplemented_rpc("get_metacache_listing"))
    }

    async fn update_metacache_listing(
        &self,
        _request: Request<UpdateMetacacheListingRequest>,
    ) -> Result<Response<UpdateMetacacheListingResponse>, Status> {
        Err(unimplemented_rpc("update_metacache_listing"))
    }

    async fn reload_pool_meta(
        &self,
        request: Request<ReloadPoolMetaRequest>,
    ) -> Result<Response<ReloadPoolMetaResponse>, Status> {
        verify_node_mutation_body(&request, "reload pool metadata")?;
        let Some(store) = self.resolve_object_store() else {
            return Ok(Response::new(ReloadPoolMetaResponse {
                success: false,
                error_info: Some("errServerNotInitialized".to_string()),
                error_code: Some(ControlPlaneErrorCode::ControlPlaneErrorNotInitialized as i32),
            }));
        };
        // Recover missing workers only after the reload merged newer state; a
        // stale or duplicate reload must not spawn workers for an older generation.
        match store.reload_pool_meta().await {
            Ok(true) => match store.spawn_missing_local_decommission_routines().await {
                Ok(_) => Ok(Response::new(ReloadPoolMetaResponse {
                    error_code: None,
                    success: true,
                    error_info: None,
                })),
                Err(err) => Ok(Response::new(ReloadPoolMetaResponse {
                    error_code: None,
                    success: false,
                    error_info: Some(err.to_string()),
                })),
            },
            Ok(false) => Ok(Response::new(ReloadPoolMetaResponse {
                error_code: None,
                success: true,
                error_info: None,
            })),
            Err(err) => Ok(Response::new(ReloadPoolMetaResponse {
                error_code: None,
                success: false,
                error_info: Some(err.to_string()),
            })),
        }
    }

    async fn stop_rebalance(&self, request: Request<StopRebalanceRequest>) -> Result<Response<StopRebalanceResponse>, Status> {
        verify_node_mutation_body(&request, "stop rebalance")?;
        let Some(store) = self.resolve_object_store() else {
            return Ok(Response::new(StopRebalanceResponse {
                success: false,
                error_info: Some("errServerNotInitialized".to_string()),
                error_code: Some(ControlPlaneErrorCode::ControlPlaneErrorNotInitialized as i32),
            }));
        };

        let expected_rebalance_id = request.into_inner().expected_rebalance_id;
        let expected_rebalance_id = (!expected_rebalance_id.is_empty()).then_some(expected_rebalance_id);

        Ok(Response::new(stop_rebalance_response(
            store.stop_rebalance_for_id(expected_rebalance_id.as_deref()).await,
        )))
    }

    #[tracing::instrument(skip_all, fields(start_rebalance))]
    async fn load_rebalance_meta(
        &self,
        request: Request<LoadRebalanceMetaRequest>,
    ) -> Result<Response<LoadRebalanceMetaResponse>, Status> {
        verify_node_mutation_body(&request, "load rebalance metadata")?;
        let LoadRebalanceMetaRequest { start_rebalance } = request.into_inner();
        let Some(store) = self.resolve_object_store() else {
            log_load_rebalance_meta_rejected!("server_not_initialized", start_rebalance);
            return Ok(Response::new(LoadRebalanceMetaResponse {
                success: false,
                error_info: Some("errServerNotInitialized".to_string()),
                error_code: Some(ControlPlaneErrorCode::ControlPlaneErrorNotInitialized as i32),
            }));
        };

        store.load_rebalance_meta().await.map_err(|err| {
            log_load_rebalance_meta_failed!("load_rebalance_meta_failed", start_rebalance, err);
            Status::internal(err.to_string())
        })?;
        log_load_rebalance_meta_response_emitted!(start_rebalance);

        if start_rebalance {
            if let Some(mode) = crate::pool_reload::active_maintenance_mode_reconciled(self.server_ctx.as_ref()).await {
                let message = format!("cannot start rebalance while cluster pool maintenance mode ({}) is active", mode.as_str());
                return Ok(Response::new(LoadRebalanceMetaResponse {
                    error_code: None,
                    success: false,
                    error_info: Some(message),
                }));
            }
            log_background_rebalance_task_spawned!(start_rebalance);
            if let Some(message) =
                background_rebalance_start_error_message(retry_rebalance_start_fleet_proof(|| store.start_rebalance()).await)
            {
                error!(
                    event = EVENT_RPC_BACKGROUND_TASK_FAILED,
                    component = LOG_COMPONENT_STORAGE,
                    subsystem = LOG_SUBSYSTEM_REBALANCE,
                    operation = "start_rebalance",
                    state = "failed",
                    start_rebalance,
                    error = %message,
                    "node rpc background task failed"
                );
                return Ok(Response::new(LoadRebalanceMetaResponse {
                    error_code: None,
                    success: false,
                    error_info: Some(message),
                }));
            }
        }

        Ok(Response::new(LoadRebalanceMetaResponse {
            error_code: None,
            success: true,
            error_info: None,
        }))
    }

    async fn start_decommission(
        &self,
        request: Request<StartDecommissionRequest>,
    ) -> Result<Response<StartDecommissionResponse>, Status> {
        verify_node_mutation_body(&request, "start decommission")?;
        let Some(store) = self.resolve_object_store() else {
            return Ok(Response::new(StartDecommissionResponse {
                success: false,
                error_info: Some("errServerNotInitialized".to_string()),
                error_code: Some(ControlPlaneErrorCode::ControlPlaneErrorNotInitialized as i32),
            }));
        };
        if matches!(
            crate::pool_reload::active_maintenance_mode_reconciled(self.server_ctx.as_ref()).await,
            Some(crate::storage_api::pool_reload::TopologyReloadMode::Expand)
        ) {
            return Ok(Response::new(start_decommission_failure_response(Error::other(
                "cannot start pool decommission while pool expansion maintenance mode is active",
            ))));
        }

        let mut indices = Vec::with_capacity(request.get_ref().pool_indices.len());
        for idx in request.into_inner().pool_indices {
            indices.push(
                usize::try_from(idx)
                    .map_err(|_| Status::invalid_argument(format!("decommission pool index {idx} exceeds local range")))?,
            );
        }

        match store.decommission(CancellationToken::new(), indices.clone()).await {
            Ok(()) => Ok(Response::new(StartDecommissionResponse {
                error_code: None,
                success: true,
                error_info: None,
            })),
            Err(err) => {
                warn!(
                    error = %err,
                    pool_indices = ?indices,
                    "peer start_decommission RPC failed"
                );
                Ok(Response::new(start_decommission_failure_response(err)))
            }
        }
    }

    async fn cancel_decommission(
        &self,
        request: Request<CancelDecommissionRequest>,
    ) -> Result<Response<CancelDecommissionResponse>, Status> {
        verify_node_mutation_body(&request, "cancel decommission")?;
        let Some(store) = runtime_sources::current_object_store_handle() else {
            return Ok(Response::new(CancelDecommissionResponse {
                success: false,
                error_info: Some("errServerNotInitialized".to_string()),
                error_code: Some(ControlPlaneErrorCode::ControlPlaneErrorNotInitialized as i32),
            }));
        };

        let idx = usize::try_from(request.into_inner().pool_index)
            .map_err(|_| Status::invalid_argument("decommission pool index exceeds local range"))?;
        if let Err(err) = ensure_rpc_decommission_local_leader(&store, idx) {
            return Ok(Response::new(CancelDecommissionResponse {
                error_code: None,
                success: false,
                error_info: Some(err.to_string()),
            }));
        }

        match store.decommission_cancel(idx).await {
            Ok(()) => Ok(Response::new(CancelDecommissionResponse {
                error_code: None,
                success: true,
                error_info: None,
            })),
            Err(err) => Ok(Response::new(CancelDecommissionResponse {
                error_code: None,
                success: false,
                error_info: Some(err.to_string()),
            })),
        }
    }

    async fn clear_decommission(
        &self,
        request: Request<ClearDecommissionRequest>,
    ) -> Result<Response<ClearDecommissionResponse>, Status> {
        verify_node_mutation_body(&request, "clear decommission")?;
        let Some(store) = runtime_sources::current_object_store_handle() else {
            return Ok(Response::new(ClearDecommissionResponse {
                success: false,
                error_info: Some("errServerNotInitialized".to_string()),
                error_code: Some(ControlPlaneErrorCode::ControlPlaneErrorNotInitialized as i32),
            }));
        };

        let idx = usize::try_from(request.into_inner().pool_index)
            .map_err(|_| Status::invalid_argument("decommission pool index exceeds local range"))?;
        if let Err(err) = ensure_rpc_decommission_local_leader(&store, idx) {
            return Ok(Response::new(ClearDecommissionResponse {
                error_code: None,
                success: false,
                error_info: Some(err.to_string()),
            }));
        }

        match store.clear_decommission(idx).await {
            Ok(()) => Ok(Response::new(ClearDecommissionResponse {
                error_code: None,
                success: true,
                error_info: None,
            })),
            Err(err) => Ok(Response::new(ClearDecommissionResponse {
                error_code: None,
                success: false,
                error_info: Some(err.to_string()),
            })),
        }
    }

    async fn tier_daily_stats(
        &self,
        request: Request<TierDailyStatsRequest>,
    ) -> Result<Response<TierDailyStatsResponse>, Status> {
        self.handle_tier_daily_stats(request).await
    }

    async fn load_transition_tier_config(
        &self,
        request: Request<LoadTransitionTierConfigRequest>,
    ) -> Result<Response<LoadTransitionTierConfigResponse>, Status> {
        verify_node_mutation_body(&request, "load transition tier config")?;
        let Some(store) = self.resolve_object_store() else {
            return Ok(Response::new(LoadTransitionTierConfigResponse {
                success: false,
                error_info: Some("errServerNotInitialized".to_string()),
                error_code: Some(ControlPlaneErrorCode::ControlPlaneErrorNotInitialized as i32),
            }));
        };

        match reload_transition_tier_config(store).await {
            Ok(_) => Ok(Response::new(LoadTransitionTierConfigResponse {
                error_code: None,
                success: true,
                error_info: None,
            })),
            Err(err) => Ok(Response::new(LoadTransitionTierConfigResponse {
                error_code: None,
                success: false,
                error_info: Some(err.to_string()),
            })),
        }
    }
}

#[cfg(test)]
#[allow(unused_imports)]
mod tests {
    #[tokio::test(start_paused = true)]
    async fn usage_watch_receiver_bounds_bursts_without_rejecting_queued_work() {
        let admission = tokio::sync::Semaphore::new(8);
        let workers = tokio::sync::Semaphore::new(4);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut active = Vec::new();
        for _ in 0..4 {
            active.push(
                super::acquire_scanner_usage_watch_admission(&admission, &workers, deadline)
                    .await
                    .expect("first four watch requests run"),
            );
        }
        let mut queued = Vec::new();
        for _ in 0..4 {
            let mut waiting = Box::pin(super::acquire_scanner_usage_watch_admission(&admission, &workers, deadline));
            assert!(
                futures::poll!(waiting.as_mut()).is_pending(),
                "a bounded burst waits instead of self-rejecting"
            );
            queued.push(waiting);
        }
        assert_eq!(admission.available_permits(), 0);
        assert_eq!(workers.available_permits(), 0);
        let overflow = super::acquire_scanner_usage_watch_admission(&admission, &workers, deadline)
            .await
            .expect_err("a ninth request cannot enlarge the bounded queue");
        assert_eq!(overflow.code(), tonic::Code::ResourceExhausted);
        drop(active);
        let resumed = futures_util::future::join_all(queued).await;
        assert!(resumed.iter().all(Result::is_ok));
        assert_eq!(workers.available_permits(), 0);
        drop(resumed);
        assert_eq!(admission.available_permits(), 8);
        assert_eq!(workers.available_permits(), 4);

        let held = workers.acquire_many(4).await.expect("hold all processing slots");
        let mut expired = Box::pin(super::acquire_scanner_usage_watch_admission(&admission, &workers, deadline));
        assert!(futures::poll!(expired.as_mut()).is_pending());
        tokio::time::advance(std::time::Duration::from_secs(5)).await;
        let error = expired.await.expect_err("admission shares the original operation deadline");
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(admission.available_permits(), 8, "timed-out waiters release admission");
        drop(held);
        assert_eq!(workers.available_permits(), 4);
    }

    use super::{
        CollectMetricsOpts, DiskStore, Error, HEAL_CONTROL_PAYLOAD_MAX_SIZE, KMS_SIGNAL_SUBSYSTEM, MetricType, Node as _,
        NodeService, PEER_RESTDRY_RUN, PEER_RESTSIGNAL, PEER_RESTSUB_SYS, SCANNER_ACTIVITY_LEGACY_PROTOCOL_VERSION,
        SCANNER_ACTIVITY_PREVIOUS_PROTOCOL_VERSION, SCANNER_PUBLICATION_LEASE_TTL_MS, SERVICE_SIGNAL_REFRESH_CONFIG,
        SERVICE_SIGNAL_RELOAD_DYNAMIC, STORAGE_CLASS_SUB_SYS, admit_heal_control_replay,
        background_rebalance_start_error_message, execute_heal_control_envelope_with_manager,
        initialize_heal_topology_fingerprint, initialize_heal_topology_fingerprint_with_probe,
        is_rebalance_start_fleet_proof_retryable, legacy_scanner_activity_response, make_heal_control_server,
        make_heal_control_server_with_cache, make_server, make_server_for_context, make_tier_mutation_control_server_for_context,
        previous_scanner_activity_response, remove_heal_control_replay, retry_rebalance_start_fleet_proof,
        scanner_activity_response_v7, scanner_activity_response_v8, start_decommission_failure_response, stop_rebalance_response,
        validate_admin_heal_control_start,
    };
    use crate::storage::rpc::node_service::heal::heal_topology_fingerprint;
    use crate::storage::storage_api::ecstore_disk::{
        DiskAPI as _, MULTIPART_SOURCE_ABORT_V2_PROTOCOL_VERSION, MULTIPART_SOURCE_PROTOCOL_VERSION, MultipartSourceOperation,
        RUSTFS_META_MULTIPART_BUCKET, RUSTFS_META_TMP_BUCKET, capture_source_condition, require_source_condition,
        strip_native_controls,
    };
    use crate::storage::storage_api::rpc_consumer::node_service::{DiskError, HealBucketInfo};
    use crate::storage::storage_api::set_tonic_canonical_body_digest;
    use crate::storage::storage_api::{
        Endpoint,
        ecstore_layout::{EndpointServerPools, Endpoints, PoolEndpoints},
    };
    use bytes::Bytes;
    use rustfs_heal::heal::{
        manager::HealManager,
        resume::{ReplacementTargetIdentity, ResumeManager, ResumeUtils},
        storage::{ECStoreHealStorage, HealStorageAPI, ReplacementResumeDisk},
    };
    use rustfs_iam::{
        store::{
            Store as _,
            object::{IAM_CONFIG_PREFIX, ObjectStore},
        },
        sys::NewServiceAccountOpts,
    };
    use rustfs_kms::KmsServiceManager;
    use rustfs_protos::CanonicalMutationBody as _;
    use rustfs_protos::models::PingBodyBuilder;
    use rustfs_protos::proto_gen::node_service::scanner_control_service_server::ScannerControlService as _;
    use rustfs_protos::proto_gen::node_service::{
        BackgroundHealStatusRequest, BatchGenerallyLockRequest, CancelDecommissionRequest, CheckPartsRequest,
        ClearDecommissionRequest, CompareAndUpdateFileRequest, ControlPlaneErrorCode, DeleteBucketMetadataRequest,
        DeleteBucketRequest, DeletePathsRequest, DeletePolicyRequest, DeleteRequest, DeleteServiceAccountRequest,
        DeleteUserRequest, DeleteVersionRequest, DeleteVersionsRequest, DeleteVolumeRequest, DiskInfoRequest,
        DownloadProfileDataRequest, EngineCallRequest, GenerallyLockRequest, GetAllBucketStatsRequest, GetBucketInfoRequest,
        GetBucketStatsDataRequest, GetCpusRequest, GetMemInfoRequest, GetMetacacheListingRequest, GetMetricsRequest,
        GetNetInfoRequest, GetOsInfoRequest, GetPartitionsRequest, GetProcInfoRequest, GetSeLinuxInfoRequest,
        GetSrMetricsDataRequest, GetSysConfigRequest, GetSysErrorsRequest, GuardedDeleteVersionsRequest, HealBucketRequest,
        HealControlRequest, HealControlResponse, ListBucketRequest, ListDirRequest, ListVolumesRequest,
        LoadBucketMetadataRequest, LoadGroupRequest, LoadPolicyMappingRequest, LoadPolicyRequest, LoadRebalanceMetaRequest,
        LoadServiceAccountRequest, LoadTransitionTierConfigRequest, LoadUserRequest, LocalStorageInfoRequest, MakeBucketRequest,
        MakeVolumeRequest, MakeVolumesRequest, MrfLifecycleRequest, Mss, PingRequest, PoolMetaNativeRecoveryRequest,
        PreparePartTransactionRequest, ReadAllRequest, ReadAtRequest, ReadMultipleRequest, ReadVersionRequest, ReadXlRequest,
        RecoverDeleteTransactionRequest, RecoverMultipartSourceRequest, RefreshIamCacheRequest, ReloadPoolMetaRequest,
        ReloadSiteReplicationConfigRequest, RenameDataBatchItem, RenameDataBatchRequest, RenameDataRequest, RenameFileRequest,
        RenamePartRequest, ScannerActivityRequest, ScannerDirtyUsageSnapshotRequest, ScannerPublicationLeaseReleaseRequest,
        ScannerPublicationLeaseRequest, ServerInfoRequest, SettlePartTransactionRequest, SignalServiceRequest,
        SnapshotLeaseReleaseRequest, SnapshotLeaseRenewRequest, SnapshotLeaseRequest, StartDecommissionRequest,
        StartProfilingRequest, StatVolumeRequest, StopRebalanceRequest, TierMutationAbortRequest, TierMutationFailureClass,
        TierMutationPeerState, TierMutationPrepareRequest, UpdateMetacacheListingRequest, UpdateMetadataRequest,
        VerifyFileRequest, WriteAllRequest, WriteFormatControlRequest, WriteMetadataRequest, WriteRequest,
        heal_control_service_client::HealControlServiceClient,
        heal_control_service_server::{HealControlService as _, HealControlServiceServer},
        node_service_client::NodeServiceClient,
        node_service_server::NodeServiceServer,
        tier_mutation_control_service_server::TierMutationControlService as _,
    };
    use std::{
        collections::{HashMap, HashSet},
        sync::Arc,
    };
    use time::OffsetDateTime;
    use tokio::net::TcpListener;
    use tokio::time::Duration;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::{Request, Response, Status};
    use uuid::Uuid;

    const DISK_MUTATION_RPC_METHODS: [&str; 37] = [
        "renamedata",
        "renamedatabatch",
        "renamemultipartdata",
        "recovermultipartsource",
        "renamedataatincarnation",
        "renamedatawithquotafence",
        "renamedatawithpoolmetacas",
        "undopoolmetawrite",
        "undofailedoverwrite",
        "poolmetanativerecovery",
        "writemetadataatincarnation",
        "deleteatincarnation",
        "deleteversionatincarnation",
        "deleteversion",
        "deleteretiredmarker",
        "deleteversions",
        "guardeddeleteversions",
        "writemetadata",
        "updatemetadata",
        "writeall",
        "writeformatcontrol",
        "compareandupdatefile",
        "delete",
        "deletepaths",
        "renamefile",
        "renamepart",
        "prepareparttransaction",
        "settleparttransaction",
        "recoverdeletetransaction",
        "deletevolume",
        "makevolume",
        "makevolumes",
        "acquiresnapshotlease",
        "acquirequotamutationfence",
        "renewsnapshotlease",
        "releasesnapshotlease",
        "releasequotamutationfence",
    ];

    fn normalized_rpc_method(method: &str) -> String {
        method.replace('_', "").to_ascii_lowercase()
    }

    fn node_service_auth_policies() -> HashMap<String, &'static str> {
        const POLICY_MARKER: &str = "// auth-policy: ";

        let schema = include_str!("../../../../crates/protos/src/node.proto");
        let service = schema
            .split_once("service NodeService {")
            .expect("NodeService must exist in node.proto")
            .1
            .split_once("\n}")
            .expect("NodeService must have a closing brace")
            .0;
        let mut policies = HashMap::new();
        for declaration in service.lines().filter_map(|line| line.trim().strip_prefix("rpc ")) {
            let (rpc, policy) = declaration
                .split_once(POLICY_MARKER)
                .expect("every NodeService RPC must declare an auth-policy beside its proto definition");
            let method = rpc.split_once('(').expect("RPC declaration must have a request type").0;
            assert!(
                policies.insert(normalized_rpc_method(method), policy.trim()).is_none(),
                "duplicate NodeService RPC {method}",
            );
        }
        assert!(!policies.is_empty(), "NodeService must declare RPC methods");
        policies
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rename_data_batch_requires_explicit_enable_and_body_digest() {
        let request = || {
            Request::new(RenameDataBatchRequest {
                src_volume: "src".to_owned(),
                src_path: "object".to_owned(),
                dst_volume: "dst".to_owned(),
                dst_path: "object".to_owned(),
                items: vec![RenameDataBatchItem {
                    item_index: 0,
                    disk: "disk".to_owned(),
                    file_info_msgpack: vec![0x80].into(),
                }],
            })
        };

        temp_env::async_with_vars([("RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH", Some("false"))], async {
            let error = match make_server().rename_data_batch(request()).await {
                Err(error) => error,
                Ok(_) => panic!("disabled batch must be unimplemented"),
            };
            assert_eq!(error.code(), tonic::Code::Unimplemented);
        })
        .await;
        for val in [None, Some("true")] {
            temp_env::async_with_vars([("RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH", val)], async {
                let error = match make_server().rename_data_batch(request()).await {
                    Err(error) => error,
                    Ok(_) => panic!("unsigned batch must fail closed"),
                };
                assert_eq!(error.code(), tonic::Code::PermissionDenied);
            })
            .await;
        }
    }

    #[test]
    fn every_node_service_rpc_declares_an_auth_policy() {
        const VALID_POLICIES: [&str; 4] = ["body-bound", "read-only", "streaming", "unimplemented"];

        for (method, policy) in node_service_auth_policies() {
            assert!(
                VALID_POLICIES.contains(&policy),
                "NodeService RPC {method} has unsupported auth-policy {policy:?}",
            );
        }
    }

    #[test]
    fn start_decommission_failure_response_preserves_invalid_argument_reason() {
        let reason = "durable unresolved-entry recovery requires pool metadata V2 or V3";
        let response = start_decommission_failure_response(Error::InvalidArgument(
            "decommission".to_string(),
            "pool-metadata-version".to_string(),
            reason.to_string(),
        ));

        assert!(!response.success);
        assert_eq!(response.error_info.as_deref(), Some(reason));
        assert_eq!(response.error_code, Some(ControlPlaneErrorCode::ControlPlaneErrorInvalidArgument as i32));
    }

    #[test]
    fn start_decommission_failure_response_preserves_service_unavailable_for_transient_contention() {
        let lock_err = Error::Lock(rustfs_lock::LockError::timeout(
            ".rustfs.sys/pool.bin@latest",
            std::time::Duration::from_secs(5),
        ));
        let response = start_decommission_failure_response(lock_err);
        assert!(!response.success);
        assert_eq!(
            response.error_code,
            Some(ControlPlaneErrorCode::ControlPlaneErrorServiceUnavailable as i32)
        );
        assert!(
            response
                .error_info
                .as_deref()
                .is_some_and(|msg| msg.contains(".rustfs.sys/pool.bin@latest")),
            "{:?}",
            response.error_info
        );

        for retryable_err in [
            Error::SlowDown,
            Error::Timeout,
            Error::TooManyOpenFiles,
            Error::NamespaceLockQuorumUnavailable {
                mode: "write",
                bucket: ".rustfs.sys".to_string(),
                object: "pool.bin".to_string(),
                required: 3,
                achieved: 1,
            },
        ] {
            let response = start_decommission_failure_response(retryable_err);
            assert!(!response.success);
            assert_eq!(
                response.error_code,
                Some(ControlPlaneErrorCode::ControlPlaneErrorServiceUnavailable as i32)
            );
        }
    }

    struct HealControlMockStorage;

    #[async_trait::async_trait]
    impl HealStorageAPI for HealControlMockStorage {
        async fn get_object_meta(
            &self,
            _bucket: &str,
            _object: &str,
        ) -> rustfs_heal::Result<Option<rustfs_heal::heal::storage::HealObjectInfo>> {
            Ok(None)
        }

        async fn ec_decode_rebuild(&self, _bucket: &str, _object: &str) -> rustfs_heal::Result<Vec<u8>> {
            Ok(Vec::new())
        }

        async fn get_bucket_info(&self, _bucket: &str) -> rustfs_heal::Result<Option<HealBucketInfo>> {
            Ok(None)
        }

        async fn list_buckets_for_admin_heal(
            &self,
            _selector: Option<crate::storage::storage_api::contract::admin::DiskSetSelector>,
        ) -> rustfs_heal::Result<Vec<HealBucketInfo>> {
            self.list_buckets().await
        }

        async fn list_buckets(&self) -> rustfs_heal::Result<Vec<HealBucketInfo>> {
            Ok(Vec::new())
        }

        async fn object_exists(&self, _bucket: &str, _object: &str) -> rustfs_heal::Result<bool> {
            Ok(false)
        }

        async fn heal_object(
            &self,
            _bucket: &str,
            _object: &str,
            _version_id: Option<&str>,
            _opts: &rustfs_heal_contracts::heal_channel::HealOpts,
        ) -> rustfs_heal::Result<(rustfs_madmin::heal_commands::HealResultItem, Option<rustfs_heal::Error>)> {
            Ok((rustfs_madmin::heal_commands::HealResultItem::default(), None))
        }

        async fn heal_bucket(
            &self,
            _bucket: &str,
            _opts: &rustfs_heal_contracts::heal_channel::HealOpts,
        ) -> rustfs_heal::Result<rustfs_madmin::heal_commands::HealResultItem> {
            Ok(rustfs_madmin::heal_commands::HealResultItem::default())
        }

        async fn heal_format(
            &self,
            _dry_run: bool,
        ) -> rustfs_heal::Result<(rustfs_madmin::heal_commands::HealResultItem, Option<rustfs_heal::Error>)> {
            Ok((rustfs_madmin::heal_commands::HealResultItem::default(), None))
        }

        async fn list_objects_for_heal_page(
            &self,
            _bucket: &str,
            _prefix: &str,
            _continuation_token: Option<&str>,
            _include_lifecycle_object_info: bool,
        ) -> rustfs_heal::Result<(Vec<rustfs_heal::heal::storage::HealListItem>, Option<String>, bool)> {
            Ok((Vec::new(), None, false))
        }

        async fn get_disk_for_resume(&self, _set_disk_id: &str) -> rustfs_heal::Result<DiskStore> {
            Err(rustfs_heal::Error::other("not implemented in heal control test"))
        }
    }

    fn create_test_node_service() -> NodeService {
        make_server()
    }

    #[tokio::test]
    async fn heal_control_replay_cache_singleflights_only_matching_request_ids() {
        let mut cache = HashMap::new();
        let first = admit_heal_control_replay(&mut cache, "request-1", &[1; 32], 200, 100).unwrap();
        let exact = admit_heal_control_replay(&mut cache, "request-1", &[1; 32], 200, 100).unwrap();
        assert!(Arc::ptr_eq(&first, &exact));

        let collision = admit_heal_control_replay(&mut cache, "request-1", &[2; 32], 200, 100)
            .expect_err("one request ID must not identify two commands");
        assert_eq!(collision.code(), tonic::Code::AlreadyExists);

        remove_heal_control_replay(&mut cache, "request-1", &first);
        assert!(!cache.contains_key("request-1"), "completed query results must not remain cached");

        let second = admit_heal_control_replay(&mut cache, "request-2", &[2; 32], 300, 100).unwrap();
        let first_execution = first.result.lock().await;
        let _second_execution = tokio::time::timeout(Duration::from_millis(50), second.result.lock())
            .await
            .expect("a different request ID must not wait behind the first request");

        drop(first_execution);
        drop(_second_execution);
        drop(exact);
        drop(first);
        drop(second);
        let _third = admit_heal_control_replay(&mut cache, "request-3", &[3; 32], 400, 300).unwrap();
        assert!(!cache.contains_key("request-1"), "expired idle entries must be purged before admission");
    }

    #[test]
    fn heal_control_admin_start_rejects_automatic_replacement_endpoints() {
        let mut request = rustfs_heal_contracts::heal_channel::create_heal_request(
            String::new(),
            None,
            false,
            Some(rustfs_heal_contracts::heal_channel::HealChannelPriority::High),
        );
        request.source = rustfs_heal_contracts::heal_channel::HealRequestSource::Admin;
        request.recursive = Some(true);
        request.heal_endpoints = vec!["/mnt/replacement".to_string()];

        let err = validate_admin_heal_control_start(&request, &heal_control_test_endpoints_with_coordinator("node-d", true))
            .expect_err("admin heal-control must not accept automatic replacement targets");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    fn heal_start_retry_fixture() -> (
        Arc<HealManager>,
        rustfs_heal_contracts::heal_channel::HealChannelRequest,
        rustfs_protos::heal_control::RequestMetadata,
    ) {
        let manager = Arc::new(HealManager::new_without_root_recovery_for_test(Arc::new(HealControlMockStorage), None));
        let mut request = rustfs_heal_contracts::heal_channel::create_heal_request(
            "bucket".to_string(),
            Some("prefix".to_string()),
            true,
            None,
        );
        request.source = rustfs_heal_contracts::heal_channel::HealRequestSource::Admin;
        request.recursive = Some(true);
        let now = i64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000).expect("fixture clock fits in i64");
        let metadata = rustfs_protos::heal_control::RequestMetadata::new(*Uuid::new_v4().as_bytes(), now, now + 30_000, 7);
        (manager, request, metadata)
    }

    #[derive(Clone, Copy)]
    enum HealControlTransportFault {
        None,
        DropBeforeAdmission,
        DropAfterAdmission,
    }

    struct HealControlTransportFaultService {
        manager: Arc<HealManager>,
        fingerprint: String,
        coordinator_epoch: u64,
        fault: HealControlTransportFault,
    }

    #[tonic::async_trait]
    impl rustfs_protos::proto_gen::node_service::heal_control_service_server::HealControlService
        for HealControlTransportFaultService
    {
        async fn heal_control(&self, request: Request<HealControlRequest>) -> Result<Response<HealControlResponse>, Status> {
            let command = request.get_ref().command.to_vec();
            let body = rustfs_protos::canonical_heal_control_request_body(
                request.get_ref().version,
                &request.get_ref().topology_fingerprint,
                &request.get_ref().command,
            )
            .map_err(|_| Status::invalid_argument("heal control request length cannot be represented"))?;
            crate::storage::storage_api::verify_tonic_canonical_body_digest(&request, &body)
                .map_err(|err| Status::permission_denied(format!("heal control authentication failed: {err}")))?;
            if request.get_ref().version != rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION {
                return Err(Status::failed_precondition("unsupported heal control protocol version"));
            }
            if request.get_ref().topology_fingerprint != self.fingerprint {
                return Err(Status::failed_precondition("heal control topology does not match"));
            }
            if matches!(self.fault, HealControlTransportFault::DropBeforeAdmission) {
                return Err(Status::unavailable("transport failed before heal admission"));
            }

            let envelope = rustfs_protos::heal_control::decode_envelope(&command).map_err(Status::invalid_argument)?;
            let result = execute_heal_control_envelope_with_manager(
                envelope,
                self.coordinator_epoch,
                Some(Arc::clone(&self.manager)),
                &heal_control_test_endpoints_with_coordinator("node-d", true),
            )
            .await?;
            if matches!(self.fault, HealControlTransportFault::DropAfterAdmission) {
                return Err(Status::unavailable("transport failed after heal admission"));
            }

            let canonical_response = rustfs_protos::canonical_heal_control_response_body(
                request.get_ref().version,
                &self.fingerprint,
                &command,
                &result,
            )
            .map_err(|_| Status::internal("heal control response length cannot be represented"))?;
            let response_proof = crate::storage::storage_api::sign_tonic_rpc_response_proof(&canonical_response)
                .map_err(|_| Status::internal("heal control response proof is unavailable"))?;
            Ok(Response::new(HealControlResponse {
                success: true,
                result: result.into(),
                error_info: None,
                response_proof: response_proof.into(),
            }))
        }
    }

    async fn connect_faulty_heal_control_client(
        manager: Arc<HealManager>,
        fingerprint: &str,
        coordinator_epoch: u64,
        fault: HealControlTransportFault,
    ) -> Option<HealControlServiceClient<tonic::transport::Channel>> {
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return None,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = listener.local_addr().expect("listener local address should be available");
        let service = HealControlTransportFaultService {
            manager,
            fingerprint: fingerprint.to_string(),
            coordinator_epoch,
            fault,
        };

        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(
                    HealControlServiceServer::new(service)
                        .max_decoding_message_size(rustfs_protos::HEAL_CONTROL_RPC_MAX_MESSAGE_SIZE)
                        .max_encoding_message_size(rustfs_protos::HEAL_CONTROL_RPC_MAX_MESSAGE_SIZE),
                )
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .expect("faulty heal control transport server should run");
        });

        Some(
            HealControlServiceClient::connect(format!("http://{addr}"))
                .await
                .expect("faulty heal control test client should connect"),
        )
    }

    fn signed_heal_control_request(fingerprint: &str, command: Vec<u8>) -> Request<HealControlRequest> {
        let mut request = Request::new(HealControlRequest {
            version: rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            topology_fingerprint: fingerprint.to_string(),
            command: command.into(),
        });
        request.set_timeout(rustfs_protos::heal_control_execution_timeout());
        let body = rustfs_protos::canonical_heal_control_request_body(
            request.get_ref().version,
            &request.get_ref().topology_fingerprint,
            &request.get_ref().command,
        )
        .expect("heal control transport request should encode");
        set_tonic_canonical_body_digest(&mut request, &body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut request);
        request
    }

    async fn call_heal_control_transport(
        client: &mut HealControlServiceClient<tonic::transport::Channel>,
        fingerprint: &str,
        command: Vec<u8>,
    ) -> Result<Vec<u8>, Status> {
        let response = client
            .heal_control(signed_heal_control_request(fingerprint, command.clone()))
            .await?
            .into_inner();
        if !response.success {
            return Err(Status::unknown(
                response
                    .error_info
                    .unwrap_or_else(|| "peer heal control failed without an error".to_string()),
            ));
        }
        let canonical_response = rustfs_protos::canonical_heal_control_response_body(
            rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            fingerprint,
            &command,
            &response.result,
        )
        .map_err(|_| Status::internal("heal control response length cannot be represented"))?;
        crate::storage::storage_api::verify_tonic_rpc_response_proof(&canonical_response, &response.response_proof)
            .map_err(|err| Status::permission_denied(format!("heal control response proof failed: {err}")))?;
        Ok(response.result.to_vec())
    }

    fn encode_transport_start(
        request: rustfs_heal_contracts::heal_channel::HealChannelRequest,
        metadata: rustfs_protos::heal_control::RequestMetadata,
    ) -> Vec<u8> {
        let envelope = rustfs_protos::heal_control::Envelope::start(request, metadata).expect("valid start envelope");
        rustfs_protos::heal_control::encode_envelope(&envelope).expect("valid start command should encode")
    }

    fn decode_transport_start_outcome(
        result: &[u8],
        request_id: &str,
        coordinator_epoch: u64,
    ) -> rustfs_protos::heal_control::Outcome {
        rustfs_protos::heal_control::decode_result(result)
            .and_then(|result| result.into_outcome(request_id, coordinator_epoch))
            .expect("heal-control start response should carry a matching canonical receipt")
    }

    #[tokio::test]
    async fn heal_selector_rejection_preserves_existing_task_and_replay_state() {
        let (manager, request, metadata) = heal_start_retry_fixture();
        let endpoints = heal_control_test_endpoints_with_coordinator("node-d", true);
        let original_id = request.id.clone();
        let original = rustfs_protos::heal_control::Envelope::start(request.clone(), metadata).expect("valid original start");
        execute_heal_control_envelope_with_manager(original, metadata.coordinator_epoch, Some(manager.clone()), &endpoints)
            .await
            .expect("original heal should be admitted");
        for (pool, set) in [(99, 99), (1, 0), (0, 2)] {
            for root in [false, true] {
                let mut invalid = request.clone();
                invalid.id = Uuid::new_v4().to_string();
                invalid.pool_index = Some(pool);
                invalid.set_index = Some(set);
                if root {
                    invalid.bucket.clear();
                    invalid.object_prefix = None;
                    invalid.disk = Some(rustfs_heal::heal::utils::format_set_disk_id(pool, set));
                }
                let invalid_id = invalid.id.clone();
                let envelope = rustfs_protos::heal_control::Envelope::start(invalid, metadata).expect("invalid selector encodes");
                let error = execute_heal_control_envelope_with_manager(
                    envelope,
                    metadata.coordinator_epoch,
                    Some(manager.clone()),
                    &endpoints,
                )
                .await
                .expect_err("invalid forceStart must be rejected before cancelling or admitting work");
                assert_eq!(error.code(), tonic::Code::InvalidArgument);
                assert_eq!(manager.operations_snapshot().await.queue_length, 1);
                manager
                    .get_task_status(&original_id)
                    .await
                    .expect("original task must retain ownership");
                assert!(matches!(
                    manager.get_task_status(&invalid_id).await,
                    Err(rustfs_heal::Error::TaskNotFound { .. })
                ));
                let cache = super::HEAL_CONTROL_REPLAY_CACHE
                    .get()
                    .expect("original request initialized replay cache")
                    .lock()
                    .await;
                assert!(!cache.contains_key(&invalid_id), "rejected request must not consume replay admission");
            }
        }
    }

    #[test]
    fn heal_selector_rpc_target_must_match_validated_selector() {
        let (_, mut request, _) = heal_start_retry_fixture();
        let endpoints = heal_control_test_endpoints_with_coordinator("node-d", true);
        request.bucket.clear();
        request.object_prefix = None;
        request.pool_index = Some(0);
        request.set_index = Some(0);
        for disk in ["pool_99_set_99", "pool_0_set_1", "0_1", "invalid"] {
            request.disk = Some(disk.to_string());
            let err = validate_admin_heal_control_start(&request, &endpoints).expect_err("RPC target must match selector");
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
        }
        for disk in ["pool_0_set_0", "0_0"] {
            request.disk = Some(disk.to_string());
            validate_admin_heal_control_start(&request, &endpoints).expect("matching canonical or compact selector is valid");
        }
    }

    #[tokio::test]
    async fn heal_selector_transport_returns_invalid_argument_without_admission() {
        let (manager, mut request, metadata) = heal_start_retry_fixture();
        request.pool_index = Some(99);
        request.set_index = Some(99);
        let request_id = request.id.clone();
        let command = encode_transport_start(request, metadata);
        let fingerprint = "selector-validation-transport";
        let mut client = connect_faulty_heal_control_client(
            manager.clone(),
            fingerprint,
            metadata.coordinator_epoch,
            HealControlTransportFault::None,
        )
        .await
        .expect("loopback listener is required for selector transport regression");
        let error = call_heal_control_transport(&mut client, fingerprint, command)
            .await
            .expect_err("peer must reject selector");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(manager.operations_snapshot().await.queue_length, 0);
        assert!(matches!(
            manager.get_task_status(&request_id).await,
            Err(rustfs_heal::Error::TaskNotFound { .. })
        ));
    }

    #[tokio::test]
    async fn heal_start_retry_exact_forced_envelope_returns_cached_admission() {
        let (manager, request, metadata) = heal_start_retry_fixture();
        let request_id = request.id.clone();
        let envelope = rustfs_protos::heal_control::Envelope::start(request, metadata).expect("valid forced start");
        let lost_response = execute_heal_control_envelope_with_manager(
            envelope.clone(),
            metadata.coordinator_epoch,
            Some(manager.clone()),
            &heal_control_test_endpoints_with_coordinator("node-d", true),
        )
        .await
        .expect("first request is admitted before its response is lost");
        assert_eq!(manager.operations_snapshot().await.queue_length, 1);

        // The caller sees no first response, but retries the original envelope.
        let replayed = execute_heal_control_envelope_with_manager(
            envelope,
            metadata.coordinator_epoch,
            Some(manager.clone()),
            &heal_control_test_endpoints_with_coordinator("node-d", true),
        )
        .await
        .expect("an exact envelope replay must recover its receipt");
        assert_eq!(replayed, lost_response);
        assert_eq!(
            manager.operations_snapshot().await.queue_length,
            1,
            "forceStart must not be executed twice"
        );
        let outcome = rustfs_protos::heal_control::decode_result(&replayed)
            .and_then(|result| result.into_outcome(&request_id, metadata.coordinator_epoch))
            .expect("matching canonical receipt");
        assert!(matches!(outcome, rustfs_protos::heal_control::Outcome::Start {
            task_id, admission: rustfs_protos::heal_control::Admission::Accepted,
        } if task_id == request_id));
    }

    #[tokio::test]
    async fn heal_control_admin_overlap_receipts_preserve_token_and_conflict_reason() {
        use rustfs_protos::heal_control::{Admission, Envelope, Outcome, RequestMetadata};

        let (manager, mut parent, metadata) = heal_start_retry_fixture();
        let endpoints = heal_control_test_endpoints_with_coordinator("node-d", true);
        parent.force_start = false;
        parent.object_prefix = Some("scope/".to_string());
        let parent_id = parent.id.clone();
        let envelope = Envelope::start(parent.clone(), metadata).expect("parent start");
        let response =
            execute_heal_control_envelope_with_manager(envelope, metadata.coordinator_epoch, Some(manager.clone()), &endpoints)
                .await
                .expect("admit parent scope");
        assert!(
            matches!(decode_transport_start_outcome(&response, &parent_id, metadata.coordinator_epoch),
            Outcome::Start { task_id, admission: Admission::Accepted } if task_id == parent_id)
        );

        for (prefix, expected) in [
            ("scope/", Admission::Merged),
            ("scope/child/", Admission::DroppedOverlappingPaths),
            ("other/", Admission::Accepted),
        ] {
            let mut request = parent.clone();
            request.id = Uuid::new_v4().to_string();
            request.object_prefix = Some(prefix.to_string());
            let request_id = request.id.clone();
            let request_metadata = RequestMetadata {
                nonce: *Uuid::new_v4().as_bytes(),
                ..metadata
            };
            let envelope = Envelope::start(request, request_metadata).expect("scoped start envelope");
            let response = execute_heal_control_envelope_with_manager(
                envelope,
                metadata.coordinator_epoch,
                Some(manager.clone()),
                &endpoints,
            )
            .await
            .expect("overlap remains a typed admission result across the RPC boundary");
            let Outcome::Start { task_id, admission } =
                decode_transport_start_outcome(&response, &request_id, metadata.coordinator_epoch)
            else {
                panic!("start must return an admission receipt")
            };
            assert_eq!(admission, expected, "prefix={prefix}");
            assert_eq!(
                task_id,
                if expected == Admission::Accepted {
                    request_id
                } else {
                    parent_id.clone()
                }
            );
        }
        assert_eq!(manager.operations_snapshot().await.queue_length, 2);
        assert_eq!(
            manager
                .get_task_status(&parent_id)
                .await
                .expect("rejected child preserves parent"),
            rustfs_heal::heal::task::HealTaskStatus::Pending
        );

        parent.id = Uuid::new_v4().to_string();
        parent.force_start = true;
        let replacement_id = parent.id.clone();
        let envelope = Envelope::start(
            parent,
            RequestMetadata {
                nonce: *Uuid::new_v4().as_bytes(),
                ..metadata
            },
        )
        .expect("force replacement envelope");
        let response =
            execute_heal_control_envelope_with_manager(envelope, metadata.coordinator_epoch, Some(manager.clone()), &endpoints)
                .await
                .expect("forceStart replaces the parent and preserves the disjoint scope");
        assert!(
            matches!(decode_transport_start_outcome(&response, &replacement_id, metadata.coordinator_epoch),
            Outcome::Start { task_id, admission: Admission::Accepted } if task_id == replacement_id)
        );
        assert_ne!(replacement_id, parent_id);
        assert_eq!(manager.operations_snapshot().await.queue_length, 2);
    }

    #[tokio::test]
    async fn heal_start_retry_new_forced_request_is_a_distinct_start() {
        let (manager, request, metadata) = heal_start_retry_fixture();
        let first_id = request.id.clone();
        let first = rustfs_protos::heal_control::Envelope::start(request.clone(), metadata).expect("first start");
        let _lost_response = execute_heal_control_envelope_with_manager(
            first,
            metadata.coordinator_epoch,
            Some(manager.clone()),
            &heal_control_test_endpoints_with_coordinator("node-d", true),
        )
        .await
        .expect("first admission");

        // A fresh HTTP forceStart request intentionally requests another start.
        let mut next_request = request;
        next_request.id = Uuid::new_v4().to_string();
        let next_id = next_request.id.clone();
        let next_metadata = rustfs_protos::heal_control::RequestMetadata {
            nonce: *Uuid::new_v4().as_bytes(),
            ..metadata
        };
        let next = rustfs_protos::heal_control::Envelope::start(next_request, next_metadata).expect("new forced start");
        let response = execute_heal_control_envelope_with_manager(
            next,
            metadata.coordinator_epoch,
            Some(manager.clone()),
            &heal_control_test_endpoints_with_coordinator("node-d", true),
        )
        .await
        .expect("forceStart preserves its explicit admission semantics");
        let outcome = rustfs_protos::heal_control::decode_result(&response)
            .and_then(|result| result.into_outcome(&next_id, metadata.coordinator_epoch))
            .expect("new receipt");
        assert!(matches!(outcome, rustfs_protos::heal_control::Outcome::Start {
            task_id, admission: rustfs_protos::heal_control::Admission::Accepted,
        } if task_id == next_id && task_id != first_id));
        assert_eq!(
            manager.operations_snapshot().await.queue_length,
            1,
            "a fresh forceStart should replace the previous same-target queued task"
        );
    }

    #[tokio::test]
    async fn heal_start_retry_same_id_with_changed_envelope_conflicts_before_admission() {
        let (manager, request, metadata) = heal_start_retry_fixture();
        let original = rustfs_protos::heal_control::Envelope::start(request.clone(), metadata).expect("original start");
        let receipt = execute_heal_control_envelope_with_manager(
            original.clone(),
            metadata.coordinator_epoch,
            Some(manager.clone()),
            &heal_control_test_endpoints_with_coordinator("node-d", true),
        )
        .await
        .expect("original admission");
        let mut changed_options = request.clone();
        changed_options.remove_corrupted = Some(true);
        let changed_metadata = rustfs_protos::heal_control::RequestMetadata {
            nonce: *Uuid::new_v4().as_bytes(),
            ..metadata
        };
        for changed in [
            rustfs_protos::heal_control::Envelope::start(changed_options, metadata).expect("changed options"),
            rustfs_protos::heal_control::Envelope::start(request, changed_metadata).expect("changed nonce"),
        ] {
            let error = execute_heal_control_envelope_with_manager(
                changed,
                metadata.coordinator_epoch,
                Some(manager.clone()),
                &heal_control_test_endpoints_with_coordinator("node-d", true),
            )
            .await
            .expect_err("one request ID cannot identify different envelope bytes");
            assert_eq!(error.code(), tonic::Code::AlreadyExists);
            assert_eq!(manager.operations_snapshot().await.queue_length, 1);
        }
        assert_eq!(
            execute_heal_control_envelope_with_manager(
                original,
                metadata.coordinator_epoch,
                Some(manager),
                &heal_control_test_endpoints_with_coordinator("node-d", true)
            )
            .await
            .expect("conflicts must preserve the original receipt"),
            receipt
        );
    }

    #[tokio::test]
    async fn heal_start_retry_wrong_coordinator_epoch_cannot_admit_locally() {
        let (manager, request, metadata) = heal_start_retry_fixture();
        let request_id = request.id.clone();
        let envelope = rustfs_protos::heal_control::Envelope::start(request, metadata).expect("start envelope");
        let error = execute_heal_control_envelope_with_manager(
            envelope,
            metadata.coordinator_epoch + 1,
            Some(manager.clone()),
            &heal_control_test_endpoints_with_coordinator("node-d", true),
        )
        .await
        .expect_err("a different coordinator epoch cannot accept the request");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(manager.operations_snapshot().await.queue_length, 0);
        assert!(matches!(
            manager.get_task_status(&request_id).await,
            Err(rustfs_heal::Error::TaskNotFound { .. })
        ));
    }

    #[tokio::test]
    async fn heal_control_transport_pre_admission_loss_retries_original_deadline_envelope() {
        let _ = rustfs_credentials::set_global_rpc_secret("heal-control-transport-fault-test-secret".to_string());
        let (manager, request, metadata) = heal_start_retry_fixture();
        let fingerprint = "transport-pre-admission-fingerprint";
        let command = encode_transport_start(request.clone(), metadata);
        let mut lost_before_admission = match connect_faulty_heal_control_client(
            Arc::clone(&manager),
            fingerprint,
            metadata.coordinator_epoch,
            HealControlTransportFault::DropBeforeAdmission,
        )
        .await
        {
            Some(client) => client,
            None => return,
        };

        let lost = call_heal_control_transport(&mut lost_before_admission, fingerprint, command.clone())
            .await
            .expect_err("transport loss before admission must be visible to the caller");
        assert_eq!(lost.code(), tonic::Code::Unavailable);
        assert_eq!(
            manager.operations_snapshot().await.queue_length,
            0,
            "pre-admission transport loss must not create a canonical task"
        );
        assert!(matches!(
            manager.get_task_status(&request.id).await,
            Err(rustfs_heal::Error::TaskNotFound { .. })
        ));

        let mut retry = connect_faulty_heal_control_client(
            Arc::clone(&manager),
            fingerprint,
            metadata.coordinator_epoch,
            HealControlTransportFault::None,
        )
        .await
        .expect("retry listener should bind");
        let accepted = call_heal_control_transport(&mut retry, fingerprint, command)
            .await
            .expect("original envelope should remain usable within its deadline");
        let outcome = rustfs_protos::heal_control::decode_result(&accepted)
            .and_then(|result| result.into_outcome(&request.id, metadata.coordinator_epoch))
            .expect("accepted retry should carry a canonical receipt");
        assert!(matches!(
            outcome,
            rustfs_protos::heal_control::Outcome::Start {
                task_id,
                admission: rustfs_protos::heal_control::Admission::Accepted,
            } if task_id == request.id
        ));
        assert_eq!(manager.operations_snapshot().await.queue_length, 1);
    }

    #[tokio::test]
    async fn heal_control_transport_post_admission_loss_replays_receipt_but_fresh_force_start_is_distinct() {
        let _ = rustfs_credentials::set_global_rpc_secret("heal-control-transport-fault-test-secret".to_string());
        let (manager, request, metadata) = heal_start_retry_fixture();
        let fingerprint = "transport-post-admission-fingerprint";
        let first_id = request.id.clone();
        let first_command = encode_transport_start(request.clone(), metadata);
        let mut lost_after_admission = match connect_faulty_heal_control_client(
            Arc::clone(&manager),
            fingerprint,
            metadata.coordinator_epoch,
            HealControlTransportFault::DropAfterAdmission,
        )
        .await
        {
            Some(client) => client,
            None => return,
        };

        let lost = call_heal_control_transport(&mut lost_after_admission, fingerprint, first_command.clone())
            .await
            .expect_err("post-admission response loss must be visible to the caller");
        assert_eq!(lost.code(), tonic::Code::Unavailable);
        assert_eq!(
            manager.operations_snapshot().await.queue_length,
            1,
            "post-admission response loss must leave exactly one canonical task"
        );
        if let Some(cache) = super::HEAL_CONTROL_REPLAY_CACHE.get() {
            cache.lock().await.clear();
        }

        let mut retry = connect_faulty_heal_control_client(
            Arc::clone(&manager),
            fingerprint,
            metadata.coordinator_epoch,
            HealControlTransportFault::None,
        )
        .await
        .expect("retry listener should bind");
        let replayed = call_heal_control_transport(&mut retry, fingerprint, first_command)
            .await
            .expect("exact transport retry should replay the original receipt");
        let replayed = rustfs_protos::heal_control::decode_result(&replayed)
            .and_then(|result| result.into_outcome(&first_id, metadata.coordinator_epoch))
            .expect("replayed retry should carry a canonical receipt");
        assert!(matches!(
            replayed,
            rustfs_protos::heal_control::Outcome::Start {
                task_id,
                admission: rustfs_protos::heal_control::Admission::Accepted,
            } if task_id == first_id
        ));
        assert_eq!(
            manager.operations_snapshot().await.queue_length,
            1,
            "exact replay must not duplicate a destructive forced start"
        );

        let mut duplicate_request = request.clone();
        duplicate_request.id = Uuid::new_v4().to_string();
        duplicate_request.force_start = false;
        let duplicate_id = duplicate_request.id.clone();
        let duplicate_metadata = rustfs_protos::heal_control::RequestMetadata {
            nonce: *Uuid::new_v4().as_bytes(),
            ..metadata
        };
        let duplicate_command = encode_transport_start(duplicate_request, duplicate_metadata);
        let duplicate = call_heal_control_transport(&mut retry, fingerprint, duplicate_command)
            .await
            .expect("same-target duplicate producer should receive a canonical receipt");
        let duplicate = rustfs_protos::heal_control::decode_result(&duplicate)
            .and_then(|result| result.into_outcome(&duplicate_id, metadata.coordinator_epoch))
            .expect("duplicate producer should carry a canonical receipt");
        assert!(matches!(
            duplicate,
            rustfs_protos::heal_control::Outcome::Start {
                task_id,
                admission: rustfs_protos::heal_control::Admission::Merged,
            } if task_id == first_id
        ));
        assert_eq!(
            manager.operations_snapshot().await.queue_length,
            1,
            "a duplicate producer after lost response must not create a second task"
        );

        let mut fresh_request = request;
        fresh_request.id = Uuid::new_v4().to_string();
        let fresh_id = fresh_request.id.clone();
        let fresh_metadata = rustfs_protos::heal_control::RequestMetadata {
            nonce: *Uuid::new_v4().as_bytes(),
            ..metadata
        };
        let fresh_command = encode_transport_start(fresh_request, fresh_metadata);
        let fresh = call_heal_control_transport(&mut retry, fingerprint, fresh_command)
            .await
            .expect("fresh forceStart should keep explicit new-start semantics");
        let fresh = rustfs_protos::heal_control::decode_result(&fresh)
            .and_then(|result| result.into_outcome(&fresh_id, metadata.coordinator_epoch))
            .expect("fresh forceStart should carry its own receipt");
        assert!(matches!(
            fresh,
            rustfs_protos::heal_control::Outcome::Start {
                task_id,
                admission: rustfs_protos::heal_control::Admission::Accepted,
            } if task_id == fresh_id && task_id != first_id
        ));
        assert_eq!(
            manager.operations_snapshot().await.queue_length,
            1,
            "a fresh forceStart should replace the previous same-target queued task"
        );
    }

    #[tokio::test]
    async fn heal_control_transport_peer_restart_replays_observed_receipt_without_readmission() {
        let _ = rustfs_credentials::set_global_rpc_secret("heal-control-transport-fault-test-secret".to_string());
        let (manager, request, metadata) = heal_start_retry_fixture();
        let fingerprint = "transport-peer-restart-fingerprint";
        let first_id = request.id.clone();
        let first_command = encode_transport_start(request.clone(), metadata);
        let mut lost_after_admission = match connect_faulty_heal_control_client(
            Arc::clone(&manager),
            fingerprint,
            metadata.coordinator_epoch,
            HealControlTransportFault::DropAfterAdmission,
        )
        .await
        {
            Some(client) => client,
            None => return,
        };

        let lost = call_heal_control_transport(&mut lost_after_admission, fingerprint, first_command.clone())
            .await
            .expect_err("post-admission response loss must be visible before receipt replay");
        assert_eq!(lost.code(), tonic::Code::Unavailable);
        assert_eq!(
            manager.operations_snapshot().await.queue_length,
            1,
            "the lost response path must still admit one canonical task"
        );

        let mut retry = connect_faulty_heal_control_client(
            Arc::clone(&manager),
            fingerprint,
            metadata.coordinator_epoch,
            HealControlTransportFault::None,
        )
        .await
        .expect("retry listener should bind");
        let replayed = call_heal_control_transport(&mut retry, fingerprint, first_command.clone())
            .await
            .expect("exact retry should return the canonical receipt before restart");
        assert!(matches!(
            decode_transport_start_outcome(&replayed, &first_id, metadata.coordinator_epoch),
            rustfs_protos::heal_control::Outcome::Start {
                task_id,
                admission: rustfs_protos::heal_control::Admission::Accepted,
            } if task_id == first_id
        ));

        let restarted_manager = Arc::new(HealManager::new_without_root_recovery_for_test(Arc::new(HealControlMockStorage), None));
        let mut restarted_peer = connect_faulty_heal_control_client(
            Arc::clone(&restarted_manager),
            fingerprint,
            metadata.coordinator_epoch,
            HealControlTransportFault::None,
        )
        .await
        .expect("restarted peer listener should bind");
        let replayed_after_restart = call_heal_control_transport(&mut restarted_peer, fingerprint, first_command)
            .await
            .expect("restarted peer should replay an observed receipt for the exact envelope");
        assert_eq!(
            replayed_after_restart, replayed,
            "restart after receipt replay must return the same canonical receipt bytes"
        );
        assert_eq!(
            restarted_manager.operations_snapshot().await.queue_length,
            0,
            "exact replay to a restarted peer must not re-admit the destructive start"
        );
        assert!(matches!(
            restarted_manager.get_task_status(&first_id).await,
            Err(rustfs_heal::Error::TaskNotFound { .. })
        ));

        let mut fresh_request = request;
        fresh_request.id = Uuid::new_v4().to_string();
        let fresh_id = fresh_request.id.clone();
        let fresh_metadata = rustfs_protos::heal_control::RequestMetadata {
            nonce: *Uuid::new_v4().as_bytes(),
            ..metadata
        };
        let fresh_command = encode_transport_start(fresh_request, fresh_metadata);
        let fresh = call_heal_control_transport(&mut restarted_peer, fingerprint, fresh_command)
            .await
            .expect("fresh forceStart after peer restart remains an explicit new start");
        assert!(matches!(
            decode_transport_start_outcome(&fresh, &fresh_id, metadata.coordinator_epoch),
            rustfs_protos::heal_control::Outcome::Start {
                task_id,
                admission: rustfs_protos::heal_control::Admission::Accepted,
            } if task_id == fresh_id && task_id != first_id
        ));
        assert_eq!(
            restarted_manager.operations_snapshot().await.queue_length,
            1,
            "fresh forceStart after restart must be counted separately from receipt replay"
        );
    }

    #[tokio::test]
    async fn heal_control_executor_preserves_canonical_token_and_drops_query_results() {
        let manager = Arc::new(HealManager::new_without_root_recovery_for_test(Arc::new(HealControlMockStorage), None));
        let coordinator_epoch = 7;
        let now = OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000;
        let now = i64::try_from(now).expect("test clock should fit in i64");
        let metadata = || rustfs_protos::heal_control::RequestMetadata::new(rand::random(), now, now + 30_000, coordinator_epoch);
        let start = |request_id: String| {
            let mut request = rustfs_heal_contracts::heal_channel::create_heal_request(
                "bucket".to_string(),
                Some("prefix".to_string()),
                false,
                None,
            );
            request.id = request_id;
            request.source = rustfs_heal_contracts::heal_channel::HealRequestSource::Admin;
            request
        };

        let canonical_token = uuid::Uuid::new_v4().to_string();
        let first = rustfs_protos::heal_control::Envelope::start(start(canonical_token.clone()), metadata()).unwrap();
        let first_result = execute_heal_control_envelope_with_manager(
            first,
            coordinator_epoch,
            Some(Arc::clone(&manager)),
            &heal_control_test_endpoints_with_coordinator("node-d", true),
        )
        .await
        .unwrap();
        let first_outcome = rustfs_protos::heal_control::decode_result(&first_result)
            .and_then(|result| result.into_outcome(&canonical_token, coordinator_epoch))
            .unwrap();
        assert!(matches!(
            first_outcome,
            rustfs_protos::heal_control::Outcome::Start {
                task_id,
                admission: rustfs_protos::heal_control::Admission::Accepted,
            } if task_id == canonical_token
        ));

        let exclusive_id = uuid::Uuid::new_v4().to_string();
        let exclusive =
            rustfs_protos::heal_control::Envelope::start_with_admission(start(exclusive_id.clone()), metadata(), true).unwrap();
        let wire = execute_heal_control_envelope_with_manager(
            exclusive,
            coordinator_epoch,
            Some(Arc::clone(&manager)),
            &heal_control_test_endpoints_with_coordinator("node-d", true),
        )
        .await
        .unwrap();
        let outcome = rustfs_protos::heal_control::decode_result(&wire)
            .unwrap()
            .into_outcome(&exclusive_id, coordinator_epoch)
            .unwrap();
        let rustfs_protos::heal_control::Outcome::Start { admission, .. } = outcome else {
            panic!("expected exclusive start")
        };
        assert!(matches!(
            admission.into_heal_admission_result(),
            rustfs_heal_contracts::heal_channel::HealAdmissionResult::Dropped(_)
        ));

        let duplicate_id = uuid::Uuid::new_v4().to_string();
        let duplicate = rustfs_protos::heal_control::Envelope::start(start(duplicate_id.clone()), metadata()).unwrap();
        let duplicate_result = execute_heal_control_envelope_with_manager(
            duplicate,
            coordinator_epoch,
            Some(Arc::clone(&manager)),
            &heal_control_test_endpoints_with_coordinator("node-d", true),
        )
        .await
        .unwrap();
        let duplicate_outcome = rustfs_protos::heal_control::decode_result(&duplicate_result)
            .and_then(|result| result.into_outcome(&duplicate_id, coordinator_epoch))
            .unwrap();
        assert!(matches!(
            duplicate_outcome,
            rustfs_protos::heal_control::Outcome::Start {
                task_id,
                admission: rustfs_protos::heal_control::Admission::Merged,
            } if task_id == canonical_token
        ));

        let query_id = uuid::Uuid::new_v4().to_string();
        let query = rustfs_protos::heal_control::Envelope::query(
            query_id.clone(),
            metadata(),
            "bucket/prefix".to_string(),
            canonical_token.clone(),
            None,
        )
        .unwrap();
        let query_result = execute_heal_control_envelope_with_manager(
            query,
            coordinator_epoch,
            Some(Arc::clone(&manager)),
            &heal_control_test_endpoints_with_coordinator("node-d", true),
        )
        .await
        .unwrap();
        let query_outcome = rustfs_protos::heal_control::decode_result(&query_result)
            .and_then(|result| result.into_outcome(&query_id, coordinator_epoch))
            .unwrap();
        assert!(matches!(
            query_outcome,
            rustfs_protos::heal_control::Outcome::Channel { success: true, .. }
        ));

        let cancel_id = uuid::Uuid::new_v4().to_string();
        let cancel = rustfs_protos::heal_control::Envelope::cancel(
            cancel_id.clone(),
            metadata(),
            "bucket/prefix".to_string(),
            canonical_token.clone(),
        )
        .unwrap();
        let cancel_result = execute_heal_control_envelope_with_manager(
            cancel,
            coordinator_epoch,
            Some(Arc::clone(&manager)),
            &heal_control_test_endpoints_with_coordinator("node-d", true),
        )
        .await
        .unwrap();
        let cancel_outcome = rustfs_protos::heal_control::decode_result(&cancel_result)
            .and_then(|result| result.into_outcome(&cancel_id, coordinator_epoch))
            .unwrap();
        assert!(matches!(
            cancel_outcome,
            rustfs_protos::heal_control::Outcome::Channel { success: true, .. }
        ));

        let stopped_query_id = uuid::Uuid::new_v4().to_string();
        let stopped_query = rustfs_protos::heal_control::Envelope::query(
            stopped_query_id.clone(),
            metadata(),
            "bucket/prefix".to_string(),
            canonical_token,
            None,
        )
        .unwrap();
        let stopped_result = execute_heal_control_envelope_with_manager(
            stopped_query,
            coordinator_epoch,
            Some(manager),
            &heal_control_test_endpoints_with_coordinator("node-d", true),
        )
        .await
        .unwrap();
        let stopped_outcome = rustfs_protos::heal_control::decode_result(&stopped_result)
            .and_then(|result| result.into_outcome(&stopped_query_id, coordinator_epoch))
            .unwrap();
        assert!(matches!(
            stopped_outcome,
            rustfs_protos::heal_control::Outcome::Channel {
                success: true,
                error: Some(detail),
                ..
            } if detail == "heal task not found or expired"
        ));

        let replay_cache = super::HEAL_CONTROL_REPLAY_CACHE.get().unwrap().lock().await;
        assert!(!replay_cache.contains_key(&query_id), "completed query results must not remain cached");
        assert!(
            !replay_cache.contains_key(&stopped_query_id),
            "completed stopped queries must not remain cached"
        );
    }

    #[tokio::test]
    async fn test_make_server() {
        let service = make_server();
        // LocalPeerS3Client is a struct, not an Option, so we just check it exists
        assert!(format!("{:?}", service.local_peer).contains("LocalPeerS3Client"));
    }

    fn iam_cache_refresh_request() -> RefreshIamCacheRequest {
        RefreshIamCacheRequest::for_member(
            uuid::Uuid::new_v4(),
            &"a".repeat(64),
            "member",
            "http://node:9000",
            "owner",
            rustfs_protos::IamCacheRevision::User(Some([1; 16])),
        )
    }

    #[tokio::test]
    async fn iam_cache_refresh_requires_a_bound_rpc_before_accessing_the_instance() {
        let service = make_server_for_context(None);
        let request = iam_cache_refresh_request();
        let digest = request.canonical_body().unwrap();
        let mut without_auth = tonic::Request::new(request.clone());
        set_tonic_canonical_body_digest(&mut without_auth, &digest).unwrap();
        let mut without_body = tonic::Request::new(request.clone());
        mark_v2_authenticated(&mut without_body);
        for incomplete in [without_auth, without_body] {
            assert_eq!(
                service.refresh_iam_cache(incomplete).await.unwrap_err().code(),
                tonic::Code::PermissionDenied
            );
        }
        let mut signed = tonic::Request::new(request);
        set_tonic_canonical_body_digest(&mut signed, &digest).unwrap();
        mark_v2_authenticated(&mut signed);
        assert_eq!(service.refresh_iam_cache(signed).await.unwrap_err().code(), tonic::Code::Unavailable);
    }

    mod mrf_lifecycle_rpc_tests {
        use super::{make_server_for_context, mark_v2_authenticated, target_rpc_fixture};
        use crate::storage::rpc::node_service::heal::heal_topology_fingerprint;
        use crate::storage::rpc::node_service::mrf;
        use crate::storage::storage_api::set_tonic_canonical_body_digest;
        use bytes::Bytes;
        use rustfs_protos::CanonicalMutationBody as _;
        use rustfs_protos::proto_gen::node_service::MrfLifecycleRequest;
        use rustfs_protos::proto_gen::node_service::node_service_server::NodeService as _;
        use rustfs_protos::{
            MRF_LIFECYCLE_MAX_COMMAND_BYTES, MRF_LIFECYCLE_PROTOCOL_VERSION, canonical_mrf_lifecycle_response_body,
        };
        use tonic::Request;

        fn request_body() -> MrfLifecycleRequest {
            MrfLifecycleRequest {
                protocol_version: MRF_LIFECYCLE_PROTOCOL_VERSION,
                topology_fingerprint: "a".repeat(64),
                node_id: "b".repeat(64),
                command: Bytes::from_static(br#"{"operation":"summary"}"#),
                challenge: Bytes::from_static(&[7; 16]),
            }
        }

        fn signed_request(body: MrfLifecycleRequest) -> Request<MrfLifecycleRequest> {
            let canonical = body.canonical_body().expect("MRF canonical request");
            let mut request = Request::new(body);
            set_tonic_canonical_body_digest(&mut request, &canonical).expect("MRF body digest");
            // Direct-handler precondition; wire authentication is owned by the interceptor.
            mark_v2_authenticated(&mut request);
            request
        }

        #[tokio::test]
        async fn mrf_lifecycle_requires_body_bound_auth_before_storage_lookup() {
            let service = make_server_for_context(None);
            let body = request_body();
            let mut digest_only = Request::new(body.clone());
            set_tonic_canonical_body_digest(&mut digest_only, &body.canonical_body().expect("canonical body"))
                .expect("MRF body digest");
            let mut marker_only = Request::new(body.clone());
            mark_v2_authenticated(&mut marker_only);
            for request in [Request::new(body.clone()), digest_only, marker_only] {
                assert_eq!(
                    service
                        .mrf_lifecycle(request)
                        .await
                        .expect_err("MRF reads require authenticated body binding")
                        .code(),
                    tonic::Code::PermissionDenied
                );
            }
            for change in [
                |r: &mut MrfLifecycleRequest| r.protocol_version += 1,
                |r: &mut MrfLifecycleRequest| r.topology_fingerprint = "c".repeat(64),
                |r: &mut MrfLifecycleRequest| r.node_id = "d".repeat(64),
                |r: &mut MrfLifecycleRequest| r.command = Bytes::from_static(br#"{"operation":"list","limit":1}"#),
                |r: &mut MrfLifecycleRequest| r.challenge = Bytes::from_static(&[8; 16]),
            ] {
                let mut request = signed_request(body.clone());
                change(request.get_mut());
                assert_eq!(
                    service
                        .mrf_lifecycle(request)
                        .await
                        .expect_err("tampering with any signed request field must fail")
                        .code(),
                    tonic::Code::PermissionDenied
                );
            }
            assert_eq!(
                service
                    .mrf_lifecycle(signed_request(body))
                    .await
                    .expect_err("authenticated request still needs storage")
                    .code(),
                tonic::Code::Unavailable
            );
        }

        #[tokio::test]
        async fn mrf_lifecycle_rejects_unsupported_protocol_and_invalid_bounds() {
            let service = make_server_for_context(None);
            let baseline = request_body();
            let mut unsupported = baseline.clone();
            unsupported.protocol_version = mrf::MANAGEMENT_PROTOCOL_VERSION + 1;
            assert_eq!(
                service
                    .mrf_lifecycle(signed_request(unsupported))
                    .await
                    .expect_err("unknown MRF protocol must fail before storage lookup")
                    .code(),
                tonic::Code::Unimplemented
            );
            for change in [
                |r: &mut MrfLifecycleRequest| r.topology_fingerprint.truncate(63),
                |r: &mut MrfLifecycleRequest| r.topology_fingerprint.push('a'),
                |r: &mut MrfLifecycleRequest| r.node_id.truncate(63),
                |r: &mut MrfLifecycleRequest| r.node_id.push('b'),
                |r: &mut MrfLifecycleRequest| r.challenge = Bytes::from_static(&[7; 15]),
                |r: &mut MrfLifecycleRequest| r.challenge = Bytes::from_static(&[7; 17]),
                |r: &mut MrfLifecycleRequest| r.command = vec![b' '; MRF_LIFECYCLE_MAX_COMMAND_BYTES + 1].into(),
            ] {
                let mut body = baseline.clone();
                change(&mut body);
                assert_eq!(
                    service
                        .mrf_lifecycle(Request::new(body))
                        .await
                        .expect_err("invalid bounds must be rejected before canonical copying")
                        .code(),
                    tonic::Code::InvalidArgument
                );
            }
            let mut at_limit = baseline;
            let mut command = at_limit.command.to_vec();
            command.resize(MRF_LIFECYCLE_MAX_COMMAND_BYTES, b' ');
            at_limit.command = command.into();
            assert_eq!(
                service
                    .mrf_lifecycle(signed_request(at_limit))
                    .await
                    .expect_err("maximum-sized request passes bounds but needs storage")
                    .code(),
                tonic::Code::Unavailable
            );
        }

        #[tokio::test]
        async fn mrf_lifecycle_checks_target_and_signs_observation_for_exact_request() {
            let _ = rustfs_credentials::set_global_rpc_secret("mrf-node-observation-test-secret".into());
            let fixture = target_rpc_fixture().await;
            fixture.instance.set_endpoints(fixture.env.endpoint_pools.clone());
            let endpoints = fixture.env.ecstore.instance_endpoints().expect("fixture topology");
            let local_id = endpoints
                .get_nodes()
                .iter()
                .find(|node| node.is_local)
                .map(|node| mrf::node_id(&node.grid_host))
                .expect("fixture local node");
            let body = MrfLifecycleRequest {
                topology_fingerprint: heal_topology_fingerprint(&endpoints).expect("fixture topology fingerprint"),
                node_id: local_id,
                ..request_body()
            };
            let service = make_server_for_context(Some(fixture.context.clone()));
            for change in [
                |r: &mut MrfLifecycleRequest| r.topology_fingerprint = "0".repeat(64),
                |r: &mut MrfLifecycleRequest| r.node_id = mrf::node_id("not-a-cluster-node"),
            ] {
                let mut changed = body.clone();
                change(&mut changed);
                assert_eq!(
                    service
                        .mrf_lifecycle(signed_request(changed))
                        .await
                        .expect_err("signed requests cannot target another topology or node")
                        .code(),
                    tonic::Code::FailedPrecondition
                );
            }
            for command in [
                br#"{"operation":"summary","force":true}"#.as_slice(),
                br#"{"operation":"unknown"}"#,
                b"not-json",
            ] {
                let mut malformed = body.clone();
                malformed.command = Bytes::copy_from_slice(command);
                assert_eq!(
                    service
                        .mrf_lifecycle(signed_request(malformed))
                        .await
                        .expect_err("unsupported MRF commands must not execute")
                        .code(),
                    tonic::Code::InvalidArgument
                );
            }
            let active_command = Bytes::from_static(br#"{"operation":"listActive","limit":1}"#);
            for (protocol_version, command) in [
                (mrf::LEGACY_PROTOCOL_VERSION, active_command.clone()),
                (mrf::MANAGEMENT_PROTOCOL_VERSION, body.command.clone()),
            ] {
                let mismatched = MrfLifecycleRequest {
                    protocol_version,
                    command,
                    ..body.clone()
                };
                assert_eq!(
                    service
                        .mrf_lifecycle(signed_request(mismatched))
                        .await
                        .expect_err("a command must use its assigned protocol version")
                        .code(),
                    tonic::Code::InvalidArgument
                );
            }
            let active = MrfLifecycleRequest {
                protocol_version: mrf::MANAGEMENT_PROTOCOL_VERSION,
                command: active_command,
                ..body.clone()
            };
            let active_response = service
                .mrf_lifecycle(signed_request(active.clone()))
                .await
                .expect("valid enhanced request must reach the MRF controller")
                .into_inner();
            assert_eq!(active_response.protocol_version, mrf::MANAGEMENT_PROTOCOL_VERSION);
            let active_proof_body =
                canonical_mrf_lifecycle_response_body(&active, &active_response).expect("enhanced MRF response body");
            crate::storage::storage_api::verify_tonic_rpc_response_proof(&active_proof_body, &active_response.response_proof)
                .expect("response proof must authenticate the enhanced observation");
            let response = service
                .mrf_lifecycle(signed_request(body.clone()))
                .await
                .expect("valid authenticated target returns a signed observation")
                .into_inner();
            assert_eq!(response.protocol_version, MRF_LIFECYCLE_PROTOCOL_VERSION);
            assert!(
                matches!(
                    serde_json::from_slice::<mrf::MrfReply>(&response.result).expect("MRF observation result"),
                    mrf::MrfReply::Error { code } if code == "unavailable"
                ),
                "an uninitialized controller must not become an empty healthy summary"
            );
            let canonical = canonical_mrf_lifecycle_response_body(&body, &response).expect("MRF response body");
            crate::storage::storage_api::verify_tonic_rpc_response_proof(&canonical, &response.response_proof)
                .expect("response proof must authenticate the observation");
            for change in [
                |r: &mut MrfLifecycleRequest| r.protocol_version += 1,
                |r: &mut MrfLifecycleRequest| r.topology_fingerprint = "1".repeat(64),
                |r: &mut MrfLifecycleRequest| r.node_id = "2".repeat(64),
                |r: &mut MrfLifecycleRequest| r.command = Bytes::from_static(br#"{"operation":"list","limit":1}"#),
                |r: &mut MrfLifecycleRequest| r.challenge = Bytes::from_static(&[8; 16]),
            ] {
                let mut changed = body.clone();
                change(&mut changed);
                let changed_canonical =
                    canonical_mrf_lifecycle_response_body(&changed, &response).expect("changed request context");
                assert!(
                    crate::storage::storage_api::verify_tonic_rpc_response_proof(&changed_canonical, &response.response_proof)
                        .is_err(),
                    "response proof must not replay for another request"
                );
            }
            for changed in [
                rustfs_protos::proto_gen::node_service::MrfLifecycleResponse {
                    protocol_version: response.protocol_version + 1,
                    ..response.clone()
                },
                rustfs_protos::proto_gen::node_service::MrfLifecycleResponse {
                    result: Bytes::from_static(br#"{"result":"error","code":"checkpoint_unreadable"}"#),
                    ..response.clone()
                },
            ] {
                let changed_canonical = canonical_mrf_lifecycle_response_body(&body, &changed).expect("changed response");
                assert!(
                    crate::storage::storage_api::verify_tonic_rpc_response_proof(&changed_canonical, &response.response_proof)
                        .is_err(),
                    "altered response fields must invalidate the proof"
                );
            }
            let mut changed_proof = response.response_proof.to_vec();
            changed_proof[0] ^= 1;
            assert!(crate::storage::storage_api::verify_tonic_rpc_response_proof(&canonical, &changed_proof).is_err());
        }
    }

    fn heal_control_request(command: &[u8]) -> Request<HealControlRequest> {
        Request::new(HealControlRequest {
            version: rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            topology_fingerprint: "fingerprint".to_string(),
            command: Bytes::copy_from_slice(command),
        })
    }

    fn heal_control_test_endpoints(last_host: &str) -> EndpointServerPools {
        heal_control_test_endpoints_with_coordinator(last_host, false)
    }

    fn heal_control_test_endpoints_with_coordinator(last_host: &str, coordinator_local: bool) -> EndpointServerPools {
        let endpoints = ["node-a", "node-b", "node-c", last_host]
            .into_iter()
            .enumerate()
            .map(|(index, host)| {
                let mut endpoint = Endpoint::try_from(format!("http://{host}:9000/disk{}", index + 1).as_str())
                    .expect("test endpoint should parse");
                endpoint.is_local = coordinator_local && index == 0;
                endpoint.set_pool_index(0);
                endpoint.set_set_index(index / 2);
                endpoint.set_disk_index(index % 2);
                endpoint
            })
            .collect::<Vec<_>>();
        EndpointServerPools::from(vec![PoolEndpoints {
            legacy: false,
            set_count: 2,
            drives_per_set: 2,
            endpoints: Endpoints::from(endpoints),
            cmd_line: String::new(),
            platform: String::new(),
        }])
    }

    fn quota_two_pool_topologies() -> (EndpointServerPools, EndpointServerPools) {
        let mut original = heal_control_test_endpoints("node-d").as_ref().to_vec();
        let mut second = heal_control_test_endpoints("node-e").as_ref()[0].clone();
        for (index, endpoint) in second.endpoints.as_mut().iter_mut().enumerate() {
            *endpoint = Endpoint::try_from(format!("http://other-node-{index}:9000/disk{}", index + 1).as_str())
                .expect("disjoint second pool endpoint");
            endpoint.set_set_index(index / 2);
            endpoint.set_disk_index(index % 2);
        }
        original.push(second);
        let reindex = |pools: &mut Vec<PoolEndpoints>| {
            for (index, pool) in pools.iter_mut().enumerate() {
                for endpoint in pool.endpoints.as_mut() {
                    endpoint.set_pool_index(index);
                }
            }
        };
        reindex(&mut original);
        let mut swapped = original.clone();
        swapped.swap(0, 1);
        reindex(&mut swapped);
        (EndpointServerPools::from(original), EndpointServerPools::from(swapped))
    }

    #[test]
    fn quota_topology_fingerprint_binds_pool_order_after_reindexing() {
        let (original, swapped) = quota_two_pool_topologies();
        assert_ne!(
            heal_topology_fingerprint(&original).expect("valid original pools"),
            heal_topology_fingerprint(&swapped).expect("valid reordered pools"),
            "different pool zero lock owners must not share a quota coordinator identity"
        );
    }

    fn mark_v2_authenticated<T>(request: &mut Request<T>) {
        request
            .metadata_mut()
            .insert("x-rustfs-rpc-auth-version", "2".parse().expect("valid metadata value"));
    }

    fn sign_quota_test_request<T>(request: &mut Request<T>, body: &[u8], topology: &str) {
        request.metadata_mut().insert(
            rustfs_protos::QUOTA_MUTATION_TOPOLOGY_HEADER,
            topology.parse().expect("quota topology metadata"),
        );
        let body = rustfs_protos::canonical_quota_mutation_request_body(topology, body).expect("quota topology envelope");
        set_tonic_canonical_body_digest(request, &body).expect("quota request digest");
        mark_v2_authenticated(request);
    }

    fn signed_tier_prepare_request(mutation_id: uuid::Uuid, canonical_payload: Bytes) -> Request<TierMutationPrepareRequest> {
        let mut request = Request::new(TierMutationPrepareRequest {
            version: rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION,
            mutation_id: mutation_id.to_string(),
            canonical_payload,
            owner_lock_challenge: Bytes::new(),
        });
        let body = rustfs_protos::canonical_tier_mutation_rpc_body(
            request.get_ref().version,
            rustfs_protos::TierMutationRpcPhase::Prepare,
            mutation_id,
            &request.get_ref().canonical_payload,
        )
        .expect("small request should encode");
        set_tonic_canonical_body_digest(&mut request, &body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut request);
        request
    }

    fn delete_request_message(options: &str) -> DeleteRequest {
        DeleteRequest {
            bucket_incarnation_id: Default::default(),
            disk: "http://node-a:9000/data/rustfs0".to_string(),
            volume: "bucket".to_string(),
            path: "object".to_string(),
            options: options.to_string(),
            scanner_publication_lease_token: Vec::new().into(),
        }
    }

    #[tokio::test]
    async fn durable_rename_requires_its_own_authenticated_body_and_success() {
        let service = make_server();
        let mut message = RenameFileRequest {
            disk: "http://node-a:9000/data/rustfs0".to_owned(),
            src_volume: ".rustfs.sys/tmp".to_owned(),
            src_path: "integrity-stage/index".to_owned(),
            dst_volume: "bucket".to_owned(),
            dst_path: "object/index".to_owned(),
            durable: false,
        };
        let old_body = rustfs_protos::canonical_rename_file_request_body(&message).expect("ordinary rename body");
        message.durable = true;
        let mut tampered = Request::new(message.clone());
        set_tonic_canonical_body_digest(&mut tampered, &old_body).expect("digest");
        mark_v2_authenticated(&mut tampered);
        let error = service
            .rename_file(tampered)
            .await
            .expect_err("durability flag must be authenticated");
        assert_eq!(error.code(), tonic::Code::PermissionDenied);

        let body = rustfs_protos::canonical_rename_file_request_body(&message).expect("durable rename body");
        let mut request = Request::new(message);
        set_tonic_canonical_body_digest(&mut request, &body).expect("digest");
        mark_v2_authenticated(&mut request);
        let response = service
            .rename_file(request)
            .await
            .expect("valid digest passes the gate")
            .into_inner();
        assert!(!response.success, "unknown disk cannot apply the rename");
        assert!(!response.durability_applied, "failed publication cannot acknowledge durability");
    }

    #[tokio::test]
    async fn disk_mutation_body_digest_gate_runs_before_disk_lookup() {
        let service = make_server();

        // A digestless mutation stays accepted through the default fail-open gate (rolling
        // upgrade posture) and proceeds to the disk lookup.
        let digestless = service
            .delete(Request::new(delete_request_message("{}")))
            .await
            .expect("a digestless mutation must stay accepted while the strict gate is off");
        assert!(!digestless.into_inner().success, "the unknown test disk cannot resolve");

        // A digest bound to different request contents must be rejected before any disk work.
        let mut tampered = Request::new(delete_request_message("{}"));
        let other_body = rustfs_protos::canonical_delete_request_body(&delete_request_message("{\"recursive\":true}"))
            .expect("small request should encode");
        set_tonic_canonical_body_digest(&mut tampered, &other_body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut tampered);
        let tampered = service
            .delete(tampered)
            .await
            .expect_err("a tampered mutation must fail closed");
        assert_eq!(tampered.code(), tonic::Code::PermissionDenied);

        // A digest matching the received wire fields authenticates and proceeds to the disk lookup.
        let mut signed = Request::new(delete_request_message("{}"));
        let body = rustfs_protos::canonical_delete_request_body(signed.get_ref()).expect("small request should encode");
        set_tonic_canonical_body_digest(&mut signed, &body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut signed);
        let signed = service
            .delete(signed)
            .await
            .expect("a correctly body-bound mutation must pass the digest gate");
        assert!(!signed.into_inner().success, "the unknown test disk cannot resolve");
    }

    #[tokio::test]
    async fn delete_recovery_apply_rejects_excessive_batch_cardinality_before_lookup() {
        use crate::storage::storage_api::{DeleteOptions, DeleteRecoveryRpcOperation, FileInfoVersions};
        let service = make_server();
        for versions in [
            vec![FileInfoVersions::default(); 1001],
            vec![FileInfoVersions {
                name: "object".into(),
                versions: vec![Default::default(); 1001],
                ..Default::default()
            }],
        ] {
            let operation = DeleteRecoveryRpcOperation::ApplyVersions {
                versions,
                opts: DeleteOptions {
                    old_data_dir: Some(Uuid::new_v4()),
                    ..Default::default()
                },
            };
            let mut request = Request::new(RecoverDeleteTransactionRequest {
                disk: "unknown".into(),
                volume: "bucket".into(),
                protocol_version: 1,
                operation: rmp_serde::to_vec_named(&operation).expect("encode batch").into(),
            });
            let body =
                rustfs_protos::canonical_recover_delete_transaction_request_body(request.get_ref()).expect("canonical batch");
            set_tonic_canonical_body_digest(&mut request, &body).expect("batch digest");
            mark_v2_authenticated(&mut request);
            let error = service
                .recover_delete_transaction(request)
                .await
                .expect_err("oversized batch must reject before disk lookup");
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
        }
    }

    #[tokio::test]
    async fn delete_recovery_apply_rejects_legacy_cleanup_options_and_absolute_keys() {
        use crate::storage::storage_api::{DeleteOptions, DeleteRecoveryRpcOperation};
        let service = make_server();
        let valid = DeleteOptions {
            old_data_dir: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let mut invalid = vec![DeleteOptions::default()];
        for mutate in [
            |opts: &mut DeleteOptions| opts.old_data_dir = Some(Uuid::nil()),
            |opts: &mut DeleteOptions| opts.undo_delete = true,
            |opts: &mut DeleteOptions| opts.undo_write = true,
            |opts: &mut DeleteOptions| opts.recursive = true,
            |opts: &mut DeleteOptions| opts.immediate = true,
        ] {
            let mut opts = valid.clone();
            mutate(&mut opts);
            invalid.push(opts);
        }
        let mut operations = Vec::new();
        for opts in invalid {
            operations.push(DeleteRecoveryRpcOperation::ApplyVersion {
                object: "object".into(),
                file_info: Default::default(),
                force_del_marker: false,
                opts: opts.clone(),
            });
            operations.push(DeleteRecoveryRpcOperation::ApplyVersions {
                versions: Vec::new(),
                opts,
            });
        }
        operations.push(DeleteRecoveryRpcOperation::ApplyVersion {
            object: "/object".into(),
            file_info: Default::default(),
            force_del_marker: false,
            opts: valid.clone(),
        });
        operations.push(DeleteRecoveryRpcOperation::ApplyVersions {
            versions: vec![crate::storage::storage_api::FileInfoVersions {
                name: "/object".into(),
                ..Default::default()
            }],
            opts: valid,
        });
        for operation in operations {
            let mut request = Request::new(RecoverDeleteTransactionRequest {
                disk: "unknown".into(),
                volume: "bucket".into(),
                protocol_version: 1,
                operation: rmp_serde::to_vec_named(&operation).expect("encode apply operation").into(),
            });
            let body =
                rustfs_protos::canonical_recover_delete_transaction_request_body(request.get_ref()).expect("canonical apply");
            set_tonic_canonical_body_digest(&mut request, &body).expect("apply digest");
            mark_v2_authenticated(&mut request);
            let error = service
                .recover_delete_transaction(request)
                .await
                .expect_err("invalid apply must reject before disk lookup");
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
        }
    }

    #[tokio::test]
    async fn orphan_data_dir_probe_requires_body_bound_authentication() {
        let service = make_server();
        let operation = crate::storage::storage_api::DeleteRecoveryRpcOperation::InspectOrphanDataDir {
            path: format!("object/{}", uuid::Uuid::new_v4()),
        };
        let message = RecoverDeleteTransactionRequest {
            disk: "unknown".into(),
            volume: "bucket".into(),
            protocol_version: 1,
            operation: rmp_serde::to_vec_named(&operation).expect("encode orphan probe").into(),
        };
        let error = service
            .recover_delete_transaction(Request::new(message.clone()))
            .await
            .expect_err("unsigned probe must fail");
        assert_eq!(error.code(), tonic::Code::PermissionDenied);
        let mut tampered = Request::new(message.clone());
        let body = rustfs_protos::canonical_recover_delete_transaction_request_body(tampered.get_ref()).expect("canonical probe");
        set_tonic_canonical_body_digest(&mut tampered, &body).expect("probe digest");
        mark_v2_authenticated(&mut tampered);
        tampered.get_mut().volume = "other-bucket".into();
        let error = service
            .recover_delete_transaction(tampered)
            .await
            .expect_err("bucket scope must be body-bound");
        assert_eq!(error.code(), tonic::Code::PermissionDenied);
        let mut signed = Request::new(message);
        set_tonic_canonical_body_digest(&mut signed, &body).expect("probe digest");
        mark_v2_authenticated(&mut signed);
        let result = service
            .recover_delete_transaction(signed)
            .await
            .expect("signed probe reaches disk lookup")
            .into_inner();
        assert!(!result.success);
        assert!(result.error.is_some());
    }

    #[tokio::test]
    async fn delete_recovery_exists_requires_body_bound_authentication() {
        use crate::storage::storage_api::DeleteRecoveryRpcOperation;
        let service = make_server();
        let operation = DeleteRecoveryRpcOperation::Exists {
            object: "object".to_owned(),
        };
        let message = RecoverDeleteTransactionRequest {
            disk: "unknown".into(),
            volume: "bucket".into(),
            protocol_version: 1,
            operation: rmp_serde::to_vec_named(&operation).expect("encode existence probe").into(),
        };
        let error = service
            .recover_delete_transaction(Request::new(message.clone()))
            .await
            .expect_err("unsigned existence probe must fail");
        assert_eq!(error.code(), tonic::Code::PermissionDenied);
        for change_object in [false, true] {
            let mut request = Request::new(message.clone());
            let body = rustfs_protos::canonical_recover_delete_transaction_request_body(request.get_ref())
                .expect("canonical existence probe");
            set_tonic_canonical_body_digest(&mut request, &body).expect("existence digest");
            mark_v2_authenticated(&mut request);
            if change_object {
                request.get_mut().operation = rmp_serde::to_vec_named(&DeleteRecoveryRpcOperation::Exists {
                    object: "other-object".to_owned(),
                })
                .expect("encode changed key")
                .into();
            } else {
                request.get_mut().volume = "other-bucket".into();
            }
            let error = service
                .recover_delete_transaction(request)
                .await
                .expect_err("bucket and exact-key scopes must be body-bound");
            assert_eq!(error.code(), tonic::Code::PermissionDenied);
        }
        let mut request = Request::new(message);
        let body = rustfs_protos::canonical_recover_delete_transaction_request_body(request.get_ref())
            .expect("canonical existence probe");
        set_tonic_canonical_body_digest(&mut request, &body).expect("existence digest");
        mark_v2_authenticated(&mut request);
        let result = service
            .recover_delete_transaction(request)
            .await
            .expect("signed probe reaches disk lookup")
            .into_inner();
        assert!(!result.success, "an unavailable disk cannot establish absence");
        assert!(result.error.is_some());
    }

    #[tokio::test]
    async fn delete_recovery_requires_digest_and_valid_protocol_payload() {
        let service = make_server();
        let operation = crate::storage::storage_api::DeleteRecoveryRpcOperation::Discover {
            object: None,
            cursor: None,
            limit: 1,
        };
        let message = RecoverDeleteTransactionRequest {
            disk: "unknown".into(),
            volume: "bucket".into(),
            protocol_version: 1,
            operation: rmp_serde::to_vec_named(&operation).expect("encode discovery").into(),
        };
        let unsigned = service
            .recover_delete_transaction(Request::new(message.clone()))
            .await
            .expect_err("new RPC must reject unsigned requests");
        assert_eq!(unsigned.code(), tonic::Code::PermissionDenied);
        for digest in ["", "UNSIGNED-PAYLOAD"] {
            let mut request = Request::new(message.clone());
            request
                .metadata_mut()
                .insert("x-rustfs-content-sha256", digest.parse().expect("metadata"));
            mark_v2_authenticated(&mut request);
            let error = service
                .recover_delete_transaction(request)
                .await
                .expect_err("missing or unsigned digest");
            assert_eq!(error.code(), tonic::Code::PermissionDenied);
        }
        let mut invalid = message.clone();
        invalid.protocol_version = crate::storage::storage_api::BOUNDED_DELETE_PREPARE_PROTOCOL_VERSION + 1;
        let mut non_prepare = message.clone();
        non_prepare.protocol_version = crate::storage::storage_api::BOUNDED_DELETE_PREPARE_PROTOCOL_VERSION;
        let mut malformed = message.clone();
        malformed.operation = vec![0xc1].into();
        let mut trailing = message.clone();
        let mut payload = trailing.operation.to_vec();
        payload.push(0xc0);
        trailing.operation = payload.into();
        for (message, expected) in [
            (invalid, tonic::Code::Unimplemented),
            (non_prepare, tonic::Code::InvalidArgument),
            (malformed, tonic::Code::InvalidArgument),
            (trailing, tonic::Code::InvalidArgument),
        ] {
            let mut request = Request::new(message);
            let body =
                rustfs_protos::canonical_recover_delete_transaction_request_body(request.get_ref()).expect("canonical recovery");
            set_tonic_canonical_body_digest(&mut request, &body).expect("body digest");
            mark_v2_authenticated(&mut request);
            let error = service
                .recover_delete_transaction(request)
                .await
                .expect_err("invalid recovery input");
            assert_eq!(error.code(), expected);
        }
        let mut request = Request::new(message);
        let body =
            rustfs_protos::canonical_recover_delete_transaction_request_body(request.get_ref()).expect("canonical recovery");
        set_tonic_canonical_body_digest(&mut request, &body).expect("body digest");
        mark_v2_authenticated(&mut request);
        let response = service
            .recover_delete_transaction(request)
            .await
            .expect("valid request reaches disk lookup")
            .into_inner();
        assert!(!response.success);
        assert!(response.error.is_some());
    }

    /// Per-handler wiring check for every mutating disk RPC. A mismatched digest must be rejected
    /// (catches a handler that omits its `verify_disk_mutation_digest` gate) and a correctly
    /// body-bound digest must pass the gate (catches a handler wired to the wrong
    /// `canonical_*_request_body`, which would reject legitimate traffic). Both failure modes are
    /// realistic across these copy-pasted call sites and are otherwise invisible to the digestless
    /// fail-open tests.
    #[tokio::test]
    #[serial_test::serial]
    async fn every_mutating_handler_enforces_its_body_digest() {
        let service = make_server();
        let disk = "http://node-a:9000/data/rustfs0".to_string();
        let mut covered_methods = HashSet::new();

        macro_rules! assert_gated {
            ($method:ident, $msg:expr, $canonical:path) => {{
                assert!(
                    covered_methods.insert(normalized_rpc_method(stringify!($method))),
                    concat!("duplicate disk mutation test for ", stringify!($method)),
                );
                let msg = $msg;

                // Correct digest: the gate passes and the handler proceeds to the (unknown) disk
                // lookup, so it must NOT fail with PermissionDenied.
                let mut ok = Request::new(msg.clone());
                let body = $canonical(ok.get_ref()).expect("canonical body should encode");
                let quota_method = matches!(
                    stringify!($method),
                    "acquire_quota_mutation_fence" | "release_quota_mutation_fence" | "rename_data_with_quota_fence"
                );
                if quota_method {
                    sign_quota_test_request(&mut ok, &body, &"a".repeat(64));
                } else {
                    set_tonic_canonical_body_digest(&mut ok, &body).expect("digest metadata should encode");
                    mark_v2_authenticated(&mut ok);
                }
                if let Err(status) = service.$method(ok).await {
                    assert_ne!(
                        status.code(),
                        tonic::Code::PermissionDenied,
                        concat!(stringify!($method), ": a correctly body-bound request must pass the digest gate"),
                    );
                }

                // Mismatched digest: the gate must reject before any disk work.
                let mut bad = Request::new(msg);
                if quota_method {
                    sign_quota_test_request(&mut bad, b"unrelated-canonical-body", &"a".repeat(64));
                } else {
                    set_tonic_canonical_body_digest(&mut bad, b"unrelated-canonical-body")
                        .expect("digest metadata should encode");
                    mark_v2_authenticated(&mut bad);
                }
                let err = service
                    .$method(bad)
                    .await
                    .expect_err(concat!(stringify!($method), ": a tampered body must be rejected"));
                assert_eq!(
                    err.code(),
                    tonic::Code::PermissionDenied,
                    concat!(stringify!($method), " must fail closed on a body-digest mismatch"),
                );
            }};
        }

        temp_env::async_with_vars([("RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH", Some("true"))], async {
            assert!(covered_methods.insert(normalized_rpc_method("rename_data_batch")));
            let message = RenameDataBatchRequest {
                src_volume: "src".into(),
                src_path: "sp".into(),
                dst_volume: "dst".into(),
                dst_path: "dp".into(),
                items: vec![RenameDataBatchItem {
                    item_index: 0,
                    disk: disk.clone(),
                    file_info_msgpack: vec![0x80].into(),
                }],
            };

            let mut ok = Request::new(message.clone());
            let body = rustfs_protos::canonical_rename_data_batch_request_body(ok.get_ref())
                .expect("canonical batch body should encode");
            set_tonic_canonical_body_digest(&mut ok, &body).expect("batch digest metadata should encode");
            mark_v2_authenticated(&mut ok);
            if let Err(status) = service.rename_data_batch(ok).await {
                assert_ne!(
                    status.code(),
                    tonic::Code::PermissionDenied,
                    "rename_data_batch: a correctly body-bound request must pass the digest gate",
                );
            }

            let mut bad = Request::new(message);
            set_tonic_canonical_body_digest(&mut bad, b"unrelated-canonical-body").expect("batch digest metadata should encode");
            mark_v2_authenticated(&mut bad);
            let error = match service.rename_data_batch(bad).await {
                Err(error) => error,
                Ok(_) => panic!("rename_data_batch: a tampered body must be rejected"),
            };
            assert_eq!(
                error.code(),
                tonic::Code::PermissionDenied,
                "rename_data_batch must fail closed on a body-digest mismatch",
            );
        })
        .await;

        assert_gated!(
            rename_data,
            RenameDataRequest {
                bucket_incarnation_id: Default::default(),
                disk: disk.clone(),
                src_volume: "src".into(),
                src_path: "sp".into(),
                file_info: "{}".into(),
                dst_volume: "dst".into(),
                dst_path: "dp".into(),
                file_info_bin: vec![0x80].into(),
                scanner_publication_lease_token: Vec::new().into(),
            },
            rustfs_protos::canonical_rename_data_request_body
        );
        assert_gated!(
            rename_multipart_data,
            RenameDataRequest {
                src_volume: RUSTFS_META_MULTIPART_BUCKET.to_string(),
                ..Default::default()
            },
            rustfs_protos::canonical_rename_data_request_body
        );
        assert_gated!(
            recover_multipart_source,
            RecoverMultipartSourceRequest::default(),
            rustfs_protos::canonical_recover_multipart_source_request_body
        );
        assert_gated!(
            rename_data_with_quota_fence,
            RenameDataRequest {
                disk: disk.clone(),
                file_info: "{}".into(),
                ..Default::default()
            },
            rustfs_protos::canonical_rename_data_request_body
        );
        assert_gated!(
            rename_data_with_pool_meta_cas,
            RenameDataRequest::default(),
            rustfs_protos::canonical_rename_data_request_body
        );
        assert_gated!(
            undo_pool_meta_write,
            DeleteVersionRequest::default(),
            rustfs_protos::canonical_delete_version_request_body
        );
        assert_gated!(
            undo_failed_overwrite,
            DeleteVersionRequest::default(),
            rustfs_protos::canonical_delete_version_request_body
        );
        assert_gated!(
            pool_meta_native_recovery,
            PoolMetaNativeRecoveryRequest::default(),
            rustfs_protos::canonical_pool_meta_native_recovery_request_body
        );
        assert_gated!(
            delete_version,
            DeleteVersionRequest {
                bucket_incarnation_id: Default::default(),
                disk: disk.clone(),
                volume: "v".into(),
                path: "p".into(),
                file_info: "{}".into(),
                force_del_marker: false,
                opts: "{}".into(),
                file_info_bin: vec![0x80].into(),
                opts_bin: vec![0x80].into(),
            },
            rustfs_protos::canonical_delete_version_request_body
        );
        assert_gated!(
            rename_data_at_incarnation,
            RenameDataRequest {
                bucket_incarnation_id: vec![1; 16].into(),
                ..Default::default()
            },
            rustfs_protos::canonical_rename_data_request_body
        );
        assert_gated!(
            delete_version_at_incarnation,
            DeleteVersionRequest {
                bucket_incarnation_id: vec![1; 16].into(),
                ..Default::default()
            },
            rustfs_protos::canonical_delete_version_request_body
        );
        assert_gated!(
            delete_retired_marker,
            DeleteVersionRequest {
                bucket_incarnation_id: vec![1; 16].into(),
                disk: disk.clone(),
                volume: "v".into(),
                path: "p".into(),
                file_info: "{}".into(),
                force_del_marker: false,
                opts: "{}".into(),
                file_info_bin: vec![0x80].into(),
                opts_bin: vec![0x80].into(),
            },
            rustfs_protos::canonical_delete_version_request_body
        );
        assert_gated!(
            write_metadata_at_incarnation,
            WriteMetadataRequest {
                bucket_incarnation_id: vec![1; 16].into(),
                ..Default::default()
            },
            rustfs_protos::canonical_write_metadata_request_body
        );
        assert_gated!(
            delete_at_incarnation,
            DeleteRequest {
                bucket_incarnation_id: vec![1; 16].into(),
                ..Default::default()
            },
            rustfs_protos::canonical_delete_request_body
        );
        assert_gated!(
            guarded_delete_versions,
            GuardedDeleteVersionsRequest {
                disk: disk.clone(),
                volume: "v".into(),
                payload: vec![0x80].into(),
                probe_only: false,
            },
            rustfs_protos::canonical_guarded_delete_versions_request_body
        );
        assert_gated!(
            delete_versions,
            DeleteVersionsRequest {
                disk: disk.clone(),
                volume: "v".into(),
                versions: vec!["a".into()],
                opts: "{}".into(),
                versions_bin: vec![vec![0x80].into()],
                opts_bin: vec![0x80].into(),
            },
            rustfs_protos::canonical_delete_versions_request_body
        );
        assert_gated!(
            write_metadata,
            WriteMetadataRequest {
                bucket_incarnation_id: Default::default(),
                disk: disk.clone(),
                volume: "v".into(),
                path: "p".into(),
                file_info: "{}".into(),
                file_info_bin: vec![0x80].into(),
            },
            rustfs_protos::canonical_write_metadata_request_body
        );
        assert_gated!(
            update_metadata,
            UpdateMetadataRequest {
                disk: disk.clone(),
                volume: "v".into(),
                path: "p".into(),
                file_info: "{}".into(),
                opts: "{}".into(),
                file_info_bin: vec![0x80].into(),
                opts_bin: vec![0x80].into(),
            },
            rustfs_protos::canonical_update_metadata_request_body
        );
        assert_gated!(
            write_all,
            WriteAllRequest {
                disk: disk.clone(),
                volume: "v".into(),
                path: "p".into(),
                data: vec![0x01, 0x02].into(),
            },
            rustfs_protos::canonical_write_all_request_body
        );
        assert_gated!(
            write_format_control,
            WriteFormatControlRequest {
                disk: disk.clone(),
                path: "format.json.bootstrap".into(),
                data: vec![0x01, 0x02].into(),
            },
            rustfs_protos::canonical_write_format_control_request_body
        );
        assert_gated!(
            compare_and_update_file,
            CompareAndUpdateFileRequest {
                disk: disk.clone(),
                volume: "v".into(),
                path: "p".into(),
                expected: Some(vec![0x01].into()),
                replacement: Some(vec![0x02].into()),
            },
            rustfs_protos::canonical_compare_and_update_file_request_body
        );
        assert_gated!(
            delete,
            DeleteRequest {
                bucket_incarnation_id: Default::default(),
                disk: disk.clone(),
                volume: "v".into(),
                path: "p".into(),
                options: "{}".into(),
                scanner_publication_lease_token: Vec::new().into(),
            },
            rustfs_protos::canonical_delete_request_body
        );
        assert_gated!(
            acquire_snapshot_lease,
            SnapshotLeaseRequest {
                disk: disk.clone(),
                volume: "v".into(),
                path: "p".into(),
                ttl_ms: 60_000,
            },
            rustfs_protos::canonical_snapshot_lease_request_body
        );
        assert_gated!(
            acquire_quota_mutation_fence,
            SnapshotLeaseRequest {
                disk: disk.clone(),
                volume: ".rustfs.sys".into(),
                path: format!("tmp/quota-mutation-fences/{}", "a".repeat(64)),
                ttl_ms: 60_000,
            },
            rustfs_protos::canonical_snapshot_lease_request_body
        );
        assert_gated!(
            renew_snapshot_lease,
            SnapshotLeaseRenewRequest {
                disk: disk.clone(),
                volume: "v".into(),
                path: "p".into(),
                token: vec![1; 16].into(),
                ttl_ms: 60_000,
            },
            rustfs_protos::canonical_snapshot_lease_renew_request_body
        );
        assert_gated!(
            release_snapshot_lease,
            SnapshotLeaseReleaseRequest {
                disk: disk.clone(),
                volume: "v".into(),
                path: "p".into(),
                token: vec![1; 16].into(),
            },
            rustfs_protos::canonical_snapshot_lease_release_request_body
        );
        assert_gated!(
            release_quota_mutation_fence,
            SnapshotLeaseReleaseRequest {
                disk: disk.clone(),
                volume: ".rustfs.sys".into(),
                path: format!("tmp/quota-mutation-fences/{}", "a".repeat(64)),
                token: vec![0; 16].into(),
            },
            rustfs_protos::canonical_snapshot_lease_release_request_body
        );
        assert_gated!(
            delete_paths,
            DeletePathsRequest {
                disk: disk.clone(),
                volume: "v".into(),
                paths: vec!["a".into()],
            },
            rustfs_protos::canonical_delete_paths_request_body
        );
        assert_gated!(
            rename_file,
            RenameFileRequest {
                durable: false,
                disk: disk.clone(),
                src_volume: "src".into(),
                src_path: "sp".into(),
                dst_volume: "dst".into(),
                dst_path: "dp".into(),
            },
            rustfs_protos::canonical_rename_file_request_body
        );
        assert_gated!(
            rename_part,
            RenamePartRequest {
                disk: disk.clone(),
                src_volume: "src".into(),
                src_path: "sp".into(),
                dst_volume: "dst".into(),
                dst_path: "dp".into(),
                meta: vec![0x03].into(),
            },
            rustfs_protos::canonical_rename_part_request_body
        );
        assert_gated!(
            prepare_part_transaction,
            PreparePartTransactionRequest {
                disk: disk.clone(),
                src_volume: "src".into(),
                src_path: "sp".into(),
                dst_volume: "dst".into(),
                dst_path: "dp".into(),
                meta: vec![0x04].into(),
            },
            rustfs_protos::canonical_prepare_part_transaction_request_body
        );
        assert_gated!(
            recover_delete_transaction,
            RecoverDeleteTransactionRequest {
                disk: disk.clone(),
                volume: "dst".into(),
                protocol_version: 1,
                operation: vec![0x80].into()
            },
            rustfs_protos::canonical_recover_delete_transaction_request_body
        );
        assert_gated!(
            settle_part_transaction,
            SettlePartTransactionRequest {
                disk: disk.clone(),
                volume: "dst".into(),
                path: "dp".into(),
                rollback: true,
            },
            rustfs_protos::canonical_settle_part_transaction_request_body
        );
        assert_gated!(
            delete_volume,
            DeleteVolumeRequest {
                disk: disk.clone(),
                volume: "v".into(),
                force: true,
            },
            rustfs_protos::canonical_delete_volume_request_body
        );
        assert_gated!(
            make_volume,
            MakeVolumeRequest {
                disk: disk.clone(),
                volume: "v".into(),
            },
            rustfs_protos::canonical_make_volume_request_body
        );
        assert_gated!(
            make_volumes,
            MakeVolumesRequest {
                disk,
                volumes: vec!["v".into()],
            },
            rustfs_protos::canonical_make_volumes_request_body
        );

        let expected_methods = DISK_MUTATION_RPC_METHODS.into_iter().map(String::from).collect();
        assert_eq!(
            covered_methods, expected_methods,
            "the disk mutation exclusion set must exactly match handlers exercised by the independent digest test",
        );
    }

    #[tokio::test]
    async fn multipart_source_recovery_auth_scope_version_and_payload_are_fail_closed() {
        let service = make_server_for_context(None);
        let message = RecoverMultipartSourceRequest {
            disk: "unknown-source-disk".to_string(),
            path: "upload".to_string(),
            protocol_version: u32::from(MULTIPART_SOURCE_PROTOCOL_VERSION),
            operation: rmp_serde::to_vec_named(&MultipartSourceOperation::Inspect { lineage: None })
                .expect("inspection operation")
                .into(),
        };
        let signed = |message| {
            let mut request = Request::new(message);
            let body = rustfs_protos::canonical_recover_multipart_source_request_body(request.get_ref())
                .expect("canonical multipart recovery body");
            set_tonic_canonical_body_digest(&mut request, &body).expect("body digest");
            mark_v2_authenticated(&mut request);
            request
        };
        assert_eq!(
            service
                .recover_multipart_source(Request::new(message.clone()))
                .await
                .expect_err("unsigned recovery")
                .code(),
            tonic::Code::PermissionDenied
        );
        let mut legacy_auth = signed(message.clone());
        legacy_auth
            .metadata_mut()
            .insert("x-rustfs-rpc-auth-version", "1".parse().expect("legacy auth version"));
        assert_eq!(
            service
                .recover_multipart_source(legacy_auth)
                .await
                .expect_err("legacy authentication")
                .code(),
            tonic::Code::PermissionDenied
        );
        let mut tampered = signed(message.clone());
        tampered.get_mut().path.push_str("-changed");
        assert_eq!(
            service
                .recover_multipart_source(tampered)
                .await
                .expect_err("tampered source scope")
                .code(),
            tonic::Code::PermissionDenied
        );
        let mut unsupported = message.clone();
        unsupported.protocol_version = u32::from(MULTIPART_SOURCE_ABORT_V2_PROTOCOL_VERSION) + 1;
        assert_eq!(
            service
                .recover_multipart_source(signed(unsupported))
                .await
                .expect_err("unsupported protocol")
                .code(),
            tonic::Code::Unimplemented
        );
        for path in [
            "",
            "/upload",
            "../upload",
            "upload/../other",
            "upload//other",
            "upload\\other",
            "upload/",
        ] {
            let mut invalid = message.clone();
            invalid.path = path.to_string();
            assert_eq!(
                service
                    .recover_multipart_source(signed(invalid))
                    .await
                    .expect_err("noncanonical MPU scope")
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
        for payload in [
            Vec::new(),
            vec![0xc1],
            rmp_serde::to_vec_named(&serde_json::json!({ "operation": "inspect", "lineage": null, "volume": "other" }))
                .expect("unknown scope field"),
            {
                let mut trailing = message.operation.to_vec();
                trailing.push(0xc0);
                trailing
            },
        ] {
            let mut invalid = message.clone();
            invalid.operation = payload.into();
            assert_eq!(
                service
                    .recover_multipart_source(signed(invalid))
                    .await
                    .expect_err("invalid recovery operation")
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
        let source = multipart_rename_test_request(&rustfs_filemeta::FileInfo::default());
        let source_info: rustfs_filemeta::FileInfo = rmp_serde::from_slice(&source.file_info_bin).expect("captured source FI");
        let condition = require_source_condition(&source_info).expect("captured source condition");
        let generation = serde_json::json!({ "epoch": 1, "nonce": Uuid::new_v4() });
        let challenge = Uuid::new_v4();
        let round = serde_json::json!({
            "lineage": condition.lineage,
            "from_generation": condition.generation,
            "old_attempt": condition.attempt,
            "generation": generation,
            "round": challenge,
        });
        let disk_ids = (0..4).map(|_| Uuid::new_v4()).collect::<Vec<_>>();
        let snapshot = |slot| {
            serde_json::json!({
                "disk_id": disk_ids[slot], "physical_slot": slot, "lineage": condition.lineage,
                "generation": generation, "revision": 1, "phase": "recovering",
                "state_sha256": vec![2_u8; 32], "head_sha256": vec![3_u8; 32],
                "inventory_sha256": vec![4_u8; 32], "capability_sha256": null, "publication": null,
            })
        };
        for authentication in [
            serde_json::json!({ "class": "cluster_hmac", "mac": vec![0_u8; 32] }),
            serde_json::json!({ "class": "native_local" }),
        ] {
            let proofs = (0..2)
                .map(|slot| {
                    serde_json::json!({
                        "kind": "claimed", "challenge": challenge, "recovery": round,
                        "snapshot": snapshot(slot), "authentication": authentication,
                    })
                })
                .collect::<Vec<_>>();
            let operation: MultipartSourceOperation = serde_json::from_value(serde_json::json!({
                "operation": "restore", "expected": snapshot(0),
                "certificate": { "round": round, "disk_ids": disk_ids, "proofs": proofs },
            }))
            .expect("untrusted proof fields must decode without acquiring authority");
            let mut forged = message.clone();
            forged.operation = rmp_serde::to_vec_named(&operation).expect("forged proof operation").into();
            assert_eq!(
                service
                    .recover_multipart_source(signed(forged))
                    .await
                    .expect_err("outer body authentication cannot mint native recovery votes")
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
        let mut oversized = message.clone();
        oversized.operation = vec![0xc0; MultipartSourceOperation::max_wire_payload_bytes() + 1].into();
        assert_eq!(
            service
                .recover_multipart_source(signed(oversized))
                .await
                .expect_err("oversized operation")
                .code(),
            tonic::Code::ResourceExhausted
        );
        let response = service
            .recover_multipart_source(signed(message))
            .await
            .expect("valid request reaches disk lookup")
            .into_inner();
        assert!(!response.success && response.error.is_some());
        assert!(response.result.is_empty());
        assert_eq!(response.protocol_version, u32::from(MULTIPART_SOURCE_PROTOCOL_VERSION));
    }

    fn multipart_rename_test_request(file_info: &rustfs_filemeta::FileInfo) -> RenameDataRequest {
        let mut original = file_info.clone();
        original.data_dir = Some(Uuid::new_v4());
        original.mod_time = Some(OffsetDateTime::from_unix_timestamp(1).expect("source time"));
        original.erasure.data_blocks = 2;
        original.erasure.parity_blocks = 2;
        original.erasure.block_size = 1024;
        original.erasure.distribution = vec![1, 2, 3, 4];
        original.erasure.index = 1;
        let condition =
            capture_source_condition("bucket", "object", "upload", &original, Uuid::new_v4()).expect("captured source condition");
        let mut file_info = original;
        file_info.data_dir = Some(Uuid::new_v4());
        file_info.mod_time = Some(OffsetDateTime::from_unix_timestamp(2).expect("publication time"));
        condition.attach(&mut file_info).expect("publication transport metadata");
        RenameDataRequest {
            disk: "unknown-multipart-disk".to_string(),
            src_volume: RUSTFS_META_MULTIPART_BUCKET.to_string(),
            src_path: "upload".to_string(),
            dst_volume: "bucket".to_string(),
            dst_path: "object".to_string(),
            file_info: serde_json::to_string(&file_info).expect("FileInfo JSON"),
            file_info_bin: rmp_serde::to_vec_named(&file_info).expect("FileInfo MessagePack").into(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn multipart_rename_enforces_body_auth_scope_and_strict_file_info() {
        let service = make_server_for_context(None);
        let message = multipart_rename_test_request(&rustfs_filemeta::FileInfo::default());
        let signed = |message| {
            let mut request = Request::new(message);
            let body = rustfs_protos::canonical_rename_data_request_body(request.get_ref()).expect("canonical body");
            set_tonic_canonical_body_digest(&mut request, &body).expect("body digest");
            mark_v2_authenticated(&mut request);
            request
        };
        assert_eq!(
            service
                .rename_multipart_data(Request::new(message.clone()))
                .await
                .expect_err("unsigned multipart publication")
                .code(),
            tonic::Code::PermissionDenied
        );
        let mut tampered = signed(message.clone());
        tampered.get_mut().src_path.push_str("-changed");
        assert_eq!(
            service
                .rename_multipart_data(tampered)
                .await
                .expect_err("tampered source")
                .code(),
            tonic::Code::PermissionDenied
        );
        let mut legacy_auth = signed(message.clone());
        legacy_auth
            .metadata_mut()
            .insert("x-rustfs-rpc-auth-version", "1".parse().expect("auth version"));
        assert_eq!(
            service
                .rename_multipart_data(legacy_auth)
                .await
                .expect_err("new multipart publication cannot use legacy authentication")
                .code(),
            tonic::Code::PermissionDenied
        );
        for (source, destination) in [
            ("bucket", "other-bucket"),
            (RUSTFS_META_MULTIPART_BUCKET, RUSTFS_META_MULTIPART_BUCKET),
            (RUSTFS_META_MULTIPART_BUCKET, RUSTFS_META_TMP_BUCKET),
        ] {
            let mut invalid = message.clone();
            invalid.src_volume = source.to_string();
            invalid.dst_volume = destination.to_string();
            assert_eq!(
                service
                    .rename_multipart_data(signed(invalid))
                    .await
                    .expect_err("multipart method must reject unrelated source or staging destination")
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
        for binary in [Vec::new(), b"invalid-msgpack".to_vec(), {
            let mut trailing = message.file_info_bin.to_vec();
            trailing.push(0xc0);
            trailing
        }] {
            let mut invalid = message.clone();
            invalid.file_info_bin = binary.into();
            assert_eq!(
                service
                    .rename_multipart_data(signed(invalid))
                    .await
                    .expect_err("new method cannot fall back to valid JSON or ignore trailing FileInfo bytes")
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
        let mut invalid_incarnation = message.clone();
        invalid_incarnation.bucket_incarnation_id = vec![0; 16].into();
        assert_eq!(
            service
                .rename_multipart_data(signed(invalid_incarnation))
                .await
                .expect_err("the dedicated method must retain incarnation validation")
                .code(),
            tonic::Code::InvalidArgument
        );
        let valid = service
            .rename_multipart_data(signed(message.clone()))
            .await
            .expect("valid new multipart request should reach the unbound target")
            .into_inner();
        assert!(!valid.success && valid.error.is_some());
        let mut legacy = message;
        let mut legacy_info: rustfs_filemeta::FileInfo = rmp_serde::from_slice(&legacy.file_info_bin).expect("legacy FileInfo");
        let condition = require_source_condition(&legacy_info).expect("captured source");
        strip_native_controls(&mut legacy_info.metadata);
        legacy_info.data_dir = Some(condition.lineage.original_data_dir);
        legacy_info.mod_time =
            Some(OffsetDateTime::from_unix_timestamp_nanos(condition.lineage.created_unix_nanos).expect("source time"));
        legacy_info.version_id = condition.lineage.original_version_id;
        legacy.file_info = serde_json::to_string(&legacy_info).expect("legacy original-DD FileInfo JSON");
        legacy.file_info_bin = Bytes::new();
        let legacy = service
            .rename_data(signed(legacy))
            .await
            .expect("new peers must retain old-coordinator JSON RenameData compatibility")
            .into_inner();
        assert!(!legacy.success && legacy.error.is_some());
    }

    #[tokio::test]
    async fn multipart_rename_requires_captured_condition_and_exact_target() {
        let service = make_server_for_context(None);
        let message = multipart_rename_test_request(&rustfs_filemeta::FileInfo::default());
        let mut missing = message.clone();
        let mut info: rustfs_filemeta::FileInfo = rmp_serde::from_slice(&missing.file_info_bin).expect("FileInfo");
        strip_native_controls(&mut info.metadata);
        missing.file_info_bin = rmp_serde::to_vec_named(&info).expect("missing condition FileInfo").into();
        let mut conflicting = message.clone();
        let mut info: rustfs_filemeta::FileInfo = rmp_serde::from_slice(&conflicting.file_info_bin).expect("FileInfo");
        info.metadata
            .insert("x-minio-internal-multipart-source-condition".to_string(), "00".to_string());
        conflicting.file_info_bin = rmp_serde::to_vec_named(&info).expect("conflicting condition FileInfo").into();
        let mut other_source = message.clone();
        other_source.src_path = "another-upload".to_string();
        let mut other_target = message.clone();
        other_target.dst_path = "another-object".to_string();
        let mut other_bucket = message;
        other_bucket.dst_volume = "another-bucket".to_string();
        for message in [missing, conflicting, other_source, other_target, other_bucket] {
            let mut request = Request::new(message);
            let body = rustfs_protos::canonical_rename_data_request_body(request.get_ref()).expect("canonical body");
            set_tonic_canonical_body_digest(&mut request, &body).expect("body digest");
            mark_v2_authenticated(&mut request);
            assert_eq!(
                service
                    .rename_multipart_data(request)
                    .await
                    .expect_err("invalid captured source scope")
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
    }

    #[tokio::test]
    async fn multipart_rename_preserves_topology_bound_quota_enforcement() {
        use crate::storage::storage_api::ecstore_disk::QUOTA_MUTATION_FENCE_METADATA_SUFFIX;

        let service = make_server_for_context(None);
        let mut file_info = rustfs_filemeta::FileInfo::default();
        rustfs_utils::http::metadata_compat::insert_str(
            &mut file_info.metadata,
            QUOTA_MUTATION_FENCE_METADATA_SUFFIX,
            Uuid::new_v4().to_string(),
        );
        let message = multipart_rename_test_request(&file_info);
        let mut missing_topology = Request::new(message.clone());
        let body = rustfs_protos::canonical_rename_data_request_body(&message).expect("canonical body");
        set_tonic_canonical_body_digest(&mut missing_topology, &body).expect("body digest");
        mark_v2_authenticated(&mut missing_topology);
        assert_eq!(
            service
                .rename_multipart_data(missing_topology)
                .await
                .expect_err("multipart quota tokens must not be downgraded to an ordinary signed rename")
                .code(),
            tonic::Code::InvalidArgument
        );
        let mut valid = Request::new(message.clone());
        sign_quota_test_request(&mut valid, &body, &"a".repeat(64));
        assert_eq!(
            service
                .rename_multipart_data(valid)
                .await
                .expect_err("valid topology authentication must still require a ready target")
                .code(),
            tonic::Code::FailedPrecondition
        );
        let mut changed_topology = Request::new(message);
        sign_quota_test_request(&mut changed_topology, &body, &"a".repeat(64));
        changed_topology.metadata_mut().insert(
            rustfs_protos::QUOTA_MUTATION_TOPOLOGY_HEADER,
            "b".repeat(64).parse().expect("changed topology"),
        );
        assert_eq!(
            service
                .rename_multipart_data(changed_topology)
                .await
                .expect_err("multipart topology must remain bound to its digest")
                .code(),
            tonic::Code::PermissionDenied
        );
    }

    #[tokio::test]
    async fn pool_meta_native_handlers_reject_unsigned_requests_and_legacy_guard_dispatch() {
        let service = make_server();
        assert_eq!(
            service
                .rename_data_with_pool_meta_cas(Request::new(RenameDataRequest::default()))
                .await
                .expect_err("native CAS requires body authentication")
                .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            service
                .undo_pool_meta_write(Request::new(DeleteVersionRequest::default()))
                .await
                .expect_err("native undo requires body authentication")
                .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            service
                .pool_meta_native_recovery(Request::new(PoolMetaNativeRecoveryRequest::default()))
                .await
                .expect_err("native recovery requires body authentication")
                .code(),
            tonic::Code::PermissionDenied
        );
        let mut info = rustfs_filemeta::FileInfo::default();
        rustfs_utils::http::metadata_compat::insert_str(
            &mut info.metadata,
            crate::storage::storage_api::ecstore_disk::POOL_META_NATIVE_CAS_METADATA_SUFFIX,
            format!("{{\"attempt_id\":\"{}\",\"parent\":null}}", Uuid::new_v4()),
        );
        let encoded = rmp_serde::to_vec_named(&info).expect("FileInfo fixture must encode");
        macro_rules! signed {
            ($message:expr, $canonical:path) => {{
                let mut request = Request::new($message);
                let body = $canonical(request.get_ref()).expect("canonical body must encode");
                set_tonic_canonical_body_digest(&mut request, &body).expect("body digest must encode");
                mark_v2_authenticated(&mut request);
                request
            }};
        }
        let rename = RenameDataRequest {
            disk: "unknown-disk".to_owned(),
            src_volume: ".rustfs.sys/tmp".to_owned(),
            src_path: "staged".to_owned(),
            dst_volume: ".rustfs.sys".to_owned(),
            dst_path: "pool.bin".to_owned(),
            file_info_bin: encoded.clone().into(),
            ..Default::default()
        };
        assert_eq!(
            service
                .rename_data(signed!(rename, rustfs_protos::canonical_rename_data_request_body))
                .await
                .expect_err("a guarded rename must use the explicit enforcing method")
                .code(),
            tonic::Code::InvalidArgument
        );
        let opts = crate::storage::storage_api::DeleteOptions {
            undo_write: true,
            old_data_dir: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let undo = DeleteVersionRequest {
            disk: "unknown-disk".to_owned(),
            volume: ".rustfs.sys".to_owned(),
            path: "pool.bin".to_owned(),
            file_info_bin: encoded.into(),
            opts_bin: rmp_serde::to_vec_named(&opts).expect("undo fixture must encode").into(),
            ..Default::default()
        };
        assert_eq!(
            service
                .delete_version(signed!(undo, rustfs_protos::canonical_delete_version_request_body))
                .await
                .expect_err("a guarded undo must use the explicit enforcing method")
                .code(),
            tonic::Code::InvalidArgument
        );
        let mut invalid_payloads = vec![vec![], vec![0xc1], vec![0x90, 0xc0]];
        for operation in ["probe", "inspect_identity"] {
            for field in ["object", "path"] {
                let mut value = serde_json::json!({"operation":operation});
                value[field] = serde_json::json!("pool.bin");
                invalid_payloads.push(rmp_serde::to_vec_named(&value).expect("unknown-field request fixture must encode"));
            }
        }
        for payload in invalid_payloads {
            let request = PoolMetaNativeRecoveryRequest {
                disk: "unknown-disk".to_owned(),
                payload: payload.clone().into(),
            };
            assert_eq!(
                service
                    .pool_meta_native_recovery(signed!(request, rustfs_protos::canonical_pool_meta_native_recovery_request_body))
                    .await
                    .expect_err("malformed recovery must stop before disk lookup")
                    .code(),
                tonic::Code::InvalidArgument,
                "invalid native recovery payload: {payload:?}"
            );
        }
    }

    #[tokio::test]
    async fn quota_fence_handlers_reject_unsigned_requests_wrong_scopes_and_invalid_tokens() {
        use crate::storage::storage_api::ecstore_disk::QUOTA_MUTATION_FENCE_METADATA_SUFFIX;
        use rustfs_filemeta::FileInfo;

        let service = super::make_server_for_slot(super::ServerContextSlot::new());
        macro_rules! signed {
            ($message:expr, $canonical:path) => {{
                let mut request = Request::new($message);
                let body = $canonical(request.get_ref()).expect("quota request canonical body");
                sign_quota_test_request(&mut request, &body, &"a".repeat(64));
                request
            }};
        }
        assert_eq!(
            service
                .acquire_quota_mutation_fence(Request::new(SnapshotLeaseRequest::default()))
                .await
                .expect_err("unsigned acquire")
                .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            service
                .release_quota_mutation_fence(Request::new(SnapshotLeaseReleaseRequest::default()))
                .await
                .expect_err("unsigned release")
                .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            service
                .rename_data_with_quota_fence(Request::new(RenameDataRequest::default()))
                .await
                .expect_err("unsigned rename")
                .code(),
            tonic::Code::PermissionDenied
        );

        for (volume, path) in [
            ("bucket", format!("tmp/quota-mutation-fences/{}", "a".repeat(64))),
            (".rustfs.sys", "tmp/quota-mutation-fences/not-a-digest".to_string()),
        ] {
            let acquire = SnapshotLeaseRequest {
                volume: volume.into(),
                path: path.clone(),
                ..Default::default()
            };
            let release = SnapshotLeaseReleaseRequest {
                volume: volume.into(),
                path,
                token: vec![0; 16].into(),
                ..Default::default()
            };
            assert_eq!(
                service
                    .acquire_quota_mutation_fence(signed!(acquire, rustfs_protos::canonical_snapshot_lease_request_body))
                    .await
                    .expect_err("invalid acquire scope")
                    .code(),
                tonic::Code::InvalidArgument
            );
            assert_eq!(
                service
                    .release_quota_mutation_fence(signed!(release, rustfs_protos::canonical_snapshot_lease_release_request_body))
                    .await
                    .expect_err("invalid release scope")
                    .code(),
                tonic::Code::InvalidArgument
            );
        }

        for token in [None, Some("not-a-uuid".to_string()), Some(Uuid::nil().to_string())] {
            let mut file_info = FileInfo::default();
            if let Some(token) = token {
                rustfs_utils::http::metadata_compat::insert_str(
                    &mut file_info.metadata,
                    QUOTA_MUTATION_FENCE_METADATA_SUFFIX,
                    token,
                );
            }
            let message = RenameDataRequest {
                file_info: serde_json::to_string(&file_info).expect("file info"),
                ..Default::default()
            };
            assert_eq!(
                service
                    .rename_data_with_quota_fence(signed!(message, rustfs_protos::canonical_rename_data_request_body))
                    .await
                    .expect_err("invalid quota token")
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
        let mut file_info = FileInfo::default();
        rustfs_utils::http::metadata_compat::insert_str(
            &mut file_info.metadata,
            QUOTA_MUTATION_FENCE_METADATA_SUFFIX,
            Uuid::new_v4().to_string(),
        );
        file_info.metadata.insert(
            format!("x-minio-internal-{QUOTA_MUTATION_FENCE_METADATA_SUFFIX}"),
            Uuid::new_v4().to_string(),
        );
        let conflicting = RenameDataRequest {
            file_info: serde_json::to_string(&file_info).expect("file info"),
            ..Default::default()
        };
        assert_eq!(
            service
                .rename_data_with_quota_fence(signed!(conflicting, rustfs_protos::canonical_rename_data_request_body))
                .await
                .expect_err("conflicting quota tokens")
                .code(),
            tonic::Code::InvalidArgument
        );

        let path = format!("tmp/quota-mutation-fences/{}", "a".repeat(64));
        let acquire = SnapshotLeaseRequest {
            volume: ".rustfs.sys".into(),
            path: path.clone(),
            ..Default::default()
        };
        assert_eq!(
            service
                .acquire_quota_mutation_fence(signed!(acquire, rustfs_protos::canonical_snapshot_lease_request_body))
                .await
                .expect_err("quota acquire requires a captured ready target")
                .code(),
            tonic::Code::FailedPrecondition
        );
        let release = SnapshotLeaseReleaseRequest {
            volume: ".rustfs.sys".into(),
            path,
            token: vec![0; 16].into(),
            ..Default::default()
        };
        assert_eq!(
            service
                .release_quota_mutation_fence(signed!(release, rustfs_protos::canonical_snapshot_lease_release_request_body))
                .await
                .expect_err("quota release requires a captured ready target")
                .code(),
            tonic::Code::FailedPrecondition
        );
        rustfs_utils::http::metadata_compat::insert_str(
            &mut file_info.metadata,
            QUOTA_MUTATION_FENCE_METADATA_SUFFIX,
            Uuid::new_v4().to_string(),
        );
        let valid = RenameDataRequest {
            file_info: serde_json::to_string(&file_info).expect("file info"),
            ..Default::default()
        };
        assert_eq!(
            service
                .rename_data_with_quota_fence(signed!(valid, rustfs_protos::canonical_rename_data_request_body))
                .await
                .expect_err("quota rename requires a captured ready target")
                .code(),
            tonic::Code::FailedPrecondition
        );
    }

    #[tokio::test]
    async fn quota_fence_handlers_reject_missing_duplicate_malformed_and_tampered_topology() {
        let service = super::make_server_for_slot(super::ServerContextSlot::new());
        macro_rules! rejects_invalid_topology {
            ($method:ident, $message:expr, $canonical:path) => {{
                for case in [
                    "missing",
                    "duplicate",
                    "empty",
                    "short",
                    "uppercase",
                    "nonhex",
                    "tampered",
                    "v1",
                ] {
                    let mut request = Request::new($message);
                    let body = $canonical(request.get_ref()).expect("quota canonical body");
                    sign_quota_test_request(&mut request, &body, &"a".repeat(64));
                    let header = rustfs_protos::QUOTA_MUTATION_TOPOLOGY_HEADER;
                    match case {
                        "missing" => {
                            request.metadata_mut().remove(header);
                        }
                        "duplicate" => {
                            request
                                .metadata_mut()
                                .append(header, "a".repeat(64).parse().expect("header"));
                        }
                        "empty" => {
                            request.metadata_mut().insert(header, "".parse().expect("header"));
                        }
                        "short" => {
                            request
                                .metadata_mut()
                                .insert(header, "a".repeat(63).parse().expect("header"));
                        }
                        "uppercase" => {
                            request
                                .metadata_mut()
                                .insert(header, "A".repeat(64).parse().expect("header"));
                        }
                        "nonhex" => {
                            request
                                .metadata_mut()
                                .insert(header, "g".repeat(64).parse().expect("header"));
                        }
                        "tampered" => {
                            request
                                .metadata_mut()
                                .insert(header, "b".repeat(64).parse().expect("header"));
                        }
                        "v1" => {
                            request
                                .metadata_mut()
                                .insert("x-rustfs-rpc-auth-version", "1".parse().expect("auth version"));
                        }
                        _ => unreachable!(),
                    }
                    assert_eq!(
                        service.$method(request).await.expect_err(case).code(),
                        tonic::Code::PermissionDenied,
                        "{} must reject {case} topology authentication before resolving a disk",
                        stringify!($method)
                    );
                }
            }};
        }
        rejects_invalid_topology!(
            acquire_quota_mutation_fence,
            SnapshotLeaseRequest::default(),
            rustfs_protos::canonical_snapshot_lease_request_body
        );
        rejects_invalid_topology!(
            release_quota_mutation_fence,
            SnapshotLeaseReleaseRequest::default(),
            rustfs_protos::canonical_snapshot_lease_release_request_body
        );
        rejects_invalid_topology!(
            rename_data_with_quota_fence,
            RenameDataRequest::default(),
            rustfs_protos::canonical_rename_data_request_body
        );
    }

    #[tokio::test]
    async fn snapshot_lease_acquire_and_renew_handlers_fail_closed_for_missing_disk() {
        let service = make_server();
        let disk = "http://node-a:9000/data/rustfs0".to_string();

        let mut acquire = Request::new(SnapshotLeaseRequest {
            disk: disk.clone(),
            volume: "v".into(),
            path: "p".into(),
            ttl_ms: 60_000,
        });
        let acquire_body =
            rustfs_protos::canonical_snapshot_lease_request_body(acquire.get_ref()).expect("acquire request body should encode");
        set_tonic_canonical_body_digest(&mut acquire, &acquire_body).expect("acquire digest metadata should encode");
        mark_v2_authenticated(&mut acquire);
        let acquire = service
            .acquire_snapshot_lease(acquire)
            .await
            .expect("missing-disk acquire should return a protocol response")
            .into_inner();

        let mut renew = Request::new(SnapshotLeaseRenewRequest {
            disk,
            volume: "v".into(),
            path: "p".into(),
            token: vec![1; 16].into(),
            ttl_ms: 60_000,
        });
        let renew_body = rustfs_protos::canonical_snapshot_lease_renew_request_body(renew.get_ref())
            .expect("renew request body should encode");
        set_tonic_canonical_body_digest(&mut renew, &renew_body).expect("renew digest metadata should encode");
        mark_v2_authenticated(&mut renew);
        let renew = service
            .renew_snapshot_lease(renew)
            .await
            .expect("missing-disk renew should return a protocol response")
            .into_inner();

        for response in [acquire, renew] {
            assert!(!response.success);
            assert!(response.token.is_empty());
            assert_eq!(response.protocol_version, 1);
            assert_eq!(response.error, Some(DiskError::other("cannot find disk").into()));
        }
    }

    #[tokio::test]
    async fn heal_control_requires_body_bound_auth_before_topology_validation() {
        let service = make_heal_control_server();
        let unsigned = service
            .heal_control(heal_control_request(b"query"))
            .await
            .expect_err("unsigned request must fail");
        assert_eq!(unsigned.code(), tonic::Code::PermissionDenied);

        let mut tampered = heal_control_request(b"query");
        let other_body = rustfs_protos::canonical_heal_control_request_body(
            rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            "fingerprint",
            b"cancel",
        )
        .expect("small request should encode");
        set_tonic_canonical_body_digest(&mut tampered, &other_body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut tampered);
        let tampered = service.heal_control(tampered).await.expect_err("tampered request must fail");
        assert_eq!(tampered.code(), tonic::Code::PermissionDenied);

        let mut signed = heal_control_request(b"query");
        let body = rustfs_protos::canonical_heal_control_request_body(
            rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            "fingerprint",
            b"query",
        )
        .expect("small request should encode");
        set_tonic_canonical_body_digest(&mut signed, &body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut signed);
        let unavailable = service
            .heal_control(signed)
            .await
            .expect_err("authenticated commands still require initialized topology");
        assert_eq!(unavailable.code(), tonic::Code::FailedPrecondition);
    }

    #[tokio::test]
    async fn tier_mutation_control_requires_body_bound_auth_before_store_lookup() {
        let _ = rustfs_credentials::set_global_rpc_secret("tier-mutation-control-auth-test-secret".to_string());
        let service = make_tier_mutation_control_server_for_context(None);
        let mutation_id = uuid::Uuid::new_v4();
        let unsigned = service
            .prepare_tier_mutation(Request::new(TierMutationPrepareRequest {
                version: rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION,
                mutation_id: mutation_id.to_string(),
                canonical_payload: Bytes::from_static(b"intent"),
                owner_lock_challenge: Bytes::new(),
            }))
            .await
            .expect_err("unsigned request must fail before store lookup");
        assert_eq!(unsigned.code(), tonic::Code::PermissionDenied);

        let mut tampered = signed_tier_prepare_request(mutation_id, Bytes::from_static(b"intent"));
        let other_body = rustfs_protos::canonical_tier_mutation_rpc_body(
            rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION,
            rustfs_protos::TierMutationRpcPhase::Commit,
            mutation_id,
            b"intent",
        )
        .expect("small request should encode");
        set_tonic_canonical_body_digest(&mut tampered, &other_body).expect("digest metadata should encode");
        let tampered = service
            .prepare_tier_mutation(tampered)
            .await
            .expect_err("phase replay must fail body-bound authentication");
        assert_eq!(tampered.code(), tonic::Code::PermissionDenied);

        let signed = signed_tier_prepare_request(mutation_id, Bytes::from_static(b"intent"));
        let unavailable = service
            .prepare_tier_mutation(signed)
            .await
            .expect("authenticated v4 pre-dispatch rejection should be signed")
            .into_inner();
        assert!(!unavailable.success);
        assert_eq!(unavailable.failure_class, TierMutationFailureClass::PreDispatchRejected as i32);
        assert_eq!(unavailable.error_info.as_deref(), Some("tier mutation object store is not initialized"));
        let canonical =
            rustfs_protos::canonical_tier_mutation_rpc_response_body(rustfs_protos::TierMutationRpcResponseProofInput {
                version: rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION,
                phase: rustfs_protos::TierMutationRpcPhase::Prepare,
                mutation_id,
                canonical_payload: b"intent",
                success: false,
                state: TierMutationPeerState::Unspecified as i32,
                applied: false,
                error_info: Some("tier mutation object store is not initialized"),
                failure_class: TierMutationFailureClass::PreDispatchRejected as i32,
            })
            .expect("small response should encode");
        crate::storage::storage_api::verify_tonic_rpc_response_proof(&canonical, &unavailable.response_proof)
            .expect("v4 pre-dispatch rejection must authenticate its failure class");
    }

    #[tokio::test]
    async fn tier_mutation_control_requires_canonical_mutation_id() {
        let service = make_tier_mutation_control_server_for_context(None);
        let mutation_id = uuid::Uuid::new_v4().to_string().to_uppercase();
        let error = service
            .prepare_tier_mutation(Request::new(TierMutationPrepareRequest {
                version: rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION,
                mutation_id,
                canonical_payload: Bytes::from_static(b"intent"),
                owner_lock_challenge: Bytes::new(),
            }))
            .await
            .expect_err("uppercase UUID must not pass canonical request binding");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn tier_mutation_control_rejects_unsupported_protocol_version_before_store_lookup() {
        let service = make_tier_mutation_control_server_for_context(None);
        let mutation_id = uuid::Uuid::new_v4();
        let payload = Bytes::from_static(b"intent");
        let unsupported_version = rustfs_protos::TIER_MUTATION_RPC_PREVIOUS_PROTOCOL_VERSION - 1;
        let mut request = Request::new(TierMutationPrepareRequest {
            version: unsupported_version,
            mutation_id: mutation_id.to_string(),
            canonical_payload: payload,
            owner_lock_challenge: Bytes::new(),
        });
        let body = rustfs_protos::canonical_tier_mutation_rpc_body(
            request.get_ref().version,
            rustfs_protos::TierMutationRpcPhase::Prepare,
            mutation_id,
            &request.get_ref().canonical_payload,
        )
        .expect("old-version request should encode for rejection test");
        set_tonic_canonical_body_digest(&mut request, &body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut request);

        let error = service
            .prepare_tier_mutation(request)
            .await
            .expect_err("old tier mutation protocol version must fail closed");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            error.message(),
            format!("unsupported tier mutation peer protocol version: {}", unsupported_version)
        );
    }

    #[tokio::test]
    async fn tier_mutation_control_accepts_v3_before_store_lookup() {
        let service = make_tier_mutation_control_server_for_context(None);
        let mutation_id = uuid::Uuid::new_v4();
        let payload = Bytes::from_static(b"intent");
        let mut request = Request::new(TierMutationPrepareRequest {
            version: rustfs_protos::TIER_MUTATION_RPC_PREVIOUS_PROTOCOL_VERSION,
            mutation_id: mutation_id.to_string(),
            canonical_payload: payload,
            owner_lock_challenge: Bytes::new(),
        });
        let body = rustfs_protos::canonical_tier_mutation_rpc_body(
            request.get_ref().version,
            rustfs_protos::TierMutationRpcPhase::Prepare,
            mutation_id,
            &request.get_ref().canonical_payload,
        )
        .expect("v3 request should encode");
        set_tonic_canonical_body_digest(&mut request, &body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut request);

        let error = service
            .prepare_tier_mutation(request)
            .await
            .expect_err("accepted v3 request should reach the missing-store check");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(error.message(), "tier mutation object store is not initialized");
    }

    #[tokio::test]
    async fn tier_mutation_control_rejects_oversized_prepare_before_auth_and_store_lookup() {
        let service = make_tier_mutation_control_server_for_context(None);
        let mutation_id = uuid::Uuid::new_v4();
        let oversized = Bytes::from(vec![0; rustfs_protos::TIER_MUTATION_RPC_MAX_PREPARE_PAYLOAD_SIZE + 1]);
        let error = service
            .prepare_tier_mutation(Request::new(TierMutationPrepareRequest {
                version: rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION,
                mutation_id: mutation_id.to_string(),
                canonical_payload: oversized,
                owner_lock_challenge: Bytes::new(),
            }))
            .await
            .expect_err("oversized prepare must fail before digest construction");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn tier_mutation_control_rejects_invalid_abort_payload_before_auth_and_store_lookup() {
        let service = make_tier_mutation_control_server_for_context(None);
        let mutation_id = uuid::Uuid::new_v4();
        let empty = service
            .abort_tier_mutation(Request::new(TierMutationAbortRequest {
                version: rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION,
                mutation_id: mutation_id.to_string(),
                canonical_payload: Bytes::new(),
            }))
            .await
            .expect_err("empty abort must fail before digest construction");
        assert_eq!(empty.code(), tonic::Code::InvalidArgument);

        let oversized = Bytes::from(vec![0; rustfs_protos::TIER_MUTATION_RPC_MAX_ABORT_PAYLOAD_SIZE + 1]);
        let error = service
            .abort_tier_mutation(Request::new(TierMutationAbortRequest {
                version: rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION,
                mutation_id: mutation_id.to_string(),
                canonical_payload: oversized,
            }))
            .await
            .expect_err("oversized abort must fail before digest construction");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn tier_mutation_peer_state_wire_constants_match_generated_proto() {
        assert_eq!(
            super::TIER_MUTATION_PEER_STATE_UNSPECIFIED_WIRE,
            TierMutationPeerState::Unspecified as i32
        );
        assert_eq!(super::TIER_MUTATION_PEER_STATE_PREPARED_WIRE, TierMutationPeerState::Prepared as i32);
        assert_eq!(super::TIER_MUTATION_PEER_STATE_COMMITTED_WIRE, TierMutationPeerState::Committed as i32);
        assert_eq!(super::TIER_MUTATION_PEER_STATE_ABORTED_WIRE, TierMutationPeerState::Aborted as i32);
    }

    #[test]
    fn tier_mutation_error_info_bound_preserves_utf8_and_byte_limit() {
        let ascii = "a".repeat(rustfs_protos::TIER_MUTATION_RPC_MAX_ERROR_INFO_SIZE + 1);
        let bounded = super::bounded_tier_mutation_error_info(ascii);
        assert_eq!(bounded.len(), rustfs_protos::TIER_MUTATION_RPC_MAX_ERROR_INFO_SIZE);

        let unicode = "界".repeat(rustfs_protos::TIER_MUTATION_RPC_MAX_ERROR_INFO_SIZE);
        let bounded = super::bounded_tier_mutation_error_info(unicode);
        assert!(bounded.len() <= rustfs_protos::TIER_MUTATION_RPC_MAX_ERROR_INFO_SIZE);
        assert!(bounded.is_char_boundary(bounded.len()));
        assert!(bounded.chars().all(|character| character == '界'));
    }

    #[test]
    fn tier_mutation_control_response_proof_binds_request_and_result() {
        let _ = rustfs_credentials::set_global_rpc_secret("tier-mutation-control-response-proof-test-secret".to_string());
        let mutation_id = uuid::Uuid::new_v4();
        let payload = b"canonical-intent-record";
        let response = super::tier_mutation_control_response(super::TierMutationControlResponseInput {
            version: rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION,
            phase: rustfs_protos::TierMutationRpcPhase::Prepare,
            mutation_id,
            canonical_payload: payload,
            success: false,
            state: TierMutationPeerState::Unspecified as i32,
            applied: false,
            error_info: Some("store failed".to_string()),
            failure_class: TierMutationFailureClass::Ambiguous as i32,
            owner_lock_claim: None,
        })
        .expect("response proof should be signed")
        .into_inner();
        let canonical =
            rustfs_protos::canonical_tier_mutation_rpc_response_body(rustfs_protos::TierMutationRpcResponseProofInput {
                version: rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION,
                phase: rustfs_protos::TierMutationRpcPhase::Prepare,
                mutation_id,
                canonical_payload: payload,
                success: false,
                state: TierMutationPeerState::Unspecified as i32,
                applied: false,
                error_info: Some("store failed"),
                failure_class: TierMutationFailureClass::Ambiguous as i32,
            })
            .expect("small mutation response should encode");
        crate::storage::storage_api::verify_tonic_rpc_response_proof(&canonical, &response.response_proof)
            .expect("proof must authenticate the exact response");

        let tampered =
            rustfs_protos::canonical_tier_mutation_rpc_response_body(rustfs_protos::TierMutationRpcResponseProofInput {
                version: rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION,
                phase: rustfs_protos::TierMutationRpcPhase::Prepare,
                mutation_id,
                canonical_payload: payload,
                success: true,
                state: TierMutationPeerState::Unspecified as i32,
                applied: false,
                error_info: Some("store failed"),
                failure_class: TierMutationFailureClass::Ambiguous as i32,
            })
            .expect("small mutation response should encode");
        let error = crate::storage::storage_api::verify_tonic_rpc_response_proof(&tampered, &response.response_proof)
            .expect_err("proof must reject a tampered success flag");
        assert_eq!(error.to_string(), "Invalid RPC response proof");
    }

    #[test]
    fn tier_mutation_prepare_serializes_an_independently_signed_owner_lock_capability() {
        let _ = rustfs_credentials::set_global_rpc_secret("tier-mutation-prepare-owner-lock-test-secret".to_string());
        let member = "node-a:9000";
        let challenge = uuid::Uuid::new_v4();
        let response = super::tier_mutation_control_response(super::TierMutationControlResponseInput {
            version: rustfs_protos::TIER_MUTATION_RPC_PROTOCOL_VERSION,
            phase: rustfs_protos::TierMutationRpcPhase::Prepare,
            mutation_id: uuid::Uuid::new_v4(),
            canonical_payload: b"canonical-prepare",
            success: true,
            state: TierMutationPeerState::Prepared as i32,
            applied: true,
            error_info: None,
            failure_class: TierMutationFailureClass::Unspecified as i32,
            owner_lock_claim: Some((member, challenge)),
        })
        .expect("the Prepare response and capability should be signed")
        .into_inner();
        let epoch = uuid::Uuid::from_slice(&response.owner_lock_epoch).expect("process epoch should be a UUID");
        assert!(!epoch.is_nil());
        let canonical =
            rustfs_protos::canonical_tier_mutation_owner_lock_capability_body(member, epoch, challenge, &response.response_proof)
                .expect("small capability proof body");
        crate::storage::storage_api::verify_tonic_rpc_response_proof(&canonical, &response.owner_lock_proof)
            .expect("capability proof should bind the process epoch to the authenticated response");
    }

    #[tokio::test]
    async fn heal_control_rejects_oversized_command_before_canonical_copy() {
        let service = make_heal_control_server();
        let oversized = service
            .heal_control(heal_control_request(&vec![0; HEAL_CONTROL_PAYLOAD_MAX_SIZE + 1]))
            .await
            .expect_err("oversized request must fail");
        assert_eq!(oversized.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn heal_control_probe_requires_exact_topology_and_coordinator() {
        let _ = rustfs_credentials::set_global_rpc_secret("heal-control-node-service-test-secret".to_string());
        let endpoints = heal_control_test_endpoints("node-d");
        let fingerprint = heal_topology_fingerprint(&endpoints).expect("test topology should hash");
        let (service, source) = super::make_heal_control_server_for_source();
        *source.write().await = Some(endpoints);

        let probe_command = rustfs_protos::heal_control_capability_probe(&[7; 16]);
        let mut probe = Request::new(HealControlRequest {
            version: rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            topology_fingerprint: fingerprint.clone(),
            command: Bytes::from(probe_command.clone()),
        });
        let body = rustfs_protos::canonical_heal_control_request_body(
            probe.get_ref().version,
            &probe.get_ref().topology_fingerprint,
            &probe.get_ref().command,
        )
        .expect("probe should encode");
        set_tonic_canonical_body_digest(&mut probe, &body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut probe);
        let response = service
            .heal_control(probe)
            .await
            .expect("matching topology should be acknowledged");
        let canonical_ack = rustfs_protos::canonical_heal_control_capability_ack(
            rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            &fingerprint,
            &probe_command,
        )
        .expect("acknowledgement should encode");
        crate::storage::storage_api::verify_tonic_rpc_response_proof(&canonical_ack, &response.into_inner().result)
            .expect("response proof should authenticate the exact acknowledgement");

        let mut old_probe = Request::new(HealControlRequest {
            version: rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION - 1,
            topology_fingerprint: fingerprint.clone(),
            command: Bytes::from(probe_command.clone()),
        });
        let old_body = rustfs_protos::canonical_heal_control_request_body(
            old_probe.get_ref().version,
            &old_probe.get_ref().topology_fingerprint,
            &old_probe.get_ref().command,
        )
        .expect("old probe should encode for rejection test");
        set_tonic_canonical_body_digest(&mut old_probe, &old_body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut old_probe);
        let old_version = service
            .heal_control(old_probe)
            .await
            .expect_err("old coordination capability must fail closed");
        assert_eq!(old_version.code(), tonic::Code::FailedPrecondition);

        let divergent_probe = rustfs_protos::heal_control_capability_probe(&[8; 16]);
        let mut divergent = Request::new(HealControlRequest {
            version: rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            topology_fingerprint: heal_topology_fingerprint(&heal_control_test_endpoints("node-e"))
                .expect("divergent topology should hash"),
            command: Bytes::from(divergent_probe),
        });
        let body = rustfs_protos::canonical_heal_control_request_body(
            divergent.get_ref().version,
            &divergent.get_ref().topology_fingerprint,
            &divergent.get_ref().command,
        )
        .expect("probe should encode");
        set_tonic_canonical_body_digest(&mut divergent, &body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut divergent);
        let mismatch = service
            .heal_control(divergent)
            .await
            .expect_err("divergent topology must fail closed");
        assert_eq!(mismatch.code(), tonic::Code::FailedPrecondition);

        let mut command = Request::new(HealControlRequest {
            version: rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            topology_fingerprint: fingerprint.clone(),
            command: Bytes::from_static(b"start"),
        });
        let body = rustfs_protos::canonical_heal_control_request_body(
            rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            &fingerprint,
            b"start",
        )
        .expect("command should encode");
        set_tonic_canonical_body_digest(&mut command, &body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut command);
        let non_coordinator = service
            .heal_control(command)
            .await
            .expect_err("commands must be rejected by a non-coordinator node");
        assert_eq!(non_coordinator.code(), tonic::Code::FailedPrecondition);
    }

    #[tokio::test]
    async fn mrf_lifecycle_reader_probe_authenticates_supported_format_and_identity() {
        let _ = rustfs_credentials::set_global_rpc_secret("mrf-lifecycle-reader-test-secret".to_string());
        let endpoints = heal_control_test_endpoints_with_coordinator("node-0", true);
        assert!(
            !super::heal::heal_control_coordinator(&endpoints)
                .expect("test coordinator")
                .is_local
        );
        let fingerprint = heal_topology_fingerprint(&endpoints).expect("test topology");
        let (service, source) = super::make_heal_control_server_for_source();
        *source.write().await = Some(endpoints);
        let mut command = b"rustfs-mrf-lifecycle-reader-capability-v1\0".to_vec();
        command.extend_from_slice(&[7; 16]);
        let mut request = Request::new(HealControlRequest {
            version: rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            topology_fingerprint: fingerprint.clone(),
            command: Bytes::from(command.clone()),
        });
        let body = rustfs_protos::canonical_heal_control_request_body(
            request.get_ref().version,
            &request.get_ref().topology_fingerprint,
            &request.get_ref().command,
        )
        .expect("probe body");
        set_tonic_canonical_body_digest(&mut request, &body).expect("request digest");
        mark_v2_authenticated(&mut request);
        let response = service
            .heal_control(request)
            .await
            .expect("every topology member must report its MRF reader capability")
            .into_inner();
        assert!(response.success);
        assert_eq!(response.error_info, None);
        assert_eq!(response.result[0], 2);
        let (member, epoch) =
            rustfs_protos::decode_remote_version_state_capability(&response.result[1..]).expect("reader capability identity");
        assert_eq!(member, "node-a:9000");
        assert!(!Uuid::from_slice(epoch).expect("process epoch").is_nil());
        assert_eq!(
            Uuid::from_slice(epoch).expect("shared reader epoch"),
            crate::storage::storage_api::mrf_lifecycle_reader_local_process_epoch(),
        );
        let canonical = rustfs_protos::canonical_heal_control_response_body(
            rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            &fingerprint,
            &command,
            &response.result,
        )
        .expect("signed response");
        crate::storage::storage_api::verify_tonic_rpc_response_proof(&canonical, &response.response_proof)
            .expect("proof must bind the advertised reader and process identity");
        let mut altered_version = response.result.to_vec();
        altered_version[0] = 1;
        let mut altered_member = response.result.to_vec();
        altered_member[9] ^= 1;
        let mut altered_epoch = response.result.to_vec();
        *altered_epoch.last_mut().expect("epoch byte") ^= 1;
        for result in [altered_version, altered_member, altered_epoch] {
            let changed = rustfs_protos::canonical_heal_control_response_body(
                rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
                &fingerprint,
                &command,
                &result,
            )
            .expect("changed response");
            assert!(crate::storage::storage_api::verify_tonic_rpc_response_proof(&changed, &response.response_proof).is_err());
        }
        for (version, topology, challenge) in [
            (rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION + 1, fingerprint.clone(), command.clone()),
            (rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION, "other-topology".to_owned(), command),
            (
                rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
                fingerprint,
                rustfs_protos::mrf_lifecycle_reader_capability_probe(&[8; 16]),
            ),
        ] {
            let changed = rustfs_protos::canonical_heal_control_response_body(version, &topology, &challenge, &response.result)
                .expect("different request");
            assert!(crate::storage::storage_api::verify_tonic_rpc_response_proof(&changed, &response.response_proof).is_err());
        }
    }

    #[tokio::test]
    async fn mrf_lifecycle_reader_probe_rejects_missing_auth_wrong_topology_and_malformed_command() {
        let _ = rustfs_credentials::set_global_rpc_secret("mrf-lifecycle-reader-boundary-test-secret".to_string());
        let endpoints = heal_control_test_endpoints_with_coordinator("node-0", true);
        assert!(
            !super::heal::heal_control_coordinator(&endpoints)
                .expect("coordinator")
                .is_local
        );
        let fingerprint = heal_topology_fingerprint(&endpoints).expect("topology");
        let (service, source) = super::make_heal_control_server_for_source();
        *source.write().await = Some(endpoints);
        let command = rustfs_protos::mrf_lifecycle_reader_capability_probe(&[7; 16]);
        let request = |topology: &str, command: Vec<u8>, authenticated: bool| {
            let mut request = Request::new(HealControlRequest {
                version: rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
                topology_fingerprint: topology.to_owned(),
                command: Bytes::from(command),
            });
            if authenticated {
                let body = rustfs_protos::canonical_heal_control_request_body(
                    request.get_ref().version,
                    &request.get_ref().topology_fingerprint,
                    &request.get_ref().command,
                )
                .expect("request body");
                set_tonic_canonical_body_digest(&mut request, &body).expect("body digest");
                mark_v2_authenticated(&mut request);
            }
            request
        };
        let unauthenticated = service
            .heal_control(request(&fingerprint, command.clone(), false))
            .await
            .expect_err("unsigned probe must fail");
        assert_eq!(unauthenticated.code(), tonic::Code::PermissionDenied);
        let divergent = service
            .heal_control(request("other-topology", command.clone(), true))
            .await
            .expect_err("divergent topology must fail");
        assert_eq!(divergent.code(), tonic::Code::FailedPrecondition);
        let mut tampered = request(&fingerprint, command.clone(), true);
        let mut changed_command = command.clone();
        changed_command[0] ^= 1;
        tampered.get_mut().command = Bytes::from(changed_command);
        assert_eq!(
            service
                .heal_control(tampered)
                .await
                .expect_err("body tampering must fail")
                .code(),
            tonic::Code::PermissionDenied
        );
        let mut malformed = command.clone();
        malformed.push(0);
        assert!(
            service.heal_control(request(&fingerprint, malformed, true)).await.is_err(),
            "a malformed probe must never receive a capability acknowledgement"
        );
        let (uninitialized, _) = super::make_heal_control_server_for_source();
        assert_eq!(
            uninitialized
                .heal_control(request(&fingerprint, command, true))
                .await
                .expect_err("missing topology must fail")
                .code(),
            tonic::Code::FailedPrecondition
        );
    }

    #[tokio::test]
    async fn remote_version_state_probe_authenticates_topology_challenge_and_process_epoch() {
        let _ = rustfs_credentials::set_global_rpc_secret("remote-version-state-node-service-test-secret".to_string());
        let endpoints = heal_control_test_endpoints_with_coordinator("node-d", true);
        let fingerprint = heal_topology_fingerprint(&endpoints).expect("test topology should hash");
        let (service, source) = super::make_heal_control_server_for_source();
        *source.write().await = Some(endpoints);
        let probe_command = rustfs_protos::remote_version_state_capability_probe(&[7; 16]);
        let mut request = Request::new(HealControlRequest {
            version: rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            topology_fingerprint: fingerprint.clone(),
            command: Bytes::from(probe_command.clone()),
        });
        let body = rustfs_protos::canonical_heal_control_request_body(
            request.get_ref().version,
            &request.get_ref().topology_fingerprint,
            &request.get_ref().command,
        )
        .expect("probe should encode");
        set_tonic_canonical_body_digest(&mut request, &body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut request);
        let response = service
            .heal_control(request)
            .await
            .expect("matching topology should be acknowledged")
            .into_inner();

        let (topology_member, process_epoch) =
            rustfs_protos::decode_remote_version_state_capability(&response.result).expect("capability response should decode");
        assert_eq!(topology_member, "node-a:9000");
        let server_epoch = Uuid::from_slice(process_epoch).expect("server epoch should be a UUID");
        assert!(!server_epoch.is_nil());
        let canonical_response = rustfs_protos::canonical_heal_control_response_body(
            rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            &fingerprint,
            &probe_command,
            &response.result,
        )
        .expect("response should encode");
        crate::storage::storage_api::verify_tonic_rpc_response_proof(&canonical_response, &response.response_proof)
            .expect("outer proof should bind the response to the request");

        let different_probe = rustfs_protos::remote_version_state_capability_probe(&[8; 16]);
        let different_response = rustfs_protos::canonical_heal_control_response_body(
            rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            &fingerprint,
            &different_probe,
            &response.result,
        )
        .expect("different response should encode");
        crate::storage::storage_api::verify_tonic_rpc_response_proof(&different_response, &response.response_proof)
            .expect_err("proof from one challenge must not be reusable");
    }

    #[tokio::test]
    async fn hourly_lifecycle_capability_requires_bound_topology_and_command() {
        let _ = rustfs_credentials::set_global_rpc_secret("hourly-lifecycle-node-service-test-secret".to_string());
        let endpoints = heal_control_test_endpoints_with_coordinator("node-d", true);
        let fingerprint = heal_topology_fingerprint(&endpoints).expect("test topology should hash");
        let (service, source) = super::make_heal_control_server_for_source();
        *source.write().await = Some(endpoints);
        let version = rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION;
        let command = rustfs_protos::hourly_lifecycle_capability_probe(&[9; 16]);
        let request = |topology: &str, command: &[u8], authenticated: bool| {
            let mut request = Request::new(HealControlRequest {
                version,
                topology_fingerprint: topology.to_owned(),
                command: Bytes::copy_from_slice(command),
            });
            if authenticated {
                let body =
                    rustfs_protos::canonical_heal_control_request_body(version, topology, command).expect("encode request");
                set_tonic_canonical_body_digest(&mut request, &body).expect("attach digest");
                mark_v2_authenticated(&mut request);
            }
            request
        };
        let wrong_topology = service
            .heal_control(request("other-fleet", &command, true))
            .await
            .expect_err("a different topology cannot activate the feature");
        assert_eq!(wrong_topology.code(), tonic::Code::FailedPrecondition);
        let unsigned = service
            .heal_control(request(&fingerprint, &command, false))
            .await
            .expect_err("unauthenticated probes must fail");
        assert_eq!(unsigned.code(), tonic::Code::PermissionDenied);
        let malformed = &command[..command.len() - 1];
        service
            .heal_control(request(&fingerprint, malformed, true))
            .await
            .expect_err("a truncated probe cannot activate the feature");
        let supported = service
            .heal_control(request(&fingerprint, &command, true))
            .await
            .expect("supported protocol")
            .into_inner();
        let (member, epoch) =
            rustfs_protos::decode_remote_version_state_capability(&supported.result).expect("decode capability");
        assert_eq!(member, "node-a:9000");
        assert!(!Uuid::from_slice(epoch).expect("node epoch").is_nil());
        let proof = |command: &[u8]| {
            rustfs_protos::canonical_heal_control_response_body(version, &fingerprint, command, &supported.result)
                .expect("encode response")
        };
        let verify = crate::storage::storage_api::verify_tonic_rpc_response_proof;
        verify(&proof(&command), &supported.response_proof).expect("matching nonce and topology");
        let older_probe = rustfs_protos::remote_version_state_capability_probe(&[9; 16]);
        verify(&proof(&older_probe), &supported.response_proof).expect_err("a proof for another operation cannot be reused");
    }

    #[tokio::test]
    async fn transition_transaction_compaction_probe_authenticates_the_current_topology() {
        let _ = rustfs_credentials::set_global_rpc_secret("transition-compaction-node-service-test-secret".to_string());
        let endpoints = heal_control_test_endpoints_with_coordinator("node-d", true);
        let fingerprint = heal_topology_fingerprint(&endpoints).expect("test topology should hash");
        let (service, source) = super::make_heal_control_server_for_source();
        *source.write().await = Some(endpoints);
        let probe_command = rustfs_protos::transition_transaction_compaction_capability_probe(&[9; 16]);
        let mut request = Request::new(HealControlRequest {
            version: rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            topology_fingerprint: fingerprint.clone(),
            command: Bytes::from(probe_command.clone()),
        });
        let body = rustfs_protos::canonical_heal_control_request_body(
            request.get_ref().version,
            &request.get_ref().topology_fingerprint,
            &request.get_ref().command,
        )
        .expect("probe should encode");
        set_tonic_canonical_body_digest(&mut request, &body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut request);
        let response = service
            .heal_control(request)
            .await
            .expect("matching topology should admit transition compaction")
            .into_inner();
        let (member, epoch) = rustfs_protos::decode_remote_version_state_capability(&response.result)
            .expect("transition compaction capability should decode");
        assert_eq!(member, "node-a:9000");
        assert!(!Uuid::from_slice(epoch).expect("capability epoch should be a UUID").is_nil());
        let canonical_response = rustfs_protos::canonical_heal_control_response_body(
            rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            &fingerprint,
            &probe_command,
            &response.result,
        )
        .expect("response should encode");
        crate::storage::storage_api::verify_tonic_rpc_response_proof(&canonical_response, &response.response_proof)
            .expect("outer proof should bind the compaction challenge");
    }

    #[test]
    fn ilm_recovery_export_probe_uses_the_shared_local_process_epoch() {
        let result = super::encode_heal_capability_response("node-a:9000", false, true, false)
            .expect("ILM recovery export capability should encode");
        let (member, epoch) =
            rustfs_protos::decode_remote_version_state_capability(&result).expect("ILM recovery export capability should decode");
        assert_eq!(member, "node-a:9000");
        assert_eq!(
            Uuid::from_slice(epoch).expect("capability epoch should be a UUID"),
            crate::storage::storage_api::ilm_recovery_export_local_process_epoch(),
        );
    }

    #[test]
    fn transition_transaction_compaction_probe_uses_the_node_capability_epoch() {
        let remote_version = super::encode_heal_capability_response("node-a:9000", true, false, false)
            .expect("remote version capability should encode");
        let compaction = super::encode_heal_capability_response("node-a:9000", false, false, true)
            .expect("transition transaction compaction capability should encode");
        let remote_version = rustfs_protos::decode_remote_version_state_capability(&remote_version)
            .expect("remote version capability should decode");
        let compaction = rustfs_protos::decode_remote_version_state_capability(&compaction)
            .expect("transition transaction compaction capability should decode");
        assert_eq!(compaction, remote_version);
    }

    #[tokio::test]
    async fn directory_writer_probe_is_distinct_from_the_v7_cross_pool_policy() {
        let _ = rustfs_credentials::set_global_rpc_secret(Uuid::new_v4().to_string());
        let endpoints = heal_control_test_endpoints_with_coordinator("node-0", true);
        let fingerprint = heal_topology_fingerprint(&endpoints).expect("test topology");
        let (service, source) = super::make_heal_control_server_for_source();
        let pool_count = endpoints.0.len();
        *source.write().await = Some(endpoints);
        let mut command = rustfs_protos::DIRECTORY_WRITER_CAPABILITY_PROBE_PREFIX.to_vec();
        assert!(!rustfs_protos::is_directory_writer_capability_probe(&command));
        let zones = temp_env::with_vars([("RUSTFS_ZONE_ID", Some("use1-az1")), ("RUSTFS_ZONES", None)], || {
            rustfs_s3express::zones::directory_zone_digest(pool_count)
        });
        if !cfg!(unix) {
            assert!(zones.is_none());
            return;
        }
        let mut old = command.clone();
        old.extend_from_slice(Uuid::new_v4().as_bytes());
        assert!(!rustfs_protos::is_directory_writer_capability_probe(&old));
        command.extend_from_slice(&zones.expect("configured zone"));
        command.extend_from_slice(Uuid::new_v4().as_bytes());
        assert!(rustfs_protos::is_directory_writer_capability_probe(&command));
        assert!(!rustfs_protos::is_cross_pool_fence_capability_probe(&command));
        let version = rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION;
        let body = rustfs_protos::canonical_heal_control_request_body(version, &fingerprint, &command).expect("request body");
        let mut request = Request::new(HealControlRequest {
            version,
            topology_fingerprint: fingerprint.clone(),
            command: Bytes::from(command.clone()),
        });
        set_tonic_canonical_body_digest(&mut request, &body).expect("request digest");
        mark_v2_authenticated(&mut request);
        for other in [None, Some("use1-az2"), Some("invalid")] {
            let mut mismatch = Request::new(request.get_ref().clone());
            set_tonic_canonical_body_digest(&mut mismatch, &body).expect("request digest");
            mark_v2_authenticated(&mut mismatch);
            let error =
                temp_env::async_with_vars([("RUSTFS_ZONE_ID", other), ("RUSTFS_ZONES", None)], service.heal_control(mismatch))
                    .await
                    .expect_err("missing, conflicting or invalid mapping");
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        }
        let response = temp_env::async_with_vars(
            [("RUSTFS_ZONE_ID", None), ("RUSTFS_ZONES", Some("use1-az1"))],
            service.heal_control(request),
        )
        .await
        .expect("directory probe")
        .into_inner();
        assert!(response.success);
        assert_eq!(response.error_info, None);
        assert_eq!(&response.result[..4], &9_u32.to_be_bytes());
        let (member, epoch) = rustfs_protos::decode_remote_version_state_capability(&response.result[4..]).expect("identity");
        assert_eq!(member, "node-a:9000");
        assert_eq!(epoch, super::NODE_CAPABILITY_SERVER_EPOCH.as_bytes());
        let proof = rustfs_protos::canonical_heal_control_response_body(version, &fingerprint, &command, &response.result)
            .expect("response body");
        crate::storage::storage_api::verify_tonic_rpc_response_proof(&proof, &response.response_proof).expect("response proof");
    }

    #[tokio::test]
    async fn cross_pool_fence_probe_advertises_v7_directory_manifest_support() {
        let _ = rustfs_credentials::set_global_rpc_secret("cross-pool-fence-node-service-test-secret".to_string());
        let endpoints = heal_control_test_endpoints_with_coordinator("node-0", true);
        assert!(
            !super::heal::heal_control_coordinator(&endpoints)
                .expect("test topology should have a coordinator")
                .is_local
        );
        let fingerprint = heal_topology_fingerprint(&endpoints).expect("test topology should hash");
        let (service, source) = super::make_heal_control_server_for_source();
        *source.write().await = Some(endpoints);
        let mut probe_command = rustfs_protos::CROSS_POOL_FENCE_CAPABILITY_PROBE_PREFIX.to_vec();
        probe_command.extend_from_slice(&[7; 16]);

        let unauthenticated = Request::new(HealControlRequest {
            version: rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            topology_fingerprint: fingerprint.clone(),
            command: Bytes::from(probe_command.clone()),
        });
        let auth_error = service
            .heal_control(unauthenticated)
            .await
            .expect_err("capability probe without authentication must fail closed");
        assert_eq!(auth_error.code(), tonic::Code::PermissionDenied);

        let mut divergent = Request::new(HealControlRequest {
            version: rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            topology_fingerprint: "different-topology".to_string(),
            command: Bytes::from(probe_command.clone()),
        });
        let divergent_body = rustfs_protos::canonical_heal_control_request_body(
            divergent.get_ref().version,
            &divergent.get_ref().topology_fingerprint,
            &divergent.get_ref().command,
        )
        .expect("divergent probe should encode");
        set_tonic_canonical_body_digest(&mut divergent, &divergent_body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut divergent);
        let topology_error = service
            .heal_control(divergent)
            .await
            .expect_err("capability probe for a different topology must fail closed");
        assert_eq!(topology_error.code(), tonic::Code::FailedPrecondition);

        let mut request = Request::new(HealControlRequest {
            version: rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            topology_fingerprint: fingerprint.clone(),
            command: Bytes::from(probe_command.clone()),
        });
        let body = rustfs_protos::canonical_heal_control_request_body(
            request.get_ref().version,
            &request.get_ref().topology_fingerprint,
            &request.get_ref().command,
        )
        .expect("probe should encode");
        set_tonic_canonical_body_digest(&mut request, &body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut request);
        let response = service
            .heal_control(request)
            .await
            .expect("non-coordinator peer should answer a capability probe")
            .into_inner();

        assert!(response.success);
        assert_eq!(response.error_info, None);
        assert_eq!(&response.result[..4], &8_u32.to_be_bytes());
        let (topology_member, process_epoch) = rustfs_protos::decode_remote_version_state_capability(&response.result[4..])
            .expect("capability identity should decode");
        assert_eq!(topology_member, "node-a:9000");
        assert!(
            !Uuid::from_slice(process_epoch)
                .expect("server epoch should be a UUID")
                .is_nil()
        );

        let canonical_response = rustfs_protos::canonical_heal_control_response_body(
            rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            &fingerprint,
            &probe_command,
            &response.result,
        )
        .expect("response should encode");
        crate::storage::storage_api::verify_tonic_rpc_response_proof(&canonical_response, &response.response_proof)
            .expect("outer proof should bind the response to the request");

        let mut different_probe = rustfs_protos::CROSS_POOL_FENCE_CAPABILITY_PROBE_PREFIX.to_vec();
        different_probe.extend_from_slice(&[8; 16]);
        let different_response = rustfs_protos::canonical_heal_control_response_body(
            rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            &fingerprint,
            &different_probe,
            &response.result,
        )
        .expect("different response should encode");
        crate::storage::storage_api::verify_tonic_rpc_response_proof(&different_response, &response.response_proof)
            .expect_err("proof from one challenge must not be reusable");
    }

    #[tokio::test]
    async fn heal_control_coordinator_rejects_expired_and_non_admin_starts() {
        let _ = rustfs_credentials::set_global_rpc_secret("heal-control-node-service-test-secret".to_string());
        let endpoints = heal_control_test_endpoints_with_coordinator("node-d", true);
        let fingerprint = heal_topology_fingerprint(&endpoints).expect("test topology should hash");
        let coordinator_epoch =
            rustfs_protos::heal_control_coordinator_epoch(&fingerprint).expect("test topology should have an epoch");
        let (service, source) = super::make_heal_control_server_for_source();
        *source.write().await = Some(endpoints);

        fn signed_command(fingerprint: &str, command: Vec<u8>) -> Request<HealControlRequest> {
            let mut request = Request::new(HealControlRequest {
                version: rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
                topology_fingerprint: fingerprint.to_string(),
                command: command.into(),
            });
            let body = rustfs_protos::canonical_heal_control_request_body(
                request.get_ref().version,
                &request.get_ref().topology_fingerprint,
                &request.get_ref().command,
            )
            .expect("command should encode");
            set_tonic_canonical_body_digest(&mut request, &body).expect("digest metadata should encode");
            mark_v2_authenticated(&mut request);
            request
        }

        let expired_request = rustfs_heal_contracts::heal_channel::create_heal_request("bucket".to_string(), None, false, None);
        let expired = rustfs_protos::heal_control::Envelope::start(
            expired_request,
            rustfs_protos::heal_control::RequestMetadata::new([1; 16], 1, 2, coordinator_epoch),
        )
        .and_then(|envelope| rustfs_protos::heal_control::encode_envelope(&envelope))
        .expect("expired command should encode structurally");
        let expired = service
            .heal_control(signed_command(&fingerprint, expired))
            .await
            .expect_err("expired commands must fail before admission");
        assert_eq!(expired.code(), tonic::Code::FailedPrecondition);

        let mut non_admin_request =
            rustfs_heal_contracts::heal_channel::create_heal_request("bucket".to_string(), None, false, None);
        non_admin_request.source = rustfs_heal_contracts::heal_channel::HealRequestSource::Scanner;
        let now = OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000;
        let now = i64::try_from(now).expect("test clock should fit in i64");
        let non_admin = rustfs_protos::heal_control::Envelope::start(
            non_admin_request,
            rustfs_protos::heal_control::RequestMetadata::new([2; 16], now, now + 1_000, coordinator_epoch),
        )
        .and_then(|envelope| rustfs_protos::heal_control::encode_envelope(&envelope))
        .expect("non-admin command should encode structurally");
        let non_admin = service
            .heal_control(signed_command(&fingerprint, non_admin))
            .await
            .expect_err("non-admin commands must fail before admission");
        assert_eq!(non_admin.code(), tonic::Code::PermissionDenied);
    }

    #[tokio::test]
    async fn server_owned_heal_topology_initialization_only_publishes_valid_layouts() {
        let topology = heal_control_test_endpoints("node-d");
        let expected = heal_topology_fingerprint(&topology).expect("test topology should hash");
        let cache = Arc::new(super::HealTopologyFingerprintCache::new());
        let started_probe = Arc::new(std::sync::Mutex::new(None));
        let started_probe_capture = Arc::clone(&started_probe);
        initialize_heal_topology_fingerprint_with_probe(Arc::clone(&cache), topology, move |fingerprint| {
            *started_probe_capture.lock().expect("probe capture should not poison") = Some(fingerprint);
        })
        .await
        .expect("valid topology should initialize");
        assert_eq!(cache.get(), Some(expected.clone()));
        assert_eq!(started_probe.lock().expect("probe capture should not poison").as_ref(), Some(&expected));

        let mut invalid = heal_control_test_endpoints("node-d");
        invalid.as_mut()[0].endpoints.as_mut()[0].pool_idx = -1;
        let invalid_cache = Arc::new(super::HealTopologyFingerprintCache::new());
        initialize_heal_topology_fingerprint(Arc::clone(&invalid_cache), invalid)
            .await
            .expect_err("invalid topology must fail closed");
        assert!(invalid_cache.get().is_none());
    }

    #[tokio::test]
    async fn ping_reports_vector_drain_until_the_worker_finishes_on_this_server() {
        let slot = super::ServerContextSlot::new();
        let service = super::make_server_for_slot(slot.clone());
        let other = super::make_server_for_slot(super::ServerContextSlot::new());
        let stopping = tokio_util::sync::CancellationToken::new();
        let owner = slot.track_vector_worker(&stopping);
        let header = super::ServerContextSlot::VECTOR_WORKER_HEADER;
        let probe = || {
            let mut request = Request::new(PingRequest {
                version: 1,
                body: Bytes::new(),
            });
            request
                .metadata_mut()
                .insert(header, tonic::metadata::MetadataValue::from_static("observe"));
            request
        };
        let plain = Request::new(PingRequest {
            version: 1,
            body: Bytes::new(),
        });
        assert!(!service.ping(plain).await.unwrap().metadata().contains_key(header));
        assert_eq!(service.ping(probe()).await.unwrap().metadata().get(header).unwrap(), "running");
        stopping.cancel();
        assert_eq!(service.ping(probe()).await.unwrap().metadata().get(header).unwrap(), "draining");
        assert!(!other.ping(probe()).await.unwrap().metadata().contains_key(header));
        drop(owner);
        assert!(!service.ping(probe()).await.unwrap().metadata().contains_key(header));
    }

    #[tokio::test]
    async fn test_ping_success() {
        let service = create_test_node_service();

        // Create a valid ping request with flatbuffer body
        let mut fbb = flatbuffers::FlatBufferBuilder::new();
        let payload = fbb.create_vector(b"test payload");
        let mut builder = PingBodyBuilder::new(&mut fbb);
        builder.add_payload(payload);
        let root = builder.finish();
        fbb.finish(root, None);

        let request = Request::new(PingRequest {
            version: 1,
            body: Bytes::copy_from_slice(fbb.finished_data()),
        });

        let response = service.ping(request).await;
        assert!(response.is_ok());

        let ping_response = response.unwrap().into_inner();
        assert_eq!(ping_response.version, 1);
        assert!(!ping_response.body.is_empty());
    }

    #[tokio::test]
    async fn test_ping_with_invalid_flatbuffer() {
        let service = create_test_node_service();

        let request = Request::new(PingRequest {
            version: 1,
            body: vec![0x00, 0x01, 0x02].into(), // Invalid flatbuffer data
        });

        let response = service.ping(request).await;
        assert!(response.is_ok()); // Should still succeed but log error

        let ping_response = response.unwrap().into_inner();
        assert_eq!(ping_response.version, 1);
        assert!(!ping_response.body.is_empty());
    }

    #[tokio::test]
    async fn test_ping_with_empty_body() {
        let service = create_test_node_service();

        let request = Request::new(PingRequest {
            version: 1,
            body: Bytes::new(),
        });

        let response = service.ping(request).await;
        assert!(response.is_ok());

        let ping_response = response.unwrap().into_inner();
        assert_eq!(ping_response.version, 1);
        assert!(!ping_response.body.is_empty());
    }

    #[tokio::test]
    async fn bucket_incarnation_rpcs_require_identity_digest_and_dedicated_method() {
        let service = create_test_node_service();
        macro_rules! assert_fenced {
            ($fenced:ident, $legacy:ident, $message:ident, $canonical:path) => {{
                let message = $message {
                    bucket_incarnation_id: vec![1; 16].into(),
                    ..Default::default()
                };
                for unsigned in [false, true] {
                    let mut request = Request::new(message.clone());
                    if unsigned {
                        request
                            .metadata_mut()
                            .insert("x-rustfs-content-sha256", "UNSIGNED-PAYLOAD".parse().unwrap());
                    }
                    mark_v2_authenticated(&mut request);
                    assert_eq!(
                        service
                            .$fenced(request)
                            .await
                            .expect_err("digest is mandatory even for authenticated peers")
                            .code(),
                        tonic::Code::PermissionDenied
                    );
                }
                let mut legacy = Request::new(message.clone());
                let body = $canonical(legacy.get_ref()).unwrap();
                set_tonic_canonical_body_digest(&mut legacy, &body).unwrap();
                mark_v2_authenticated(&mut legacy);
                assert_eq!(
                    service
                        .$legacy(legacy)
                        .await
                        .expect_err("cannot downgrade a fenced mutation")
                        .code(),
                    tonic::Code::InvalidArgument
                );
                for invalid in [Vec::new(), vec![0; 16], vec![1; 15]] {
                    let mut request = Request::new(message.clone());
                    request.get_mut().bucket_incarnation_id = invalid.into();
                    let body = $canonical(request.get_ref()).unwrap();
                    set_tonic_canonical_body_digest(&mut request, &body).unwrap();
                    mark_v2_authenticated(&mut request);
                    assert_eq!(
                        service
                            .$fenced(request)
                            .await
                            .expect_err("missing, nil and malformed identities fail closed")
                            .code(),
                        tonic::Code::InvalidArgument
                    );
                }
                let mut tampered = Request::new(message.clone());
                let body = $canonical(tampered.get_ref()).unwrap();
                set_tonic_canonical_body_digest(&mut tampered, &body).unwrap();
                tampered.get_mut().bucket_incarnation_id = vec![2; 16].into();
                mark_v2_authenticated(&mut tampered);
                assert_eq!(
                    service
                        .$fenced(tampered)
                        .await
                        .expect_err("incarnation is authenticated")
                        .code(),
                    tonic::Code::PermissionDenied
                );
            }};
        }
        assert_fenced!(
            write_metadata_at_incarnation,
            write_metadata,
            WriteMetadataRequest,
            rustfs_protos::canonical_write_metadata_request_body
        );
        assert_fenced!(delete_at_incarnation, delete, DeleteRequest, rustfs_protos::canonical_delete_request_body);
        assert_fenced!(
            heal_bucket_at_incarnation,
            heal_bucket,
            HealBucketRequest,
            rustfs_protos::CanonicalMutationBody::canonical_body
        );
        assert_fenced!(
            rename_data_at_incarnation,
            rename_data,
            RenameDataRequest,
            rustfs_protos::canonical_rename_data_request_body
        );
        assert_fenced!(
            delete_version_at_incarnation,
            delete_version,
            DeleteVersionRequest,
            rustfs_protos::canonical_delete_version_request_body
        );
    }

    #[tokio::test]
    async fn test_heal_bucket_invalid_options() {
        let service = create_test_node_service();

        let request = Request::new(HealBucketRequest {
            bucket_incarnation_id: Default::default(),
            bucket: "test-bucket".to_string(),
            options: "invalid json".to_string(),
        });

        let response = service.heal_bucket(request).await;
        assert!(response.is_ok());

        let heal_response = response.unwrap().into_inner();
        assert!(!heal_response.success);
        assert!(heal_response.error.is_some());
    }

    #[tokio::test]
    async fn test_list_bucket_invalid_options() {
        let service = create_test_node_service();

        let request = Request::new(ListBucketRequest {
            options: "invalid json".to_string(),
        });

        let response = service.list_bucket(request).await;
        assert!(response.is_ok());

        let list_response = response.unwrap().into_inner();
        assert!(!list_response.success);
        assert!(list_response.error.is_some());
        assert!(list_response.bucket_infos.is_empty());
    }

    #[tokio::test]
    async fn test_make_bucket_invalid_options() {
        let service = create_test_node_service();

        let request = Request::new(MakeBucketRequest {
            name: "test-bucket".to_string(),
            options: "invalid json".to_string(),
        });

        let response = service.make_bucket(request).await;
        assert!(response.is_ok());

        let make_response = response.unwrap().into_inner();
        assert!(!make_response.success);
        assert!(make_response.error.is_some());
    }

    #[tokio::test]
    async fn test_get_bucket_info_invalid_options() {
        let service = create_test_node_service();

        let request = Request::new(GetBucketInfoRequest {
            bucket: "test-bucket".to_string(),
            options: "invalid json".to_string(),
        });

        let response = service.get_bucket_info(request).await;
        assert!(response.is_ok());

        let info_response = response.unwrap().into_inner();
        assert!(!info_response.success);
        assert!(info_response.error.is_some());
        assert!(info_response.bucket_info.is_empty());
    }

    #[tokio::test]
    async fn test_delete_bucket() {
        let service = create_test_node_service();

        let request = Request::new(DeleteBucketRequest {
            bucket: "test-bucket".to_string(),
            options: String::new(),
        });

        let response = service.delete_bucket(request).await;
        assert!(response.is_ok());

        let delete_response = response.unwrap().into_inner();
        // Response should be valid regardless of success/failure
        assert!(delete_response.success || delete_response.error.is_some());
    }

    #[tokio::test]
    async fn test_delete_bucket_rejects_invalid_options() {
        let service = create_test_node_service();

        let request = Request::new(DeleteBucketRequest {
            bucket: "test-bucket".to_string(),
            options: "invalid json".to_string(),
        });

        let response = service
            .delete_bucket(request)
            .await
            .expect("RPC response should be returned")
            .into_inner();
        assert!(!response.success);
        assert!(response.error.is_some());
    }

    #[tokio::test]
    async fn test_read_all_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(ReadAllRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
        });

        let response = service.read_all(request).await;
        assert!(response.is_ok());

        let read_response = response.unwrap().into_inner();
        assert!(!read_response.success);
        assert!(read_response.error.is_some());
        assert!(read_response.data.is_empty());
    }

    #[tokio::test]
    async fn test_write_all_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(WriteAllRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            data: vec![1, 2, 3, 4].into(),
        });

        let response = service.write_all(request).await;
        assert!(response.is_ok());

        let write_response = response.unwrap().into_inner();
        assert!(!write_response.success);
        assert!(write_response.error.is_some());
    }

    #[tokio::test]
    async fn test_delete_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(DeleteRequest {
            bucket_incarnation_id: Default::default(),
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            options: "{}".to_string(),
            scanner_publication_lease_token: Vec::new().into(),
        });

        let response = service.delete(request).await;
        assert!(response.is_ok());

        let delete_response = response.unwrap().into_inner();
        assert!(!delete_response.success);
        assert!(delete_response.error.is_some());
    }

    #[tokio::test]
    async fn test_delete_invalid_options() {
        let service = create_test_node_service();

        let request = Request::new(DeleteRequest {
            bucket_incarnation_id: Default::default(),
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            options: "invalid json".to_string(),
            scanner_publication_lease_token: Vec::new().into(),
        });

        let response = service.delete(request).await;
        assert!(response.is_ok());

        let delete_response = response.unwrap().into_inner();
        assert!(!delete_response.success);
        assert!(delete_response.error.is_some());
    }

    #[tokio::test]
    async fn test_verify_file_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(VerifyFileRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            file_info: "{}".to_string(),
        });

        let response = service.verify_file(request).await;
        assert!(response.is_ok());

        let verify_response = response.unwrap().into_inner();
        assert!(!verify_response.success);
        assert!(verify_response.error.is_some());
        assert!(verify_response.check_parts_resp.is_empty());
    }

    #[tokio::test]
    async fn test_verify_file_invalid_file_info() {
        let service = create_test_node_service();

        let request = Request::new(VerifyFileRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            file_info: "invalid json".to_string(),
        });

        let response = service.verify_file(request).await;
        assert!(response.is_ok());

        let verify_response = response.unwrap().into_inner();
        assert!(!verify_response.success);
        assert!(verify_response.error.is_some());
    }

    #[tokio::test]
    async fn test_check_parts_invalid_file_info() {
        let service = create_test_node_service();

        let request = Request::new(CheckPartsRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            file_info: "invalid json".to_string(),
        });

        let response = service.check_parts(request).await;
        assert!(response.is_ok());

        let check_response = response.unwrap().into_inner();
        assert!(!check_response.success);
        assert!(check_response.error.is_some());
    }

    #[tokio::test]
    async fn test_rename_part_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(RenamePartRequest {
            disk: "invalid-disk-path".to_string(),
            src_volume: "src-volume".to_string(),
            src_path: "src-path".to_string(),
            dst_volume: "dst-volume".to_string(),
            dst_path: "dst-path".to_string(),
            meta: Bytes::new(),
        });

        let response = service.rename_part(request).await;
        assert!(response.is_ok());

        let rename_response = response.unwrap().into_inner();
        assert!(!rename_response.success);
        assert!(rename_response.error.is_some());
    }

    #[tokio::test]
    async fn test_part_transaction_invalid_disk() {
        let service = create_test_node_service();

        let prepare = service
            .prepare_part_transaction(Request::new(PreparePartTransactionRequest {
                disk: "invalid-disk-path".to_string(),
                src_volume: "src-volume".to_string(),
                src_path: "src-path".to_string(),
                dst_volume: "dst-volume".to_string(),
                dst_path: "dst-path".to_string(),
                meta: Bytes::new(),
            }))
            .await
            .expect("prepare RPC should return a structured disk error")
            .into_inner();
        assert!(!prepare.success);
        assert!(prepare.error.is_some());

        let settle = service
            .settle_part_transaction(Request::new(SettlePartTransactionRequest {
                disk: "invalid-disk-path".to_string(),
                volume: "dst-volume".to_string(),
                path: "dst-path".to_string(),
                rollback: true,
            }))
            .await
            .expect("settle RPC should return a structured disk error")
            .into_inner();
        assert!(!settle.success);
        assert!(settle.error.is_some());
    }

    #[tokio::test]
    async fn test_rename_file_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(RenameFileRequest {
            durable: false,
            disk: "invalid-disk-path".to_string(),
            src_volume: "src-volume".to_string(),
            src_path: "src-path".to_string(),
            dst_volume: "dst-volume".to_string(),
            dst_path: "dst-path".to_string(),
        });

        let response = service.rename_file(request).await;
        assert!(response.is_ok());

        let rename_response = response.unwrap().into_inner();
        assert!(!rename_response.success);
        assert!(rename_response.error.is_some());
    }

    #[tokio::test]
    async fn test_list_dir_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(ListDirRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            dir_path: "test-dir-path".to_string(),
            count: 10,
        });

        let response = service.list_dir(request).await;
        assert!(response.is_ok());

        let list_response = response.unwrap().into_inner();
        assert!(!list_response.success);
        assert!(list_response.error.is_some());
        assert!(list_response.volumes.is_empty());
    }

    #[tokio::test]
    async fn test_rename_data_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(RenameDataRequest {
            bucket_incarnation_id: Default::default(),
            disk: "invalid-disk-path".to_string(),
            src_volume: "src-volume".to_string(),
            src_path: "src-path".to_string(),
            dst_volume: "dst-volume".to_string(),
            dst_path: "dst-path".to_string(),
            file_info: "{}".to_string(),
            file_info_bin: Vec::new().into(),
            scanner_publication_lease_token: Vec::new().into(),
        });

        let response = service.rename_data(request).await;
        assert!(response.is_ok());

        let rename_response = response.unwrap().into_inner();
        assert!(!rename_response.success);
        assert!(rename_response.error.is_some());
    }

    #[tokio::test]
    async fn test_rename_data_invalid_file_info() {
        let service = create_test_node_service();

        let request = Request::new(RenameDataRequest {
            bucket_incarnation_id: Default::default(),
            disk: "invalid-disk-path".to_string(),
            src_volume: "src-volume".to_string(),
            src_path: "src-path".to_string(),
            dst_volume: "dst-volume".to_string(),
            dst_path: "dst-path".to_string(),
            file_info: "invalid json".to_string(),
            file_info_bin: Vec::new().into(),
            scanner_publication_lease_token: Vec::new().into(),
        });

        let response = service.rename_data(request).await;
        assert!(response.is_ok());

        let rename_response = response.unwrap().into_inner();
        assert!(!rename_response.success);
        assert!(rename_response.error.is_some());
    }

    struct TargetRpcFixture {
        _root: tempfile::TempDir,
        env: rustfs_test_utils::TestECStoreEnv,
        instance: Arc<crate::storage::storage_api::InstanceContext>,
        context: Arc<crate::runtime_sources::AppContext>,
        iam: Arc<rustfs_iam::sys::IamSys<ObjectStore>>,
    }

    async fn target_rpc_fixture() -> TargetRpcFixture {
        target_rpc_fixture_with_disks(4).await
    }

    async fn target_rpc_fixture_with_disks(disk_count: usize) -> TargetRpcFixture {
        super::timeout(Duration::from_secs(90), async {
            let root = tempfile::tempdir().expect("target RPC root");
            let env = rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(root.path())
                .disk_count(disk_count)
                .init_bucket_metadata(false)
                .build()
                .await;
            ObjectStore::new(env.ecstore.clone())
                .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
                .await
                .expect("seed real IAM format");
            let iam = rustfs_iam::build_iam_sys(env.ecstore.clone())
                .await
                .expect("build fixture IAM");
            let context = Arc::new(crate::runtime_sources::AppContext::with_default_interfaces(
                env.ecstore.clone(),
                iam.clone(),
                Arc::new(KmsServiceManager::new()),
            ));
            let instance = crate::storage::storage_api::bootstrap_instance_ctx();
            assert!(
                super::BootstrapLocalTarget::new(instance.clone()).is_for_store(&env.ecstore),
                "the standard builder must use this exact instance context"
            );
            super::timeout(Duration::from_secs(10), async {
                while env.ecstore.namespace_commits_pending_for_test() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("startup namespace commits drain before test");
            TargetRpcFixture {
                _root: root,
                env,
                instance,
                context,
                iam,
            }
        })
        .await
        .expect("bounded real fixture initialization")
    }

    fn signed_compare_and_update_file_request(
        disk: String,
        volume: &str,
        path: &str,
        expected: Option<Bytes>,
        replacement: Option<Bytes>,
    ) -> Request<CompareAndUpdateFileRequest> {
        let mut request = Request::new(CompareAndUpdateFileRequest {
            disk,
            volume: volume.to_string(),
            path: path.to_string(),
            expected,
            replacement,
        });
        let body = rustfs_protos::canonical_compare_and_update_file_request_body(request.get_ref())
            .expect("compare-and-update request body");
        set_tonic_canonical_body_digest(&mut request, &body).expect("compare-and-update digest");
        mark_v2_authenticated(&mut request);
        request
    }

    #[tokio::test]
    async fn delete_residue_inventory_rpc_binds_the_page_to_the_serving_disk() {
        use crate::storage::storage_api::{DeleteRecoveryRpcOperation, DeleteRecoveryRpcReply};
        let fixture = target_rpc_fixture().await;
        let set = fixture
            .env
            .ecstore
            .all_set_disks()
            .into_iter()
            .next()
            .expect("target erasure set");
        let configured = set.disks.read().await.iter().find_map(Clone::clone).expect("configured disk");
        let service = make_server_for_context(Some(fixture.context.clone()));
        let endpoint = configured.endpoint().to_string();
        let disk = service
            .find_disk(&endpoint)
            .await
            .expect("RPC admission")
            .expect("RPC target disk");
        let id = disk
            .get_disk_id()
            .await
            .expect("read fixture disk ID")
            .expect("formatted disk");
        let bucket = "residue-inventory-rpc";
        disk.make_volume(bucket).await.expect("create fixture bucket");
        let txn = Uuid::new_v4();
        let record = format!("key/{}/reserve-delete-data.{txn}", Uuid::new_v4());
        disk.write_all(bucket, &record, Bytes::new())
            .await
            .expect("seed a legacy reservation");

        let request_for = |operation: DeleteRecoveryRpcOperation| {
            let mut request = Request::new(RecoverDeleteTransactionRequest {
                disk: endpoint.clone(),
                volume: bucket.to_owned(),
                protocol_version: 1,
                operation: rmp_serde::to_vec_named(&operation)
                    .expect("encode inventory operation")
                    .into(),
            });
            let body =
                rustfs_protos::canonical_recover_delete_transaction_request_body(request.get_ref()).expect("canonical inventory");
            set_tonic_canonical_body_digest(&mut request, &body).expect("inventory digest");
            mark_v2_authenticated(&mut request);
            request
        };
        let probe = service
            .recover_delete_transaction(request_for(DeleteRecoveryRpcOperation::ProbeLegacyDiscard))
            .await
            .expect("signed capability probe")
            .into_inner();
        assert!(probe.success);
        assert!(matches!(
            rustfs_protos::decode_delete_recovery_payload(&probe.result).expect("decode capability"),
            DeleteRecoveryRpcReply::LegacyDiscardDisk { disk_id } if disk_id == id
        ));
        let read = |disk_id, transaction, max_entries| {
            request_for(DeleteRecoveryRpcOperation::ReadResidueOnDisk {
                object: "key".to_owned(),
                disk_id,
                transaction,
                max_entries,
            })
        };
        for invalid in [
            read(Uuid::nil(), None, 8),
            read(id, Some(Uuid::nil()), 8),
            read(id, None, 0),
            read(id, None, u32::MAX),
            read(id, Some(txn), u32::MAX),
        ] {
            let err = service
                .recover_delete_transaction(invalid)
                .await
                .expect_err("invalid identity-bound lookup");
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
        }
        for transaction in [None, Some(txn)] {
            let denied = service
                .recover_delete_transaction(read(Uuid::new_v4(), transaction, 128))
                .await
                .expect("mismatched serving disk")
                .into_inner();
            assert!(!denied.success && denied.error.is_some() && denied.result.is_empty());
            let reply = service
                .recover_delete_transaction(read(id, transaction, 128))
                .await
                .expect("identity-bound read")
                .into_inner();
            assert!(reply.success);
            let result = rustfs_protos::decode_delete_recovery_payload(&reply.result).expect("decode identity-bound read");
            match (transaction, result) {
                (Some(expected), DeleteRecoveryRpcReply::InspectedBounded(page)) => {
                    assert_eq!(page.inspection.id.transaction, expected);
                    assert_eq!(page.inspection.id.object, "key");
                }
                (None, DeleteRecoveryRpcReply::DiscoveredBounded(page)) => {
                    assert!(page.complete);
                    assert_eq!(page.transactions.len(), 1);
                    assert_eq!(page.transactions[0].transaction, txn);
                }
                _ => panic!("unexpected identity-bound read"),
            }
        }
        for (disk_id, limit) in [(Uuid::new_v4(), 1), (id, 0), (id, 65)] {
            let request = request_for(DeleteRecoveryRpcOperation::ListResidueOnDisk {
                disk_id,
                cursor: None,
                limit,
            });
            let reply = service
                .recover_delete_transaction(request)
                .await
                .expect("rejected inventory")
                .into_inner();
            assert!(!reply.success && reply.error.is_some() && reply.result.is_empty());
        }
        let second = Uuid::new_v4();
        let other = format!("other/{}/reserve-delete-data.{second}", Uuid::new_v4());
        disk.write_all(bucket, &other, Bytes::new()).await.expect("seed another key");
        let mut cursor = None;
        let mut entries = Vec::new();
        for _ in 0..3 {
            let request = request_for(DeleteRecoveryRpcOperation::ListResidueOnDisk {
                disk_id: id,
                cursor,
                limit: 1,
            });
            let reply = service
                .recover_delete_transaction(request)
                .await
                .expect("signed inventory response")
                .into_inner();
            assert!(reply.success);
            let observation = rustfs_protos::decode_delete_recovery_payload(&reply.result).expect("decode identity-bound page");
            let DeleteRecoveryRpcReply::ListedResidueOnDisk { disk_id: observed, page } = observation else {
                panic!("expected a disk-bound inventory page");
            };
            assert_eq!(observed, id);
            assert!(page.transactions.len() <= 1);
            entries.extend(page.transactions.into_iter().map(|tx| (tx.object, tx.transaction)));
            cursor = page.next;
            if cursor.is_none() {
                break;
            }
        }
        assert!(cursor.is_none());
        entries.sort();
        assert_eq!(entries, [("key".to_owned(), txn), ("other".to_owned(), second)]);

        use crate::storage::storage_api::{BoundedDeleteRecoverySettlement, DeleteRecoveryAction};
        let first_id = Uuid::from_u128(1);
        let second_id = Uuid::from_u128(2);
        let receipt = |tx| format!("group/{tx}/delete-quorum-committed");
        for tx in [first_id, second_id] {
            disk.write_all(bucket, &receipt(tx), Bytes::new())
                .await
                .expect("legacy receipt");
        }
        let first = disk
            .inspect_delete_transaction(bucket, "group", first_id)
            .await
            .expect("primary");
        let second = disk
            .inspect_delete_transaction(bucket, "group", second_id)
            .await
            .expect("sibling");
        let group_probe = |sibling| {
            request_for(DeleteRecoveryRpcOperation::ProbeLegacyDiscardGroup(BoundedDeleteRecoverySettlement {
                object: "group".to_owned(),
                transaction: first_id,
                expected_fingerprint: first.fingerprint,
                action: DeleteRecoveryAction::DiscardLegacyGroupOnDisk {
                    disk_id: id,
                    siblings: vec![(sibling, second.fingerprint)],
                },
                max_entries: 128,
            }))
        };
        let err = service
            .recover_delete_transaction(group_probe(first_id))
            .await
            .expect_err("duplicate group member");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        let group = service
            .recover_delete_transaction(group_probe(second_id))
            .await
            .expect("signed group preview")
            .into_inner();
        assert!(group.success);
        assert!(matches!(
            rustfs_protos::decode_delete_recovery_payload(&group.result).expect("decode group preview"),
            DeleteRecoveryRpcReply::LegacyDiscardGroupDisk { disk_id, visited } if disk_id == id && (1..=128).contains(&visited)
        ));
        for tx in [first_id, second_id] {
            assert!(
                disk.read_all(bucket, &receipt(tx))
                    .await
                    .expect("preview keeps receipts")
                    .is_empty()
            );
        }
        assert!(
            disk.read_all(bucket, &record)
                .await
                .expect("reservation is preserved")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn delete_recovery_rpc_reports_scoped_evidence_without_mutation() {
        use crate::storage::storage_api::{DeleteRecoveryRpcOperation, DeleteRecoveryRpcReply};
        let fixture = target_rpc_fixture().await;
        let set = fixture
            .env
            .ecstore
            .all_set_disks()
            .into_iter()
            .next()
            .expect("target erasure set");
        let configured = set.disks.read().await.iter().find_map(Clone::clone).expect("configured disk");
        let service = make_server_for_context(Some(fixture.context.clone()));
        let disk = service
            .find_disk(&configured.endpoint().to_string())
            .await
            .expect("RPC admission")
            .expect("RPC target disk");
        let volume = "evidence-rpc";
        disk.make_volume(volume).await.expect("create evidence bucket");
        let record = format!("object/{}/delete-prepared", Uuid::new_v4());
        disk.write_all(volume, &record, Bytes::from_static(b"unresolved recovery record"))
            .await
            .expect("write evidence");
        let make_probe = |objects| {
            let mut request = Request::new(RecoverDeleteTransactionRequest {
                disk: configured.endpoint().to_string(),
                volume: volume.to_owned(),
                protocol_version: 1,
                operation: rmp_serde::to_vec_named(&DeleteRecoveryRpcOperation::ProbeEmptyBoundedBatch { objects })
                    .expect("encode empty probes")
                    .into(),
            });
            let body =
                rustfs_protos::canonical_recover_delete_transaction_request_body(request.get_ref()).expect("canonical request");
            set_tonic_canonical_body_digest(&mut request, &body).expect("probe digest");
            mark_v2_authenticated(&mut request);
            request
        };
        for invalid in [
            vec![],
            vec![("other".into(), 1); DeleteRecoveryRpcOperation::MAX_EMPTY_PROBES + 1],
            vec![("other".into(), 0)],
            vec![("other".into(), u32::MAX)],
            vec![("/object".into(), 1)],
        ] {
            let err = service
                .recover_delete_transaction(make_probe(invalid))
                .await
                .expect_err("invalid probe batch");
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
        }
        let reply = service
            .recover_delete_transaction(make_probe(vec![("object".into(), 8), ("other".into(), 8)]))
            .await
            .expect("bounded probes")
            .into_inner();
        assert!(reply.success);
        let DeleteRecoveryRpcReply::ProbedEmptyBoundedBatch(rows) =
            rustfs_protos::decode_delete_recovery_payload(&reply.result).expect("decode probes")
        else {
            panic!("unexpected probe reply")
        };
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].0, "object");
        assert!(!rows[0].2, "unresolved evidence must prevent an absence proof");
        assert_eq!(rows[1], ("other".into(), 0, true));
        for (object, expected) in [("object", true), ("other", false)] {
            let mut request = Request::new(RecoverDeleteTransactionRequest {
                disk: configured.endpoint().to_string(),
                volume: volume.to_owned(),
                protocol_version: 1,
                operation: rmp_serde::to_vec_named(&DeleteRecoveryRpcOperation::Exists {
                    object: object.to_owned(),
                })
                .expect("encode existence probe")
                .into(),
            });
            let body = rustfs_protos::canonical_recover_delete_transaction_request_body(request.get_ref())
                .expect("canonical existence probe");
            set_tonic_canonical_body_digest(&mut request, &body).expect("existence digest");
            mark_v2_authenticated(&mut request);
            let response = service
                .recover_delete_transaction(request)
                .await
                .expect("existence RPC response")
                .into_inner();
            assert!(response.success, "existence RPC failed: {:?}", response.error);
            assert!(matches!(
                rustfs_protos::decode_delete_recovery_payload::<DeleteRecoveryRpcReply>(&response.result).expect("decode evidence reply"),
                DeleteRecoveryRpcReply::Evidence { present } if present == expected
            ));
        }
        for (prefix, expected) in [("obj", true), ("object/", false), ("other", false), ("", true)] {
            let mut cursor = None;
            let mut keys = std::collections::BTreeSet::new();
            loop {
                let mut request = Request::new(RecoverDeleteTransactionRequest {
                    disk: configured.endpoint().to_string(),
                    volume: volume.to_owned(),
                    protocol_version: 1,
                    operation: rmp_serde::to_vec_named(&DeleteRecoveryRpcOperation::DiscoverPrefix {
                        prefix: prefix.to_owned(),
                        cursor,
                        limit: 1,
                    })
                    .expect("encode prefix request")
                    .into(),
                });
                let body = rustfs_protos::canonical_recover_delete_transaction_request_body(request.get_ref())
                    .expect("canonical prefix request");
                set_tonic_canonical_body_digest(&mut request, &body).expect("prefix digest");
                mark_v2_authenticated(&mut request);
                let response = service
                    .recover_delete_transaction(request)
                    .await
                    .expect("prefix RPC response")
                    .into_inner();
                assert!(response.success, "prefix RPC failed: {:?}", response.error);
                let DeleteRecoveryRpcReply::Discovered(page) =
                    rustfs_protos::decode_delete_recovery_payload(&response.result).expect("decode discovery reply")
                else {
                    panic!("unexpected prefix reply")
                };
                keys.extend(page.transactions.into_iter().map(|id| id.object));
                cursor = page.next;
                if cursor.is_none() {
                    break;
                }
            }
            assert_eq!(
                keys,
                if expected {
                    std::collections::BTreeSet::from(["object".to_owned()])
                } else {
                    Default::default()
                }
            );
        }
        assert_eq!(
            disk.read_all(volume, &record).await.expect("read retained evidence"),
            b"unresolved recovery record"[..]
        );
    }

    #[tokio::test]
    async fn orphan_data_dir_delete_rpc_reports_snapshot_deferral_as_pending() {
        let fixture = target_rpc_fixture().await;
        let set = fixture
            .env
            .ecstore
            .all_set_disks()
            .into_iter()
            .next()
            .expect("target erasure set");
        let configured = set.disks.read().await.iter().find_map(Clone::clone).expect("configured disk");
        let service = make_server_for_context(Some(fixture.context.clone()));
        let disk = service
            .find_disk(&configured.endpoint().to_string())
            .await
            .expect("RPC admission")
            .expect("RPC target disk");
        let volume = "orphan-rpc";
        disk.make_volume(volume).await.expect("create orphan bucket");
        let mut info = rustfs_filemeta::FileInfo::new("object", 1, 1);
        info.data_dir = Some(Uuid::new_v4());
        info.mod_time = Some(OffsetDateTime::now_utc());
        info.size = 1;
        let mut metadata = rustfs_filemeta::FileMeta::default();
        metadata.add_version(info).expect("add parent version");
        disk.write_all(volume, "object/xl.meta", metadata.marshal_msg().expect("encode parent metadata").into())
            .await
            .expect("write parent metadata");
        let path = format!("object/{}", Uuid::new_v4());
        disk.write_all(volume, &format!("{path}/part.1"), Bytes::from_static(b"snapshot payload"))
            .await
            .expect("write orphan payload");
        let token = disk.acquire_snapshot_lease(volume, &path).await.expect("acquire snapshot");
        let mut request = Request::new(DeleteRequest {
            disk: configured.endpoint().to_string(),
            volume: volume.into(),
            path: path.clone(),
            options: serde_json::to_string(&crate::storage::storage_api::DeleteOptions {
                orphan_data_dir: true,
                immediate: true,
                ..Default::default()
            })
            .expect("encode orphan options"),
            ..Default::default()
        });
        let body = rustfs_protos::canonical_delete_request_body(request.get_ref()).expect("canonical orphan delete");
        set_tonic_canonical_body_digest(&mut request, &body).expect("delete digest");
        mark_v2_authenticated(&mut request);
        let reply = service.delete(request).await.expect("run delete handler").into_inner();
        assert!(!reply.success, "the legacy RPC must not report deferred reclamation as completed");
        let error: DiskError = reply.error.expect("pending error code").into();
        assert_eq!(error, DiskError::DiskOngoingReq);
        assert_eq!(
            disk.read_all(volume, &format!("{path}/part.1"))
                .await
                .expect("read retained snapshot"),
            b"snapshot payload"[..]
        );
        disk.release_snapshot_lease(volume, &path, token)
            .await
            .expect("release completes safe cleanup");
        assert!(matches!(disk.list_dir("", volume, &path, 1).await, Err(DiskError::FileNotFound)));
    }

    #[tokio::test]
    async fn compare_and_update_file_handler_preserves_atomic_outcomes() {
        use rustfs_protos::proto_gen::node_service::CompareAndUpdateFileOutcome;

        let fixture = target_rpc_fixture().await;
        let set = fixture
            .env
            .ecstore
            .all_set_disks()
            .into_iter()
            .next()
            .expect("target erasure set");
        let disk = set.disks.read().await.iter().find_map(Clone::clone).expect("local target");
        let service = make_server_for_context(Some(fixture.context.clone()));
        let volume = crate::storage::storage_api::ecstore_disk::RUSTFS_META_BUCKET;
        if let Err(error) = disk.make_volume(volume).await {
            assert_eq!(error, DiskError::VolumeExists, "create metadata volume");
        }
        let path = format!("compare-and-update-{}", Uuid::new_v4());
        let old = Bytes::from_static(b"old-intent");
        let new = Bytes::from_static(b"new-intent");

        let created = service
            .compare_and_update_file(signed_compare_and_update_file_request(
                disk.endpoint().to_string(),
                volume,
                &path,
                None,
                Some(old.clone()),
            ))
            .await
            .expect("create compare-and-update response")
            .into_inner();
        assert!(created.success, "create compare-and-update failed: {:?}", created.error);
        assert_eq!(
            CompareAndUpdateFileOutcome::try_from(created.outcome).expect("created outcome"),
            CompareAndUpdateFileOutcome::CompareAndUpdateFileUpdated
        );

        let mismatched = service
            .compare_and_update_file(signed_compare_and_update_file_request(
                disk.endpoint().to_string(),
                volume,
                &path,
                None,
                Some(new.clone()),
            ))
            .await
            .expect("mismatched compare-and-update response")
            .into_inner();
        assert!(mismatched.success);
        assert_eq!(
            CompareAndUpdateFileOutcome::try_from(mismatched.outcome).expect("mismatched outcome"),
            CompareAndUpdateFileOutcome::CompareAndUpdateFileMismatch
        );
        assert_eq!(disk.read_all(volume, &path).await.expect("unchanged intent"), old);

        let updated = service
            .compare_and_update_file(signed_compare_and_update_file_request(
                disk.endpoint().to_string(),
                volume,
                &path,
                Some(old),
                Some(new.clone()),
            ))
            .await
            .expect("update compare-and-update response")
            .into_inner();
        assert!(updated.success);
        assert_eq!(
            CompareAndUpdateFileOutcome::try_from(updated.outcome).expect("updated outcome"),
            CompareAndUpdateFileOutcome::CompareAndUpdateFileUpdated
        );
        assert_eq!(disk.read_all(volume, &path).await.expect("updated intent"), new.clone());

        let deleted = service
            .compare_and_update_file(signed_compare_and_update_file_request(
                disk.endpoint().to_string(),
                volume,
                &path,
                Some(new.clone()),
                None,
            ))
            .await
            .expect("delete compare-and-update response")
            .into_inner();
        assert!(deleted.success);
        assert_eq!(
            CompareAndUpdateFileOutcome::try_from(deleted.outcome).expect("deleted outcome"),
            CompareAndUpdateFileOutcome::CompareAndUpdateFileUpdated
        );

        let missing = service
            .compare_and_update_file(signed_compare_and_update_file_request(
                disk.endpoint().to_string(),
                volume,
                &path,
                Some(new),
                None,
            ))
            .await
            .expect("missing compare-and-update response")
            .into_inner();
        assert!(missing.success);
        assert_eq!(
            CompareAndUpdateFileOutcome::try_from(missing.outcome).expect("missing outcome"),
            CompareAndUpdateFileOutcome::CompareAndUpdateFileMissing
        );
        assert!(matches!(disk.read_all(volume, &path).await, Err(DiskError::FileNotFound)));
    }

    #[tokio::test]
    async fn format_control_rpc_publishes_unformatted_listener_target_in_one_call() {
        use crate::storage::storage_api::{init_local_disks_with_instance_ctx, new_instance_ctx};
        use rustfs_protos::proto_gen::node_service::node_service_client::NodeServiceClient;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tower_http::trace::TraceLayer;

        let root = tempfile::tempdir().expect("format-control RPC disk");
        let mut endpoint = Endpoint::try_from(root.path().to_str().expect("UTF-8 disk path")).expect("local endpoint");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);
        let instance = new_instance_ctx();
        let pool = PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 1,
            endpoints: Endpoints::from(vec![endpoint.clone()]),
            cmd_line: "format-control-rpc".into(),
            platform: "test".into(),
        };
        init_local_disks_with_instance_ctx(&instance, EndpointServerPools::from(vec![pool]))
            .await
            .expect("register unformatted listener target");
        assert!(!root.path().join(".rustfs.sys/format.json").exists());
        let slot = super::ServerContextSlot::with_instance_context(instance);
        let service = super::make_server_for_slot(slot);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("format-control listener");
        let address = listener.local_addr().expect("listener address");
        let calls = Arc::new(AtomicUsize::new(0));
        let recorded = calls.clone();
        let trace = TraceLayer::new_for_grpc().on_request(move |request: &http::Request<_>, _: &tracing::Span| {
            if request.uri().path() == "/node_service.NodeService/WriteFormatControl" {
                recorded.fetch_add(1, Ordering::SeqCst);
            }
        });
        let (shutdown, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .layer(trace)
                .add_service(NodeServiceServer::new(service))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
                .expect("serve format-control target");
        });
        let mut client = NodeServiceClient::connect(format!("http://{address}"))
            .await
            .expect("connect real format-control client");
        let drive_id = Uuid::new_v4();
        let payload = Bytes::from(
            serde_json::to_vec(&serde_json::json!({
                "version": "1",
                "format": "xl-single",
                "id": Uuid::new_v4(),
                "xl": {
                    "version": "3",
                    "this": drive_id,
                    "sets": [[drive_id]],
                    "distributionAlgo": "SIPMOD+PARITY",
                },
            }))
            .expect("encode a valid single-drive format plan"),
        );
        let message = WriteFormatControlRequest {
            disk: endpoint.to_string(),
            path: "format.json.bootstrap".into(),
            data: payload.clone(),
        };
        let sign = |message: WriteFormatControlRequest| {
            let mut request = Request::new(message);
            let canonical =
                rustfs_protos::canonical_write_format_control_request_body(request.get_ref()).expect("canonical control request");
            set_tonic_canonical_body_digest(&mut request, &canonical).expect("body digest");
            mark_v2_authenticated(&mut request);
            request
        };
        let metrics = rustfs_io_metrics::internode_metrics::global_internode_metrics();
        let before = metrics.snapshot();
        let response = super::timeout(Duration::from_secs(10), client.write_format_control(sign(message.clone())))
            .await
            .expect("bounded atomic control RPC")
            .expect("atomic control response")
            .into_inner();
        assert!(response.success, "{:?}", response.error);
        assert_eq!(calls.load(Ordering::SeqCst), 1, "one atomic publication uses one unary RPC");
        let successful = metrics.snapshot();
        assert_eq!(successful.incoming_requests_total - before.incoming_requests_total, 1);
        assert_eq!(
            successful.recv_bytes_total - before.recv_bytes_total,
            u64::try_from(payload.len()).expect("payload length")
        );
        assert_eq!(successful.errors_total, before.errors_total);
        assert_eq!(
            tokio::fs::read(root.path().join(".rustfs.sys/format.json.bootstrap"))
                .await
                .expect("published control"),
            payload
        );
        assert!(
            !root.path().join(".rustfs.sys/format.json").exists(),
            "an endpoint route needs no disk UUID"
        );

        let mut invalid = message.clone();
        invalid.path = "../outside".into();
        let error = client
            .write_format_control(sign(invalid))
            .await
            .expect_err("invalid control path rejected before disk work");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        let mut missing = message.clone();
        missing.disk = "unregistered-format-target".into();
        let response = client
            .write_format_control(sign(missing))
            .await
            .expect("typed missing-target response")
            .into_inner();
        assert!(!response.success);
        assert_eq!(response.error.expect("typed target failure").code, DiskError::DiskNotFound.to_u32());
        let error = client
            .write_format_control(Request::new(message))
            .await
            .expect_err("unsigned control mutation rejected");
        assert_eq!(error.code(), tonic::Code::PermissionDenied);
        let completed = metrics.snapshot();
        assert_eq!(completed.incoming_requests_total - before.incoming_requests_total, 2);
        assert_eq!(
            completed.recv_bytes_total - before.recv_bytes_total,
            2 * u64::try_from(payload.len()).expect("payload length")
        );
        assert_eq!(completed.errors_total - before.errors_total, 1);
        shutdown.send(()).expect("stop format-control server");
        super::timeout(Duration::from_secs(10), server)
            .await
            .expect("bounded server shutdown")
            .expect("server task");
    }

    #[cfg(not(windows))]
    async fn check_remote_bucket_creation(interrupted: bool) {
        use crate::storage::storage_api::{
            BucketMetadata,
            contract::bucket::{BucketOperations as _, MakeBucketOptions},
            ecstore_bucket::{
                metadata::{ConfigState, load_bucket_metadata},
                object_lock::ObjectLockApi as _,
                versioning::VersioningApi as _,
            },
            ecstore_config::com::read_config,
            ecstore_disk::{BUCKET_META_PREFIX, DiskOption, new_disk},
            ecstore_error::StorageError,
            init_bucket_metadata_sys, init_local_disks_with_instance_ctx,
        };
        use futures_util::FutureExt as _;
        use std::panic::AssertUnwindSafe;

        #[derive(serde::Deserialize)]
        struct CreationCommit {
            #[serde(rename = "BucketCreationCommitted")]
            committed: bool,
        }

        let fixture = target_rpc_fixture().await;
        let _ = rustfs_credentials::set_global_rpc_secret(Uuid::new_v4().to_string());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind real creation server");
        let address = listener.local_addr().expect("creation server address");
        let set = fixture.env.ecstore.all_set_disks().into_iter().next().expect("erasure set");
        let original_disks = set.disks.read().await.clone();
        assert_eq!(original_disks.len(), 4, "retain the configured four-disk quorum");
        assert!(original_disks.iter().all(Option::is_some), "every configured disk must be present");
        let mut endpoints = fixture.env.endpoint_pools.as_ref()[0].endpoints.as_ref().clone();
        let mut endpoint = Endpoint::try_from(format!("http://{address}{}", fixture.env.disk_paths[0].display()).as_str())
            .expect("real remote endpoint");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);
        endpoint.is_local = true;
        endpoints[0] = endpoint.clone();
        let mut pool = fixture.env.endpoint_pools.as_ref()[0].clone();
        pool.endpoints = Endpoints::from(endpoints.clone());
        init_local_disks_with_instance_ctx(&fixture.instance, EndpointServerPools::from(vec![pool]))
            .await
            .expect("register the real backing disk directories");
        let service = make_server_for_context(Some(fixture.context.clone()));
        let mut backing_disks = Vec::new();
        for endpoint in &endpoints {
            backing_disks.push(
                service
                    .find_disk(&endpoint.to_string())
                    .await
                    .expect("RPC admission")
                    .expect("registered backing disk"),
            );
        }
        let (shutdown, stopped) = tokio::sync::oneshot::channel();
        let mut server = tokio::spawn(async move {
            // This fixture exercises the production handler and transport;
            // authentication middleware has separate coverage.
            tonic::transport::Server::builder()
                .add_service(NodeServiceServer::new(service))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
        });
        endpoint.is_local = false;
        let mut remote = None;
        let outcome = AssertUnwindSafe(super::timeout(Duration::from_secs(90), async {
            let client = new_disk(
                &endpoint,
                &DiskOption {
                    cleanup: false,
                    health_check: false,
                },
            )
            .await
            .expect("real RemoteDisk client");
            remote = Some(client.clone());
            assert!(!client.is_local(), "the client must actually use RPC");
            let disk_id = backing_disks[0]
                .get_disk_id()
                .await
                .expect("backing disk identity")
                .filter(|id| !id.is_nil())
                .expect("formatted backing disk identity");
            client
                .set_disk_id(Some(disk_id))
                .await
                .expect("bind the actual backing disk identity");
            let mut disks = original_disks.clone();
            disks[0] = Some(client.clone());
            *set.disks.write().await = disks;

            let probe = format!("rpc-ready-{}", Uuid::new_v4());
            let payload = Bytes::from_static(b"real remote creation transport");
            client.make_volume(&probe).await.expect("remote volume publication must work");
            client.stat_volume(&probe).await.expect("remote volume inspection must work");
            client
                .write_all(&probe, "probe", payload.clone())
                .await
                .expect("remote write must work");
            assert_eq!(client.read_all(&probe, "probe").await.expect("remote read must work"), payload);
            assert_eq!(
                backing_disks[0]
                    .read_all(&probe, "probe")
                    .await
                    .expect("actual backing bytes"),
                payload,
                "the successful RPC must reach the registered native disk"
            );
            client.delete_volume(&probe, true).await.expect("remove the transport probe");
            init_bucket_metadata_sys(fixture.env.ecstore.clone(), Vec::new()).await;

            let bucket = format!("remote-lock-{}", Uuid::new_v4());
            let options = MakeBucketOptions {
                lock_enabled: true,
                versioning_enabled: true,
                created_at: Some(OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("explicit creation time")),
                ..Default::default()
            };
            assert!(
                client
                    .bucket_creation_witness(&bucket)
                    .await
                    .expect("inspect the live remote capability")
                    .is_none(),
                "a working RemoteDisk does not provide native retry evidence"
            );
            for disk in &backing_disks {
                assert_eq!(
                    disk.stat_volume(&bucket).await.expect_err("the new bucket must be absent"),
                    DiskError::VolumeNotFound
                );
            }
            if interrupted {
                fixture.env.ecstore.fail_next_bucket_creation_after_intent_for_test(&bucket);
                let error = fixture
                    .env
                    .ecstore
                    .make_bucket(&bucket, &options)
                    .await
                    .expect_err("interrupt the real producer");
                assert_eq!(error.to_string(), "Io error: injected failure after bucket creation intent persistence");
            } else {
                fixture
                    .env
                    .ecstore
                    .make_bucket(&bucket, &options)
                    .await
                    .expect("fresh creation must not require native retry proof");
            }

            let metadata = load_bucket_metadata(fixture.env.ecstore.clone(), &bucket)
                .await
                .expect("reload persisted metadata");
            let metadata_path = metadata.save_file_path();
            let incarnation_path = format!("{BUCKET_META_PREFIX}/{bucket}/.bucket-incarnation");
            let metadata_bytes = read_config(fixture.env.ecstore.clone(), &metadata_path)
                .await
                .expect("read complete persisted metadata bytes");
            let incarnation_bytes = read_config(fixture.env.ecstore.clone(), &incarnation_path)
                .await
                .expect("read persisted incarnation sidecar");
            BucketMetadata::check_header(&metadata_bytes).expect("persisted metadata header");
            let stored = BucketMetadata::unmarshal(&metadata_bytes[4..]).expect("decode every stored metadata field");
            let creation: CreationCommit =
                rmp_serde::from_slice(&metadata_bytes[4..]).expect("decode the required persisted commit field");
            assert_eq!(
                creation.committed, !interrupted,
                "only successful physical creation may commit the generation"
            );
            assert!(!stored.bucket_incarnation_id.is_nil(), "the producer must persist a real generation");
            assert_eq!(incarnation_bytes.as_slice(), stored.bucket_incarnation_id.as_bytes());
            assert_eq!(stored.name, bucket);
            assert_eq!(stored.created, options.created_at.expect("requested creation time"));
            assert!(stored.lock_enabled);
            assert!(!metadata.object_lock_config_xml.is_empty());
            assert!(matches!(
                ConfigState::of(&metadata.object_lock_config_xml, &metadata.object_lock_config),
                ConfigState::Valid(config) if config.enabled()
            ));
            assert!(!metadata.versioning_config_xml.is_empty());
            assert!(matches!(
                ConfigState::of(&metadata.versioning_config_xml, &metadata.versioning_config),
                ConfigState::Valid(config) if config.enabled()
            ));
            for disk in &backing_disks {
                if interrupted {
                    assert_eq!(
                        disk.stat_volume(&bucket)
                            .await
                            .expect_err("the interrupted producer must not publish"),
                        DiskError::VolumeNotFound
                    );
                } else {
                    disk.stat_volume(&bucket)
                        .await
                        .expect("fresh creation must be visible on every actual backing disk");
                }
            }

            if interrupted {
                let retry = fixture.env.ecstore.make_bucket(&bucket, &options).await;
                assert!(
                    matches!(
                        &retry,
                        Err(StorageError::InvalidArgument(operation, parameter, reason))
                            if operation == "CreateBucket"
                                && parameter == "bucket"
                                && reason == &format!(
                                    "orphaned bucket generation {} requires administrator recovery before recreation",
                                    metadata.bucket_incarnation_id
                                )
                    ),
                    "the working Unsupported backend must refuse the same-G retry: {retry:?}"
                );
                assert_eq!(
                    read_config(fixture.env.ecstore.clone(), &metadata_path)
                        .await
                        .expect("reread complete intent bytes"),
                    metadata_bytes,
                    "retry refusal must preserve every persisted metadata field"
                );
                assert_eq!(
                    read_config(fixture.env.ecstore.clone(), &incarnation_path)
                        .await
                        .expect("reread incarnation sidecar"),
                    incarnation_bytes,
                    "retry refusal must preserve the original generation bytes"
                );
                let after = load_bucket_metadata(fixture.env.ecstore.clone(), &bucket)
                    .await
                    .expect("reload the refused intent");
                assert_eq!(after.bucket_incarnation_id, metadata.bucket_incarnation_id);
                for disk in &backing_disks {
                    assert_eq!(
                        disk.stat_volume(&bucket)
                            .await
                            .expect_err("the refused retry must not publish on any backing disk"),
                        DiskError::VolumeNotFound
                    );
                }
            }
        }))
        .catch_unwind()
        .await;

        // Finish cleanup before propagating an assertion failure or timeout.
        *set.disks.write().await = original_disks;
        let close_result = match remote {
            Some(client) => Some(super::timeout(Duration::from_secs(10), client.close()).await),
            None => None,
        };
        let _ = shutdown.send(());
        let server_result = super::timeout(Duration::from_secs(10), &mut server).await;
        if server_result.is_err() {
            server.abort();
            let _ = server.await;
        }
        match outcome {
            Err(panic) => std::panic::resume_unwind(panic),
            Ok(result) => result.expect("bounded live remote creation scenario"),
        }
        if let Some(result) = close_result {
            result.expect("bounded remote close").expect("close the real remote client");
        }
        server_result
            .expect("bounded creation server shutdown")
            .expect("creation server task")
            .expect("creation server result");
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn unsupported_remote_disk_does_not_block_fresh_lock_enabled_creation() {
        check_remote_bucket_creation(false).await;
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn unsupported_remote_disk_cannot_retry_interrupted_lock_enabled_creation() {
        check_remote_bucket_creation(true).await;
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn guarded_delete_remote_production_handler_preserves_probe_and_typed_results() {
        use crate::storage::storage_api::{
            ecstore_disk::{
                CurrentDeleteGeneration, DeleteOptions, DiskOption, FileInfoVersions, GuardedFileInfoVersions, new_disk,
            },
            init_local_disks_with_instance_ctx,
        };
        use std::{
            collections::BTreeMap,
            path::{Path, PathBuf},
            sync::Mutex,
        };
        use tower_http::trace::TraceLayer;

        fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
            let mut entries = BTreeMap::new();
            let mut pending = vec![root.to_path_buf()];
            while let Some(directory) = pending.pop() {
                for entry in std::fs::read_dir(&directory).expect("read fixture directory") {
                    let entry = entry.expect("read fixture entry");
                    let path = entry.path();
                    let relative = path
                        .strip_prefix(root)
                        .expect("fixture path remains beneath root")
                        .to_path_buf();
                    if entry.file_type().expect("fixture entry type").is_dir() {
                        entries.insert(relative, None);
                        pending.push(path);
                    } else {
                        entries.insert(relative, Some(std::fs::read(path).expect("read fixture file")));
                    }
                }
            }
            entries
        }

        fn inline_info(object: &str, etag: &str) -> rustfs_filemeta::FileInfo {
            let mut info = rustfs_filemeta::FileInfo::new(object, 1, 0);
            info.name = object.to_owned();
            info.erasure.index = 1;
            info.version_id = Some(Uuid::nil());
            info.data_dir = Some(Uuid::new_v4());
            info.mod_time = Some(OffsetDateTime::now_utc());
            info.size = 7;
            info.parts = vec![rustfs_filemeta::ObjectPartInfo {
                number: 1,
                size: 7,
                actual_size: 7,
                ..Default::default()
            }];
            info.data = Some(Bytes::from_static(b"payload"));
            info.metadata.insert("etag".into(), etag.into());
            info.set_inline_data();
            info
        }

        fn guarded_group(info: rustfs_filemeta::FileInfo) -> GuardedFileInfoVersions {
            let expected_current = CurrentDeleteGeneration::from_file_info(&info).expect("capture fixture generation");
            GuardedFileInfoVersions {
                group: FileInfoVersions {
                    name: info.name.clone(),
                    versions: vec![info],
                    ..Default::default()
                },
                expected_current,
            }
        }

        let fixture = target_rpc_fixture().await;
        let _ = rustfs_credentials::set_global_rpc_secret(Uuid::new_v4().to_string());
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind guarded production RPC target");
        let address = listener.local_addr().expect("guarded RPC target address");
        let mut endpoints = fixture.env.endpoint_pools.as_ref()[0].endpoints.as_ref().clone();
        let mut remote_endpoint = Endpoint::try_from(format!("http://{address}{}", fixture.env.disk_paths[0].display()).as_str())
            .expect("guarded RPC endpoint");
        remote_endpoint.set_pool_index(0);
        remote_endpoint.set_set_index(0);
        remote_endpoint.set_disk_index(0);
        remote_endpoint.is_local = true;
        endpoints[0] = remote_endpoint.clone();
        let mut pool = fixture.env.endpoint_pools.as_ref()[0].clone();
        pool.endpoints = Endpoints::from(endpoints);
        init_local_disks_with_instance_ctx(&fixture.instance, EndpointServerPools::from(vec![pool]))
            .await
            .expect("register production local disk at its RPC endpoint");
        let service = make_server_for_context(Some(fixture.context.clone()));
        let local = service
            .find_disk(&remote_endpoint.to_string())
            .await
            .expect("RPC admission")
            .expect("registered production local disk");
        let bucket = "guarded-delete-rpc";
        local.make_volume(bucket).await.expect("create guarded fixture volume");
        let first = inline_info("matching-first", "etag-first");
        let stale = inline_info("stale-middle", "etag-old");
        let last = inline_info("matching-last", "etag-last");
        for info in [&first, &stale, &last] {
            local
                .write_metadata(bucket, bucket, &info.name, info.clone())
                .await
                .expect("write fixture object metadata");
        }
        for info in [&first, &stale, &last] {
            let published = local
                .read_version(
                    bucket,
                    bucket,
                    &info.name,
                    "",
                    &crate::storage::storage_api::ecstore_disk::ReadOptions::default(),
                )
                .await
                .expect("read published fixture generation");
            assert_eq!(
                CurrentDeleteGeneration::from_file_info(&published).expect("capture published fixture generation"),
                CurrentDeleteGeneration::from_file_info(info).expect("capture original fixture generation"),
                "the fixture must capture the exact generation published to xl.meta"
            );
        }
        let mut replacement = stale.clone();
        replacement.data_dir = Some(Uuid::new_v4());
        replacement.mod_time = stale.mod_time.map(|time| time + time::Duration::seconds(1));
        replacement.metadata.insert("etag".into(), "etag-replacement".into());
        local
            .write_metadata(bucket, bucket, &replacement.name, replacement.clone())
            .await
            .expect("commit a replacement generation");
        let disk_path = local.path();
        let volume_path = disk_path.join(bucket);
        let before_probe = snapshot_tree(&disk_path);
        let preserved_replacement = snapshot_tree(&volume_path.join(&stale.name));
        let calls = Arc::new(Mutex::new(Vec::<String>::new()));
        let recorded_calls = Arc::clone(&calls);
        let trace = TraceLayer::new_for_grpc().on_request(move |request: &http::Request<_>, _: &tracing::Span| {
            recorded_calls
                .lock()
                .expect("RPC method recording lock")
                .push(request.uri().path().to_owned());
        });
        let (shutdown, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            // This uses the production service and protobuf transport. Signature
            // middleware has separate coverage; RemoteDisk still signs each body.
            tonic::transport::Server::builder()
                .layer(trace)
                .add_service(NodeServiceServer::new(service))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
                .expect("serve guarded production RPC target");
        });
        remote_endpoint.is_local = false;
        let remote = new_disk(
            &remote_endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("construct RemoteDisk client");
        assert!(!remote.is_local(), "the test must exercise the RemoteDisk implementation");
        remote
            .supports_guarded_delete_versions()
            .await
            .expect("production peer supports guarded deletion");
        assert_eq!(
            snapshot_tree(&disk_path),
            before_probe,
            "capability probing creates no metadata or recovery artifacts anywhere on the target disk"
        );
        let transaction = Uuid::new_v4();
        let groups = vec![
            guarded_group(first.clone()),
            guarded_group(stale.clone()),
            guarded_group(last.clone()),
        ];
        let payload = crate::storage::storage_api::ecstore_disk::GuardedDeleteVersionsPayload {
            bounded_recovery_protocol: None,
            versions: groups.clone(),
            opts: DeleteOptions {
                old_data_dir: Some(transaction),
                ..Default::default()
            },
        };
        let encoded = rmp_serde::to_vec_named(&payload).expect("encode guarded fixture payload");
        let decoded: crate::storage::storage_api::ecstore_disk::GuardedDeleteVersionsPayload =
            rustfs_protos::decode_delete_recovery_payload(&encoded).expect("decode guarded fixture payload");
        for (original, decoded) in groups.iter().zip(&decoded.versions) {
            assert_eq!(
                decoded.expected_current, original.expected_current,
                "guarded generation must survive its RPC codec exactly"
            );
        }
        let errors = remote
            .delete_versions_guarded_recoverable(
                bucket,
                groups,
                DeleteOptions {
                    old_data_dir: Some(transaction),
                    ..Default::default()
                },
            )
            .await;
        assert_eq!(
            errors,
            vec![None, Some(DiskError::ConditionalDeleteConflict), None],
            "typed per-item results retain the original batch indices"
        );
        for info in [&first, &last] {
            let object = volume_path.join(&info.name);
            assert!(!object.join("xl.meta").exists(), "matching guarded objects are deleted");
            assert!(
                object.join(transaction.to_string()).join("xl.meta.bkp").is_file(),
                "successful guarded deletion retains its recoverable receipt"
            );
        }
        assert_eq!(
            snapshot_tree(&volume_path.join(&stale.name)),
            preserved_replacement,
            "the stale guard preserves replacement metadata and creates no recovery artifacts"
        );
        let deletion_methods: Vec<_> = calls
            .lock()
            .expect("RPC method recording lock")
            .iter()
            .filter(|path| path.contains("Delete"))
            .cloned()
            .collect();
        assert_eq!(
            deletion_methods,
            vec!["/node_service.NodeService/GuardedDeleteVersions"; 2],
            "probe and application use the additive protocol without legacy fallback"
        );
        remote.close().await.expect("close guarded RemoteDisk client");
        let _ = shutdown.send(());
        super::timeout(Duration::from_secs(10), server)
            .await
            .expect("guarded RPC server shuts down")
            .expect("guarded RPC server task");
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn replacement_resume_selection_falls_back_to_a_remote_survivor() {
        use crate::storage::storage_api::{
            ecstore_disk::{DiskOption, new_disk},
            init_local_disks_with_instance_ctx,
        };

        let fixture = target_rpc_fixture().await;
        let _ = rustfs_credentials::set_global_rpc_secret(Uuid::new_v4().to_string());
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind replacement intent target");
        let addr = listener.local_addr().expect("replacement intent target address");
        let set = fixture.env.ecstore.all_set_disks().into_iter().next().expect("erasure set");
        let original_disks = set.disks.read().await.clone();
        let mut endpoints = fixture.env.endpoint_pools.as_ref()[0].endpoints.as_ref().clone();
        let mut survivor_endpoint = Endpoint::try_from(format!("http://{addr}{}", fixture.env.disk_paths[0].display()).as_str())
            .expect("remote survivor endpoint");
        survivor_endpoint.set_pool_index(0);
        survivor_endpoint.set_set_index(0);
        survivor_endpoint.set_disk_index(0);
        survivor_endpoint.is_local = true;
        endpoints[0] = survivor_endpoint.clone();
        let mut pool = fixture.env.endpoint_pools.as_ref()[0].clone();
        pool.endpoints = Endpoints::from(endpoints.clone());
        init_local_disks_with_instance_ctx(&fixture.instance, EndpointServerPools::from(vec![pool]))
            .await
            .expect("register replacement intent target disks");
        let service = make_server_for_context(Some(fixture.context.clone()));
        let survivor = service
            .find_disk(&survivor_endpoint.to_string())
            .await
            .expect("RPC admission")
            .expect("registered survivor disk");
        if let Err(error) = survivor
            .make_volume(crate::storage::storage_api::ecstore_disk::RUSTFS_META_BUCKET)
            .await
        {
            assert_eq!(error, DiskError::VolumeExists, "create survivor metadata volume");
        }
        let replacement = service
            .find_disk(&endpoints[1].to_string())
            .await
            .expect("RPC admission")
            .expect("registered replacement disk");
        let (shutdown, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(NodeServiceServer::new(service))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
                .expect("replacement intent target server");
        });

        survivor_endpoint.is_local = false;
        let remote_survivor = new_disk(
            &survivor_endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("remote survivor client");
        let survivor_id = survivor
            .get_disk_id()
            .await
            .expect("survivor disk id")
            .filter(|id| !id.is_nil())
            .expect("formatted survivor disk id");
        remote_survivor
            .set_disk_id(Some(survivor_id))
            .await
            .expect("seed remote survivor disk id");
        *set.disks.write().await = vec![Some(remote_survivor.clone()), Some(replacement.clone()), None, None];

        let storage = ECStoreHealStorage::new(fixture.env.ecstore.clone());
        let replacement_endpoint = replacement.endpoint().to_string();
        let selected = storage
            .get_disk_for_resume_excluding("pool_0_set_0", std::slice::from_ref(&replacement_endpoint))
            .await
            .expect("remote survivor should host the replacement intent");
        assert!(!selected.endpoint().is_local);
        assert_eq!(selected.endpoint().to_string(), remote_survivor.endpoint().to_string());

        let task_id = ResumeUtils::generate_task_id();
        ResumeManager::new_replacement_intent(
            selected,
            task_id.clone(),
            "pool_0_set_0".to_string(),
            vec!["bucket-a".to_string()],
            vec![replacement_endpoint.clone()],
            vec![ReplacementTargetIdentity {
                endpoint: replacement_endpoint.clone(),
                canonical_path: fixture.env.disk_paths[1].display().to_string(),
                physical_device_ids: vec!["replacement-device".to_string()],
                filesystem_identity: "replacement-filesystem".to_string(),
            }],
        )
        .await
        .expect("remote survivor intent should persist atomically");
        assert!(ResumeManager::has_replacement_intent(&survivor, &task_id).await);
        let reopened = storage
            .get_replacement_resume_disk("pool_0_set_0", &task_id, std::slice::from_ref(&replacement_endpoint))
            .await
            .expect("remote survivor intent should be discoverable after restart");
        let ReplacementResumeDisk::Existing(reopened) = reopened else {
            panic!("persisted remote replacement intent must be reopened");
        };
        assert_eq!(reopened.endpoint().to_string(), remote_survivor.endpoint().to_string());
        let reopened_state = ResumeManager::load_replacement_intent(reopened, &task_id)
            .await
            .expect("remote replacement intent should replay")
            .get_state()
            .await;
        assert_eq!(reopened_state.replacement_targets, vec![replacement_endpoint]);

        *set.disks.write().await = original_disks;
        remote_survivor.close().await.expect("close remote survivor");
        let _ = shutdown.send(());
        super::timeout(Duration::from_secs(10), server)
            .await
            .expect("replacement intent server shuts down")
            .expect("replacement intent server task");
    }

    async fn stage_target_rpc(fixture: &TargetRpcFixture) -> (super::DiskStore, rustfs_filemeta::FileInfo, Vec<u8>) {
        use crate::storage::storage_api::ecstore_disk::{DiskAPI, ReadOptions};
        let set = fixture
            .env
            .ecstore
            .all_set_disks()
            .into_iter()
            .next()
            .expect("target erasure set");
        let disk = set.disks.read().await.iter().find_map(Clone::clone).expect("local target");
        let mut fi = rustfs_filemeta::FileInfo::new("destination", 1, 0);
        fi.erasure.index = 1;
        fi.version_id = Some(Uuid::new_v4());
        fi.mod_time = Some(OffsetDateTime::now_utc());
        fi.size = 17;
        fi.parts = vec![rustfs_filemeta::ObjectPartInfo {
            number: 1,
            size: 17,
            actual_size: 17,
            ..Default::default()
        }];
        fi.data = Some(Bytes::from_static(b"target-rpc-inline"));
        fi.set_inline_data();
        disk.make_volume("target-rpc").await.expect("target volume");
        disk.write_metadata("target-rpc", "target-rpc", "staged", fi.clone())
            .await
            .expect("stage real inline body");
        let read = disk
            .read_version(
                "target-rpc",
                "target-rpc",
                "staged",
                &fi.version_id.expect("version").to_string(),
                &ReadOptions {
                    read_data: true,
                    ..Default::default()
                },
            )
            .await
            .expect("read staged body before mutation");
        assert_eq!(read.data, fi.data);
        let before = tokio::fs::read(disk.path().join("target-rpc/staged/xl.meta"))
            .await
            .expect("staged bytes");
        (disk, fi, before)
    }

    fn target_rename_request(disk: &super::DiskStore, fi: &rustfs_filemeta::FileInfo) -> Request<RenameDataRequest> {
        let mut request = Request::new(RenameDataRequest {
            disk: disk.endpoint().to_string(),
            src_volume: "target-rpc".to_string(),
            src_path: "staged".to_string(),
            dst_volume: "target-rpc".to_string(),
            dst_path: "destination".to_string(),
            file_info: serde_json::to_string(fi).expect("real FileInfo JSON"),
            ..Default::default()
        });
        let body = rustfs_protos::canonical_rename_data_request_body(request.get_ref()).expect("canonical target body");
        set_tonic_canonical_body_digest(&mut request, &body).expect("body digest");
        // Direct-handler precondition only; this does not stand in for wire authentication.
        mark_v2_authenticated(&mut request);
        request
    }

    fn target_quota_rename_request(
        disk: &super::DiskStore,
        fi: &rustfs_filemeta::FileInfo,
        topology: &str,
    ) -> Request<RenameDataRequest> {
        let mut request = target_rename_request(disk, fi);
        let body = rustfs_protos::canonical_rename_data_request_body(request.get_ref()).expect("quota rename body");
        sign_quota_test_request(&mut request, &body, topology);
        request
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn quota_fence_handlers_commit_real_data_and_drain_before_revocation() {
        use crate::storage::storage_api::{
            LocalPublicationPause, LocalPublicationStage,
            ecstore_disk::{DiskAPI, QUOTA_MUTATION_FENCE_METADATA_SUFFIX, RUSTFS_META_BUCKET, ReadOptions},
        };
        use sha2::{Digest, Sha256};

        let fixture = target_rpc_fixture().await;
        // Mirror server startup: the disk fixture builds the store but leaves
        // its write-once instance topology for the listener to initialize.
        fixture.instance.set_endpoints(fixture.env.endpoint_pools.clone());
        let (disk, mut fi, _) = stage_target_rpc(&fixture).await;
        let service = make_server_for_context(Some(fixture.context.clone()));
        let topology =
            super::heal::heal_topology_fingerprint(&fixture.env.ecstore.instance_endpoints().expect("target topology"))
                .expect("target fingerprint");
        let _without_proof = crate::storage::storage_api::ecstore_notification::without_cross_pool_fence_fleet_proof_for_test();
        let path = format!(
            "tmp/quota-mutation-fences/{}",
            rustfs_utils::crypto::hex(Sha256::digest(b"target-rpc\0destination"))
        );
        assert!(crate::storage::storage_api::ecstore_notification::acquire_cross_pool_fence_fleet_proof().is_none());
        let (_, swapped) = quota_two_pool_topologies();
        let wrong_topology = heal_topology_fingerprint(&swapped).expect("reordered pool fingerprint");
        assert_ne!(wrong_topology, topology);
        let set = fixture
            .env
            .ecstore
            .all_set_disks()
            .into_iter()
            .next()
            .expect("quota erasure set");
        let disks = set.disks.read().await.iter().filter_map(Clone::clone).collect::<Vec<_>>();
        assert_eq!(disks.len(), 4);
        let mut successful = 0;
        for participant in &disks {
            let message = SnapshotLeaseRequest {
                disk: participant.endpoint().to_string(),
                volume: RUSTFS_META_BUCKET.to_string(),
                path: path.clone(),
                ttl_ms: 60_000,
            };
            let mut wrong = Request::new(message.clone());
            let body = rustfs_protos::canonical_snapshot_lease_request_body(wrong.get_ref()).expect("acquire body");
            sign_quota_test_request(&mut wrong, &body, &wrong_topology);
            assert_eq!(
                service
                    .acquire_quota_mutation_fence(wrong)
                    .await
                    .expect_err("wrong layout must not issue a token")
                    .code(),
                tonic::Code::FailedPrecondition
            );
            let mut correct = Request::new(message);
            sign_quota_test_request(&mut correct, &body, &topology);
            let response = service
                .acquire_quota_mutation_fence(correct)
                .await
                .expect("same layout acquire")
                .into_inner();
            assert!(response.success, "same layout participant must issue a token: {:?}", response.error);
            successful += 1;
        }
        assert_eq!(
            successful, 4,
            "correct topology admits every available quorum participant without a fleet proof"
        );
        let acquire_message = SnapshotLeaseRequest {
            disk: disk.endpoint().to_string(),
            volume: RUSTFS_META_BUCKET.to_string(),
            path: path.clone(),
            ttl_ms: 60_000,
        };
        let acquire_request = || {
            let mut request = Request::new(acquire_message.clone());
            let body = rustfs_protos::canonical_snapshot_lease_request_body(request.get_ref()).expect("acquire body");
            sign_quota_test_request(&mut request, &body, &topology);
            request
        };
        let acquired = service
            .acquire_quota_mutation_fence(acquire_request())
            .await
            .expect("production quota acquire handler")
            .into_inner();
        assert!(acquired.success, "real quota fence must be acquired: {:?}", acquired.error);
        let token = Uuid::from_slice(&acquired.token).expect("quota token UUID");
        assert!(!token.is_nil());
        rustfs_utils::http::metadata_compat::insert_str(
            &mut fi.metadata,
            QUOTA_MUTATION_FENCE_METADATA_SUFFIX,
            token.to_string(),
        );
        let mut wrong_release = Request::new(SnapshotLeaseReleaseRequest {
            disk: disk.endpoint().to_string(),
            volume: RUSTFS_META_BUCKET.to_string(),
            path: path.clone(),
            token: vec![0; 16].into(),
        });
        let body = rustfs_protos::canonical_snapshot_lease_release_request_body(wrong_release.get_ref()).expect("release body");
        sign_quota_test_request(&mut wrong_release, &body, &wrong_topology);
        assert_eq!(
            service
                .release_quota_mutation_fence(wrong_release)
                .await
                .expect_err("wrong topology must not revoke")
                .code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            service
                .rename_data_with_quota_fence(target_quota_rename_request(&disk, &fi, &wrong_topology))
                .await
                .expect_err("wrong topology must not publish")
                .code(),
            tonic::Code::FailedPrecondition
        );
        assert!(disk.path().join("target-rpc/staged/xl.meta").exists());
        assert!(!disk.path().join("target-rpc/destination/xl.meta").exists());
        // The following publication uses the same token: rejecting the wrong
        // topology must neither revoke it nor consume the staged object.
        let mut pause =
            LocalPublicationPause::install(&disk, "target-rpc", "destination/xl.meta", LocalPublicationStage::PreparedRename)
                .expect("pause the real quota publication");
        let mut rename = Box::pin(service.rename_data_with_quota_fence(target_quota_rename_request(&disk, &fi, &topology)));
        super::timeout(Duration::from_secs(10), async {
            tokio::select! {
                result = &mut rename => panic!("quota rename finished before the physical pause: {result:?}"),
                entered = pause.entered() => entered.expect("quota rename reached physical publication"),
            }
        })
        .await
        .expect("bounded quota publication entry");

        let mut request = Request::new(SnapshotLeaseReleaseRequest {
            disk: disk.endpoint().to_string(),
            volume: RUSTFS_META_BUCKET.to_string(),
            path,
            token: vec![0; 16].into(),
        });
        let body = rustfs_protos::canonical_snapshot_lease_release_request_body(request.get_ref()).expect("release body");
        sign_quota_test_request(&mut request, &body, &topology);
        let mut revoke = Box::pin(service.release_quota_mutation_fence(request));
        super::timeout(Duration::from_secs(10), async {
            loop {
                tokio::select! {
                    biased;
                    result = &mut revoke => panic!("revocation returned before the physical commit drained: {result:?}"),
                    result = service.acquire_quota_mutation_fence(acquire_request()) => {
                        if !result.expect("probe revoked quota fence").into_inner().success {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                }
            }
        })
        .await
        .expect("revocation must reject new tokens while waiting for the active commit");
        drop(pause);
        let (renamed, revoked) = super::timeout(Duration::from_secs(10), async { tokio::join!(rename, revoke) })
            .await
            .expect("quota publication and revocation drain");
        let renamed = renamed.expect("quota rename response").into_inner();
        assert!(renamed.success, "real quota rename must commit: {:?}", renamed.error);
        let revoked = revoked.expect("quota revoke response").into_inner();
        assert!(revoked.success, "real quota revoke must finish: {:?}", revoked.error);
        let read = disk
            .read_version(
                "target-rpc",
                "target-rpc",
                "destination",
                &fi.version_id.expect("version").to_string(),
                &ReadOptions {
                    read_data: true,
                    ..Default::default()
                },
            )
            .await
            .expect("read quota RPC committed object");
        assert_eq!(read.data, fi.data);
        assert!(
            !rustfs_utils::http::metadata_compat::contains_key_str(&read.metadata, QUOTA_MUTATION_FENCE_METADATA_SUFFIX),
            "the transient quota token must not persist in object metadata"
        );
        disk.write_metadata("target-rpc", "target-rpc", "staged", fi.clone())
            .await
            .expect("restage valid data for a revoked-token replay");
        let replay = service
            .rename_data_with_quota_fence(target_quota_rename_request(&disk, &fi, &topology))
            .await
            .expect("revoked token replay response")
            .into_inner();
        assert!(!replay.success, "revoked quota token must not authorize another real rename");
        assert!(
            disk.path().join("target-rpc/staged/xl.meta").exists(),
            "rejected replay must retain its staged input"
        );
    }

    #[tokio::test]
    async fn target_slot_rejects_mismatched_and_repeated_install_before_global_publication() {
        let fixture = target_rpc_fixture().await;
        assert!(
            crate::runtime_sources::current_app_context().is_none(),
            "requires a separate nextest process"
        );
        let wrong = super::ServerContextSlot::with_instance_context(crate::storage::storage_api::new_instance_ctx());
        let error = crate::runtime_sources::AppContext::ensure_startup_after_iam(
            fixture.env.ecstore.clone(),
            Arc::new(KmsServiceManager::new()),
            &wrong,
            fixture.iam.clone(),
        )
        .expect_err("mismatched startup must fail");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert!(wrong.installed_app_context().is_none());
        assert!(
            crate::runtime_sources::current_app_context().is_none(),
            "failed install must not publish globally"
        );
        assert!(!wrong.install(fixture.context.clone()), "bool adapter cannot bypass identity checks");
        let slot = super::ServerContextSlot::with_instance_context(fixture.instance.clone());
        crate::runtime_sources::AppContext::ensure_startup_after_iam(
            fixture.env.ecstore.clone(),
            Arc::new(KmsServiceManager::new()),
            &slot,
            fixture.iam,
        )
        .expect("matching startup installation");
        let installed = slot.installed_app_context().expect("installed A");
        assert!(Arc::ptr_eq(
            &crate::runtime_sources::current_app_context().expect("published A"),
            &installed
        ));
        assert_eq!(
            slot.try_install(installed.clone())
                .expect_err("same Arc is still a duplicate")
                .kind(),
            std::io::ErrorKind::AlreadyExists
        );
        assert!(!slot.install(installed.clone()));
        assert!(Arc::ptr_eq(&slot.installed_app_context().expect("first winner retained"), &installed));
    }

    #[tokio::test]
    async fn target_slot_captures_bootstrap_once_and_next_request_observes_ready() {
        let fixture = target_rpc_fixture().await;
        let (disk, fi, before) = stage_target_rpc(&fixture).await;
        let slot = super::ServerContextSlot::with_instance_context(fixture.instance.clone());
        let service = super::make_server_for_slot(slot.clone());
        let captured = service.local_mutation_target();
        slot.try_install(fixture.context.clone())
            .expect("install after the request captures bootstrap");
        let super::LocalMutationTarget::Bootstrap(target) = captured else {
            panic!("pre-install request must capture bootstrap");
        };
        assert!(
            target
                .rename_local_data(
                    &disk.endpoint().to_string(),
                    ("target-rpc", "staged"),
                    &fi,
                    ("target-rpc", "destination"),
                    None
                )
                .await
                .is_err(),
            "captured request cannot acquire Ready privileges"
        );
        assert_eq!(
            tokio::fs::read(disk.path().join("target-rpc/staged/xl.meta"))
                .await
                .expect("original source"),
            before
        );
        assert!(!disk.path().join("target-rpc/destination").exists());
        assert!(
            matches!(service.local_mutation_target(), super::LocalMutationTarget::Ready(_)),
            "the same service must read the installed slot for its next request"
        );
        let result = service
            .rename_data(target_rename_request(&disk, &fi))
            .await
            .expect("ready handler")
            .into_inner();
        assert!(result.success, "{:?}", result.error);
    }

    #[tokio::test]
    async fn target_unbound_slot_never_mutates_a_published_global_store() {
        let fixture = target_rpc_fixture().await;
        let (disk, fi, before) = stage_target_rpc(&fixture).await;
        let published = crate::runtime_sources::publish_test_app_context(fixture.context.clone());
        assert!(Arc::ptr_eq(&published, &fixture.context));
        let service = super::make_server_for_slot(super::ServerContextSlot::new());
        let result = service
            .rename_data(target_rename_request(&disk, &fi))
            .await
            .expect("handler reply")
            .into_inner();
        assert!(!result.success);
        assert!(result.error.is_some());
        assert_eq!(
            tokio::fs::read(disk.path().join("target-rpc/staged/xl.meta"))
                .await
                .expect("source remains"),
            before
        );
        assert!(!disk.path().join("target-rpc/destination").exists());
        assert!(!fixture.env.ecstore.namespace_commits_pending_for_test());
    }

    #[tokio::test]
    async fn target_undo_rejects_force_delete_marker_before_mutation() {
        let fixture = target_rpc_fixture().await;
        let (disk, fi, before) = stage_target_rpc(&fixture).await;
        let service = make_server_for_context(Some(fixture.context.clone()));
        let opts = crate::storage::storage_api::ecstore_disk::DeleteOptions {
            undo_write: true,
            ..Default::default()
        };
        let mut request = Request::new(DeleteVersionRequest {
            disk: disk.endpoint().to_string(),
            volume: "target-rpc".to_string(),
            path: "staged".to_string(),
            file_info: serde_json::to_string(&fi).expect("FileInfo"),
            opts: serde_json::to_string(&opts).expect("opts"),
            force_del_marker: true,
            ..Default::default()
        });
        let body = rustfs_protos::canonical_delete_version_request_body(request.get_ref()).expect("canonical undo body");
        set_tonic_canonical_body_digest(&mut request, &body).expect("body digest");
        mark_v2_authenticated(&mut request);
        let result = service.delete_version(request).await.expect("handler reply").into_inner();
        assert!(!result.success);
        assert!(result.error.is_some());
        assert_eq!(
            tokio::fs::read(disk.path().join("target-rpc/staged/xl.meta"))
                .await
                .expect("source remains"),
            before
        );
        assert!(!fixture.env.ecstore.namespace_commits_pending_for_test());
    }

    #[cfg(not(windows))]
    struct DeleteRpcTarget {
        scoped_deletes: Arc<std::sync::atomic::AtomicUsize>,
        remote: super::DiskStore,
        local_disks: Vec<super::DiskStore>,
        shutdown: tokio::sync::oneshot::Sender<()>,
        server: tokio::task::JoinHandle<()>,
    }

    #[cfg(not(windows))]
    impl DeleteRpcTarget {
        async fn close(self) {
            self.remote.close().await.expect("close remote client");
            let _ = self.shutdown.send(());
            super::timeout(Duration::from_secs(10), self.server)
                .await
                .expect("server shuts down")
                .expect("server task");
        }
    }

    #[cfg(not(windows))]
    async fn start_delete_rpc_target(fixture: &TargetRpcFixture) -> DeleteRpcTarget {
        use crate::storage::storage_api::{
            ecstore_disk::{DiskOption, new_disk},
            init_local_disks_with_instance_ctx,
        };
        let _ = rustfs_credentials::set_global_rpc_secret(Uuid::new_v4().to_string());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind DELETE target");
        let addr = listener.local_addr().expect("target address");
        let mut endpoints = fixture.env.endpoint_pools.as_ref()[0].endpoints.as_ref().clone();
        let mut remote_endpoint = Endpoint::try_from(format!("http://{addr}{}", fixture.env.disk_paths[0].display()).as_str())
            .expect("remote endpoint");
        remote_endpoint.set_pool_index(0);
        remote_endpoint.set_set_index(0);
        remote_endpoint.set_disk_index(0);
        remote_endpoint.is_local = true;
        endpoints[0] = remote_endpoint.clone();
        let mut pool = fixture.env.endpoint_pools.as_ref()[0].clone();
        pool.endpoints = Endpoints::from(endpoints.clone());
        init_local_disks_with_instance_ctx(&fixture.instance, EndpointServerPools::from(vec![pool]))
            .await
            .expect("register target endpoint using the same disk directories");
        let service = make_server_for_context(Some(fixture.context.clone()));
        let mut local_disks = Vec::new();
        for endpoint in &endpoints {
            local_disks.push(
                service
                    .find_disk(&endpoint.to_string())
                    .await
                    .expect("RPC admission")
                    .expect("registered disk"),
            );
        }
        let scoped_deletes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls = Arc::clone(&scoped_deletes);
        let trace =
            tower_http::trace::TraceLayer::new_for_grpc().on_request(move |request: &http::Request<_>, _: &tracing::Span| {
                if request.uri().path() == "/node_service.NodeService/DeleteVersionAtIncarnation" {
                    calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            });
        let (shutdown, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            // The production handler and protobuf transport are exercised here; authentication
            // middleware has separate coverage. The client still supplies the canonical digest.
            tonic::transport::Server::builder()
                .layer(trace)
                .add_service(NodeServiceServer::new(service))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
                .expect("DELETE target server");
        });
        remote_endpoint.is_local = false;
        let remote = new_disk(
            &remote_endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("remote disk client");
        assert!(!remote.is_local());
        DeleteRpcTarget {
            scoped_deletes,
            remote,
            local_disks,
            shutdown,
            server,
        }
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn delete_versions_wire_roundtrip_preserves_json_and_binary_only_batches() {
        use crate::storage::DiskError;
        use crate::storage::storage_api::ecstore_disk::{DeleteOptions, FileInfoVersions, ReadOptions};
        let fixture = target_rpc_fixture().await;
        let target = start_delete_rpc_target(&fixture).await;
        let disk = &target.local_disks[0];
        let mut framed = rustfs_utils::HashAlgorithm::HighwayHash256S
            .hash_encode(b"abc")
            .as_ref()
            .to_vec();
        framed.extend_from_slice(b"abc");
        let framed = Bytes::from(framed);
        for (mode, enabled) in [("json", "false"), ("binary", "true")] {
            temp_env::async_with_vars(
                [
                    (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, Some(enabled)),
                    (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, Some(enabled)),
                ],
                async {
                    rustfs_protos::reset_internode_rpc_msgpack_only_cache();
                    let bucket = format!("batch-delete-{mode}");
                    disk.make_volume(&bucket).await.expect("create isolated batch bucket");
                    let mut groups = Vec::new();
                    for object in ["first", "second", "retained"] {
                        let mut info = rustfs_filemeta::FileInfo::new(object, 1, 0);
                        info.erasure.index = 1;
                        info.version_id = Some(Uuid::new_v4());
                        info.mod_time = Some(OffsetDateTime::now_utc());
                        info.size = 3;
                        info.add_object_part(1, "etag".to_owned(), 3, info.mod_time, 3, None, None);
                        info.data = Some(framed.clone());
                        info.set_inline_data();
                        disk.write_metadata(&bucket, &bucket, object, info.clone())
                            .await
                            .expect("seed version");
                        if object != "retained" {
                            groups.push(FileInfoVersions {
                                volume: bucket.clone(),
                                name: object.to_owned(),
                                versions: vec![info],
                                ..Default::default()
                            });
                        }
                    }
                    let errors = target.remote.delete_versions(&bucket, groups, DeleteOptions::default()).await;
                    assert_eq!(errors, vec![None, None], "{mode} batch must delete both entries");
                    for object in ["first", "second"] {
                        let result = disk.read_version(&bucket, &bucket, object, "", &ReadOptions::default()).await;
                        assert!(
                            matches!(result, Err(DiskError::FileNotFound | DiskError::FileVersionNotFound)),
                            "{mode} {object}: {result:?}"
                        );
                    }
                    let retained = disk
                        .read_version(
                            &bucket,
                            &bucket,
                            "retained",
                            "",
                            &ReadOptions {
                                read_data: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("unselected version remains readable");
                    assert_eq!(retained.data, Some(framed.clone()));
                    rustfs_protos::reset_internode_rpc_msgpack_only_cache();
                },
            )
            .await;
        }
        target.close().await;
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn target_delete_quorum_failure_restores_remote_marker_and_retries_fail() {
        use crate::storage::storage_api::{
            contract::object::ObjectOperations,
            ecstore_disk::{DeleteOptions, ReadOptions},
            ecstore_error::StorageError,
        };
        let fixture = target_rpc_fixture().await;
        let target = start_delete_rpc_target(&fixture).await;
        let remote = &target.remote;
        let local_disks = &target.local_disks;
        let set = fixture.env.ecstore.all_set_disks().into_iter().next().expect("erasure set");

        let bucket = "delete-quorum-rpc";
        let object = "versioned-object";
        let payload = Bytes::from(vec![b'x'; 4096]);
        let mut original = rustfs_filemeta::FileInfo::new(object, 1, 0);
        original.erasure.index = 1;
        original.version_id = Some(Uuid::new_v4());
        original.mod_time = Some(OffsetDateTime::now_utc());
        original.size = i64::try_from(payload.len()).expect("payload length fits metadata");
        original.parts = vec![rustfs_filemeta::ObjectPartInfo {
            number: 1,
            size: payload.len(),
            actual_size: original.size,
            ..Default::default()
        }];
        original.data = Some(payload.clone());
        original.set_inline_data();
        let mut before = Vec::new();
        for disk in local_disks {
            disk.make_volume(bucket).await.expect("create target bucket");
            disk.write_metadata(bucket, bucket, object, original.clone())
                .await
                .expect("seed existing version");
            before.push(
                tokio::fs::read(disk.path().join(bucket).join(object).join("xl.meta"))
                    .await
                    .expect("original metadata"),
            );
        }
        let marker = rustfs_filemeta::FileInfo {
            name: object.to_string(),
            version_id: Some(Uuid::new_v4()),
            deleted: true,
            mark_deleted: true,
            mod_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        };
        let rollback_dir = Uuid::new_v4();
        remote
            .delete_version_recoverable(
                bucket,
                object,
                marker.clone(),
                true,
                DeleteOptions {
                    old_data_dir: Some(rollback_dir),
                    ..Default::default()
                },
            )
            .await
            .expect("forward RPC must really publish a marker");
        let remote_object_dir = local_disks[0].path().join(bucket).join(object);
        assert_ne!(
            tokio::fs::read(remote_object_dir.join("xl.meta"))
                .await
                .expect("remote metadata"),
            before[0]
        );
        assert!(remote_object_dir.join(rollback_dir.to_string()).join("xl.meta.bkp").exists());
        let undo = DeleteOptions {
            undo_write: true,
            undo_delete: true,
            old_data_dir: Some(rollback_dir),
            ..Default::default()
        };
        let rejected = remote
            .delete_version(bucket, object, marker.clone(), true, undo.clone())
            .await
            .expect_err("forward marker flag must remain forbidden for RPC undo");
        assert!(rejected.to_string().contains("undo_write cannot force a delete marker"));
        remote
            .delete_version(bucket, object, marker, false, undo)
            .await
            .expect("legal RPC undo must restore the existing version");
        assert_eq!(
            tokio::fs::read(remote_object_dir.join("xl.meta"))
                .await
                .expect("remote metadata"),
            before[0]
        );
        assert!(!remote_object_dir.join(rollback_dir.to_string()).exists());

        // Model a transient membership snapshot that contains only two
        // attached disks. The write quorum must still come from the configured
        // four-drive set, otherwise this quorum-minus-one delete is accepted.
        *set.disks.write().await = vec![Some(remote.clone()), Some(local_disks[1].clone())];
        for _ in 0..3 {
            let marker = rustfs_filemeta::FileInfo {
                name: object.to_string(),
                version_id: Some(Uuid::new_v4()),
                deleted: true,
                mark_deleted: true,
                mod_time: Some(OffsetDateTime::now_utc()),
                ..Default::default()
            };
            let result = set.delete_object_version(bucket, object, &marker, true).await;
            assert!(
                matches!(
                    &result,
                    Err(StorageError::InsufficientWriteQuorum(error_bucket, error_object))
                        if error_bucket == bucket && error_object == object
                ),
                "{result:?}"
            );
            for (disk, expected) in local_disks.iter().zip(&before) {
                let object_dir = disk.path().join(bucket).join(object);
                assert_eq!(
                    tokio::fs::read(object_dir.join("xl.meta")).await.expect("restored metadata"),
                    *expected,
                    "failed quorum must restore local and remote metadata exactly"
                );
                let mut entries = tokio::fs::read_dir(&object_dir).await.expect("object directory");
                while let Some(entry) = entries.next_entry().await.expect("object entry") {
                    assert_eq!(entry.file_name(), "xl.meta", "no rollback directory may remain");
                }
                let restored = disk
                    .read_version(
                        bucket,
                        bucket,
                        object,
                        "",
                        &ReadOptions {
                            read_data: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("latest must remain the original version");
                assert_eq!(restored.version_id, original.version_id);
                assert!(!restored.deleted);
                assert_eq!(restored.data, Some(payload.clone()));
            }
        }
        *set.disks.write().await = local_disks.iter().cloned().map(Some).collect();
        target.close().await;
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn target_handler_cancellation_retains_namespace_through_physical_rename() {
        use crate::storage::storage_api::{
            LocalPublicationPause, LocalPublicationStage,
            ecstore_disk::{DiskAPI, ReadOptions},
        };
        let fixture = target_rpc_fixture().await;
        let (disk, fi, _) = stage_target_rpc(&fixture).await;
        let slot = super::ServerContextSlot::with_instance_context(fixture.instance.clone());
        slot.try_install(fixture.context.clone()).expect("ready target");
        let service = super::make_server_for_slot(slot);
        let mut pause =
            LocalPublicationPause::install(&disk, "target-rpc", "destination/xl.meta", LocalPublicationStage::PreparedRename)
                .expect("install scoped physical pause");
        let mut handler = Box::pin(service.rename_data(target_rename_request(&disk, &fi)));
        super::timeout(Duration::from_secs(10), async {
            tokio::select! {
                result = &mut handler => panic!("handler completed before physical entry: {result:?}"),
                entered = pause.entered() => entered.expect("physical executor entered"),
            }
        })
        .await
        .expect("bounded physical entry");
        drop(handler);
        assert!(
            fixture.env.ecstore.namespace_commits_pending_for_test(),
            "dropping the actual target handler must not release its physical owner"
        );
        drop(pause);
        super::timeout(Duration::from_secs(10), async {
            while fixture.env.ecstore.namespace_commits_pending_for_test() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("physical owner must drain");
        let read = disk
            .read_version(
                "target-rpc",
                "target-rpc",
                "destination",
                &fi.version_id.expect("version").to_string(),
                &ReadOptions {
                    read_data: true,
                    ..Default::default()
                },
            )
            .await
            .expect("read real late commit");
        assert_eq!(read.data, fi.data);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn target_overwrite_undo_checks_bucket_incarnation_and_both_metadata_digests() {
        use crate::storage::storage_api::{
            contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions},
            ecstore_disk::{DeleteOptions, DiskAPI},
        };
        use sha2::{Digest, Sha256};

        let fixture = target_rpc_fixture().await;
        let store = &fixture.env.ecstore;
        crate::storage::storage_api::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "target-overwrite-undo";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let retired = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("first incarnation");
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("delete empty bucket");
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("recreate bucket");
        let current = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("second incarnation");
        assert_ne!(retired, current);

        let (disk, mut fi, _) = stage_target_rpc(&fixture).await;
        fi.version_id = None;
        let mut old = fi.clone();
        old.mod_time = fi.mod_time.map(|time| time - time::Duration::seconds(1));
        old.data = Some(Bytes::from_static(b"previous-rpc-body"));
        disk.write_metadata(bucket, bucket, "destination", old)
            .await
            .expect("previous object");
        disk.write_metadata(bucket, bucket, "staged", fi.clone())
            .await
            .expect("stage overwrite");
        let destination = disk.path().join(bucket).join("destination");
        let metadata = destination.join("xl.meta");
        let previous = tokio::fs::read(&metadata).await.expect("previous metadata");
        let disk_ref = disk.endpoint().to_string();
        let renamed = store
            .rename_local_data(&disk_ref, (bucket, "staged"), &fi, (bucket, "destination"), None)
            .await
            .expect("publish overwrite");
        let rollback = renamed.rollback_data_dir.expect("the overwrite retains its predecessor");
        let live = tokio::fs::read(&metadata).await.expect("live metadata");
        assert_ne!(live, previous);
        let live_digest: [u8; 32] = Sha256::digest(&live).into();
        let backup_digest: [u8; 32] = Sha256::digest(&previous).into();
        let receipt = [live_digest, backup_digest].concat();
        tokio::fs::write(destination.join(rollback.to_string()).join("xl.meta.overwrite-aborted"), receipt)
            .await
            .expect("install producer receipt in the remote slot");

        let service = make_server_for_context(Some(fixture.context.clone()));
        let request = |incarnation: Uuid| {
            let opts = DeleteOptions {
                undo_write: true,
                old_data_dir: Some(rollback),
                expected_overwrite: Some(
                    serde_json::from_value(serde_json::json!({"live": live_digest, "backup": backup_digest}))
                        .expect("decode the abort proof"),
                ),
                ..Default::default()
            };
            let mut request = Request::new(DeleteVersionRequest {
                bucket_incarnation_id: incarnation.as_bytes().to_vec().into(),
                disk: disk_ref.clone(),
                volume: bucket.into(),
                path: "destination".into(),
                file_info: serde_json::to_string(&fi).expect("file info"),
                opts: serde_json::to_string(&opts).expect("JSON undo options"),
                opts_bin: rmp_serde::to_vec_named(&opts).expect("msgpack undo options").into(),
                ..Default::default()
            });
            let body = rustfs_protos::canonical_delete_version_request_body(request.get_ref()).expect("canonical scoped undo");
            set_tonic_canonical_body_digest(&mut request, &body).expect("body digest");
            mark_v2_authenticated(&mut request);
            request
        };
        let backup = destination.join(rollback.to_string()).join("xl.meta.bkp");
        for (incarnation, on_disk, saved) in [
            (retired, &live, &previous),
            (current, &previous, &previous),
            (current, &live, &live),
        ] {
            tokio::fs::write(&metadata, on_disk).await.expect("set live image");
            tokio::fs::write(&backup, saved).await.expect("set backup image");
            let response = service
                .delete_version_at_incarnation(request(incarnation))
                .await
                .expect("scoped undo response")
                .into_inner();
            assert!(!response.success, "stale incarnation or on-disk metadata must reject undo");
            assert_eq!(&tokio::fs::read(&metadata).await.expect("live metadata is intact"), on_disk);
            assert_eq!(&tokio::fs::read(&backup).await.expect("backup is retained"), saved);
        }
        tokio::fs::write(&backup, &previous).await.expect("restore matching backup");
        let response = service
            .delete_version_at_incarnation(request(current))
            .await
            .expect("scoped undo response")
            .into_inner();
        assert!(response.success, "original live generation with matching receipt: {:?}", response.error);
        assert_eq!(tokio::fs::read(&metadata).await.expect("restored metadata"), previous);
    }

    #[cfg(not(windows))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial]
    async fn read_repair_consumes_overwrite_rollback_over_loopback_rpc() {
        use crate::storage::storage_api::{
            ObjectOptions, PutObjReader,
            contract::{bucket::BucketOperations as _, object::ObjectIO as _},
            ecstore_disk::ReadOptions,
            ecstore_object::WriteCompletion,
            init_bucket_metadata_sys,
        };
        use rustfs_heal_contracts::heal_channel::HealOpts;
        use sha2::{Digest, Sha256};
        use tokio::io::AsyncReadExt as _;

        let fixture = target_rpc_fixture_with_disks(6).await;
        let store = &fixture.env.ecstore;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "read-repair-loopback";
        let object = "split-overwrite";
        store.make_bucket(bucket, &Default::default()).await.expect("create bucket");
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("bucket incarnation");
        let set = &store.pools[0].disk_set[0];
        let opts = ObjectOptions {
            metadata_cache_safe: false,
            suppress_read_repair: true,
            write_completion: WriteCompletion::TailDrained,
            ..Default::default()
        };
        let mut predecessor = vec![Vec::new(); 6];
        let committed = vec![0x22; 138];
        for (body, slots) in [(vec![0x11; 138], 4..6), (committed.clone(), 0..4), (vec![0x33; 138], 0..0)] {
            set.put_object(bucket, object, &mut PutObjReader::from_vec(body), &opts)
                .await
                .expect("write erasure-coded inline generation");
            for slot in slots {
                let metadata = fixture.env.disk_paths[slot].join(bucket).join(object).join("xl.meta");
                predecessor[slot] = tokio::fs::read(metadata).await.expect("save the slot's predecessor");
            }
        }

        // Preserve the failed V3 and its V2 backup on two drives. The remaining drives split
        // evenly between V2 and V1, so only the two abort receipts can reconstruct write quorum.
        let target = start_delete_rpc_target(&fixture).await;
        let mut rollback_dirs = Vec::new();
        for (slot, (disk, previous)) in target.local_disks.iter().zip(predecessor).enumerate() {
            let dest = disk.path().join(bucket).join(object);
            let metadata = dest.join("xl.meta");
            if slot >= 2 {
                tokio::fs::write(metadata, previous).await.expect("restore older live slot");
                continue;
            }
            let mut failed = disk
                .read_version(
                    bucket,
                    bucket,
                    object,
                    "",
                    &ReadOptions {
                        read_data: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("read inline V3 shard");
            failed.version_id = None;
            assert!(failed.data.as_ref().is_some_and(|data| !data.is_empty()));
            disk.write_metadata(bucket, bucket, "staged", failed.clone())
                .await
                .expect("stage V3 shard");
            tokio::fs::write(&metadata, &previous)
                .await
                .expect("restore V2 before rename");
            let renamed = store
                .rename_local_data(&disk.endpoint().to_string(), (bucket, "staged"), &failed, (bucket, object), None)
                .await
                .expect("publish failed overwrite on this slot");
            let rollback = dest.join(renamed.rollback_data_dir.expect("rollback directory").to_string());
            let backup = tokio::fs::read(rollback.join("xl.meta.bkp"))
                .await
                .expect("actual predecessor backup");
            assert_eq!(backup, previous);
            let live = tokio::fs::read(&metadata).await.expect("failed live metadata");
            let live_digest: [u8; 32] = Sha256::digest(&live).into();
            let backup_digest: [u8; 32] = Sha256::digest(&backup).into();
            let receipt = [live_digest, backup_digest].concat();
            tokio::fs::write(rollback.join("xl.meta.overwrite-aborted"), receipt)
                .await
                .expect("persist producer abort receipt");
            rollback_dirs.push(rollback);
        }
        let disk_id = target.local_disks[0]
            .get_disk_id()
            .await
            .expect("backing disk identity")
            .expect("formatted disk");
        target
            .remote
            .set_disk_id(Some(disk_id))
            .await
            .expect("bind remote disk identity");
        let original = set.disks.write().await[0].replace(target.remote.clone());
        let result = super::timeout(
            Duration::from_secs(60),
            store.heal_object_at_incarnation(
                bucket,
                object,
                "",
                incarnation,
                &HealOpts {
                    read_repair: true,
                    ..Default::default()
                },
            ),
        )
        .await;
        set.disks.write().await[0] = original;
        let scoped_deletes = target.scoped_deletes.load(std::sync::atomic::Ordering::Relaxed);
        target.close().await;
        let result = result
            .expect("read repair completed within deadline")
            .expect("read repair dispatch");
        assert!(result.error.is_none(), "read-repair error: {:?}", result.error);
        assert!(scoped_deletes > 0, "read repair must reach the incarnation-bound RPC on the remote slot");
        for rollback in rollback_dirs {
            assert!(
                !tokio::fs::try_exists(rollback.join("xl.meta.bkp"))
                    .await
                    .expect("inspect rollback backup")
            );
            assert!(
                !tokio::fs::try_exists(rollback.join("xl.meta.overwrite-aborted"))
                    .await
                    .expect("inspect abort receipt")
            );
        }
        let mut reader = set
            .get_object_reader(bucket, object, None, Default::default(), &opts)
            .await
            .expect("read repaired object");
        let mut actual = Vec::new();
        reader.stream.read_to_end(&mut actual).await.expect("read committed body");
        assert_eq!(actual, committed);
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn target_undo_handler_cancellation_retains_owner_until_backup_restoration() {
        use crate::storage::storage_api::{
            LocalPublicationPause, LocalPublicationStage,
            ecstore_disk::{DeleteOptions, DiskAPI, ReadOptions},
        };
        let fixture = target_rpc_fixture().await;
        let (disk, fi, _) = stage_target_rpc(&fixture).await;
        let mut old = fi.clone();
        old.data = Some(Bytes::from_static(b"previous-rpc-body"));
        assert_eq!(old.data.as_ref().expect("old body").len(), 17);
        disk.write_metadata("target-rpc", "target-rpc", "destination", old.clone())
            .await
            .expect("old actual version");
        let old_bytes = tokio::fs::read(disk.path().join("target-rpc/destination/xl.meta"))
            .await
            .expect("old metadata bytes");
        let committed = fixture
            .env
            .ecstore
            .rename_local_data(
                &disk.endpoint().to_string(),
                ("target-rpc", "staged"),
                &fi,
                ("target-rpc", "destination"),
                None,
            )
            .await
            .expect("real overwrite creates rollback backup");
        let opts = DeleteOptions {
            undo_write: true,
            old_data_dir: Some(committed.rollback_data_dir.expect("real rollback backup")),
            ..Default::default()
        };
        let service = make_server_for_context(Some(fixture.context.clone()));
        let mut request = Request::new(DeleteVersionRequest {
            disk: disk.endpoint().to_string(),
            volume: "target-rpc".to_string(),
            path: "destination".to_string(),
            file_info: serde_json::to_string(&fi).expect("FileInfo"),
            opts: serde_json::to_string(&opts).expect("undo options"),
            ..Default::default()
        });
        let body = rustfs_protos::canonical_delete_version_request_body(request.get_ref()).expect("canonical undo body");
        set_tonic_canonical_body_digest(&mut request, &body).expect("body digest");
        mark_v2_authenticated(&mut request);
        let mut pause = LocalPublicationPause::install(&disk, "target-rpc", "destination/xl.meta", LocalPublicationStage::Rename)
            .expect("pause actual backup restoration");
        let mut handler = Box::pin(service.delete_version(request));
        super::timeout(Duration::from_secs(10), async {
            tokio::select! {
                result = &mut handler => panic!("undo completed before physical entry: {result:?}"),
                entered = pause.entered() => entered.expect("physical restore entered"),
            }
        })
        .await
        .expect("bounded physical restore entry");
        drop(handler);
        assert!(fixture.env.ecstore.namespace_commits_pending_for_test());
        drop(pause);
        super::timeout(Duration::from_secs(10), async {
            while fixture.env.ecstore.namespace_commits_pending_for_test() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("restore owner drains");
        assert_eq!(
            tokio::fs::read(disk.path().join("target-rpc/destination/xl.meta"))
                .await
                .expect("restored bytes"),
            old_bytes
        );
        let read = disk
            .read_version(
                "target-rpc",
                "target-rpc",
                "destination",
                &fi.version_id.expect("version").to_string(),
                &ReadOptions {
                    read_data: true,
                    ..Default::default()
                },
            )
            .await
            .expect("restored readable version");
        assert_eq!(read.data, old.data);
    }

    #[tokio::test]
    async fn rename_data_same_uuid_uses_captured_instance_instead_of_global_disk() {
        use crate::storage::storage_api::ecstore_disk::{MultipartSourceRequest, MultipartSourceResponse};
        use crate::storage::storage_api::{
            ECStore,
            ecstore_disk::{DiskAPI, RUSTFS_META_BUCKET, ReadOptions},
            init_local_disks_with_instance_ctx, new_instance_ctx, read_config_no_lock,
        };
        use rustfs_filemeta::{FileInfo, ObjectPartInfo};
        use sha2::{Digest, Sha256};
        use tokio_util::sync::CancellationToken;

        let _ = rustfs_credentials::set_global_rpc_secret(Uuid::new_v4().to_string());

        async fn build_store(root: &std::path::Path) -> Arc<ECStore> {
            let mut endpoints = Vec::new();
            for index in 0..4 {
                let path = root.join(format!("disk{index}"));
                tokio::fs::create_dir_all(&path).await.expect("create instance disk");
                let mut endpoint = Endpoint::try_from(path.to_str().expect("UTF-8 disk path")).expect("local endpoint");
                endpoint.set_pool_index(0);
                endpoint.set_set_index(0);
                endpoint.set_disk_index(index);
                endpoints.push(endpoint);
            }
            let pools = EndpointServerPools(vec![PoolEndpoints {
                legacy: false,
                set_count: 1,
                drives_per_set: 4,
                endpoints: Endpoints::from(endpoints),
                cmd_line: "namespace-target-context".to_string(),
                platform: "test".to_string(),
            }]);
            let instance = new_instance_ctx();
            instance.set_endpoints(pools.clone());
            init_local_disks_with_instance_ctx(&instance, pools.clone())
                .await
                .expect("register this instance's real disks");
            // Match the isolated ECStore fixtures: startup still runs, while
            // unrelated background recovery is cancelled for this process.
            let shutdown = CancellationToken::new();
            shutdown.cancel();
            ECStore::new_with_instance_ctx("127.0.0.1:0".parse().expect("local address"), pools, shutdown, instance)
                .await
                .expect("initialize isolated ECStore")
        }

        async fn context(store: &Arc<ECStore>) -> Arc<crate::runtime_sources::AppContext> {
            ObjectStore::new(store.clone())
                .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
                .await
                .expect("seed isolated IAM format");
            let iam = rustfs_iam::build_iam_sys(store.clone()).await.expect("build isolated IAM");
            Arc::new(crate::runtime_sources::AppContext::with_default_interfaces(
                store.clone(),
                iam,
                Arc::new(KmsServiceManager::new()),
            ))
        }

        async fn internal_snapshot(root: &std::path::Path) -> std::collections::BTreeMap<std::path::PathBuf, Option<Vec<u8>>> {
            let mut snapshot = std::collections::BTreeMap::new();
            let mut directories = (0..4)
                .map(|index| std::path::PathBuf::from(format!("disk{index}/{RUSTFS_META_BUCKET}")))
                .collect::<Vec<_>>();
            while let Some(relative) = directories.pop() {
                let mut entries = tokio::fs::read_dir(root.join(&relative))
                    .await
                    .expect("read internal snapshot directory");
                snapshot.insert(relative.clone(), None);
                while let Some(entry) = entries.next_entry().await.expect("read internal snapshot entry") {
                    let path = relative.join(entry.file_name());
                    let file_type = entry.file_type().await.expect("read internal snapshot entry type");
                    if file_type.is_dir() {
                        directories.push(path);
                    } else {
                        assert!(file_type.is_file(), "fixture snapshot must contain only directories and regular files");
                        snapshot.insert(path, Some(tokio::fs::read(entry.path()).await.expect("read snapshot file bytes")));
                    }
                }
            }
            snapshot
        }

        fn file_info(object: &str, version: Uuid, body: Bytes) -> FileInfo {
            let mut fi = FileInfo::new(object, 1, 0);
            fi.erasure.index = 1;
            fi.name = object.to_string();
            fi.version_id = Some(version);
            fi.size = i64::try_from(body.len()).expect("small fixture body");
            fi.parts = vec![ObjectPartInfo {
                number: 1,
                size: body.len(),
                actual_size: fi.size,
                ..Default::default()
            }];
            fi.data = Some(body);
            fi.set_inline_data();
            fi.mod_time = Some(OffsetDateTime::now_utc());
            fi
        }

        // Both global publications are first-writer-wins. Run this fixture in
        // its own nextest process; do not reset or replace another test's state.
        assert!(
            crate::runtime_sources::current_app_context().is_none(),
            "requires an unpublished AppContext"
        );
        super::timeout(Duration::from_secs(90), async {
            let root_b = tempfile::tempdir().expect("instance B directory");
            let root_a = tempfile::tempdir().expect("instance A directory");
            let store_b = build_store(root_b.path()).await;
            let context_b = context(&store_b).await;
            let published = crate::runtime_sources::publish_test_app_context(context_b.clone());
            assert!(Arc::ptr_eq(&published, &context_b), "B must win the process AppContext publication");

            // Existing formats require their committed pool metadata on restart.
            // Copy the complete internal trees, including erasure part data,
            // without editing disk IDs, cluster identity, epochs or pool topology.
            super::timeout(Duration::from_secs(10), async {
                while store_b.namespace_commits_pending_for_test() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("B startup namespace commits must drain before its snapshot");
            let snapshot_generation = store_b.scanner_namespace_mutation_generation();
            let pool_config = read_config_no_lock(store_b.clone(), "pool.bin")
                .await
                .expect("read B's actually committed pool metadata");
            let pool_identity = read_config_no_lock(store_b.clone(), "pool.bin.identity")
                .await
                .expect("read B's actually committed pool identity");
            let snapshot = internal_snapshot(root_b.path()).await;
            for (relative, contents) in &snapshot {
                let target = root_a.path().join(relative);
                match contents {
                    None => tokio::fs::create_dir_all(target).await.expect("copy internal directory"),
                    Some(bytes) => tokio::fs::write(target, bytes).await.expect("copy complete internal file"),
                }
            }
            assert_eq!(internal_snapshot(root_a.path()).await, snapshot, "A must receive the complete physical snapshot");
            assert_eq!(internal_snapshot(root_b.path()).await, snapshot, "B's source snapshot must remain unchanged");
            assert!(!store_b.namespace_commits_pending_for_test());
            assert_eq!(store_b.scanner_namespace_mutation_generation(), snapshot_generation);
            let store_a = build_store(root_a.path()).await;
            assert_eq!(
                read_config_no_lock(store_a.clone(), "pool.bin").await.expect("read A's restarted pool metadata"),
                pool_config,
                "A must load the same committed topology without a bootstrap rewrite"
            );
            assert_eq!(
                read_config_no_lock(store_a.clone(), "pool.bin.identity")
                    .await
                    .expect("read A's restarted pool identity"),
                pool_identity,
                "A must preserve the initialized cluster identity and epoch"
            );
            let slot_a = super::ServerContextSlot::new();
            slot_a.try_install(context(&store_a).await).expect("install captured instance A");
            let service = super::make_server_for_slot(slot_a);
            let super::LocalMutationTarget::Ready(captured_store) = service.local_mutation_target() else {
                panic!("slot A must capture a ready mutation target");
            };
            assert!(Arc::ptr_eq(&captured_store, &store_a));
            assert!(Arc::ptr_eq(
                &crate::runtime_sources::current_object_store_handle().expect("global store"),
                &store_b
            ));
            let disk_a = store_a.disk_map[&0][0].as_ref().expect("A disk zero").clone();
            let disk_b = store_b.disk_map[&0][0].as_ref().expect("B disk zero").clone();
            assert!(disk_a.is_local() && disk_b.is_local());
            assert!(!Arc::ptr_eq(&disk_a, &disk_b));
            let disk_id = disk_a.get_disk_id().await.expect("A disk ID").expect("formatted A disk");
            assert!(!disk_id.is_nil());
            assert_eq!(disk_b.get_disk_id().await.expect("B disk ID"), Some(disk_id));
            let global_disk = super::find_local_disk_by_ref(&disk_id.to_string())
                .await
                .expect("global UUID lookup must resolve B before the request");
            assert!(Arc::ptr_eq(&global_disk, &disk_b));

            // Recovery must use the same captured instance even when the
            // physical upload heads and disk UUIDs are deliberately identical.
            let source_bucket = "recovery-context-bucket";
            let source_object = "source-object";
            let source_path = format!(
                "{}/{}",
                rustfs_utils::crypto::hex(Sha256::digest(format!("{source_bucket}/{source_object}").as_bytes())),
                Uuid::new_v4()
            );
            let source_dir = Uuid::new_v4();
            let mut source_info = FileInfo::new(source_object, 2, 2);
            source_info.fresh = true;
            source_info.erasure.index = 1;
            source_info.erasure.distribution = vec![1, 2, 3, 4];
            source_info.data_dir = Some(source_dir);
            source_info.mod_time = Some(OffsetDateTime::now_utc());
            rustfs_utils::http::metadata_compat::insert_str(
                &mut source_info.metadata,
                "multipart-bucket",
                source_bucket.to_owned(),
            );
            rustfs_utils::http::metadata_compat::insert_str(
                &mut source_info.metadata,
                "multipart-object",
                source_object.to_owned(),
            );
            for (disk, root) in [(&disk_a, root_a.path()), (&disk_b, root_b.path())] {
                if let Err(error) = disk.make_volume(RUSTFS_META_MULTIPART_BUCKET).await {
                    assert!(matches!(error, DiskError::VolumeExists), "MPU volume: {error}");
                }
                disk.write_metadata(RUSTFS_META_MULTIPART_BUCKET, RUSTFS_META_MULTIPART_BUCKET, &source_path, source_info.clone())
                    .await.expect("real original source head");
                tokio::fs::create_dir_all(root.join("disk0").join(RUSTFS_META_MULTIPART_BUCKET).join(&source_path).join(source_dir.to_string()))
                    .await.expect("real source data directory");
            }
            let a_source_head = root_a.path().join("disk0").join(RUSTFS_META_MULTIPART_BUCKET).join(&source_path).join("xl.meta");
            let b_source_head = root_b.path().join("disk0").join(RUSTFS_META_MULTIPART_BUCKET).join(&source_path).join("xl.meta");
            let source_bytes = tokio::fs::read(&a_source_head).await.expect("A original head bytes");
            tokio::fs::write(&b_source_head, &source_bytes).await.expect("identical B original head bytes");
            let source_info = disk_a.read_version(
                RUSTFS_META_MULTIPART_BUCKET, RUSTFS_META_MULTIPART_BUCKET, &source_path, "", &ReadOptions::default(),
            ).await.expect("actual persisted source FI");
            let lineage = capture_source_condition(source_bucket, source_object, &source_path, &source_info, Uuid::new_v4())
                .expect("captured actual source lineage").lineage;
            let inspect = || MultipartSourceRequest {
                protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                path: source_path.clone(),
                operation: MultipartSourceOperation::Inspect { lineage: Some(lineage.clone()) },
            };
            let signed_recovery = |source: &MultipartSourceRequest| {
                let mut request = Request::new(RecoverMultipartSourceRequest {
                    disk: disk_id.to_string(), path: source.path.clone(), protocol_version: u32::from(source.protocol_version),
                    operation: rmp_serde::to_vec_named(&source.operation).expect("typed recovery operation").into(),
                });
                let body = rustfs_protos::canonical_recover_multipart_source_request_body(request.get_ref()).expect("recovery body");
                set_tonic_canonical_body_digest(&mut request, &body).expect("recovery digest");
                mark_v2_authenticated(&mut request);
                request
            };
            let inspected = service.recover_multipart_source(signed_recovery(&inspect())).await.expect("inspect captured A").into_inner();
            assert!(inspected.success, "captured A inspection must succeed: {:?}", inspected.error);
            let inspected: MultipartSourceResponse = rustfs_protos::decode_multipart_source_recovery_payload(&inspected.result).expect("A inspection");
            let MultipartSourceResponse::Inspected(inspected) = inspected else { panic!("expected A inspection") };
            let expected_a = inspected.snapshot.expect("A active source snapshot");
            let inspected_b = store_b.recover_local_multipart_source(&disk_id.to_string(), inspect()).await.expect("inspect B directly");
            let MultipartSourceResponse::Inspected(inspected_b) = inspected_b else { panic!("expected B inspection") };
            let expected_b = inspected_b.snapshot.expect("B active source snapshot");
            assert_eq!(expected_a.disk_id, expected_b.disk_id);
            assert_eq!(expected_a.head_sha256, expected_b.head_sha256);
            let a_source_before = internal_snapshot(root_a.path()).await;
            let b_source_before = internal_snapshot(root_b.path()).await;
            let mut new_generation = expected_a.generation;
            new_generation.epoch += 1;
            new_generation.nonce = Uuid::new_v4();
            let claim = |expected| MultipartSourceRequest {
                protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                path: source_path.clone(),
                operation: MultipartSourceOperation::Claim {
                    expected,
                    round: serde_json::from_value(serde_json::json!({
                        "lineage": lineage, "from_generation": expected_a.generation,
                        "old_attempt": Uuid::new_v4(), "generation": new_generation, "round": Uuid::new_v4()
                    })).expect("typed recovery round"),
                },
            };
            let claim_a = claim(expected_a.clone());
            let claimed = service.recover_multipart_source(signed_recovery(&claim_a)).await.expect("claim captured A").into_inner();
            assert!(claimed.success, "captured A claim must perform its real mutation: {:?}", claimed.error);
            let claimed: MultipartSourceResponse = rustfs_protos::decode_multipart_source_recovery_payload(&claimed.result).expect("native A claim proof");
            claimed.validate_wire().expect("native authenticated claim");
            claimed.validate_for(&claim_a).expect("claim belongs to A request");
            assert_ne!(internal_snapshot(root_a.path()).await, a_source_before, "A must actually persist its source claim");
            assert_eq!(internal_snapshot(root_b.path()).await, b_source_before, "B source must remain byte-for-byte unchanged");
            let claim_b = claim(expected_b);
            for not_ready in [
                super::make_server_for_context(None),
                super::make_server_for_slot(super::ServerContextSlot::with_instance_context(new_instance_ctx())),
            ] {
                let denied = not_ready.recover_multipart_source(signed_recovery(&claim_b)).await.expect("typed not-ready response").into_inner();
                assert!(!denied.success);
                assert_eq!(denied.error.expect("not-ready error").code, DiskError::DiskNotFound.to_u32());
                assert_eq!(internal_snapshot(root_b.path()).await, b_source_before, "not-ready listeners must never bind ambient B");
            }

            let topology_a = heal_topology_fingerprint(&store_a.instance_endpoints().expect("A layout")).expect("A identity");
            let topology_b = heal_topology_fingerprint(&store_b.instance_endpoints().expect("B layout")).expect("B identity");
            assert_ne!(topology_a, topology_b, "the captured and ambient layouts use different physical paths");
            let target_a = super::LocalMutationTarget::Ready(store_a.clone());
            let target_b = super::LocalMutationTarget::Ready(store_b.clone());
            for _ in 0..4 {
                assert!(Arc::ptr_eq(service.quota_store_for_topology(&target_a, &topology_a).expect("cached A"), &store_a));
            }
            assert_eq!(service.quota_topology_computations.load(std::sync::atomic::Ordering::Relaxed), 1,
                "repeated fanout requests for one captured instance must hash its topology only once");
            assert!(Arc::ptr_eq(service.quota_store_for_topology(&target_b, &topology_b).expect("replacement B"), &store_b));
            assert_eq!(service.quota_topology_computations.load(std::sync::atomic::Ordering::Relaxed), 2,
                "a different Arc with the same deployment identity must replace the cache entry");
            assert!(Arc::ptr_eq(service.quota_store_for_topology(&target_a, &topology_a).expect("return to A"), &store_a));
            assert_eq!(service.quota_topology_computations.load(std::sync::atomic::Ordering::Relaxed), 3,
                "the bounded single-entry cache must recompute after an instance switch");
            let fence_path = format!("tmp/quota-mutation-fences/{}", "d".repeat(64));
            let acquire = |topology: &str| {
                let mut request = Request::new(SnapshotLeaseRequest {
                    disk: disk_id.to_string(),
                    volume: RUSTFS_META_BUCKET.to_string(),
                    path: fence_path.clone(),
                    ttl_ms: 60_000,
                });
                let body = rustfs_protos::canonical_snapshot_lease_request_body(request.get_ref()).expect("acquire body");
                sign_quota_test_request(&mut request, &body, topology);
                request
            };
            assert_eq!(
                service.acquire_quota_mutation_fence(acquire(&topology_b)).await.expect_err("ambient layout must not authorize A").code(),
                tonic::Code::FailedPrecondition
            );
            let response = service.acquire_quota_mutation_fence(acquire(&topology_a)).await.expect("captured acquire").into_inner();
            assert!(response.success, "A must acquire its own token: {:?}", response.error);
            let token_a = crate::storage::storage_api::SnapshotLeaseToken::from_slice(&response.token).expect("A token");
            assert!(disk_b.renew_snapshot_lease(RUSTFS_META_BUCKET, &fence_path, token_a).await.is_err());
            let token_a = disk_a.renew_snapshot_lease(RUSTFS_META_BUCKET, &fence_path, token_a).await.expect("token belongs to A");
            let token_b = disk_b.acquire_snapshot_lease(RUSTFS_META_BUCKET, &fence_path).await.expect("independent B token");
            let release = |topology: &str| {
                let mut request = Request::new(SnapshotLeaseReleaseRequest {
                    disk: disk_id.to_string(),
                    volume: RUSTFS_META_BUCKET.to_string(),
                    path: fence_path.clone(),
                    token: vec![0; 16].into(),
                });
                let body = rustfs_protos::canonical_snapshot_lease_release_request_body(request.get_ref()).expect("release body");
                sign_quota_test_request(&mut request, &body, topology);
                request
            };
            assert_eq!(
                service.release_quota_mutation_fence(release(&topology_b)).await.expect_err("ambient layout must not revoke A").code(),
                tonic::Code::FailedPrecondition
            );
            let token_a = disk_a.renew_snapshot_lease(RUSTFS_META_BUCKET, &fence_path, token_a).await.expect("wrong layout did not revoke A");
            assert!(service.release_quota_mutation_fence(release(&topology_a)).await.expect("captured release").into_inner().success);
            assert!(disk_a.renew_snapshot_lease(RUSTFS_META_BUCKET, &fence_path, token_a).await.is_err());
            assert!(disk_b.renew_snapshot_lease(RUSTFS_META_BUCKET, &fence_path, token_b).await.is_ok(), "A release must leave ambient B untouched");

            let volume = "namespace-target-context";
            let object = "destination";
            let staging = "staged";
            let version = Uuid::new_v4();
            let new_body = Bytes::from_static(b"committed-through-captured-A");
            let new_fi = file_info(object, version, new_body.clone());
            let opts = ReadOptions { read_data: true, ..Default::default() };
            for (disk, old_body) in [
                (&disk_a, Bytes::from_static(b"old-body-A")),
                (&disk_b, Bytes::from_static(b"old-body-B")),
            ] {
                disk.make_volume(volume).await.expect("create destination volume");
                disk.write_metadata(volume, volume, object, file_info(object, version, old_body.clone()))
                    .await
                    .expect("write real old object metadata and inline body");
                disk.write_metadata(volume, volume, staging, new_fi.clone())
                    .await
                    .expect("stage identical valid metadata on both physical disks");
                let seeded = disk
                    .read_version(volume, volume, object, &version.to_string(), &opts)
                    .await
                    .expect("decode seeded inline object before invoking the handler");
                assert_eq!(seeded.data, Some(old_body), "the real reader must return the seeded body");
            }
            let a_meta = disk_a.path().join(volume).join(object).join("xl.meta");
            let b_meta = disk_b.path().join(volume).join(object).join("xl.meta");
            let a_staging = disk_a.path().join(volume).join(staging).join("xl.meta");
            let b_staging = disk_b.path().join(volume).join(staging).join("xl.meta");
            let a_before = tokio::fs::read(&a_meta).await.expect("A old metadata bytes");
            let b_before = tokio::fs::read(&b_meta).await.expect("B old metadata bytes");
            let b_staging_before = tokio::fs::read(&b_staging).await.expect("B staged metadata bytes");
            assert!(tokio::fs::try_exists(&a_staging).await.expect("A staging exists"));
            assert_ne!(a_before, b_before, "the old on-disk bodies must distinguish A from B");
            super::timeout(Duration::from_secs(10), async {
                while store_a.namespace_commits_pending_for_test()
                    || store_b.namespace_commits_pending_for_test()
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("startup namespace commits must drain before measuring the handler");
            let generation_before = (
                store_a.scanner_namespace_mutation_generation(),
                store_b.scanner_namespace_mutation_generation(),
            );

            let mut request = Request::new(RenameDataRequest {
                bucket_incarnation_id: Default::default(),
                disk: disk_id.to_string(),
                src_volume: volume.to_string(),
                src_path: staging.to_string(),
                dst_volume: volume.to_string(),
                dst_path: object.to_string(),
                file_info: serde_json::to_string(&new_fi).expect("encode real FileInfo"),
                file_info_bin: Vec::new().into(),
                scanner_publication_lease_token: Vec::new().into(),
            });
            let body = rustfs_protos::canonical_rename_data_request_body(request.get_ref()).expect("canonical rename body");
            set_tonic_canonical_body_digest(&mut request, &body).expect("body-bound handler request");
            mark_v2_authenticated(&mut request);
            let response = super::timeout(Duration::from_secs(10), service.rename_data(request))
                .await
                .expect("real rename handler must finish within ten seconds")
                .expect("rename handler response")
                .into_inner();
            assert!(response.success, "the valid staged rename must execute: {:?}", response.error);

            let a_after = disk_a
                .read_version(volume, volume, object, &version.to_string(), &opts)
                .await
                .expect("read A's physical object after rename");
            let b_after = disk_b
                .read_version(volume, volume, object, &version.to_string(), &opts)
                .await
                .expect("read B's physical object after rename");
            let a_bytes_after = tokio::fs::read(&a_meta).await.expect("A metadata after rename");
            let b_bytes_after = tokio::fs::read(&b_meta).await.expect("B metadata after rename");
            let b_staging_after = tokio::fs::read(&b_staging).await.ok();
            let generation_after = (
                store_a.scanner_namespace_mutation_generation(),
                store_b.scanner_namespace_mutation_generation(),
            );
            let pending_after = (
                store_a.namespace_commits_pending_for_test(),
                store_b.namespace_commits_pending_for_test(),
            );
            for disk in store_a.disk_map.values().chain(store_b.disk_map.values()).flatten().flatten() {
                disk.close().await.expect("close real fixture disk before assertions and directory cleanup");
            }
            assert_eq!(
                a_after.data,
                Some(new_body),
                "RenameData must commit to captured A, even when global B owns the same UUID; B body={:?}, generations={generation_before:?}->{generation_after:?}, pending={pending_after:?}",
                b_after.data
            );
            assert_ne!(a_bytes_after, a_before, "A metadata must actually be replaced");
            assert_eq!(b_after.data, Some(Bytes::from_static(b"old-body-B")), "B body must remain unchanged");
            assert_eq!(b_bytes_after, b_before, "B metadata must remain byte-for-byte unchanged");
            assert_eq!(b_staging_after, Some(b_staging_before), "B staging must not be consumed");
            assert_eq!(pending_after, (false, false), "both stores must reach a stable terminal state");
        })
        .await
        .expect("two-instance handler fixture must finish within ninety seconds");
    }

    #[tokio::test]
    async fn test_make_volumes_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(MakeVolumesRequest {
            disk: "invalid-disk-path".to_string(),
            volumes: vec!["volume1".to_string(), "volume2".to_string()],
        });

        let response = service.make_volumes(request).await;
        assert!(response.is_ok());

        let make_response = response.unwrap().into_inner();
        assert!(!make_response.success);
        assert!(make_response.error.is_some());
    }

    #[tokio::test]
    async fn test_make_volume_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(MakeVolumeRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
        });

        let response = service.make_volume(request).await;
        assert!(response.is_ok());

        let make_response = response.unwrap().into_inner();
        assert!(!make_response.success);
        assert!(make_response.error.is_some());
    }

    #[tokio::test]
    async fn test_list_volumes_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(ListVolumesRequest {
            disk: "invalid-disk-path".to_string(),
        });

        let response = service.list_volumes(request).await;
        assert!(response.is_ok());

        let list_response = response.unwrap().into_inner();
        assert!(!list_response.success);
        assert!(list_response.error.is_some());
        assert!(list_response.volume_infos.is_empty());
    }

    #[tokio::test]
    async fn test_stat_volume_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(StatVolumeRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
        });

        let response = service.stat_volume(request).await;
        assert!(response.is_ok());

        let stat_response = response.unwrap().into_inner();
        assert!(!stat_response.success);
        assert!(stat_response.error.is_some());
        assert!(stat_response.volume_info.is_empty());
    }

    #[tokio::test]
    async fn test_delete_paths_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(DeletePathsRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            paths: vec!["path1".to_string(), "path2".to_string()],
        });

        let response = service.delete_paths(request).await;
        assert!(response.is_ok());

        let delete_response = response.unwrap().into_inner();
        assert!(!delete_response.success);
        assert!(delete_response.error.is_some());
    }

    #[tokio::test]
    async fn test_update_metadata_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(UpdateMetadataRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            file_info: "{}".to_string(),
            opts: "{}".to_string(),
            file_info_bin: Vec::new().into(),
            opts_bin: Vec::new().into(),
        });

        let response = service.update_metadata(request).await;
        assert!(response.is_ok());

        let update_response = response.unwrap().into_inner();
        assert!(!update_response.success);
        assert!(update_response.error.is_some());
    }

    #[tokio::test]
    async fn test_update_metadata_invalid_file_info() {
        let service = create_test_node_service();

        let request = Request::new(UpdateMetadataRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            file_info: "invalid json".to_string(),
            opts: "{}".to_string(),
            file_info_bin: Vec::new().into(),
            opts_bin: Vec::new().into(),
        });

        let response = service.update_metadata(request).await;
        assert!(response.is_ok());

        let update_response = response.unwrap().into_inner();
        assert!(!update_response.success);
        assert!(update_response.error.is_some());
    }

    #[tokio::test]
    async fn test_update_metadata_invalid_opts() {
        let service = create_test_node_service();

        let request = Request::new(UpdateMetadataRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            file_info: "{}".to_string(),
            opts: "invalid json".to_string(),
            file_info_bin: Vec::new().into(),
            opts_bin: Vec::new().into(),
        });

        let response = service.update_metadata(request).await;
        assert!(response.is_ok());

        let update_response = response.unwrap().into_inner();
        assert!(!update_response.success);
        assert!(update_response.error.is_some());
    }

    #[tokio::test]
    async fn test_write_metadata_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(WriteMetadataRequest {
            bucket_incarnation_id: Default::default(),
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            file_info: "{}".to_string(),
            file_info_bin: Vec::new().into(),
        });

        let response = service.write_metadata(request).await;
        assert!(response.is_ok());

        let write_response = response.unwrap().into_inner();
        assert!(!write_response.success);
        assert!(write_response.error.is_some());
    }

    #[tokio::test]
    async fn test_write_metadata_invalid_file_info() {
        let service = create_test_node_service();

        let request = Request::new(WriteMetadataRequest {
            bucket_incarnation_id: Default::default(),
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            file_info: "invalid json".to_string(),
            file_info_bin: Vec::new().into(),
        });

        let response = service.write_metadata(request).await;
        assert!(response.is_ok());

        let write_response = response.unwrap().into_inner();
        assert!(!write_response.success);
        assert!(write_response.error.is_some());
    }

    #[tokio::test]
    async fn test_read_version_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(ReadVersionRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            version_id: "version1".to_string(),
            opts: "{}".to_string(),
            opts_bin: Vec::new().into(),
        });

        let response = service.read_version(request).await;
        assert!(response.is_ok());

        let read_response = response.unwrap().into_inner();
        assert!(!read_response.success);
        assert!(read_response.error.is_some());
        assert!(read_response.file_info.is_empty());
    }

    #[tokio::test]
    async fn test_read_version_invalid_opts() {
        let service = create_test_node_service();

        let request = Request::new(ReadVersionRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            version_id: "version1".to_string(),
            opts: "invalid json".to_string(),
            opts_bin: Vec::new().into(),
        });

        let response = service.read_version(request).await;
        assert!(response.is_ok());

        let read_response = response.unwrap().into_inner();
        assert!(!read_response.success);
        assert!(read_response.error.is_some());
    }

    #[tokio::test]
    async fn test_read_xl_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(ReadXlRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            read_data: true,
        });

        let response = service.read_xl(request).await;
        assert!(response.is_ok());

        let read_response = response.unwrap().into_inner();
        assert!(!read_response.success);
        assert!(read_response.error.is_some());
        assert!(read_response.raw_file_info.is_empty());
    }

    #[tokio::test]
    async fn failed_overwrite_receipt_cannot_cross_the_legacy_delete_rpc_boundary() {
        use crate::storage::storage_api::ecstore_disk::DeleteOptions;
        let service = create_test_node_service();
        for registration in [false, true] {
            let options = DeleteOptions {
                undo_write: true,
                old_data_dir: Some(Uuid::new_v4()),
                original_overwrite: registration
                    .then_some(crate::storage::storage_api::ecstore_disk::OriginalOverwriteUndo::RecordAbort),
                ..Default::default()
            };
            let mut request = Request::new(DeleteVersionRequest {
                volume: "bucket".into(),
                path: "object".into(),
                opts: serde_json::to_string(&options).expect("encode options"),
                file_info: serde_json::to_string(&rustfs_filemeta::FileInfo::default()).expect("encode generation"),
                ..Default::default()
            });
            let body = rustfs_protos::canonical_delete_version_request_body(request.get_ref()).expect("canonical undo");
            set_tonic_canonical_body_digest(&mut request, &body).expect("sign undo");
            mark_v2_authenticated(&mut request);
            let response = if registration {
                service.delete_version(request).await
            } else {
                service.undo_failed_overwrite(request).await
            };
            assert_eq!(
                response.expect_err("method and operation do not agree").code(),
                tonic::Code::InvalidArgument
            );
        }
    }

    #[tokio::test]
    async fn retired_marker_rpc_rejects_missing_or_combined_conditions() {
        use crate::storage::storage_api::ecstore_disk::DeleteOptions;
        use rustfs_filemeta::{FileInfo, MetaDeleteMarker};
        let service = create_test_node_service();
        let mut marker = FileInfo {
            deleted: true,
            version_id: Some(Uuid::new_v4()),
            mod_time: Some(time::OffsetDateTime::now_utc()),
            ..Default::default()
        };
        marker.set_delete_marker_incarnation(Uuid::new_v4());
        for opts in [
            DeleteOptions::default(),
            DeleteOptions {
                undo_write: true,
                expected_delete_marker: Some(MetaDeleteMarker::from(marker)),
                ..Default::default()
            },
        ] {
            let mut request = Request::new(DeleteVersionRequest {
                disk: "invalid-disk-path".into(),
                volume: "bucket".into(),
                path: "marker.bin".into(),
                file_info: serde_json::to_string(&FileInfo::default()).unwrap(),
                opts: serde_json::to_string(&opts).unwrap(),
                ..Default::default()
            });
            let body = rustfs_protos::canonical_delete_version_request_body(request.get_ref()).unwrap();
            set_tonic_canonical_body_digest(&mut request, &body).unwrap();
            mark_v2_authenticated(&mut request);
            let error = service
                .delete_retired_marker(request)
                .await
                .expect_err("invalid conditional request must be rejected before disk lookup");
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
        }
    }

    #[tokio::test]
    async fn retired_marker_rpc_binds_bucket_incarnation() {
        use crate::storage::storage_api::ecstore_disk::DeleteOptions;
        use rustfs_filemeta::{FileInfo, MetaDeleteMarker};

        let service = create_test_node_service();
        let mut marker = FileInfo {
            deleted: true,
            version_id: Some(Uuid::new_v4()),
            mod_time: Some(time::OffsetDateTime::now_utc()),
            ..Default::default()
        };
        marker.set_delete_marker_incarnation(Uuid::new_v4());
        let message = DeleteVersionRequest {
            bucket_incarnation_id: vec![1; 16].into(),
            volume: "bucket".into(),
            path: "marker.bin".into(),
            file_info: serde_json::to_string(&FileInfo::default()).expect("file info"),
            opts: serde_json::to_string(&DeleteOptions {
                expected_delete_marker: Some(MetaDeleteMarker::from(marker)),
                ..Default::default()
            })
            .expect("marker precondition"),
            ..Default::default()
        };
        for (identity, digest_identity, expected) in [
            (vec![1; 16], None, tonic::Code::PermissionDenied),
            (vec![0; 16], Some(vec![0; 16]), tonic::Code::InvalidArgument),
            (vec![1; 15], Some(vec![1; 15]), tonic::Code::InvalidArgument),
            (vec![2; 16], Some(vec![1; 16]), tonic::Code::PermissionDenied),
            (Vec::new(), Some(vec![1; 16]), tonic::Code::InvalidArgument),
            (Vec::new(), Some(Vec::new()), tonic::Code::InvalidArgument),
            (vec![1; 16], Some(vec![1; 16]), tonic::Code::FailedPrecondition),
        ] {
            let mut request = Request::new(message.clone());
            if let Some(digest_identity) = digest_identity {
                request.get_mut().bucket_incarnation_id = digest_identity.into();
                let body = rustfs_protos::canonical_delete_version_request_body(request.get_ref()).expect("canonical body");
                set_tonic_canonical_body_digest(&mut request, &body).expect("body digest");
            }
            // Removing the wire field models a peer predating incarnation support:
            // its canonical body must reject the new sender's signed identity.
            request.get_mut().bucket_incarnation_id = identity.into();
            mark_v2_authenticated(&mut request);
            assert_eq!(
                service
                    .delete_retired_marker(request)
                    .await
                    .expect_err("incarnation and marker checks must precede disk mutation")
                    .code(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn test_delete_version_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(DeleteVersionRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            file_info: "{}".to_string(),
            force_del_marker: false,
            opts: "{}".to_string(),
            ..Default::default()
        });

        let response = service.delete_version(request).await;
        assert!(response.is_ok());

        let delete_response = response.unwrap().into_inner();
        assert!(!delete_response.success);
        assert!(delete_response.error.is_some());
    }

    #[tokio::test]
    async fn test_delete_version_invalid_file_info() {
        let service = create_test_node_service();

        let request = Request::new(DeleteVersionRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            file_info: "invalid json".to_string(),
            force_del_marker: false,
            opts: "{}".to_string(),
            ..Default::default()
        });

        let response = service.delete_version(request).await;
        assert!(response.is_ok());

        let delete_response = response.unwrap().into_inner();
        assert!(!delete_response.success);
        assert!(delete_response.error.is_some());
    }

    #[tokio::test]
    async fn test_delete_version_invalid_opts() {
        let service = create_test_node_service();

        let request = Request::new(DeleteVersionRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            path: "test-path".to_string(),
            file_info: "{}".to_string(),
            force_del_marker: false,
            opts: "invalid json".to_string(),
            ..Default::default()
        });

        let response = service.delete_version(request).await;
        assert!(response.is_ok());

        let delete_response = response.unwrap().into_inner();
        assert!(!delete_response.success);
        assert!(delete_response.error.is_some());
    }

    #[tokio::test]
    async fn test_delete_versions_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(DeleteVersionsRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            versions: vec!["{}".to_string()],
            opts: "{}".to_string(),
            ..Default::default()
        });

        let response = service.delete_versions(request).await;
        assert!(response.is_ok());

        let delete_response = response.unwrap().into_inner();
        assert!(!delete_response.success);
        assert!(delete_response.error.is_some());
    }

    #[tokio::test]
    async fn test_delete_versions_invalid_versions() {
        let service = create_test_node_service();

        let request = Request::new(DeleteVersionsRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            versions: vec!["invalid json".to_string()],
            opts: "{}".to_string(),
            ..Default::default()
        });

        let response = service.delete_versions(request).await;
        assert!(response.is_ok());

        let delete_response = response.unwrap().into_inner();
        assert!(!delete_response.success);
        assert!(delete_response.error.is_some());
    }

    #[tokio::test]
    async fn test_delete_versions_invalid_opts() {
        let service = create_test_node_service();

        let request = Request::new(DeleteVersionsRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            versions: vec!["{}".to_string()],
            opts: "invalid json".to_string(),
            ..Default::default()
        });

        let response = service.delete_versions(request).await;
        assert!(response.is_ok());

        let delete_response = response.unwrap().into_inner();
        assert!(!delete_response.success);
        assert!(delete_response.error.is_some());
    }

    #[tokio::test]
    async fn test_read_multiple_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(ReadMultipleRequest {
            disk: "invalid-disk-path".to_string(),
            read_multiple_req: "{}".to_string(),
            read_multiple_req_bin: Vec::new().into(),
        });

        let response = service.read_multiple(request).await;
        assert!(response.is_ok());

        let read_response = response.unwrap().into_inner();
        assert!(!read_response.success);
        assert!(read_response.error.is_some());
        assert!(read_response.read_multiple_resps.is_empty());
    }

    #[tokio::test]
    async fn test_read_multiple_invalid_request() {
        let service = create_test_node_service();

        let request = Request::new(ReadMultipleRequest {
            disk: "invalid-disk-path".to_string(),
            read_multiple_req: "invalid json".to_string(),
            read_multiple_req_bin: Vec::new().into(),
        });

        let response = service.read_multiple(request).await;
        assert!(response.is_ok());

        let read_response = response.unwrap().into_inner();
        assert!(!read_response.success);
        assert!(read_response.error.is_some());
    }

    #[tokio::test]
    async fn test_delete_volume_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(DeleteVolumeRequest {
            disk: "invalid-disk-path".to_string(),
            volume: "test-volume".to_string(),
            force: false,
        });

        let response = service.delete_volume(request).await;
        assert!(response.is_ok());

        let delete_response = response.unwrap().into_inner();
        assert!(!delete_response.success);
        assert!(delete_response.error.is_some());
    }

    const INVALID_DELETE_VOLUMES: &[&str] = &[
        ".rustfs.sys",
        ".minio.sys",
        ".rustfs.sys/tmp",
        "./.rustfs.sys",
        "bucket/../.minio.sys",
        "bucket/child",
        r"bucket\child",
        ".RUSTFS.SYS",
        "./.rustfs.sys/multipart",
        ".rustfs.sys/multipart/",
        "ab",
    ];

    #[tokio::test]
    async fn test_delete_volume_rejects_reserved_and_invalid_names() {
        let service = create_test_node_service();

        for volume in INVALID_DELETE_VOLUMES.iter().copied().chain([".rustfs.sys/multipart"]) {
            let request = Request::new(DeleteVolumeRequest {
                disk: "invalid-disk-path".to_string(),
                volume: volume.to_string(),
                force: true,
            });
            let response = service
                .delete_volume(request)
                .await
                .expect("delete_volume RPC returns a response")
                .into_inner();
            assert!(!response.success, "delete_volume must reject {volume}");
            assert!(
                response
                    .error
                    .expect("rejection carries a disk error")
                    .error_info
                    .contains("Invalid arguments specified"),
                "delete_volume must reject {volume} before disk lookup"
            );
        }
    }

    #[tokio::test]
    async fn test_delete_paths_rejects_control_volumes_but_allows_multipart_staging() {
        let service = create_test_node_service();

        for &volume in INVALID_DELETE_VOLUMES {
            let request = Request::new(DeletePathsRequest {
                disk: "invalid-disk-path".to_string(),
                volume: volume.to_string(),
                paths: vec!["format.json".to_string()],
            });
            let response = service
                .delete_paths(request)
                .await
                .expect("delete_paths RPC returns a response")
                .into_inner();
            assert!(!response.success, "delete_paths must reject {volume}");
            assert!(
                response
                    .error
                    .expect("rejection carries a disk error")
                    .error_info
                    .contains("Invalid arguments specified"),
                "delete_paths must reject {volume} before disk lookup"
            );
        }

        let request = Request::new(DeletePathsRequest {
            disk: "invalid-disk-path".to_string(),
            volume: ".rustfs.sys/multipart".to_string(),
            paths: vec!["upload/xl.meta".to_string()],
        });
        let response = service
            .delete_paths(request)
            .await
            .expect("delete_paths RPC returns a response")
            .into_inner();
        assert!(!response.success, "invalid disk still fails after validation");
        assert!(
            response
                .error
                .expect("disk lookup error")
                .error_info
                .contains("cannot find disk"),
            "multipart staging volume passes volume validation and reaches disk lookup"
        );
    }

    #[tokio::test]
    async fn test_disk_info_invalid_disk() {
        let service = create_test_node_service();

        let request = Request::new(DiskInfoRequest {
            disk: "invalid-disk-path".to_string(),
            opts: "{}".to_string(),
        });

        let response = service.disk_info(request).await;
        assert!(response.is_ok());

        let info_response = response.unwrap().into_inner();
        assert!(!info_response.success);
        assert!(info_response.error.is_some());
        assert!(info_response.disk_info.is_empty());
    }

    #[tokio::test]
    async fn test_disk_info_invalid_opts() {
        let service = create_test_node_service();

        let request = Request::new(DiskInfoRequest {
            disk: "invalid-disk-path".to_string(),
            opts: "invalid json".to_string(),
        });

        let response = service.disk_info(request).await;
        assert!(response.is_ok());

        let info_response = response.unwrap().into_inner();
        assert!(!info_response.success);
        assert!(info_response.error.is_some());
    }

    #[tokio::test]
    async fn test_lock_invalid_args() {
        let service = create_test_node_service();

        let request = Request::new(GenerallyLockRequest {
            args: "invalid json".to_string(),
        });

        let response = service.lock(request).await;
        assert!(response.is_ok());

        let lock_response = response.unwrap().into_inner();
        assert!(!lock_response.success);
        assert!(lock_response.error_info.is_some());
    }

    #[tokio::test]
    async fn test_un_lock_invalid_args() {
        let service = create_test_node_service();

        let request = Request::new(GenerallyLockRequest {
            args: "invalid json".to_string(),
        });

        let response = service.un_lock(request).await;
        assert!(response.is_ok());

        let unlock_response = response.unwrap().into_inner();
        assert!(!unlock_response.success);
        assert!(unlock_response.error_info.is_some());
    }

    #[tokio::test]
    async fn test_force_un_lock_invalid_args() {
        let service = create_test_node_service();

        let request = Request::new(GenerallyLockRequest {
            args: "invalid json".to_string(),
        });

        let response = service.force_un_lock(request).await;
        assert!(response.is_ok());

        let force_unlock_response = response.unwrap().into_inner();
        assert!(!force_unlock_response.success);
        assert!(force_unlock_response.error_info.is_some());
    }

    #[tokio::test]
    async fn test_refresh_invalid_args() {
        let service = create_test_node_service();

        let request = Request::new(GenerallyLockRequest {
            args: "invalid json".to_string(),
        });

        let response = service.refresh(request).await;
        assert!(response.is_ok());

        let refresh_response = response.unwrap().into_inner();
        assert!(!refresh_response.success);
        assert!(refresh_response.error_info.is_some());
    }

    #[tokio::test]
    async fn lock_rolling_unsigned_v2_remains_compatible_for_unknown_peer() {
        let service = create_test_node_service();
        let unsigned_request = || {
            let mut request = Request::new(GenerallyLockRequest {
                args: "invalid json".to_string(),
            });
            request
                .metadata_mut()
                .insert("x-rustfs-rpc-auth-version", "2".parse().expect("valid metadata value"));
            request
                .metadata_mut()
                .insert("x-rustfs-content-sha256", "UNSIGNED-PAYLOAD".parse().expect("valid metadata value"));
            request
        };

        let lock = service
            .lock(unsigned_request())
            .await
            .expect("unsigned lock must pass the rolling body gate");
        assert!(!lock.into_inner().success, "invalid test lock args should fail in the lock handler");
        let unlock = service
            .un_lock(unsigned_request())
            .await
            .expect("unsigned unlock must pass the rolling body gate");
        assert!(!unlock.into_inner().success, "invalid test unlock args should fail in the unlock handler");
    }

    /// Premise guard for the no-object-layer RPC tests (backlog#1830): they
    /// assert the error surface returned while the global object layer is
    /// absent. Under nextest — the authoritative runner — every test owns its
    /// process, so the premise always holds and the assertion always runs.
    /// Under the documented shared-process `cargo test` fallback a sibling test
    /// may have initialized the store first; the premise is then unattainable,
    /// so the test skips instead of asserting against a scenario it does not
    /// describe.
    fn no_object_layer_premise_holds() -> bool {
        if crate::runtime_sources::current_object_store_handle().is_some() {
            eprintln!("skipping no-object-layer assertion: a sibling test already initialized the global object layer");
            return false;
        }
        true
    }

    #[tokio::test]
    async fn test_local_storage_info() {
        if !no_object_layer_premise_holds() {
            return;
        }
        let service = create_test_node_service();

        let request = Request::new(LocalStorageInfoRequest { metrics: false });

        let response = service.local_storage_info(request).await;
        assert!(response.is_ok());

        let info_response = response.unwrap().into_inner();
        // Should fail because object layer is not initialized in test
        assert!(!info_response.success);
        assert!(info_response.error_info.is_some());
    }

    #[tokio::test]
    async fn test_server_info() {
        let service = create_test_node_service();

        let request = Request::new(ServerInfoRequest::default());

        let response = service.server_info(request).await;
        assert!(response.is_ok());

        let info_response = response.unwrap().into_inner();
        assert!(info_response.success);
        assert!(!info_response.server_properties.is_empty());
    }

    #[tokio::test]
    async fn test_get_cpus() {
        let service = create_test_node_service();

        let request = Request::new(GetCpusRequest {});

        let response = service.get_cpus(request).await;
        assert!(response.is_ok());

        let cpus_response = response.unwrap().into_inner();
        assert!(cpus_response.success);
        assert!(!cpus_response.cpus.is_empty());
    }

    #[tokio::test]
    async fn test_get_net_info() {
        let service = create_test_node_service();

        let request = Request::new(GetNetInfoRequest {});

        let response = service.get_net_info(request).await;
        assert!(response.is_ok());

        let net_response = response.unwrap().into_inner();
        assert!(net_response.success);
        assert!(!net_response.net_info.is_empty());
    }

    #[tokio::test]
    async fn test_get_partitions() {
        let service = create_test_node_service();

        let request = Request::new(GetPartitionsRequest {});

        let response = service.get_partitions(request).await;
        assert!(response.is_ok());

        let partitions_response = response.unwrap().into_inner();
        assert!(partitions_response.success);
        assert!(!partitions_response.partitions.is_empty());
    }

    #[tokio::test]
    async fn test_get_os_info() {
        let service = create_test_node_service();

        let request = Request::new(GetOsInfoRequest {});

        let response = service.get_os_info(request).await;
        assert!(response.is_ok());

        let os_response = response.unwrap().into_inner();
        assert!(os_response.success);
        assert!(!os_response.os_info.is_empty());
    }

    #[tokio::test]
    async fn test_get_se_linux_info() {
        let service = create_test_node_service();

        let request = Request::new(GetSeLinuxInfoRequest {});

        let response = service.get_se_linux_info(request).await;
        assert!(response.is_ok());

        let selinux_response = response.unwrap().into_inner();
        assert!(selinux_response.success);
        assert!(!selinux_response.sys_services.is_empty());
    }

    #[tokio::test]
    async fn test_get_sys_config() {
        let service = create_test_node_service();

        let request = Request::new(GetSysConfigRequest {});

        let response = service.get_sys_config(request).await;
        assert!(response.is_ok());

        let config_response = response.unwrap().into_inner();
        assert!(config_response.success);
        assert!(!config_response.sys_config.is_empty());
    }

    #[tokio::test]
    async fn test_get_sys_errors() {
        let service = create_test_node_service();

        let request = Request::new(GetSysErrorsRequest {});

        let response = service.get_sys_errors(request).await;
        assert!(response.is_ok());

        let errors_response = response.unwrap().into_inner();
        assert!(errors_response.success);
        assert!(!errors_response.sys_errors.is_empty());
    }

    #[tokio::test]
    async fn test_get_mem_info() {
        let service = create_test_node_service();

        let request = Request::new(GetMemInfoRequest {});

        let response = service.get_mem_info(request).await;
        assert!(response.is_ok());

        let mem_response = response.unwrap().into_inner();
        assert!(mem_response.success);
        assert!(!mem_response.mem_info.is_empty());
    }

    #[tokio::test]
    async fn test_get_proc_info() {
        let service = create_test_node_service();

        let request = Request::new(GetProcInfoRequest {});

        let response = service.get_proc_info(request).await;
        assert!(response.is_ok());

        let proc_response = response.unwrap().into_inner();
        assert!(proc_response.success);
        assert!(!proc_response.proc_info.is_empty());
    }

    #[tokio::test]
    async fn test_get_proc_info_round_trip() {
        let service = create_test_node_service();
        let response = service
            .get_proc_info(Request::new(GetProcInfoRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(response.success);
        let mut de = rmp_serde::Deserializer::new(std::io::Cursor::new(response.proc_info));
        let _: rustfs_madmin::health::ProcInfo = serde::Deserialize::deserialize(&mut de).expect("ProcInfo round-trip failed");
    }

    #[tokio::test]
    async fn test_get_mem_info_round_trip() {
        let service = create_test_node_service();
        let response = service
            .get_mem_info(Request::new(GetMemInfoRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(response.success);
        let mut de = rmp_serde::Deserializer::new(std::io::Cursor::new(response.mem_info));
        let _: rustfs_madmin::health::MemInfo = serde::Deserialize::deserialize(&mut de).expect("MemInfo round-trip failed");
    }

    #[tokio::test]
    async fn test_get_sys_errors_round_trip() {
        let service = create_test_node_service();
        let response = service
            .get_sys_errors(Request::new(GetSysErrorsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(response.success);
        let mut de = rmp_serde::Deserializer::new(std::io::Cursor::new(response.sys_errors));
        let _: rustfs_madmin::health::SysErrors = serde::Deserialize::deserialize(&mut de).expect("SysErrors round-trip failed");
    }

    #[tokio::test]
    async fn test_get_sys_config_round_trip() {
        let service = create_test_node_service();
        let response = service
            .get_sys_config(Request::new(GetSysConfigRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(response.success);
        let mut de = rmp_serde::Deserializer::new(std::io::Cursor::new(response.sys_config));
        let _: rustfs_madmin::health::SysConfig = serde::Deserialize::deserialize(&mut de).expect("SysConfig round-trip failed");
    }

    #[tokio::test]
    async fn test_get_se_linux_info_round_trip() {
        let service = create_test_node_service();
        let response = service
            .get_se_linux_info(Request::new(GetSeLinuxInfoRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(response.success);
        let mut de = rmp_serde::Deserializer::new(std::io::Cursor::new(response.sys_services));
        let _: rustfs_madmin::health::SysServices =
            serde::Deserialize::deserialize(&mut de).expect("SysServices round-trip failed");
    }

    #[tokio::test]
    async fn test_get_os_info_round_trip() {
        let service = create_test_node_service();
        let response = service
            .get_os_info(Request::new(GetOsInfoRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(response.success);
        let mut de = rmp_serde::Deserializer::new(std::io::Cursor::new(response.os_info));
        let _: rustfs_madmin::health::OsInfo = serde::Deserialize::deserialize(&mut de).expect("OsInfo round-trip failed");
    }

    #[tokio::test]
    async fn test_get_partitions_round_trip() {
        let service = create_test_node_service();
        let response = service
            .get_partitions(Request::new(GetPartitionsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(response.success);
        let mut de = rmp_serde::Deserializer::new(std::io::Cursor::new(response.partitions));
        let _: rustfs_madmin::health::Partitions =
            serde::Deserialize::deserialize(&mut de).expect("Partitions round-trip failed");
    }

    #[tokio::test]
    async fn test_get_net_info_round_trip() {
        let service = create_test_node_service();
        let response = service
            .get_net_info(Request::new(GetNetInfoRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(response.success);
        let mut de = rmp_serde::Deserializer::new(std::io::Cursor::new(response.net_info));
        let _: rustfs_madmin::net::NetInfo = serde::Deserialize::deserialize(&mut de).expect("NetInfo round-trip failed");
    }

    #[tokio::test]
    async fn test_get_cpus_round_trip() {
        let service = create_test_node_service();
        let response = service.get_cpus(Request::new(GetCpusRequest {})).await.unwrap().into_inner();
        assert!(response.success);
        let mut de = rmp_serde::Deserializer::new(std::io::Cursor::new(response.cpus));
        let _: rustfs_madmin::health::Cpus = serde::Deserialize::deserialize(&mut de).expect("Cpus round-trip failed");
    }

    #[tokio::test]
    async fn test_server_info_round_trip() {
        let service = create_test_node_service();
        let response = service
            .server_info(Request::new(ServerInfoRequest::default()))
            .await
            .unwrap()
            .into_inner();
        assert!(response.success);
        let mut de = rmp_serde::Deserializer::new(std::io::Cursor::new(response.server_properties));
        let _: rustfs_madmin::ServerProperties =
            serde::Deserialize::deserialize(&mut de).expect("ServerProperties round-trip failed");
    }

    #[tokio::test]
    async fn cluster_scanner_rpc_returns_compact_node_sample() {
        let service = create_test_node_service();
        let request = GetMetricsRequest {
            metric_type: rmp_serde::to_vec(&MetricType::SCANNER_SUMMARY)
                .expect("encode scanner selector")
                .into(),
            opts: rmp_serde::to_vec(&CollectMetricsOpts::default())
                .expect("encode empty filters")
                .into(),
        };
        let response = service
            .get_metrics(Request::new(request))
            .await
            .expect("GetMetrics")
            .into_inner();
        assert!(response.success);
        let sample: rustfs_madmin::metrics::RealtimeMetrics =
            rmp_serde::from_slice(&response.realtime_metrics).expect("named reply");
        assert!(sample.scanner_node.is_some());
        assert!(
            sample.aggregated.scanner.is_none(),
            "peer probe excludes the full scanner report and paths"
        );
    }

    #[tokio::test]
    async fn test_get_metrics_round_trip() {
        let service = create_test_node_service();
        let metric_type = MetricType::DISK;
        let opts = CollectMetricsOpts::default();
        let metric_type_bytes = rmp_serde::to_vec(&metric_type).unwrap();
        let opts_bytes = rmp_serde::to_vec(&opts).unwrap();
        let response = service
            .get_metrics(Request::new(GetMetricsRequest {
                metric_type: Bytes::from(metric_type_bytes),
                opts: Bytes::from(opts_bytes),
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(response.success);
        let mut de = rmp_serde::Deserializer::new(std::io::Cursor::new(response.realtime_metrics));
        let _: rustfs_madmin::metrics::RealtimeMetrics =
            serde::Deserialize::deserialize(&mut de).expect("RealtimeMetrics round-trip failed");
    }

    #[tokio::test]
    async fn test_reload_pool_meta() {
        if !no_object_layer_premise_holds() {
            return;
        }
        let service = create_test_node_service();

        let request = Request::new(ReloadPoolMetaRequest {});

        let response = service.reload_pool_meta(request).await;
        assert!(response.is_ok());

        let reload_response = response.unwrap().into_inner();
        // Should fail because object layer is not initialized in test
        assert!(!reload_response.success);
        assert!(reload_response.error_info.is_some());
    }

    #[tokio::test]
    async fn test_stop_rebalance() {
        if !no_object_layer_premise_holds() {
            return;
        }
        let service = create_test_node_service();

        let request = Request::new(StopRebalanceRequest {
            expected_rebalance_id: String::new(),
        });

        let response = service.stop_rebalance(request).await;
        assert!(response.is_ok());

        let stop_response = response.unwrap().into_inner();
        // Should fail because object layer is not initialized in test
        assert!(!stop_response.success);
        assert!(stop_response.error_info.is_some());
    }

    #[tokio::test]
    async fn test_load_rebalance_meta() {
        if !no_object_layer_premise_holds() {
            return;
        }
        let service = create_test_node_service();

        let request = Request::new(LoadRebalanceMetaRequest { start_rebalance: false });

        let response = service.load_rebalance_meta(request).await;
        assert!(response.is_ok());

        let load_response = response.unwrap().into_inner();
        // Should fail because object layer is not initialized in test
        assert!(!load_response.success);
        assert!(load_response.error_info.is_some());
        assert!(load_response.error_info.unwrap().contains("errServerNotInitialized"));
    }

    #[test]
    fn test_background_rebalance_start_error_message_ignores_success() {
        assert!(background_rebalance_start_error_message(Ok(())).is_none());
    }

    #[test]
    fn test_background_rebalance_start_error_message_formats_error() {
        let message = background_rebalance_start_error_message(Err(Error::other("boom")))
            .expect("background rebalance start failure should be formatted");

        assert!(message.contains("start_rebalance failed"));
        assert!(message.contains("boom"));
    }

    #[test]
    fn test_rebalance_start_retry_ignores_expired_fleet_proof() {
        let expired = Error::other("pool activation fleet capability proof expired before commit");

        assert!(!is_rebalance_start_fleet_proof_retryable(&expired));
    }

    #[tokio::test(start_paused = true)]
    async fn test_retry_rebalance_start_waits_for_fleet_proof() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let attempts = Arc::new(AtomicUsize::new(0));
        let task = tokio::spawn({
            let attempts = Arc::clone(&attempts);
            async move {
                retry_rebalance_start_fleet_proof(move || {
                    let attempts = Arc::clone(&attempts);
                    async move {
                        let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                        if attempt == 0 {
                            Err(Error::other(super::REBALANCE_START_FLEET_PROOF_MARKER))
                        } else {
                            Ok(())
                        }
                    }
                })
                .await
            }
        });

        tokio::task::yield_now().await;
        assert_eq!(attempts.load(Ordering::SeqCst), 1);

        tokio::time::advance(super::REBALANCE_START_FLEET_PROOF_RETRY_DELAY).await;
        task.await
            .expect("retry task should not panic")
            .expect("fleet proof retry should eventually succeed");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn test_stop_rebalance_response_reports_local_stop_error() {
        let response = stop_rebalance_response(Err(Error::other("boom")));

        assert!(!response.success);
        assert!(response.error_info.as_deref().is_some_and(|message| message.contains("boom")));
    }

    #[test]
    fn test_stop_rebalance_response_reports_success() {
        let response = stop_rebalance_response(Ok(()));

        assert!(response.success);
        assert!(response.error_info.is_none());
    }

    #[tokio::test]
    async fn test_load_bucket_metadata_empty_bucket() {
        let service = create_test_node_service();
        let maintenance_generation = rustfs_scanner::scanner_maintenance_generation();

        let request = Request::new(LoadBucketMetadataRequest {
            bucket: "".to_string(),
            scanner_maintenance_change: true,
        });

        let response = service.load_bucket_metadata(request).await;
        assert!(response.is_ok());

        let load_response = response.unwrap().into_inner();
        assert!(!load_response.success);
        assert!(load_response.error_info.is_some());
        assert!(load_response.error_info.unwrap().contains("bucket name is missing"));
        assert_eq!(
            rustfs_scanner::scanner_maintenance_generation(),
            maintenance_generation,
            "rejected metadata reloads must not advance scanner maintenance activity"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn load_bucket_metadata_of_a_table_bucket_drains_ordinary_writes_before_answering() {
        use crate::storage::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let bucket = format!("reload-drain-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let service =
            super::make_server_for_slot(crate::storage::authorization::tests::fixture::server_context(Arc::clone(&store)));
        let reload = || {
            service.load_bucket_metadata(Request::new(LoadBucketMetadataRequest {
                bucket: bucket.clone(),
                scanner_maintenance_change: true,
            }))
        };
        let admission = crate::storage::authorization::hold_ordinary_bucket_write_gate_for_test(&store, &bucket).await;

        // An ordinary bucket's reload does not wait for its writes.
        let ordinary = tokio::time::timeout(std::time::Duration::from_secs(2), reload())
            .await
            .expect("an ordinary bucket's reload must not wait for its writes")
            .expect("rpc should reply");
        assert!(ordinary.into_inner().success);

        // A table bucket's reload records the scanner change, then waits for the earlier write.
        crate::app::table_usecase::bucket_config::enable_table_bucket_marker(store.as_ref(), &bucket)
            .await
            .expect("publish the table marker");
        let generation = rustfs_scanner::scanner_maintenance_generation();
        let draining = reload();
        tokio::pin!(draining);
        tokio::select! {
            _ = &mut draining => panic!("a table bucket's reload must wait for the admitted ordinary-bucket write"),
            _ = async {
                while rustfs_scanner::scanner_maintenance_generation() == generation {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            } => {}
            _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => panic!("the reload should record the scanner change first"),
        }
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(300), &mut draining)
                .await
                .is_err(),
            "a table bucket's reload must wait for the admitted ordinary-bucket write"
        );
        drop(admission);
        let drained = tokio::time::timeout(std::time::Duration::from_secs(5), draining)
            .await
            .expect("the reload should answer once the write finishes")
            .expect("rpc should reply")
            .into_inner();
        assert!(drained.success, "{:?}", drained.error_info);
    }

    #[tokio::test]
    async fn test_load_bucket_metadata_failure_skips_scanner_maintenance() {
        let service = create_test_node_service();
        let maintenance_generation = rustfs_scanner::scanner_maintenance_generation();

        let request = Request::new(LoadBucketMetadataRequest {
            bucket: "reload-miss-scanner-guard-bucket".to_string(),
            scanner_maintenance_change: true,
        });

        let response = service.load_bucket_metadata(request).await.expect("rpc should reply");
        let load_response = response.into_inner();

        // Whether the reload fails on missing server state or on the absent
        // persisted metadata, a failed reload must report failure and must
        // not tell the scanner a maintenance change landed.
        assert!(!load_response.success);
        assert!(load_response.error_info.is_some());
        assert_eq!(
            rustfs_scanner::scanner_maintenance_generation(),
            maintenance_generation,
            "a failed metadata reload must not advance scanner maintenance activity"
        );
    }

    #[tokio::test]
    async fn test_load_bucket_metadata_no_object_layer() {
        if !no_object_layer_premise_holds() {
            return;
        }
        let service = create_test_node_service();

        let request = Request::new(LoadBucketMetadataRequest {
            bucket: "test-bucket".to_string(),
            scanner_maintenance_change: false,
        });

        let response = service.load_bucket_metadata(request).await;
        assert!(response.is_ok());

        let load_response = response.unwrap().into_inner();
        assert!(!load_response.success);
        assert!(load_response.error_info.is_some());
        assert!(load_response.error_info.unwrap().contains("errServerNotInitialized"));
    }

    #[tokio::test]
    async fn test_load_transition_tier_config_no_object_layer() {
        if !no_object_layer_premise_holds() {
            return;
        }
        let service = create_test_node_service();

        let response = service
            .load_transition_tier_config(Request::new(LoadTransitionTierConfigRequest::default()))
            .await;
        assert!(response.is_ok());

        let load_response = response.unwrap().into_inner();
        assert!(!load_response.success);
        assert!(load_response.error_info.is_some());
        assert!(load_response.error_info.unwrap().contains("errServerNotInitialized"));
    }

    #[tokio::test]
    async fn test_delete_bucket_metadata_empty_bucket() {
        let service = create_test_node_service();

        let request = Request::new(DeleteBucketMetadataRequest { bucket: String::new() });

        let response = service.delete_bucket_metadata(request).await;
        assert!(response.is_ok());

        // An empty bucket name is rejected before touching the metadata system.
        let delete_response = response.unwrap().into_inner();
        assert!(!delete_response.success);
        assert!(delete_response.error_info.unwrap().contains("bucket name is missing"));
    }

    #[tokio::test]
    async fn test_delete_policy_empty_name() {
        let service = create_test_node_service();

        let request = Request::new(DeletePolicyRequest {
            policy_name: "".to_string(),
        });

        let response = service.delete_policy(request).await;
        assert!(response.is_ok());

        let delete_response = response.unwrap().into_inner();
        assert!(!delete_response.success);
        assert!(delete_response.error_info.is_some());
        assert!(delete_response.error_info.unwrap().contains("policy name is missing"));
    }

    #[tokio::test]
    async fn test_load_policy_empty_name() {
        let service = create_test_node_service();

        let request = Request::new(LoadPolicyRequest {
            policy_name: "".to_string(),
        });

        let response = service.load_policy(request).await;
        assert!(response.is_ok());

        let load_response = response.unwrap().into_inner();
        assert!(!load_response.success);
        assert!(load_response.error_info.is_some());
        assert!(load_response.error_info.unwrap().contains("policy name is missing"));
    }

    #[tokio::test]
    async fn test_load_policy_mapping_empty_user() {
        let service = create_test_node_service();

        let request = Request::new(LoadPolicyMappingRequest {
            user_or_group: "".to_string(),
            user_type: 0,
            is_group: false,
        });

        let response = service.load_policy_mapping(request).await;
        assert!(response.is_ok());

        let load_response = response.unwrap().into_inner();
        assert!(!load_response.success);
        assert!(load_response.error_info.is_some());
        assert!(load_response.error_info.unwrap().contains("user_or_group name is missing"));
    }

    #[tokio::test]
    async fn test_delete_user_empty_access_key() {
        let service = create_test_node_service();

        let request = Request::new(DeleteUserRequest {
            access_key: "".to_string(),
        });

        let response = service.delete_user(request).await;
        assert!(response.is_ok());

        let delete_response = response.unwrap().into_inner();
        assert!(!delete_response.success);
        assert!(delete_response.error_info.is_some());
        assert!(delete_response.error_info.unwrap().contains("access_key name is missing"));
    }

    #[tokio::test]
    async fn test_delete_service_account_empty_access_key() {
        let service = create_test_node_service();

        let request = Request::new(DeleteServiceAccountRequest {
            access_key: "".to_string(),
        });

        let response = service.delete_service_account(request).await;
        assert!(response.is_ok());

        let delete_response = response.unwrap().into_inner();
        assert!(!delete_response.success);
        assert!(delete_response.error_info.is_some());
        assert!(delete_response.error_info.unwrap().contains("access_key name is missing"));
    }

    #[tokio::test]
    async fn delete_service_account_rpc_reloads_instead_of_deleting_shared_state() {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some("TESTROOTACCESSKEY".to_string()),
            Some("TESTROOTSECRET123".to_string()),
        );
        let temp_dir = tempfile::tempdir().expect("service-account RPC test directory");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(temp_dir.path())
            .init_bucket_metadata(false)
            .build()
            .await;
        ObjectStore::new(Arc::clone(&env.ecstore))
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore))
            .await
            .expect("build isolated IAM");
        let context = Arc::new(crate::runtime_sources::AppContext::with_default_interfaces(
            Arc::clone(&env.ecstore),
            Arc::clone(&iam),
            Arc::new(KmsServiceManager::new()),
        ));
        let service = make_server_for_context(Some(context));
        let access_key = "RPCRELOADSERVICE01";
        iam.new_service_account(
            "parent-user",
            None,
            NewServiceAccountOpts {
                access_key: access_key.to_string(),
                secret_key: "rpcReloadServiceSecret123".to_string(),
                ..Default::default()
            },
        )
        .await
        .expect("create service account");

        let response = service
            .delete_service_account(Request::new(DeleteServiceAccountRequest {
                access_key: access_key.to_string(),
            }))
            .await
            .expect("legacy notification RPC response")
            .into_inner();

        assert!(response.success, "cache reload notification must succeed");
        assert!(
            iam.get_service_account(access_key).await.is_ok(),
            "legacy delete notification must not delete durable service-account state"
        );
    }

    #[tokio::test]
    async fn test_load_user_empty_access_key() {
        let service = create_test_node_service();

        let request = Request::new(LoadUserRequest {
            access_key: "".to_string(),
            temp: false,
        });

        let response = service.load_user(request).await;
        assert!(response.is_ok());

        let load_response = response.unwrap().into_inner();
        assert!(!load_response.success);
        assert!(load_response.error_info.is_some());
        assert!(load_response.error_info.unwrap().contains("access_key name is missing"));
    }

    #[tokio::test]
    async fn test_load_service_account_empty_access_key() {
        let service = create_test_node_service();

        let request = Request::new(LoadServiceAccountRequest {
            access_key: "".to_string(),
        });

        let response = service.load_service_account(request).await;
        assert!(response.is_ok());

        let load_response = response.unwrap().into_inner();
        assert!(!load_response.success);
        assert!(load_response.error_info.is_some());
        assert!(load_response.error_info.unwrap().contains("access_key name is missing"));
    }

    #[tokio::test]
    async fn test_load_group_empty_name() {
        let service = create_test_node_service();

        let request = Request::new(LoadGroupRequest { group: "".to_string() });

        let response = service.load_group(request).await;
        assert!(response.is_ok());

        let load_response = response.unwrap().into_inner();
        assert!(!load_response.success);
        assert!(load_response.error_info.is_some());
        assert!(load_response.error_info.unwrap().contains("group name is missing"));
    }

    #[tokio::test]
    async fn test_reload_site_replication_config() {
        if !no_object_layer_premise_holds() {
            return;
        }
        let service = create_test_node_service();

        let request = Request::new(ReloadSiteReplicationConfigRequest {});

        let response = service.reload_site_replication_config(request).await;
        assert!(response.is_ok());

        let reload_response = response.unwrap().into_inner();
        // Should fail because object layer is not initialized in test
        assert!(!reload_response.success);
        assert!(reload_response.error_info.is_some());
    }

    #[tokio::test]
    async fn test_signal_service_rejects_missing_signal() {
        let service = create_test_node_service();

        let request = Request::new(SignalServiceRequest {
            vars: Some(Mss { value: HashMap::new() }),
        });

        let response = service.signal_service(request).await;
        assert!(response.is_ok());

        let signal_response = response.unwrap().into_inner();
        assert!(!signal_response.success);
        assert_eq!(signal_response.error_info.as_deref(), Some("missing service signal"));
    }

    #[tokio::test]
    async fn test_signal_service_rejects_invalid_signal_value() {
        let service = create_test_node_service();

        let mut vars = HashMap::new();
        vars.insert(PEER_RESTSIGNAL.to_string(), "abc".to_string());

        let request = Request::new(SignalServiceRequest {
            vars: Some(Mss { value: vars }),
        });

        let response = service.signal_service(request).await;
        assert!(response.is_ok());

        let signal_response = response.unwrap().into_inner();
        assert!(!signal_response.success);
        assert_eq!(signal_response.error_info.as_deref(), Some("invalid service signal value: abc"));
    }

    #[tokio::test]
    async fn test_signal_service_rejects_unsupported_signal() {
        let service = create_test_node_service();

        let mut vars = HashMap::new();
        vars.insert(PEER_RESTSIGNAL.to_string(), "99".to_string());

        let request = Request::new(SignalServiceRequest {
            vars: Some(Mss { value: vars }),
        });

        let response = service.signal_service(request).await;
        assert!(response.is_ok());

        let signal_response = response.unwrap().into_inner();
        assert!(!signal_response.success);
        assert_eq!(signal_response.error_info.as_deref(), Some("unsupported service signal: 99"));
    }

    #[tokio::test]
    async fn signal_service_body_digest_gate_runs_before_request_handling() {
        let service = create_test_node_service();
        let mut vars = HashMap::new();
        vars.insert(PEER_RESTSIGNAL.to_string(), "99".to_string());
        vars.insert(PEER_RESTSUB_SYS.to_string(), "scanner".to_string());
        vars.insert(PEER_RESTDRY_RUN.to_string(), "false".to_string());
        let message = SignalServiceRequest {
            vars: Some(Mss { value: vars }),
        };

        let mut other = message.clone();
        other
            .vars
            .as_mut()
            .expect("signal vars should exist")
            .value
            .insert(PEER_RESTSIGNAL.to_string(), "1".to_string());
        let mut tampered = Request::new(message.clone());
        let other_body = other.canonical_body().expect("small signal request should encode");
        set_tonic_canonical_body_digest(&mut tampered, &other_body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut tampered);
        let error = service
            .signal_service(tampered)
            .await
            .expect_err("a tampered signal request must fail before handler logic");
        assert_eq!(error.code(), tonic::Code::PermissionDenied);

        let mut signed = Request::new(message);
        let body = signed.get_ref().canonical_body().expect("small signal request should encode");
        set_tonic_canonical_body_digest(&mut signed, &body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut signed);
        let response = service
            .signal_service(signed)
            .await
            .expect("a correctly body-bound signal request must reach handler logic")
            .into_inner();
        assert!(!response.success);
        assert_eq!(response.error_info.as_deref(), Some("unsupported service signal: 99"));
    }

    #[tokio::test]
    async fn signal_service_scanner_reset_yield_validates_and_toggles_lease() {
        let service = create_test_node_service();
        let token = Uuid::new_v4();
        let store_id = Uuid::new_v4();
        let send_yield = |op: &str, tok: &str, ttl: &str| {
            let mut vars = HashMap::new();
            vars.insert(PEER_RESTSIGNAL.to_string(), SERVICE_SIGNAL_RELOAD_DYNAMIC.to_string());
            vars.insert(PEER_RESTSUB_SYS.to_string(), super::SCANNER_RESET_YIELD_SIGNAL_SUBSYSTEM.to_string());
            vars.insert(PEER_RESTDRY_RUN.to_string(), "false".to_string());
            vars.insert(super::PEER_REST_SCANNER_RESET_YIELD_OP.to_string(), op.to_string());
            vars.insert(super::PEER_REST_SCANNER_RESET_YIELD_TOKEN.to_string(), tok.to_string());
            vars.insert(super::PEER_REST_SCANNER_RESET_YIELD_TTL_MS.to_string(), ttl.to_string());
            vars.insert(super::PEER_REST_SCANNER_RESET_YIELD_STORE_ID.to_string(), store_id.to_string());
            let mut req = Request::new(SignalServiceRequest {
                vars: Some(Mss { value: vars }),
            });
            let body = req.get_ref().canonical_body().expect("signal request should encode");
            set_tonic_canonical_body_digest(&mut req, &body).expect("digest metadata should encode");
            mark_v2_authenticated(&mut req);
            req
        };

        let bad_token = service
            .signal_service(send_yield("acquire", "not-a-uuid", "5000"))
            .await
            .expect("invalid token should return application error")
            .into_inner();
        assert!(!bad_token.success);

        let bad_ttl = service
            .signal_service(send_yield("acquire", &token.to_string(), "0"))
            .await
            .expect("zero ttl should return application error")
            .into_inner();
        assert!(!bad_ttl.success);

        let acquired = service
            .signal_service(send_yield("acquire", &token.to_string(), "5000"))
            .await
            .expect("valid acquire should succeed")
            .into_inner();
        assert!(acquired.success, "acquire failed: {:?}", acquired.error_info);

        let released = service
            .signal_service(send_yield("release", &token.to_string(), "0"))
            .await
            .expect("valid release should succeed")
            .into_inner();
        assert!(released.success, "release failed: {:?}", released.error_info);
    }

    #[tokio::test]
    async fn signal_service_rejects_explicitly_unsigned_v2_body() {
        let service = create_test_node_service();
        let request = SignalServiceRequest {
            vars: Some(Mss {
                value: HashMap::from([(PEER_RESTSIGNAL.to_string(), "99".to_string())]),
            }),
        };
        let mut request = Request::new(request);
        request
            .metadata_mut()
            .insert("x-rustfs-rpc-auth-version", "2".parse().expect("valid metadata value"));
        request
            .metadata_mut()
            .insert("x-rustfs-content-sha256", "UNSIGNED-PAYLOAD".parse().expect("valid metadata value"));

        let error = service
            .signal_service(request)
            .await
            .expect_err("an explicitly unsigned v2 signal must fail before handler logic");
        assert_eq!(error.code(), tonic::Code::PermissionDenied);
    }

    #[tokio::test]
    async fn signal_service_accepts_historical_unsigned_v2_marker_during_rollout() {
        let service = create_test_node_service();
        let mut request = Request::new(SignalServiceRequest {
            vars: Some(Mss {
                value: HashMap::from([(PEER_RESTSIGNAL.to_string(), "99".to_string())]),
            }),
        });
        request
            .metadata_mut()
            .insert("x-rustfs-rpc-auth-version", "2".parse().expect("valid metadata value"));
        request
            .metadata_mut()
            .insert("x-rustfs-content-sha256", "UNSIGNED-PAYLOAD".parse().expect("valid metadata value"));
        request
            .metadata_mut()
            .insert("x-rustfs-rpc-nonce", "unsigned".parse().expect("valid metadata value"));

        let response = service
            .signal_service(request)
            .await
            .expect("historical unsigned v2 marker must remain compatible during rollout");
        assert!(!response.into_inner().success, "invalid signal fixture should reach handler validation");
    }

    #[tokio::test]
    async fn every_non_disk_mutation_rejects_a_mismatched_body_digest() {
        let service = create_test_node_service();
        let mut covered_methods = HashSet::new();

        macro_rules! assert_tampered {
            ($method:ident, $message:expr) => {{
                assert!(
                    covered_methods.insert(normalized_rpc_method(stringify!($method))),
                    concat!("duplicate non-disk mutation test for ", stringify!($method)),
                );
                let mut request = Request::new($message);
                set_tonic_canonical_body_digest(&mut request, b"unrelated-canonical-body")
                    .expect("digest metadata should encode");
                mark_v2_authenticated(&mut request);
                let error = service
                    .$method(request)
                    .await
                    .expect_err(concat!(stringify!($method), " must reject a mismatched body digest"));
                assert_eq!(
                    error.code(),
                    tonic::Code::PermissionDenied,
                    concat!(stringify!($method), " must authenticate before any mutation"),
                );
            }};
        }

        assert_tampered!(heal_bucket, HealBucketRequest::default());
        assert_tampered!(
            heal_bucket_at_incarnation,
            HealBucketRequest {
                bucket_incarnation_id: vec![1; 16].into(),
                ..Default::default()
            }
        );
        assert_tampered!(make_bucket, MakeBucketRequest::default());
        assert_tampered!(delete_bucket, DeleteBucketRequest::default());
        assert_tampered!(engine_call, EngineCallRequest::default());
        assert_tampered!(lock, GenerallyLockRequest::default());
        assert_tampered!(un_lock, GenerallyLockRequest::default());
        assert_tampered!(force_un_lock, GenerallyLockRequest::default());
        assert_tampered!(refresh, GenerallyLockRequest::default());
        assert_tampered!(lock_batch, BatchGenerallyLockRequest::default());
        assert_tampered!(un_lock_batch, BatchGenerallyLockRequest::default());
        assert_tampered!(load_bucket_metadata, LoadBucketMetadataRequest::default());
        assert_tampered!(delete_bucket_metadata, DeleteBucketMetadataRequest::default());
        assert_tampered!(delete_policy, DeletePolicyRequest::default());
        assert_tampered!(load_policy, LoadPolicyRequest::default());
        assert_tampered!(load_policy_mapping, LoadPolicyMappingRequest::default());
        assert_tampered!(delete_user, DeleteUserRequest::default());
        assert_tampered!(delete_service_account, DeleteServiceAccountRequest::default());
        assert_tampered!(load_user, LoadUserRequest::default());
        assert_tampered!(load_service_account, LoadServiceAccountRequest::default());
        assert_tampered!(load_group, LoadGroupRequest::default());
        assert_tampered!(refresh_iam_cache, iam_cache_refresh_request());
        assert_tampered!(reload_site_replication_config, ReloadSiteReplicationConfigRequest::default());
        assert_tampered!(signal_service, SignalServiceRequest::default());
        assert_tampered!(
            mrf_lifecycle,
            MrfLifecycleRequest {
                protocol_version: rustfs_protos::MRF_LIFECYCLE_PROTOCOL_VERSION,
                topology_fingerprint: "a".repeat(64),
                node_id: "b".repeat(64),
                command: Bytes::new(),
                challenge: vec![7; 16].into(),
            }
        );
        assert_tampered!(
            scanner_activity,
            ScannerActivityRequest {
                challenge: vec![7; 16].into(),
                protocol_version: rustfs_scanner::SCANNER_ACTIVITY_PROTOCOL_VERSION,
                acknowledge_instance_id: String::new(),
                acknowledge_dirty_usage_generation: 0,
            }
        );
        assert_tampered!(
            scanner_dirty_usage_snapshot,
            ScannerDirtyUsageSnapshotRequest {
                challenge: vec![7; 16].into(),
                protocol_version: rustfs_scanner::SCANNER_DIRTY_USAGE_SNAPSHOT_PROTOCOL_VERSION,
            }
        );
        assert_tampered!(
            acquire_scanner_publication_lease,
            ScannerPublicationLeaseRequest {
                challenge: vec![7; 16].into(),
                expected_movement_generation: 0,
                ttl_ms: SCANNER_PUBLICATION_LEASE_TTL_MS,
                expected_session_id: String::new(),
                token: Bytes::new(),
                observational_only: false,
            }
        );
        assert_tampered!(
            release_scanner_publication_lease,
            ScannerPublicationLeaseReleaseRequest {
                challenge: vec![7; 16].into(),
                token: vec![1; 16].into(),
                owner_id: String::new(),
                session_id: String::new(),
            }
        );
        assert_tampered!(reload_pool_meta, ReloadPoolMetaRequest::default());
        assert_tampered!(stop_rebalance, StopRebalanceRequest::default());
        assert_tampered!(load_rebalance_meta, LoadRebalanceMetaRequest::default());
        assert_tampered!(start_decommission, StartDecommissionRequest::default());
        assert_tampered!(cancel_decommission, CancelDecommissionRequest::default());
        assert_tampered!(clear_decommission, ClearDecommissionRequest::default());
        assert_tampered!(load_transition_tier_config, LoadTransitionTierConfigRequest::default());

        let body_bound_methods: HashSet<_> = node_service_auth_policies()
            .into_iter()
            .filter_map(|(method, policy)| (policy == "body-bound").then_some(method))
            .collect();
        let disk_methods: HashSet<_> = DISK_MUTATION_RPC_METHODS.into_iter().map(String::from).collect();
        assert!(
            disk_methods.is_subset(&body_bound_methods),
            "every independently tested disk mutation must remain declared body-bound",
        );
        let expected_methods: HashSet<_> = body_bound_methods.difference(&disk_methods).cloned().collect();
        assert_eq!(
            covered_methods, expected_methods,
            "proto body-bound non-disk RPCs must exactly match handlers exercised by mismatch tests",
        );
    }

    fn scoped_dirty_usage_request() -> rustfs_protos::proto_gen::node_service::ScannerScopedDirtyUsageAckRequest {
        rustfs_protos::proto_gen::node_service::ScannerScopedDirtyUsageAckRequest {
            challenge: vec![7; 16].into(),
            protocol_version: 1,
            owner_id: "11111111-1111-1111-1111-111111111111".into(),
            instance_id: "a".repeat(32),
            scope: 1,
            probe_only: false,
            entries: vec![rustfs_protos::proto_gen::node_service::ScannerScopedDirtyUsageEntry {
                bucket: "photos".into(),
                bucket_incarnation: vec![1; 16].into(),
                generation: 8,
            }],
        }
    }

    #[tokio::test]
    async fn scoped_dirty_usage_authenticates_before_storage_and_rejects_tampering() {
        use rustfs_protos::scoped_dirty_usage::canonical_scoped_dirty_usage_request;
        let service = create_test_node_service();
        let unsigned = service
            .scanner_scoped_dirty_usage_ack(Request::new(scoped_dirty_usage_request()))
            .await
            .expect_err("unsigned ACK must not access storage");
        assert_eq!(unsigned.code(), tonic::Code::PermissionDenied);
        for field in 0..9 {
            let mut signed = Request::new(scoped_dirty_usage_request());
            let canonical = canonical_scoped_dirty_usage_request(signed.get_ref()).expect("canonical request");
            set_tonic_canonical_body_digest(&mut signed, &canonical).expect("digest");
            mark_v2_authenticated(&mut signed);
            match field {
                0 => signed.get_mut().challenge = vec![3; 16].into(),
                1 => signed.get_mut().owner_id = "22222222-2222-2222-2222-222222222222".into(),
                2 => signed.get_mut().instance_id = "b".repeat(32),
                3 => signed.get_mut().probe_only = true,
                4 => signed.get_mut().entries[0].bucket = "videos".into(),
                5 => signed.get_mut().entries[0].bucket_incarnation = vec![2; 16].into(),
                6 => signed.get_mut().entries[0].generation += 1,
                7 => signed.get_mut().scope += 1,
                _ => signed.get_mut().protocol_version += 1,
            }
            let error = service
                .scanner_scoped_dirty_usage_ack(signed)
                .await
                .expect_err("tampered ACK must fail");
            assert_eq!(
                error.code(),
                if field < 7 {
                    tonic::Code::PermissionDenied
                } else {
                    tonic::Code::InvalidArgument
                }
            );
        }
        let mut signed = Request::new(scoped_dirty_usage_request());
        let canonical = canonical_scoped_dirty_usage_request(signed.get_ref()).expect("canonical request");
        set_tonic_canonical_body_digest(&mut signed, &canonical).expect("digest");
        mark_v2_authenticated(&mut signed);
        assert_eq!(
            service
                .scanner_scoped_dirty_usage_ack(signed)
                .await
                .expect_err("missing owner cannot advertise capability")
                .code(),
            tonic::Code::Unavailable
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn scoped_dirty_usage_probe_shares_upload_fence_and_keeps_ack_exclusive() {
        use crate::storage::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use rustfs_protos::scoped_dirty_usage::{canonical_scoped_dirty_usage_request, canonical_scoped_dirty_usage_response};

        let _ = rustfs_credentials::set_global_rpc_secret("scoped-usage-probe-test-secret".to_string());
        let fixture = target_rpc_fixture().await;
        let store = &fixture.env.ecstore;
        crate::storage::storage_api::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "scoped-probe-upload";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create real probe bucket");
        super::timeout(Duration::from_secs(10), async {
            while store.namespace_commits_pending_for_test() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("bucket creation commits drain before observing dirty state");
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("persisted incarnation");
        let upload_fence = store
            .object_lock_config_snapshot(bucket)
            .await
            .expect("retain upload metadata read fence");
        rustfs_scanner::record_dirty_usage_bucket(bucket);
        let generation = rustfs_scanner::scanner_dirty_usage_bucket_generation(bucket).expect("dirty bucket generation");
        let before = rustfs_scanner::scanner_dirty_usage_snapshot(1024);
        let service = make_server_for_context(Some(fixture.context.clone()));
        let mut payload = scoped_dirty_usage_request();
        payload.owner_id = store.id.to_string();
        payload.instance_id = rustfs_scanner::scanner_activity_epoch().to_owned();
        payload.probe_only = true;
        payload.entries[0].bucket = bucket.to_owned();
        payload.entries[0].bucket_incarnation = incarnation.as_bytes().to_vec().into();
        payload.entries[0].generation = generation;
        let signed = |payload: rustfs_protos::proto_gen::node_service::ScannerScopedDirtyUsageAckRequest| {
            let canonical = canonical_scoped_dirty_usage_request(&payload).expect("canonical scoped usage request");
            let mut request = Request::new(payload);
            set_tonic_canonical_body_digest(&mut request, &canonical).expect("scoped usage digest");
            mark_v2_authenticated(&mut request);
            request
        };
        let probes = (0..3).map(|_| service.scanner_scoped_dirty_usage_ack(signed(payload.clone())));
        let responses = super::timeout(Duration::from_secs(2), futures::future::join_all(probes))
            .await
            .expect("concurrent probes must share the active upload's metadata read fence");
        let canonical_request = canonical_scoped_dirty_usage_request(&payload).expect("probe canonical body");
        for response in responses {
            let response = response
                .expect("authenticated probe succeeds with an active upload")
                .into_inner();
            assert!(response.supported);
            assert_eq!(response.cleared, 0);
            let body = canonical_scoped_dirty_usage_response(&canonical_request, &response).expect("probe response body");
            crate::storage::storage_api::verify_tonic_rpc_response_proof(&body, &response.response_proof)
                .expect("probe response remains bound to the exact request");
        }
        assert_eq!(rustfs_scanner::scanner_dirty_usage_snapshot(1024), before);
        for field in 0..3 {
            let mut stale = payload.clone();
            match field {
                0 => stale.owner_id = Uuid::new_v4().to_string(),
                1 => stale.instance_id = "b".repeat(32),
                _ => stale.entries[0].bucket_incarnation = Uuid::new_v4().as_bytes().to_vec().into(),
            }
            let error = service
                .scanner_scoped_dirty_usage_ack(signed(stale))
                .await
                .expect_err("probe must reject changed owner, process, or persisted incarnation");
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        }

        let mut ack_payload = payload;
        ack_payload.probe_only = false;
        let ack = service.scanner_scoped_dirty_usage_ack(signed(ack_payload));
        tokio::pin!(ack);
        assert!(super::timeout(Duration::from_millis(250), ack.as_mut()).await.is_err());
        assert_eq!(rustfs_scanner::scanner_dirty_usage_snapshot(1024), before);
        drop(upload_fence);
        let response = super::timeout(Duration::from_secs(10), ack)
            .await
            .expect("actual ACK proceeds after the upload releases its read fence")
            .expect("actual ACK retains trusted incarnation validation")
            .into_inner();
        assert_eq!(response.cleared, 1);
        assert_eq!(rustfs_scanner::scanner_dirty_usage_bucket_generation(bucket), None);
    }

    #[tokio::test]
    async fn test_scanner_activity_requires_body_bound_auth_before_storage_lookup() {
        let service = create_test_node_service();

        let legacy = service
            .scanner_activity(Request::new(ScannerActivityRequest {
                challenge: vec![7; 16].into(),
                protocol_version: SCANNER_ACTIVITY_LEGACY_PROTOCOL_VERSION,
                acknowledge_instance_id: String::new(),
                acknowledge_dirty_usage_generation: 0,
            }))
            .await
            .expect_err("a rolling-upgrade request should pass authentication before storage lookup");
        assert_eq!(legacy.code(), tonic::Code::Unavailable);

        let unsupported = service
            .scanner_activity(Request::new(ScannerActivityRequest {
                challenge: vec![7; 16].into(),
                protocol_version: rustfs_scanner::SCANNER_ACTIVITY_PROTOCOL_VERSION + 1,
                acknowledge_instance_id: String::new(),
                acknowledge_dirty_usage_generation: 0,
            }))
            .await
            .expect_err("an unknown request protocol must fail before storage lookup");
        assert_eq!(unsupported.code(), tonic::Code::FailedPrecondition);

        let malformed_legacy = service
            .scanner_activity(Request::new(ScannerActivityRequest {
                challenge: vec![7; 15].into(),
                protocol_version: SCANNER_ACTIVITY_LEGACY_PROTOCOL_VERSION,
                acknowledge_instance_id: String::new(),
                acknowledge_dirty_usage_generation: 0,
            }))
            .await
            .expect_err("a malformed legacy challenge must fail before storage lookup");
        assert_eq!(malformed_legacy.code(), tonic::Code::InvalidArgument);

        let unsigned = service
            .scanner_activity(Request::new(ScannerActivityRequest {
                challenge: vec![7; 16].into(),
                protocol_version: rustfs_scanner::SCANNER_ACTIVITY_PROTOCOL_VERSION,
                acknowledge_instance_id: String::new(),
                acknowledge_dirty_usage_generation: 0,
            }))
            .await
            .expect_err("unsigned activity queries must fail before storage lookup");
        assert_eq!(unsigned.code(), tonic::Code::PermissionDenied);

        let mut malformed_current = Request::new(ScannerActivityRequest {
            challenge: vec![7; 15].into(),
            protocol_version: rustfs_scanner::SCANNER_ACTIVITY_PROTOCOL_VERSION,
            acknowledge_instance_id: String::new(),
            acknowledge_dirty_usage_generation: 0,
        });
        let malformed_canonical = rustfs_protos::canonical_scanner_activity_request_body(malformed_current.get_ref())
            .expect("scanner activity request should encode");
        set_tonic_canonical_body_digest(&mut malformed_current, &malformed_canonical).expect("digest metadata should encode");
        mark_v2_authenticated(&mut malformed_current);
        let malformed_current = service
            .scanner_activity(malformed_current)
            .await
            .expect_err("a signed malformed challenge must fail before storage lookup");
        assert_eq!(malformed_current.code(), tonic::Code::InvalidArgument);

        let mut downgraded = Request::new(ScannerActivityRequest {
            challenge: vec![7; 16].into(),
            protocol_version: rustfs_scanner::SCANNER_ACTIVITY_PROTOCOL_VERSION,
            acknowledge_instance_id: String::new(),
            acknowledge_dirty_usage_generation: 0,
        });
        let current_canonical = rustfs_protos::canonical_scanner_activity_request_body(downgraded.get_ref())
            .expect("scanner activity request should encode");
        set_tonic_canonical_body_digest(&mut downgraded, &current_canonical).expect("digest metadata should encode");
        downgraded.get_mut().protocol_version = SCANNER_ACTIVITY_PREVIOUS_PROTOCOL_VERSION;
        mark_v2_authenticated(&mut downgraded);
        let downgraded = service
            .scanner_activity(downgraded)
            .await
            .expect_err("a signed current request must not be downgraded to protocol v4");
        assert_eq!(downgraded.code(), tonic::Code::PermissionDenied);

        let mut incomplete_acknowledgement = Request::new(ScannerActivityRequest {
            challenge: vec![7; 16].into(),
            protocol_version: rustfs_scanner::SCANNER_ACTIVITY_PROTOCOL_VERSION,
            acknowledge_instance_id: rustfs_scanner::scanner_activity_epoch().to_string(),
            acknowledge_dirty_usage_generation: 0,
        });
        let acknowledgement_canonical =
            rustfs_protos::canonical_scanner_activity_request_body(incomplete_acknowledgement.get_ref())
                .expect("scanner activity request should encode");
        set_tonic_canonical_body_digest(&mut incomplete_acknowledgement, &acknowledgement_canonical)
            .expect("digest metadata should encode");
        mark_v2_authenticated(&mut incomplete_acknowledgement);
        let incomplete_acknowledgement = service
            .scanner_activity(incomplete_acknowledgement)
            .await
            .expect_err("dirty usage acknowledgements require an instance ID and generation");
        assert_eq!(incomplete_acknowledgement.code(), tonic::Code::InvalidArgument);

        let mut previous = Request::new(ScannerActivityRequest {
            challenge: vec![7; 16].into(),
            protocol_version: SCANNER_ACTIVITY_PREVIOUS_PROTOCOL_VERSION,
            acknowledge_instance_id: String::new(),
            acknowledge_dirty_usage_generation: 0,
        });
        set_tonic_canonical_body_digest(&mut previous, &[7; 16]).expect("protocol v4 digest metadata should encode");
        mark_v2_authenticated(&mut previous);
        let previous = service
            .scanner_activity(previous)
            .await
            .expect_err("an authenticated protocol v4 request should reach storage lookup during rolling upgrades");
        assert_eq!(previous.code(), tonic::Code::Unavailable);

        let mut signed = Request::new(ScannerActivityRequest {
            challenge: vec![7; 16].into(),
            protocol_version: rustfs_scanner::SCANNER_ACTIVITY_PROTOCOL_VERSION,
            acknowledge_instance_id: String::new(),
            acknowledge_dirty_usage_generation: 0,
        });
        let signed_canonical = rustfs_protos::canonical_scanner_activity_request_body(signed.get_ref())
            .expect("scanner activity request should encode");
        set_tonic_canonical_body_digest(&mut signed, &signed_canonical).expect("digest metadata should encode");
        mark_v2_authenticated(&mut signed);
        let unavailable = service
            .scanner_activity(signed)
            .await
            .expect_err("authenticated activity queries still require initialized storage");
        assert_eq!(unavailable.code(), tonic::Code::Unavailable);
    }

    #[tokio::test]
    async fn scanner_activity_samples_namespace_generation_after_waiting_for_movement_state() {
        use crate::storage::storage_api::{ObjectOptions, PutObjReader, contract::object::ObjectIO as _};

        let _ = rustfs_credentials::set_global_rpc_secret("scanner-activity-generation-test-secret".to_string());
        let _ = rustfs_credentials::init_global_action_credentials(
            Some("TESTROOTACCESSKEY".to_string()),
            Some("TESTROOTSECRET123".to_string()),
        );
        let temp_dir = tempfile::tempdir().expect("scanner activity RPC test directory");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(temp_dir.path())
            .build()
            .await;
        ObjectStore::new(Arc::clone(&env.ecstore))
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore))
            .await
            .expect("build isolated IAM");
        let context = Arc::new(crate::runtime_sources::AppContext::with_default_interfaces(
            Arc::clone(&env.ecstore),
            iam,
            Arc::new(KmsServiceManager::new()),
        ));
        let service = make_server_for_context(Some(context));
        let bucket = "scanner-activity-generation";
        env.make_bucket(bucket, false).await;
        let generation_before = env.ecstore.scanner_namespace_mutation_generation();
        let mut request = Request::new(ScannerActivityRequest {
            challenge: vec![7; 16].into(),
            protocol_version: rustfs_scanner::SCANNER_ACTIVITY_PROTOCOL_VERSION,
            acknowledge_instance_id: String::new(),
            acknowledge_dirty_usage_generation: 0,
        });
        let canonical = rustfs_protos::canonical_scanner_activity_request_body(request.get_ref())
            .expect("scanner activity request should encode");
        set_tonic_canonical_body_digest(&mut request, &canonical).expect("digest metadata should encode");
        mark_v2_authenticated(&mut request);

        let pool_meta = env.ecstore.pool_meta.write().await;
        drop(
            env.ecstore
                .decommission_cancelers
                .try_write()
                .expect("movement snapshot should not hold the cancelers before the RPC"),
        );
        let mut activity = Box::pin(tokio::task::unconstrained(service.scanner_activity(request)));
        assert!(futures::poll!(activity.as_mut()).is_pending());
        assert!(
            env.ecstore.decommission_cancelers.try_write().is_err(),
            "the RPC must hold the cancelers read guard while waiting for pool metadata"
        );

        // Select the existing set directly: ECStore pool selection reads the lock held by this test.
        let mut reader = PutObjReader::from_vec(b"namespace changed during activity probe".to_vec());
        tokio::time::timeout(
            Duration::from_secs(30),
            env.ecstore.pools[0].disk_set[0].put_object(
                bucket,
                "object",
                &mut reader,
                &ObjectOptions {
                    write_completion: crate::storage::storage_api::ecstore_object::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("the namespace mutation must not wait for the RPC's pool lock")
        .expect("the namespace mutation must complete while the RPC waits");
        let generation_after = env.ecstore.scanner_namespace_mutation_generation();
        assert!(generation_after > generation_before);
        drop(pool_meta);

        let response = tokio::time::timeout(Duration::from_secs(30), activity)
            .await
            .expect("scanner activity RPC should resume after the pool lock is released")
            .expect("authenticated scanner activity RPC should succeed")
            .into_inner();
        assert_eq!(response.namespace_generation, generation_after);
        assert_eq!(response.publication_blocked, Some(false));
    }

    #[tokio::test]
    async fn test_scanner_dirty_usage_snapshot_requires_body_bound_auth_and_signs_a_consistent_view() {
        let _ = rustfs_credentials::set_global_rpc_secret("scanner-dirty-usage-snapshot-test-secret".to_string());
        let _ = rustfs_credentials::init_global_action_credentials(
            Some("TESTROOTACCESSKEY".to_string()),
            Some("TESTROOTSECRET123".to_string()),
        );
        let temp_dir = tempfile::tempdir().expect("scanner dirty usage snapshot RPC test directory");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(temp_dir.path())
            .build()
            .await;
        ObjectStore::new(Arc::clone(&env.ecstore))
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore))
            .await
            .expect("build isolated IAM");
        let context = Arc::new(crate::runtime_sources::AppContext::with_default_interfaces(
            Arc::clone(&env.ecstore),
            iam,
            Arc::new(KmsServiceManager::new()),
        ));
        let service = make_server_for_context(Some(context));
        let unsigned = service
            .scanner_dirty_usage_snapshot(Request::new(ScannerDirtyUsageSnapshotRequest {
                challenge: vec![7; 16].into(),
                protocol_version: rustfs_scanner::SCANNER_DIRTY_USAGE_SNAPSHOT_PROTOCOL_VERSION,
            }))
            .await
            .expect_err("unsigned scanner dirty usage snapshot requests must fail");
        assert_eq!(unsigned.code(), tonic::Code::PermissionDenied);

        let mut unsupported = Request::new(ScannerDirtyUsageSnapshotRequest {
            challenge: vec![7; 16].into(),
            protocol_version: rustfs_scanner::SCANNER_DIRTY_USAGE_SNAPSHOT_PROTOCOL_VERSION + 1,
        });
        let unsupported_body = rustfs_protos::canonical_scanner_dirty_usage_snapshot_request_body(unsupported.get_ref())
            .expect("scanner dirty usage snapshot request should encode");
        set_tonic_canonical_body_digest(&mut unsupported, &unsupported_body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut unsupported);
        let unsupported = service
            .scanner_dirty_usage_snapshot(unsupported)
            .await
            .expect_err("unsupported scanner dirty usage snapshot protocols must fail closed");
        assert_eq!(unsupported.code(), tonic::Code::FailedPrecondition);

        let mut malformed = Request::new(ScannerDirtyUsageSnapshotRequest {
            challenge: vec![7; 15].into(),
            protocol_version: rustfs_scanner::SCANNER_DIRTY_USAGE_SNAPSHOT_PROTOCOL_VERSION,
        });
        let malformed_body = rustfs_protos::canonical_scanner_dirty_usage_snapshot_request_body(malformed.get_ref())
            .expect("scanner dirty usage snapshot request should encode");
        set_tonic_canonical_body_digest(&mut malformed, &malformed_body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut malformed);
        let malformed = service
            .scanner_dirty_usage_snapshot(malformed)
            .await
            .expect_err("malformed scanner dirty usage snapshot challenges must fail closed");
        assert_eq!(malformed.code(), tonic::Code::InvalidArgument);

        let challenge = [7; 16];
        let mut signed = Request::new(ScannerDirtyUsageSnapshotRequest {
            challenge: challenge.to_vec().into(),
            protocol_version: rustfs_scanner::SCANNER_DIRTY_USAGE_SNAPSHOT_PROTOCOL_VERSION,
        });
        let signed_body = rustfs_protos::canonical_scanner_dirty_usage_snapshot_request_body(signed.get_ref())
            .expect("scanner dirty usage snapshot request should encode");
        set_tonic_canonical_body_digest(&mut signed, &signed_body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut signed);
        let response = service
            .scanner_dirty_usage_snapshot(signed)
            .await
            .expect("an authenticated scanner dirty usage snapshot request should succeed")
            .into_inner();
        assert_eq!(response.instance_id, rustfs_scanner::scanner_activity_epoch());
        assert_eq!(response.protocol_version, rustfs_scanner::SCANNER_DIRTY_USAGE_SNAPSHOT_PROTOCOL_VERSION);
        assert!(Uuid::parse_str(&response.owner_id).is_ok_and(|owner_id| !owner_id.is_nil()));
        let bucket_count = u64::try_from(response.buckets.len()).expect("snapshot bucket count should fit in u64");
        assert_eq!(response.complete, response.pending_bucket_count == bucket_count);
        let canonical = rustfs_protos::canonical_scanner_dirty_usage_snapshot_response_body(&challenge, &response)
            .expect("scanner dirty usage snapshot response should encode");
        crate::storage::storage_api::verify_tonic_rpc_response_proof(&canonical, &response.response_proof)
            .expect("scanner dirty usage snapshot response proof should verify");
    }

    #[test]
    fn test_scanner_activity_response_uses_process_epoch_and_generations() {
        let response = scanner_activity_response_v8(
            17,
            [7; 32],
            true,
            rustfs_scanner::ScannerDirtyUsageState {
                generation: 11,
                pending: true,
            },
            23,
            true,
        );

        assert_eq!(response.instance_id, rustfs_scanner::scanner_activity_epoch());
        assert_eq!(
            response.checkpoint_instance_id.as_deref(),
            Some(rustfs_scanner::scanner_checkpoint_instance_id())
        );
        assert_eq!(response.namespace_generation, 17);
        assert_eq!(response.maintenance_generation, rustfs_scanner::scanner_maintenance_generation());
        assert_eq!(response.protocol_version, rustfs_scanner::SCANNER_ACTIVITY_PROTOCOL_VERSION);
        assert_eq!(response.topology_digest.as_ref(), &[7; 32]);
        assert!(response.data_movement_active);
        assert_eq!(response.dirty_usage_generation, 11);
        assert!(response.dirty_usage_pending);
        assert_eq!(response.movement_generation, Some(23));
        assert_eq!(response.publication_blocked, Some(true));
    }

    #[test]
    fn test_scanner_activity_v7_response_omits_checkpoint_continuity() {
        let response = scanner_activity_response_v7(
            17,
            [7; 32],
            false,
            rustfs_scanner::ScannerDirtyUsageState {
                generation: 0,
                pending: false,
            },
            23,
            false,
        );
        assert_eq!(response.protocol_version, 7);
        assert_eq!(response.checkpoint_instance_id, None);
        assert_eq!(response.movement_generation, Some(23));
    }

    #[test]
    fn test_previous_scanner_activity_response_omits_dirty_usage_fields() {
        let response = previous_scanner_activity_response(17, [7; 32], true);

        assert_eq!(response.protocol_version, SCANNER_ACTIVITY_PREVIOUS_PROTOCOL_VERSION);
        assert_eq!(response.topology_digest.as_ref(), &[7; 32]);
        assert!(response.data_movement_active);
        assert_eq!(response.dirty_usage_generation, 0);
        assert!(!response.dirty_usage_pending);
    }

    #[test]
    fn test_legacy_scanner_activity_response_omits_extended_fields() {
        let response = legacy_scanner_activity_response(17);

        assert_eq!(response.namespace_generation, 17);
        assert_eq!(response.protocol_version, SCANNER_ACTIVITY_LEGACY_PROTOCOL_VERSION);
        assert!(response.topology_digest.is_empty());
        assert!(!response.data_movement_active);
        assert!(response.response_proof.is_empty());
        assert_eq!(response.dirty_usage_generation, 0);
        assert!(!response.dirty_usage_pending);
    }

    #[tokio::test]
    async fn test_signal_service_rejects_non_dynamic_subsystem() {
        let service = create_test_node_service();

        let mut vars = HashMap::new();
        vars.insert(PEER_RESTSIGNAL.to_string(), SERVICE_SIGNAL_RELOAD_DYNAMIC.to_string());
        vars.insert(PEER_RESTSUB_SYS.to_string(), "identity_openid".to_string());

        let request = Request::new(SignalServiceRequest {
            vars: Some(Mss { value: vars }),
        });

        let response = service.signal_service(request).await;
        assert!(response.is_ok());

        let signal_response = response.unwrap().into_inner();
        assert!(!signal_response.success);
        let error_info = signal_response.error_info.expect("expected error info");
        assert!(error_info.contains("unsupported dynamic config subsystem: identity_openid"));
    }

    #[test]
    fn dynamic_config_rpc_allowlist_matches_supported_subsystems() {
        for sub_system in rustfs_config::notify::NOTIFY_SUB_SYSTEMS {
            assert!(super::supports_dynamic_config_rpc(sub_system));
        }
        for sub_system in [
            STORAGE_CLASS_SUB_SYS,
            rustfs_config::audit::AUDIT_WEBHOOK_SUB_SYS,
            rustfs_config::audit::AUDIT_MQTT_SUB_SYS,
            rustfs_config::SCANNER_SUB_SYS,
            rustfs_config::HEAL_SUB_SYS,
        ] {
            assert!(super::supports_dynamic_config_rpc(sub_system));
        }
        assert!(!super::supports_dynamic_config_rpc("identity_openid"));
        // KMS configuration is not a server config subsystem: it converges
        // through its own branch, so it must stay out of this allow-list.
        assert!(!super::supports_dynamic_config_rpc(KMS_SIGNAL_SUBSYSTEM));
    }

    #[tokio::test]
    async fn kms_reload_v5_requires_a_bound_signal_and_an_installed_server() {
        let service = create_test_node_service();
        let signal = || {
            Request::new(SignalServiceRequest {
                vars: Some(Mss {
                    value: HashMap::from([
                        (PEER_RESTSIGNAL.to_string(), SERVICE_SIGNAL_RELOAD_DYNAMIC.to_string()),
                        (PEER_RESTSUB_SYS.to_string(), rustfs_protos::KMS_RELOAD_V5.to_owned()),
                        (PEER_RESTDRY_RUN.to_string(), "false".to_owned()),
                        (rustfs_protos::KMS_RELOAD_CHALLENGE.to_owned(), uuid::Uuid::new_v4().to_string()),
                        (rustfs_protos::KMS_RELOAD_PROOF.to_owned(), "0".repeat(64)),
                    ]),
                }),
            })
        };
        let error = service.signal_service(signal()).await.expect_err("unsigned reload");
        assert_eq!(error.code(), tonic::Code::PermissionDenied);
        let mut bound = signal();
        let body = bound.get_ref().canonical_body().expect("canonical signal");
        set_tonic_canonical_body_digest(&mut bound, &body).expect("bind signal");
        mark_v2_authenticated(&mut bound);
        let response = service
            .signal_service(bound)
            .await
            .expect("uninstalled response")
            .into_inner();
        assert!(!response.success);
        assert!(response.error_info.is_none() && response.config_fingerprint.is_none());
        let mut changed = signal();
        set_tonic_canonical_body_digest(&mut changed, &body).expect("old digest");
        mark_v2_authenticated(&mut changed);
        let error = service.signal_service(changed).await.expect_err("wrong challenge");
        assert_eq!(error.code(), tonic::Code::PermissionDenied);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_signal_service_kms_dry_run_reports_without_reconfiguring() {
        let service = create_test_node_service();

        let mut vars = HashMap::new();
        vars.insert(PEER_RESTSIGNAL.to_string(), SERVICE_SIGNAL_RELOAD_DYNAMIC.to_string());
        vars.insert(PEER_RESTSUB_SYS.to_string(), KMS_SIGNAL_SUBSYSTEM.to_string());
        vars.insert(PEER_RESTDRY_RUN.to_string(), true.to_string());

        let response = service
            .signal_service(Request::new(SignalServiceRequest {
                vars: Some(Mss { value: vars }),
            }))
            .await
            .expect("KMS capability probe should return a response")
            .into_inner();

        // A probe must answer even where no configuration was ever applied:
        // that answer is what makes an unconfigured node visible as divergent.
        assert!(response.success, "new nodes must advertise KMS config convergence support");
        assert!(response.error_info.is_none());
        assert_eq!(response.protocol_version, rustfs_protos::DYNAMIC_CONFIG_PROTOCOL_VERSION);
        assert_eq!(
            response.config_fingerprint,
            super::current_kms_config_fingerprint().await,
            "a probe must report the configuration this node is running"
        );
    }

    #[tokio::test]
    async fn test_signal_service_dry_run_accepts_notify_without_runtime_mutation() {
        let service = create_test_node_service();

        let mut vars = HashMap::new();
        vars.insert(PEER_RESTSIGNAL.to_string(), SERVICE_SIGNAL_RELOAD_DYNAMIC.to_string());
        vars.insert(PEER_RESTSUB_SYS.to_string(), rustfs_config::notify::NOTIFY_WEBHOOK_SUB_SYS.to_string());
        vars.insert(PEER_RESTDRY_RUN.to_string(), true.to_string());

        let response = service
            .signal_service(Request::new(SignalServiceRequest {
                vars: Some(Mss { value: vars }),
            }))
            .await
            .expect("notify capability probe should return a response")
            .into_inner();

        assert!(response.success, "new nodes must advertise notify lifecycle reload support");
        assert!(response.error_info.is_none());
        assert_eq!(response.protocol_version, rustfs_protos::DYNAMIC_CONFIG_PROTOCOL_VERSION);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_signal_service_refresh_config_requires_object_layer() {
        let service = create_test_node_service();

        let mut vars = HashMap::new();
        vars.insert(PEER_RESTSIGNAL.to_string(), SERVICE_SIGNAL_REFRESH_CONFIG.to_string());

        let request = Request::new(SignalServiceRequest {
            vars: Some(Mss { value: vars }),
        });

        let response = service.signal_service(request).await;
        assert!(response.is_ok());

        let signal_response = response.unwrap().into_inner();
        assert!(!signal_response.success);
        let error_info = signal_response.error_info.expect("expected error info");
        assert_eq!(error_info, "runtime config snapshot reload failed");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_signal_service_reload_dynamic_requires_object_layer() {
        let service = create_test_node_service();

        let mut vars = HashMap::new();
        vars.insert(PEER_RESTSIGNAL.to_string(), SERVICE_SIGNAL_RELOAD_DYNAMIC.to_string());
        vars.insert(PEER_RESTSUB_SYS.to_string(), STORAGE_CLASS_SUB_SYS.to_string());

        let request = Request::new(SignalServiceRequest {
            vars: Some(Mss { value: vars }),
        });

        let response = service.signal_service(request).await;
        assert!(response.is_ok());

        let signal_response = response.unwrap().into_inner();
        assert!(!signal_response.success);
        let error_info = signal_response.error_info.expect("expected error info");
        assert_eq!(error_info, format!("dynamic config reload failed for {STORAGE_CLASS_SUB_SYS}"));
    }

    fn assert_unimplemented_status<T>(response: Result<Response<T>, Status>, method: &str) {
        let err = match response {
            Ok(_) => panic!("unimplemented RPC should return an error status"),
            Err(err) => err,
        };
        assert_eq!(err.code(), tonic::Code::Unimplemented);
        assert!(
            err.message().contains(method),
            "expected method name in status message, got {:?}",
            err.message()
        );
    }

    #[tokio::test]
    async fn test_unimplemented_rpcs_return_status() {
        let service = create_test_node_service();

        assert_unimplemented_status(
            service.start_profiling(Request::new(StartProfilingRequest::default())).await,
            "start_profiling",
        );
        assert_unimplemented_status(
            service
                .download_profile_data(Request::new(DownloadProfileDataRequest::default()))
                .await,
            "download_profile_data",
        );
        let bucket_stats_err = service
            .get_bucket_stats(Request::new(GetBucketStatsDataRequest::default()))
            .await
            .expect_err("empty bucket statistics request should fail");
        assert_eq!(bucket_stats_err.code(), tonic::Code::InvalidArgument);
        assert_unimplemented_status(
            service.get_sr_metrics(Request::new(GetSrMetricsDataRequest::default())).await,
            "get_sr_metrics",
        );
        assert_unimplemented_status(
            service
                .get_all_bucket_stats(Request::new(GetAllBucketStatsRequest::default()))
                .await,
            "get_all_bucket_stats",
        );
        let heal_status = service
            .background_heal_status(Request::new(BackgroundHealStatusRequest::default()))
            .await
            .expect("implemented heal status RPC should return a response")
            .into_inner();
        assert!(!heal_status.success);
        assert_eq!(heal_status.error_info.as_deref(), Some("storage layer not initialized"));
        assert_unimplemented_status(
            service
                .get_metacache_listing(Request::new(GetMetacacheListingRequest::default()))
                .await,
            "get_metacache_listing",
        );
        assert_unimplemented_status(
            service
                .update_metacache_listing(Request::new(UpdateMetacacheListingRequest::default()))
                .await,
            "update_metacache_listing",
        );
    }

    async fn connect_test_node_service_client() -> Option<NodeServiceClient<tonic::transport::Channel>> {
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return None,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = listener.local_addr().expect("listener local address should be available");
        let service = create_test_node_service();

        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(NodeServiceServer::new(service))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });

        Some(
            NodeServiceClient::connect(format!("http://{addr}"))
                .await
                .expect("node service test client should connect"),
        )
    }

    async fn connect_test_heal_control_client() -> Option<HealControlServiceClient<tonic::transport::Channel>> {
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return None,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = listener.local_addr().expect("listener local address should be available");

        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(
                    HealControlServiceServer::new(make_heal_control_server())
                        .max_decoding_message_size(rustfs_protos::HEAL_CONTROL_RPC_MAX_MESSAGE_SIZE)
                        .max_encoding_message_size(rustfs_protos::HEAL_CONTROL_RPC_MAX_MESSAGE_SIZE),
                )
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .expect("heal control test server should run");
        });

        Some(
            HealControlServiceClient::connect(format!("http://{addr}"))
                .await
                .expect("heal control test client should connect"),
        )
    }

    #[tokio::test]
    async fn scoped_dirty_usage_transport_rejects_oversized_unknown_and_duplicate_fields() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind scoped ACK transport test");
        let addr = listener.local_addr().expect("test listener address");
        let (shutdown, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(super::make_scanner_control_server())
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
                .expect("scoped ACK transport server");
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .http2_prior_knowledge()
            .build()
            .expect("HTTP/2 client");
        let limit = rustfs_protos::scoped_dirty_usage::SCOPED_DIRTY_USAGE_MAX_REQUEST_BYTES as usize;
        for tag in [0x78, 0x0a] {
            // Unknown varint field 15, or repeated empty singular challenge:
            // both decode to a tiny default struct despite the large wire body.
            for oversized in [false, true] {
                let mut payload = [tag, 0].repeat(if oversized { (limit - 4) / 2 } else { limit / 2 });
                if oversized {
                    // Unknown fixed32 field 15 makes a valid cap+1 protobuf.
                    payload.extend_from_slice(&[0x7d, 0, 0, 0, 0]);
                }
                assert_eq!(payload.len(), limit + usize::from(oversized));
                let mut frame = vec![0];
                frame.extend_from_slice(&u32::try_from(payload.len()).expect("bounded test payload").to_be_bytes());
                frame.extend_from_slice(&payload);
                let response = client
                    .post(format!("http://{addr}/node_service.ScannerControlService/ScannerScopedDirtyUsageAck"))
                    .header("content-type", "application/grpc")
                    .header("te", "trailers")
                    .body(frame)
                    .send()
                    .await
                    .expect("send raw protobuf frame");
                let status = response.headers().get("grpc-status").expect("gRPC failure status");
                assert_eq!(
                    status.to_str().expect("status text"),
                    if oversized { "11" } else { "3" },
                    "cap+1 must fail in the codec, while cap bytes reach request validation"
                );
            }
        }
        drop(client);
        shutdown.send(()).expect("stop test server");
        server.await.expect("join test server");
    }

    #[tokio::test]
    async fn heal_control_transport_enforces_codec_limit_and_fails_closed() {
        let Some(mut client) = connect_test_heal_control_client().await else {
            return;
        };
        let mut request = heal_control_request(b"query");
        let body = rustfs_protos::canonical_heal_control_request_body(
            rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            "fingerprint",
            b"query",
        )
        .expect("small request should encode");
        set_tonic_canonical_body_digest(&mut request, &body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut request);
        let rejected = client
            .heal_control(request)
            .await
            .expect_err("invalid command must fail closed");
        assert_eq!(rejected.code(), tonic::Code::FailedPrecondition);

        let max_command = vec![0; HEAL_CONTROL_PAYLOAD_MAX_SIZE];
        let mut max_request = heal_control_request(&max_command);
        let max_body = rustfs_protos::canonical_heal_control_request_body(
            rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            "fingerprint",
            &max_command,
        )
        .expect("maximum request should encode");
        set_tonic_canonical_body_digest(&mut max_request, &max_body).expect("digest metadata should encode");
        mark_v2_authenticated(&mut max_request);
        let rejected = client
            .heal_control(max_request)
            .await
            .expect_err("maximum valid transport payload must reach validation");
        assert_eq!(rejected.code(), tonic::Code::FailedPrecondition);

        let oversized = Request::new(HealControlRequest {
            version: rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION,
            topology_fingerprint: "fingerprint".to_string(),
            command: Bytes::from(vec![0; rustfs_protos::HEAL_CONTROL_RPC_MAX_MESSAGE_SIZE]),
        });
        let rejected = client
            .heal_control(oversized)
            .await
            .expect_err("oversized protobuf message must fail in codec");
        assert_eq!(rejected.code(), tonic::Code::OutOfRange);
    }

    #[tokio::test]
    async fn test_write_stream_unimplemented() {
        let Some(mut client) = connect_test_node_service_client().await else {
            return;
        };
        let request = tokio_stream::iter([WriteRequest::default()]);

        let response = client.write_stream(request).await;

        let err = response.expect_err("write_stream should return unimplemented status");
        assert_eq!(err.code(), tonic::Code::Unimplemented);
        assert!(err.message().contains("write_stream"));
    }

    #[tokio::test]
    async fn test_read_at_unimplemented() {
        let Some(mut client) = connect_test_node_service_client().await else {
            return;
        };
        let request = tokio_stream::iter([ReadAtRequest::default()]);

        let response = client.read_at(request).await;

        let err = response.expect_err("read_at should return unimplemented status");
        assert_eq!(err.code(), tonic::Code::Unimplemented);
        assert!(err.message().contains("read_at"));
    }

    #[tokio::test]
    async fn test_node_service_debug() {
        let service = create_test_node_service();
        let debug_str = format!("{service:?}");
        assert!(debug_str.contains("NodeService"));
    }

    #[tokio::test]
    async fn test_node_service_creation() {
        let service1 = make_server();
        let service2 = make_server();

        // Both services should be created successfully
        assert!(format!("{service1:?}").contains("NodeService"));
        assert!(format!("{service2:?}").contains("NodeService"));
    }

    #[tokio::test]
    async fn test_find_disk_method() {
        let service = create_test_node_service();
        let disk = service.find_disk("non-existent-disk").await.expect("RPC admission");
        // Should return None for non-existent disk
        assert!(disk.is_none());
    }

    #[tokio::test]
    async fn test_get_metrics_invalid_metric_type() {
        let service = create_test_node_service();
        let request = Request::new(GetMetricsRequest {
            metric_type: Bytes::from(vec![0x00u8, 0x01u8]), // Invalid rmp data
            opts: Bytes::new(),                             // Valid or invalid
        });
        let response = service.get_metrics(request).await.unwrap().into_inner();
        assert!(!response.success);
        assert!(response.error_info.is_some());
    }

    #[tokio::test]
    async fn test_get_metrics_invalid_opts() {
        let service = create_test_node_service();
        // Serialize a valid MetricType
        let metric_type = MetricType::DISK;
        let metric_type_bytes = rmp_serde::to_vec(&metric_type).unwrap();

        let request = Request::new(GetMetricsRequest {
            metric_type: Bytes::from(metric_type_bytes),
            opts: Bytes::from(vec![0x00u8, 0x01u8]), // Invalid rmp data
        });
        let response = service.get_metrics(request).await.unwrap().into_inner();
        assert!(!response.success);
        assert!(response.error_info.is_some());
    }
}
