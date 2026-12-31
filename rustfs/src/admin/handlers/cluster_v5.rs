// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Read-only cluster projections. Only independently authorized sections may contribute data.

use super::usage_v5;
use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials_with_context, authorize_admin_envelope_with_context_and_scope,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, DefaultAdminUsecase, app_context_from_envelope};
use crate::admin::storage_api::cluster::{CapabilityState, ClusterControlPlane, get_online_offline_disks_stats};
use crate::admin::storage_api::contract::admin::StorageAdminApi;
use crate::admin::storage_api::runtime::EndpointServerPools;
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use jiff::Timestamp;
use matchit::Params;
use rustfs_data_usage::{CapacityObservationStatus, DataUsageInfo};
use rustfs_madmin::{BackendByte, Disk, StorageInfo};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::OnceCell;
use tokio::time::timeout;
use uuid::Uuid;

pub(super) mod detail;

pub(super) struct GetClusterV5Handler;
pub(super) struct GetStorageV5Handler;
pub(super) struct GetClusterSnapshotV5Handler;

// Stay below the status page deadline even if a peer or an auxiliary dependency stalls.
const SECTION_TIMEOUT: Duration = Duration::from_secs(12);
const INVENTORY_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Default, Debug, PartialEq, Eq)]
struct Sections {
    system: bool,
    storage: bool,
    usage: bool,
}

impl Sections {
    fn parse(query: Option<&str>) -> S3Result<Self> {
        let mut sections = Self::default();
        let Some(query) = query.filter(|query| !query.is_empty()) else {
            sections.system = true;
            return Ok(sections);
        };
        for item in query.split('&') {
            match item {
                "sections=system" if !sections.system => sections.system = true,
                "sections=storage" if !sections.storage => sections.storage = true,
                "sections=usage" if !sections.usage => sections.usage = true,
                _ => return Err(s3_error!(InvalidArgument, "invalid or repeated cluster section")),
            }
        }
        Ok(sections)
    }
}

pub(super) fn no_query(req: &AdminRequest) -> S3Result<()> {
    if req.uri().query().is_some_and(|query| !query.is_empty()) {
        return Err(s3_error!(InvalidArgument, "unexpected query parameters"));
    }
    Ok(())
}

pub(super) async fn authorize(req: &AdminRequest, action: AdminAction) -> S3Result<Arc<AppContext>> {
    authorize_with_credentials(req, action).await.map(|(context, _)| context)
}

pub(super) async fn authorize_with_credentials(
    req: &AdminRequest,
    action: AdminAction,
) -> S3Result<(Arc<AppContext>, rustfs_credentials::Credentials)> {
    authorize_with_scope(req, action, AdminResourceScope::bucket("")).await
}

/// Resolve the caller before reading a bounded selector from a body or stored record.
/// The handler must still authorize the resolved resource before returning data or mutating it.
pub(super) async fn authenticate(req: &AdminRequest) -> S3Result<(Arc<AppContext>, rustfs_credentials::Credentials)> {
    let context = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let input = req
        .credentials()
        .ok_or_else(|| s3_error!(InvalidRequest, "authentication required"))?;
    let (credential, _) = authenticate_envelope_credentials_with_context(input, req.envelope()).await?;
    if !app_context_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, &context)) {
        return Err(s3_error!(ServiceUnavailable));
    }
    Ok((context, credential))
}

pub(super) async fn authorize_with_scope(
    req: &AdminRequest,
    action: AdminAction,
    scope: AdminResourceScope<'_>,
) -> S3Result<(Arc<AppContext>, rustfs_credentials::Credentials)> {
    let context = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let credential =
        authorize_admin_envelope_with_context_and_scope(req.envelope(), vec![Action::AdminAction(action)], scope).await?;
    if !app_context_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, &context)) {
        return Err(s3_error!(ServiceUnavailable));
    }
    Ok((context, credential))
}

fn identity_hash(domain: &str, deployment: Uuid, key: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(domain.as_bytes());
    hash.update(deployment.as_bytes());
    hash.update(key.as_bytes());
    faster_hex::hex_string(&hash.finalize())
}

#[derive(Serialize)]
struct ResourceRef {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    frozen: Option<bool>,
}

fn node_ref(deployment: Uuid, endpoint: &str, generation: u64, boot: Option<SystemTime>) -> ResourceRef {
    let name = format!("nodes/{}", identity_hash("node", deployment, endpoint));
    // Neither a peer's uptime nor its address identifies the current process incarnation.
    let etag = boot.and_then(|time| time.duration_since(UNIX_EPOCH).ok()).map(|start| {
        let value = identity_hash("node-generation", deployment, &format!("{name}/{generation}/{}", start.as_nanos()));
        format!("\"{value}\"")
    });
    ResourceRef {
        name,
        etag,
        frozen: None,
    }
}

// Keep the process identity used by existing diagnostic jobs independent
// from the changing state and precondition of a node-control request.
fn control_ref(mut reference: ResourceRef, revision: u64) -> ResourceRef {
    reference.frozen = Some(revision & 1 != 0);
    if revision != 0
        && let Some(etag) = &mut reference.etag
    {
        let digest = Sha256::digest(format!("node-freeze/{etag}/{revision}"));
        *etag = format!("\"{}\"", faster_hex::hex_string(&digest));
    }
    reference
}

pub(super) fn local_control_generation(context: &AppContext, revision: u64) -> S3Result<(String, String)> {
    let reference = control_ref(local_node_reference(context)?, revision);
    Ok((reference.name, reference.etag.ok_or_else(|| s3_error!(ServiceUnavailable))?))
}

/// Use the same node identity as GetCluster without sampling remote storage.
pub(super) fn local_node_name(context: &AppContext) -> S3Result<String> {
    Ok(local_node_reference(context)?.name)
}

pub(super) fn local_node_generation(context: &AppContext) -> S3Result<(String, String)> {
    let reference = local_node_reference(context)?;
    let etag = reference.etag.ok_or_else(|| s3_error!(ServiceUnavailable))?;
    Ok((reference.name, etag))
}

fn local_node_reference(context: &AppContext) -> S3Result<ResourceRef> {
    let store = context.object_store();
    let generation = store.topology_generation();
    let endpoints = store.instance_endpoints().ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let members = ClusterControlPlane::new(endpoints).membership_snapshot();
    let mut local = members.nodes.iter().filter(|member| member.is_local);
    let node = local.next().ok_or_else(|| s3_error!(ServiceUnavailable))?;
    if store.id.is_nil() || node.node_id.is_empty() || local.next().is_some() || generation != store.topology_generation() {
        return Err(s3_error!(ServiceUnavailable));
    }
    Ok(node_ref(store.id, &node.node_id, generation, context.boot_time().get()))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Cluster {
    name: &'static str,
    deployment_id: Uuid,
    version: String,
    state: &'static str,
    nodes: Vec<ResourceRef>,
    etag: String,
}

struct SystemSample {
    cluster: Cluster,
    generation: u64,
    inventory: Vec<Value>,
    unreachable: Vec<String>,
}

async fn read_cluster(req: &AdminRequest, read: Option<&InventoryRead>) -> S3Result<SystemSample> {
    let context = authorize(req, AdminAction::ServerInfoAdminAction).await?;
    let store = context.object_store();
    let generation = store.topology_generation();
    let endpoints = store.instance_endpoints().ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let health = ClusterControlPlane::new(endpoints).peer_health_snapshot();
    if store.id.is_nil() || health.peers.is_empty() || generation != store.topology_generation() {
        return Err(s3_error!(ServiceUnavailable));
    }
    let version = crate::update::current_version_check_snapshot().current_version;
    let mut nodes = Vec::with_capacity(health.peers.len());
    let mut inventory = Vec::with_capacity(health.peers.len());
    let mut unreachable = Vec::new();
    let mut unknown = false;
    let mut revision = Sha256::new();
    revision.update(store.id.as_bytes());
    revision.update(generation.to_be_bytes());
    for peer in health.peers {
        let boot = if peer.is_local { context.boot_time().get() } else { None };
        let mut reference = node_ref(store.id, &peer.node_id, generation, boot);
        if peer.is_local {
            let freeze = context.s3_freeze_revision();
            reference = control_ref(reference, freeze);
            revision.update(freeze.to_be_bytes());
        }
        revision.update(reference.name.as_bytes());
        // The control plane distinguishes an observed unreachable peer from an unsampled one.
        let state = match peer.status.state {
            CapabilityState::Supported => "ONLINE",
            CapabilityState::Unknown => {
                unreachable.push(reference.name.clone());
                "OFFLINE"
            }
            _ => {
                unknown = true;
                "UNKNOWN"
            }
        };
        let mut item = json!({"node": reference.name, "endpoint": peer.node_id, "state": state});
        if peer.is_local {
            item["version"] = json!(version);
            if let Some(elapsed) = boot.and_then(|start| start.elapsed().ok()) {
                item["uptime"] = json!(format!("{}s", elapsed.as_secs()));
            }
        }
        nodes.push(reference);
        inventory.push(item);
    }
    let state = if !unreachable.is_empty() {
        "DEGRADED"
    } else if unknown {
        "UNKNOWN"
    } else {
        "ONLINE"
    };
    if let Some(read) = read {
        // Drive details are optional. A slow inventory cannot erase the node list.
        let _ = inventory_read(read, &context).await;
        if generation != store.topology_generation() {
            return Err(s3_error!(ServiceUnavailable));
        }
    }
    Ok(SystemSample {
        cluster: Cluster {
            name: "cluster",
            deployment_id: store.id,
            version,
            state,
            nodes,
            etag: format!("\"{}\"", faster_hex::hex_string(&revision.finalize())),
        },
        generation,
        inventory,
        unreachable,
    })
}

struct DiskInventory {
    deployment: Uuid,
    generation: u64,
    endpoints: Arc<EndpointServerPools>,
    info: StorageInfo,
    // Same order as info.disks. Neither configured paths nor peer-provided URLs cross the wire.
    hosts: Vec<String>,
}

impl DiskInventory {
    async fn collect(context: &AppContext) -> Option<Self> {
        let store = context.object_store();
        let generation = store.topology_generation();
        let endpoints = store.instance_endpoint_snapshot()?;
        let distributed = endpoints
            .0
            .iter()
            .any(|pool| pool.endpoints.as_ref().iter().any(|ep| !ep.is_local));
        let peers = if distributed {
            context.notification_system().handle()
        } else {
            None
        };
        let inventory = match peers {
            Some(peers) => timeout(Duration::from_secs(8), peers.storage_info(store.as_ref())).await.ok(),
            None => None,
        };
        let info = match inventory {
            Some(info) => info,
            None => StorageAdminApi::local_storage_info_with_metrics(store.as_ref(), false).await,
        };
        if store.id.is_nil() || store.topology_generation() != generation {
            return None;
        }
        Self::from_storage(store.id, generation, endpoints, info)
    }

    fn from_storage(
        deployment: Uuid,
        generation: u64,
        endpoints: Arc<EndpointServerPools>,
        mut info: StorageInfo,
    ) -> Option<Self> {
        let mut reports = HashMap::new();
        for disk in info.disks.drain(..) {
            let slot = (disk.pool_index, disk.set_index, disk.disk_index, disk.endpoint.clone());
            // Conflicting reports for a single slot cannot establish its identity.
            reports.entry(slot).and_modify(|report| *report = None).or_insert(Some(disk));
        }
        let mut hosts = Vec::new();
        for (pool_index, pool) in endpoints.0.iter().enumerate() {
            if pool.drives_per_set == 0 || pool.set_count.checked_mul(pool.drives_per_set)? != pool.endpoints.as_ref().len() {
                return None;
            }
            for (index, endpoint) in pool.endpoints.as_ref().iter().enumerate() {
                let slot = (
                    i32::try_from(pool_index).ok()?,
                    i32::try_from(index / pool.drives_per_set).ok()?,
                    i32::try_from(index % pool.drives_per_set).ok()?,
                    endpoint.to_string(),
                );
                let mut disk = reports.remove(&slot).flatten().unwrap_or_else(|| Disk {
                    pool_index: slot.0,
                    set_index: slot.1,
                    disk_index: slot.2,
                    endpoint: slot.3,
                    state: "unknown".to_owned(),
                    ..Default::default()
                });
                if disk.state.is_empty() {
                    disk.state = "unknown".to_owned();
                }
                let host = endpoint.host_port();
                hosts.push(if host.is_empty() { "local".to_owned() } else { host });
                info.disks.push(disk);
            }
        }
        if hosts.is_empty() {
            return None;
        }
        let (online, offline, _) = get_online_offline_disks_stats(&info.disks);
        info.backend.online_disks = online;
        info.backend.offline_disks = offline;
        Some(Self {
            deployment,
            generation,
            endpoints,
            info,
            hosts,
        })
    }

    fn storage(&self) -> Storage {
        let backend = &self.info.backend;
        let mut usage = DataUsageInfo::default();
        DefaultAdminUsecase::apply_storage_capacity(&mut usage, &self.info, Some(&self.endpoints));
        let total = usage.total_capacity_status.unwrap_or_default();
        let used = usage.used_free_capacity_status.unwrap_or_default();
        let online = backend.online_disks.sum();
        let offline = backend.offline_disks.sum();
        let mut value = json!({
            "name": "storage",
            "onlineDisks": online,
            "offlineDisks": offline,
            "unknownDisks": self.info.disks.len() - online - offline,
            "totalCapacityStatus": capacity_status(total),
            "usedFreeCapacityStatus": capacity_status(used),
            "backendType": match backend.backend_type {
                BackendByte::FS => "FS",
                BackendByte::Erasure => "ERASURE",
                BackendByte::Unknown => "UNKNOWN",
            },
            "totalDrivesPerSet": backend.drives_per_set,
            "totalSets": backend.total_sets,
        });
        if let Some(parity) = backend.standard_sc_parity {
            value["standardSCParity"] = json!(parity);
        }
        if let Some(parity) = backend.rr_sc_parity {
            value["rrSCParity"] = json!(parity);
        }
        if total != CapacityObservationStatus::Unknown {
            value["totalBytes"] = json!(usage.total_capacity.to_string());
        }
        if used != CapacityObservationStatus::Unknown {
            value["usedBytes"] = json!(usage.total_used_capacity.to_string());
            value["freeBytes"] = json!(usage.total_free_capacity.to_string());
        }
        Storage {
            value,
            partial: self.info.disks.len() != online + offline
                || [total, used]
                    .iter()
                    .any(|state| matches!(state, CapacityObservationStatus::Partial | CapacityObservationStatus::Unknown)),
            cached: [total, used].contains(&CapacityObservationStatus::Cached),
            sample_time: self
                .info
                .disks
                .iter()
                .filter_map(|disk| disk.capacity_observation_age_seconds)
                .max()
                .and_then(|age| Timestamp::now().checked_sub(Duration::from_secs(age)).ok())
                .unwrap_or_else(Timestamp::now),
        }
    }

    fn fill_inventory(&self, system: &mut SystemSample, include_capacity: bool) -> bool {
        if system.cluster.deployment_id != self.deployment || system.generation != self.generation {
            return false;
        }
        let mut nodes = HashMap::<&str, Vec<Value>>::new();
        let mut complete = true;
        for (host, disk) in self.hosts.iter().zip(&self.info.disks) {
            let state = if disk.state == "unknown" {
                "UNKNOWN"
            } else if self.info.backend.online_disks.0.get(&disk.endpoint) == Some(&1) {
                "ONLINE"
            } else {
                "OFFLINE"
            };
            let mut drive = json!({"state":state, "poolIndex":disk.pool_index, "setIndex":disk.set_index});
            if let Ok(id) = Uuid::parse_str(&disk.uuid)
                && !id.is_nil()
            {
                drive["id"] = json!(identity_hash("drive", self.deployment, &id.to_string()));
            } else {
                complete = false;
            }
            // Only a live probe observes these booleans. Missing drives and
            // capacity-only snapshots leave both fields at their defaults.
            if state != "UNKNOWN" && disk.capacity_observation_source.as_deref() == Some("live_probe") {
                drive["healing"] = json!(disk.healing);
                drive["rootDisk"] = json!(disk.root_disk);
            } else {
                complete = false;
            }
            if include_capacity
                && disk.has_capacity_observation()
                && disk.available_space <= disk.total_space
                && disk.used_space <= disk.total_space
            {
                drive["totalBytes"] = json!(disk.total_space.to_string());
                drive["freeBytes"] = json!(disk.available_space.to_string());
                drive["usedBytes"] = json!(disk.used_space.to_string());
                if let Some(source @ ("live_probe" | "snapshot")) = disk.capacity_observation_source.as_deref() {
                    drive["capacityObservationSource"] = json!(source);
                }
            }
            nodes.entry(host).or_default().push(drive);
        }
        for node in &mut system.inventory {
            if let Some(drives) = node["endpoint"].as_str().and_then(|host| nodes.remove(host)) {
                node["onlineDisks"] = json!(drives.iter().filter(|d| d["state"] == "ONLINE").count());
                node["offlineDisks"] = json!(drives.iter().filter(|d| d["state"] == "OFFLINE").count());
                node["drives"] = Value::Array(drives);
            } else {
                complete = false;
            }
        }
        complete && nodes.is_empty()
    }
}

fn capacity_status(status: CapacityObservationStatus) -> &'static str {
    match status {
        CapacityObservationStatus::Live => "LIVE",
        CapacityObservationStatus::Cached => "CACHED",
        CapacityObservationStatus::Partial => "PARTIAL",
        CapacityObservationStatus::Unknown => "UNKNOWN",
    }
}

struct Storage {
    value: Value,
    partial: bool,
    cached: bool,
    sample_time: Timestamp,
}

type InventoryRead = OnceCell<Option<DiskInventory>>;

async fn inventory_read<'a>(read: &'a InventoryRead, context: &AppContext) -> Option<&'a DiskInventory> {
    read.get_or_init(|| async {
        timeout(INVENTORY_TIMEOUT, DiskInventory::collect(context))
            .await
            .ok()
            .flatten()
    })
    .await
    .as_ref()
}

async fn read_storage(req: &AdminRequest, read: &InventoryRead) -> S3Result<Storage> {
    let context = authorize(req, AdminAction::StorageInfoAdminAction).await?;
    let disks = inventory_read(read, &context)
        .await
        .ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let store = context.object_store();
    if disks.deployment != store.id || disks.generation != store.topology_generation() {
        return Err(s3_error!(ServiceUnavailable));
    }
    Ok(disks.storage())
}

enum Section<T> {
    Omitted,
    Disabled,
    Denied,
    Unavailable,
    Unknown,
    Available(T),
}

impl<T> Section<T> {
    fn state(&self) -> Option<&'static str> {
        Some(match self {
            Self::Omitted => return None,
            Self::Disabled => "UNSUPPORTED",
            Self::Denied => "PERMISSION_DENIED",
            Self::Unavailable => "UNAVAILABLE",
            Self::Unknown => "UNKNOWN",
            Self::Available(_) => "AVAILABLE",
        })
    }

    fn take(self, response: &mut Value, key: &str) -> Option<T> {
        response[key] = json!({"state": self.state()?});
        if let Self::Available(value) = self {
            return Some(value);
        }
        response["partial"] = json!(true);
        None
    }
}

async fn read_section<T>(requested: bool, enabled: bool, read: impl Future<Output = S3Result<T>>) -> Section<T> {
    if !requested {
        return Section::Omitted;
    }
    if !enabled {
        return Section::Disabled;
    }
    match timeout(SECTION_TIMEOUT, read).await {
        Ok(Ok(value)) => Section::Available(value),
        Ok(Err(err)) if err.code() == &S3ErrorCode::AccessDenied => Section::Denied,
        _ => Section::Unavailable,
    }
}

fn snapshot(
    system: Section<SystemSample>,
    storage: Section<Storage>,
    usage: Section<usage_v5::DataUsage>,
    disks: Option<&DiskInventory>,
) -> S3Result<Value> {
    let usage = match usage {
        Section::Available(sample) if !sample.has_sample() => Section::Unknown,
        other => other,
    };
    let states = [system.state(), storage.state(), usage.state()];
    if !states.contains(&Some("AVAILABLE")) {
        if states.contains(&Some("UNAVAILABLE")) || states.contains(&Some("UNKNOWN")) {
            return Err(s3_error!(ServiceUnavailable));
        }
        if states.contains(&Some("PERMISSION_DENIED")) {
            return Err(s3_error!(AccessDenied));
        }
        return Err(s3_error!(NoSuchResource));
    }
    let mut result = json!({"name": "clusterSnapshot", "sampleTime": Timestamp::now(), "partial": false});
    let system = system.take(&mut result, "systemStatus");
    let storage = storage.take(&mut result, "storageStatus");
    let usage = usage.take(&mut result, "usageStatus");
    if let Some(mut system) = system {
        let complete = disks.is_some_and(|report| report.fill_inventory(&mut system, storage.is_some()));
        if !complete || system.cluster.state == "UNKNOWN" || !system.unreachable.is_empty() {
            result["partial"] = json!(true);
        }
        result["systemStatus"]["sampleTime"] = result["sampleTime"].clone();
        result["systemStatus"]["etag"] = json!(system.cluster.etag);
        result["system"] = json!(system.cluster);
        result["inventory"] = Value::Array(system.inventory);
        result["unreachable"] = json!(system.unreachable);
    }
    if let Some(storage) = storage {
        if storage.partial {
            result["partial"] = json!(true);
        }
        result["storageStatus"]["sampleTime"] = json!(storage.sample_time);
        if storage.cached {
            result["storageStatus"]["stale"] = json!(true);
        }
        result["storage"] = storage.value;
    }
    if let Some(usage) = usage {
        if usage.partial {
            result["partial"] = json!(true);
        }
        if let Some(time) = &usage.sample_time {
            result["usageStatus"]["sampleTime"] = json!(time);
        }
        result["usage"] = json!(usage);
    }
    Ok(result)
}

#[async_trait::async_trait]
impl Operation for GetClusterV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if detail::requested(&req)? {
            return detail::system(&req, false).await;
        }
        no_query(&req)?;
        owned_json_response(StatusCode::OK, &read_cluster(&req, None).await?.cluster)
    }
}

#[async_trait::async_trait]
impl Operation for GetStorageV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if detail::requested(&req)? {
            return detail::system(&req, true).await;
        }
        no_query(&req)?;
        let storage = read_storage(&req, &InventoryRead::new()).await?;
        owned_json_response(StatusCode::OK, &storage.value)
    }
}

#[async_trait::async_trait]
impl Operation for GetClusterSnapshotV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if detail::requested(&req)? {
            return detail::snapshot(&req).await;
        }
        let sections = Sections::parse(req.uri().query())?;
        let context = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let disabled = req.disabled_v5_methods.as_deref().unwrap_or_default();
        let enabled = |method: &str| !disabled.iter().any(|entry| entry == method);
        let read = InventoryRead::new();
        let (system, storage, usage) = tokio::join!(
            read_section(sections.system, enabled("GetCluster"), read_cluster(&req, Some(&read))),
            read_section(sections.storage, enabled("GetStorage"), read_storage(&req, &read)),
            read_section(sections.usage, enabled("GetDataUsage"), usage_v5::read_usage(&req)),
        );
        // A server slot may have been reloaded while the independent gates were evaluating.
        if !app_context_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, &context)) {
            return Err(s3_error!(ServiceUnavailable));
        }
        let response = snapshot(system, storage, usage, read.get().and_then(Option::as_ref))?;
        owned_json_response(StatusCode::OK, &response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::storage_api::runtime::{Endpoint, PoolEndpoints};
    use rustfs_madmin::BackendInfo;

    #[test]
    fn cluster_sections_default_to_system_and_accept_unique_repeated_keys_in_any_order() {
        let default = Sections::parse(None).unwrap();
        assert!(default.system && !default.usage && !default.storage);
        assert_eq!(Sections::parse(Some("")).unwrap(), default);
        for input in [
            "sections=system&sections=usage&sections=storage",
            "sections=storage&sections=system&sections=usage",
        ] {
            let selected = Sections::parse(Some(input)).unwrap();
            assert!(selected.system && selected.usage && selected.storage);
        }
        for input in [
            "sections=",
            "sections=usage&sections=usage",
            "sections=system,storage",
            "sections=system&",
            "unexpected=system",
        ] {
            assert_eq!(Sections::parse(Some(input)).unwrap_err().code(), &S3ErrorCode::InvalidArgument);
        }
    }

    proptest::proptest! {
        #[test]
        fn cluster_sections_reject_extra_query_items(extra in ".{0,128}") {
            let query = format!("sections=system&sections=usage&sections=storage&{extra}");
            proptest::prop_assert!(Sections::parse(Some(&query)).is_err());
        }
    }

    #[test]
    fn local_node_freeze_etags_change_on_every_transition_and_omit_peer_state() {
        let deployment = Uuid::new_v4();
        let boot = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let node = || node_ref(deployment, "local:9000", 3, Some(boot));
        let start = control_ref(node(), 0);
        let frozen = control_ref(node(), 1);
        let thawed = control_ref(node(), 2);
        let refrozen = control_ref(node(), 3);
        assert_eq!(start.name, refrozen.name);
        assert_eq!(start.etag, node().etag);
        assert_ne!(start.etag, thawed.etag);
        assert_ne!(frozen.etag, thawed.etag);
        assert_ne!(frozen.etag, refrozen.etag);
        assert_eq!(frozen.frozen, Some(true));
        assert_eq!(thawed.frozen, Some(false));
        assert_eq!(json!(node_ref(deployment, "remote:9000", 3, None)).get("frozen"), None);
    }

    #[test]
    fn node_references_bind_deployment_and_process_without_inventing_peer_generations() {
        let deployment = Uuid::new_v4();
        let boot = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let current = node_ref(deployment, "node:9000", 3, Some(boot));
        let next = node_ref(deployment, "node:9000", 3, Some(boot + Duration::from_nanos(1)));
        assert_eq!(current.name, next.name);
        assert_ne!(current.etag, next.etag);
        assert_ne!(current.etag, node_ref(deployment, "node:9000", 4, Some(boot)).etag);
        assert_ne!(current.name, node_ref(Uuid::new_v4(), "node:9000", 3, Some(boot)).name);
        assert_ne!(current.name, node_ref(deployment, "another:9000", 3, Some(boot)).name);
        assert!(node_ref(deployment, "node:9000", 3, None).etag.is_none());
    }

    fn disk_sample() -> DiskInventory {
        let endpoints: Vec<_> = (0..3)
            .map(|i| Endpoint::try_from(format!("http://node:9000/private-{i}").as_str()).unwrap())
            .collect();
        let disk = Disk {
            uuid: Uuid::new_v4().to_string(),
            endpoint: endpoints[0].to_string(),
            drive_path: "/private-drive-path".to_owned(),
            state: "ok".to_owned(),
            total_space: 9_007_199_254_740_993,
            used_space: 9_007_199_254_740_990,
            available_space: 3,
            capacity_observation_source: Some("live_probe".into()),
            ..Default::default()
        };
        let offline = Disk {
            endpoint: endpoints[1].to_string(),
            disk_index: 1,
            state: "offline".into(),
            ..Default::default()
        };
        let replaced = Disk {
            endpoint: "http://old-node:9000/private-drive".into(),
            disk_index: 2,
            ..disk.clone()
        };
        let info = StorageInfo {
            disks: vec![disk, offline, replaced],
            backend: BackendInfo {
                backend_type: BackendByte::Erasure,
                standard_sc_data: vec![2],
                standard_sc_parity: Some(1),
                total_sets: vec![1],
                drives_per_set: vec![3],
                ..Default::default()
            },
            ..Default::default()
        };
        let pools = EndpointServerPools::from(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 3,
            endpoints: endpoints.into(),
            cmd_line: String::new(),
            platform: String::new(),
        }]);
        DiskInventory::from_storage(Uuid::new_v4(), 3, Arc::new(pools), info).unwrap()
    }

    fn system_sample(disks: &DiskInventory) -> SystemSample {
        let node = node_ref(disks.deployment, "node:9000", disks.generation, None);
        let inventory = vec![json!({"node": node.name, "endpoint":"node:9000", "state":"ONLINE"})];
        SystemSample {
            cluster: Cluster {
                name: "cluster",
                deployment_id: disks.deployment,
                version: "test".into(),
                state: "ONLINE",
                nodes: vec![node],
                etag: "\"cluster-etag\"".into(),
            },
            generation: disks.generation,
            inventory,
            unreachable: vec![],
        }
    }

    #[test]
    fn cluster_inventory_omits_paths_counts_missing_slots_and_gates_capacity() {
        let disks = disk_sample();
        let snapshot_for =
            |storage| snapshot(Section::Available(system_sample(&disks)), storage, Section::Omitted, Some(&disks)).unwrap();
        let limited = snapshot_for(Section::Denied);
        assert_eq!(limited["storageStatus"]["state"], "PERMISSION_DENIED");
        assert!(limited.get("storage").is_none());
        assert!(!limited.to_string().contains("Bytes"));
        let full = snapshot_for(Section::Available(disks.storage()));
        assert_eq!(full["partial"], true);
        let storage = &full["storage"];
        assert_eq!(storage["onlineDisks"], 1);
        assert_eq!(storage["offlineDisks"], 1);
        assert_eq!(storage["unknownDisks"], 1);
        assert_eq!(storage["totalBytes"], "9007199254740993");
        assert_eq!(storage["usedBytes"], "9007199254740990");
        assert_eq!(storage["totalCapacityStatus"], "PARTIAL");
        let drives = &full["inventory"][0]["drives"];
        for (disk, row) in disks.info.disks.iter().zip(drives.as_array().unwrap()) {
            assert_eq!(row["poolIndex"], disk.pool_index);
            assert_eq!(row["setIndex"], disk.set_index);
        }
        assert_eq!(drives[0]["id"], limited["inventory"][0]["drives"][0]["id"]);
        assert_eq!(drives[0]["totalBytes"], storage["totalBytes"]);
        assert_eq!(drives[0]["healing"], false);
        assert_eq!(drives[0]["rootDisk"], false);
        assert_eq!(drives[1]["state"], "OFFLINE");
        assert!(drives[1].get("healing").is_none() && drives[1].get("rootDisk").is_none());
        assert_eq!(drives[2]["state"], "UNKNOWN");
        assert!(drives[2].get("id").is_none() && drives[2].get("totalBytes").is_none());
        let body = full.to_string();
        assert!(!body.contains("private-") && !body.contains(&disks.info.disks[0].uuid));
    }

    #[tokio::test]
    async fn disabled_cluster_sections_are_never_polled_even_when_requested() {
        let disabled = read_section(true, false, async { panic!("disabled system was sampled") }).await;
        let result = snapshot(disabled, Section::Available(disk_sample().storage()), Section::Omitted, None).unwrap();
        assert_eq!(result["systemStatus"]["state"], "UNSUPPORTED");
        assert!(result.get("system").is_none() && result.get("inventory").is_none());
        assert_eq!(
            snapshot(Section::Disabled, Section::Omitted, Section::Omitted, None)
                .unwrap_err()
                .code(),
            &S3ErrorCode::NoSuchResource
        );
        assert_eq!(
            snapshot(Section::Disabled, Section::Denied, Section::Omitted, None)
                .unwrap_err()
                .code(),
            &S3ErrorCode::AccessDenied
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cluster_slow_section_does_not_erase_other_results_or_read_omitted_sections() {
        let slow = read_section(true, true, std::future::pending::<S3Result<SystemSample>>()).await;
        let omitted = read_section(false, true, async { panic!("unrequested usage was sampled") }).await;
        let result = snapshot(slow, Section::Available(disk_sample().storage()), omitted, None).unwrap();
        assert_eq!(result["partial"], true);
        assert_eq!(result["systemStatus"]["state"], "UNAVAILABLE");
        assert_eq!(result["storageStatus"]["state"], "AVAILABLE");
        assert!(result.get("usageStatus").is_none() && result.get("inventory").is_none());
        assert_eq!(
            snapshot(Section::Denied, Section::Denied, Section::Omitted, None)
                .unwrap_err()
                .code(),
            &S3ErrorCode::AccessDenied
        );
        assert_eq!(
            snapshot(Section::Denied, Section::Unavailable, Section::Omitted, None)
                .unwrap_err()
                .code(),
            &S3ErrorCode::ServiceUnavailable
        );
    }
}
