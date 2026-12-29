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

//! Admin application use-case contracts.

use super::storage_api::admin_usecase::admin::get_server_info;
use super::storage_api::admin_usecase::capacity::{
    DecommissionUnresolvedEntry, PoolAdminDiagnostic, PoolDecommissionInfo, PoolMeta, PoolStatus, RebalStatus, RebalanceMeta,
};
use super::storage_api::admin_usecase::contract::StorageAdminApi;
use super::storage_api::admin_usecase::contract::bucket::{BucketOperations as _, BucketOptions};
use super::storage_api::admin_usecase::data_usage::load_admin_data_usage_with_memory_overlay;
use super::storage_api::admin_usecase::{ECStore, EndpointServerPools, StorageError};
use crate::app::runtime_sources::{
    AppContext, current_app_context, current_endpoints_handle, current_object_store_handle_for_context,
};
use crate::cluster_snapshot::{
    ClusterReadOnlySnapshot, ClusterRuntimeStatusSnapshot, cluster_read_only_snapshot_from_endpoint_pools,
    collect_cluster_read_only_snapshot,
};
use crate::error::ApiError;
use crate::server::collect_dependency_readiness_report as collect_runtime_dependency_readiness_report;
use crate::shared_types::DependencyReadiness;
use rustfs_data_usage::{CapacityObservationStatus, DataUsageInfo};
use rustfs_madmin::{InfoMessage, StorageInfo};
use rustfs_s3_types::S3ErrorCode;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};
use std::time::Duration;
use tracing::{error, warn};

pub type AdminUsecaseResult<T> = Result<T, ApiError>;

const DATA_USAGE_AUXILIARY_TIMEOUT: Duration = Duration::from_secs(2);
type CapacityProbeCache = moka::future::Cache<uuid::Uuid, Arc<StorageInfo>>;
static DATA_USAGE_CAPACITY: LazyLock<CapacityProbeCache> = LazyLock::new(|| {
    moka::future::Cache::builder()
        .max_capacity(16)
        .time_to_live(Duration::from_secs(30))
        .build()
});

async fn data_usage_capacity(
    cache: &CapacityProbeCache,
    store_id: uuid::Uuid,
    probe: impl std::future::Future<Output = StorageInfo>,
) -> Option<Arc<StorageInfo>> {
    let refresh = cache.try_get_with(store_id, async {
        let observed = probe.await;
        if observed.disks.is_empty() {
            Err(())
        } else {
            Ok(Arc::new(observed))
        }
    });
    tokio::time::timeout(DATA_USAGE_AUXILIARY_TIMEOUT, refresh).await.ok()?.ok()
}

fn capacity_observation_status(observed: usize, expected: usize, cached: bool) -> CapacityObservationStatus {
    if observed == 0 {
        CapacityObservationStatus::Unknown
    } else if observed < expected {
        CapacityObservationStatus::Partial
    } else if cached {
        CapacityObservationStatus::Cached
    } else {
        CapacityObservationStatus::Live
    }
}

/// `waitingReason` value reported while a pool is paused on target capacity.
const DECOMMISSION_WAITING_REASON_CAPACITY: &str = "capacity";
const DECOMMISSION_WAITING_REASON_SOURCE_CLEANUP: &str = "source_cleanup";

pub const ADMIN_CLUSTER_SNAPSHOT_ROUTE: &str = "/rustfs/admin/v4/cluster/snapshot";
pub const ADMIN_EXTENSIONS_CATALOG_ROUTE: &str = "/rustfs/admin/v4/extensions/catalog";
pub const ADMIN_RUNTIME_CAPABILITIES_ROUTE: &str = "/rustfs/admin/v4/runtime/capabilities";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueryServerInfoRequest {
    pub include_pools: bool,
    pub include_inventory: bool,
}

pub struct QueryServerInfoResponse {
    pub info: InfoMessage,
    pub inventory: Option<rustfs_madmin::ClusterInventory>,
}

impl std::fmt::Debug for QueryServerInfoResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryServerInfoResponse").finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryPoolStatusRequest {
    pub pool: String,
    pub by_id: bool,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct AdminPoolDecommissionInfo {
    #[serde(rename = "startTime", with = "time::serde::rfc3339::option")]
    pub start_time: Option<time::OffsetDateTime>,
    #[serde(rename = "startSize")]
    pub start_size: usize,
    #[serde(rename = "totalSize")]
    pub total_size: usize,
    #[serde(rename = "currentSize")]
    pub current_size: usize,
    #[serde(rename = "complete")]
    pub complete: bool,
    #[serde(rename = "failed")]
    pub failed: bool,
    #[serde(rename = "canceled")]
    pub canceled: bool,
    #[serde(rename = "queued")]
    pub queued: bool,
    #[serde(rename = "queuedBuckets")]
    pub queued_buckets: Vec<String>,
    #[serde(rename = "decommissionedBuckets")]
    pub decommissioned_buckets: Vec<String>,
    #[serde(rename = "bucket")]
    pub bucket: String,
    #[serde(rename = "prefix")]
    pub prefix: String,
    #[serde(rename = "object")]
    pub object: String,
    #[serde(rename = "stage")]
    pub stage: String,
    #[serde(rename = "objectsDecommissioned")]
    pub items_decommissioned: usize,
    #[serde(rename = "objectsDecommissionedFailed")]
    pub items_decommission_failed: usize,
    #[serde(rename = "bytesDecommissioned")]
    pub bytes_done: usize,
    #[serde(rename = "bytesDecommissionedFailed")]
    pub bytes_failed: usize,
    #[serde(rename = "waitingReason")]
    pub waiting_reason: Option<String>,
    #[serde(rename = "capacityBlockedReason", skip_serializing_if = "Option::is_none")]
    pub capacity_blocked_reason: Option<String>,
    #[serde(rename = "unresolvedEntries", skip_serializing_if = "Vec::is_empty")]
    pub unresolved_entries: Vec<DecommissionUnresolvedEntry>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct AdminPoolStatus {
    #[serde(rename = "id")]
    pub id: usize,
    #[serde(rename = "cmdline")]
    pub cmd_line: String,
    #[serde(rename = "lastUpdate", with = "time::serde::rfc3339")]
    pub last_update: time::OffsetDateTime,
    #[serde(rename = "totalSize")]
    pub total_size: usize,
    #[serde(rename = "currentSize")]
    pub current_size: usize,
    #[serde(rename = "usedSize")]
    pub used_size: usize,
    #[serde(rename = "used")]
    pub used: f64,
    #[serde(rename = "status")]
    pub status: String,
    #[serde(rename = "decommissionStatus")]
    pub decommission_status: String,
    #[serde(rename = "rebalanceStatus")]
    pub rebalance_status: String,
    #[serde(rename = "decommissionInfo")]
    pub decommission: Option<AdminPoolDecommissionInfo>,
    #[serde(rename = "availability", skip_serializing_if = "Option::is_none")]
    pub availability: Option<String>,
    #[serde(rename = "poolMetadataStatus", skip_serializing_if = "Option::is_none")]
    pub pool_metadata_status: Option<String>,
    #[serde(rename = "rebalanceMetadataStatus", skip_serializing_if = "Option::is_none")]
    pub rebalance_metadata_status: Option<String>,
    #[serde(rename = "capacityStatus", skip_serializing_if = "Option::is_none")]
    pub capacity_status: Option<String>,
    #[serde(
        rename = "observedAt",
        with = "time::serde::rfc3339::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub observed_at: Option<time::OffsetDateTime>,
}

pub type AdminPoolListItem = AdminPoolStatus;

#[derive(Debug, Clone, serde::Serialize)]
pub struct AdminDecommissionPoolStatus {
    #[serde(rename = "id")]
    pub id: usize,
    #[serde(rename = "cmdline")]
    pub cmd_line: String,
    #[serde(rename = "status")]
    pub status: String,
    #[serde(rename = "poolStatus")]
    pub pool_status: String,
    #[serde(rename = "decommissionInfo")]
    pub decommission: Option<AdminPoolDecommissionInfo>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct AdminDecommissionStatus {
    #[serde(rename = "pools")]
    pub pools: Vec<AdminDecommissionPoolStatus>,
}

#[derive(Clone, Default)]
pub struct DefaultAdminUsecase {
    context: Option<Arc<AppContext>>,
}

impl DefaultAdminUsecase {
    const POOL_STATUS_CANCELED: &'static str = "canceled";
    const POOL_STATUS_COMPLETE: &'static str = "complete";
    const POOL_STATUS_FAILED: &'static str = "failed";
    const POOL_STATUS_QUEUED: &'static str = "queued";
    const POOL_STATUS_RUNNING: &'static str = "running";
    const POOL_STATUS_UNKNOWN: &'static str = "unknown";
    const POOL_STATE_ACTIVE: &'static str = "active";
    const POOL_STATE_BLOCKED: &'static str = "blocked";
    const POOL_STATE_DECOMMISSIONED: &'static str = "decommissioned";
    const POOL_STATE_DECOMMISSIONING: &'static str = "decommissioning";
    const POOL_STATE_REBALANCING: &'static str = "rebalancing";
    const REBALANCE_STATUS_COMPLETED: &'static str = "completed";
    const REBALANCE_STATUS_FAILED: &'static str = "failed";
    const REBALANCE_STATUS_NONE: &'static str = "none";
    const REBALANCE_STATUS_STARTED: &'static str = "started";
    const REBALANCE_STATUS_STOPPING: &'static str = "stopping";
    const REBALANCE_STATUS_STOPPED: &'static str = "stopped";

    #[cfg(test)]
    pub fn without_context() -> Self {
        Self { context: None }
    }

    pub(crate) fn from_context(context: Arc<AppContext>) -> Self {
        Self { context: Some(context) }
    }

    pub fn from_global() -> Self {
        Self {
            context: current_app_context(),
        }
    }

    fn endpoints(&self) -> Option<EndpointServerPools> {
        self.context.as_ref().and_then(|context| context.endpoints().handle())
    }

    fn object_store(&self) -> Option<Arc<ECStore>> {
        current_object_store_handle_for_context(self.context.as_deref())
    }

    fn app_error(code: S3ErrorCode, message: impl Into<String>) -> ApiError {
        ApiError {
            code,
            message: message.into(),
            source: None,
        }
    }

    fn app_error_default(code: S3ErrorCode) -> ApiError {
        let message = ApiError::error_code_to_message(&code);
        Self::app_error(code, message)
    }

    fn map_data_usage_load_result(result: Result<DataUsageInfo, StorageError>) -> AdminUsecaseResult<DataUsageInfo> {
        result.map_err(|error| {
            if error.is_transient_read_failure() {
                Self::app_error_default(S3ErrorCode::ServiceUnavailable)
            } else {
                Self::app_error(S3ErrorCode::InternalError, "load_data_usage_from_backend failed")
            }
        })
    }

    /// Narrow a snapshot to the buckets it actually measured, or discard it.
    ///
    /// The wire shape must never let a partial snapshot read as a confirmed
    /// zero, but blanking the whole document to serve that rule costs far more
    /// than it protects: a single freshly created bucket is by definition
    /// absent from the last completed scan, so every bucket creation used to
    /// zero out usage reporting for the entire deployment until the next cycle
    /// covered it (rustfs#5806).
    ///
    /// Keep what was measured instead. Buckets the scan did not cover stay
    /// absent from `buckets_usage` — absent already means "unknown" on the
    /// wire, distinct from a present zero — and the snapshot is marked
    /// non-converged so clients can tell it is not the whole namespace. A
    /// snapshot that is structurally incomplete (`snapshot_measured` is false),
    /// or that measured nothing the namespace still contains, carries no usable
    /// information and is dropped exactly as before.
    fn narrow_data_usage_snapshot_to_measured_buckets(
        info: &mut DataUsageInfo,
        snapshot_measured: bool,
        buckets: impl IntoIterator<Item = String>,
    ) {
        if !snapshot_measured {
            *info = DataUsageInfo::default();
            return;
        }

        let current_buckets: HashSet<String> = buckets.into_iter().filter(|bucket| !bucket.starts_with('.')).collect();
        // Buckets deleted since the scan must not linger in the response.
        info.buckets_usage.retain(|bucket, _| current_buckets.contains(bucket));
        info.bucket_sizes.retain(|bucket, _| current_buckets.contains(bucket));

        if info.buckets_usage.is_empty() && !current_buckets.is_empty() && !info.usage_snapshot_admin_projection {
            *info = DataUsageInfo::default();
            return;
        }

        let covers_namespace = current_buckets.len() == info.buckets_usage.len();
        info.buckets_count = info.buckets_usage.len() as u64;
        if !covers_namespace || !info.is_complete_bucket_usage_snapshot() {
            // Some bucket in the namespace was never measured, or holds
            // mutations no scan has reconciled yet, so the totals below are
            // not the converged truth.
            info.usage_snapshot_converged = Some(false);
        }
    }

    /// Keep already identity-bound display values without accepting a display
    /// projection as a persistable or quota-authoritative snapshot.
    fn present_identity_bound_data_usage_snapshot(
        mut info: DataUsageInfo,
        buckets: impl IntoIterator<Item = String>,
    ) -> DataUsageInfo {
        let snapshot_measured =
            info.usage_snapshot_admin_projection || info.is_complete_bucket_usage_snapshot() || info.is_valid_partial_snapshot();
        Self::narrow_data_usage_snapshot_to_measured_buckets(&mut info, snapshot_measured, buckets);
        info
    }

    async fn rebalance_status_snapshot(store: &ECStore) -> AdminUsecaseResult<Option<RebalanceMeta>> {
        store.rebalance_status_meta_snapshot().await.map_err(|err| {
            error!("refresh rebalance metadata for pool status failed: {:?}", err);
            ApiError::from(err)
        })
    }

    async fn pool_status_snapshot(store: &ECStore) -> AdminUsecaseResult<PoolMeta> {
        store.pool_status_meta_snapshot().await.map_err(|err| {
            error!("refresh pool metadata for pool status failed: {:?}", err);
            ApiError::from(err)
        })
    }

    pub async fn execute_query_server_info(&self, req: QueryServerInfoRequest) -> AdminUsecaseResult<QueryServerInfoResponse> {
        let (info, inventory) = get_server_info(req.include_pools, req.include_inventory).await;
        Ok(QueryServerInfoResponse { info, inventory })
    }

    pub async fn execute_query_storage_info(&self) -> AdminUsecaseResult<StorageInfo> {
        let Some(store) = self.object_store() else {
            return Err(Self::app_error(S3ErrorCode::InternalError, "Not init"));
        };

        Ok(StorageAdminApi::storage_info(store.as_ref()).await)
    }

    pub async fn execute_query_data_usage_info(&self) -> AdminUsecaseResult<DataUsageInfo> {
        let Some(store) = self.object_store() else {
            return Err(Self::app_error(S3ErrorCode::InternalError, "Not init"));
        };

        Self::query_data_usage_info_with_store(store).await
    }

    /// Serve the last persisted scanner snapshot plus an authoritative
    /// single-process overlay. Distributed nodes must not promote their
    /// process-local absolute counters to cluster-wide bucket totals.
    /// This path never triggers a live full-version listing
    /// (rustfs/backlog#1306); freshness is owned by the scanner.
    pub(crate) async fn query_data_usage_info_with_store(store: Arc<ECStore>) -> AdminUsecaseResult<DataUsageInfo> {
        let options = BucketOptions {
            cached: true,
            no_metadata: true,
            ..Default::default()
        };
        let (usage, namespace, capacity) = tokio::join!(
            load_admin_data_usage_with_memory_overlay(store.clone()),
            tokio::time::timeout(DATA_USAGE_AUXILIARY_TIMEOUT, store.list_bucket(&options)),
            data_usage_capacity(&DATA_USAGE_CAPACITY, store.id, StorageAdminApi::storage_info(store.as_ref())),
        );
        let info = Self::map_data_usage_load_result(usage)?;
        let mut info = match namespace {
            Ok(Ok(buckets)) => {
                Self::present_identity_bound_data_usage_snapshot(info, buckets.into_iter().map(|bucket| bucket.name))
            }
            Ok(Err(error)) if error.is_transient_read_failure() => Self::present_usage_without_namespace(info),
            Ok(Err(_)) => return Err(Self::app_error(S3ErrorCode::InternalError, "list_bucket failed")),
            Err(_) => Self::present_usage_without_namespace(info),
        };
        // Bucket usage already carries its own proof. Slow physical-capacity
        // diagnostics must not suppress it or overwrite its measurement time.
        let Some(storage_info) = capacity else { return Ok(info) };

        let endpoints = store.instance_endpoint_snapshot();
        Self::apply_storage_capacity(&mut info, &storage_info, endpoints.as_deref());

        Ok(info)
    }

    fn present_usage_without_namespace(info: DataUsageInfo) -> DataUsageInfo {
        // The storage projection has verified these bucket incarnations on
        // this request. Without a current inventory, completeness is unknown.
        let verified = info.buckets_usage.keys().cloned().collect::<Vec<_>>();
        let mut info = Self::present_identity_bound_data_usage_snapshot(info, verified);
        if info.buckets_usage.is_empty() {
            return DataUsageInfo::default();
        }
        info.usage_snapshot_admin_projection = true;
        info.usage_snapshot_complete = false;
        info.usage_snapshot_partial = true;
        info.usage_snapshot_converged = Some(false);
        info
    }

    pub(crate) fn apply_storage_capacity(
        info: &mut DataUsageInfo,
        storage: &StorageInfo,
        endpoints: Option<&EndpointServerPools>,
    ) {
        let backend = &storage.backend;
        let widths = &backend.standard_sc_data;
        let sets = &backend.total_sets;
        let expected = if widths.len() == sets.len() {
            widths
                .iter()
                .zip(sets)
                .try_fold(0usize, |slots, (&width, &sets)| slots.checked_add(width.checked_mul(sets)?))
                .unwrap_or_default()
        } else {
            0
        };

        let mut samples = HashMap::new();
        for disk in &storage.disks {
            let (Ok(pool), Ok(set), Ok(slot)) = (
                usize::try_from(disk.pool_index),
                usize::try_from(disk.set_index),
                usize::try_from(disk.disk_index),
            ) else {
                continue;
            };
            if expected == 0
                || !sets.get(pool).is_some_and(|&count| set < count)
                || !widths.get(pool).is_some_and(|&width| slot < width)
            {
                continue;
            }
            // Endpoints are flattened in set/slot order within each pool.
            let configured = endpoints.and_then(|pools| pools.as_ref().get(pool)).and_then(|pool| {
                pool.endpoints
                    .as_ref()
                    .get(set.checked_mul(pool.drives_per_set)?.checked_add(slot)?)
            });
            if configured.is_some_and(|endpoint| {
                if endpoint.url.scheme() == "file" {
                    disk.endpoint != endpoint.get_file_path()
                } else {
                    disk.endpoint != endpoint.url.as_str()
                }
            }) {
                continue;
            }
            let observed = disk.has_capacity_observation();
            let Some(total) = (if observed {
                Some(disk.total_space)
            } else {
                disk.last_known_total_space
            }) else {
                continue;
            };
            let free = (observed && disk.available_space <= total).then_some(disk.available_space);
            let live = observed && disk.capacity_observation_source.as_deref() == Some("live_probe");
            let quality = (live, observed, free.is_some());
            let sample = (quality, total, free);
            let selected = samples.entry((pool, set, slot)).or_insert(sample);
            if quality > selected.0 {
                *selected = sample;
            }
        }

        let provisioned_slots = samples.len();
        let mut total = 0u64;
        let mut free = 0u64;
        let mut used = 0u64;
        let mut measured_slots = 0;
        let mut cached_provisioning = false;
        let mut cached_usage = false;
        for ((live, _, _), slot_total, slot_free) in samples.into_values() {
            total = total.saturating_add(slot_total);
            cached_provisioning |= !live;
            if let Some(slot_free) = slot_free {
                free = free.saturating_add(slot_free);
                used = used.saturating_add(slot_total - slot_free);
                measured_slots += 1;
                cached_usage |= !live;
            }
        }
        info.total_capacity = total;
        info.total_free_capacity = free;
        info.total_used_capacity = used;
        info.total_capacity_status = Some(capacity_observation_status(provisioned_slots, expected, cached_provisioning));
        info.used_free_capacity_status = Some(capacity_observation_status(measured_slots, expected, cached_usage));
    }

    pub async fn execute_list_pool_statuses(&self) -> AdminUsecaseResult<Vec<PoolStatus>> {
        let Some(store) = self.object_store() else {
            return Err(Self::app_error(S3ErrorCode::InternalError, "Not init"));
        };

        let Some(endpoints) = self.endpoints() else {
            return Err(Self::app_error_default(S3ErrorCode::NotImplemented));
        };

        let pool_meta = Self::pool_status_snapshot(store.as_ref()).await?;

        let mut pool_statuses = Vec::new();
        for (idx, _) in endpoints.as_ref().iter().enumerate() {
            let state = store.status(&pool_meta, idx).await.map_err(ApiError::from)?;
            pool_statuses.push(state);
        }

        Ok(pool_statuses)
    }

    pub async fn execute_list_pools(&self) -> AdminUsecaseResult<Vec<AdminPoolListItem>> {
        let Some(store) = self.object_store() else {
            return Err(Self::app_error(S3ErrorCode::InternalError, "Not init"));
        };
        let (pool_diagnostics, pool_metadata_status) = store.admin_pool_diagnostic_snapshot(None).await;
        let (rebalance_meta, rebalance_metadata_status) = store.rebalance_admin_diagnostic_snapshot().await;
        let observed_at = time::OffsetDateTime::now_utc();
        let mut items = Vec::with_capacity(pool_diagnostics.len());
        for diagnostic in pool_diagnostics {
            let rebalance_status = ECStore::pool_rebalance_status(rebalance_meta.as_ref(), diagnostic.id);
            items.push(Self::pool_list_item_from_diagnostic(
                diagnostic,
                rebalance_status,
                pool_metadata_status,
                rebalance_metadata_status,
                observed_at,
            ));
        }
        Ok(items)
    }

    fn resolve_pool_index(&self, req: &QueryPoolStatusRequest, endpoints: &EndpointServerPools) -> AdminUsecaseResult<usize> {
        let has_idx = if req.by_id {
            Self::parse_pool_idx_by_id(&req.pool, endpoints.as_ref().len())
        } else {
            endpoints.get_pool_idx(&req.pool)
        };

        let Some(idx) = has_idx else {
            warn!("specified pool {} not found, please specify a valid pool", req.pool);
            return Err(Self::app_error_default(S3ErrorCode::InvalidArgument));
        };

        Ok(idx)
    }

    pub async fn execute_query_pool_status(&self, req: QueryPoolStatusRequest) -> AdminUsecaseResult<AdminPoolStatus> {
        let Some(endpoints) = self.endpoints() else {
            return Err(Self::app_error_default(S3ErrorCode::NotImplemented));
        };

        if endpoints.legacy() {
            return Err(Self::app_error_default(S3ErrorCode::NotImplemented));
        }

        let idx = self.resolve_pool_index(&req, &endpoints)?;

        let Some(store) = self.object_store() else {
            return Err(Self::app_error(S3ErrorCode::InternalError, "Not init"));
        };

        let (mut diagnostics, pool_metadata_status) = store.admin_pool_diagnostic_snapshot(Some(idx)).await;
        let diagnostic = diagnostics
            .pop()
            .ok_or_else(|| Self::app_error_default(S3ErrorCode::InvalidArgument))?;
        let (rebalance_meta, rebalance_metadata_status) = store.rebalance_admin_diagnostic_snapshot().await;
        let rebalance_status = ECStore::pool_rebalance_status(rebalance_meta.as_ref(), idx);
        Ok(Self::pool_list_item_from_diagnostic(
            diagnostic,
            rebalance_status,
            pool_metadata_status,
            rebalance_metadata_status,
            time::OffsetDateTime::now_utc(),
        ))
    }

    pub async fn execute_list_decommission_status(&self) -> AdminUsecaseResult<AdminDecommissionStatus> {
        let Some(store) = self.object_store() else {
            return Err(Self::app_error(S3ErrorCode::InternalError, "Not init"));
        };
        let Some(endpoints) = self.endpoints() else {
            return Err(Self::app_error_default(S3ErrorCode::NotImplemented));
        };
        if endpoints.legacy() {
            return Err(Self::app_error_default(S3ErrorCode::NotImplemented));
        }
        let pool_statuses = self.execute_list_pool_statuses().await?;
        let rebalance_meta = Self::rebalance_status_snapshot(store.as_ref()).await?;
        let mut pools = Vec::with_capacity(pool_statuses.len());
        for status in pool_statuses {
            let rebalance_status = ECStore::pool_rebalance_status(rebalance_meta.as_ref(), status.id);
            pools.push(Self::decommission_pool_status_from_status(status, rebalance_status));
        }
        Ok(AdminDecommissionStatus { pools })
    }

    pub async fn execute_query_decommission_status(
        &self,
        req: QueryPoolStatusRequest,
    ) -> AdminUsecaseResult<AdminDecommissionPoolStatus> {
        let Some(endpoints) = self.endpoints() else {
            return Err(Self::app_error_default(S3ErrorCode::NotImplemented));
        };

        if endpoints.legacy() {
            return Err(Self::app_error_default(S3ErrorCode::NotImplemented));
        }

        let idx = self.resolve_pool_index(&req, &endpoints)?;

        let Some(store) = self.object_store() else {
            return Err(Self::app_error(S3ErrorCode::InternalError, "Not init"));
        };

        let pool_meta = Self::pool_status_snapshot(store.as_ref()).await?;
        let status = store.status(&pool_meta, idx).await.map_err(ApiError::from)?;
        let rebalance_meta = Self::rebalance_status_snapshot(store.as_ref()).await?;
        let rebalance_status = ECStore::pool_rebalance_status(rebalance_meta.as_ref(), idx);
        Ok(Self::decommission_pool_status_from_status(status, rebalance_status))
    }

    fn pool_list_item_from_status(status: PoolStatus, rebalance_status: (RebalStatus, bool)) -> AdminPoolListItem {
        let PoolStatus {
            id,
            cmd_line,
            last_update,
            decommission,
        } = status;
        let total_size = decommission.as_ref().map(|info| info.total_size).unwrap_or_default();
        let current_size = decommission.as_ref().map(|info| info.current_size).unwrap_or_default();
        let used_size = total_size.saturating_sub(current_size);
        let decommission = decommission.filter(PoolDecommissionInfo::has_decommission_state);
        let decommission_status = Self::pool_decommission_status(decommission.as_ref());
        let rebalance_status = Self::pool_rebalance_status(rebalance_status);
        let pool_state = Self::pool_lifecycle_state(decommission.as_ref(), rebalance_status);

        AdminPoolStatus {
            id,
            cmd_line,
            last_update,
            total_size,
            current_size,
            used_size,
            used: Self::used_ratio(total_size, used_size),
            status: pool_state.to_string(),
            decommission_status: decommission_status.to_string(),
            rebalance_status: rebalance_status.to_string(),
            decommission: decommission.map(Self::admin_decommission_info_from_pool),
            availability: None,
            pool_metadata_status: None,
            rebalance_metadata_status: None,
            capacity_status: None,
            observed_at: None,
        }
    }

    fn pool_list_item_from_diagnostic(
        diagnostic: PoolAdminDiagnostic,
        rebalance_status: (RebalStatus, bool),
        pool_metadata_status: &'static str,
        rebalance_metadata_status: &'static str,
        observed_at: time::OffsetDateTime,
    ) -> AdminPoolListItem {
        let availability = diagnostic.diagnostic.availability.as_str().to_string();
        let capacity_status = diagnostic.diagnostic.capacity_status.as_str().to_string();
        let mut item = match diagnostic.pool {
            Some(status) => Self::pool_list_item_from_status(status, rebalance_status),
            None => AdminPoolStatus {
                id: diagnostic.id,
                cmd_line: diagnostic.cmd_line,
                last_update: time::OffsetDateTime::UNIX_EPOCH,
                total_size: 0,
                current_size: 0,
                used_size: 0,
                used: 0.0,
                status: Self::POOL_STATUS_UNKNOWN.to_string(),
                decommission_status: Self::POOL_STATUS_UNKNOWN.to_string(),
                rebalance_status: Self::POOL_STATUS_UNKNOWN.to_string(),
                decommission: None,
                availability: None,
                pool_metadata_status: None,
                rebalance_metadata_status: None,
                capacity_status: None,
                observed_at: None,
            },
        };
        item.availability = Some(availability);
        item.pool_metadata_status = Some(pool_metadata_status.to_string());
        item.rebalance_metadata_status = Some(rebalance_metadata_status.to_string());
        item.capacity_status = Some(capacity_status);
        item.observed_at = Some(observed_at);
        if pool_metadata_status == "unknown" {
            item.status = Self::POOL_STATUS_UNKNOWN.to_string();
            item.decommission_status = Self::POOL_STATUS_UNKNOWN.to_string();
            item.decommission = None;
        }
        if rebalance_metadata_status != "fresh" {
            item.rebalance_status = Self::POOL_STATUS_UNKNOWN.to_string();
            if item.decommission.is_none() {
                item.status = Self::POOL_STATUS_UNKNOWN.to_string();
            }
        }
        item
    }

    fn pool_lifecycle_state(decommission: Option<&PoolDecommissionInfo>, rebalance_status: &'static str) -> &'static str {
        match decommission {
            Some(info) if info.complete => Self::POOL_STATE_DECOMMISSIONED,
            Some(info) if info.failed || info.canceled => Self::POOL_STATE_BLOCKED,
            Some(info) if !info.has_decommission_state() && Self::rebalance_status_is_active(rebalance_status) => {
                Self::POOL_STATE_REBALANCING
            }
            Some(info) if !info.has_decommission_state() => Self::POOL_STATE_ACTIVE,
            Some(_) => Self::POOL_STATE_DECOMMISSIONING,
            None if Self::rebalance_status_is_active(rebalance_status) => Self::POOL_STATE_REBALANCING,
            None => Self::POOL_STATE_ACTIVE,
        }
    }

    fn pool_decommission_status(decommission: Option<&PoolDecommissionInfo>) -> &'static str {
        match decommission {
            Some(info) if info.complete => Self::POOL_STATUS_COMPLETE,
            Some(info) if info.failed => Self::POOL_STATUS_FAILED,
            Some(info) if info.canceled => Self::POOL_STATUS_CANCELED,
            Some(info) if info.queued => Self::POOL_STATUS_QUEUED,
            Some(info) if info.start_time.is_some() => Self::POOL_STATUS_RUNNING,
            Some(info) if !info.has_decommission_state() => Self::REBALANCE_STATUS_NONE,
            Some(_) => Self::POOL_STATUS_UNKNOWN,
            None => Self::REBALANCE_STATUS_NONE,
        }
    }

    fn rebalance_status_is_active(status: &'static str) -> bool {
        matches!(status, Self::REBALANCE_STATUS_STARTED | Self::REBALANCE_STATUS_STOPPING)
    }

    fn pool_rebalance_status((status, stopping): (RebalStatus, bool)) -> &'static str {
        if stopping {
            return Self::REBALANCE_STATUS_STOPPING;
        }

        match status {
            RebalStatus::None => Self::REBALANCE_STATUS_NONE,
            RebalStatus::Started => Self::REBALANCE_STATUS_STARTED,
            RebalStatus::Completed => Self::REBALANCE_STATUS_COMPLETED,
            RebalStatus::Stopped => Self::REBALANCE_STATUS_STOPPED,
            RebalStatus::Failed => Self::REBALANCE_STATUS_FAILED,
        }
    }

    fn decommission_pool_status_from_status(
        status: PoolStatus,
        rebalance_status: (RebalStatus, bool),
    ) -> AdminDecommissionPoolStatus {
        let PoolStatus {
            id,
            cmd_line,
            decommission,
            ..
        } = status;
        let decommission = decommission.filter(PoolDecommissionInfo::has_decommission_state);
        let status = Self::pool_decommission_status(decommission.as_ref()).to_string();
        let rebalance_status = Self::pool_rebalance_status(rebalance_status);
        let pool_status = Self::pool_lifecycle_state(decommission.as_ref(), rebalance_status).to_string();

        AdminDecommissionPoolStatus {
            id,
            cmd_line,
            status,
            pool_status,
            decommission: decommission.map(Self::admin_decommission_info_from_pool),
        }
    }

    fn admin_decommission_info_from_pool(info: PoolDecommissionInfo) -> AdminPoolDecommissionInfo {
        let waiting_reason = Self::decommission_waiting_reason(&info).map(str::to_string);
        AdminPoolDecommissionInfo {
            start_time: info.start_time,
            start_size: info.start_size,
            total_size: info.total_size,
            current_size: info.current_size,
            complete: info.complete,
            failed: info.failed,
            canceled: info.canceled,
            queued: info.queued,
            queued_buckets: info.queued_buckets,
            decommissioned_buckets: info.decommissioned_buckets,
            bucket: info.bucket,
            prefix: info.prefix,
            object: info.object,
            stage: info.stage,
            items_decommissioned: info.items_decommissioned,
            items_decommission_failed: info.items_decommission_failed,
            bytes_done: info.bytes_done,
            bytes_failed: info.bytes_failed,
            waiting_reason,
            capacity_blocked_reason: info.capacity_blocked_reason,
            unresolved_entries: info.unresolved_entries,
        }
    }

    /// Why a pool is not currently making progress.
    ///
    /// A durable capacity pause is reported ahead of the worker states: it is
    /// the actionable condition, and `capacityBlockedReason` carries the detail.
    fn decommission_waiting_reason(info: &PoolDecommissionInfo) -> Option<&'static str> {
        if !info.has_decommission_state() || info.complete || info.failed || info.canceled {
            return None;
        }
        if info.is_source_cleanup_blocked() {
            return Some(DECOMMISSION_WAITING_REASON_SOURCE_CLEANUP);
        }
        if info.capacity_blocked_reason.is_some() {
            return Some(DECOMMISSION_WAITING_REASON_CAPACITY);
        }
        if info.start_time.is_some() {
            return None;
        }
        if info.queued {
            return Some("queued");
        }
        Some("waiting_for_worker")
    }

    fn used_ratio(total_size: usize, used_size: usize) -> f64 {
        if total_size == 0 {
            return 0.0;
        }

        used_size as f64 / total_size as f64
    }

    fn parse_pool_idx_by_id(pool: &str, endpoint_count: usize) -> Option<usize> {
        let idx = pool.parse::<usize>().ok()?;
        (idx < endpoint_count).then_some(idx)
    }

    pub async fn execute_collect_dependency_readiness(&self) -> DependencyReadiness {
        let report = collect_runtime_dependency_readiness_report().await;
        if let Some(endpoint_pools) = current_endpoints_handle() {
            let runtime_status = ClusterRuntimeStatusSnapshot::from_readiness_report(report);
            return cluster_read_only_snapshot_from_endpoint_pools(&endpoint_pools, runtime_status)
                .runtime_status
                .readiness;
        }
        report.readiness
    }

    pub async fn execute_collect_cluster_read_only_snapshot(&self) -> Option<ClusterReadOnlySnapshot> {
        let context = current_app_context()?;
        collect_cluster_read_only_snapshot(&context).await
    }

    pub fn cluster_snapshot_route(&self) -> &'static str {
        ADMIN_CLUSTER_SNAPSHOT_ROUTE
    }

    pub fn runtime_capabilities_route(&self) -> &'static str {
        ADMIN_RUNTIME_CAPABILITIES_ROUTE
    }

    pub fn extensions_catalog_route(&self) -> &'static str {
        ADMIN_EXTENSIONS_CATALOG_ROUTE
    }
}

#[cfg(test)]
mod tests {
    use super::super::storage_api::admin_usecase::capacity::{
        DecommissionUnresolvedEntry, PoolAvailability, PoolCapacityStatus, PoolDecommissionInfo, PoolDiagnosticStatus, PoolStatus,
    };
    use super::*;
    use time::OffsetDateTime;

    #[test]
    fn admin_capacity_keeps_provisioned_total_apart_from_partial_usage() {
        let measured_disk = |disk_index, total_space, available_space| rustfs_madmin::Disk {
            disk_index,
            total_space,
            available_space,
            capacity_observation_source: Some("live_probe".into()),
            ..Default::default()
        };
        let mut storage = StorageInfo {
            disks: vec![
                measured_disk(0, 100, 60),
                measured_disk(1, 150, 40),
                measured_disk(2, 900, 800),
            ],
            backend: rustfs_madmin::BackendInfo {
                standard_sc_data: vec![2],
                total_sets: vec![1],
                ..Default::default()
            },
            ..Default::default()
        };
        let mut info = DataUsageInfo::default();
        DefaultAdminUsecase::apply_storage_capacity(&mut info, &storage, None);
        assert_eq!((info.total_capacity, info.total_used_capacity, info.total_free_capacity), (250, 150, 100));
        assert_eq!(info.total_capacity_status, Some(CapacityObservationStatus::Live));
        assert_eq!(info.used_free_capacity_status, Some(CapacityObservationStatus::Live));

        storage.disks[1].capacity_observation_source = Some("snapshot".into());
        DefaultAdminUsecase::apply_storage_capacity(&mut info, &storage, None);
        assert_eq!((info.total_capacity, info.total_used_capacity, info.total_free_capacity), (250, 150, 100));
        assert_eq!(info.total_capacity_status, Some(CapacityObservationStatus::Cached));
        assert_eq!(info.used_free_capacity_status, Some(CapacityObservationStatus::Cached));

        storage.disks[1] = rustfs_madmin::Disk {
            disk_index: 1,
            last_known_total_space: Some(150),
            capacity_observation_source: Some("missing".into()),
            ..Default::default()
        };
        DefaultAdminUsecase::apply_storage_capacity(&mut info, &storage, None);
        assert_eq!((info.total_capacity, info.total_used_capacity, info.total_free_capacity), (250, 40, 60));
        assert_eq!(info.total_capacity_status, Some(CapacityObservationStatus::Cached));
        assert_eq!(info.used_free_capacity_status, Some(CapacityObservationStatus::Partial));

        storage.disks[1].last_known_total_space = None;
        DefaultAdminUsecase::apply_storage_capacity(&mut info, &storage, None);
        assert_eq!((info.total_capacity, info.total_used_capacity, info.total_free_capacity), (100, 40, 60));
        assert_eq!(info.total_capacity_status, Some(CapacityObservationStatus::Partial));

        storage.disks = vec![measured_disk(0, 120, 65), measured_disk(1, 180, 55)];
        DefaultAdminUsecase::apply_storage_capacity(&mut info, &storage, None);
        let json = serde_json::to_value(&info).expect("serialize admin usage");
        assert_eq!(json["total_capacity"], 300);
        assert_eq!(json["total_capacity_status"], "live");
        assert_eq!(json["used_free_capacity_status"], "live");
    }

    #[test]
    fn admin_capacity_prefers_live_samples_from_the_configured_slot_endpoint() {
        use crate::app::storage_api::context::{Endpoint, PoolEndpoints};

        let current = Endpoint::try_from("http://peer-1:9000/current").expect("current drive endpoint");
        let endpoints = EndpointServerPools::from(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 1,
            endpoints: vec![current.clone()].into(),
            cmd_line: String::new(),
            platform: String::new(),
        }]);
        let live = rustfs_madmin::Disk {
            endpoint: current.to_string(),
            total_space: 100,
            available_space: 60,
            capacity_observation_source: Some("live_probe".into()),
            ..Default::default()
        };
        let stale = rustfs_madmin::Disk {
            endpoint: current.to_string(),
            last_known_total_space: Some(90),
            ..Default::default()
        };
        let replaced = rustfs_madmin::Disk {
            endpoint: "http://peer-1:9000/replaced".into(),
            total_space: 500,
            ..live.clone()
        };
        let mut storage = StorageInfo {
            disks: vec![stale, replaced, live],
            backend: rustfs_madmin::BackendInfo {
                standard_sc_data: vec![1],
                total_sets: vec![1],
                ..Default::default()
            },
            ..Default::default()
        };
        let mut info = DataUsageInfo::default();
        DefaultAdminUsecase::apply_storage_capacity(&mut info, &storage, Some(&endpoints));
        assert_eq!((info.total_capacity, info.total_used_capacity, info.total_free_capacity), (100, 40, 60));
        assert_eq!(info.total_capacity_status, Some(CapacityObservationStatus::Live));
        storage.disks.reverse();
        DefaultAdminUsecase::apply_storage_capacity(&mut info, &storage, Some(&endpoints));
        assert_eq!((info.total_capacity, info.total_used_capacity, info.total_free_capacity), (100, 40, 60));
        assert_eq!(info.total_capacity_status, Some(CapacityObservationStatus::Live));
    }

    fn pool_diagnostic(
        pool: Option<PoolStatus>,
        availability: PoolAvailability,
        capacity_status: PoolCapacityStatus,
    ) -> PoolAdminDiagnostic {
        PoolAdminDiagnostic {
            id: pool.as_ref().map_or(1, |pool| pool.id),
            cmd_line: pool
                .as_ref()
                .map_or_else(|| "pool-1".to_string(), |pool| pool.cmd_line.clone()),
            pool,
            diagnostic: PoolDiagnosticStatus {
                availability,
                capacity_status,
            },
        }
    }

    #[tokio::test(start_paused = true)]
    async fn usage_capacity_is_bounded_and_reuses_one_store_observation() {
        let cache = CapacityProbeCache::new(4);
        let store = uuid::Uuid::new_v4();
        let start = tokio::time::Instant::now();
        assert!(data_usage_capacity(&cache, store, std::future::pending()).await.is_none());
        assert_eq!(start.elapsed(), DATA_USAGE_AUXILIARY_TIMEOUT);
        let observed = StorageInfo {
            disks: vec![Default::default()],
            ..Default::default()
        };
        let initial = data_usage_capacity(&cache, store, std::future::ready(observed))
            .await
            .expect("completed probe");
        let reused = data_usage_capacity(&cache, store, async { panic!("fresh cached observation was probed again") })
            .await
            .expect("cached result");
        assert!(Arc::ptr_eq(&initial, &reused));
        assert!(
            data_usage_capacity(&cache, uuid::Uuid::new_v4(), std::future::ready(StorageInfo::default()))
                .await
                .is_none()
        );
    }

    #[test]
    fn incomplete_live_namespace_never_certifies_projected_totals() {
        let info = DataUsageInfo {
            usage_snapshot_admin_projection: true,
            buckets_usage: std::collections::HashMap::from([(
                "healthy".into(),
                rustfs_data_usage::BucketUsageInfo {
                    size: 42,
                    ..Default::default()
                },
            )]),
            usage_snapshot_converged: Some(true),
            ..Default::default()
        };
        let projected = DefaultAdminUsecase::present_usage_without_namespace(info);
        assert_eq!(projected.buckets_usage["healthy"].size, 42);
        assert_eq!(projected.usage_snapshot_converged, Some(false));
        assert!(!projected.usage_snapshot_complete);
        assert!(projected.usage_snapshot_partial);
        let previously_empty = DataUsageInfo {
            last_update: Some(std::time::SystemTime::now()),
            usage_snapshot_complete: true,
            usage_snapshot_converged: Some(true),
            ..Default::default()
        };
        assert!(previously_empty.is_complete_bucket_usage_snapshot());
        assert_eq!(
            DefaultAdminUsecase::present_usage_without_namespace(previously_empty),
            DataUsageInfo::default()
        );
    }

    #[test]
    fn admin_pool_diagnostic_serializes_availability_and_freshness() {
        let item = DefaultAdminUsecase::pool_list_item_from_diagnostic(
            pool_diagnostic(
                Some(PoolStatus {
                    id: 1,
                    cmd_line: "pool-1".to_string(),
                    last_update: OffsetDateTime::UNIX_EPOCH,
                    decommission: None,
                }),
                PoolAvailability::Offline,
                PoolCapacityStatus::Cached,
            ),
            (RebalStatus::Started, false),
            "stale",
            "unknown",
            OffsetDateTime::UNIX_EPOCH,
        );

        assert_eq!(item.availability.as_deref(), Some("offline"));
        assert_eq!(item.pool_metadata_status.as_deref(), Some("stale"));
        assert_eq!(item.rebalance_metadata_status.as_deref(), Some("unknown"));
        assert_eq!(item.capacity_status.as_deref(), Some("cached"));
        assert_eq!(item.status, "unknown", "unverified rebalance state must not define lifecycle");
        assert_eq!(item.rebalance_status, "unknown");
        assert_eq!(item.observed_at, Some(OffsetDateTime::UNIX_EPOCH));
    }

    #[test]
    fn admin_pool_diagnostic_without_metadata_never_fabricates_active_state() {
        let item = DefaultAdminUsecase::pool_list_item_from_diagnostic(
            pool_diagnostic(None, PoolAvailability::Unknown, PoolCapacityStatus::Unknown),
            (RebalStatus::None, false),
            "unknown",
            "unknown",
            OffsetDateTime::UNIX_EPOCH,
        );

        assert_eq!(item.status, "unknown");
        assert_eq!(item.decommission_status, "unknown");
        assert_eq!(item.rebalance_status, "unknown");
        assert_eq!(item.total_size, 0);
    }
    use tracing_subscriber::{Layer, Registry, layer::Context, prelude::*};

    struct RejectEvents;

    impl<S> Layer<S> for RejectEvents
    where
        S: tracing::Subscriber,
    {
        fn on_event(&self, _event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
            panic!("data usage error mapping must not emit a duplicate event");
        }
    }

    #[test]
    fn data_usage_load_error_is_generic_and_not_logged_again() {
        let subscriber = Registry::default().with(RejectEvents);

        tracing::subscriber::with_default(subscriber, || {
            let err = DefaultAdminUsecase::map_data_usage_load_result(Err(StorageError::other("sensitive disk path")))
                .expect_err("load failure must reach the response");
            assert_eq!(err.code, S3ErrorCode::InternalError);
            assert_eq!(err.message, "load_data_usage_from_backend failed");
        });
    }

    #[test]
    fn unavailable_usage_read_returns_a_retryable_admin_error() {
        for error in [StorageError::Timeout, StorageError::ErasureReadQuorum] {
            let result = DefaultAdminUsecase::map_data_usage_load_result(Err(error)).expect_err("unknown measurement");
            assert_eq!(result.code, S3ErrorCode::ServiceUnavailable);
        }
    }

    /// Narrow a snapshot no overlay has touched, judging it as persisted.
    fn narrow_persisted_snapshot(info: &mut DataUsageInfo, buckets: impl IntoIterator<Item = String>) {
        let snapshot_measured = info.is_complete_bucket_usage_snapshot() || info.is_valid_partial_snapshot();
        DefaultAdminUsecase::narrow_data_usage_snapshot_to_measured_buckets(info, snapshot_measured, buckets);
    }

    /// rustfs#5806: a bucket the last scan never reached must not blank the
    /// usage the scan *did* measure — that turned every bucket creation into a
    /// deployment-wide usage blackout until the next cycle.
    #[test]
    fn partial_snapshot_keeps_measured_buckets_and_flags_non_convergence() {
        let measured = |name: &str| {
            let mut info = DataUsageInfo {
                last_update: Some(std::time::SystemTime::UNIX_EPOCH),
                usage_snapshot_complete: true,
                buckets_count: 1,
                objects_total_count: 7,
                ..Default::default()
            };
            info.buckets_usage.insert(name.to_string(), Default::default());
            info.bucket_sizes.insert(name.to_string(), 160);
            info
        };

        // A brand-new bucket the scan never saw: keep bucket-a, omit bucket-new,
        // and say so via the convergence flag.
        let mut info = measured("bucket-a");
        narrow_persisted_snapshot(&mut info, ["bucket-a".to_string(), "bucket-new".to_string(), ".rustfs.sys".to_string()]);
        assert!(info.buckets_usage.contains_key("bucket-a"), "measured usage must survive");
        assert!(!info.buckets_usage.contains_key("bucket-new"), "unmeasured bucket stays absent");
        assert_eq!(info.usage_snapshot_converged, Some(false));
        assert_eq!(info.buckets_count, 1);
        assert_eq!(info.objects_total_count, 7, "measured totals are preserved");

        // Full coverage leaves the snapshot untouched.
        let mut info = measured("bucket-a");
        narrow_persisted_snapshot(&mut info, ["bucket-a".to_string(), ".rustfs.sys".to_string()]);
        assert_eq!(info.usage_snapshot_converged, None, "a covering snapshot is not downgraded");
        assert_eq!(info.buckets_count, 1);

        // A bucket deleted since the scan must not linger in the response.
        let mut info = measured("bucket-gone");
        narrow_persisted_snapshot(&mut info, ["bucket-live".to_string()]);
        assert_eq!(info, DataUsageInfo::default(), "nothing measured is still in the namespace");

        // Structurally incomplete snapshots carry no usable information.
        let mut info = measured("bucket-a");
        info.usage_snapshot_complete = false;
        narrow_persisted_snapshot(&mut info, ["bucket-a".to_string()]);
        assert_eq!(info, DataUsageInfo::default());

        // A structurally valid partial admin view can still carry useful
        // conservative totals.
        let mut info = measured("bucket-a");
        info.usage_snapshot_complete = false;
        info.usage_snapshot_partial = true;
        info.usage_snapshot_converged = Some(false);
        info.scanner_cycle = Some(11);
        info.scanner_epoch = Some(4);
        info.usage_snapshot_set_states = vec![rustfs_data_usage::DataUsageSnapshotSetState {
            pool_index: 0,
            set_index: 0,
            scanner_cycle: Some(11),
            scanner_epoch: Some(4),
            scan_plan_digest: Some([1; 32]),
            complete: true,
            tombstone: false,
            observation_only: false,
            segment_invalidation_proof: None,
        }];
        narrow_persisted_snapshot(&mut info, ["bucket-a".to_string()]);
        assert_eq!(info.usage_snapshot_converged, Some(false));
        assert_eq!(info.buckets_count, 1);
        assert_eq!(info.objects_total_count, 7);

        // An empty namespace with an empty snapshot stays a confirmed zero.
        let mut info = DataUsageInfo {
            last_update: Some(std::time::SystemTime::UNIX_EPOCH),
            usage_snapshot_complete: true,
            buckets_count: 0,
            ..Default::default()
        };
        narrow_persisted_snapshot(&mut info, [".rustfs.sys".to_string()]);
        assert_eq!(info.usage_snapshot_converged, None);
        assert_eq!(info.buckets_count, 0);
    }

    #[test]
    fn identity_bound_partial_display_keeps_valid_buckets_and_unknown_state() {
        use std::collections::HashMap;

        let mut projected = DataUsageInfo {
            last_update: Some(std::time::SystemTime::UNIX_EPOCH),
            usage_snapshot_admin_projection: true,
            usage_snapshot_partial: true,
            usage_snapshot_converged: Some(false),
            buckets_count: 1,
            objects_total_count: 7,
            objects_total_size: 70,
            buckets_usage: HashMap::from([(
                "cold".to_string(),
                rustfs_data_usage::BucketUsageInfo {
                    size: 70,
                    objects_count: 7,
                    ..Default::default()
                },
            )]),
            bucket_sizes: HashMap::from([("cold".to_string(), 70)]),
            ..Default::default()
        };
        projected = DefaultAdminUsecase::present_identity_bound_data_usage_snapshot(
            projected,
            ["cold".to_string(), "recreated".to_string()],
        );
        assert_eq!(projected.buckets_usage["cold"].objects_count, 7);
        assert!(!projected.buckets_usage.contains_key("recreated"));
        assert_eq!(projected.objects_total_count, 7);
        assert_eq!(projected.usage_snapshot_converged, Some(false));
        assert!(!projected.is_complete_bucket_usage_snapshot());
        assert!(!projected.is_valid_partial_snapshot());

        projected.buckets_usage.clear();
        projected.bucket_sizes.clear();
        projected.calculate_totals();
        projected.buckets_count = 0;
        let unknown = DefaultAdminUsecase::present_identity_bound_data_usage_snapshot(projected, ["recreated".to_string()]);
        assert!(unknown.buckets_usage.is_empty());
        assert!(unknown.usage_snapshot_admin_projection);
        assert_eq!(unknown.usage_snapshot_converged, Some(false));
        assert!(!unknown.is_complete_bucket_usage_snapshot());
        assert_eq!(unknown.last_update, Some(std::time::SystemTime::UNIX_EPOCH));
    }

    /// A write into a bucket without a verified baseline leaves process-local
    /// counts the overlay cannot reconcile, so it clears
    /// `usage_snapshot_complete`. That must flag the response non-converged,
    /// not erase every bucket the persisted scan measured: under continuous
    /// writes the scanner fence never clears and the blackout never ends.
    #[tokio::test]
    async fn unverified_bucket_writes_do_not_blank_measured_usage() {
        let measured_bucket = "admin-usage-measured";
        let unverified_bucket = "admin-usage-unverified";
        let mut persisted = DataUsageInfo {
            last_update: Some(std::time::SystemTime::now() - std::time::Duration::from_secs(60)),
            usage_snapshot_complete: true,
            buckets_count: 1,
            ..Default::default()
        };
        persisted.buckets_usage.insert(
            measured_bucket.to_string(),
            rustfs_data_usage::BucketUsageInfo {
                objects_count: 4_000,
                versions_count: 4_000,
                size: 8_192_000,
                ..Default::default()
            },
        );
        persisted.bucket_sizes.insert(measured_bucket.to_string(), 8_192_000);
        persisted.calculate_totals();
        assert!(persisted.is_complete_bucket_usage_snapshot());

        crate::app::storage_api::test::data_usage::record_bucket_object_write_memory(unverified_bucket, None, 1_024).await;

        // Exercise the production overlay, followed by the same identity-bound
        // presentation function used by the admin query.
        crate::app::storage_api::test::data_usage::apply_bucket_usage_memory_overlay(&mut persisted).await;
        persisted.usage_snapshot_admin_projection = true;
        persisted.usage_snapshot_converged = Some(false);
        let info = DefaultAdminUsecase::present_identity_bound_data_usage_snapshot(
            persisted,
            [measured_bucket.to_string(), unverified_bucket.to_string()],
        );

        assert_eq!(
            info.buckets_usage
                .get(measured_bucket)
                .map(|usage| (usage.objects_count, usage.size)),
            Some((4_000, 8_192_000)),
            "usage the scanner measured must survive an unrelated unverified bucket"
        );
        assert!(
            !info.buckets_usage.contains_key(unverified_bucket),
            "a bucket without a verified baseline stays absent (unknown)"
        );
        assert_eq!(info.usage_snapshot_converged, Some(false));
        assert!(!info.is_complete_bucket_usage_snapshot());
        assert_eq!(info.objects_total_count, 4_000);
    }

    #[tokio::test]
    async fn execute_query_storage_info_returns_internal_error_when_store_uninitialized() {
        let usecase = DefaultAdminUsecase::without_context();

        let err = usecase.execute_query_storage_info().await.unwrap_err();
        assert_eq!(err.code, S3ErrorCode::InternalError);
    }

    #[tokio::test]
    async fn execute_query_data_usage_info_returns_internal_error_when_store_uninitialized() {
        let usecase = DefaultAdminUsecase::without_context();

        let err = usecase.execute_query_data_usage_info().await.unwrap_err();
        assert_eq!(err.code, S3ErrorCode::InternalError);
    }

    #[tokio::test]
    async fn execute_collect_dependency_readiness_returns_state_flags() {
        let usecase = DefaultAdminUsecase::without_context();

        let readiness = usecase.execute_collect_dependency_readiness().await;
        let _ = readiness.storage_ready;
        let _ = readiness.iam_ready;
    }

    #[tokio::test]
    async fn execute_collect_cluster_read_only_snapshot_returns_none_without_context() {
        let usecase = DefaultAdminUsecase::without_context();

        let snapshot = usecase.execute_collect_cluster_read_only_snapshot().await;

        assert!(snapshot.is_none());
    }

    #[test]
    fn admin_usecase_exposes_stable_discovery_routes() {
        let usecase = DefaultAdminUsecase::without_context();

        assert_eq!(usecase.cluster_snapshot_route(), "/rustfs/admin/v4/cluster/snapshot");
        assert_eq!(usecase.runtime_capabilities_route(), "/rustfs/admin/v4/runtime/capabilities");
        assert_eq!(usecase.extensions_catalog_route(), "/rustfs/admin/v4/extensions/catalog");
    }

    #[test]
    fn admin_query_pool_status_by_id_rejects_non_numeric_index() {
        assert_eq!(DefaultAdminUsecase::parse_pool_idx_by_id("pool-a", 4), None);
    }

    #[test]
    fn admin_query_pool_status_by_id_rejects_out_of_range_index() {
        assert_eq!(DefaultAdminUsecase::parse_pool_idx_by_id("4", 4), None);
    }

    #[test]
    fn admin_query_pool_status_by_id_accepts_valid_index() {
        assert_eq!(DefaultAdminUsecase::parse_pool_idx_by_id("0", 4), Some(0));
    }

    #[test]
    fn admin_pool_list_item_maps_capacity_without_decommission_state_as_active() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let pool = PoolStatus {
            id: 2,
            cmd_line: "http://node{1...4}/disk{1...4}".to_string(),
            last_update: now,
            decommission: Some(PoolDecommissionInfo {
                total_size: 1_000,
                current_size: 250,
                ..Default::default()
            }),
        };

        let item = DefaultAdminUsecase::pool_list_item_from_status(pool, (RebalStatus::None, false));

        assert_eq!(item.id, 2);
        assert_eq!(item.total_size, 1_000);
        assert_eq!(item.current_size, 250);
        assert_eq!(item.used_size, 750);
        assert!((item.used - 0.75).abs() < f64::EPSILON);
        assert_eq!(item.status, "active");
        assert_eq!(item.decommission_status, "none");
        assert_eq!(item.rebalance_status, "none");
        assert!(item.decommission.is_none());
    }

    #[test]
    fn admin_pool_list_item_maps_inconsistent_decommission_progress_as_unknown() {
        let item = DefaultAdminUsecase::pool_list_item_from_status(
            PoolStatus {
                id: 2,
                cmd_line: "http://node{1...4}/disk{1...4}".to_string(),
                last_update: OffsetDateTime::UNIX_EPOCH,
                decommission: Some(PoolDecommissionInfo {
                    total_size: 1_000,
                    current_size: 250,
                    items_decommissioned: 1,
                    ..Default::default()
                }),
            },
            (RebalStatus::None, false),
        );

        assert_eq!(item.status, "decommissioning");
        assert_eq!(item.decommission_status, "unknown");
        assert!(item.decommission.is_some());
    }

    #[test]
    fn admin_pool_list_item_serializes_admin_api_fields() {
        let item = DefaultAdminUsecase::pool_list_item_from_status(
            PoolStatus {
                id: 1,
                cmd_line: "pool-1".to_string(),
                last_update: OffsetDateTime::UNIX_EPOCH,
                decommission: None,
            },
            (RebalStatus::Completed, false),
        );

        let value = serde_json::to_value(item).unwrap();

        assert_eq!(
            value,
            serde_json::json!({
                "id": 1,
                "cmdline": "pool-1",
                "lastUpdate": "1970-01-01T00:00:00Z",
                "totalSize": 0,
                "currentSize": 0,
                "usedSize": 0,
                "used": 0.0,
                "status": "active",
                "decommissionStatus": "none",
                "rebalanceStatus": "completed",
                "decommissionInfo": null
            })
        );
    }

    #[test]
    fn admin_pool_list_item_saturates_used_size_when_current_exceeds_total() {
        let pool = PoolStatus {
            id: 0,
            cmd_line: "pool-0".to_string(),
            last_update: OffsetDateTime::UNIX_EPOCH,
            decommission: Some(PoolDecommissionInfo {
                total_size: 100,
                current_size: 150,
                ..Default::default()
            }),
        };

        let item = DefaultAdminUsecase::pool_list_item_from_status(pool, (RebalStatus::None, false));

        assert_eq!(item.total_size, 100);
        assert_eq!(item.current_size, 150);
        assert_eq!(item.used_size, 0);
        assert_eq!(item.used, 0.0);
    }

    #[test]
    fn admin_pool_list_item_maps_running_decommission_status() {
        let pool = PoolStatus {
            id: 0,
            cmd_line: "pool-0".to_string(),
            last_update: OffsetDateTime::UNIX_EPOCH,
            decommission: Some(PoolDecommissionInfo {
                total_size: 1_000,
                current_size: 500,
                start_time: Some(OffsetDateTime::UNIX_EPOCH),
                ..Default::default()
            }),
        };

        let item = DefaultAdminUsecase::pool_list_item_from_status(pool, (RebalStatus::Started, false));

        assert_eq!(item.status, "decommissioning");
        assert_eq!(item.decommission_status, "running");
        assert_eq!(item.rebalance_status, "started");
    }

    #[test]
    fn admin_pool_list_item_keeps_decommission_state_ahead_of_rebalance_state() {
        let item = DefaultAdminUsecase::pool_list_item_from_status(
            PoolStatus {
                id: 0,
                cmd_line: "pool-0".to_string(),
                last_update: OffsetDateTime::UNIX_EPOCH,
                decommission: Some(PoolDecommissionInfo {
                    failed: true,
                    ..Default::default()
                }),
            },
            (RebalStatus::Started, false),
        );

        assert_eq!(item.status, "blocked");
        assert_eq!(item.decommission_status, "failed");
        assert_eq!(item.rebalance_status, "started");
    }

    /// A durable capacity pause must be distinguishable from "slow but
    /// progressing": the pause surfaces its own waiting reason, the persisted
    /// detail.
    #[test]
    fn admin_pool_list_item_exposes_decommission_capacity_pause() {
        let item = DefaultAdminUsecase::pool_list_item_from_status(
            PoolStatus {
                id: 0,
                cmd_line: "pool-0".to_string(),
                last_update: OffsetDateTime::UNIX_EPOCH,
                decommission: Some(PoolDecommissionInfo {
                    start_time: Some(OffsetDateTime::UNIX_EPOCH),
                    total_size: 1_000,
                    current_size: 500,
                    capacity_blocked_reason: Some("target pool 1 target capacity mutation gate is busy".to_string()),
                    ..Default::default()
                }),
            },
            (RebalStatus::None, false),
        );

        let value = serde_json::to_value(item).expect("paused pool status should serialize");
        assert_eq!(value["decommissionInfo"]["waitingReason"], "capacity");
        assert_eq!(
            value["decommissionInfo"]["capacityBlockedReason"],
            "target pool 1 target capacity mutation gate is busy"
        );
    }

    /// A pause caused by a source cleanup that kept failing is not a capacity
    /// problem and must not be reported as one.
    #[test]
    fn admin_pool_list_item_exposes_decommission_source_cleanup_pause() {
        let reason = "source cleanup blocked: decommission bucket b set 0 finished with 1 deferred entries remaining; \
                      deferral cause: decommission cleanup_delete_object failed for b/o: erasure write quorum";
        let item = DefaultAdminUsecase::pool_list_item_from_status(
            PoolStatus {
                id: 0,
                cmd_line: "pool-0".to_string(),
                last_update: OffsetDateTime::UNIX_EPOCH,
                decommission: Some(PoolDecommissionInfo {
                    start_time: Some(OffsetDateTime::UNIX_EPOCH),
                    total_size: 1_000,
                    current_size: 500,
                    capacity_blocked_reason: Some(reason.to_string()),
                    ..Default::default()
                }),
            },
            (RebalStatus::None, false),
        );

        let value = serde_json::to_value(item).expect("paused pool status should serialize");
        assert_eq!(value["decommissionInfo"]["waitingReason"], "source_cleanup");
        assert_eq!(value["decommissionInfo"]["capacityBlockedReason"], reason);
    }

    /// Once the pause clears, `waitingReason` must return to the worker states
    /// without retaining a stale capacity reason.
    #[test]
    fn admin_pool_list_item_clears_capacity_pause() {
        let item = DefaultAdminUsecase::pool_list_item_from_status(
            PoolStatus {
                id: 0,
                cmd_line: "pool-0".to_string(),
                last_update: OffsetDateTime::UNIX_EPOCH,
                decommission: Some(PoolDecommissionInfo {
                    start_time: Some(OffsetDateTime::UNIX_EPOCH),
                    ..Default::default()
                }),
            },
            (RebalStatus::None, false),
        );

        let value = serde_json::to_value(item).expect("resumed pool status should serialize");
        assert!(value["decommissionInfo"]["waitingReason"].is_null());
        assert!(value["decommissionInfo"].get("capacityBlockedReason").is_none());
    }

    #[test]
    fn admin_pool_list_item_exposes_queued_decommission_state() {
        let item = DefaultAdminUsecase::pool_list_item_from_status(
            PoolStatus {
                id: 3,
                cmd_line: "pool-3".to_string(),
                last_update: OffsetDateTime::UNIX_EPOCH,
                decommission: Some(PoolDecommissionInfo {
                    queued: true,
                    queued_buckets: vec!["bucket-a".to_string(), ".rustfs.sys/config".to_string()],
                    decommissioned_buckets: vec!["bucket-done".to_string()],
                    bucket: "bucket-a".to_string(),
                    prefix: "prefix/".to_string(),
                    object: "object.txt".to_string(),
                    stage: "migrate_object".to_string(),
                    items_decommissioned: 7,
                    items_decommission_failed: 1,
                    bytes_done: 1024,
                    bytes_failed: 64,
                    unresolved_entries: vec![DecommissionUnresolvedEntry {
                        bucket: "bucket-a".to_string(),
                        object: "prefix/unresolved.txt".to_string(),
                        pool_index: 3,
                        set_index: 1,
                        source_generation: OffsetDateTime::UNIX_EPOCH,
                        candidate_count: 2,
                        disk_error_count: 1,
                        observed_at: OffsetDateTime::UNIX_EPOCH,
                        reason: "metadata_resolution_failed".to_string(),
                    }],
                    ..Default::default()
                }),
            },
            (RebalStatus::None, false),
        );

        assert_eq!(item.status, "decommissioning");
        assert_eq!(item.decommission_status, "queued");
        let value = serde_json::to_value(item).expect("admin pool status should serialize");
        assert_eq!(value["decommissionInfo"]["queued"], true);
        assert_eq!(
            value["decommissionInfo"]["queuedBuckets"],
            serde_json::json!(["bucket-a", ".rustfs.sys/config"])
        );
        assert_eq!(value["decommissionInfo"]["decommissionedBuckets"], serde_json::json!(["bucket-done"]));
        assert_eq!(value["decommissionInfo"]["bucket"], "bucket-a");
        assert_eq!(value["decommissionInfo"]["prefix"], "prefix/");
        assert_eq!(value["decommissionInfo"]["object"], "object.txt");
        assert_eq!(value["decommissionInfo"]["stage"], "migrate_object");
        assert_eq!(value["decommissionInfo"]["objectsDecommissioned"], 7);
        assert_eq!(value["decommissionInfo"]["objectsDecommissionedFailed"], 1);
        assert_eq!(value["decommissionInfo"]["bytesDecommissioned"], 1024);
        assert_eq!(value["decommissionInfo"]["bytesDecommissionedFailed"], 64);
        assert_eq!(value["decommissionInfo"]["unresolvedEntries"][0]["bucket"], "bucket-a");
        assert_eq!(value["decommissionInfo"]["unresolvedEntries"][0]["object"], "prefix/unresolved.txt");
        assert_eq!(
            value["decommissionInfo"]["unresolvedEntries"][0]["sourceGeneration"],
            "1970-01-01T00:00:00Z"
        );
        assert_eq!(value["decommissionInfo"]["unresolvedEntries"][0]["reason"], "metadata_resolution_failed");
        assert_eq!(value["decommissionInfo"]["waitingReason"], "queued");
    }

    #[test]
    fn admin_pool_list_item_maps_terminal_decommission_statuses() {
        let complete = DefaultAdminUsecase::pool_decommission_status(Some(&PoolDecommissionInfo {
            complete: true,
            ..Default::default()
        }));
        let failed = DefaultAdminUsecase::pool_decommission_status(Some(&PoolDecommissionInfo {
            failed: true,
            ..Default::default()
        }));
        let canceled = DefaultAdminUsecase::pool_decommission_status(Some(&PoolDecommissionInfo {
            canceled: true,
            ..Default::default()
        }));
        let queued = DefaultAdminUsecase::pool_decommission_status(Some(&PoolDecommissionInfo {
            queued: true,
            ..Default::default()
        }));
        let idle = DefaultAdminUsecase::pool_decommission_status(None);

        assert_eq!(complete, "complete");
        assert_eq!(failed, "failed");
        assert_eq!(canceled, "canceled");
        assert_eq!(queued, "queued");
        assert_eq!(idle, "none");
    }

    #[test]
    fn admin_pool_list_item_keeps_rebalance_failure_separate_from_pool_state() {
        let item = DefaultAdminUsecase::pool_list_item_from_status(
            PoolStatus {
                id: 1,
                cmd_line: "pool-1".to_string(),
                last_update: OffsetDateTime::UNIX_EPOCH,
                decommission: None,
            },
            (RebalStatus::Failed, false),
        );

        assert_eq!(item.status, "active");
        assert_eq!(item.decommission_status, "none");
        assert_eq!(item.rebalance_status, "failed");
    }

    #[test]
    fn admin_pool_list_item_maps_started_rebalance_to_pool_rebalancing() {
        let item = DefaultAdminUsecase::pool_list_item_from_status(
            PoolStatus {
                id: 1,
                cmd_line: "pool-1".to_string(),
                last_update: OffsetDateTime::UNIX_EPOCH,
                decommission: None,
            },
            (RebalStatus::Started, false),
        );

        assert_eq!(item.status, "rebalancing");
        assert_eq!(item.decommission_status, "none");
        assert_eq!(item.rebalance_status, "started");
    }

    #[test]
    fn admin_pool_list_item_maps_stopping_rebalance_status() {
        let item = DefaultAdminUsecase::pool_list_item_from_status(
            PoolStatus {
                id: 1,
                cmd_line: "pool-1".to_string(),
                last_update: OffsetDateTime::UNIX_EPOCH,
                decommission: None,
            },
            (RebalStatus::Started, true),
        );

        assert_eq!(item.status, "rebalancing");
        assert_eq!(item.decommission_status, "none");
        assert_eq!(item.rebalance_status, "stopping");
    }

    #[test]
    fn admin_pool_lifecycle_state_distinguishes_decommission_terminal_states() {
        let complete = DefaultAdminUsecase::pool_lifecycle_state(
            Some(&PoolDecommissionInfo {
                complete: true,
                ..Default::default()
            }),
            DefaultAdminUsecase::REBALANCE_STATUS_NONE,
        );
        let failed = DefaultAdminUsecase::pool_lifecycle_state(
            Some(&PoolDecommissionInfo {
                failed: true,
                ..Default::default()
            }),
            DefaultAdminUsecase::REBALANCE_STATUS_NONE,
        );
        let canceled = DefaultAdminUsecase::pool_lifecycle_state(
            Some(&PoolDecommissionInfo {
                canceled: true,
                ..Default::default()
            }),
            DefaultAdminUsecase::REBALANCE_STATUS_NONE,
        );
        let rebalancing = DefaultAdminUsecase::pool_lifecycle_state(None, DefaultAdminUsecase::REBALANCE_STATUS_STARTED);

        assert_eq!(complete, "decommissioned");
        assert_eq!(failed, "blocked");
        assert_eq!(canceled, "blocked");
        assert_eq!(rebalancing, "rebalancing");
    }

    #[test]
    fn admin_decommission_status_serializes_task_status_and_pool_status() {
        let item = DefaultAdminUsecase::decommission_pool_status_from_status(
            PoolStatus {
                id: 3,
                cmd_line: "pool-3".to_string(),
                last_update: OffsetDateTime::UNIX_EPOCH,
                decommission: Some(PoolDecommissionInfo {
                    failed: true,
                    ..Default::default()
                }),
            },
            (RebalStatus::Started, false),
        );

        let value = serde_json::to_value(item).expect("decommission status should serialize");

        assert_eq!(
            value,
            serde_json::json!({
                "id": 3,
                "cmdline": "pool-3",
                "status": "failed",
                "poolStatus": "blocked",
                "decommissionInfo": {
                    "startTime": null,
                    "startSize": 0,
                    "totalSize": 0,
                    "currentSize": 0,
                    "complete": false,
                    "failed": true,
                    "canceled": false,
                    "queued": false,
                    "queuedBuckets": [],
                    "decommissionedBuckets": [],
                    "bucket": "",
                    "prefix": "",
                    "object": "",
                    "stage": "",
                    "objectsDecommissioned": 0,
                    "objectsDecommissionedFailed": 0,
                    "bytesDecommissioned": 0,
                    "bytesDecommissionedFailed": 0,
                    "waitingReason": null
                }
            })
        );
    }

    #[test]
    fn admin_pool_status_wire_contract_preserves_zero_used_bytes_when_pool_is_drained() {
        let capacity = 1_099_511_627_776_usize;
        let item = DefaultAdminUsecase::pool_list_item_from_status(
            PoolStatus {
                id: 0,
                cmd_line: "http://node{1...4}:9000/data/rustfs{1...4}".to_string(),
                last_update: OffsetDateTime::UNIX_EPOCH,
                decommission: Some(PoolDecommissionInfo {
                    total_size: capacity,
                    current_size: capacity,
                    start_size: capacity / 2,
                    complete: true,
                    ..Default::default()
                }),
            },
            (RebalStatus::None, false),
        );

        let value = serde_json::to_value(item).expect("pool status should serialize");
        assert_eq!(value["totalSize"], serde_json::json!(capacity));
        assert_eq!(value["currentSize"], serde_json::json!(capacity));
        assert_eq!(value["usedSize"], serde_json::json!(0));
        assert_eq!(value["used"], serde_json::json!(0.0));
        assert_eq!(value["status"], serde_json::json!("decommissioned"));
        assert_eq!(value["decommissionStatus"], serde_json::json!("complete"));
        assert_eq!(value["decommissionInfo"]["currentSize"], serde_json::json!(capacity));
    }
}
