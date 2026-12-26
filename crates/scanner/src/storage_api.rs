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

use std::collections::HashMap;
use std::sync::Arc;

#[cfg(test)]
use http::HeaderMap;
use rustfs_lock::NamespaceLockWrapper;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[cfg(test)]
pub(crate) mod remote_transport_fixture {
    pub(crate) use rustfs_ecstore::api::disk::error::{Error, Result};
    pub(crate) use rustfs_ecstore::api::disk::{FileReader, FileWriter};
    pub(crate) use rustfs_ecstore::api::rpc::test_util::remote_disk_with_transport;
    pub(crate) use rustfs_ecstore::api::rpc::{
        InternodeDataTransport, InternodeDataTransportCapabilities, NsScannerCapabilityRequest, NsScannerStreamRequest,
        ReadStreamRequest, WalkDirStreamRequest, WriteStreamRequest,
    };
    pub(crate) use rustfs_storage_api::{NS_SCANNER_PROTOCOL_VERSION, NsScannerCapabilityResponse};
}

pub(crate) use rustfs_ecstore::api::rpc::with_rpc_background_request as ecstore_with_rpc_background_request;
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::rpc::{
    gen_signature_headers as ecstore_gen_signature_headers, rpc_background_admission as ecstore_rpc_background_admission,
};
pub(crate) use rustfs_ecstore::spawn_blocking_with_resource_ownership as ecstore_spawn_blocking_with_resource_ownership;
pub(crate) use rustfs_ecstore::with_background_disk_io as ecstore_with_background_disk_io;
pub(crate) use rustfs_ecstore::with_background_resource_set as ecstore_with_background_resource_set;
#[cfg(test)]
pub(crate) use rustfs_ecstore::with_background_resource_unit as ecstore_with_background_resource_unit;

#[cfg(test)]
pub(crate) use rustfs_gateway_types::persistence::PersistedLifecycleRule as EcstoreLifecycleRule;
pub(crate) use rustfs_gateway_types::persistence::{
    PersistedLifecycleConfiguration as EcstoreBucketLifecycleConfiguration,
    PersistedLifecycleFilter as EcstoreLifecycleRuleFilter,
};
pub(crate) use rustfs_gateway_types::persistence::{
    PersistedObjectLockConfiguration as EcstoreObjectLockConfiguration,
    PersistedVersioningConfiguration as EcstoreVersioningConfiguration,
};

#[cfg(test)]
pub(crate) use rustfs_ecstore::api::data_usage::load_admin_usage_snapshot as ecstore_load_admin_usage_snapshot;
pub(crate) use rustfs_ecstore::api::data_usage::{
    MAX_SCANNER_PAUSE_BACKLOG_BYTES, ScannerPauseBacklogRetirementError, ScannerPauseBacklogRetirementPlan,
    ScannerPauseBacklogRetirementReplica, register_prefix_usage_invalidation_hook,
    register_scanner_pause_backlog_retirement_planner,
};
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::data_usage::{NativeScannerPauseBacklogWriteFault, SourceCleanupDeleteBarrier};
pub(crate) use rustfs_ecstore::api::runtime::register_scanner_maintenance_change_hook;

pub(crate) use rustfs_ecstore::api::bucket::BucketIncarnationFenceGuard as EcstoreBucketIncarnationFenceGuard;
pub(crate) use rustfs_ecstore::api::bucket::bucket_target_sys::BucketTargetSys as EcstoreBucketTargetSys;
pub(crate) use rustfs_ecstore::api::bucket::lifecycle::bucket_lifecycle_audit::LcEventSrc as EcstoreLcEventSrc;
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::bucket::lifecycle::bucket_lifecycle_ops::ExpiryState as EcstoreExpiryState;
pub(crate) use rustfs_ecstore::api::bucket::lifecycle::bucket_lifecycle_ops::{
    apply_expiry_rule as ecstore_apply_expiry_rule,
    apply_transition_rule_with_incarnation as ecstore_apply_transition_rule_with_incarnation,
    lifecycle_version_delete_target as ecstore_lifecycle_version_delete_target,
};
pub(crate) use rustfs_ecstore::api::bucket::lifecycle::lifecycle::object_opts_from_object_info as ecstore_object_opts_from_object_info;
pub(crate) use rustfs_ecstore::api::bucket::metadata::is_vector_pagination_session;
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::bucket::metadata_sys::init_bucket_metadata_sys as ecstore_init_bucket_metadata_sys;
pub(crate) use rustfs_ecstore::api::bucket::metadata_sys::read_hourly_lifecycle_config;
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::bucket::metadata_sys::replace_hourly_lifecycle_config;
pub(crate) use rustfs_ecstore::api::bucket::metadata_sys::{
    BucketMetadataMutationGuard as EcstoreBucketMetadataMutationGuard, BucketMetadataSys as EcstoreBucketMetadataSys,
    ScannerBucketIncarnationReadGuard as EcstoreScannerBucketIncarnationReadGuard,
    get_expiration_lifecycle_configs as ecstore_get_expiration_lifecycle_configs,
    get_lifecycle_config as ecstore_get_lifecycle_config, get_object_lock_config as ecstore_get_object_lock_config,
    get_replication_config as ecstore_get_replication_config,
};
pub(crate) use rustfs_ecstore::api::bucket::replication::{
    ReplicateObjectInfo, ReplicationConfig as EcstoreReplicationConfig,
    ReplicationConfigurationExt as EcstoreReplicationConfigurationExt,
    ReplicationHealQueueResult as EcstoreReplicationHealQueueResult,
    ReplicationQueueAdmission as EcstoreReplicationQueueAdmission, ReplicationScannerBridge as EcstoreReplicationScannerBridge,
    ReplicationType, is_site_replication_rule as ecstore_is_site_replication_rule,
};
pub(crate) use rustfs_ecstore::api::bucket::replication::{ReplicationStatusType, VersionPurgeStatusType};
pub(crate) use rustfs_ecstore::api::bucket::target::BucketTargets as EcstoreBucketTargets;
pub(crate) use rustfs_ecstore::api::bucket::versioning::VersioningApi as EcstoreVersioningApi;
pub(crate) use rustfs_ecstore::api::bucket::versioning_sys::BucketVersioningSys as EcstoreBucketVersioningSys;
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::bucket::{
    metadata_sys::BucketMetadataSys as EcstoreQuotaMetadataSys,
    quota::{QuotaError as EcstoreQuotaError, checker::QuotaChecker as EcstoreQuotaChecker},
};
pub(crate) use rustfs_ecstore::api::cache::{
    ListPathRawOptions as EcstoreListPathRawOptions, list_path_raw as ecstore_list_path_raw,
};
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::capacity::PoolDecommissionInfo as EcstorePoolDecommissionInfo;
pub(crate) use rustfs_ecstore::api::capacity::{
    is_reserved_or_invalid_bucket as ecstore_is_reserved_or_invalid_bucket, path2_bucket_object as ecstore_path2_bucket_object,
    path2_bucket_object_with_base_path as ecstore_path2_bucket_object_with_base_path,
};
pub(crate) use rustfs_ecstore::api::config::com::{read_config as ecstore_read_config, save_config as ecstore_save_config};
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::config::init as ecstore_config_init;
pub(crate) use rustfs_ecstore::api::config::storageclass::{
    RRS as ECSTORE_STORAGECLASS_RRS, STANDARD as ECSTORE_STORAGECLASS_STANDARD,
};
pub(crate) use rustfs_ecstore::api::data_usage::{
    invalidate_admin_data_usage_snapshot_cache as ecstore_invalidate_admin_data_usage_snapshot_cache,
    invalidate_data_usage_snapshot_cache as ecstore_invalidate_data_usage_snapshot_cache,
    replace_bucket_usage_memory_from_info as ecstore_replace_bucket_usage_memory_from_info,
};
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::disk::endpoint::Endpoint as EcstoreEndpoint;
pub(crate) use rustfs_ecstore::api::disk::error::{DiskError as EcstoreDiskError, Result as EcstoreDiskResult};
pub(crate) use rustfs_ecstore::api::disk::{
    BUCKET_META_PREFIX as ECSTORE_BUCKET_META_PREFIX, Bytes as EcstoreDiskBytes, Disk as EcstoreDisk, DiskAPI as EcstoreDiskAPI,
    DiskInfo as EcstoreDiskInfo, DiskInfoOptions as EcstoreDiskInfoOptions, DiskLocation as EcstoreDiskLocation,
    NsScannerOpenRequest as EcstoreNsScannerOpenRequest, RUSTFS_META_BUCKET as ECSTORE_RUSTFS_META_BUCKET,
    STORAGE_FORMAT_FILE as ECSTORE_STORAGE_FORMAT_FILE, ScanGuard as EcstoreScanGuard,
};
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::disk::{
    DiskOption as EcstoreDiskOption, DiskStore as EcstoreDiskStore, new_disk as ecstore_new_disk,
};
#[cfg(all(test, unix))]
pub(crate) use rustfs_ecstore::api::disk::{
    LocalPublicationPause as EcstoreLocalPublicationPause, LocalPublicationStage as EcstoreLocalPublicationStage,
};
pub(crate) use rustfs_ecstore::api::error::{
    Error as EcstoreErrorType, Result as EcstoreResultType, StorageError as EcstoreStorageError,
};
pub(crate) use rustfs_ecstore::api::event::{EventArgs as EcstoreEventArgs, send_event as ecstore_send_event};
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::layout::{
    EndpointServerPools as EcstoreEndpointServerPools, Endpoints as EcstoreEndpoints, PoolEndpoints as EcstorePoolEndpoints,
    SetupType as EcstoreSetupType,
};
pub(crate) use rustfs_ecstore::api::notification::scanner_peer_transport_error_message_is_retryable;
pub(crate) use rustfs_ecstore::api::notification::{
    NotificationSys as EcstoreNotificationSys, ScannerPublicationLeaseGrant as EcstoreScannerPublicationLeaseGrant,
};
pub(crate) use rustfs_ecstore::api::object::{
    SCANNER_PUBLICATION_LEASE_FENCE_METADATA_KEY, ScannerPublicationCommitScope, ScannerPublicationCommitState,
};
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::rebalance::{
    RebalStatus as EcstoreRebalStatus, RebalanceInfo as EcstoreRebalanceInfo, RebalanceMeta as EcstoreRebalanceMeta,
    RebalanceStats as EcstoreRebalanceStats,
};
pub(crate) use rustfs_ecstore::api::rpc::{
    ScannerBucketListing as EcstoreScannerBucketListing,
    ScannerDirtyUsageAcknowledgement as EcstoreScannerDirtyUsageAcknowledgement,
    ScannerPeerDirtyUsageSnapshot as EcstoreScannerPeerDirtyUsageSnapshot,
    ScannerScopedDirtyUsageAckEntry as EcstoreScannerScopedDirtyUsageAckEntry,
};
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::rpc::{
    ScannerPeerDirtyUsageBucket as EcstoreScannerPeerDirtyUsageBucket, ScannerPublicationLease as EcstoreScannerPublicationLease,
};
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::runtime::InstanceContext as EcstoreInstanceContext;
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::runtime::set_object_store_resolver as ecstore_set_object_store_resolver;
pub(crate) use rustfs_ecstore::api::runtime::{
    expiry_state_handle as ecstore_expiry_state_handle, global_tier_config_mgr as ecstore_get_global_tier_config_mgr,
    object_store_handle as ecstore_resolve_object_store_handle,
    register_scanner_recovery_wake_hook as ecstore_register_scanner_recovery_wake_hook, setup_is_erasure as ecstore_is_erasure,
};
pub(crate) use rustfs_ecstore::api::set_disk::SetDisks as EcstoreSetDisks;
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::storage::SCANNER_PUBLICATION_LEASE_TTL_MS as ECSTORE_SCANNER_PUBLICATION_LEASE_TTL_MS;
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::storage::init_local_disks as ecstore_init_local_disks;
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::storage::init_local_disks_with_instance_ctx as ecstore_init_local_disks_with_instance_ctx;
pub(crate) use rustfs_ecstore::api::storage::{
    ECStore as EcstoreStore, ScannerDataMovementPauseStatus as EcstoreScannerDataMovementPauseStatus,
};
pub(crate) use rustfs_lifecycle::{
    Evaluator as EcstoreEvaluator, Event as EcstoreEvent, Lifecycle as EcstoreLifecycle, ObjectOpts as EcstoreObjectOpts,
    TRANSITION_COMPLETE as ECSTORE_TRANSITION_COMPLETE,
};
use rustfs_storage_api as storage_contracts;

#[cfg(feature = "diagnostic-read-version-caller")]
pub(crate) mod ecstore_diagnostic {
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::diagnostic::current_read_version_entry_source;
    pub(crate) use rustfs_ecstore::api::diagnostic::{
        ReadVersionContextBoundary, ReadVersionEntrySource, observe_read_version_context_boundary, with_read_version_entry,
    };
}

#[cfg(test)]
pub(crate) type EcstoreHealResultItem = <EcstoreStore as storage_contracts::HealOperations>::HealResultItem;

pub(crate) mod owner {
    #[cfg(test)]
    pub(crate) use super::EcstoreExpiryState;
    #[cfg(test)]
    pub(crate) use super::ecstore_set_object_store_resolver;
    #[cfg(test)]
    pub(crate) use super::ecstore_spawn_blocking_with_resource_ownership;
    pub(crate) use super::ecstore_with_background_resource_set;
    #[cfg(test)]
    pub(crate) use super::storage_contracts::DiskSetSelector;
    #[cfg(all(test, unix))]
    pub(crate) use super::{
        EcstoreLocalPublicationPause, EcstoreLocalPublicationStage, ecstore_with_background_disk_io,
        ecstore_with_background_resource_unit,
    };
    pub(crate) use super::{
        MAX_SCANNER_PAUSE_BACKLOG_BYTES, ScannerPauseBacklogRetirementError, ScannerPauseBacklogRetirementPlan,
        ScannerPauseBacklogRetirementReplica, register_prefix_usage_invalidation_hook, register_scanner_maintenance_change_hook,
        register_scanner_pause_backlog_retirement_planner,
    };
    #[cfg(test)]
    pub(crate) use super::{NativeScannerPauseBacklogWriteFault, SourceCleanupDeleteBarrier};
    pub(crate) use rustfs_ecstore::api::disk::{
        BackgroundEncodeBuffer as EcstoreBackgroundEncodeBuffer, BackgroundMemoryBudget as EcstoreBackgroundMemoryBudget,
        PhysicalDiskBinding, PhysicalDiskPlan,
    };

    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::object::{WriteCommitGuard, WriteCompletion};
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::set_disk::get_lock_acquire_timeout as ecstore_get_lock_acquire_timeout;
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::set_disk::test_util::{
        PutObjectCommitBarrier, PutObjectCommitPause, hold_namespace_commit as ecstore_hold_namespace_commit,
        namespace_commits_pending as ecstore_namespace_commits_pending,
    };

    pub(crate) use super::storage_contracts::{
        HTTPPreconditions, HTTPRangeSpec, NS_SCANNER_PROTOCOL_VERSION, ObjectIO, ObjectOperations, ObjectToDelete,
    };

    pub(crate) use super::{
        ECSTORE_BUCKET_META_PREFIX, ECSTORE_RUSTFS_META_BUCKET, ECSTORE_STORAGE_FORMAT_FILE, ECSTORE_STORAGECLASS_RRS,
        ECSTORE_STORAGECLASS_STANDARD, ECSTORE_TRANSITION_COMPLETE, EcstoreBucketIncarnationFenceGuard,
        EcstoreBucketLifecycleConfiguration, EcstoreBucketTargetSys, EcstoreBucketVersioningSys, EcstoreDisk, EcstoreDiskAPI,
        EcstoreDiskBytes, EcstoreDiskError, EcstoreDiskInfo, EcstoreDiskInfoOptions, EcstoreDiskLocation, EcstoreDiskResult,
        EcstoreErrorType, EcstoreEvaluator, EcstoreEvent, EcstoreEventArgs, EcstoreLcEventSrc, EcstoreLifecycle,
        EcstoreLifecycleRuleFilter, EcstoreListPathRawOptions, EcstoreNsScannerOpenRequest, EcstoreObjectLockConfiguration,
        EcstoreObjectOpts, EcstoreReplicationConfigurationExt, EcstoreReplicationScannerBridge, EcstoreResultType,
        EcstoreScanGuard, EcstoreSetDisks, EcstoreStorageError, EcstoreStore, EcstoreVersioningApi,
        EcstoreVersioningConfiguration, SCANNER_PUBLICATION_LEASE_FENCE_METADATA_KEY, ScannerPublicationCommitScope,
        ScannerPublicationCommitState, ScannerReplicationHealObject, ScannerReplicationHealResult,
        ScannerReplicationQueueAdmission, ecstore_apply_expiry_rule, ecstore_apply_transition_rule_with_incarnation,
        ecstore_expiry_state_handle, ecstore_get_global_tier_config_mgr, ecstore_get_lifecycle_config,
        ecstore_get_object_lock_config, ecstore_get_replication_config, ecstore_invalidate_admin_data_usage_snapshot_cache,
        ecstore_invalidate_data_usage_snapshot_cache, ecstore_is_erasure, ecstore_is_reserved_or_invalid_bucket,
        ecstore_lifecycle_version_delete_target, ecstore_list_path_raw, ecstore_object_opts_from_object_info,
        ecstore_path2_bucket_object, ecstore_path2_bucket_object_with_base_path, ecstore_read_config,
        ecstore_replace_bucket_usage_memory_from_info, ecstore_resolve_object_store_handle, ecstore_save_config,
        ecstore_send_event, scanner_replication_config_for_lifecycle_eval,
    };

    #[cfg(test)]
    pub(crate) use super::{
        EcstoreDiskOption, EcstoreDiskStore, EcstoreEndpoint, EcstoreEndpointServerPools, EcstoreEndpoints,
        EcstoreInstanceContext, EcstoreLifecycleRule, EcstorePoolDecommissionInfo, EcstorePoolEndpoints, EcstoreRebalStatus,
        EcstoreRebalanceInfo, EcstoreRebalanceMeta, EcstoreRebalanceStats, ecstore_config_init, ecstore_init_bucket_metadata_sys,
        ecstore_init_local_disks_with_instance_ctx, ecstore_new_disk,
    };
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScannerReplicationConfig(EcstoreReplicationConfig);

impl ScannerReplicationConfig {
    pub(crate) fn new(
        config: Option<rustfs_gateway_types::persistence::PersistedReplicationConfiguration>,
        remotes: Option<EcstoreBucketTargets>,
    ) -> Self {
        Self(EcstoreReplicationConfig::new(config, remotes))
    }

    pub(crate) fn has_active_rules(&self, prefix: &str, recursive: bool) -> bool {
        !self.0.is_empty()
            && self
                .0
                .config
                .as_ref()
                .is_some_and(|config| EcstoreReplicationConfigurationExt::has_active_rules(config, prefix, recursive))
    }

    pub(crate) fn maintenance_policy(&self) -> crate::data_usage_define::MaintenancePolicy {
        use crate::data_usage_define::MaintenancePolicy;
        let Some(config) = self.0.config.as_ref().filter(|_| self.has_active_rules("", true)) else {
            return MaintenancePolicy::Inactive;
        };
        let arns = EcstoreReplicationConfigurationExt::configured_target_arns(config);
        let mut policy = config.clone();
        policy.rules.retain(|rule| rule.status != "Disabled");
        let Ok(xml) = rustfs_gateway_types::persistence::serialize_replication(&policy) else {
            return MaintenancePolicy::Unavailable;
        };
        let mut targets = self
            .0
            .remotes
            .iter()
            .flat_map(|remotes| &remotes.targets)
            .filter(|target| arns.contains(&target.arn))
            .map(|target| (target.arn.as_str(), target.reset_id.as_str(), target.reset_before_date))
            .collect::<Vec<_>>();
        targets.sort_unstable();
        MaintenancePolicy::read(false, Some(rmp_serde::to_vec(&(xml, targets))))
    }

    pub(crate) fn has_site_replication_targets(&self) -> bool {
        self.0
            .remotes
            .as_ref()
            .is_some_and(|remotes| remotes.targets.iter().any(|target| !target.deployment_id.trim().is_empty()))
            || self.0.config.as_ref().is_some_and(|config| {
                config
                    .rules
                    .iter()
                    .any(|rule| !rule.status.eq_ignore_ascii_case("Disabled") && ecstore_is_site_replication_rule(rule))
            })
    }

    pub(crate) fn has_bucket_replication_targets(&self) -> bool {
        self.0
            .remotes
            .as_ref()
            .is_some_and(|remotes| remotes.targets.iter().any(|target| target.deployment_id.trim().is_empty()))
            || self.0.config.as_ref().is_some_and(|config| {
                config
                    .rules
                    .iter()
                    .any(|rule| !rule.status.eq_ignore_ascii_case("Disabled") && !ecstore_is_site_replication_rule(rule))
            })
    }

    pub(crate) fn into_ecstore(self) -> EcstoreReplicationConfig {
        self.0
    }
}

pub(crate) fn scanner_replication_config_for_lifecycle_eval(
    config: Option<Arc<ScannerReplicationConfig>>,
) -> Option<Arc<EcstoreReplicationConfig>> {
    config.map(|config| match Arc::try_unwrap(config) {
        Ok(config) => Arc::new(config.into_ecstore()),
        Err(config) => Arc::new(config.0.clone()),
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum ScannerReplicationQueueAdmission {
    #[default]
    Skipped,
    Queued,
    Missed,
}

impl From<EcstoreReplicationQueueAdmission> for ScannerReplicationQueueAdmission {
    fn from(admission: EcstoreReplicationQueueAdmission) -> Self {
        match admission {
            EcstoreReplicationQueueAdmission::Skipped => Self::Skipped,
            EcstoreReplicationQueueAdmission::Queued => Self::Queued,
            EcstoreReplicationQueueAdmission::Missed => Self::Missed,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ScannerReplicationHealObject {
    pub(crate) bucket: String,
    pub(crate) name: String,
    pub(crate) size: i64,
    pub(crate) delete_marker: bool,
    pub(crate) target_statuses: HashMap<String, ReplicationStatusType>,
    version_purge_status: VersionPurgeStatusType,
    existing_object: bool,
    existing_object_resync: bool,
}

impl ScannerReplicationHealObject {
    #[cfg(test)]
    pub(crate) fn new(bucket: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            name: name.into(),
            ..Default::default()
        }
    }

    pub(crate) fn is_empty_identity(&self) -> bool {
        self.bucket.is_empty() && self.name.is_empty()
    }

    pub(crate) fn is_existing_object_repair(&self) -> bool {
        self.existing_object || self.existing_object_resync
    }

    pub(crate) fn has_version_purge_status(&self) -> bool {
        !self.version_purge_status.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn with_delete_marker(mut self) -> Self {
        self.delete_marker = true;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_pending_version_purge(mut self) -> Self {
        self.version_purge_status = VersionPurgeStatusType::Pending;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_existing_object(mut self) -> Self {
        self.existing_object = true;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_existing_object_resync(mut self) -> Self {
        self.existing_object_resync = true;
        self
    }
}

impl From<ReplicateObjectInfo> for ScannerReplicationHealObject {
    fn from(object: ReplicateObjectInfo) -> Self {
        Self {
            bucket: object.bucket,
            name: object.name,
            size: object.size,
            delete_marker: object.delete_marker,
            target_statuses: object.target_statuses,
            version_purge_status: object.version_purge_status,
            existing_object: object.op_type == ReplicationType::ExistingObject,
            existing_object_resync: object.existing_obj_resync.must_resync(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ScannerReplicationHealResult {
    pub(crate) object_info: ScannerReplicationHealObject,
    pub(crate) admission: ScannerReplicationQueueAdmission,
}

impl From<EcstoreReplicationHealQueueResult> for ScannerReplicationHealResult {
    fn from(result: EcstoreReplicationHealQueueResult) -> Self {
        Self {
            object_info: result.object_info.into(),
            admission: result.admission.into(),
        }
    }
}

pub(crate) mod scan {
    pub(crate) use super::storage_contracts::BucketOperations;
    #[cfg(test)]
    pub(crate) use super::storage_contracts::{
        BUCKET_LIFECYCLE_LOCK_OBJECT, DeleteBucketOptions, MakeBucketOptions, ObjectIO, StorageAdminApi,
    };
    pub(crate) use super::storage_contracts::{
        BucketOptions, NamespaceLocking, SCANNER_ACTIVITY_LEGACY_PROTOCOL_VERSION, SCANNER_ACTIVITY_PREVIOUS_PROTOCOL_VERSION,
    };
    pub use super::storage_contracts::{
        SCANNER_ACTIVITY_PROTOCOL_VERSION, SCANNER_ACTIVITY_V6_PROTOCOL_VERSION, SCANNER_ACTIVITY_V7_PROTOCOL_VERSION,
        SCANNER_DIRTY_USAGE_SNAPSHOT_MAX_ENTRIES, SCANNER_DIRTY_USAGE_SNAPSHOT_PROTOCOL_VERSION,
        SCANNER_DIRTY_USAGE_SNAPSHOT_RPC_MAX_MESSAGE_SIZE, SCANNER_SCOPED_DIRTY_USAGE_ACK_MAX_ENTRIES,
    };
    #[cfg(test)]
    pub(crate) use super::{
        EcstoreScannerPeerDirtyUsageBucket, EcstoreScannerPeerDirtyUsageSnapshot, EcstoreScannerPublicationLease,
        EcstoreScannerPublicationLeaseGrant,
    };
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::bucket::metadata_sys::acquire_scanner_bucket_incarnation_fence as ecstore_scanner_ack_fence;
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::disk::HEALING_MARKER_PATH;
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::notification::new_global_notification_sys;
}

pub(crate) mod scanner_io {
    pub(crate) use super::storage_contracts::{BucketInfo, BucketOptions, NsScannerCapabilities};
    #[cfg(test)]
    pub(crate) use super::storage_contracts::{HTTPRangeSpec, ObjectIO};
    pub(crate) use rustfs_ecstore::api::layout::EndpointServerPools;
    pub(crate) use rustfs_ecstore::api::runtime::{
        ScannerUsageWatchKnown, ScannerUsageWatchObservation, ScannerUsageWatchRequest,
    };
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::{
        bucket::{
            lifecycle::bucket_lifecycle_ops::init_background_expiry,
            metadata::{BUCKET_LIFECYCLE_CONFIG, BUCKET_REPLICATION_CONFIG},
            metadata_sys::update as update_bucket_metadata,
        },
        data_usage::{
            apply_bucket_usage_memory_overlay, get_bucket_usage_memory, load_admin_data_usage_from_backend_cached,
            load_data_usage_from_backend, record_bucket_object_delete_memory, record_bucket_object_write_memory,
            replace_bucket_usage_memory_from_info, store_data_usage_in_backend as seed_persisted_usage,
        },
    };
}

pub(crate) type ScannerBucketListing = EcstoreScannerBucketListing;
pub(crate) type ScannerDataMovementPauseStatus = EcstoreScannerDataMovementPauseStatus;
pub(crate) type ScannerNotificationSys = EcstoreNotificationSys;

#[async_trait::async_trait]
pub(crate) trait ScannerStorage:
    crate::ScannerObjectIO
    + crate::ScannerConfigObjectDelete
    + storage_contracts::BucketOperations<Error = EcstoreErrorType>
    + storage_contracts::NamespaceLocking<Error = EcstoreErrorType, NamespaceLock = NamespaceLockWrapper>
{
    fn scanner_topology_digest(&self) -> [u8; 32];
    fn scanner_store_id(&self) -> uuid::Uuid {
        uuid::Uuid::nil()
    }
    fn scanner_topology_retired(&self) -> bool {
        false
    }
    fn scanner_topology_generation_watcher(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        None
    }
    async fn scanner_bucket_metadata_sys(&self) -> EcstoreResultType<EcstoreBucketMetadataSys>;
    fn scanner_local_node_name(&self) -> Option<String> {
        None
    }
    fn scanner_namespace_mutation_generation(&self) -> u64;
    async fn scanner_data_movement_activity(&self) -> (bool, bool, u64);
    async fn scanner_data_usage_publication_blocked(&self) -> bool;
    async fn scanner_data_movement_publication_blocked(&self) -> bool;
    async fn scanner_data_movement_pause_status(&self) -> ScannerDataMovementPauseStatus;
    fn scanner_data_movement_generation(&self) -> u64;
    fn scanner_data_movement_changed(&self) -> Arc<Notify>;
    fn scanner_notification_system(&self) -> Option<Arc<ScannerNotificationSys>>;
    async fn scanner_usage_watch_store_handle(&self) -> Option<Arc<EcstoreStore>> {
        None
    }
    /// Backends without producer watches cannot authorize nonempty proofs.
    async fn scanner_verify_usage_watches(&self, proofs: &[crate::scanner_io::ScannerUsageWatchProof]) -> bool {
        proofs.is_empty()
    }
    async fn setup_is_erasure(&self) -> bool;
    async fn setup_is_dist_erasure(&self) -> bool;
    async fn setup_is_erasure_sd(&self) -> bool;
    async fn list_bucket_for_scanner(&self, opts: &storage_contracts::BucketOptions) -> EcstoreResultType<ScannerBucketListing>;
    async fn heal_divergent_bucket_for_scanner(&self, _bucket: &str) -> EcstoreResultType<bool> {
        Ok(false)
    }
    /// Remove metadata that outlived its bucket; backends without buckets have none.
    async fn reclaim_deleted_bucket_metadata(&self, _cancel: &CancellationToken) -> EcstoreResultType<usize> {
        Ok(0)
    }
    fn all_set_disks(&self) -> Vec<Arc<EcstoreSetDisks>>;
    async fn scanner_pause_backlog_writable_set_disks(&self) -> Vec<Arc<EcstoreSetDisks>>;
    async fn save_scanner_pause_backlog_replica_for_membership(
        self: Arc<Self>,
        pool_index: usize,
        set_index: usize,
        data: Vec<u8>,
        preconditions: storage_contracts::HTTPPreconditions,
        writable_pool_indices: Arc<[usize]>,
    ) -> EcstoreResultType<()>;
    #[cfg(test)]
    fn scanner_observed_probe_store_key(&self) -> usize;
}

#[async_trait::async_trait]
impl ScannerStorage for EcstoreStore {
    async fn scanner_bucket_metadata_sys(&self) -> EcstoreResultType<EcstoreBucketMetadataSys> {
        self.instance_bucket_metadata_sys().await
    }

    async fn scanner_usage_watch_store_handle(&self) -> Option<Arc<EcstoreStore>> {
        EcstoreStore::scanner_usage_watch_store_handle(self).await
    }
    async fn scanner_verify_usage_watches(&self, proofs: &[crate::scanner_io::ScannerUsageWatchProof]) -> bool {
        for batch in proofs.chunks(4) {
            let checks = batch.iter().map(|proof| proof.verify_with_store(self)).collect::<Vec<_>>();
            if futures::future::join_all(checks).await.into_iter().any(|valid| !valid) {
                return false;
            }
        }
        true
    }

    fn scanner_topology_digest(&self) -> [u8; 32] {
        crate::scanner::scanner_topology_digest(self)
    }

    fn scanner_store_id(&self) -> uuid::Uuid {
        self.id
    }

    fn scanner_topology_retired(&self) -> bool {
        EcstoreStore::is_retired(self)
    }

    fn scanner_topology_generation_watcher(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        Some(EcstoreStore::subscribe_topology_generation(self))
    }

    fn scanner_local_node_name(&self) -> Option<String> {
        self.endpoints()
            .0
            .iter()
            .flat_map(|pool| pool.endpoints.as_ref().iter())
            .find(|endpoint| endpoint.is_local)
            .map(|endpoint| endpoint.grid_host())
    }

    fn scanner_namespace_mutation_generation(&self) -> u64 {
        EcstoreStore::scanner_namespace_mutation_generation(self)
    }

    async fn reclaim_deleted_bucket_metadata(&self, cancel: &CancellationToken) -> EcstoreResultType<usize> {
        EcstoreStore::reclaim_deleted_bucket_metadata(self, cancel).await
    }

    async fn scanner_data_movement_activity(&self) -> (bool, bool, u64) {
        EcstoreStore::scanner_data_movement_activity(self).await
    }

    async fn scanner_data_usage_publication_blocked(&self) -> bool {
        EcstoreStore::scanner_data_usage_publication_blocked(self).await
    }

    async fn scanner_data_movement_publication_blocked(&self) -> bool {
        EcstoreStore::scanner_data_movement_activity(self).await.1
    }

    async fn scanner_data_movement_pause_status(&self) -> ScannerDataMovementPauseStatus {
        EcstoreStore::scanner_data_movement_pause_status(self).await
    }

    fn scanner_data_movement_generation(&self) -> u64 {
        EcstoreStore::scanner_data_movement_generation(self)
    }

    fn scanner_data_movement_changed(&self) -> Arc<Notify> {
        EcstoreStore::scanner_data_movement_changed(self)
    }

    fn scanner_notification_system(&self) -> Option<Arc<ScannerNotificationSys>> {
        EcstoreStore::notification_system(self)
    }

    async fn setup_is_erasure(&self) -> bool {
        EcstoreStore::setup_is_erasure(self).await
    }

    async fn setup_is_dist_erasure(&self) -> bool {
        EcstoreStore::setup_is_dist_erasure(self).await
    }

    async fn setup_is_erasure_sd(&self) -> bool {
        EcstoreStore::setup_is_erasure_sd(self).await
    }

    async fn list_bucket_for_scanner(&self, opts: &storage_contracts::BucketOptions) -> EcstoreResultType<ScannerBucketListing> {
        EcstoreStore::list_bucket_for_scanner(self, opts).await
    }

    async fn heal_divergent_bucket_for_scanner(&self, bucket: &str) -> EcstoreResultType<bool> {
        EcstoreStore::heal_divergent_bucket_for_scanner(self, bucket).await
    }

    fn all_set_disks(&self) -> Vec<Arc<EcstoreSetDisks>> {
        EcstoreStore::all_set_disks(self)
    }

    async fn scanner_pause_backlog_writable_set_disks(&self) -> Vec<Arc<EcstoreSetDisks>> {
        EcstoreStore::scanner_pause_backlog_writable_set_disks(self).await
    }

    async fn save_scanner_pause_backlog_replica_for_membership(
        self: Arc<Self>,
        pool_index: usize,
        set_index: usize,
        data: Vec<u8>,
        preconditions: storage_contracts::HTTPPreconditions,
        writable_pool_indices: Arc<[usize]>,
    ) -> EcstoreResultType<()> {
        EcstoreStore::save_scanner_pause_backlog_replica_for_membership(
            &self,
            pool_index,
            set_index,
            data,
            preconditions,
            writable_pool_indices,
        )
        .await
        .map(|_| ())
    }

    #[cfg(test)]
    fn scanner_observed_probe_store_key(&self) -> usize {
        std::ptr::from_ref(self).cast::<()>() as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maintenance_replication_policy_tracks_resync_configuration_not_target_health() {
        use crate::data_usage_define::MaintenancePolicy;
        use rustfs_ecstore::api::bucket::target::BucketTarget;
        use rustfs_gateway_types::persistence::{
            PersistedReplicationConfiguration, PersistedReplicationDestination, PersistedReplicationRule,
        };

        let arn = "arn:rustfs:replication:us-east-1:test:replica";
        let config = PersistedReplicationConfiguration {
            role: arn.to_string(),
            rules: vec![PersistedReplicationRule {
                status: "Enabled".into(),
                destination: PersistedReplicationDestination {
                    bucket: arn.into(),
                    ..Default::default()
                },
                delete_marker_replication: None,
                delete_replication: None,
                existing_object_replication: None,
                filter: None,
                id: Some("test".into()),
                prefix: None,
                priority: Some(1),
                source_selection_criteria: None,
            }],
        };
        let mut target = BucketTarget {
            arn: arn.into(),
            reset_id: "resync".into(),
            ..Default::default()
        };
        let policy = |target| {
            ScannerReplicationConfig::new(Some(config.clone()), Some(EcstoreBucketTargets { targets: vec![target] }))
                .maintenance_policy()
        };
        let original = policy(target.clone());
        assert!(matches!(original, MaintenancePolicy::Active(_)));
        target.online = true;
        target.last_online = Some(time::OffsetDateTime::UNIX_EPOCH);
        assert_eq!(policy(target.clone()), original, "target health does not trigger a rewind");
        target.reset_before_date = Some(time::OffsetDateTime::UNIX_EPOCH);
        assert_ne!(policy(target), original, "changing the resync cutoff changes the policy");
    }

    #[derive(Debug, Default)]
    struct FakeScannerStorage;

    #[async_trait::async_trait]
    impl storage_contracts::ObjectIO for FakeScannerStorage {
        type Error = EcstoreErrorType;
        type RangeSpec = storage_contracts::HTTPRangeSpec;
        type HeaderMap = HeaderMap;
        type ObjectOptions = <EcstoreStore as storage_contracts::ObjectIO>::ObjectOptions;
        type ObjectInfo = <EcstoreStore as storage_contracts::ObjectIO>::ObjectInfo;
        type GetObjectReader = <EcstoreStore as storage_contracts::ObjectIO>::GetObjectReader;
        type PutObjectReader = <EcstoreStore as storage_contracts::ObjectIO>::PutObjectReader;

        async fn get_object_reader(
            &self,
            _bucket: &str,
            _object: &str,
            _range: Option<Self::RangeSpec>,
            _h: Self::HeaderMap,
            _opts: &Self::ObjectOptions,
        ) -> Result<Self::GetObjectReader, Self::Error> {
            Err(EcstoreErrorType::other("fake scanner storage has no object reader"))
        }

        async fn put_object(
            &self,
            _bucket: &str,
            _object: &str,
            _data: &mut Self::PutObjectReader,
            _opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            Err(EcstoreErrorType::other("fake scanner storage has no object writer"))
        }
    }

    #[async_trait::async_trait]
    impl storage_contracts::BucketOperations for FakeScannerStorage {
        type Error = EcstoreErrorType;

        async fn make_bucket(&self, _bucket: &str, _opts: &storage_contracts::MakeBucketOptions) -> Result<(), Self::Error> {
            Err(EcstoreErrorType::other("fake scanner storage cannot make buckets"))
        }

        async fn get_bucket_info(
            &self,
            _bucket: &str,
            _opts: &storage_contracts::BucketOptions,
        ) -> Result<storage_contracts::BucketInfo, Self::Error> {
            Err(EcstoreErrorType::other("fake scanner storage cannot read buckets"))
        }

        async fn list_bucket(
            &self,
            _opts: &storage_contracts::BucketOptions,
        ) -> Result<Vec<storage_contracts::BucketInfo>, Self::Error> {
            Ok(Vec::new())
        }

        async fn delete_bucket(&self, _bucket: &str, _opts: &storage_contracts::DeleteBucketOptions) -> Result<(), Self::Error> {
            Err(EcstoreErrorType::other("fake scanner storage cannot delete buckets"))
        }
    }

    #[async_trait::async_trait]
    impl storage_contracts::NamespaceLocking for FakeScannerStorage {
        type Error = EcstoreErrorType;
        type NamespaceLock = NamespaceLockWrapper;

        async fn new_ns_lock(&self, _bucket: &str, _object: &str) -> Result<Self::NamespaceLock, Self::Error> {
            Err(EcstoreErrorType::other("fake scanner storage has no namespace lock"))
        }
    }

    #[async_trait::async_trait]
    impl crate::ScannerConfigObjectDelete for FakeScannerStorage {
        async fn delete_config_object(
            &self,
            _bucket: &str,
            _object: &str,
            _opts: <EcstoreStore as storage_contracts::ObjectIO>::ObjectOptions,
        ) -> EcstoreResultType<<EcstoreStore as storage_contracts::ObjectIO>::ObjectInfo> {
            Err(EcstoreErrorType::other("fake scanner storage cannot delete objects"))
        }

        async fn scanner_data_usage_publication_admission(&self) -> Option<crate::ScannerDataUsagePublicationAdmission> {
            Some(crate::ScannerDataUsagePublicationAdmission::unfenced())
        }
    }

    #[async_trait::async_trait]
    impl ScannerStorage for FakeScannerStorage {
        async fn scanner_bucket_metadata_sys(&self) -> EcstoreResultType<EcstoreBucketMetadataSys> {
            Err(EcstoreErrorType::other("fake scanner storage has no bucket metadata"))
        }

        fn scanner_topology_digest(&self) -> [u8; 32] {
            [0; 32]
        }

        fn scanner_namespace_mutation_generation(&self) -> u64 {
            0
        }

        async fn scanner_data_movement_activity(&self) -> (bool, bool, u64) {
            (false, false, 0)
        }

        async fn scanner_data_usage_publication_blocked(&self) -> bool {
            false
        }

        async fn scanner_data_movement_publication_blocked(&self) -> bool {
            false
        }

        async fn scanner_data_movement_pause_status(&self) -> ScannerDataMovementPauseStatus {
            ScannerDataMovementPauseStatus::default()
        }

        fn scanner_data_movement_generation(&self) -> u64 {
            0
        }

        fn scanner_data_movement_changed(&self) -> Arc<Notify> {
            Arc::new(Notify::new())
        }

        fn scanner_notification_system(&self) -> Option<Arc<ScannerNotificationSys>> {
            None
        }

        async fn setup_is_erasure(&self) -> bool {
            false
        }

        async fn setup_is_dist_erasure(&self) -> bool {
            false
        }

        async fn setup_is_erasure_sd(&self) -> bool {
            true
        }

        async fn list_bucket_for_scanner(
            &self,
            _opts: &storage_contracts::BucketOptions,
        ) -> EcstoreResultType<ScannerBucketListing> {
            Err(EcstoreErrorType::other("fake scanner storage cannot list scanner buckets"))
        }

        fn all_set_disks(&self) -> Vec<Arc<EcstoreSetDisks>> {
            Vec::new()
        }

        async fn scanner_pause_backlog_writable_set_disks(&self) -> Vec<Arc<EcstoreSetDisks>> {
            Vec::new()
        }

        async fn save_scanner_pause_backlog_replica_for_membership(
            self: Arc<Self>,
            _pool_index: usize,
            _set_index: usize,
            _data: Vec<u8>,
            _preconditions: storage_contracts::HTTPPreconditions,
            _writable_pool_indices: Arc<[usize]>,
        ) -> EcstoreResultType<()> {
            Err(EcstoreErrorType::InvalidArgument(
                "scanner-backlog".into(),
                "replica".into(),
                "fake storage has no writable replicas".into(),
            ))
        }

        fn scanner_observed_probe_store_key(&self) -> usize {
            0
        }
    }

    fn assert_scanner_storage<S: ScannerStorage>() {}

    #[test]
    fn scanner_storage_contract_accepts_fake_without_ecstore() {
        assert_scanner_storage::<FakeScannerStorage>();
    }
}
