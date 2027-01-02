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

//! Server-side host adapter and re-export facade for [`rustfs_site_replication`].
//!
//! All pure site-replication domain logic (state transactions, peer transport,
//! retry queue, repair state machine, decommissioning contract, and broadcast
//! hooks) lives in the `rustfs-site-replication` workspace crate without
//! depending on `rustfs-ecstore`, `rustfs-iam`, `rustfs-scanner`, or `s3s`.
//! This module implements [`SiteReplicationHost`] against the server runtime
//! and `crate::storage_api::site_replication` and binds the singleton host for
//! callers across `rustfs`.

use crate::config::get_config_snapshot;
use crate::error::ApiError;
use crate::runtime_sources::{
    current_deployment_id, current_endpoints_handle, current_iam_handle, current_notification_system,
    current_object_store_handle, current_region,
};
#[cfg(test)]
use crate::storage_api::site_replication::save_config as save_admin_config;
use crate::storage_api::site_replication::{
    BUCKET_REPLICATION_CONFIG, BUCKET_TARGETS_FILE, BUCKET_VERSIONING_CONFIG, BucketMetadata, BucketOperations, BucketOptions,
    BucketTarget, BucketTargetSys, BucketTargetType, BucketTargets, Credentials, ECStore, EndpointServerPools, LatencyStat,
    NamespaceLocking, OperatorRuleContract, RUSTFS_META_BUCKET, ReplicaRepairEndpoint, StorageError, StorageObjectOptions,
    VersioningApi as _, WriteCommitGuard, delete_config_no_lock, get_lock_acquire_timeout, is_err_bucket_not_found,
    lock_bucket_targets_metadata, metadata_sys, read_config as read_admin_config, read_config_no_lock,
    read_config_preserve_empty_with_metadata_opts, save_config_no_lock, with_config_object_read_lock,
    with_config_object_write_lock,
};
use async_trait::async_trait;
use futures::future::BoxFuture;
use http::{HeaderMap, Uri};
use hyper::StatusCode;
use rustfs_config::{DEFAULT_CONSOLE_ADDRESS, ENV_RUSTFS_CONSOLE_ADDRESS};
use rustfs_gateway_types::persistence::PersistedReplicationConfiguration;
use rustfs_iam::store::{DeletedRecord, MappedPolicy, UserType, sr_wire_user_type};
use rustfs_iam::sys::SITE_REPLICATOR_SERVICE_ACCOUNT;
use rustfs_madmin::{
    AccountStatus, PeerInfo, SITE_REPL_API_VERSION, SRBucketMeta, SRIAMItem, SRIAMPolicy, SRInfo, SRPolicyMapping,
};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_site_replication::host::{
    BoxedAny, BucketMetadataSnapshot, BucketMetadataTx, BucketSummary, ConfigLockError, ConfigObjectReadTx, ConfigObjectWriteTx,
    ConfigReadLockOp, ConfigWriteLockOp, RawIamCredentials, RawServiceAccountSnapshot, SiteReplicationHost,
    SiteReplicationIamInfoSnapshot,
};
use rustfs_site_replication::target::{
    SiteBucketTarget, SiteBucketTargetType, SiteBucketTargets, SiteReplicaRepairEndpoint, SiteTargetCredentials,
    SiteTargetLatencyStat,
};
use rustfs_tls_runtime::{GlobalPublishedOutboundTlsState, TlsGeneration};
use serde::Serialize;
use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tracing::warn;
use uuid::Uuid;

pub(crate) use rustfs_site_replication::identity;
#[cfg(test)]
pub(crate) use rustfs_site_replication::transport;

pub(crate) use rustfs_site_replication::{
    EVENT_ADMIN_SITE_REPLICATION_STATE, EarlyUserPolicy, LOG_COMPONENT_ADMIN, LOG_SUBSYSTEM_SITE_REPLICATION, PeerConnection,
    PeerTlsFieldPresence, PendingEndpointRefresh, PendingRemove, PendingRemoveV2, PendingRotation,
    SERVICE_ACCOUNT_ENVELOPE_VERSION, SITE_PEER_REMOVE_V2_PATH, SITE_REMOVE_V2_ADMISSION_LOCK, SITE_REMOVE_V2_CAPABILITY_PATH,
    SITE_REPLICATION_BUCKET_OP_LOCK, SITE_REPLICATION_EDIT_GENERATION_QUERY, SITE_REPLICATION_EDIT_ORIGIN_QUERY,
    SITE_REPLICATION_ENDPOINT_REFRESH_RETRY_PATH, SITE_REPLICATION_IAM_DELETION_MARK_RETENTION, SITE_REPLICATION_PEER_EDIT_PATH,
    SiteRemovalPeerRequest, SiteRemovalPeerResponse, SiteRemovalPlan, SiteReplicationBootstrapPlan,
    SiteReplicationDeleteBucketIntent, SiteReplicationRepairExecutionRequest, SiteReplicationRepairMode,
    SiteReplicationRepairPreflight, SiteReplicationRepairRequest, SiteReplicationRetryEvent, SiteReplicationRuntime,
    SiteReplicationState, StateCommit, admit_site_removal, bucket_versioning_xml, decode_bucket_meta_wire_option,
    decode_bucket_meta_wire_value, encode_service_account_replication_policy, finish_site_removal, group_status_is_explicit,
    iam_deletion_mark, iam_group_deletion_mark_entity, iam_group_member_added_mark_entity, iam_group_member_removed_at,
    iam_group_status_mark_entity, iam_item_deletion_mark_entities, iam_item_group_times, iam_policy_deletion_mark_entity,
    iam_policy_mapping_deletion_mark_entity, iam_policy_mapping_owner_mark_entity, iam_user_deletion_mark_entity,
    infer_site_name, is_derived_site_replication_rule, legacy_site_replicator_state_secret, lifecycle_rule_has_expiry,
    next_peer_edit_generation, next_site_removal_timestamp, normalize_peer_info, normalize_peer_map_by_identity,
    parse_endpoint_refresh_status, peer_capability_response_supported, peer_edit_path_with_fence, pending_endpoint_refresh,
    plan_site_removal, record_iam_marks, required_removal_peers, retry_event_replayed_by_bootstrap, retry_stats_for_state,
    runtime_peer_connection, site_removal_digest, site_removal_preflight_token, site_removal_status,
    site_replication_repair_operation_response, site_replication_repair_preflight_token, site_replication_repair_sites,
    site_replication_state_replicates_ilm_expiry, strip_site_local_lifecycle_fields, summarize_peer_error_detail,
    validate_removal_plan, with_site_replication_bootstrap_token,
};

#[cfg(test)]
pub(crate) use rustfs_site_replication::{
    ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, SITE_REPLICATION_PEER_CONNECT_TIMEOUT, SITE_REPLICATION_PEER_ERROR_DETAIL_LIMIT,
    SITE_REPLICATION_PEER_REQUEST_TIMEOUT, SiteReplicationIamDeletionReplay, build_custom_site_replication_peer_client,
    build_site_replication_rule, edit_generation_wall_clock, iam_group_member_deletion_mark_entity, parse_site_replication_state,
    record_iam_deletion_marks_at, stamp_group_change, validate_peer_connection_inner,
};

#[cfg(test)]
#[path = "site_replication_guard_tests.rs"]
mod guard_tests;

pub(crate) mod hooks {
    #[cfg(test)]
    pub(crate) struct BucketMetaHookCall {
        pub(crate) bucket: String,
        pub(crate) item_type: String,
        pub(crate) scanner_generation: Option<u64>,
        pub(crate) replication_config: Option<String>,
        pub(crate) scanner_maintenance_generation: u64,
    }

    #[cfg(test)]
    tokio::task_local! {
        pub(crate) static BUCKET_META_HOOK_CALLS: std::cell::RefCell<Vec<BucketMetaHookCall>>;
    }
}

pub(crate) mod state_lock {
    use crate::storage_api::site_replication::{ECStore, WriteCommitGuard, with_config_object_write_lock};
    use futures::FutureExt as _;
    use futures::future::BoxFuture;
    use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result};
    use std::any::Any;
    use std::sync::Arc;

    pub(crate) use rustfs_site_replication::SITE_REPLICATION_STATE_PATH;

    type BoxedAny = Box<dyn Any + Send>;
    type ErasedWriteOp = Box<dyn FnOnce(WriteCommitGuard) -> BoxFuture<'static, S3Result<BoxedAny>> + Send>;

    fn downcast_erased_result<T: Send + 'static>(boxed: BoxedAny) -> S3Result<T> {
        boxed
            .downcast::<T>()
            .map(|value| *value)
            .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "site replication state lock type mismatch"))
    }

    fn with_site_replication_state_lock_on_erased(
        store: Arc<ECStore>,
        operation: ErasedWriteOp,
    ) -> BoxFuture<'static, S3Result<BoxedAny>> {
        async move {
            with_config_object_write_lock(store, SITE_REPLICATION_STATE_PATH.to_string(), operation)
                .await
                .map_err(|e| {
                    S3Error::with_message(S3ErrorCode::InternalError, format!("lock site replication state failed: {e}"))
                })?
        }
        .boxed()
    }

    /// Context-store variant for callers that resolve their store from an
    /// explicit [`AppContext`] (the service-side reload driven over node RPC).
    pub(crate) fn with_site_replication_state_lock_on<T, F, Fut>(
        store: Arc<ECStore>,
        operation: F,
    ) -> BoxFuture<'static, S3Result<T>>
    where
        T: Send + 'static,
        F: FnOnce(WriteCommitGuard) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = S3Result<T>> + Send + 'static,
    {
        Box::pin(async move {
            let erased: ErasedWriteOp = Box::new(move |guard| {
                async move {
                    let value = operation(guard).await?;
                    Ok(Box::new(value) as BoxedAny)
                }
                .boxed()
            });
            let boxed = with_site_replication_state_lock_on_erased(store, erased).await?;
            downcast_erased_result(boxed)
        })
    }
}

// ---------------------------------------------------------------------------
// Host implementation
// ---------------------------------------------------------------------------

pub(crate) struct RustfsSiteReplicationHost;

pub(crate) static HOST: RustfsSiteReplicationHost = RustfsSiteReplicationHost;

#[cfg(test)]
pub(crate) async fn load_iam_info_snapshot_for_test() -> SiteReplicationIamInfoSnapshot {
    HOST.load_iam_info_snapshot()
        .await
        .expect("IAM snapshot should load")
        .expect("IAM should be ready")
}

struct RustfsConfigReadTx {
    store: Arc<ECStore>,
}

#[async_trait]
impl ConfigObjectReadTx for RustfsConfigReadTx {
    async fn read_no_lock(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
        match read_config_no_lock(self.store.clone(), path).await {
            Ok(data) => Ok(Some(data)),
            Err(StorageError::ConfigNotFound) => Ok(None),
            Err(err) => Err(err.to_string()),
        }
    }
}

struct RustfsConfigWriteTx {
    store: Arc<ECStore>,
    guard: WriteCommitGuard,
}

#[async_trait]
impl ConfigObjectWriteTx for RustfsConfigWriteTx {
    async fn read_no_lock(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
        match read_config_no_lock(self.store.clone(), path).await {
            Ok(data) => Ok(Some(data)),
            Err(StorageError::ConfigNotFound) => Ok(None),
            Err(err) => Err(err.to_string()),
        }
    }

    async fn save_no_lock(&self, path: &str, data: Vec<u8>) -> Result<(), String> {
        save_config_no_lock(self.store.clone(), path, data, &self.guard)
            .await
            .map_err(|err| err.to_string())
    }

    async fn delete_no_lock(&self, path: &str) -> Result<(), String> {
        match delete_config_no_lock(self.store.clone(), path).await {
            Ok(()) | Err(StorageError::ConfigNotFound) => Ok(()),
            Err(err) => Err(err.to_string()),
        }
    }
}

struct RustfsBucketMetadataTx {
    guard: metadata_sys::BucketMetadataMutationGuard,
}

#[async_trait]
impl BucketMetadataTx for RustfsBucketMetadataTx {
    async fn list_bucket_targets(&self, bucket: &str) -> S3Result<SiteBucketTargets> {
        let targets = match metadata_sys::list_bucket_targets(bucket).await {
            Ok(targets) => targets,
            Err(StorageError::ConfigNotFound) => BucketTargets::default(),
            Err(err) => return Err(ApiError::from(err).into()),
        };
        Ok(bucket_targets_to_site(targets))
    }

    async fn save_bucket_targets_if_changed(
        &self,
        bucket: &str,
        existing: &SiteBucketTargets,
        updated: &SiteBucketTargets,
    ) -> S3Result<bool> {
        let existing_json = serde_json::to_vec(&site_to_bucket_targets(existing.clone()))
            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize bucket targets failed: {e}")))?;
        let json_targets = serde_json::to_vec(&site_to_bucket_targets(updated.clone()))
            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize bucket targets failed: {e}")))?;
        if json_targets == existing_json {
            return Ok(false);
        }
        metadata_sys::update_under_transaction_lock(&self.guard, bucket, BUCKET_TARGETS_FILE, json_targets)
            .await
            .map_err(ApiError::from)?;
        Ok(true)
    }

    async fn get_replication_config(&self, bucket: &str) -> S3Result<Option<PersistedReplicationConfiguration>> {
        match metadata_sys::get_replication_config(bucket).await {
            Ok((existing, _)) => Ok(Some(existing)),
            Err(StorageError::ConfigNotFound) => Ok(None),
            Err(err) => Err(ApiError::from(err).into()),
        }
    }

    async fn save_replication_config(&self, bucket: &str, data: Vec<u8>) -> S3Result<()> {
        metadata_sys::update_under_transaction_lock(&self.guard, bucket, BUCKET_REPLICATION_CONFIG, data)
            .await
            .map_err(ApiError::from)?;
        Ok(())
    }
}

fn endpoints_local_is_https(endpoints: Option<&EndpointServerPools>) -> bool {
    endpoints
        .and_then(|endpoints| {
            endpoints
                .as_ref()
                .iter()
                .flat_map(|pool| pool.endpoints.as_ref().iter())
                .find(|endpoint| endpoint.is_local)
                .map(|endpoint| endpoint.url.scheme().eq_ignore_ascii_case("https"))
        })
        .unwrap_or(false)
}

fn mapped_policy_to_sr_mapping(name: String, is_group: bool, user_type: UserType, mapping: MappedPolicy) -> SRPolicyMapping {
    SRPolicyMapping {
        user_or_group: name,
        user_type: sr_wire_user_type(user_type, is_group),
        is_group,
        policy: mapping.policies,
        updated_at: Some(mapping.update_at),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        ..Default::default()
    }
}

fn metadata_to_snapshot(metadata: &BucketMetadata) -> BucketMetadataSnapshot {
    BucketMetadataSnapshot {
        name: metadata.name.clone(),
        created: metadata.created,
        policy_config_json: metadata.policy_config_json.clone(),
        policy_config_updated_at: metadata.policy_config_updated_at,
        versioning_config_xml: metadata.versioning_config_xml.clone(),
        versioning_config_updated_at: metadata.versioning_config_updated_at,
        tagging_config_xml: metadata.tagging_config_xml.clone(),
        tagging_config_updated_at: metadata.tagging_config_updated_at,
        object_lock_config_xml: metadata.object_lock_config_xml.clone(),
        object_lock_config_updated_at: metadata.object_lock_config_updated_at,
        encryption_config_xml: metadata.encryption_config_xml.clone(),
        encryption_config_updated_at: metadata.encryption_config_updated_at,
        replication_config_xml: metadata.replication_config_xml.clone(),
        replication_config_updated_at: metadata.replication_config_updated_at,
        quota_config_json: metadata.quota_config_json.clone(),
        quota_config_updated_at: metadata.quota_config_updated_at,
        lifecycle_config_xml: metadata.lifecycle_config_xml.clone(),
        lifecycle_config_updated_at: metadata.lifecycle_config_updated_at,
        cors_config_xml: metadata.cors_config_xml.clone(),
        cors_config_updated_at: metadata.cors_config_updated_at,
    }
}

#[async_trait]
impl SiteReplicationHost for RustfsSiteReplicationHost {
    fn current_region(&self) -> Option<String> {
        current_region().map(|region| region.to_string())
    }

    fn current_deployment_id(&self) -> Option<String> {
        current_deployment_id()
    }

    fn current_runtime_port(&self) -> u16 {
        crate::runtime_sources::current_runtime_port().unwrap_or(rustfs_config::DEFAULT_PORT)
    }

    fn runtime_console_address(&self) -> String {
        get_config_snapshot()
            .map(|snapshot| snapshot.console_address.clone())
            .unwrap_or_else(|| rustfs_utils::get_env_str(ENV_RUSTFS_CONSOLE_ADDRESS, DEFAULT_CONSOLE_ADDRESS))
    }

    fn local_endpoint_host_port(&self) -> Option<String> {
        current_endpoints_handle().and_then(|endpoints| {
            endpoints
                .as_ref()
                .iter()
                .flat_map(|pool| pool.endpoints.as_ref().iter())
                .find(|endpoint| endpoint.is_local)
                .map(|endpoint| endpoint.host_port())
        })
    }

    fn local_endpoint_hosts(&self) -> Vec<String> {
        let Some(endpoints) = current_endpoints_handle() else {
            return Vec::new();
        };
        let mut hosts = Vec::new();
        for endpoint in endpoints
            .as_ref()
            .iter()
            .flat_map(|pool| pool.endpoints.as_ref().iter())
            .filter(|endpoint| endpoint.is_local)
        {
            let host_port = endpoint.host_port();
            if !host_port.is_empty() && !hosts.contains(&host_port) {
                hosts.push(host_port);
            }
        }
        hosts
    }

    fn local_endpoint_is_https(&self) -> bool {
        let endpoints = current_endpoints_handle();
        endpoints_local_is_https(endpoints.as_ref())
    }

    fn current_outbound_tls_generation(&self) -> TlsGeneration {
        crate::runtime_sources::current_outbound_tls_generation().unwrap_or(TlsGeneration(0))
    }

    async fn current_outbound_tls_state(&self) -> GlobalPublishedOutboundTlsState {
        if let Some(state) = crate::runtime_sources::current_outbound_tls_state().await {
            return state;
        }
        crate::runtime_sources::fallback_outbound_tls_runtime_interface()
            .state()
            .await
    }

    fn is_storage_ready(&self) -> bool {
        current_object_store_handle().is_some()
    }

    fn reconcile_interval(&self) -> Duration {
        crate::site_replication_reconcile::RECONCILE_INTERVAL
    }

    fn retry_drain_interval(&self) -> Duration {
        crate::site_replication_reconcile::RETRY_DRAIN_INTERVAL
    }

    async fn read_config(&self, path: &str) -> Result<Option<Vec<u8>>, ConfigLockError> {
        let Some(store) = current_object_store_handle() else {
            return Err(ConfigLockError::NotInit);
        };
        match read_admin_config(store, path).await {
            Ok(data) => Ok(Some(data)),
            Err(StorageError::ConfigNotFound) => Ok(None),
            Err(err) => {
                let detail = err.to_string();
                let s3_error = ApiError::from(err).into();
                Err(ConfigLockError::Storage { s3_error, detail })
            }
        }
    }

    async fn with_config_write_lock(
        &self,
        path: String,
        operation: ConfigWriteLockOp,
    ) -> Result<S3Result<BoxedAny>, ConfigLockError> {
        let Some(store) = current_object_store_handle() else {
            return Err(ConfigLockError::NotInit);
        };
        let tx_store = store.clone();
        with_config_object_write_lock(store, path, move |guard| async move {
            let tx: Box<dyn ConfigObjectWriteTx> = Box::new(RustfsConfigWriteTx { store: tx_store, guard });
            operation(tx).await
        })
        .await
        .map_err(|err| {
            let detail = err.to_string();
            let s3_error = ApiError::from(err).into();
            ConfigLockError::Storage { s3_error, detail }
        })
    }

    async fn with_config_read_lock(
        &self,
        path: String,
        operation: ConfigReadLockOp,
    ) -> Result<S3Result<BoxedAny>, ConfigLockError> {
        let Some(store) = current_object_store_handle() else {
            return Err(ConfigLockError::NotInit);
        };
        let tx_store = store.clone();
        with_config_object_read_lock(store, path, move || async move {
            let tx: Box<dyn ConfigObjectReadTx> = Box::new(RustfsConfigReadTx { store: tx_store });
            operation(tx).await
        })
        .await
        .map_err(|err| {
            let detail = err.to_string();
            let s3_error = ApiError::from(err).into();
            ConfigLockError::Storage { s3_error, detail }
        })
    }

    async fn get_site_replicator_service_account_secret(&self, access_key: &str) -> S3Result<String> {
        let Some(iam_sys) = current_iam_handle() else {
            return Err(s3_error!(InvalidRequest, "iam not init"));
        };
        iam_sys
            .get_site_replicator_service_account_secret(access_key)
            .await
            .map_err(ApiError::from)
            .map_err(Into::into)
    }

    async fn recover_iam_removal(&self) -> S3Result<()> {
        let store = current_object_store_handle().ok_or_else(|| s3_error!(ServiceUnavailable))?;
        state_lock::with_site_replication_state_lock_on(store.clone(), move |guard| async move {
            resolve_site_iam_removal(store, &guard).await
        })
        .await
    }

    async fn load_raw_iam_credentials(&self) -> S3Result<RawIamCredentials> {
        let mut raw = RawIamCredentials::default();
        let Some(iam_sys) = current_iam_handle() else {
            return Ok(raw);
        };

        let mut users = HashMap::new();
        iam_sys.load_users(UserType::Reg, &mut users).await.map_err(ApiError::from)?;
        for (access_key, identity) in users {
            if identity.credentials.is_temp() || identity.credentials.is_service_account() {
                continue;
            }
            raw.users.insert(
                access_key,
                rustfs_site_replication::SiteReplicationUserCredential {
                    secret_key: identity.credentials.secret_key,
                    status: if identity.credentials.status == "off" {
                        AccountStatus::Disabled
                    } else {
                        AccountStatus::Enabled
                    },
                    updated_at: identity.update_at,
                },
            );
        }

        let mut service_accounts = HashMap::new();
        iam_sys
            .load_users(UserType::Svc, &mut service_accounts)
            .await
            .map_err(ApiError::from)?;
        let mut service_accounts: Vec<_> = service_accounts.into_iter().collect();
        service_accounts.sort_by(|(a, _), (b, _)| a.cmp(b));
        for (access_key, identity) in service_accounts {
            if access_key == SITE_REPLICATOR_SERVICE_ACCOUNT || !identity.credentials.is_service_account() {
                continue;
            }
            let claims = iam_sys.get_claims_for_svc_acc(&access_key).await.map_err(ApiError::from)?;
            let (account, session_policy) = iam_sys.get_service_account(&access_key).await.map_err(ApiError::from)?;
            let session_policy_json = session_policy
                .map(|policy| serde_json::to_string(&policy))
                .transpose()
                .map_err(|err| {
                    S3Error::with_message(
                        S3ErrorCode::InternalError,
                        format!("marshal service account session policy failed: {err:?}"),
                    )
                })?;
            raw.service_accounts.push(RawServiceAccountSnapshot {
                access_key,
                secret_key: identity.credentials.secret_key,
                parent_user: identity.credentials.parent_user,
                groups: identity.credentials.groups.unwrap_or_default(),
                claims,
                session_policy_json,
                status: identity.credentials.status,
                name: account.name.unwrap_or_default(),
                description: account.description.unwrap_or_default(),
                expiration: account.expiration,
                updated_at: identity.update_at,
            });
        }

        Ok(raw)
    }

    async fn record_own_iam_change(&self, item: &SRIAMItem) -> S3Result<()> {
        match OWN_IAM_CHANGE_HANDLER.get() {
            Some(record) => record(item.clone()).await,
            None => rustfs_site_replication::record_iam_deletion_marks_for_item(&HOST, item).await,
        }
    }

    async fn load_iam_info_snapshot(&self) -> S3Result<Option<SiteReplicationIamInfoSnapshot>> {
        let Some(iam_sys) = current_iam_handle() else {
            return Ok(None);
        };
        let mut snapshot = SiteReplicationIamInfoSnapshot::default();

        for (name, policy_doc) in iam_sys.list_policy_docs("").await.map_err(ApiError::from)? {
            snapshot.policies.insert(
                name,
                SRIAMPolicy {
                    policy: serde_json::to_value(policy_doc.policy).ok(),
                    updated_at: policy_doc.update_date,
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                },
            );
        }

        let users = iam_sys.list_users().await.map_err(ApiError::from)?;
        for (name, user) in users {
            snapshot.user_info_map.insert(name, user);
        }

        let groups = iam_sys.list_groups_load().await.map_err(ApiError::from)?;
        for group in groups {
            let mut desc = iam_sys.get_group_description(&group).await.map_err(ApiError::from)?;
            // The description takes its time from the policy mapping, which has an item of its own.
            // A peer judges the members and the status by the time of the group record.
            if let Some(record) = iam_sys.get_group_info(&group).await {
                desc.updated_at = record.update_at;
            }
            snapshot.group_desc_map.insert(group, desc);
        }

        let mut user_policies = HashMap::<String, MappedPolicy>::new();
        iam_sys
            .load_mapped_policies(UserType::Reg, false, &mut user_policies)
            .await
            .map_err(ApiError::from)?;
        for (name, mapping) in user_policies {
            snapshot
                .user_policies
                .insert(name.clone(), mapped_policy_to_sr_mapping(name, false, UserType::Reg, mapping));
        }

        let mut group_policies = HashMap::<String, MappedPolicy>::new();
        iam_sys
            .load_mapped_policies(UserType::None, true, &mut group_policies)
            .await
            .map_err(ApiError::from)?;
        for (name, mapping) in group_policies {
            snapshot
                .group_policies
                .insert(name.clone(), mapped_policy_to_sr_mapping(name, true, UserType::None, mapping));
        }

        Ok(Some(snapshot))
    }

    async fn list_buckets(&self) -> S3Result<Vec<BucketSummary>> {
        let Some(store) = current_object_store_handle() else {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
        };
        let buckets = store.list_bucket(&BucketOptions::default()).await.map_err(ApiError::from)?;
        Ok(buckets
            .into_iter()
            .filter(|bucket| !BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket.name))
            .map(|bucket| BucketSummary {
                name: bucket.name,
                created: bucket.created,
                object_locking: bucket.object_locking,
            })
            .collect())
    }

    async fn get_bucket_info(&self, bucket: &str) -> S3Result<Option<BucketSummary>> {
        let Some(store) = current_object_store_handle() else {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
        };
        match store.get_bucket_info(bucket, &BucketOptions::default()).await {
            Ok(info) => Ok(Some(BucketSummary {
                name: info.name,
                created: info.created,
                object_locking: info.object_locking,
            })),
            Err(err) if is_err_bucket_not_found(&err) => Ok(None),
            Err(err) => Err(ApiError::from(err).into()),
        }
    }

    async fn get_bucket_metadata(&self, bucket: &str) -> S3Result<BucketMetadataSnapshot> {
        let metadata = metadata_sys::get(bucket).await.map_err(ApiError::from)?;
        Ok(metadata_to_snapshot(&metadata))
    }

    async fn is_remote_target_client_online(&self, bucket: &str, arn: &str) -> bool {
        BucketTargetSys::get()
            .get_remote_target_client_by_arn(bucket, arn)
            .await
            .is_some()
    }

    async fn reload_bucket_metadata_on_peers(&self, bucket: &str, operation: &'static str, scanner_maintenance_change: bool) {
        if scanner_maintenance_change {
            rustfs_scanner::record_scanner_maintenance_change(bucket);
        }
        let Some(notification_sys) = current_notification_system() else {
            return;
        };
        let result = if scanner_maintenance_change {
            notification_sys.load_bucket_metadata_for_scanner_maintenance(bucket).await
        } else {
            notification_sys.load_bucket_metadata(bucket).await
        };
        if let Err(err) = result {
            warn!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                bucket = %bucket,
                operation,
                result = "peer_metadata_reload_failed",
                error = %err,
                "admin site replication state"
            );
        }
    }

    async fn lock_bucket_targets_metadata(&self, bucket: &str) -> Box<dyn Any + Send + Sync> {
        Box::new(lock_bucket_targets_metadata(bucket).await)
    }

    async fn capture_bucket_metadata_incarnation(&self, bucket: &str) -> S3Result<Uuid> {
        metadata_sys::capture_bucket_metadata_incarnation(bucket)
            .await
            .map_err(ApiError::from)
            .map_err(Into::into)
    }

    async fn acquire_bucket_metadata_tx(
        &self,
        bucket: &str,
        expected_incarnation_id: Uuid,
    ) -> S3Result<Box<dyn BucketMetadataTx>> {
        let guard = metadata_sys::acquire_bucket_metadata_transaction_lock_for_incarnation(bucket, expected_incarnation_id)
            .await
            .map_err(ApiError::from)?;
        Ok(Box::new(RustfsBucketMetadataTx { guard }))
    }

    async fn get_bucket_replication_config(&self, bucket: &str) -> S3Result<Option<PersistedReplicationConfiguration>> {
        match metadata_sys::get_replication_config(bucket).await {
            Ok((config, _)) => Ok(Some(config)),
            Err(StorageError::ConfigNotFound) => Ok(None),
            Err(err) => Err(ApiError::from(err).into()),
        }
    }

    async fn is_bucket_versioning_enabled(&self, bucket: &str) -> S3Result<bool> {
        match metadata_sys::get_versioning_config(bucket).await {
            Ok((config, _)) => Ok(config.enabled()),
            Err(StorageError::ConfigNotFound) => Ok(false),
            Err(err) => Err(ApiError::from(err).into()),
        }
    }

    async fn update_bucket_versioning_if_incarnation(
        &self,
        bucket: &str,
        xml: Vec<u8>,
        expected_incarnation_id: Uuid,
    ) -> S3Result<()> {
        metadata_sys::update_if_incarnation(bucket, BUCKET_VERSIONING_CONFIG, xml, expected_incarnation_id)
            .await
            .map_err(ApiError::from)?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Exhaustive BucketTarget <-> SiteBucketTarget conversions
// ---------------------------------------------------------------------------

fn bucket_target_type_to_site(value: BucketTargetType) -> SiteBucketTargetType {
    match value {
        BucketTargetType::None => SiteBucketTargetType::None,
        BucketTargetType::ReplicationService => SiteBucketTargetType::ReplicationService,
        BucketTargetType::IlmService => SiteBucketTargetType::IlmService,
    }
}

fn site_to_bucket_target_type(value: SiteBucketTargetType) -> BucketTargetType {
    match value {
        SiteBucketTargetType::None => BucketTargetType::None,
        SiteBucketTargetType::ReplicationService => BucketTargetType::ReplicationService,
        SiteBucketTargetType::IlmService => BucketTargetType::IlmService,
    }
}

fn bucket_target_to_site(target: BucketTarget) -> SiteBucketTarget {
    let BucketTarget {
        source_bucket,
        endpoint,
        credentials,
        target_bucket,
        secure,
        path,
        api,
        arn,
        target_type,
        region,
        bandwidth_limit,
        replication_sync,
        storage_class,
        skip_tls_verify,
        ca_cert_pem,
        health_check_duration,
        disable_proxy,
        reset_before_date,
        reset_id,
        total_downtime,
        last_online,
        online,
        latency,
        deployment_id,
        replica_repair_endpoint,
        edge,
        edge_sync_before_expiry,
        offline_count,
    } = target;

    SiteBucketTarget {
        source_bucket,
        endpoint,
        credentials: credentials.map(|cred| {
            let Credentials {
                access_key,
                secret_key,
                session_token,
                expiration,
            } = cred;
            SiteTargetCredentials {
                access_key,
                secret_key,
                session_token,
                expiration,
            }
        }),
        target_bucket,
        secure,
        path,
        api,
        arn,
        target_type: bucket_target_type_to_site(target_type),
        region,
        bandwidth_limit,
        replication_sync,
        storage_class,
        skip_tls_verify,
        ca_cert_pem,
        health_check_duration,
        disable_proxy,
        reset_before_date,
        reset_id,
        total_downtime,
        last_online,
        online,
        latency: SiteTargetLatencyStat {
            curr: latency.curr,
            avg: latency.avg,
            max: latency.max,
        },
        deployment_id,
        replica_repair_endpoint: replica_repair_endpoint.map(|binding| SiteReplicaRepairEndpoint {
            origin: binding.origin,
            deployment_id: binding.deployment_id,
        }),
        edge,
        edge_sync_before_expiry,
        offline_count,
    }
}

fn site_to_bucket_target(target: SiteBucketTarget) -> BucketTarget {
    let SiteBucketTarget {
        source_bucket,
        endpoint,
        credentials,
        target_bucket,
        secure,
        path,
        api,
        arn,
        target_type,
        region,
        bandwidth_limit,
        replication_sync,
        storage_class,
        skip_tls_verify,
        ca_cert_pem,
        health_check_duration,
        disable_proxy,
        reset_before_date,
        reset_id,
        total_downtime,
        last_online,
        online,
        latency,
        deployment_id,
        replica_repair_endpoint,
        edge,
        edge_sync_before_expiry,
        offline_count,
    } = target;

    BucketTarget {
        source_bucket,
        endpoint,
        credentials: credentials.map(|cred| {
            let SiteTargetCredentials {
                access_key,
                secret_key,
                session_token,
                expiration,
            } = cred;
            Credentials {
                access_key,
                secret_key,
                session_token,
                expiration,
            }
        }),
        target_bucket,
        secure,
        path,
        api,
        arn,
        target_type: site_to_bucket_target_type(target_type),
        region,
        bandwidth_limit,
        replication_sync,
        storage_class,
        skip_tls_verify,
        ca_cert_pem,
        health_check_duration,
        disable_proxy,
        reset_before_date,
        reset_id,
        total_downtime,
        last_online,
        online,
        latency: LatencyStat {
            curr: latency.curr,
            avg: latency.avg,
            max: latency.max,
        },
        deployment_id,
        replica_repair_endpoint: replica_repair_endpoint.map(|binding| ReplicaRepairEndpoint {
            origin: binding.origin,
            deployment_id: binding.deployment_id,
        }),
        edge,
        edge_sync_before_expiry,
        offline_count,
    }
}

fn bucket_targets_to_site(targets: BucketTargets) -> SiteBucketTargets {
    SiteBucketTargets {
        targets: targets.targets.into_iter().map(bucket_target_to_site).collect(),
    }
}

fn site_to_bucket_targets(targets: SiteBucketTargets) -> BucketTargets {
    BucketTargets {
        targets: targets.targets.into_iter().map(site_to_bucket_target).collect(),
    }
}

// ---------------------------------------------------------------------------
// Host-bound transport wrappers
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub(crate) struct PeerTransport {
    pub(crate) connection: PeerConnection,
    pub(crate) client: reqwest::Client,
}

impl PeerTransport {
    pub(crate) fn for_runtime_peer(peer: &PeerInfo) -> BoxFuture<'_, S3Result<Self>> {
        Box::pin(async move {
            let inner = rustfs_site_replication::PeerTransport::for_runtime_peer(&HOST, peer).await?;
            Ok(Self {
                connection: inner.connection,
                client: inner.client,
            })
        })
    }
}

pub(crate) struct PeerAdminRequest<'a>(rustfs_site_replication::PeerAdminRequest<'a>);

impl<'a> PeerAdminRequest<'a> {
    pub(crate) fn put(connection: &'a PeerConnection, path: &'a str, access_key: &'a str) -> Self {
        Self(rustfs_site_replication::PeerAdminRequest::put(&HOST, connection, path, access_key))
    }

    pub(crate) fn get(connection: &'a PeerConnection, path: &'a str, access_key: &'a str) -> Self {
        Self(rustfs_site_replication::PeerAdminRequest::get(&HOST, connection, path, access_key))
    }

    pub(crate) fn post(connection: &'a PeerConnection, path: &'a str, access_key: &'a str) -> Self {
        Self(rustfs_site_replication::PeerAdminRequest::post(&HOST, connection, path, access_key))
    }

    pub(crate) fn with_client(self, client: &'a reqwest::Client) -> Self {
        Self(self.0.with_client(client))
    }

    #[cfg(test)]
    pub(crate) fn method(&self) -> &hyper::Method {
        self.0.method()
    }

    #[cfg(test)]
    pub(crate) fn path(&self) -> &str {
        self.0.path()
    }

    pub(crate) fn send_raw<'b, T: Serialize>(
        &'b self,
        secret_key: &'b str,
        body: Option<&T>,
    ) -> BoxFuture<'b, S3Result<(StatusCode, Vec<u8>)>> {
        self.0.send_raw(secret_key, body)
    }

    pub(crate) fn send<'b, T: Serialize>(&'b self, secret_key: &'b str, body: &T) -> BoxFuture<'b, S3Result<Vec<u8>>> {
        self.0.send(secret_key, body)
    }

    pub(crate) fn send_get<'b>(&'b self, secret_key: &'b str) -> BoxFuture<'b, S3Result<Vec<u8>>> {
        self.0.send_get(secret_key)
    }

    pub(crate) fn send_with_secret_candidates<'b, T: Serialize>(
        &'b self,
        secret_candidates: &'b [String],
        body: &T,
    ) -> BoxFuture<'b, S3Result<Vec<u8>>> {
        self.0.send_with_secret_candidates(secret_candidates, body)
    }

    pub(crate) fn send_with_retry_event<'b, T: Serialize>(
        &'b self,
        peer: &'b PeerInfo,
        secret_key: &'b str,
        body: &T,
    ) -> BoxFuture<'b, S3Result<Vec<u8>>> {
        self.0.send_with_retry_event(peer, secret_key, body)
    }
}

// ---------------------------------------------------------------------------
// Concrete ECStore lock & test helpers
// ---------------------------------------------------------------------------

/// Acquire lifecycle read admission without moving the caller to another task.
/// Notification context and cancellation/fault hooks belong to the calling task.
pub(crate) fn acquire_site_removal_read_admission(
    store: Arc<ECStore>,
) -> BoxFuture<'static, S3Result<rustfs_lock::NamespaceLockGuard>> {
    Box::pin(async move {
        let lock = store
            .new_ns_lock(RUSTFS_META_BUCKET, SITE_REMOVE_V2_ADMISSION_LOCK)
            .await
            .map_err(ApiError::from)?;
        lock.get_read_lock(get_lock_acquire_timeout())
            .await
            .map_err(|error| S3Error::with_message(S3ErrorCode::SlowDown, format!("site removal admission unavailable: {error}")))
    })
}

pub(crate) fn with_site_replication_bucket_mutation_lock<F, Fut, T>(
    store: Arc<ECStore>,
    bucket: &str,
    operation: F,
) -> BoxFuture<'_, S3Result<T>>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    Box::pin(async move {
        let mutation_store = store.clone();
        let mutation_path = rustfs_site_replication::site_replication_bucket_mutation_lock_path(bucket);
        with_config_object_read_lock(
            store,
            rustfs_site_replication::SITE_REPLICATION_BUCKET_MUTATION_ADMISSION_LOCK_PATH.to_string(),
            move || async move {
                with_config_object_write_lock(mutation_store, mutation_path, move |_write_guard| operation())
                    .await
                    .map_err(|err| S3Error::from(ApiError::from(err)))
            },
        )
        .await
        .map_err(|err| S3Error::from(ApiError::from(err)))?
    })
}

/// Exclude every local bucket namespace mutation from an add's local preflight
/// snapshot until its topology commit. Peer bootstrap callbacks do not enter
/// this public-mutation admission path, so they can finish while the writer is
/// held; post-commit fan-out and backfill must run after it is released.
pub(crate) fn with_site_replication_bucket_mutation_admission_lock<F, Fut, T>(
    store: Arc<ECStore>,
    operation: F,
) -> BoxFuture<'static, S3Result<T>>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<T>> + Send + 'static,
    T: Send + 'static,
{
    Box::pin(async move {
        with_config_object_write_lock(
            store,
            rustfs_site_replication::SITE_REPLICATION_BUCKET_MUTATION_ADMISSION_LOCK_PATH.to_string(),
            move |_write_guard| operation(),
        )
        .await
        .map_err(|err| S3Error::from(ApiError::from(err)))?
    })
}

/// Test-only seeding of the state object.
#[cfg(test)]
pub(crate) async fn save_site_replication_state(state: &SiteReplicationState) -> S3Result<()> {
    let Some(store) = current_object_store_handle() else {
        return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
    };

    let mut normalized = state.clone();
    normalized.peers = normalize_peer_map_by_identity(normalized.peers);

    let data = serde_json::to_vec(&normalized)
        .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize state failed: {e}")))?;
    save_admin_config(store, state_lock::SITE_REPLICATION_STATE_PATH, data)
        .await
        .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("save state failed: {e}")))?;
    Ok(())
}

#[cfg(test)]
pub(crate) fn runtime_tls_enabled_with(endpoints: Option<&EndpointServerPools>) -> bool {
    rustfs_site_replication::runtime_tls_enabled_with_local_https(endpoints_local_is_https(endpoints))
}

// ---------------------------------------------------------------------------
// BucketTarget adapters
// ---------------------------------------------------------------------------

pub(crate) fn bucket_target_endpoint(target: &BucketTarget) -> String {
    rustfs_site_replication::bucket_target_endpoint_parts(target.secure, &target.endpoint)
}

pub(crate) fn bucket_target_matches_peer(target: &BucketTarget, peer: &PeerInfo) -> bool {
    rustfs_site_replication::bucket_target_matches_peer_parts(&target.deployment_id, target.secure, &target.endpoint, peer)
}

#[cfg(test)]
pub(crate) fn reconcile_site_replication_bucket_targets(
    existing: BucketTargets,
    bucket: &str,
    state: &SiteReplicationState,
    local_peer: &PeerInfo,
    config: Option<&PersistedReplicationConfiguration>,
    service_account_secret_key: &str,
) -> S3Result<BucketTargets> {
    rustfs_site_replication::reconcile_site_replication_bucket_targets(
        &HOST,
        bucket_targets_to_site(existing),
        bucket,
        state,
        local_peer,
        config,
        service_account_secret_key,
    )
    .map(site_to_bucket_targets)
}

// ---------------------------------------------------------------------------
// Host-bound free-function facades
// ---------------------------------------------------------------------------

pub fn site_replication_make_bucket_hook(bucket: &str, lock_enabled: bool) -> BoxFuture<'_, S3Result<()>> {
    rustfs_site_replication::site_replication_make_bucket_hook(&HOST, bucket, lock_enabled)
}

pub fn site_replication_bucket_meta_hook(item: SRBucketMeta) -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        #[cfg(test)]
        let _ = hooks::BUCKET_META_HOOK_CALLS.try_with(|calls| {
            calls.borrow_mut().push(hooks::BucketMetaHookCall {
                bucket: item.bucket.clone(),
                item_type: item.r#type.clone(),
                replication_config: item.replication_config.clone(),
                scanner_generation: rustfs_scanner::scanner_dirty_usage_bucket_generation(&item.bucket),
                scanner_maintenance_generation: rustfs_scanner::scanner_maintenance_generation(),
            });
        });
        rustfs_site_replication::site_replication_bucket_meta_hook(&HOST, item).await
    })
}

type OwnIamChangeHandler = fn(SRIAMItem) -> BoxFuture<'static, S3Result<()>>;

static OWN_IAM_CHANGE_HANDLER: OnceLock<OwnIamChangeHandler> = OnceLock::new();

/// Installs what carries out `SiteReplicationHost::record_own_iam_change`. It is the code that applies the changes of a
/// peer, which lives in the admin layer, above this one. A second call is ignored.
pub(crate) fn register_own_iam_change_handler(handler: OwnIamChangeHandler) {
    let _ = OWN_IAM_CHANGE_HANDLER.set(handler);
}

pub fn site_replication_iam_change_hook(item: SRIAMItem) -> BoxFuture<'static, S3Result<()>> {
    rustfs_site_replication::site_replication_iam_change_hook(&HOST, item)
}

pub(crate) fn load_site_replication_state() -> BoxFuture<'static, S3Result<SiteReplicationState>> {
    rustfs_site_replication::load_site_replication_state(&HOST)
}

pub(crate) fn site_replication_enabled() -> BoxFuture<'static, S3Result<bool>> {
    rustfs_site_replication::site_replication_enabled(&HOST)
}

/// Read the serving instance's topology, including any removal in progress.
pub(crate) async fn site_replication_inactive_on(store: Arc<ECStore>) -> S3Result<bool> {
    site_replication_inactive_inner(store, false).await
}

/// Keep the global state object locked through an IAM commit. The topology pin
/// and the local lifecycle guard are acquired first, as for a standalone edit.
pub(crate) async fn lock_site_replication_for_iam(
    store: Arc<ECStore>,
    replicated_write: bool,
    distributed: bool,
) -> S3Result<WriteCommitGuard> {
    state_lock::with_site_replication_state_lock_on(store.clone(), move |guard| async move {
        if distributed && guard.lock_lost_signal().is_none() {
            return Err(s3_error!(ServiceUnavailable));
        }
        if let Some(state) = read_iam_site_state(store.clone(), true).await? {
            if state.removal_pending()
                || state.pending_endpoint_refresh.is_some()
                || state.pending_rotation.is_some()
                || (state.enabled() && !replicated_write)
            {
                return Err(s3_error!(ServiceUnavailable));
            }
            tell_iam_of_deletions(&state);
        }
        if guard.is_lock_lost() {
            return Err(s3_error!(ServiceUnavailable));
        }
        resolve_site_iam_removal(store, &guard).await?;
        Ok(guard)
    })
    .await
}

/// Before an administrator makes a record or attaches a policy: what is made again has to be later than its deletion or that of
/// its owner, or the peers that know of the deletion ignore it. Only the site state tells of deletions made through other nodes
/// or before a restart.
pub(crate) fn recall_iam_deletions() -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let Some(store) = current_object_store_handle() else {
            return;
        };
        match read_iam_site_state(store, false).await {
            Ok(Some(state)) => tell_iam_of_deletions(&state),
            Ok(None) => {}
            Err(err) => warn!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                result = "iam_deletions_not_recalled",
                error = ?err,
                "admin site replication state"
            ),
        }
    })
}

fn tell_iam_of_deletions(state: &SiteReplicationState) {
    let Some(iam) = current_iam_handle() else {
        return;
    };
    let now = time::OffsetDateTime::now_utc();
    for (entity, deleted_at) in state.iam_deletion_marks.iter().filter(|(_, deleted_at)| **deleted_at >= now) {
        if let Some(record) = deleted_iam_record(entity) {
            iam.remember_deletion(record, *deleted_at);
        }
    }
}

/// The record that a deletion mark of the site state stands for. The marks of mappings and group members are none: an empty
/// mapping stays on record with its time, and members are ordered by their group.
fn deleted_iam_record(entity: &str) -> Option<DeletedRecord> {
    let (kind, name) = entity.split_once(':')?;
    let name = name.to_owned();
    match kind {
        "policy" => Some(DeletedRecord::Policy(name)),
        "iam-user" => Some(DeletedRecord::User(name)),
        "svc-acc" => Some(DeletedRecord::ServiceAccount(name)),
        "group" => Some(DeletedRecord::Group(name)),
        _ => None,
    }
}

/// Queue a snapshot before an IAM edit. The state lock stays held
/// through the IAM commit and cache publication, so a worker cannot observe
/// the request early. A failed commit only causes a redundant snapshot.
/// Deletes must still use explicit tombstones and cannot use this path.
pub(crate) async fn prepare_site_iam_snapshot(
    store: Arc<ECStore>,
    guard: &WriteCommitGuard,
    removal: Option<rustfs_site_replication::PendingIamRemoval>,
) -> S3Result<bool> {
    use rustfs_site_replication::{SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH, record_iam_snapshot_retries};
    let Some(mut state) = read_iam_site_state(store.clone(), true)
        .await?
        .filter(SiteReplicationState::enabled)
    else {
        return Ok(false);
    };
    let local = rustfs_site_replication::current_local_runtime_peer(&HOST, &state);
    if store.id.is_nil()
        || local.deployment_id != store.id.to_string()
        || !state.peers.values().any(|peer| peer.deployment_id == local.deployment_id)
        || guard.is_lock_lost()
    {
        return Err(s3_error!(ServiceUnavailable));
    }
    // A worker replaying the previous revision must not acknowledge this edit.
    for event in &mut state.retry_queue {
        if event.path == SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH {
            if event.failed {
                return Err(s3_error!(ServiceUnavailable));
            }
            event.id = uuid::Uuid::new_v4().to_string();
        }
    }
    if state.pending_iam_removal.is_some() || record_iam_snapshot_retries(&mut state, &local, "IAM change")? != 0 {
        return Err(s3_error!(ServiceUnavailable));
    }
    if removal.is_some() {
        use rustfs_site_replication::{SITE_REPLICATION_IAM_DELETION_REPLAY_LIMIT_PER_PEER, iam_deletion_replay_matches};
        for peer in state.peers.values() {
            if state
                .iam_deletion_replays
                .iter()
                .filter(|entry| iam_deletion_replay_matches(entry, peer))
                .count()
                >= SITE_REPLICATION_IAM_DELETION_REPLAY_LIMIT_PER_PEER
            {
                return Err(s3_error!(ServiceUnavailable));
            }
        }
        state.pending_iam_removal = removal;
    }
    let tx = RustfsConfigWriteTx {
        store,
        guard: guard.clone(),
    };
    rustfs_site_replication::persist_site_replication_state_no_lock(&tx, state)
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    Ok(true)
}

/// A pending intent is never itself a tombstone. A failed write leaves the
/// original generation intact. A newer live owner or policy always wins.
pub(crate) async fn resolve_site_iam_removal(store: Arc<ECStore>, guard: &WriteCommitGuard) -> S3Result<()> {
    let Some(mut state) = read_iam_site_state(store.clone(), true).await? else {
        return Ok(());
    };
    if guard.is_lock_lost() {
        return Err(s3_error!(ServiceUnavailable));
    }
    if !resolve_pending_iam_removal(&mut state, &store).await? {
        return Ok(());
    }
    let tx = RustfsConfigWriteTx {
        store,
        guard: guard.clone(),
    };
    rustfs_site_replication::persist_site_replication_state_no_lock(&tx, state)
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))
}

/// Must run inside the same site state transaction as the staleness check.
pub(crate) async fn resolve_inbound_iam_removal(state: &mut SiteReplicationState) -> S3Result<bool> {
    if state.pending_iam_removal.is_none() {
        return Ok(false);
    }
    let store = current_object_store_handle().ok_or_else(|| s3_error!(ServiceUnavailable))?;
    resolve_pending_iam_removal(state, &store).await
}

async fn resolve_pending_iam_removal(state: &mut SiteReplicationState, store: &ECStore) -> S3Result<bool> {
    use rustfs_iam::error::Error as IamError;
    let Some(intent) = state.pending_iam_removal.take() else {
        return Ok(false);
    };
    let local = rustfs_site_replication::current_local_runtime_peer(&HOST, state);
    if !state.enabled() || local.deployment_id != store.id.to_string() {
        return Err(s3_error!(ServiceUnavailable));
    }
    let iam = current_iam_handle().ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let committed = if intent.mapping.is_some() {
        match iam.policy_binding_record(&intent.user, false).await {
            Ok(binding) => {
                intent.cleared_binding(binding.principal_revision, binding.mapping_revision, binding.policies.is_empty())
            }
            Err(IamError::NoSuchUser(_)) => false,
            Err(_) => return Err(s3_error!(ServiceUnavailable)),
        }
    } else {
        match iam.user_status_with_revision(&intent.user).await {
            Err(IamError::NoSuchUser(_)) => true,
            Ok(_) => false,
            Err(_) => return Err(s3_error!(ServiceUnavailable)),
        }
    };
    if committed {
        queue_iam_removal(state, &local, &intent)?;
    }
    Ok(true)
}

fn queue_iam_removal(
    state: &mut SiteReplicationState,
    local: &PeerInfo,
    intent: &rustfs_site_replication::PendingIamRemoval,
) -> S3Result<()> {
    use rustfs_site_replication::{iam_item_deletion_mark_entities, record_iam_deletion_replay};
    let id = &intent.user;
    let delete_user = intent.mapping.is_none();
    let now = intent.started;
    let version = Some(SITE_REPL_API_VERSION.to_owned());
    let item = SRIAMItem {
        r#type: if delete_user { "iam-user" } else { "policy-mapping" }.to_owned(),
        iam_user: delete_user.then(|| rustfs_madmin::SRIAMUser {
            access_key: id.to_owned(),
            is_delete_req: true,
            user_req: None,
            api_version: version.clone(),
        }),
        policy_mapping: (!delete_user).then(|| SRPolicyMapping {
            user_or_group: id.to_owned(),
            user_type: sr_wire_user_type(UserType::Reg, false),
            is_group: false,
            policy: String::new(),
            updated_at: Some(now),
            api_version: version.clone(),
            ..Default::default()
        }),
        updated_at: Some(now),
        api_version: version,
        ..Default::default()
    };
    let peers = state
        .peers
        .values()
        .filter(|peer| peer.deployment_id != local.deployment_id)
        .cloned()
        .collect::<Vec<_>>();
    let marks = iam_item_deletion_mark_entities(&item)
        .into_iter()
        .map(|entity| (entity, now))
        .collect();
    record_iam_marks(state, marks);
    for peer in peers {
        record_iam_deletion_replay(state, &peer, &item)?;
    }
    Ok(())
}

// The scheduled snapshot survives an offline peer or interrupted request.
// Bound the first attempt independently of the periodic recovery worker.
pub(crate) async fn deliver_site_iam_snapshot() {
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        rustfs_site_replication::drain_site_replication_iam_snapshot(&HOST),
    )
    .await;
}

async fn site_replication_inactive_inner(store: Arc<ECStore>, no_lock: bool) -> S3Result<bool> {
    Ok(read_iam_site_state(store, no_lock).await?.is_none_or(|state| {
        !state.enabled()
            && !state.removal_pending()
            && state.pending_endpoint_refresh.is_none()
            && state.pending_rotation.is_none()
    }))
}

async fn read_iam_site_state(store: Arc<ECStore>, no_lock: bool) -> S3Result<Option<SiteReplicationState>> {
    let opts = StorageObjectOptions {
        no_lock,
        suppress_read_repair: no_lock,
        ..Default::default()
    };
    let bytes = match read_config_preserve_empty_with_metadata_opts(store, state_lock::SITE_REPLICATION_STATE_PATH, &opts).await {
        Ok((bytes, _)) => bytes,
        Err(StorageError::ConfigNotFound) => return Ok(None),
        Err(_) => return Err(s3_error!(ServiceUnavailable)),
    };
    let state = rustfs_site_replication::parse_site_replication_state(&bytes).map_err(|_| s3_error!(ServiceUnavailable))?;
    Ok(Some(state))
}

pub(crate) fn site_replication_edit_context() -> BoxFuture<'static, S3Result<(HashSet<String>, OperatorRuleContract)>> {
    rustfs_site_replication::site_replication_edit_context(&HOST)
}

pub(crate) fn site_replication_deployment_ids() -> BoxFuture<'static, S3Result<HashSet<String>>> {
    rustfs_site_replication::site_replication_deployment_ids(&HOST)
}

pub(crate) fn site_replication_remote_peer_deployment_ids() -> BoxFuture<'static, S3Result<HashSet<String>>> {
    rustfs_site_replication::site_replication_remote_peer_deployment_ids(&HOST)
}

pub(crate) fn update_site_replication_topology<T, F>(update: F) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(&mut SiteReplicationState) -> S3Result<T> + Send + 'static,
{
    update_site_replication_topology_when_changed(move |state| update(state).map(StateCommit::Changed))
}

pub(crate) fn update_site_replication_topology_when_changed<T, F>(update: F) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(&mut SiteReplicationState) -> S3Result<StateCommit<T>> + Send + 'static,
{
    rustfs_site_replication::update_site_replication_topology_when_changed(&HOST, update)
}

pub(crate) fn update_site_replication_state<T, F>(update: F) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(&mut SiteReplicationState) -> S3Result<T> + Send + 'static,
{
    rustfs_site_replication::update_site_replication_state(&HOST, update)
}

pub(crate) fn with_site_replication_state_transaction<T, F, Fut>(transaction: F) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(SiteReplicationState) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<(T, Option<SiteReplicationState>)>> + Send + 'static,
{
    rustfs_site_replication::with_site_replication_state_transaction(&HOST, transaction)
}

pub(crate) fn update_site_replication_state_when_changed<T, F>(update: F) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(&mut SiteReplicationState) -> S3Result<StateCommit<T>> + Send + 'static,
{
    rustfs_site_replication::update_site_replication_state_when_changed(&HOST, update)
}

fn trusted_proxy_origin(
    client_info: Option<&rustfs_trusted_proxies::ClientInfo>,
) -> rustfs_site_replication::TrustedProxyOrigin<'_> {
    match client_info {
        Some(info) if info.is_from_trusted_proxy => rustfs_site_replication::TrustedProxyOrigin {
            scheme: info.trusted_forwarded_proto(),
            host: info.trusted_forwarded_host(),
        },
        _ => rustfs_site_replication::TrustedProxyOrigin::default(),
    }
}

pub(crate) fn request_endpoint(
    uri: &Uri,
    headers: &HeaderMap,
    client_info: Option<&rustfs_trusted_proxies::ClientInfo>,
) -> String {
    rustfs_site_replication::request_endpoint(&HOST, uri, headers, trusted_proxy_origin(client_info))
}

pub(crate) fn site_replication_local_endpoint(
    uri: &Uri,
    headers: &HeaderMap,
    client_info: Option<&rustfs_trusted_proxies::ClientInfo>,
) -> String {
    rustfs_site_replication::site_replication_local_endpoint(&HOST, uri, headers, trusted_proxy_origin(client_info))
}

pub(crate) fn local_peer_at_endpoint(endpoint: String, state: &SiteReplicationState) -> PeerInfo {
    rustfs_site_replication::local_peer_at_endpoint(&HOST, endpoint, state)
}

pub(crate) fn current_local_runtime_peer(state: &SiteReplicationState) -> PeerInfo {
    rustfs_site_replication::current_local_runtime_peer(&HOST, state)
}

pub(crate) fn site_replicator_service_account_secret(access_key: &str) -> BoxFuture<'_, S3Result<String>> {
    rustfs_site_replication::site_replicator_service_account_secret(&HOST, access_key)
}

pub(crate) fn site_replication_client_for(connection: &PeerConnection) -> BoxFuture<'_, S3Result<reqwest::Client>> {
    rustfs_site_replication::site_replication_client_for(&HOST, connection)
}

pub(crate) async fn runtime_peer_admin_connection(peer: &PeerInfo) -> S3Result<PeerConnection> {
    rustfs_site_replication::runtime_peer_admin_connection(&HOST, peer).await
}

pub(crate) async fn registered_peer_admin_connection(store: Arc<ECStore>, peer: &PeerInfo) -> S3Result<Option<PeerConnection>> {
    use rustfs_site_replication::admin_endpoint::{ENDPOINTS_PATH, REQUIRED_REVISIONS_PATH, site_admin_endpoint_from_config};

    async fn read_registration(store: Arc<ECStore>, path: &str) -> S3Result<Option<Vec<u8>>> {
        match read_admin_config(store, path).await {
            Ok(bytes) => Ok(Some(bytes)),
            Err(StorageError::ConfigNotFound) => Ok(None),
            Err(err) => Err(ApiError::from(err).into()),
        }
    }

    let deployment_id =
        Uuid::parse_str(&peer.deployment_id).map_err(|_| s3_error!(InvalidRequest, "invalid site replication deployment ID"))?;
    let required = read_registration(store.clone(), REQUIRED_REVISIONS_PATH).await?;
    let bytes = read_registration(store, ENDPOINTS_PATH).await?;
    site_admin_endpoint_from_config(bytes.as_deref(), required.as_deref(), deployment_id)?
        .map(|registration| registration.admin_connection(peer))
        .transpose()
}

pub(crate) fn runtime_site_replication_targets() -> BoxFuture<'static, S3Result<Option<SiteReplicationRuntime>>> {
    rustfs_site_replication::runtime_site_replication_targets(&HOST)
}

pub(crate) fn build_site_replication_bootstrap_plan(info: &SRInfo) -> BoxFuture<'_, S3Result<SiteReplicationBootstrapPlan>> {
    rustfs_site_replication::build_site_replication_bootstrap_plan(&HOST, info)
}

pub(crate) fn broadcast_site_replication_make_bucket<'a>(
    bucket: &'a str,
    lock_enabled: bool,
    runtime: Option<&'a SiteReplicationRuntime>,
    bootstrap_token: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    rustfs_site_replication::broadcast_site_replication_make_bucket(&HOST, bucket, lock_enabled, runtime, bootstrap_token)
}

pub(crate) fn prepare_site_replication_delete_bucket(
    bucket: &str,
    force_delete: bool,
) -> BoxFuture<'_, S3Result<Option<SiteReplicationDeleteBucketIntent>>> {
    rustfs_site_replication::prepare_site_replication_delete_bucket(&HOST, bucket, force_delete)
}

pub(crate) fn cancel_site_replication_delete_bucket(intent: SiteReplicationDeleteBucketIntent) -> BoxFuture<'static, ()> {
    rustfs_site_replication::cancel_site_replication_delete_bucket(&HOST, intent)
}

pub(crate) async fn commit_site_replication_delete_bucket(intent: &SiteReplicationDeleteBucketIntent) -> S3Result<()> {
    rustfs_site_replication::commit_site_replication_delete_bucket(&HOST, intent).await
}

pub(crate) fn build_sr_info<'a>(state: &'a SiteReplicationState, local_peer: &'a PeerInfo) -> BoxFuture<'a, S3Result<SRInfo>> {
    rustfs_site_replication::build_sr_info(&HOST, state, local_peer)
}

pub(crate) fn site_replication_targets_online<'a>(bucket: &'a str, replication_config_xml: &'a [u8]) -> BoxFuture<'a, bool> {
    rustfs_site_replication::site_replication_targets_online(&HOST, bucket, replication_config_xml)
}

pub(crate) fn reload_bucket_metadata_on_peers<'a>(
    bucket: &'a str,
    operation: &'static str,
    scanner_maintenance_change: bool,
) -> BoxFuture<'a, ()> {
    rustfs_site_replication::reload_bucket_metadata_on_peers(&HOST, bucket, operation, scanner_maintenance_change)
}

pub(crate) fn ensure_site_replication_bucket_targets_with_runtime<'a>(
    bucket: &'a str,
    state: &'a SiteReplicationState,
    local_peer: &'a PeerInfo,
    config: Option<&'a PersistedReplicationConfiguration>,
    service_account_secret_key: &'a str,
    expected_incarnation_id: Uuid,
) -> BoxFuture<'a, S3Result<bool>> {
    rustfs_site_replication::ensure_site_replication_bucket_targets_with_runtime(
        &HOST,
        bucket,
        state,
        local_peer,
        config,
        service_account_secret_key,
        expected_incarnation_id,
    )
}

pub(crate) fn bucket_replication_config_for_target_refresh(
    bucket: &str,
) -> BoxFuture<'_, S3Result<Option<PersistedReplicationConfiguration>>> {
    rustfs_site_replication::bucket_replication_config_for_target_refresh(&HOST, bucket)
}

pub(crate) fn ensure_site_replication_bucket_setup_with_runtime<'a>(
    bucket: &'a str,
    runtime: &'a SiteReplicationRuntime,
) -> BoxFuture<'a, S3Result<()>> {
    rustfs_site_replication::ensure_site_replication_bucket_setup_with_runtime(&HOST, bucket, runtime)
}

pub(crate) fn ensure_site_replication_bucket_setup_with_runtime_for_incarnation<'a>(
    bucket: &'a str,
    runtime: &'a SiteReplicationRuntime,
    expected_incarnation_id: Uuid,
) -> BoxFuture<'a, S3Result<()>> {
    rustfs_site_replication::ensure_site_replication_bucket_setup_with_runtime_for_incarnation(
        &HOST,
        bucket,
        runtime,
        expected_incarnation_id,
    )
}

pub(crate) fn ensure_site_replication_bucket_versioning(bucket: &str) -> BoxFuture<'_, S3Result<()>> {
    rustfs_site_replication::ensure_site_replication_bucket_versioning(&HOST, bucket)
}

pub(crate) fn read_site_replication_repair_state()
-> BoxFuture<'static, S3Result<rustfs_site_replication::SiteReplicationRepairState>> {
    rustfs_site_replication::read_site_replication_repair_state(&HOST)
}

pub(crate) fn execute_site_replication_repair(
    request: SiteReplicationRepairExecutionRequest,
) -> BoxFuture<'static, S3Result<(StatusCode, HeaderMap, rustfs_s3_types::Body)>> {
    rustfs_site_replication::execute_site_replication_repair(&HOST, request)
}

pub(crate) fn migrate_collapsed_retry_queue_paths() -> BoxFuture<'static, S3Result<()>> {
    rustfs_site_replication::migrate_collapsed_retry_queue_paths(&HOST)
}

#[cfg(test)]
pub(crate) fn enqueue_site_replication_retry_event<'a>(
    peer: &'a PeerInfo,
    path: &'a str,
    error: &'a S3Error,
) -> BoxFuture<'a, ()> {
    rustfs_site_replication::enqueue_site_replication_retry_event(&HOST, peer, path, error)
}

pub(crate) fn enqueue_site_replication_retry_event_for_generation<'a>(
    peer: &'a PeerInfo,
    path: &'a str,
    error: &'a S3Error,
    generation: Option<u64>,
) -> BoxFuture<'a, ()> {
    rustfs_site_replication::enqueue_site_replication_retry_event_for_generation(&HOST, peer, path, error, generation)
}

pub(crate) fn record_imported_group(
    group: rustfs_madmin::GroupAddRemove,
    imported_at: time::OffsetDateTime,
) -> BoxFuture<'static, S3Result<()>> {
    rustfs_site_replication::record_imported_group(&HOST, group, imported_at)
}

pub(crate) fn enqueue_site_replication_iam_snapshot(reason: &str) -> BoxFuture<'_, S3Result<()>> {
    rustfs_site_replication::enqueue_site_replication_iam_snapshot(&HOST, reason)
}

pub(crate) fn drain_site_replication_retry_queue() -> BoxFuture<'static, ()> {
    rustfs_site_replication::drain_site_replication_retry_queue(&HOST)
}

pub(crate) fn drain_site_replication_retry_queue_lightweight() -> BoxFuture<'static, ()> {
    rustfs_site_replication::drain_site_replication_retry_queue_lightweight(&HOST)
}

pub(crate) fn dequeue_site_replication_retry_event_for_generation<'a>(
    peer: &'a PeerInfo,
    path: &'a str,
    generation: Option<u64>,
) -> BoxFuture<'a, ()> {
    rustfs_site_replication::dequeue_site_replication_retry_event_for_generation(&HOST, peer, path, generation)
}
