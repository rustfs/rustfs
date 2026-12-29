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

use super::super::storage_api::context::ECStore;
use super::super::storage_api::context::runtime::set_object_store_resolver;
use super::handles::{
    IamHandle, KmsHandle, default_action_credential_interface, default_boot_time_interface, default_bucket_metadata_interface,
    default_bucket_monitor_interface, default_buffer_config_interface, default_deployment_id_interface,
    default_endpoints_interface, default_expiry_state_interface, default_federated_identity_interface,
    default_internode_metrics_interface, default_local_node_name_interface, default_lock_client_interface,
    default_lock_clients_interface, default_notification_system_interface, default_notify_interface,
    default_outbound_tls_runtime_interface, default_performance_metrics_interface, default_replication_pool_interface,
    default_replication_stats_interface, default_runtime_port_interface, default_s3select_db_interface,
    default_scanner_metrics_interface, default_server_config_interface, default_storage_class_interface,
    default_tier_config_interface, default_transition_state_interface,
};
use super::interfaces::{
    ActionCredentialInterface, BootTimeInterface, BucketMetadataInterface, BucketMonitorInterface, BufferConfigInterface,
    DeploymentIdInterface, EndpointsInterface, ExpiryStateInterface, FederatedIdentityInterface, IamInterface,
    InternodeMetricsInterface, KmsInterface, KmsRuntimeInterface, LocalNodeNameInterface, LockClientInterface,
    LockClientsInterface, NotificationSystemInterface, NotifyInterface, OutboundTlsRuntimeInterface, PerformanceMetricsInterface,
    RegionInterface, ReplicationPoolInterface, ReplicationStatsInterface, RuntimePortInterface, S3SelectDbInterface,
    ScannerMetricsInterface, ServerConfigInterface, StorageClassInterface, TierConfigInterface, TransitionStateInterface,
};
use crate::app::object_data_cache::ObjectDataCacheAdapter;
use crate::app::object_traffic_health::ObjectTrafficHealth;
use arc_swap::ArcSwapOption;
use rustfs_concurrency::adaptive::AdaptiveAdmission;
use rustfs_iam::{federation::FederatedIdentityService, oidc::OidcConfigQuery, store::object::ObjectStore, sys::IamSys};
use rustfs_kms::KmsServiceManager;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

fn object_retention_admission_from_env() -> Option<Arc<AdaptiveAdmission>> {
    let default = rustfs_config::DEFAULT_OBJECT_RETENTION_MAX_IN_FLIGHT;
    let configured = rustfs_utils::get_env_usize(rustfs_config::ENV_OBJECT_RETENTION_MAX_IN_FLIGHT, usize::from(default));
    NonZeroU16::new(u16::try_from(configured).unwrap_or(default))
        .map(|limit| AdaptiveAdmission::new(limit, u32::from(limit.get())))
}

/// Application-layer context with explicit dependencies.
#[derive(Clone)]
pub struct AppContext {
    pub(crate) server_license: Arc<crate::license::cluster::ServerLicense>,
    object_store: Arc<ECStore>,
    iam: Arc<dyn IamInterface>,
    federated_identity: Arc<dyn FederatedIdentityInterface>,
    kms: Arc<dyn KmsInterface>,
    kms_runtime: Arc<dyn KmsRuntimeInterface>,
    outbound_tls_runtime: Arc<dyn OutboundTlsRuntimeInterface>,
    notify: Arc<dyn NotifyInterface>,
    notification_system: Arc<dyn NotificationSystemInterface>,
    bucket_metadata: Arc<dyn BucketMetadataInterface>,
    bucket_monitor: Arc<dyn BucketMonitorInterface>,
    replication_pool: Arc<dyn ReplicationPoolInterface>,
    replication_stats: Arc<dyn ReplicationStatsInterface>,
    boot_time: Arc<dyn BootTimeInterface>,
    scanner_metrics: Arc<dyn ScannerMetricsInterface>,
    endpoints: Arc<dyn EndpointsInterface>,
    deployment_id: Arc<dyn DeploymentIdInterface>,
    runtime_port: Arc<dyn RuntimePortInterface>,
    lock_client: Arc<dyn LockClientInterface>,
    lock_clients: Arc<dyn LockClientsInterface>,
    performance_metrics: Arc<dyn PerformanceMetricsInterface>,
    internode_metrics: Arc<dyn InternodeMetricsInterface>,
    s3select_db: Arc<dyn S3SelectDbInterface>,
    local_node_name: Arc<dyn LocalNodeNameInterface>,
    action_credentials: Arc<dyn ActionCredentialInterface>,
    region: Arc<dyn RegionInterface>,
    tier_config: Arc<dyn TierConfigInterface>,
    expiry_state: Arc<dyn ExpiryStateInterface>,
    transition_state: Arc<dyn TransitionStateInterface>,
    server_config: Arc<dyn ServerConfigInterface>,
    storage_class: Arc<dyn StorageClassInterface>,
    buffer_config: Arc<dyn BufferConfigInterface>,
    object_data_cache: Arc<ObjectDataCacheAdapter>,
    object_traffic_health: Arc<ObjectTrafficHealth>,
    // Shared by clones and topology rebinds of this node only. Odd revisions
    // reject new S3 writes. Each transition advances the same atomic fence.
    s3_freeze_revision: Arc<AtomicU64>,
    object_retention_admission: Option<Arc<AdaptiveAdmission>>,
    table_catalog_registration_cache: crate::table_catalog::TableCatalogRegistrationCache,
    vector_numeric_proof_cache: Arc<crate::vector::lance::LanceNumericProofCache>,
    vector_bucket_directory_runtime: Arc<crate::table_catalog::VectorBucketDirectoryRuntime>,
    vector_diagnostics: Arc<crate::table_catalog::VectorDiagnostics>,
}

impl AppContext {
    pub fn new(object_store: Arc<ECStore>, iam: Arc<dyn IamInterface>, kms: Arc<dyn KmsInterface>) -> Self {
        let region: Arc<dyn RegionInterface> = object_store.clone();
        let object_data_cache = ObjectDataCacheAdapter::from_env_or_disabled();
        let kms_runtime = Arc::new(crate::app::context::handles::KmsRuntimeHandle::new(kms.handle()));
        // Let ecstore probe this cache inside get_object_reader, after
        // metadata resolution but before the erasure data read (backlog#802).
        crate::app::object_data_cache::register_object_data_cache_body_hook(Arc::clone(&object_data_cache));
        // Let ecstore's internal delete paths (lifecycle/scanner expiry,
        // noncurrent-version cleanup, restored-copy expiry) drop the removed
        // object's cached body instead of leaving it resident until TTL
        // (ODC-26, backlog#1131).
        crate::app::object_data_cache::register_object_data_cache_mutation_hook(Arc::clone(&object_data_cache));
        let instance_id = object_store.id;

        Self {
            server_license: Arc::default(),
            object_store,
            iam,
            federated_identity: default_federated_identity_interface(),
            kms,
            kms_runtime,
            outbound_tls_runtime: default_outbound_tls_runtime_interface(),
            notify: default_notify_interface(),
            notification_system: default_notification_system_interface(),
            bucket_metadata: default_bucket_metadata_interface(),
            bucket_monitor: default_bucket_monitor_interface(),
            replication_pool: default_replication_pool_interface(),
            replication_stats: default_replication_stats_interface(),
            boot_time: default_boot_time_interface(),
            scanner_metrics: default_scanner_metrics_interface(),
            endpoints: default_endpoints_interface(),
            deployment_id: default_deployment_id_interface(),
            runtime_port: default_runtime_port_interface(),
            lock_client: default_lock_client_interface(),
            lock_clients: default_lock_clients_interface(),
            performance_metrics: default_performance_metrics_interface(),
            internode_metrics: default_internode_metrics_interface(),
            s3select_db: default_s3select_db_interface(),
            local_node_name: default_local_node_name_interface(),
            action_credentials: default_action_credential_interface(),
            region,
            tier_config: default_tier_config_interface(),
            expiry_state: default_expiry_state_interface(),
            transition_state: default_transition_state_interface(),
            server_config: default_server_config_interface(),
            storage_class: default_storage_class_interface(),
            buffer_config: default_buffer_config_interface(),
            object_data_cache,
            object_traffic_health: Arc::new(ObjectTrafficHealth::from_env()),
            s3_freeze_revision: Arc::default(),
            object_retention_admission: object_retention_admission_from_env(),
            table_catalog_registration_cache: crate::table_catalog::TableCatalogRegistrationCache::default(),
            vector_numeric_proof_cache: Arc::default(),
            vector_bucket_directory_runtime: Arc::default(),
            vector_diagnostics: Arc::new(crate::table_catalog::VectorDiagnostics::new(Some(instance_id))),
        }
    }

    pub fn with_default_interfaces(
        object_store: Arc<ECStore>,
        iam: Arc<IamSys<ObjectStore>>,
        kms: Arc<KmsServiceManager>,
    ) -> Self {
        Self::new(object_store, Arc::new(IamHandle::new(iam)), Arc::new(KmsHandle::new(kms)))
    }

    /// Return a cloned `AppContext` bound to a live hot-reloaded `ECStore`.
    ///
    /// Rebinds the IAM object store handle in place so credential and policy
    /// lookups observe the new pool topology without restarting the server.
    pub fn with_swapped_store(&self, object_store: Arc<ECStore>) -> Self {
        let mut next = self.clone();
        next.region = object_store.clone();
        next.object_store = object_store.clone();
        next.vector_diagnostics = Arc::new(crate::table_catalog::VectorDiagnostics::new(Some(object_store.id)));
        if next.iam.is_ready() {
            next.iam.handle().rebind_store(object_store);
        }
        next
    }

    pub(crate) fn has_server_license(&self) -> bool {
        self.server_license.active(self.object_store.id)
    }

    pub fn object_store(&self) -> Arc<ECStore> {
        self.object_store.clone()
    }

    pub(crate) fn s3_freeze_revision(&self) -> u64 {
        self.s3_freeze_revision.load(Ordering::Acquire)
    }

    pub(crate) fn s3_writes_frozen(&self) -> bool {
        self.s3_freeze_revision() & 1 != 0
    }

    pub(crate) fn set_s3_writes_frozen(&self, expected: u64, frozen: bool) -> bool {
        let Some(next) = expected.checked_add(1) else { return false };
        next & 1 == u64::from(frozen)
            && self
                .s3_freeze_revision
                .compare_exchange(expected, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
    }

    pub(crate) fn object_traffic_health(&self) -> Arc<ObjectTrafficHealth> {
        Arc::clone(&self.object_traffic_health)
    }

    pub(crate) fn object_retention_admission(&self) -> Option<&Arc<AdaptiveAdmission>> {
        self.object_retention_admission.as_ref()
    }

    pub(crate) fn vector_numeric_proof_cache(&self) -> Arc<crate::vector::lance::LanceNumericProofCache> {
        self.vector_numeric_proof_cache.clone()
    }

    pub(crate) fn vector_bucket_directory_runtime(&self) -> Arc<crate::table_catalog::VectorBucketDirectoryRuntime> {
        self.vector_bucket_directory_runtime.clone()
    }

    pub(crate) fn vector_diagnostics(&self) -> Arc<crate::table_catalog::VectorDiagnostics> {
        self.vector_diagnostics.clone()
    }

    pub(crate) fn table_catalog_registration_cache(&self) -> crate::table_catalog::TableCatalogRegistrationCache {
        self.table_catalog_registration_cache.clone()
    }
    pub fn iam(&self) -> Arc<dyn IamInterface> {
        self.iam.clone()
    }

    pub fn federated_identity(&self) -> Arc<dyn FederatedIdentityInterface> {
        self.federated_identity.clone()
    }

    pub fn publish_federated_identity_runtime(
        &self,
        service: Arc<FederatedIdentityService>,
        oidc_config_query: Arc<dyn OidcConfigQuery>,
    ) -> bool {
        self.federated_identity.publish_runtime(service, oidc_config_query)
    }

    pub fn kms(&self) -> Arc<dyn KmsInterface> {
        self.kms.clone()
    }

    pub fn kms_runtime(&self) -> Arc<dyn KmsRuntimeInterface> {
        self.kms_runtime.clone()
    }

    pub fn outbound_tls_runtime(&self) -> Arc<dyn OutboundTlsRuntimeInterface> {
        self.outbound_tls_runtime.clone()
    }

    pub fn notify(&self) -> Arc<dyn NotifyInterface> {
        self.notify.clone()
    }

    pub fn notification_system(&self) -> Arc<dyn NotificationSystemInterface> {
        self.notification_system.clone()
    }

    pub fn bucket_metadata(&self) -> Arc<dyn BucketMetadataInterface> {
        self.bucket_metadata.clone()
    }

    pub fn bucket_monitor(&self) -> Arc<dyn BucketMonitorInterface> {
        self.bucket_monitor.clone()
    }

    pub(crate) fn replication_pool(&self) -> Arc<dyn ReplicationPoolInterface> {
        self.replication_pool.clone()
    }

    pub(crate) fn replication_stats(&self) -> Arc<dyn ReplicationStatsInterface> {
        self.replication_stats.clone()
    }

    pub fn boot_time(&self) -> Arc<dyn BootTimeInterface> {
        self.boot_time.clone()
    }

    pub fn scanner_metrics(&self) -> Arc<dyn ScannerMetricsInterface> {
        self.scanner_metrics.clone()
    }

    pub fn endpoints(&self) -> Arc<dyn EndpointsInterface> {
        self.endpoints.clone()
    }

    pub fn deployment_id(&self) -> Arc<dyn DeploymentIdInterface> {
        self.deployment_id.clone()
    }

    pub fn runtime_port(&self) -> Arc<dyn RuntimePortInterface> {
        self.runtime_port.clone()
    }

    pub fn lock_client(&self) -> Arc<dyn LockClientInterface> {
        self.lock_client.clone()
    }

    pub fn lock_clients(&self) -> Arc<dyn LockClientsInterface> {
        self.lock_clients.clone()
    }

    pub fn performance_metrics(&self) -> Arc<dyn PerformanceMetricsInterface> {
        self.performance_metrics.clone()
    }

    pub fn internode_metrics(&self) -> Arc<dyn InternodeMetricsInterface> {
        self.internode_metrics.clone()
    }

    pub fn s3select_db(&self) -> Arc<dyn S3SelectDbInterface> {
        self.s3select_db.clone()
    }

    pub fn local_node_name(&self) -> Arc<dyn LocalNodeNameInterface> {
        self.local_node_name.clone()
    }

    pub fn action_credentials(&self) -> Arc<dyn ActionCredentialInterface> {
        self.action_credentials.clone()
    }

    pub fn action_credentials_ref(&self) -> &dyn ActionCredentialInterface {
        self.action_credentials.as_ref()
    }

    /// Publish this context's own root credentials (backlog#1052 S6).
    pub fn publish_action_credentials(&self, credentials: rustfs_credentials::Credentials) -> bool {
        self.action_credentials.publish(credentials)
    }

    pub fn region(&self) -> Arc<dyn RegionInterface> {
        self.region.clone()
    }

    pub fn region_ref(&self) -> &dyn RegionInterface {
        self.region.as_ref()
    }

    pub fn tier_config(&self) -> Arc<dyn TierConfigInterface> {
        self.tier_config.clone()
    }

    pub fn expiry_state(&self) -> Arc<dyn ExpiryStateInterface> {
        self.expiry_state.clone()
    }

    pub fn transition_state(&self) -> Arc<dyn TransitionStateInterface> {
        self.transition_state.clone()
    }

    pub fn server_config(&self) -> Arc<dyn ServerConfigInterface> {
        self.server_config.clone()
    }

    pub fn storage_class(&self) -> Arc<dyn StorageClassInterface> {
        self.storage_class.clone()
    }

    pub fn buffer_config(&self) -> Arc<dyn BufferConfigInterface> {
        self.buffer_config.clone()
    }

    pub(crate) fn object_data_cache(&self) -> Arc<ObjectDataCacheAdapter> {
        Arc::clone(&self.object_data_cache)
    }
}

#[cfg(test)]
pub(super) struct AppContextTestInterfaces {
    pub(super) iam: Arc<dyn IamInterface>,
    pub(super) federated_identity: Arc<dyn FederatedIdentityInterface>,
    pub(super) kms: Arc<dyn KmsInterface>,
    pub(super) kms_runtime: Arc<dyn KmsRuntimeInterface>,
    pub(super) outbound_tls_runtime: Arc<dyn OutboundTlsRuntimeInterface>,
    pub(super) notify: Arc<dyn NotifyInterface>,
    pub(super) notification_system: Arc<dyn NotificationSystemInterface>,
    pub(super) bucket_metadata: Arc<dyn BucketMetadataInterface>,
    pub(super) bucket_monitor: Arc<dyn BucketMonitorInterface>,
    pub(super) replication_pool: Arc<dyn ReplicationPoolInterface>,
    pub(super) replication_stats: Arc<dyn ReplicationStatsInterface>,
    pub(super) boot_time: Arc<dyn BootTimeInterface>,
    pub(super) scanner_metrics: Arc<dyn ScannerMetricsInterface>,
    pub(super) endpoints: Arc<dyn EndpointsInterface>,
    pub(super) deployment_id: Arc<dyn DeploymentIdInterface>,
    pub(super) runtime_port: Arc<dyn RuntimePortInterface>,
    pub(super) lock_client: Arc<dyn LockClientInterface>,
    pub(super) lock_clients: Arc<dyn LockClientsInterface>,
    pub(super) performance_metrics: Arc<dyn PerformanceMetricsInterface>,
    pub(super) internode_metrics: Arc<dyn InternodeMetricsInterface>,
    pub(super) s3select_db: Arc<dyn S3SelectDbInterface>,
    pub(super) local_node_name: Arc<dyn LocalNodeNameInterface>,
    pub(super) action_credentials: Arc<dyn ActionCredentialInterface>,
    pub(super) region: Arc<dyn RegionInterface>,
    pub(super) tier_config: Arc<dyn TierConfigInterface>,
    pub(super) expiry_state: Arc<dyn ExpiryStateInterface>,
    pub(super) transition_state: Arc<dyn TransitionStateInterface>,
    pub(super) server_config: Arc<dyn ServerConfigInterface>,
    pub(super) storage_class: Arc<dyn StorageClassInterface>,
    pub(super) buffer_config: Arc<dyn BufferConfigInterface>,
}

#[cfg(test)]
impl AppContext {
    pub(super) fn with_test_interfaces(object_store: Arc<ECStore>, interfaces: AppContextTestInterfaces) -> Self {
        let instance_id = object_store.id;
        Self {
            server_license: Arc::default(),
            object_store,
            iam: interfaces.iam,
            federated_identity: interfaces.federated_identity,
            kms: interfaces.kms,
            kms_runtime: interfaces.kms_runtime,
            outbound_tls_runtime: interfaces.outbound_tls_runtime,
            notify: interfaces.notify,
            notification_system: interfaces.notification_system,
            bucket_metadata: interfaces.bucket_metadata,
            bucket_monitor: interfaces.bucket_monitor,
            replication_pool: interfaces.replication_pool,
            replication_stats: interfaces.replication_stats,
            boot_time: interfaces.boot_time,
            scanner_metrics: interfaces.scanner_metrics,
            endpoints: interfaces.endpoints,
            deployment_id: interfaces.deployment_id,
            runtime_port: interfaces.runtime_port,
            lock_client: interfaces.lock_client,
            lock_clients: interfaces.lock_clients,
            performance_metrics: interfaces.performance_metrics,
            internode_metrics: interfaces.internode_metrics,
            s3select_db: interfaces.s3select_db,
            local_node_name: interfaces.local_node_name,
            action_credentials: interfaces.action_credentials,
            region: interfaces.region,
            tier_config: interfaces.tier_config,
            expiry_state: interfaces.expiry_state,
            transition_state: interfaces.transition_state,
            server_config: interfaces.server_config,
            storage_class: interfaces.storage_class,
            buffer_config: interfaces.buffer_config,
            object_data_cache: ObjectDataCacheAdapter::disabled_arc(),
            object_traffic_health: Arc::new(ObjectTrafficHealth::from_env()),
            s3_freeze_revision: Arc::default(),
            object_retention_admission: object_retention_admission_from_env(),
            table_catalog_registration_cache: crate::table_catalog::TableCatalogRegistrationCache::default(),
            vector_numeric_proof_cache: Arc::default(),
            vector_bucket_directory_runtime: Arc::default(),
            vector_diagnostics: Arc::new(crate::table_catalog::VectorDiagnostics::new(Some(instance_id))),
        }
    }

    pub(crate) fn with_test_object_traffic_health(mut self, object_traffic_health: Arc<ObjectTrafficHealth>) -> Self {
        self.object_traffic_health = object_traffic_health;
        self
    }

    pub(crate) fn with_test_object_retention_admission(mut self, admission: Arc<AdaptiveAdmission>) -> Self {
        self.object_retention_admission = Some(admission);
        self
    }

    pub(crate) fn with_test_runtime_config_interfaces(
        mut self,
        server_config: Arc<dyn ServerConfigInterface>,
        storage_class: Arc<dyn StorageClassInterface>,
    ) -> Self {
        self.server_config = server_config;
        self.storage_class = storage_class;
        self
    }

    pub(crate) fn with_test_notify_interface(mut self, notify: Arc<dyn NotifyInterface>) -> Self {
        self.notify = notify;
        self
    }

    pub(crate) fn with_test_notification_system_interface(
        mut self,
        notification_system: Arc<dyn NotificationSystemInterface>,
    ) -> Self {
        self.notification_system = notification_system;
        self
    }

    pub(crate) fn with_empty_action_credentials(mut self) -> Self {
        struct EmptyActionCredentials;
        impl ActionCredentialInterface for EmptyActionCredentials {
            fn get(&self) -> Option<rustfs_credentials::Credentials> {
                None
            }

            fn publish(&self, _credentials: rustfs_credentials::Credentials) -> bool {
                false
            }
        }
        self.action_credentials = Arc::new(EmptyActionCredentials);
        self
    }
}

static APP_CONTEXT_SINGLETON: ArcSwapOption<AppContext> = ArcSwapOption::const_empty();

/// Initialize global application context once and return the canonical instance.
pub fn init_global_app_context(context: AppContext) -> Arc<AppContext> {
    publish_global_app_context(Arc::new(context))
}

/// Publish an already-constructed application context as the process default,
/// first-writer-wins (backlog#1052 S6).
///
/// A per-server startup constructs its own context and installs it into its
/// own [`ServerContextSlot`](super::server_slot::ServerContextSlot); it also
/// calls this so the *first* server's context becomes the ambient default that
/// legacy free-function readers resolve. Later servers publish too, but the
/// initial publication keeps the first — their own slot already carries their
/// context, so their request path stays isolated regardless.
pub fn publish_global_app_context(context: Arc<AppContext>) -> Arc<AppContext> {
    let previous = APP_CONTEXT_SINGLETON.compare_and_swap(&None::<Arc<AppContext>>, Some(Arc::clone(&context)));
    let canonical = previous.clone().unwrap_or(context);
    let _ = set_object_store_resolver(Arc::new(|| APP_CONTEXT_SINGLETON.load_full().map(|ctx| ctx.object_store())));
    canonical
}

/// Atomically replace the process-global application context during a live
/// zero-downtime topology hot-reload.
pub fn replace_global_app_context(context: Arc<AppContext>) -> Option<Arc<AppContext>> {
    let previous = APP_CONTEXT_SINGLETON.swap(Some(context));
    let _ = set_object_store_resolver(Arc::new(|| APP_CONTEXT_SINGLETON.load_full().map(|ctx| ctx.object_store())));
    previous
}

/// Get global application context if it has been initialized.
pub fn get_global_app_context() -> Option<Arc<AppContext>> {
    #[cfg(test)]
    if let Ok(context) = TEST_AMBIENT_APP_CONTEXT.try_with(Arc::clone) {
        return Some(context);
    }
    APP_CONTEXT_SINGLETON.load_full()
}

#[cfg(test)]
tokio::task_local! {
    static TEST_AMBIENT_APP_CONTEXT: Arc<AppContext>;
}

/// Supply an ambient context for a test probe without changing the process global.
#[cfg(test)]
pub(crate) async fn with_test_global_app_context<F: std::future::Future>(context: Arc<AppContext>, operation: F) -> F::Output {
    TEST_AMBIENT_APP_CONTEXT.scope(context, operation).await
}

/// Test-only: initialize IAM around the given store, build a
/// default-interface context, and publish it as the process-global context so
/// usecases constructed via `from_global()` resolve this store
/// (rustfs/backlog#1148 ilm-1).
#[cfg(test)]
pub async fn install_test_app_context(object_store: Arc<ECStore>) {
    let iam = rustfs_iam::init_iam_sys(object_store.clone())
        .await
        .expect("init IAM system for test AppContext");
    let kms = Arc::new(KmsServiceManager::new());
    let context = AppContext::with_default_interfaces(object_store, iam, kms);
    publish_global_app_context(Arc::new(context));
}
