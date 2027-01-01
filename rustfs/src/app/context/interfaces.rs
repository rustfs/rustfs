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

use super::super::storage_api::context::EndpointServerPools;
use super::super::storage_api::context::bucket::metadata_sys::BucketMetadataSys;
use super::super::storage_api::context::runtime::{
    BucketBandwidthMonitor, DailyAllTierStats, DynReplicationPool, ExpiryState, NotificationSys, ReplicationStats,
    ScannerMetricsReport, StorageClassConfig, TierConfigMgr, TransitionState,
};
use crate::config::RustFSBufferConfig;
use async_trait::async_trait;
use rustfs_config::server_config::Config;
use rustfs_credentials::Credentials;
use rustfs_iam::{federation::FederatedIdentityService, oidc::OidcConfigQuery, store::object::ObjectStore, sys::IamSys};
use rustfs_io_metrics::{PerformanceMetrics, internode_metrics::InternodeMetrics};
use rustfs_kms::KmsServiceManager;
use rustfs_lock::LockClient;
use rustfs_notify::{EventArgs, NotificationError};
use rustfs_s3select_api::request::SelectObjectContentInput;
use rustfs_s3select_api::{QueryResult, server::dbms::DatabaseManagerSystem};
use rustfs_targets::{EventName, arn::TargetID};
use rustfs_tls_runtime::{GlobalPublishedOutboundTlsState, TlsGeneration};
use std::{collections::HashMap, sync::Arc, time::SystemTime};
use tokio::sync::RwLock;

/// IAM interface for application-layer use-cases.
pub trait IamInterface: Send + Sync {
    fn handle(&self) -> Arc<IamSys<ObjectStore>>;
    fn is_ready(&self) -> bool;
    fn token_signing_key(&self) -> Option<String> {
        None
    }
}

/// Published federation runtime handles for authentication and OIDC configuration consumers.
pub type FederatedIdentityRuntimeSnapshot = (Arc<FederatedIdentityService>, Arc<dyn OidcConfigQuery>);

pub trait FederatedIdentityInterface: Send + Sync {
    fn runtime_snapshot(&self) -> Option<FederatedIdentityRuntimeSnapshot>;

    fn handle(&self) -> Option<Arc<FederatedIdentityService>> {
        self.runtime_snapshot().map(|(service, _)| service)
    }

    fn oidc_config_query(&self) -> Option<Arc<dyn OidcConfigQuery>> {
        self.runtime_snapshot().map(|(_, oidc_config_query)| oidc_config_query)
    }

    fn publish_runtime(&self, _service: Arc<FederatedIdentityService>, _oidc_config_query: Arc<dyn OidcConfigQuery>) -> bool {
        false
    }
}

/// KMS interface for application-layer use-cases.
pub trait KmsInterface: Send + Sync {
    fn handle(&self) -> Arc<KmsServiceManager>;
}

/// KMS runtime interface for application-layer and admin handler integration.
pub trait KmsRuntimeInterface: Send + Sync {
    fn service_manager(&self) -> Option<Arc<KmsServiceManager>>;
}

/// Outbound TLS runtime interface for client material consumers.
#[async_trait]
pub trait OutboundTlsRuntimeInterface: Send + Sync {
    fn generation(&self) -> TlsGeneration;
    async fn state(&self) -> GlobalPublishedOutboundTlsState;
}

/// Notify interface for application-layer use-cases.
#[async_trait]
pub trait NotifyInterface: Send + Sync {
    async fn notify(&self, args: EventArgs);

    async fn registered_targets(&self) -> Option<Vec<TargetID>> {
        None
    }

    async fn online_targets(&self, _allowed: &std::collections::HashSet<TargetID>) -> Option<Vec<TargetID>> {
        None
    }

    async fn validate_event_specific_rules(
        &self,
        bucket_name: &str,
        region: &str,
        event_rules: &[(Vec<EventName>, String, String, Vec<TargetID>)],
    ) -> Result<(), NotificationError>;
}

/// Notification system handle interface for admin peer orchestration.
pub trait NotificationSystemInterface: Send + Sync {
    fn handle(&self) -> Option<Arc<NotificationSys>>;
}

/// Bucket metadata interface for application-layer use-cases.
pub trait BucketMetadataInterface: Send + Sync {
    fn handle(&self) -> Option<Arc<RwLock<BucketMetadataSys>>>;
}

/// Bucket bandwidth monitor interface for admin metric integration.
pub trait BucketMonitorInterface: Send + Sync {
    fn handle(&self) -> Option<Arc<BucketBandwidthMonitor>>;
}

/// Replication pool interface for admin resync integration.
pub(crate) trait ReplicationPoolInterface: Send + Sync {
    fn handle(&self) -> Option<Arc<DynReplicationPool>>;
}

/// Replication statistics interface for admin metrics integration.
pub(crate) trait ReplicationStatsInterface: Send + Sync {
    fn handle(&self) -> Option<Arc<ReplicationStats>>;
}

/// Boot time interface for admin metric integration.
pub trait BootTimeInterface: Send + Sync {
    fn get(&self) -> Option<SystemTime>;
}

/// Scanner metrics report interface for admin status integration.
#[async_trait]
pub trait ScannerMetricsInterface: Send + Sync {
    async fn report(&self) -> ScannerMetricsReport;
}

/// Endpoints interface for application-layer use-cases.
pub trait EndpointsInterface: Send + Sync {
    fn handle(&self) -> Option<EndpointServerPools>;
}

/// Deployment identity interface for admin topology integration.
pub trait DeploymentIdInterface: Send + Sync {
    fn get(&self) -> Option<String>;
}

/// Runtime port interface for admin topology integration.
pub trait RuntimePortInterface: Send + Sync {
    fn get(&self) -> u16;
}

/// Lock client interface for application-layer use-cases.
pub trait LockClientInterface: Send + Sync {
    fn handle(&self) -> Option<Arc<dyn LockClient>>;
}

/// Lock clients interface for runtime readiness integration.
pub trait LockClientsInterface: Send + Sync {
    fn handle(&self) -> Option<HashMap<String, Arc<dyn LockClient>>>;

    /// Return an immutable snapshot of the clients provided by this interface.
    fn snapshot(&self) -> Option<Arc<HashMap<String, Arc<dyn LockClient>>>> {
        self.handle().map(Arc::new)
    }
}

/// Performance metrics interface for storage runtime integration.
pub trait PerformanceMetricsInterface: Send + Sync {
    fn handle(&self) -> Arc<PerformanceMetrics>;
}

/// Internode metrics interface for RPC runtime integration.
pub trait InternodeMetricsInterface: Send + Sync {
    fn handle(&self) -> Arc<InternodeMetrics>;
}

/// S3 Select database interface for object query execution.
#[async_trait]
pub trait S3SelectDbInterface: Send + Sync {
    async fn get(
        &self,
        input: SelectObjectContentInput,
        enable_debug: bool,
    ) -> QueryResult<Arc<dyn DatabaseManagerSystem + Send + Sync>>;
}

/// Local node name interface for application-layer use-cases.
#[async_trait]
pub trait LocalNodeNameInterface: Send + Sync {
    async fn get(&self) -> String;
}

/// Action credentials interface for admin handler integration.
pub trait ActionCredentialInterface: Send + Sync {
    fn get(&self) -> Option<Credentials>;

    /// Return a shared reference to the current action credentials.
    ///
    /// Implementations backed by a stable `Arc<Credentials>` (such as
    /// [`crate::app::context::ActionCredentialHandle`]) must allocate a new `Arc`
    /// whenever credentials rotate so callers can fast-path unchanged snapshots
    /// via `Arc::ptr_eq` and fall back to constant-time key comparison otherwise.
    fn get_shared(&self) -> Option<Arc<Credentials>> {
        self.get().map(Arc::new)
    }

    /// Publish this context's action credentials (backlog#1052 S3).
    ///
    /// Returns `false` if the process global was already initialized *and*
    /// this handle already held credentials — matching the pre-existing
    /// fail-fast contract of `rustfs_credentials::init_global_action_credentials`,
    /// now scoped to the handle. Single-instance: the first server wins and
    /// subsequent no-op or return false, exactly as before.
    fn publish(&self, credentials: Credentials) -> bool;
}

/// Region interface for application-layer use-cases.
pub trait RegionInterface: Send + Sync {
    fn get(&self) -> Option<rustfs_s3_types::Region>;

    /// Further regions accepted as a bucket `LocationConstraint` besides
    /// [`Self::get`]; none unless the instance was started with a
    /// comma-separated region list.
    fn additional(&self) -> Vec<rustfs_s3_types::Region> {
        Vec::new()
    }
}

/// Tier config interface for application-layer and admin handlers.
pub trait TierConfigInterface: Send + Sync {
    fn handle(&self) -> Arc<RwLock<TierConfigMgr>>;
}

/// Lifecycle expiry state interface for transition cleanup queues.
pub trait ExpiryStateInterface: Send + Sync {
    fn handle(&self) -> Arc<RwLock<ExpiryState>>;
}

/// Lifecycle transition state interface for transition queues and tier stats.
pub trait TransitionStateInterface: Send + Sync {
    fn handle(&self) -> Arc<TransitionState>;
    fn daily_tier_stats(&self) -> DailyAllTierStats;
}

/// Server config interface for application-layer and server modules.
pub trait ServerConfigInterface: Send + Sync {
    fn get(&self) -> Option<Config>;
    fn set(&self, config: Config);
}

/// Storage class config interface for admin runtime config publication.
pub trait StorageClassInterface: Send + Sync {
    fn set(&self, config: StorageClassConfig);
}

/// Buffer profile config interface for application-layer use-cases.
pub trait BufferConfigInterface: Send + Sync {
    fn get(&self) -> RustFSBufferConfig;
}
