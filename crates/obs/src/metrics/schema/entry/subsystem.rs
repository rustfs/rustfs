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

use crate::entry::path_utils::format_path_to_metric_name;
use std::borrow::Cow;

/// The metrics subsystem is a subgroup of metrics within a namespace
/// The metrics subsystem, which represents a subgroup of metrics within a namespace
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum MetricSubsystem {
    // API related subsystems
    ApiRequests,

    // bucket related subsystems
    BucketApi,
    BucketReplication,

    // system related subsystems
    SystemNetworkInternode,
    SystemNetworkHost,
    SystemDrive,
    SystemMemory,
    SystemCpu,
    SystemProcess,

    SystemGpu,
    // debug related subsystems
    DebugGo,

    // cluster related subsystems
    ClusterHealth,
    ClusterUsageObjects,
    ClusterUsageBuckets,
    ClusterErasureSet,
    ClusterIam,
    ClusterConfig,

    // other service related subsystems
    Ilm,
    Tier,
    Audit,
    Replication,
    Notification,
    Scanner,
    Compression,
    OnDemandMigration,

    // Custom paths
    Custom(String),
}

impl MetricSubsystem {
    /// Gets the original path string
    pub fn path(&self) -> &str {
        match self {
            // api related subsystems
            Self::ApiRequests => "/api/requests",

            // bucket related subsystems
            Self::BucketApi => "/bucket/api",
            Self::BucketReplication => "/bucket/replication",

            // system related subsystems
            Self::SystemNetworkInternode => "/system/network/internode",
            Self::SystemNetworkHost => "/system/network/host",
            Self::SystemDrive => "/system/drive",
            Self::SystemMemory => "/system/memory",
            Self::SystemCpu => "/system/cpu",
            Self::SystemProcess => "/system/process",

            // debug related subsystems
            Self::SystemGpu => "/system/gpu",
            Self::DebugGo => "/debug/go",

            // cluster related subsystems
            Self::ClusterHealth => "/cluster/health",
            Self::ClusterUsageObjects => "/cluster/usage/objects",
            Self::ClusterUsageBuckets => "/cluster/usage/buckets",
            Self::ClusterErasureSet => "/cluster/erasure-set",
            Self::ClusterIam => "/cluster/iam",
            Self::ClusterConfig => "/cluster/config",

            // other service related subsystems
            Self::Ilm => "/ilm",
            Self::Tier => "/tier",
            Self::Audit => "/audit",
            Self::Replication => "/replication",
            Self::Notification => "/notification",
            Self::Scanner => "/scanner",
            Self::Compression => "/compression",
            Self::OnDemandMigration => "/on-demand-migration",

            // Custom paths
            Self::Custom(path) => path,
        }
    }

    /// Get the formatted metric name format string
    pub fn as_str(&self) -> String {
        self.as_metric_str().into_owned()
    }

    pub(crate) fn as_metric_str(&self) -> Cow<'_, str> {
        match self {
            Self::ApiRequests => Cow::Borrowed("api_requests"),
            Self::BucketApi => Cow::Borrowed("bucket_api"),
            Self::BucketReplication => Cow::Borrowed("bucket_replication"),
            Self::SystemNetworkInternode => Cow::Borrowed("system_network_internode"),
            Self::SystemNetworkHost => Cow::Borrowed("system_network_host"),
            Self::SystemDrive => Cow::Borrowed("system_drive"),
            Self::SystemMemory => Cow::Borrowed("system_memory"),
            Self::SystemCpu => Cow::Borrowed("system_cpu"),
            Self::SystemProcess => Cow::Borrowed("system_process"),
            Self::SystemGpu => Cow::Borrowed("system_gpu"),
            Self::DebugGo => Cow::Borrowed("debug_go"),
            Self::ClusterHealth => Cow::Borrowed("cluster_health"),
            Self::ClusterUsageObjects => Cow::Borrowed("cluster_usage_objects"),
            Self::ClusterUsageBuckets => Cow::Borrowed("cluster_usage_buckets"),
            Self::ClusterErasureSet => Cow::Borrowed("cluster_erasure_set"),
            Self::ClusterIam => Cow::Borrowed("cluster_iam"),
            Self::ClusterConfig => Cow::Borrowed("cluster_config"),
            Self::Ilm => Cow::Borrowed("ilm"),
            Self::Tier => Cow::Borrowed("tier"),
            Self::Audit => Cow::Borrowed("audit"),
            Self::Replication => Cow::Borrowed("replication"),
            Self::Notification => Cow::Borrowed("notification"),
            Self::Scanner => Cow::Borrowed("scanner"),
            Self::Compression => Cow::Borrowed("compression"),
            Self::OnDemandMigration => Cow::Borrowed("on_demand_migration"),
            Self::Custom(path) => Cow::Owned(format_path_to_metric_name(path)),
        }
    }

    /// Create a subsystem enumeration from a path string
    pub fn from_path(path: &str) -> Self {
        match path {
            // API-related subsystems
            "/api/requests" => Self::ApiRequests,

            // Bucket-related subsystems
            "/bucket/api" => Self::BucketApi,
            "/bucket/replication" => Self::BucketReplication,

            // System-related subsystems
            "/system/network/internode" => Self::SystemNetworkInternode,
            "/system/network/host" => Self::SystemNetworkHost,
            "/system/drive" => Self::SystemDrive,
            "/system/memory" => Self::SystemMemory,
            "/system/cpu" => Self::SystemCpu,
            "/system/process" => Self::SystemProcess,

            "/system/gpu" => Self::SystemGpu,
            // Debug related subsystems
            "/debug/go" => Self::DebugGo,

            // Cluster-related subsystems
            "/cluster/health" => Self::ClusterHealth,
            "/cluster/usage/objects" => Self::ClusterUsageObjects,
            "/cluster/usage/buckets" => Self::ClusterUsageBuckets,
            "/cluster/erasure-set" => Self::ClusterErasureSet,
            "/cluster/iam" => Self::ClusterIam,
            "/cluster/config" => Self::ClusterConfig,

            // Other service-related subsystems
            "/ilm" => Self::Ilm,
            "/tier" => Self::Tier,
            "/audit" => Self::Audit,
            "/replication" => Self::Replication,
            "/notification" => Self::Notification,
            "/scanner" => Self::Scanner,
            "/compression" => Self::Compression,
            "/on-demand-migration" => Self::OnDemandMigration,

            // Treat other paths as custom subsystems
            _ => Self::Custom(path.to_string()),
        }
    }

    /// A convenient way to create custom subsystems directly
    pub fn new(path: impl Into<String>) -> Self {
        Self::Custom(path.into())
    }
}

/// Implementations that facilitate conversion to and from strings
impl From<&str> for MetricSubsystem {
    fn from(s: &str) -> Self {
        Self::from_path(s)
    }
}

impl From<String> for MetricSubsystem {
    fn from(s: String) -> Self {
        Self::from_path(&s)
    }
}

impl std::fmt::Display for MetricSubsystem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.path())
    }
}

pub mod subsystems {
    use super::MetricSubsystem;

    // cluster base path constant
    pub const CLUSTER_BASE_PATH: &str = "/cluster";

    // Quick access to constants for each subsystem
    pub const API_REQUESTS: MetricSubsystem = MetricSubsystem::ApiRequests;
    pub const BUCKET_API: MetricSubsystem = MetricSubsystem::BucketApi;
    pub const BUCKET_REPLICATION: MetricSubsystem = MetricSubsystem::BucketReplication;
    pub const SYSTEM_GPU: MetricSubsystem = MetricSubsystem::SystemGpu;
    pub const SYSTEM_NETWORK_INTERNODE: MetricSubsystem = MetricSubsystem::SystemNetworkInternode;
    pub const SYSTEM_NETWORK_HOST: MetricSubsystem = MetricSubsystem::SystemNetworkHost;
    pub const SYSTEM_DRIVE: MetricSubsystem = MetricSubsystem::SystemDrive;
    pub const SYSTEM_MEMORY: MetricSubsystem = MetricSubsystem::SystemMemory;
    pub const SYSTEM_CPU: MetricSubsystem = MetricSubsystem::SystemCpu;
    pub const SYSTEM_PROCESS: MetricSubsystem = MetricSubsystem::SystemProcess;
    pub const DEBUG_GO: MetricSubsystem = MetricSubsystem::DebugGo;
    pub const CLUSTER_HEALTH: MetricSubsystem = MetricSubsystem::ClusterHealth;
    pub const CLUSTER_USAGE_OBJECTS: MetricSubsystem = MetricSubsystem::ClusterUsageObjects;
    pub const CLUSTER_USAGE_BUCKETS: MetricSubsystem = MetricSubsystem::ClusterUsageBuckets;
    pub const CLUSTER_ERASURE_SET: MetricSubsystem = MetricSubsystem::ClusterErasureSet;
    pub const CLUSTER_IAM: MetricSubsystem = MetricSubsystem::ClusterIam;
    pub const CLUSTER_CONFIG: MetricSubsystem = MetricSubsystem::ClusterConfig;
    pub const ILM: MetricSubsystem = MetricSubsystem::Ilm;
    pub const TIER: MetricSubsystem = MetricSubsystem::Tier;
    pub const AUDIT: MetricSubsystem = MetricSubsystem::Audit;
    pub const REPLICATION: MetricSubsystem = MetricSubsystem::Replication;
    pub const NOTIFICATION: MetricSubsystem = MetricSubsystem::Notification;
    pub const SCANNER: MetricSubsystem = MetricSubsystem::Scanner;
    pub const COMPRESSION: MetricSubsystem = MetricSubsystem::Compression;
    pub const ON_DEMAND_MIGRATION: MetricSubsystem = MetricSubsystem::OnDemandMigration;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MetricDescriptor, MetricName, MetricNamespace, MetricType};

    #[test]
    fn test_metric_subsystem_formatting() {
        assert_eq!(MetricSubsystem::ApiRequests.as_str(), "api_requests");
        assert_eq!(MetricSubsystem::SystemNetworkInternode.as_str(), "system_network_internode");
        assert_eq!(MetricSubsystem::SystemNetworkHost.as_str(), "system_network_host");
        assert_eq!(MetricSubsystem::BucketApi.as_str(), "bucket_api");
        assert_eq!(MetricSubsystem::ClusterHealth.as_str(), "cluster_health");
        assert_eq!(MetricSubsystem::OnDemandMigration.as_str(), "on_demand_migration");
        assert_eq!(MetricSubsystem::from_path("/on-demand-migration"), MetricSubsystem::OnDemandMigration);

        // Test custom paths
        let custom = MetricSubsystem::new("/custom/path-test");
        assert_eq!(custom.as_str(), "custom_path_test");
    }

    #[test]
    fn test_metric_descriptor_name_generation() {
        let md = MetricDescriptor::new(
            MetricName::ApiRequestsTotal,
            MetricType::Counter,
            "Test help".to_string(),
            vec!["label1".to_string(), "label2".to_string()],
            MetricNamespace::RustFS,
            MetricSubsystem::ApiRequests,
        );

        assert_eq!(md.get_full_metric_name(), "rustfs_api_requests_total");

        let custom_md = MetricDescriptor::new(
            MetricName::Custom("test_metric".to_string()),
            MetricType::Gauge,
            "Test help".to_string(),
            vec!["label1".to_string()],
            MetricNamespace::RustFS,
            MetricSubsystem::new("/custom/path-with-dash"),
        );

        assert_eq!(custom_md.get_full_metric_name(), "rustfs_custom_path_with_dash_test_metric");
    }
}
