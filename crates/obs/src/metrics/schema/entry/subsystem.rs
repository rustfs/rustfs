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

macro_rules! metric_subsystems {
    ($($variant:ident, $constant:ident, $path:literal, $name:literal;)+) => {
        /// A group of metrics within a namespace.
        #[derive(Debug, Clone, PartialEq, Eq, Hash)]
        pub enum MetricSubsystem {
            $($variant,)+
            Custom(String),
        }

        impl MetricSubsystem {
            /// Gets the original path string
            pub fn path(&self) -> &str {
                match self {
                    $(Self::$variant => $path,)+
                    Self::Custom(path) => path,
                }
            }

            pub(crate) fn as_metric_str(&self) -> Cow<'_, str> {
                match self {
                    $(Self::$variant => Cow::Borrowed($name),)+
                    Self::Custom(path) => Cow::Owned(format_path_to_metric_name(path)),
                }
            }

            /// Create a subsystem enumeration from a path string
            pub fn from_path(path: &str) -> Self {
                match path {
                    $($path => Self::$variant,)+
                    _ => Self::Custom(path.to_string()),
                }
            }
        }

        pub mod subsystems {
            use super::MetricSubsystem;

            pub const CLUSTER_BASE_PATH: &str = "/cluster";
            $(pub const $constant: MetricSubsystem = MetricSubsystem::$variant;)+
        }
    };
}

metric_subsystems! {
    ApiRequests, API_REQUESTS, "/api/requests", "api_requests";

    BucketApi, BUCKET_API, "/bucket/api", "bucket_api";
    BucketReplication, BUCKET_REPLICATION, "/bucket/replication", "bucket_replication";

    SystemNetworkInternode, SYSTEM_NETWORK_INTERNODE, "/system/network/internode", "system_network_internode";
    SystemNetworkHost, SYSTEM_NETWORK_HOST, "/system/network/host", "system_network_host";
    SystemDrive, SYSTEM_DRIVE, "/system/drive", "system_drive";
    SystemMemory, SYSTEM_MEMORY, "/system/memory", "system_memory";
    SystemCpu, SYSTEM_CPU, "/system/cpu", "system_cpu";
    SystemProcess, SYSTEM_PROCESS, "/system/process", "system_process";
    SystemGpu, SYSTEM_GPU, "/system/gpu", "system_gpu";

    DebugGo, DEBUG_GO, "/debug/go", "debug_go";

    ClusterHealth, CLUSTER_HEALTH, "/cluster/health", "cluster_health";
    ClusterUsageObjects, CLUSTER_USAGE_OBJECTS, "/cluster/usage/objects", "cluster_usage_objects";
    ClusterUsageBuckets, CLUSTER_USAGE_BUCKETS, "/cluster/usage/buckets", "cluster_usage_buckets";
    ClusterErasureSet, CLUSTER_ERASURE_SET, "/cluster/erasure-set", "cluster_erasure_set";
    ClusterIam, CLUSTER_IAM, "/cluster/iam", "cluster_iam";
    ClusterConfig, CLUSTER_CONFIG, "/cluster/config", "cluster_config";

    Ilm, ILM, "/ilm", "ilm";
    Tier, TIER, "/tier", "tier";
    Audit, AUDIT, "/audit", "audit";
    Replication, REPLICATION, "/replication", "replication";
    Notification, NOTIFICATION, "/notification", "notification";
    Scanner, SCANNER, "/scanner", "scanner";
    Compression, COMPRESSION, "/compression", "compression";
    OnDemandMigration, ON_DEMAND_MIGRATION, "/on-demand-migration", "on_demand_migration";
}

impl MetricSubsystem {
    /// Get the formatted metric name format string
    pub fn as_str(&self) -> String {
        self.as_metric_str().into_owned()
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
