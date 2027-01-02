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

// Keep one lazy static per descriptor. A subsystem is shared only by the
// declarations in its block, and each row chooses its own metric constructor.
macro_rules! metric_descriptors {
    ($subsystem:expr, $labels:expr, by_server: $server_labels:expr; $(
        $id:ident, $server_id:ident = $constructor:ident(
            $name:path => $server_name:literal, $help:literal $(,)?
        );
    )+) => {
        metric_descriptors! {
            $subsystem;
            $(
                $id = $constructor($name, $help, $labels);
                $server_id = $constructor($server_name, concat!($help, " by server"), $server_labels);
            )+
        }
    };
    ($subsystem:expr, $labels:expr; $(
        $(#[$attr:meta])*
        $id:ident = $constructor:ident($name:expr, $help:expr $(,)?);
    )+) => {
        metric_descriptors! {
            $subsystem;
            $(
                $(#[$attr])*
                $id = $constructor($name, $help, $labels);
            )+
        }
    };
    ($subsystem:expr; $(
        $(#[$attr:meta])*
        $id:ident = $constructor:ident($name:expr, $help:expr, $labels:expr $(,)?);
    )+) => {
        $(
            $(#[$attr])*
            pub static $id: std::sync::LazyLock<$crate::MetricDescriptor> =
                std::sync::LazyLock::new(|| $crate::$constructor($name, $help, $labels, $subsystem));
        )+
    };
}

pub mod audit;
pub mod bucket;
pub mod bucket_replication;
pub mod cluster;
pub mod cluster_config;
pub mod cluster_erasure_set;
pub mod cluster_health;
pub mod cluster_iam;
pub mod cluster_notification;
pub mod cluster_usage;
pub mod compression;
pub mod entry;
pub mod ilm;
pub mod node_bucket;
pub mod node_disk;
pub mod notification_target;
pub mod on_demand_migration;
pub mod process_resource;
pub mod replication;
pub(crate) mod request;
pub mod scanner;
pub mod system_cpu;
pub mod system_drive;
pub mod system_gpu;
pub mod system_memory;
pub mod system_network;
pub mod system_network_host;
pub mod system_process;
pub mod tier;

pub use entry::descriptor::MetricDescriptor;
pub use entry::metric_name::MetricName;
pub use entry::metric_type::MetricType;
pub use entry::namespace::MetricNamespace;
pub use entry::subsystem::MetricSubsystem;
pub use entry::subsystem::subsystems;
pub use entry::{new_counter_md, new_gauge_md, new_histogram_md};
