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

use crate::{MetricName, subsystems};

metric_descriptors! {
    subsystems::CLUSTER_HEALTH;

    HEALTH_DRIVES_OFFLINE_COUNT_MD = new_gauge_md(
        MetricName::HealthDrivesOfflineCount,
        "Count of offline drives in the cluster",
        &[],
    );

    HEALTH_DRIVES_ONLINE_COUNT_MD = new_gauge_md(
        MetricName::HealthDrivesOnlineCount,
        "Count of online drives in the cluster",
        &[],
    );

    HEALTH_DRIVES_COUNT_MD = new_gauge_md(
        MetricName::HealthDrivesCount,
        "Count of all drives in the cluster",
        &[],
    );
}
