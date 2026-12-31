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

use crate::node_identity::SERVER_LABEL;
use crate::{MetricName, subsystems};

metric_descriptors! {
    subsystems::SYSTEM_MEMORY;

    /// Total memory available on the node
    MEM_TOTAL_MD = new_gauge_md(
        MetricName::MemTotal,
        "Total memory on the node",
        &[SERVER_LABEL],
    );

    /// Memory currently in use on the node
    MEM_USED_MD = new_gauge_md(
        MetricName::MemUsed,
        "Used memory on the node",
        &[SERVER_LABEL],
    );

    /// Percentage of total memory currently in use
    MEM_USED_PERC_MD = new_gauge_md(
        MetricName::MemUsedPerc,
        "Used memory percentage on the node",
        &[SERVER_LABEL],
    );

    /// Memory not currently in use and available for allocation
    MEM_FREE_MD = new_gauge_md(
        MetricName::MemFree,
        "Free memory on the node",
        &[SERVER_LABEL],
    );

    /// Memory used for file buffers by the kernel
    MEM_BUFFERS_MD = new_gauge_md(
        MetricName::MemBuffers,
        "Buffers memory on the node",
        &[SERVER_LABEL],
    );

    /// Memory used for caching file data by the kernel
    MEM_CACHE_MD = new_gauge_md(
        MetricName::MemCache,
        "Cache memory on the node",
        &[SERVER_LABEL],
    );

    /// Memory shared between multiple processes
    MEM_SHARED_MD = new_gauge_md(
        MetricName::MemShared,
        "Shared memory on the node",
        &[SERVER_LABEL],
    );

    /// Estimate of memory available for new applications without swapping
    MEM_AVAILABLE_MD = new_gauge_md(
        MetricName::MemAvailable,
        "Available memory on the node",
        &[SERVER_LABEL],
    );
}
