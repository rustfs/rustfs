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

use crate::MetricSubsystem;
use crate::node_identity::SERVER_LABEL;

metric_descriptors! {
    MetricSubsystem::new("/process");

    /// CPU usage of the RustFS process as a percentage
    PROCESS_CPU_PERCENT_MD = new_gauge_md(
        "cpu_percent",
        "CPU usage of the RustFS process as a percentage",
        &[SERVER_LABEL],
    );

    /// Resident memory usage of the RustFS process in bytes
    PROCESS_MEMORY_BYTES_MD = new_gauge_md(
        "memory_bytes",
        "Resident memory usage of the RustFS process in bytes",
        &[SERVER_LABEL],
    );

    /// Uptime of the RustFS process in seconds
    PROCESS_UPTIME_SECONDS_MD = new_gauge_md(
        "uptime_seconds",
        "Uptime of the RustFS process in seconds",
        &[SERVER_LABEL],
    );
}
