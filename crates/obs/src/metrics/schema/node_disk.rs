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

const SERVER_LABEL: &str = "server";
const DRIVE_LABEL: &str = "drive";

metric_descriptors! {
    MetricSubsystem::new("/node");

    /// Total disk capacity in bytes
    NODE_DISK_TOTAL_BYTES_MD = new_gauge_md(
        "disk_total_bytes",
        "Total disk capacity in bytes",
        &[SERVER_LABEL, DRIVE_LABEL],
    );

    /// Used disk space in bytes
    NODE_DISK_USED_BYTES_MD = new_gauge_md(
        "disk_used_bytes",
        "Used disk space in bytes",
        &[SERVER_LABEL, DRIVE_LABEL],
    );

    /// Free disk space in bytes
    NODE_DISK_FREE_BYTES_MD = new_gauge_md(
        "disk_free_bytes",
        "Free disk space in bytes",
        &[SERVER_LABEL, DRIVE_LABEL],
    );
}
