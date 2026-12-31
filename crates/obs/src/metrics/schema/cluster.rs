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

use crate::subsystems;

metric_descriptors! {
    subsystems::CLUSTER_BASE_PATH;

    /// Total raw storage capacity across all disks in bytes
    CLUSTER_CAPACITY_RAW_TOTAL_BYTES_MD = new_gauge_md(
        "capacity_raw_total_bytes",
        "Total raw storage capacity in bytes across all disks",
        &[],
    );

    /// Total usable storage capacity in bytes (accounting for erasure coding)
    CLUSTER_CAPACITY_USABLE_TOTAL_BYTES_MD = new_gauge_md(
        "capacity_usable_total_bytes",
        "Total usable storage capacity in bytes (accounting for erasure coding)",
        &[],
    );

    /// Total used usable storage capacity in bytes
    CLUSTER_CAPACITY_USED_BYTES_MD = new_gauge_md(
        "capacity_used_bytes",
        "Total used usable storage capacity in bytes (matches usable total and free capacity)",
        &[],
    );

    /// Total usable free storage capacity in bytes
    CLUSTER_CAPACITY_FREE_BYTES_MD = new_gauge_md(
        "capacity_free_bytes",
        "Total usable free storage capacity in bytes (matches usable total and used capacity)",
        &[],
    );

    /// Number of drives whose capacity is served from a stale snapshot.
    CLUSTER_CAPACITY_STALE_DRIVES_MD = new_gauge_md(
        "capacity_stale_drives",
        "Count of drives whose capacity metrics are served from stale snapshots",
        &[],
    );

    /// Number of drives with no capacity observation available.
    CLUSTER_CAPACITY_MISSING_DRIVES_MD = new_gauge_md(
        "capacity_missing_drives",
        "Count of drives with missing capacity observations",
        &[],
    );

    /// Total number of objects in the cluster
    CLUSTER_OBJECTS_TOTAL_MD = new_gauge_md(
        "objects_total",
        "Total number of objects in the cluster",
        &[],
    );

    /// Total number of buckets in the cluster
    CLUSTER_BUCKETS_TOTAL_MD = new_gauge_md(
        "buckets_total",
        "Total number of buckets in the cluster",
        &[],
    );
}
