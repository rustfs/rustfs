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

//! Remote tier metric descriptors.
//!
//! Request counters (`rustfs_tier_requests_*`) keep a closed label set fixed by
//! the operation and outcome enums so request hot paths never depend on tier
//! names, endpoints, or object keys.
//!
//! Inventory and rolling 24-hour transition gauges are published from periodic
//! snapshots and carry configured remote tier identity (`tier`, `tier_type`),
//! never endpoints, credentials, or object keys.

use crate::{MetricDescriptor, MetricName, new_counter_md, new_gauge_md, subsystems};
use std::sync::LazyLock;

pub const OPERATION_LABEL: &str = "operation";
pub const OUTCOME_LABEL: &str = "outcome";
pub const TIER_LABEL: &str = "tier";
pub const TIER_TYPE_LABEL: &str = "tier_type";

pub static TIER_REQUESTS_SUCCESS_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_counter_md(
        MetricName::TierRequestsSuccess,
        "Remote tier requests the backend acknowledged, by operation",
        &[OPERATION_LABEL],
        subsystems::TIER,
    )
});

pub static TIER_REQUESTS_FAILURE_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_counter_md(
        MetricName::TierRequestsFailure,
        "Remote tier requests that did not complete, by operation and outcome",
        &[OPERATION_LABEL, OUTCOME_LABEL],
        subsystems::TIER,
    )
});

pub static TIER_INVENTORY_BYTES_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_gauge_md(
        MetricName::TierInventoryBytes,
        "Cluster-wide logical bytes currently stored in a configured remote tier from the scanner usage snapshot",
        &[TIER_LABEL, TIER_TYPE_LABEL],
        subsystems::TIER,
    )
});

pub static TIER_INVENTORY_OBJECTS_COUNT_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_gauge_md(
        MetricName::TierInventoryObjectsCount,
        "Cluster-wide object count currently stored in a configured remote tier from the scanner usage snapshot",
        &[TIER_LABEL, TIER_TYPE_LABEL],
        subsystems::TIER,
    )
});

pub static TIER_INVENTORY_VERSIONS_COUNT_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_gauge_md(
        MetricName::TierInventoryVersionsCount,
        "Cluster-wide object version count currently stored in a configured remote tier from the scanner usage snapshot",
        &[TIER_LABEL, TIER_TYPE_LABEL],
        subsystems::TIER,
    )
});

pub static TIER_INVENTORY_ACCOUNTED_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_gauge_md(
        MetricName::TierInventoryAccounted,
        "Whether the persisted usage snapshot includes per-tier inventory accounting (1 = accounted, 0 = not-accounted or unavailable)",
        &[],
        subsystems::TIER,
    )
});

pub static TIER_TRANSITIONS_LAST24H_BYTES_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_gauge_md(
        MetricName::TierTransitionsLast24hBytes,
        "Node-local logical bytes committed into a configured remote tier during the rolling 24-hour window",
        &[TIER_LABEL, TIER_TYPE_LABEL],
        subsystems::TIER,
    )
});

pub static TIER_TRANSITIONS_LAST24H_OBJECTS_COUNT_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_gauge_md(
        MetricName::TierTransitionsLast24hObjectsCount,
        "Node-local objects committed into a configured remote tier during the rolling 24-hour window",
        &[TIER_LABEL, TIER_TYPE_LABEL],
        subsystems::TIER,
    )
});
