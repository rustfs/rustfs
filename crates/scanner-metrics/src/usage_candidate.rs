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

//! Normal returns from usage-candidate construction, not scan starts, durable
//! publication, quota authority or background convergence. The first existing
//! check that returns no candidate determines the outcome. Nested validation
//! and flattening do not create additional observations.

use serde::{Deserialize, Serialize};

counter_dimension! {
    /// The authoritative-candidate or non-authoritative view builder.
    #[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum ScannerUsageCandidateKind {
        Completed => "completed",
        Observational => "observational",
    }
}

impl ScannerUsageCandidateKind {
    pub(crate) const fn index(self) -> usize {
        self as usize
    }
}

counter_dimension! {
    /// A constructed candidate, or the first check that returned no candidate.
    #[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum ScannerUsageCandidateOutcome {
        Accepted => "accepted",
        InventoryIncomplete => "inventory_incomplete",
        PublishGate => "publish_gate",
        IncompleteSets => "incomplete_sets",
        GenerationMismatch => "generation_mismatch",
        InvalidInventory => "invalid_inventory",
        InvalidRoot => "invalid_root",
        Flatten => "flatten",
        Merge => "merge",
        TierProof => "tier_proof",
        UsageCounters => "usage_counters",
        SetState => "set_state",
        CountOverflow => "count_overflow",
        MissingSource => "missing_source",
        SourceMembership => "source_membership",
        NoUsableSnapshots => "no_usable_snapshots",
        TierGeneration => "tier_generation",
        MissingLastUpdate => "missing_last_update",
        EmptyNamespaceGuard => "empty_namespace_guard",
    }
}

impl ScannerUsageCandidateOutcome {
    pub(crate) const fn index(self) -> usize {
        self as usize
    }
}

/// One process-lifetime terminal-result bucket. The fixed buckets are loaded
/// independently; a report is not an atomic snapshot across concurrent calls.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ScannerUsageCandidateCount {
    pub kind: ScannerUsageCandidateKind,
    pub outcome: ScannerUsageCandidateOutcome,
    pub count: u64,
}

pub(crate) const USAGE_CANDIDATE_COUNTER_SLOTS: usize =
    ScannerUsageCandidateKind::ALL.len() * ScannerUsageCandidateOutcome::ALL.len();
