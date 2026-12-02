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

//! Remote tier request, inventory, and rolling transition metrics collectors.

use crate::metrics::report::PrometheusMetric;
use crate::metrics::schema::tier::*;

/// One operation/outcome cell of the tier request counters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TierRequestStats {
    pub operation: &'static str,
    pub outcome: &'static str,
    pub count: u64,
}

/// Cluster-wide stored inventory counters for one configured remote tier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TierInventoryEntry {
    pub tier: String,
    pub tier_type: String,
    pub total_bytes: u64,
    pub objects_count: u64,
    pub versions_count: u64,
}

/// Node-local rolling 24-hour transition counters for one configured remote tier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TierTransitionLast24hEntry {
    pub tier: String,
    pub tier_type: String,
    pub total_bytes: u64,
    pub objects_count: u64,
}

/// Snapshot of configured remote-tier inventory and rolling 24-hour transition activity.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TierUsageSnapshot {
    /// Whether the persisted usage snapshot carries per-tier accounting.
    ///
    /// When `false` (`not-accounted` or `unavailable`), per-tier inventory
    /// gauges are omitted so callers never mistake an unaccounted tier for an
    /// empty tier.
    pub inventory_accounted: bool,
    pub inventory: Vec<TierInventoryEntry>,
    pub transitions_last24h: Vec<TierTransitionLast24hEntry>,
}

/// Split the fixed operation/outcome cells over the success and failure
/// counters.
///
/// The success counter carries no outcome label: `success` is the only outcome
/// it can report, and repeating it would make the two counters look like they
/// share a label set they do not.
pub fn collect_tier_request_metrics(stats: &[TierRequestStats]) -> Vec<PrometheusMetric> {
    stats
        .iter()
        .map(|stat| {
            if stat.outcome == "success" {
                PrometheusMetric::from_descriptor(&TIER_REQUESTS_SUCCESS_MD, stat.count as f64)
                    .with_label(OPERATION_LABEL, stat.operation)
            } else {
                PrometheusMetric::from_descriptor(&TIER_REQUESTS_FAILURE_MD, stat.count as f64)
                    .with_label(OPERATION_LABEL, stat.operation)
                    .with_label(OUTCOME_LABEL, stat.outcome)
            }
        })
        .collect()
}

/// Collect configured remote-tier inventory and node-local rolling 24-hour
/// transition gauges.
///
/// Inventory gauges are emitted only when `snapshot.inventory_accounted` is
/// `true`; an unaccounted or unavailable usage snapshot emits
/// `rustfs_tier_inventory_accounted = 0` and omits per-tier inventory series
/// rather than fabricating zeros.
pub fn collect_tier_usage_metrics(snapshot: &TierUsageSnapshot) -> Vec<PrometheusMetric> {
    let inventory_len = if snapshot.inventory_accounted {
        snapshot.inventory.len() * 3
    } else {
        0
    };
    let mut metrics = Vec::with_capacity(1 + inventory_len + snapshot.transitions_last24h.len() * 2);

    metrics.push(PrometheusMetric::from_descriptor(
        &TIER_INVENTORY_ACCOUNTED_MD,
        if snapshot.inventory_accounted { 1.0 } else { 0.0 },
    ));

    if snapshot.inventory_accounted {
        for entry in &snapshot.inventory {
            metrics.push(
                PrometheusMetric::from_descriptor(&TIER_INVENTORY_BYTES_MD, entry.total_bytes as f64)
                    .with_label(TIER_LABEL, entry.tier.clone())
                    .with_label(TIER_TYPE_LABEL, entry.tier_type.clone()),
            );
            metrics.push(
                PrometheusMetric::from_descriptor(&TIER_INVENTORY_OBJECTS_COUNT_MD, entry.objects_count as f64)
                    .with_label(TIER_LABEL, entry.tier.clone())
                    .with_label(TIER_TYPE_LABEL, entry.tier_type.clone()),
            );
            metrics.push(
                PrometheusMetric::from_descriptor(&TIER_INVENTORY_VERSIONS_COUNT_MD, entry.versions_count as f64)
                    .with_label(TIER_LABEL, entry.tier.clone())
                    .with_label(TIER_TYPE_LABEL, entry.tier_type.clone()),
            );
        }
    }

    for entry in &snapshot.transitions_last24h {
        metrics.push(
            PrometheusMetric::from_descriptor(&TIER_TRANSITIONS_LAST24H_BYTES_MD, entry.total_bytes as f64)
                .with_label(TIER_LABEL, entry.tier.clone())
                .with_label(TIER_TYPE_LABEL, entry.tier_type.clone()),
        );
        metrics.push(
            PrometheusMetric::from_descriptor(&TIER_TRANSITIONS_LAST24H_OBJECTS_COUNT_MD, entry.objects_count as f64)
                .with_label(TIER_LABEL, entry.tier.clone())
                .with_label(TIER_TYPE_LABEL, entry.tier_type.clone()),
        );
    }

    metrics
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stats() -> Vec<TierRequestStats> {
        vec![
            TierRequestStats {
                operation: "put",
                outcome: "success",
                count: 7,
            },
            TierRequestStats {
                operation: "put",
                outcome: "timeout",
                count: 2,
            },
        ]
    }

    #[test]
    fn success_and_failure_land_on_their_own_counters() {
        let metrics = collect_tier_request_metrics(&stats());

        let success = metrics
            .iter()
            .find(|metric| metric.name == TIER_REQUESTS_SUCCESS_MD.get_full_metric_name())
            .expect("a success cell must produce the success counter");
        assert_eq!(success.value, 7.0);
        assert!(
            success.labels.iter().all(|(name, _)| *name != OUTCOME_LABEL),
            "the success counter must not carry an outcome label"
        );

        let failure = metrics
            .iter()
            .find(|metric| metric.name == TIER_REQUESTS_FAILURE_MD.get_full_metric_name())
            .expect("a non-success cell must produce the failure counter");
        assert_eq!(failure.value, 2.0);
        assert!(
            failure
                .labels
                .iter()
                .any(|(name, value)| *name == OUTCOME_LABEL && value.as_ref() == "timeout"),
            "the failure counter must keep the outcome that produced it"
        );
    }

    #[test]
    fn tier_usage_metrics_emit_all_six_gauges_when_inventory_is_accounted() {
        let snapshot = TierUsageSnapshot {
            inventory_accounted: true,
            inventory: vec![TierInventoryEntry {
                tier: "COLD".to_string(),
                tier_type: "s3".to_string(),
                total_bytes: 4096,
                objects_count: 12,
                versions_count: 15,
            }],
            transitions_last24h: vec![TierTransitionLast24hEntry {
                tier: "COLD".to_string(),
                tier_type: "s3".to_string(),
                total_bytes: 1024,
                objects_count: 3,
            }],
        };

        let metrics = collect_tier_usage_metrics(&snapshot);
        assert_eq!(metrics.len(), 6);
        assert!(
            metrics
                .iter()
                .all(|metric| metric.metric_type == crate::metrics::schema::MetricType::Gauge),
            "tier usage metrics must be gauges"
        );

        let accounted = metrics
            .iter()
            .find(|metric| metric.name == "rustfs_tier_inventory_accounted")
            .expect("accounted status gauge must be emitted");
        assert_eq!(accounted.value, 1.0);
        assert!(accounted.labels.is_empty(), "accounted gauge is snapshot-level without tier label");

        for (name, expected) in [
            ("rustfs_tier_inventory_bytes", 4096.0),
            ("rustfs_tier_inventory_objects_count", 12.0),
            ("rustfs_tier_inventory_versions_count", 15.0),
            ("rustfs_tier_transitions_last24h_bytes", 1024.0),
            ("rustfs_tier_transitions_last24h_objects_count", 3.0),
        ] {
            let metric = metrics
                .iter()
                .find(|m| m.name == name)
                .unwrap_or_else(|| panic!("expected metric {name} to be emitted"));
            assert_eq!(metric.value, expected, "unexpected value for {name}");
            assert!(
                metric.labels.iter().any(|(k, v)| *k == TIER_LABEL && v.as_ref() == "COLD"),
                "{name} must carry tier label"
            );
            assert!(
                metric.labels.iter().any(|(k, v)| *k == TIER_TYPE_LABEL && v.as_ref() == "s3"),
                "{name} must carry tier_type label"
            );
        }
    }

    #[test]
    fn tier_usage_metrics_omit_inventory_gauges_when_unaccounted() {
        let snapshot = TierUsageSnapshot {
            inventory_accounted: false,
            inventory: vec![TierInventoryEntry {
                tier: "COLD".to_string(),
                tier_type: "s3".to_string(),
                total_bytes: 4096,
                objects_count: 12,
                versions_count: 15,
            }],
            transitions_last24h: vec![TierTransitionLast24hEntry {
                tier: "COLD".to_string(),
                tier_type: "s3".to_string(),
                total_bytes: 512,
                objects_count: 2,
            }],
        };

        let metrics = collect_tier_usage_metrics(&snapshot);

        let accounted = metrics
            .iter()
            .find(|metric| metric.name == "rustfs_tier_inventory_accounted")
            .expect("accounted status gauge must be emitted when unaccounted");
        assert_eq!(accounted.value, 0.0);

        for forbidden in [
            "rustfs_tier_inventory_bytes",
            "rustfs_tier_inventory_objects_count",
            "rustfs_tier_inventory_versions_count",
        ] {
            assert!(
                metrics.iter().all(|metric| metric.name != forbidden),
                "{forbidden} must not be emitted when inventory_accounted is false"
            );
        }

        assert!(
            metrics
                .iter()
                .any(|metric| metric.name == "rustfs_tier_transitions_last24h_bytes" && metric.value == 512.0),
            "node-local 24h transition bytes must remain populated when inventory is unaccounted"
        );
        assert!(
            metrics
                .iter()
                .any(|metric| metric.name == "rustfs_tier_transitions_last24h_objects_count" && metric.value == 2.0),
            "node-local 24h transition object count must remain populated when inventory is unaccounted"
        );
    }
}
