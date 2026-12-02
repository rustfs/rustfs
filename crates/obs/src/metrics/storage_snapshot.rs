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

//! Current storage snapshots, without cumulative SDK retention of removed series.

use super::report::{PrometheusMetric, counter_value_from_f64};
use super::schema::MetricType;
use opentelemetry::{KeyValue, metrics::Meter};
use std::borrow::Cow;
use std::collections::{HashMap, hash_map::Entry};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub(crate) const COLLECTION_SCOPE: &str = "collection_scope";
pub(crate) const OBSERVER: &str = "observer";
pub(crate) const LAST_SUCCESS: &str = "rustfs_storage_snapshot_last_success_timestamp_seconds";
pub(crate) const MAX_AGE: &str = "rustfs_storage_snapshot_max_age_seconds";

#[derive(Debug, thiserror::Error)]
pub(crate) enum SnapshotError {
    #[error("storage snapshots only support finite gauges and nonnegative counters")]
    InvalidValue,
    #[error("storage snapshot metric changed its instrument type")]
    ChangedType,
}

#[derive(Clone)]
struct Point {
    value: f64,
    counter: Option<u64>,
    attributes: Vec<KeyValue>,
}

struct Series {
    metric_type: MetricType,
    help: Cow<'static, str>,
    points: Vec<Point>,
}

#[derive(Default)]
struct Snapshot {
    series: HashMap<Cow<'static, str>, Series>,
    collected_at: Option<Instant>,
    timestamp_seconds: f64,
    remaining_age: Duration,
}

/// One collector owns each instance. Export callbacks only read its published memory.
pub(crate) struct StorageSnapshotMetrics {
    meter: Meter,
    snapshot: Arc<RwLock<Snapshot>>,
    instruments: HashMap<String, MetricType>,
    labels: Vec<KeyValue>,
    max_age: Duration,
}

impl StorageSnapshotMetrics {
    pub(crate) fn new(meter: Meter, scope: &'static str, observer: String, max_age: Duration) -> Self {
        let labels = vec![
            KeyValue::new(COLLECTION_SCOPE, scope),
            KeyValue::new(OBSERVER, Arc::<str>::from(observer)),
        ];
        Self::new_with_labels(meter, labels, max_age, true)
    }

    /// Creates an unscoped snapshot for dynamic metric series whose membership
    /// must match the latest authoritative collection.
    pub(crate) fn new_unscoped(meter: Meter, max_age: Duration) -> Self {
        Self::new_with_labels(meter, Vec::new(), max_age, false)
    }

    fn new_with_labels(meter: Meter, labels: Vec<KeyValue>, max_age: Duration, publish_freshness: bool) -> Self {
        let snapshot = Arc::new(RwLock::new(Snapshot::default()));
        if publish_freshness {
            let weak = Arc::downgrade(&snapshot);
            let timestamp_labels = labels.clone();
            meter
                .f64_observable_gauge(LAST_SUCCESS)
                .with_description("Unix timestamp of the last successful storage snapshot collection")
                .with_callback(move |observer| {
                    let Some(snapshot) = weak.upgrade() else { return };
                    let Ok(snapshot) = snapshot.read() else { return };
                    if snapshot.collected_at.is_some() {
                        observer.observe(snapshot.timestamp_seconds, &timestamp_labels);
                    }
                })
                .build();
            let weak = Arc::downgrade(&snapshot);
            let age_labels = labels.clone();
            meter
                .f64_observable_gauge(MAX_AGE)
                .with_description("Validity budget in seconds remaining after storage snapshot collection completed")
                .with_callback(move |observer| {
                    let Some(snapshot) = weak.upgrade() else { return };
                    let Ok(snapshot) = snapshot.read() else { return };
                    if snapshot.collected_at.is_some() {
                        observer.observe(snapshot.remaining_age.as_secs_f64(), &age_labels);
                    }
                })
                .build();
        }
        Self {
            meter,
            snapshot,
            instruments: HashMap::new(),
            labels,
            max_age,
        }
    }

    pub(crate) fn collection_deadline(&self, started: Instant) -> Option<tokio::time::Instant> {
        started.checked_add(self.max_age).map(tokio::time::Instant::from_std)
    }

    pub(crate) fn collection_expired(&self, started: Instant) -> bool {
        started.elapsed() >= self.max_age
    }

    #[cfg(test)]
    fn replace(&mut self, metrics: Vec<PrometheusMetric>) -> Result<(), SnapshotError> {
        self.replace_collected(metrics, Instant::now())
    }

    pub(crate) fn replace_collected(
        &mut self,
        metrics: Vec<PrometheusMetric>,
        collection_started: Instant,
    ) -> Result<(), SnapshotError> {
        let mut series: HashMap<_, Series> = HashMap::new();
        for metric in metrics {
            let counter = match metric.metric_type {
                MetricType::Gauge if metric.value.is_finite() => None,
                MetricType::Counter => Some(counter_value_from_f64(metric.value).ok_or(SnapshotError::InvalidValue)?),
                _ => return Err(SnapshotError::InvalidValue),
            };
            let group = match series.entry(metric.name) {
                Entry::Occupied(entry) if entry.get().metric_type == metric.metric_type => entry.into_mut(),
                Entry::Occupied(_) => return Err(SnapshotError::ChangedType),
                Entry::Vacant(entry) => {
                    if self
                        .instruments
                        .get(entry.key().as_ref())
                        .is_some_and(|kind| *kind != metric.metric_type)
                    {
                        return Err(SnapshotError::ChangedType);
                    }
                    entry.insert(Series {
                        metric_type: metric.metric_type,
                        help: metric.help,
                        points: Vec::new(),
                    })
                }
            };

            let mut attributes = Vec::with_capacity(self.labels.len() + metric.labels.len());
            attributes.extend_from_slice(&self.labels);
            attributes.extend(metric.labels.into_iter().map(|(key, value)| KeyValue::new(key, value)));
            group.points.push(Point {
                value: metric.value,
                counter,
                attributes,
            });
        }

        // No SDK registration or published state changes until the batch is valid.
        for (name, group) in &series {
            if !self.instruments.contains_key(name.as_ref()) {
                self.register(name, group.metric_type, &group.help)?;
                self.instruments.insert(name.to_string(), group.metric_type);
            }
        }
        let timestamp_seconds = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs_f64();
        let retired = {
            let mut snapshot = self.snapshot.write().unwrap_or_else(|poisoned| poisoned.into_inner());
            std::mem::replace(
                &mut *snapshot,
                Snapshot {
                    series,
                    collected_at: Some(collection_started),
                    timestamp_seconds,
                    // The timestamp withdraws cached fields from the previous
                    // snapshot. A slow collection consumes its validity budget.
                    remaining_age: self.max_age.saturating_sub(collection_started.elapsed()),
                },
            )
        };
        // Destroying a high-cardinality snapshot must not block export readers.
        drop(retired);
        Ok(())
    }

    fn register(&self, name: &str, kind: MetricType, description: &str) -> Result<(), SnapshotError> {
        let weak = Arc::downgrade(&self.snapshot);
        let name_owned = name.to_string();
        let max_age = self.max_age;
        match kind {
            MetricType::Counter => {
                self.meter
                    .u64_observable_counter(name.to_string())
                    .with_description(description.to_string())
                    .with_callback(move |observer| {
                        let Some(snapshot) = weak.upgrade() else { return };
                        let Ok(snapshot) = snapshot.read() else { return };
                        if snapshot.collected_at.is_none_or(|when| when.elapsed() > max_age) {
                            return;
                        }
                        if let Some(group) = snapshot.series.get(name_owned.as_str()) {
                            for point in &group.points {
                                if let Some(value) = point.counter {
                                    observer.observe(value, &point.attributes);
                                }
                            }
                        }
                    })
                    .build();
            }
            MetricType::Gauge => {
                self.meter
                    .f64_observable_gauge(name.to_string())
                    .with_description(description.to_string())
                    .with_callback(move |observer| {
                        let Some(snapshot) = weak.upgrade() else { return };
                        let Ok(snapshot) = snapshot.read() else { return };
                        if snapshot.collected_at.is_none_or(|when| when.elapsed() > max_age) {
                            return;
                        }
                        if let Some(group) = snapshot.series.get(name_owned.as_str()) {
                            for point in &group.points {
                                observer.observe(point.value, &point.attributes);
                            }
                        }
                    })
                    .build();
            }
            MetricType::Histogram => return Err(SnapshotError::InvalidValue),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::error::OTelSdkResult;
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
    use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
    use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};
    use std::sync::Mutex;

    #[derive(Clone, Debug)]
    struct ExportedPoint {
        scope: String,
        name: String,
        value: f64,
        attributes: Vec<KeyValue>,
    }

    #[derive(Clone, Debug, Default)]
    struct Exporter(Arc<Mutex<Vec<ExportedPoint>>>);

    impl PushMetricExporter for Exporter {
        async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
            let mut exported = self.0.lock().unwrap();
            exported.clear();
            for scope in metrics.scope_metrics() {
                let scope_name = scope.scope().name().to_string();
                for metric in scope.metrics() {
                    match metric.data() {
                        AggregatedMetrics::F64(MetricData::Gauge(gauge)) => {
                            for point in gauge.data_points() {
                                exported.push(ExportedPoint {
                                    scope: scope_name.clone(),
                                    name: metric.name().to_string(),
                                    value: point.value(),
                                    attributes: point.attributes().cloned().collect(),
                                });
                            }
                        }
                        AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                            assert!(sum.is_monotonic());
                            for point in sum.data_points() {
                                exported.push(ExportedPoint {
                                    scope: scope_name.clone(),
                                    name: metric.name().to_string(),
                                    value: point.value() as f64,
                                    attributes: point.attributes().cloned().collect(),
                                });
                            }
                        }
                        data => panic!("unexpected storage aggregation: {data:?}"),
                    }
                }
            }
            Ok(())
        }

        fn force_flush(&self) -> OTelSdkResult {
            Ok(())
        }
        fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
            Ok(())
        }
        fn temporality(&self) -> Temporality {
            Temporality::Cumulative
        }
    }

    fn setup() -> (SdkMeterProvider, Exporter, StorageSnapshotMetrics) {
        let exporter = Exporter::default();
        let reader = PeriodicReader::builder(exporter.clone())
            .with_interval(Duration::from_secs(3600))
            .build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let snapshot =
            StorageSnapshotMetrics::new(provider.meter("storage-test"), "local", "node1:9000".into(), Duration::from_secs(30));
        (provider, exporter, snapshot)
    }

    fn setup_unscoped() -> (SdkMeterProvider, Exporter, StorageSnapshotMetrics) {
        let exporter = Exporter::default();
        let reader = PeriodicReader::builder(exporter.clone())
            .with_interval(Duration::from_secs(3600))
            .build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let snapshot = StorageSnapshotMetrics::new_unscoped(provider.meter("service-test"), Duration::from_secs(30));
        (provider, exporter, snapshot)
    }

    fn drive(name: &'static str, kind: MetricType, id: &'static str, value: f64) -> PrometheusMetric {
        PrometheusMetric::new(name, kind, "test", value)
            .with_label("server", "node1:9000")
            .with_label("drive", "/data")
            .with_label("disk_id", id)
    }

    fn flush(provider: &SdkMeterProvider, exporter: &Exporter) -> Vec<ExportedPoint> {
        // The SDK skips export entirely when no callback observed any point.
        exporter.0.lock().unwrap().clear();
        provider.force_flush().unwrap();
        exporter.0.lock().unwrap().clone()
    }

    #[test]
    fn rejected_snapshot_does_not_register_new_metrics_or_replace_active_values() {
        let (provider, exporter, mut snapshot) = setup();
        snapshot
            .replace(vec![drive("test_existing", MetricType::Gauge, "drive-a", 7.0)])
            .expect("publish baseline gauge");

        assert!(matches!(
            snapshot.replace(vec![
                drive("test_new", MetricType::Gauge, "drive-a", 8.0),
                drive("test_existing", MetricType::Counter, "drive-a", 9.0),
            ]),
            Err(SnapshotError::ChangedType)
        ));
        assert!(matches!(
            snapshot.replace(vec![
                drive("test_new", MetricType::Gauge, "drive-a", 8.0),
                drive("test_new", MetricType::Counter, "drive-b", 9.0),
            ]),
            Err(SnapshotError::ChangedType)
        ));
        assert!(matches!(
            snapshot.replace(vec![
                drive("test_new", MetricType::Gauge, "drive-a", 8.0),
                drive("test_bad_counter", MetricType::Counter, "drive-a", -1.0),
            ]),
            Err(SnapshotError::InvalidValue)
        ));
        assert_eq!(snapshot.instruments.len(), 1);
        let points = flush(&provider, &exporter);
        assert!(points.iter().any(|point| point.name == "test_existing" && point.value == 7.0));
        assert!(
            !points
                .iter()
                .any(|point| point.name == "test_new" || point.name == "test_bad_counter")
        );

        snapshot
            .replace(vec![drive("test_new", MetricType::Counter, "drive-a", 9.0)])
            .expect("rejecting a gauge does not reserve its instrument type");
        assert!(
            flush(&provider, &exporter)
                .iter()
                .any(|point| point.name == "test_new" && point.value == 9.0)
        );
        provider.shutdown().expect("shutdown test provider");
    }

    #[test]
    fn actual_sdk_drops_removed_gauges_counters_and_replaced_disk_identity() {
        let (provider, exporter, mut snapshot) = setup();
        snapshot
            .replace(vec![
                drive("test_info", MetricType::Gauge, "old", 1.0),
                drive("test_calls", MetricType::Counter, "old", 7.0),
            ])
            .unwrap();
        let first = flush(&provider, &exporter);
        assert!(first.iter().any(|point| point.name == "test_calls" && point.value == 7.0));
        snapshot
            .replace(vec![drive("test_info", MetricType::Gauge, "new", 1.0)])
            .unwrap();
        let second = flush(&provider, &exporter);
        assert!(!second.iter().any(|point| point.name == "test_calls"));
        let info = second.iter().filter(|point| point.name == "test_info").collect::<Vec<_>>();
        assert_eq!(info.len(), 1);
        assert!(info[0].attributes.contains(&KeyValue::new("disk_id", "new")));
        assert!(info[0].attributes.contains(&KeyValue::new(COLLECTION_SCOPE, "local")));
        assert!(info[0].attributes.contains(&KeyValue::new(OBSERVER, "node1:9000")));
        snapshot.replace(Vec::new()).unwrap();
        assert!(
            flush(&provider, &exporter)
                .iter()
                .all(|point| point.name == LAST_SUCCESS || point.name == MAX_AGE)
        );
        provider.shutdown().unwrap();
    }

    #[test]
    fn actual_sdk_stops_exporting_deleted_bucket_quota_series_after_tombstone() {
        let (provider, exporter, mut snapshot) = setup_unscoped();
        let bucket = "deleted-bucket";
        let quota_metrics = |value| {
            vec![
                PrometheusMetric::from_descriptor(&super::super::schema::node_bucket::BUCKET_QUOTA_BYTES_MD, value)
                    .with_label("bucket", bucket),
                PrometheusMetric::from_descriptor(&super::super::schema::cluster_usage::USAGE_BUCKET_QUOTA_TOTAL_BYTES_MD, value)
                    .with_label("bucket", bucket),
            ]
        };

        snapshot.replace(quota_metrics(1024.0)).unwrap();
        assert_eq!(
            flush(&provider, &exporter)
                .iter()
                .filter(|point| point.value == 1024.0)
                .count(),
            2
        );
        assert!(flush(&provider, &exporter).iter().all(|point| point.scope == "service-test"));

        snapshot.replace(quota_metrics(0.0)).unwrap();
        let tombstones = flush(&provider, &exporter);
        assert_eq!(tombstones.iter().filter(|point| point.value == 0.0).count(), 2);

        snapshot.replace(Vec::new()).unwrap();
        for _ in 0..2 {
            let points = flush(&provider, &exporter);
            assert!(points.is_empty(), "deleted bucket quota points must not remain in cumulative exports");
        }
        provider.shutdown().unwrap();
    }

    #[test]
    fn actual_sdk_preserves_counter_resets_instead_of_accumulating_old_absolute_values() {
        let (provider, exporter, mut snapshot) = setup();
        for value in [7.0, 2.0, 5.0] {
            snapshot
                .replace(vec![drive("test_calls", MetricType::Counter, "disk", value)])
                .unwrap();
            assert_eq!(
                flush(&provider, &exporter)
                    .iter()
                    .find(|point| point.name == "test_calls")
                    .unwrap()
                    .value,
                value
            );
        }
        provider.shutdown().unwrap();
    }

    #[test]
    fn actual_sdk_exports_bucket_size_and_object_count_as_current_gauges() {
        use crate::metrics::collectors::{BucketUsageStats, collect_bucket_usage_metrics};

        let (provider, exporter, mut snapshot) = setup_unscoped();
        let mut buckets = vec![
            BucketUsageStats {
                bucket: "client-a".into(),
                total_bytes: 4096,
                objects_count: 3,
                ..Default::default()
            },
            BucketUsageStats {
                bucket: "client-b".into(),
                total_bytes: 8192,
                objects_count: 7,
                ..Default::default()
            },
            BucketUsageStats {
                bucket: "empty".into(),
                ..Default::default()
            },
        ];

        for expected in [
            vec![("client-a", 4096.0, 3.0), ("client-b", 8192.0, 7.0), ("empty", 0.0, 0.0)],
            vec![("client-a", 1024.0, 1.0), ("empty", 0.0, 0.0)],
        ] {
            let metrics = collect_bucket_usage_metrics(&buckets);
            assert!(
                metrics.iter().all(|metric| metric.metric_type == MetricType::Gauge),
                "bucket inventory values must decrease without counter semantics"
            );
            snapshot.replace(metrics).expect("publish current bucket usage");
            let points = flush(&provider, &exporter);
            for (name, index) in [
                ("rustfs_cluster_usage_buckets_total_bytes", 0),
                ("rustfs_cluster_usage_buckets_objects_count", 1),
            ] {
                let mut actual = points
                    .iter()
                    .filter(|point| point.name == name)
                    .map(|point| {
                        assert_eq!(point.scope, "service-test");
                        assert_eq!(point.attributes.len(), 1, "usage is cluster-wide, not a per-node count");
                        assert_eq!(point.attributes[0].key.as_str(), "bucket");
                        (point.attributes[0].value.to_string(), point.value)
                    })
                    .collect::<Vec<_>>();
                actual.sort_by(|a, b| a.0.cmp(&b.0));
                let values = expected
                    .iter()
                    .map(|(bucket, bytes, objects)| (bucket.to_string(), if index == 0 { *bytes } else { *objects }))
                    .collect::<Vec<_>>();
                assert_eq!(actual, values, "{name} must preserve each bucket's current value");
            }
            buckets.remove(1);
            buckets[0].total_bytes = 1024;
            buckets[0].objects_count = 1;
        }
        provider.shutdown().expect("shut down bucket usage test provider");
    }

    #[test]
    fn actual_sdk_exports_tier_inventory_and_transitions_without_fabricating_zeros() {
        use crate::metrics::collectors::{
            TierInventoryEntry, TierTransitionLast24hEntry, TierUsageSnapshot, collect_tier_usage_metrics,
        };

        let (provider, exporter, mut snapshot) = setup_unscoped();

        let extract_tier_points = |points: &[ExportedPoint], metric_name: &str| {
            let mut entries = points
                .iter()
                .filter(|point| point.name == metric_name)
                .map(|point| {
                    let tier = point
                        .attributes
                        .iter()
                        .find(|attr| attr.key.as_str() == "tier")
                        .expect("tier metric must carry tier attribute")
                        .value
                        .to_string();
                    let tier_type = point
                        .attributes
                        .iter()
                        .find(|attr| attr.key.as_str() == "tier_type")
                        .expect("tier metric must carry tier_type attribute")
                        .value
                        .to_string();
                    (tier, tier_type, point.value)
                })
                .collect::<Vec<_>>();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            entries
        };

        // 1. Accounted snapshot with two configured remote tiers.
        let initial = TierUsageSnapshot {
            inventory_accounted: true,
            inventory: vec![
                TierInventoryEntry {
                    tier: "ARCHIVE".into(),
                    tier_type: "s3".into(),
                    total_bytes: 8192,
                    objects_count: 4,
                    versions_count: 6,
                },
                TierInventoryEntry {
                    tier: "COLD".into(),
                    tier_type: "rustfs".into(),
                    total_bytes: 4096,
                    objects_count: 2,
                    versions_count: 3,
                },
            ],
            transitions_last24h: vec![
                TierTransitionLast24hEntry {
                    tier: "ARCHIVE".into(),
                    tier_type: "s3".into(),
                    total_bytes: 2048,
                    objects_count: 1,
                },
                TierTransitionLast24hEntry {
                    tier: "COLD".into(),
                    tier_type: "rustfs".into(),
                    total_bytes: 0,
                    objects_count: 0,
                },
            ],
        };
        snapshot
            .replace(collect_tier_usage_metrics(&initial))
            .expect("publish initial tier snapshot");
        let points = flush(&provider, &exporter);
        assert_eq!(
            points
                .iter()
                .find(|point| point.name == "rustfs_tier_inventory_accounted")
                .expect("accounted gauge must be exported")
                .value,
            1.0
        );
        assert_eq!(
            extract_tier_points(&points, "rustfs_tier_inventory_bytes"),
            vec![
                ("ARCHIVE".into(), "s3".into(), 8192.0),
                ("COLD".into(), "rustfs".into(), 4096.0),
            ]
        );
        assert_eq!(
            extract_tier_points(&points, "rustfs_tier_inventory_objects_count"),
            vec![("ARCHIVE".into(), "s3".into(), 4.0), ("COLD".into(), "rustfs".into(), 2.0),]
        );
        assert_eq!(
            extract_tier_points(&points, "rustfs_tier_inventory_versions_count"),
            vec![("ARCHIVE".into(), "s3".into(), 6.0), ("COLD".into(), "rustfs".into(), 3.0),]
        );
        assert_eq!(
            extract_tier_points(&points, "rustfs_tier_transitions_last24h_bytes"),
            vec![("ARCHIVE".into(), "s3".into(), 2048.0), ("COLD".into(), "rustfs".into(), 0.0),]
        );
        assert_eq!(
            extract_tier_points(&points, "rustfs_tier_transitions_last24h_objects_count"),
            vec![("ARCHIVE".into(), "s3".into(), 1.0), ("COLD".into(), "rustfs".into(), 0.0),]
        );

        // 2. Removing COLD and decreasing ARCHIVE inventory stops exporting COLD immediately.
        let decreased = TierUsageSnapshot {
            inventory_accounted: true,
            inventory: vec![TierInventoryEntry {
                tier: "ARCHIVE".into(),
                tier_type: "s3".into(),
                total_bytes: 1024,
                objects_count: 1,
                versions_count: 1,
            }],
            transitions_last24h: vec![TierTransitionLast24hEntry {
                tier: "ARCHIVE".into(),
                tier_type: "s3".into(),
                total_bytes: 1024,
                objects_count: 1,
            }],
        };
        snapshot
            .replace(collect_tier_usage_metrics(&decreased))
            .expect("publish decreased tier snapshot");
        let points = flush(&provider, &exporter);
        assert_eq!(
            extract_tier_points(&points, "rustfs_tier_inventory_bytes"),
            vec![("ARCHIVE".into(), "s3".into(), 1024.0)]
        );
        assert_eq!(
            extract_tier_points(&points, "rustfs_tier_transitions_last24h_bytes"),
            vec![("ARCHIVE".into(), "s3".into(), 1024.0)]
        );

        // 3. Becoming unaccounted flips accounted to 0 and withdraws inventory gauges without emitting zeros.
        let unaccounted = TierUsageSnapshot {
            inventory_accounted: false,
            inventory: Vec::new(),
            transitions_last24h: vec![TierTransitionLast24hEntry {
                tier: "ARCHIVE".into(),
                tier_type: "s3".into(),
                total_bytes: 512,
                objects_count: 1,
            }],
        };
        snapshot
            .replace(collect_tier_usage_metrics(&unaccounted))
            .expect("publish unaccounted tier snapshot");
        let points = flush(&provider, &exporter);
        assert_eq!(
            points
                .iter()
                .find(|point| point.name == "rustfs_tier_inventory_accounted")
                .expect("accounted gauge must stay exported with value 0")
                .value,
            0.0
        );
        for metric_name in [
            "rustfs_tier_inventory_bytes",
            "rustfs_tier_inventory_objects_count",
            "rustfs_tier_inventory_versions_count",
        ] {
            assert!(
                extract_tier_points(&points, metric_name).is_empty(),
                "{metric_name} must be withdrawn when inventory is unaccounted"
            );
        }
        assert_eq!(
            extract_tier_points(&points, "rustfs_tier_transitions_last24h_bytes"),
            vec![("ARCHIVE".into(), "s3".into(), 512.0)]
        );

        // 4. Removing the last configured tier withdraws all tier gauges cleanly.
        snapshot
            .replace(Vec::new())
            .expect("clear tier snapshot when no remote tiers remain");
        assert!(flush(&provider, &exporter).is_empty());

        provider.shutdown().expect("shut down tier usage test provider");
    }

    #[test]
    fn failed_or_stalled_collection_cannot_refresh_last_success_or_export_old_points() {
        let (provider, exporter, mut snapshot) = setup();
        snapshot
            .replace(vec![drive("test_health", MetricType::Gauge, "disk", 1.0)])
            .unwrap();
        let first = flush(&provider, &exporter);
        let timestamp = first.iter().find(|point| point.name == LAST_SUCCESS).unwrap().value;
        assert!(
            snapshot
                .replace(vec![drive("test_health", MetricType::Gauge, "disk", f64::NAN)])
                .is_err()
        );
        assert!(
            snapshot
                .replace(vec![drive("test_health", MetricType::Counter, "disk", 3.0)])
                .is_err()
        );
        assert!(
            snapshot
                .replace(vec![
                    drive("new_name", MetricType::Gauge, "disk", 1.0),
                    drive("new_name", MetricType::Counter, "disk", 1.0),
                ])
                .is_err()
        );
        let second = flush(&provider, &exporter);
        assert_eq!(second.iter().find(|point| point.name == LAST_SUCCESS).unwrap().value, timestamp);
        assert!(second.iter().any(|point| point.name == "test_health" && point.value == 1.0));
        snapshot.snapshot.write().unwrap().collected_at = Some(Instant::now() - Duration::from_secs(31));
        let expired = flush(&provider, &exporter);
        assert!(!expired.iter().any(|point| point.name == "test_health"));
        assert_eq!(expired.iter().find(|point| point.name == LAST_SUCCESS).unwrap().value, timestamp);
        drop(snapshot);
        assert!(flush(&provider, &exporter).is_empty());
        provider.shutdown().unwrap();
    }

    #[test]
    fn queued_storage_observation_keeps_its_original_validity_budget() {
        let (provider, _, snapshot) = setup();
        assert!(!snapshot.collection_expired(Instant::now()));
        let expired = Instant::now()
            .checked_sub(snapshot.max_age)
            .expect("clock supports snapshot age");
        assert!(snapshot.collection_expired(expired));
        provider.shutdown().expect("shutdown test provider");
    }

    #[test]
    fn a_slow_successful_collection_cannot_publish_an_already_expired_observation() {
        let (provider, exporter, mut snapshot) = setup();
        snapshot
            .replace_collected(
                vec![drive("test_health", MetricType::Gauge, "disk", 1.0)],
                Instant::now() - Duration::from_secs(31),
            )
            .expect("publish a completed but slow snapshot");
        let points = flush(&provider, &exporter);
        assert!(!points.iter().any(|point| point.name == "test_health"));
        assert_eq!(
            points
                .iter()
                .find(|point| point.name == MAX_AGE)
                .expect("validity budget")
                .value,
            0.0
        );
        provider.shutdown().expect("shutdown test provider");
    }
}
