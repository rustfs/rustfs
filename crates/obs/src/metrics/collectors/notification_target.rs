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

use crate::metrics::report::PrometheusMetric;
use crate::metrics::schema::notification_target::{
    NOTIFICATION_TARGET_FAILED_MESSAGES_BY_SERVER_MD, NOTIFICATION_TARGET_FAILED_MESSAGES_MD,
    NOTIFICATION_TARGET_FAILED_STORE_LENGTH_BY_SERVER_MD, NOTIFICATION_TARGET_FAILED_STORE_LENGTH_MD,
    NOTIFICATION_TARGET_QUEUE_LENGTH_BY_SERVER_MD, NOTIFICATION_TARGET_QUEUE_LENGTH_MD,
    NOTIFICATION_TARGET_TOTAL_MESSAGES_BY_SERVER_MD, NOTIFICATION_TARGET_TOTAL_MESSAGES_MD, SERVER, TARGET_ID, TARGET_TYPE,
};

#[derive(Debug, Clone, Default)]
pub struct NotificationTargetStats {
    pub failed_messages: u64,
    pub failed_store_length: u64,
    pub queue_length: u64,
    pub target_id: String,
    pub target_type: String,
    pub total_messages: u64,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct NotificationTargetRuntimeStats {
    pub(crate) server: String,
    pub(crate) target: NotificationTargetStats,
}

impl NotificationTargetStats {
    fn append_metrics(&self, metrics: &mut Vec<PrometheusMetric>, server: Option<&str>) {
        for (value, aggregate, by_server) in [
            (
                self.failed_messages,
                &NOTIFICATION_TARGET_FAILED_MESSAGES_MD,
                &NOTIFICATION_TARGET_FAILED_MESSAGES_BY_SERVER_MD,
            ),
            (
                self.failed_store_length,
                &NOTIFICATION_TARGET_FAILED_STORE_LENGTH_MD,
                &NOTIFICATION_TARGET_FAILED_STORE_LENGTH_BY_SERVER_MD,
            ),
            (
                self.queue_length,
                &NOTIFICATION_TARGET_QUEUE_LENGTH_MD,
                &NOTIFICATION_TARGET_QUEUE_LENGTH_BY_SERVER_MD,
            ),
            (
                self.total_messages,
                &NOTIFICATION_TARGET_TOTAL_MESSAGES_MD,
                &NOTIFICATION_TARGET_TOTAL_MESSAGES_BY_SERVER_MD,
            ),
        ] {
            let metric = match server {
                Some(server) => {
                    PrometheusMetric::from_descriptor(by_server, value as f64).with_label_owned(SERVER, server.to_owned())
                }
                None => PrometheusMetric::from_descriptor(aggregate, value as f64),
            };
            metrics.push(
                metric
                    .with_label_owned(TARGET_ID, self.target_id.clone())
                    .with_label_owned(TARGET_TYPE, self.target_type.clone()),
            );
        }
    }
}

pub fn collect_notification_target_metrics(stats: &[NotificationTargetStats]) -> Vec<PrometheusMetric> {
    let mut metrics = Vec::with_capacity(stats.len() * 8);
    for stat in stats {
        stat.append_metrics(&mut metrics, None);
    }
    metrics
}

pub(crate) fn collect_notification_target_runtime_metrics(stats: &[NotificationTargetRuntimeStats]) -> Vec<PrometheusMetric> {
    let mut metrics = Vec::with_capacity(stats.len() * 8);
    for stat in stats {
        stat.target.append_metrics(&mut metrics, None);
    }
    for stat in stats {
        stat.target.append_metrics(&mut metrics, Some(&stat.server));
    }
    metrics
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::schema::MetricType;

    #[test]
    fn test_collect_notification_target_metrics() {
        let stats = [NotificationTargetStats {
            failed_messages: 2,
            failed_store_length: 3,
            queue_length: 4,
            target_id: "primary:webhook".to_string(),
            target_type: "webhook".to_string(),
            total_messages: 42,
        }];

        let metrics = collect_notification_target_runtime_metrics(&[NotificationTargetRuntimeStats {
            server: "node1:9000".to_string(),
            target: stats[0].clone(),
        }]);

        assert_eq!(metrics.len(), 8);
        assert!(metrics.iter().any(|metric| {
            metric.value == 3.0
                && metric.name == NOTIFICATION_TARGET_FAILED_STORE_LENGTH_MD.get_full_metric_name()
                && metric
                    .labels
                    .iter()
                    .any(|(key, value)| *key == TARGET_ID && value == "primary:webhook")
        }));
        assert!(metrics.iter().any(|metric| {
            metric.value == 42.0
                && metric
                    .labels
                    .iter()
                    .any(|(key, value)| *key == TARGET_ID && value == "primary:webhook")
                && metric
                    .labels
                    .iter()
                    .any(|(key, value)| *key == TARGET_TYPE && value == "webhook")
        }));
        assert!(metrics.iter().any(|metric| {
            metric.value == 4.0
                && metric.name == NOTIFICATION_TARGET_QUEUE_LENGTH_BY_SERVER_MD.get_full_metric_name()
                && metric
                    .labels
                    .iter()
                    .any(|(key, value)| *key == SERVER && value == "node1:9000")
                && metric
                    .labels
                    .iter()
                    .any(|(key, value)| *key == TARGET_ID && value == "primary:webhook")
                && metric
                    .labels
                    .iter()
                    .any(|(key, value)| *key == TARGET_TYPE && value == "webhook")
        }));
    }

    #[test]
    fn notification_target_totals_are_exported_as_gauges() {
        assert_eq!(NOTIFICATION_TARGET_FAILED_MESSAGES_MD.metric_type, MetricType::Gauge);
        assert_eq!(NOTIFICATION_TARGET_FAILED_STORE_LENGTH_MD.metric_type, MetricType::Gauge);
        assert_eq!(NOTIFICATION_TARGET_QUEUE_LENGTH_MD.metric_type, MetricType::Gauge);
        assert_eq!(NOTIFICATION_TARGET_TOTAL_MESSAGES_MD.metric_type, MetricType::Gauge);
    }

    #[test]
    fn notification_target_stats_struct_literal_keeps_legacy_fields() {
        let stats = vec![NotificationTargetStats {
            failed_messages: 2,
            failed_store_length: 3,
            queue_length: 4,
            target_id: "primary:webhook".to_string(),
            target_type: "webhook".to_string(),
            total_messages: 42,
        }];

        assert_eq!(collect_notification_target_metrics(&stats).len(), 4);
    }
}
