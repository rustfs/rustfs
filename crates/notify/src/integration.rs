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

use crate::notifier::{EventNotifier, TargetList};
use crate::services::NotifyServices;
use crate::{
    Event,
    error::NotificationError,
    lifecycle::{NotificationLifecycleTransition, NotificationRuntimeState},
    pipeline::{LiveEventHead, LiveEventHistory},
    registry::TargetRegistry,
    rule_engine::NotifyRuleEngine,
    rules::BucketNotificationConfig,
};
use hashbrown::HashMap;
use metrics::{counter, gauge};
use rustfs_config::notify::{DEFAULT_NOTIFY_TARGET_STREAM_CONCURRENCY, ENV_NOTIFY_TARGET_STREAM_CONCURRENCY};
use rustfs_config::server_config::{Config, KVS};
use rustfs_s3_types::EventName;
use rustfs_targets::arn::TargetID;
use rustfs_targets::{ReplayWorkerManager, RuntimeTargetHealthSnapshot, SharedTarget};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{RwLock, Semaphore, broadcast};
use tracing::info;

const METRIC_NOTIFICATION_CURRENT_SEND_IN_PROGRESS: &str = "rustfs_notification_current_send_in_progress";
const METRIC_NOTIFICATION_EVENTS_ERRORS_TOTAL: &str = "rustfs_notification_events_errors_total";
const METRIC_NOTIFICATION_EVENTS_SENT_TOTAL: &str = "rustfs_notification_events_sent_total";
const METRIC_NOTIFICATION_EVENTS_SKIPPED_TOTAL: &str = "rustfs_notification_events_skipped_total";
const LOG_COMPONENT_NOTIFY: &str = "notify";
const LOG_SUBSYSTEM_INTEGRATION: &str = "integration";
const EVENT_NOTIFY_SYSTEM_DROP: &str = "notify_system_drop";
const EVENT_NOTIFY_SYSTEM_SHUTDOWN_METRIC: &str = "notify_system_shutdown_metric";
const EVENT_NOTIFY_SYSTEM_STATUS_SNAPSHOT: &str = "notify_system_status_snapshot";

#[derive(Clone)]
pub struct LiveEventBatch {
    pub events: Vec<Arc<Event>>,
    pub next_sequence: u64,
    pub truncated: bool,
    /// Set when the consumer's cursor is older than the oldest event still
    /// retained in the ring buffer, or when the cursor belongs to a restarted
    /// history (incarnation change or cursor ahead of the head). Consumers must
    /// treat a `gap` as lost events (e.g. trigger a full re-sync/alert) instead
    /// of assuming the batch is contiguous with their cursor.
    pub gap: bool,
    /// Per-process incarnation of the history this batch came from. Consumers
    /// echo the last observed value on the next request so a restarted producer
    /// is detectable even when its new head has passed the old cursor.
    pub incarnation_id: String,
}

/// Optional listener filter pushed to a peer so it can skip retained events
/// before serializing and returning a batch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LiveEventFilter {
    pub bucket: Option<String>,
    pub prefix: Option<String>,
    pub suffix: Option<String>,
    pub event_mask: u128,
}

impl LiveEventFilter {
    pub fn is_empty(&self) -> bool {
        self.bucket.is_none() && self.prefix.is_none() && self.suffix.is_none() && self.event_mask == 0
    }

    pub fn matches(&self, event: &Event) -> bool {
        Self::matches_parts(
            self.bucket.as_deref(),
            self.prefix.as_deref(),
            self.suffix.as_deref(),
            self.event_mask,
            event,
        )
    }

    /// Shared matcher for local and peer live-event filtering.
    pub fn matches_parts(
        bucket: Option<&str>,
        prefix: Option<&str>,
        suffix: Option<&str>,
        event_mask: u128,
        event: &Event,
    ) -> bool {
        if let Some(bucket) = bucket
            && event.s3.bucket.name != bucket
        {
            return false;
        }
        if event_mask != 0 && event.event_name.mask() & event_mask == 0 {
            return false;
        }
        let object_key = urlencoding::decode(&event.s3.object.key)
            .map(|decoded| decoded.into_owned())
            .unwrap_or_else(|_| event.s3.object.key.clone());
        if let Some(prefix) = prefix
            && !object_key.starts_with(prefix)
        {
            return false;
        }
        if let Some(suffix) = suffix
            && !object_key.ends_with(suffix)
        {
            return false;
        }
        true
    }
}

/// Notify the system of monitoring indicators
pub struct NotificationMetrics {
    /// The number of events currently being processed
    processing_events: AtomicUsize,
    /// Number of events that have been successfully processed
    processed_events: AtomicUsize,
    /// Number of events that failed to handle
    failed_events: AtomicUsize,
    /// Number of dispatch attempts skipped before delivery
    skipped_events: AtomicUsize,
    /// System startup time
    start_time: Instant,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NotificationMetricSnapshot {
    pub current_send_in_progress: u64,
    pub events_errors_total: u64,
    pub events_sent_total: u64,
    pub events_skipped_total: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NotificationTargetMetricSnapshot {
    pub failed_messages: u64,
    pub failed_store_length: u64,
    pub queue_length: u64,
    pub target_id: String,
    pub target_type: String,
    pub total_messages: u64,
}

impl Default for NotificationMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl NotificationMetrics {
    pub fn new() -> Self {
        NotificationMetrics {
            processing_events: AtomicUsize::new(0),
            processed_events: AtomicUsize::new(0),
            failed_events: AtomicUsize::new(0),
            skipped_events: AtomicUsize::new(0),
            start_time: Instant::now(),
        }
    }

    fn decrement_processing_saturating(&self) {
        let _ = self
            .processing_events
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| current.checked_sub(1));
    }

    // Provide public methods to increase count
    pub fn increment_processing(&self) {
        self.processing_events.fetch_add(1, Ordering::Relaxed);
    }

    pub fn increment_processed(&self) {
        self.decrement_processing_saturating();
        self.processed_events.fetch_add(1, Ordering::Relaxed);
    }

    pub fn decrement_processing(&self) {
        self.decrement_processing_saturating();
    }

    pub fn increment_failed(&self) {
        self.decrement_processing_saturating();
        self.failed_events.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a permanent replay failure whose entry remains queued for a later retry. The
    /// event stays counted as processing until it is delivered or dropped, so a later recovery
    /// must not decrement another in-flight event's processing slot.
    pub fn record_retained_failure(&self) {
        self.failed_events.fetch_add(1, Ordering::Relaxed);
    }

    pub fn increment_skipped(&self) {
        self.skipped_events.fetch_add(1, Ordering::Relaxed);
    }

    // Provide public methods to get count
    pub fn processing_count(&self) -> usize {
        self.processing_events.load(Ordering::Relaxed)
    }

    pub fn processed_count(&self) -> usize {
        self.processed_events.load(Ordering::Relaxed)
    }

    pub fn failed_count(&self) -> usize {
        self.failed_events.load(Ordering::Relaxed)
    }

    pub fn skipped_count(&self) -> usize {
        self.skipped_events.load(Ordering::Relaxed)
    }

    pub fn uptime(&self) -> Duration {
        self.start_time.elapsed()
    }

    pub fn snapshot(&self) -> NotificationMetricSnapshot {
        NotificationMetricSnapshot {
            current_send_in_progress: self.processing_count() as u64,
            events_errors_total: self.failed_count() as u64,
            events_sent_total: self.processed_count() as u64,
            events_skipped_total: self.skipped_count() as u64,
        }
    }
}

/// The notification system that integrates all components
pub struct NotificationSystem {
    /// Event dispatcher. Runtime target mutation remains lifecycle-owned.
    pub notifier: Arc<EventNotifier>,
    /// Target factory registry. Creating a target does not publish it.
    pub registry: Arc<TargetRegistry>,
    /// The current cached configuration. Runtime publication must still go
    /// through the lifecycle methods on this type.
    pub config: Arc<RwLock<Config>>,
    services: NotifyServices,
}

impl NotificationSystem {
    /// Creates a new NotificationSystem
    pub fn new(config: Config) -> Self {
        let concurrency_limiter =
            rustfs_utils::get_env_usize(ENV_NOTIFY_TARGET_STREAM_CONCURRENCY, DEFAULT_NOTIFY_TARGET_STREAM_CONCURRENCY);
        let (live_event_sender, _) = broadcast::channel(1024);
        let metrics = Arc::new(NotificationMetrics::new());
        let rule_engine = NotifyRuleEngine::new();
        let notifier = Arc::new(EventNotifier::new(metrics.clone(), rule_engine.clone()));
        let target_list = notifier.target_list();
        let registry = Arc::new(TargetRegistry::new());
        let config = Arc::new(RwLock::new(config));
        let stream_cancellers = Arc::new(RwLock::new(ReplayWorkerManager::new()));
        let concurrency_limiter = Arc::new(Semaphore::new(concurrency_limiter)); // Limit the maximum number of concurrent processing events to 20
        let live_event_history = Arc::new(RwLock::new(LiveEventHistory::default()));
        let services = NotifyServices::new(
            notifier.clone(),
            rule_engine,
            target_list,
            registry.clone(),
            config.clone(),
            stream_cancellers,
            concurrency_limiter,
            metrics,
            live_event_sender,
            live_event_history,
        );

        NotificationSystem {
            notifier,
            registry,
            config,
            services,
        }
    }

    /// Initializes the notification system
    pub async fn init(&self) -> Result<(), NotificationError> {
        self.services.config_manager.init().await
    }

    /// Gets a list of Targets for all currently active (initialized).
    ///
    /// # Return
    /// A Vec containing all active Targets `TargetID`.
    pub async fn get_active_targets(&self) -> Vec<TargetID> {
        self.services.runtime_view.get_active_targets().await
    }

    pub async fn config_snapshot(&self) -> Config {
        self.config.read().await.clone()
    }

    /// Gets a read-only runtime container handle. Public mutation methods on
    /// `TargetList` are intentionally unavailable outside this crate.
    pub async fn get_all_targets(&self) -> Arc<RwLock<TargetList>> {
        self.services.runtime_view.get_all_targets()
    }

    /// Gets all Target values, including both active and inactive Targets.
    ///
    /// # Return
    /// A Vec containing all Targets.
    pub async fn get_target_values(&self) -> Vec<SharedTarget<Event>> {
        self.services.runtime_view.get_target_values().await
    }

    /// Checks if there are active subscribers for the given bucket and event name.
    pub async fn has_subscriber(&self, bucket: &str, event: &EventName) -> bool {
        self.services.bucket_config_manager.has_subscriber(bucket, event).await
    }

    /// Binds server dispatch to the store-owned metadata cache. Local writes,
    /// peer reloads, deletes and periodic metadata refreshes then select rules
    /// from the same snapshot; delayed name-only rule replacements are ignored
    /// and clears only evict compiled snapshots. Missing/unreadable metadata or
    /// a dropped store suppresses external dispatch without falling back to the
    /// standalone rules. Already queued or in-flight deliveries are not recalled.
    pub fn bind_bucket_metadata_source(&self, store: &Arc<crate::NotifyStore>) {
        self.services.bucket_config_manager.bind_bucket_metadata_source(store);
    }

    /// Returns true when at least one in-process consumer is subscribed to live events.
    pub fn has_live_listeners(&self) -> bool {
        self.services.pipeline.has_live_listeners()
    }

    /// Subscribes to the in-process live event stream.
    pub fn subscribe_live_events(&self) -> broadcast::Receiver<Arc<Event>> {
        self.services.pipeline.subscribe_live_events()
    }

    pub async fn recent_live_events_since(
        &self,
        after_sequence: u64,
        limit: usize,
        supports_reset_replay: bool,
        expected_incarnation_id: Option<&str>,
    ) -> LiveEventBatch {
        self.services
            .pipeline
            .recent_live_events_since(after_sequence, limit, supports_reset_replay, expected_incarnation_id)
            .await
    }

    pub async fn recent_live_events_since_filtered(
        &self,
        after_sequence: u64,
        limit: usize,
        supports_reset_replay: bool,
        expected_incarnation_id: Option<&str>,
        filter: Option<&LiveEventFilter>,
    ) -> LiveEventBatch {
        self.services
            .pipeline
            .recent_live_events_since_filtered(after_sequence, limit, supports_reset_replay, expected_incarnation_id, filter)
            .await
    }

    /// Returns the current history head and incarnation without events.
    pub async fn live_event_head(&self) -> LiveEventHead {
        self.services.pipeline.live_event_head().await
    }

    /// Accurately remove a Target and its related resources through TargetID.
    ///
    /// This process includes:
    /// 1. Stop the event stream associated with the Target (if present).
    /// 2. Remove the Target instance from the activity list of Notifier.
    /// 3. Remove the configuration item of the Target from the system configuration.
    ///
    /// # Parameters
    /// * `target_id` - The unique identifier of the Target to be removed.
    ///
    /// # return
    /// If successful, return `Ok(())`.
    pub async fn remove_target(&self, target_id: &TargetID, target_type: &str) -> Result<(), NotificationError> {
        self.services.config_manager.remove_target(target_id, target_type).await
    }

    /// Set or update a Target configuration.
    /// If the configuration is changed, the entire notification system will be automatically reloaded to apply the changes.
    ///
    /// # Arguments
    /// * `target_type` - Target type, such as "notify_webhook" or "notify_mqtt".
    /// * `target_name` - A unique name for a Target, such as "1".
    /// * `kvs` - The full configuration of the Target.
    ///
    /// # Returns
    /// Result<(), NotificationError>
    /// If the target configuration is successfully set, it returns Ok(()).
    /// If the target configuration is invalid, it returns Err(NotificationError::Configuration).
    pub async fn set_target_config(&self, target_type: &str, target_name: &str, kvs: KVS) -> Result<(), NotificationError> {
        self.services
            .config_manager
            .set_target_config(target_type, target_name, kvs)
            .await
    }

    /// Replace a target only if its persisted configuration still matches the validated snapshot.
    pub async fn set_target_config_if_unchanged(
        &self,
        target_type: &str,
        target_name: &str,
        expected: Option<KVS>,
        expected_default: Option<KVS>,
        expected_generation: Option<String>,
        kvs: KVS,
    ) -> Result<(), NotificationError> {
        self.services
            .config_manager
            .set_target_config_if_unchanged(target_type, target_name, expected, expected_default, expected_generation, kvs)
            .await
    }

    /// Removes all notification configurations for a bucket.
    /// If the configuration is successfully removed, the entire notification system will be automatically reloaded.
    ///
    /// # Arguments
    /// * `bucket` - The name of the bucket whose notification configuration is to be removed.
    ///
    pub async fn remove_bucket_notification_config(&self, bucket: &str) {
        self.services
            .bucket_config_manager
            .remove_bucket_notification_config(bucket)
            .await;
    }

    /// Removes a Target configuration.
    /// If the configuration is successfully removed, the entire notification system will be automatically reloaded.
    ///
    /// # Arguments
    /// * `target_type` - Target type, such as "notify_webhook" or "notify_mqtt".
    /// * `target_name` - A unique name for a Target, such as "1".
    ///
    /// # Returns
    /// Result<(), NotificationError>
    ///
    /// If the target configuration is successfully removed, it returns Ok(()).
    /// If the target configuration does not exist, it returns Ok(()) without making any changes.
    pub async fn remove_target_config(&self, target_type: &str, target_name: &str) -> Result<(), NotificationError> {
        self.services
            .config_manager
            .remove_target_config(target_type, target_name)
            .await
    }

    /// Check the same bucket rule authority used when removing a configured notification target.
    pub async fn is_target_bound(&self, id: &TargetID) -> bool {
        self.services.config_manager.is_target_bound(id).await
    }

    /// Reloads the configuration
    pub async fn reload_config(&self, new_config: Config) -> Result<(), NotificationError> {
        self.services.config_manager.reload_config(new_config).await
    }

    /// Synchronously publishes a config generation without changing target mode.
    pub fn publish_config(&self, new_config: Config) -> NotificationLifecycleTransition {
        self.services.config_manager.lifecycle().update_config(new_config)
    }

    /// Reconciles the cached and active configuration with the persisted
    /// server config without changing the target-runtime mode.
    pub async fn reload_persisted_config(&self) -> Result<(), NotificationError> {
        self.services.config_manager.reload_persisted_config().await
    }

    /// Reconciles from an explicitly selected storage context.
    pub async fn reload_persisted_config_from_store(&self, store: Arc<crate::NotifyStore>) -> Result<(), NotificationError> {
        self.services.config_manager.reload_persisted_config_from_store(store).await
    }

    /// Enables or suspends configured notification targets without replacing
    /// the process-wide live-event container.
    pub async fn set_targets_enabled(&self, enabled: bool, config: Option<Config>) -> Result<(), NotificationError> {
        self.publish_targets_enabled(enabled, config).wait().await
    }

    /// Synchronously accepts a target-runtime mode transition. The returned
    /// receipt can be awaited after the caller releases its persistence lock.
    pub fn publish_targets_enabled(&self, enabled: bool, config: Option<Config>) -> NotificationLifecycleTransition {
        self.services.config_manager.lifecycle().set_mode(enabled, config)
    }

    pub fn runtime_lifecycle_state(&self) -> NotificationRuntimeState {
        self.services.config_manager.lifecycle().state()
    }

    /// Returns whether the latest accepted lifecycle generation has been handed
    /// to the runtime. A published generation serves admin operations even when
    /// some targets are quarantined; per-target health is reported by the target
    /// list, and the reconciler must not rebuild a published generation.
    pub fn runtime_lifecycle_is_converged(&self) -> bool {
        self.services.config_manager.lifecycle().is_converged()
    }

    /// Returns whether the last published generation activated every configured
    /// target. Used by the one-shot `initialize` API's strict contract.
    pub fn runtime_lifecycle_all_targets_activated(&self) -> bool {
        self.services.config_manager.lifecycle().all_targets_activated()
    }

    /// Validates a bucket notification configuration against the runtime targets
    /// without publishing it, so callers can reject a request before persisting.
    pub async fn validate_bucket_notification_config(
        &self,
        bucket: &str,
        cfg: &BucketNotificationConfig,
    ) -> Result<(), NotificationError> {
        self.services
            .bucket_config_manager
            .validate_bucket_notification_config(bucket, cfg)
            .await
    }

    /// Loads the bucket notification configuration
    pub async fn load_bucket_notification_config(
        &self,
        bucket: &str,
        cfg: &BucketNotificationConfig,
    ) -> Result<(), NotificationError> {
        self.services
            .bucket_config_manager
            .load_bucket_notification_config(bucket, cfg)
            .await
    }

    /// Sends an event
    pub async fn send_event(&self, event: Arc<Event>) {
        self.services.pipeline.send_event(event).await;
    }

    /// Obtain system status information
    pub fn get_status(&self) -> HashMap<String, String> {
        self.services.status_view.get_status()
    }

    pub fn snapshot_metrics(&self) -> NotificationMetricSnapshot {
        self.services.status_view.snapshot_metrics()
    }

    pub async fn snapshot_target_metrics(&self) -> Vec<NotificationTargetMetricSnapshot> {
        self.services.runtime_view.snapshot_target_metrics().await
    }

    pub async fn snapshot_target_health(&self) -> Vec<RuntimeTargetHealthSnapshot> {
        self.services.runtime_view.snapshot_target_health().await
    }

    pub async fn runtime_status_snapshot(&self) -> rustfs_targets::RuntimeStatusSnapshot {
        self.services.runtime_view.runtime_status_snapshot().await
    }

    pub async fn shutdown(&self) {
        let _ = self.shutdown_checked().await;
    }

    /// Irreversibly terminates the notification target runtime for this process.
    pub async fn shutdown_checked(&self) -> Result<(), NotificationError> {
        self.services.config_manager.lifecycle().terminate().wait().await
    }
}

impl Drop for NotificationSystem {
    fn drop(&mut self) {
        // Asynchronous operation cannot be used here, but logs can be recorded.
        info!(
            event = EVENT_NOTIFY_SYSTEM_DROP,
            component = LOG_COMPONENT_NOTIFY,
            subsystem = LOG_SUBSYSTEM_INTEGRATION,
            state = "dropping",
            "notify system integration state"
        );

        let snapshot = self.snapshot_metrics();
        for (name, value, is_gauge) in [
            (METRIC_NOTIFICATION_CURRENT_SEND_IN_PROGRESS, snapshot.current_send_in_progress, true),
            (METRIC_NOTIFICATION_EVENTS_ERRORS_TOTAL, snapshot.events_errors_total, false),
            (METRIC_NOTIFICATION_EVENTS_SENT_TOTAL, snapshot.events_sent_total, false),
            (METRIC_NOTIFICATION_EVENTS_SKIPPED_TOTAL, snapshot.events_skipped_total, false),
        ] {
            if is_gauge {
                gauge!(name).set(value as f64);
            } else {
                counter!(name).absolute(value);
            }
            info!(
                event = EVENT_NOTIFY_SYSTEM_SHUTDOWN_METRIC,
                component = LOG_COMPONENT_NOTIFY,
                subsystem = LOG_SUBSYSTEM_INTEGRATION,
                metric_name = name,
                metric_value = value,
                metric_kind = if is_gauge { "gauge" } else { "counter" },
                "notify system integration state"
            );
        }

        let status = self.get_status();
        for (key, value) in status {
            info!(
                event = EVENT_NOTIFY_SYSTEM_STATUS_SNAPSHOT,
                component = LOG_COMPONENT_NOTIFY,
                subsystem = LOG_SUBSYSTEM_INTEGRATION,
                status_key = %key,
                status_value = %value,
                "notify system integration state"
            );
        }
    }
}

/// Loads configuration from a file
pub async fn load_config_from_file(path: &str, system: &NotificationSystem) -> Result<(), NotificationError> {
    let config_data = tokio::fs::read(path)
        .await
        .map_err(|e| NotificationError::Configuration(format!("Failed to read config file: {e}")))?;

    let config = Config::unmarshal(config_data.as_slice())
        .map_err(|e| NotificationError::Configuration(format!("Failed to parse config: {e}")))?;
    system.reload_config(config).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_s3_types::EventName;

    #[test]
    fn live_event_history_snapshots_from_sequence() {
        let mut history = LiveEventHistory::default();
        history.record(Arc::new(Event::new_test_event("bucket", "one", EventName::ObjectCreatedPut)));
        history.record(Arc::new(Event::new_test_event("bucket", "two", EventName::ObjectCreatedPut)));

        let batch = history.snapshot_since(1, 16, false, None);

        assert_eq!(batch.next_sequence, 2);
        assert!(!batch.truncated);
        assert!(!batch.gap);
        assert_eq!(batch.events.len(), 1);
        assert_eq!(batch.events[0].s3.object.key, "two");
        assert_eq!(batch.incarnation_id, history.incarnation_id());
    }

    #[test]
    fn live_event_history_marks_truncation() {
        let mut history = LiveEventHistory::default();
        history.record(Arc::new(Event::new_test_event("bucket", "one", EventName::ObjectCreatedPut)));
        history.record(Arc::new(Event::new_test_event("bucket", "two", EventName::ObjectCreatedPut)));

        let batch = history.snapshot_since(0, 1, false, None);

        assert_eq!(batch.next_sequence, 1);
        assert!(batch.truncated);
        assert!(!batch.gap);
        assert_eq!(batch.events.len(), 1);
        assert_eq!(batch.events[0].s3.object.key, "one");
    }

    #[test]
    fn processing_metric_decrements_saturate_at_zero() {
        let metrics = NotificationMetrics::new();
        metrics.increment_failed();
        metrics.increment_processed();
        metrics.decrement_processing();
        assert_eq!(metrics.processing_count(), 0, "decrements must saturate instead of wrapping");
        assert_eq!(metrics.failed_count(), 1);
        assert_eq!(metrics.processed_count(), 1);

        metrics.increment_processing();
        metrics.increment_failed();
        assert_eq!(metrics.processing_count(), 0, "an in-flight event is decremented exactly once");
        assert_eq!(metrics.failed_count(), 2);

        // A live-retained permanent failure keeps its processing slot; when it recovers and
        // delivers, only its own slot is released, leaving another in-flight event counted.
        metrics.increment_processing();
        metrics.increment_processing();
        metrics.record_retained_failure();
        assert_eq!(
            metrics.processing_count(),
            2,
            "retaining the failed entry must not release its processing slot"
        );
        assert_eq!(metrics.failed_count(), 3);
        metrics.increment_processed();
        assert_eq!(
            metrics.processing_count(),
            1,
            "recovery releases only the recovered entry's processing slot"
        );
        assert_eq!(metrics.processed_count(), 2);
    }

    #[tokio::test]
    async fn notification_system_exposes_live_event_pipeline() {
        let system = NotificationSystem::new(Config::default());
        assert!(!system.has_live_listeners());

        let _rx = system.subscribe_live_events();
        assert!(system.has_live_listeners());

        system
            .send_event(Arc::new(Event::new_test_event("bucket", "object", EventName::ObjectCreatedPut)))
            .await;

        let head = system.live_event_head().await;
        assert_eq!(head.next_sequence, 1);
        assert!(!head.incarnation_id.is_empty());

        let batch = system.recent_live_events_since(0, 16, false, None).await;
        assert_eq!(batch.events.len(), 1);
        assert_eq!(batch.events[0].s3.object.key, "object");
        assert_eq!(batch.next_sequence, 1);
        assert!(!batch.truncated);
        assert!(!batch.gap);
        assert_eq!(batch.incarnation_id, head.incarnation_id);
    }
}
