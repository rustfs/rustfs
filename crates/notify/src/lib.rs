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

//! RustFS Notify - A flexible and extensible event notification system for object storage.
//!
//! This library provides a Rust implementation of a storage bucket notification system.
//! It supports sending events to various targets
//! (like Webhook and MQTT) and includes features like event persistence and retry on failure.

mod bucket_config_manager;
mod config_manager;
mod error;
mod event;
pub mod factory;
mod global;
pub mod integration;
mod lifecycle;
pub mod notifier;
mod pipeline;
pub mod registry;
mod rule_engine;
pub mod rules;
mod runtime_facade;
mod runtime_view;
mod services;
mod status_view;
mod storage_api;

pub use bucket_config_manager::NotifyBucketConfigManager;
pub use config_manager::{NotifyConfigManager, runtime_target_id_for_subsystem};
pub use error::{LifecycleError, NotificationError};
pub use event::{Event, EventArgs, EventArgsBuilder, MultipartUploadEventData, NotifyObjectInfo};
pub use global::{
    ensure_live_events, initialize, initialize_live_events, is_notification_system_initialized, notification_metrics_snapshot,
    notification_system, notification_target_metrics, notifier_global, reconcile,
};
pub use integration::{LiveEventFilter, NotificationMetricSnapshot, NotificationSystem, NotificationTargetMetricSnapshot};
pub use lifecycle::{NotificationLifecycleTransition, NotificationRuntimeState};
pub use pipeline::{LiveEventHead, LiveEventHistory, NotifyEventBridge, NotifyPipeline, live_event_incarnation_id};
pub use rule_engine::{NotifyRuleEngine, bucket_removed_targets_from_metadata};
pub use rules::BucketNotificationConfig;
pub use runtime_facade::NotifyRuntimeFacade;
pub use runtime_view::NotifyRuntimeView;
pub use services::NotifyServices;
pub use status_view::NotifyStatusView;
pub use storage_api::NotifyStore;
pub(crate) use storage_api::crate_boundary::{
    read_existing_notify_server_config_no_lock, read_notify_server_config_snapshot, resolve_notify_object_store_handle,
    save_notify_server_config_snapshot, with_notify_server_config_read_lock,
};
