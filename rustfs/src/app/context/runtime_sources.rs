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

pub(super) use super::super::storage_api::context::bucket::metadata_sys::get_global_bucket_metadata_sys as bucket_metadata;
use super::super::storage_api::context::runtime::{DailyAllTierStats, ScannerMetricsReport, collect_scanner_metrics_report};
pub(super) use super::super::storage_api::context::runtime::{
    get_global_boot_time as boot_time, get_global_bucket_monitor as bucket_monitor, get_global_deployment_id as deployment_id,
    get_global_endpoints_opt as endpoints, get_global_expiry_state as expiry_state, get_global_lock_client as lock_client,
    get_global_lock_clients as lock_clients, get_global_notification_sys as notification_system, get_global_region as region,
    get_global_replication_pool as replication_pool, get_global_replication_stats as replication_stats,
    get_global_tier_config_mgr as tier_config, get_global_transition_state as transition_state,
    global_rustfs_port as runtime_port, set_global_storage_class as set_storage_class,
};
use crate::config::{RustFSBufferConfig, get_global_buffer_config};
pub(super) use rustfs_config::server_config::{
    get_global_server_config as server_config, set_global_server_config as set_server_config,
};
use rustfs_credentials::Credentials;
pub(super) use rustfs_credentials::get_global_action_cred as action_credentials;
pub(super) use rustfs_iam::manager::get_token_signing_key as token_signing_key;
pub(super) use rustfs_io_metrics::global_metrics::get_global_metrics as performance_metrics;
use rustfs_io_metrics::internode_metrics::{InternodeMetrics, global_internode_metrics};
pub(super) use rustfs_kms::{
    get_global_kms_service_manager as kms_service_manager, init_global_kms_service_manager as init_kms_service_manager,
};
use rustfs_notify::{EventArgs, NotificationError, notifier_global};
use rustfs_s3select_api::request::SelectObjectContentInput;
use rustfs_s3select_api::{QueryResult, server::dbms::DatabaseManagerSystem};
use rustfs_targets::{EventName, arn::TargetID};
pub(super) use rustfs_tls_runtime::load_global_outbound_tls_generation as outbound_tls_generation;
use rustfs_tls_runtime::{GlobalPublishedOutboundTlsState, load_global_outbound_tls_state};
use std::sync::Arc;

#[cfg(test)]
pub fn set_outbound_tls_generation(generation: u64) {
    rustfs_common::set_global_outbound_tls_generation(generation);
}

pub async fn outbound_tls_state() -> GlobalPublishedOutboundTlsState {
    load_global_outbound_tls_state().await
}

pub async fn notify(args: EventArgs) {
    notifier_global::notify(args).await;
}

pub async fn validate_event_specific_rules(
    bucket_name: &str,
    region: &str,
    event_rules: &[(Vec<EventName>, String, String, Vec<TargetID>)],
) -> Result<(), NotificationError> {
    notifier_global::validate_event_specific_rules(bucket_name, region, event_rules).await
}

pub fn daily_tier_stats() -> DailyAllTierStats {
    transition_state().get_daily_all_tier_stats()
}

pub async fn scanner_metrics_report() -> ScannerMetricsReport {
    collect_scanner_metrics_report().await
}

pub fn internode_metrics() -> Arc<InternodeMetrics> {
    global_internode_metrics().clone()
}

pub async fn s3select_db(
    input: SelectObjectContentInput,
    enable_debug: bool,
) -> QueryResult<Arc<dyn DatabaseManagerSystem + Send + Sync>> {
    rustfs_s3select_query::get_global_db(input, enable_debug).await
}

pub async fn local_node_name() -> String {
    rustfs_common::get_global_local_node_name().await
}

pub fn action_credentials_shared() -> Option<Arc<Credentials>> {
    static GLOBAL_SHARED: std::sync::OnceLock<Arc<Credentials>> = std::sync::OnceLock::new();
    if let Some(shared) = GLOBAL_SHARED.get() {
        return Some(Arc::clone(shared));
    }
    let cred = action_credentials()?;
    Some(Arc::clone(GLOBAL_SHARED.get_or_init(|| Arc::new(cred))))
}

pub fn buffer_config() -> RustFSBufferConfig {
    get_global_buffer_config().clone()
}
