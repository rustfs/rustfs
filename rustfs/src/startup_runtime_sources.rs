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

pub(crate) use crate::config::{init_global_buffer_config as init_buffer_config, set_buffer_profile_enabled};
use crate::runtime_sources::current_outbound_tls_generation as runtime_current_outbound_tls_generation;
use crate::storage_api::startup::runtime_sources::InstanceContext;
pub(crate) use crate::storage_api::startup::runtime_sources::set_global_rustfs_port as publish_server_port;
/// Load the RPC secrets from the RPC secret file when one is configured.
pub(crate) use rustfs_credentials::init_rpc_secrets;
pub(crate) use rustfs_io_metrics::{
    set_get_stage_local_summary_enabled, set_get_stage_local_summary_sample_rate, set_get_stage_metrics_enabled,
    set_metrics_enabled, set_put_stage_metrics_enabled,
};
pub(crate) use rustfs_kms::init_global_kms_service_manager as init_kms_service_manager;
use rustfs_obs::{GlobalError as ObservabilityError, OtelGuard};
pub(crate) use rustfs_obs::{
    init_metrics_runtime, observability_metric_enabled, set_global_guard as set_observability_guard,
    shutdown_global_guard as shutdown_observability_guard,
};
use rustfs_tls_runtime::{OutboundTlsMaterial, TlsGeneration};
pub(crate) use rustfs_tls_runtime::{
    init_tls_metrics, load_global_outbound_tls_state as current_outbound_tls_state, record_tls_generation,
    record_tls_reload_result, record_tls_reload_skipped,
};
use std::sync::Arc;

pub(crate) fn init_action_credentials(
    access_key: String,
    secret_key: String,
) -> Result<(), rustfs_credentials::CredentialsError> {
    rustfs_credentials::init_global_action_credentials(Some(access_key), Some(secret_key))
}

/// Publish credentials tolerantly (backlog#1052 S5): treat AlreadyInitialized
/// as success. Per-server contexts hold their own credentials via
/// ActionCredentialHandle (S3), so the process global only needs to remember
/// the first server's identity for ambient readers (iam token signing).
pub(crate) fn publish_action_credentials_tolerant(
    access_key: String,
    secret_key: String,
) -> Result<(), rustfs_credentials::CredentialsError> {
    match rustfs_credentials::init_global_action_credentials(Some(access_key), Some(secret_key)) {
        Ok(()) | Err(rustfs_credentials::CredentialsError::AlreadyInitialized) => Ok(()),
        Err(err) => Err(err),
    }
}

pub(crate) fn publish_region(
    instance_ctx: &Arc<InstanceContext>,
    region: rustfs_s3_types::Region,
    additional_regions: Vec<rustfs_s3_types::Region>,
) {
    instance_ctx.set_region(region);
    instance_ctx.set_additional_regions(additional_regions);
}

pub(crate) async fn publish_server_addr(addr: &str) {
    rustfs_common::set_global_addr(addr).await;
}

pub(crate) async fn publish_init_time_now() {
    rustfs_scanner_metrics::set_global_init_time_now().await;
}

pub(crate) async fn init_observability_guard(obs_endpoint: String) -> Result<OtelGuard, ObservabilityError> {
    rustfs_obs::init_obs(Some(obs_endpoint), Some(crate::version::DISPLAY_VERSION.to_owned())).await
}

pub(crate) fn current_outbound_tls_generation() -> u64 {
    runtime_current_outbound_tls_generation()
        .map(|generation| generation.0)
        .unwrap_or_default()
}

pub(crate) async fn publish_outbound_tls_state(generation: TlsGeneration, outbound: &OutboundTlsMaterial) {
    rustfs_tls_runtime::publish_global_outbound_tls_state(generation, outbound).await;
}
