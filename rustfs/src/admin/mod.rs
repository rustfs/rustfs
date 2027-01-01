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

pub(crate) mod access_key_identity;
mod auth;
pub(crate) use auth::{
    AdminResourceScope, authenticate_envelope_credentials, authenticate_envelope_credentials_with_context,
    authorize_authenticated_admin_envelope_with_context_and_scope, validate_admin_request, validate_admin_request_with_bucket,
};
pub mod console;
pub mod handlers;
pub(crate) mod operation;
mod plugin_contract;
pub(crate) mod plugin_runner;
pub(crate) mod replication_metrics_wire;
// Contract inventory is validated by tests before later runtime integration.
pub(crate) mod route_policy;
pub(crate) mod route_table;
pub mod router;
pub(crate) mod runtime_sources;
pub mod service;
pub(crate) mod storage_api;
pub mod utils;

#[cfg(test)]
mod console_test;
#[cfg(test)]
mod kms_contract;
#[cfg(test)]
mod route_registration_test;

use handlers::{
    account, audit, batch_job, bucket_meta, bucket_recovery, cluster_snapshot, config_admin, diagnostics,
    durability as durability_handler, etag as etag_handler, extensions, gateway_key_inventory, heal, health, idp_compat,
    ilm_transition, inspect_archive, integrity, kms, mfa, module_switch, object_data_cache, object_zip_download, oidc,
    on_demand_migration, plugins_catalog, plugins_instances, pools, profile_admin, quota as quota_handler, rebalance,
    replication as replication_handler, scanner, site_replication, storage_units, sts, system, table_catalog, tier, tls_debug,
    usage_prefix, user, version_check,
};
use router::{AdminOperation, S3Router};

/// Builds the control-plane router and binds it to this server.
pub(crate) fn make_admin_router(
    console_enabled: bool,
    server_ctx: std::sync::Arc<crate::admin::runtime_sources::ServerContextSlot>,
) -> std::io::Result<S3Router<AdminOperation>> {
    let mut r: S3Router<AdminOperation> = S3Router::new(console_enabled);
    r.set_server_ctx(server_ctx);
    register_admin_routes(&mut r)?;
    Ok(r)
}

fn register_admin_routes(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    handlers::admin_v5::register(r)?;
    r.object_routes = Some(handlers::object_api::Routes::from_contract()?);
    health::register_health_route(r)?;
    sts::register_admin_auth_route(r)?;
    handlers::plugin_delegation::register_plugin_delegation_route(r)?;
    handlers::plugin_attempt::register_plugin_attempt_route(r)?;

    account::register_account_route(r)?;
    handlers::account_permissions::register_account_permissions_route(r)?;
    mfa::register_mfa_route(r)?;
    user::register_user_route(r)?;
    system::register_system_route(r)?;
    pools::register_pool_route(r)?;
    rebalance::register_rebalance_route(r)?;

    heal::register_heal_route(r)?;

    tier::register_tier_route(r)?;

    quota_handler::register_quota_route(r)?;
    durability_handler::register_durability_route(r)?;
    etag_handler::register_etag_route(r)?;
    bucket_recovery::register_bucket_recovery_route(r)?;
    on_demand_migration::register_on_demand_migration_route(r)?;
    bucket_meta::register_bucket_meta_route(r)?;
    handlers::hourly_lifecycle::register(r)?;
    config_admin::register_config_route(r)?;
    scanner::register_scanner_route(r)?;
    usage_prefix::register_usage_prefix_route(r)?;
    ilm_transition::register_ilm_transition_route(r)?;
    object_data_cache::register_object_data_cache_route(r)?;
    audit::register_audit_target_route(r)?;
    module_switch::register_module_switch_route(r)?;
    storage_units::register_storage_units_route(r)?;
    version_check::register_version_check_route(r)?;
    cluster_snapshot::register_cluster_snapshot_route(r)?;
    extensions::register_extension_route(r)?;
    object_zip_download::register_object_zip_download_route(r)?;
    plugins_catalog::register_plugin_catalog_route(r)?;
    plugins_instances::register_plugin_instance_route(r)?;

    replication_handler::register_replication_route(r)?;
    handlers::s3_extension::register_s3_extension_routes(r)?;
    batch_job::register_batch_job_route(r)?;
    integrity::register_integrity_routes(r)?;
    site_replication::register_site_replication_route(r)?;
    profile_admin::register_profiling_route(r)?;
    diagnostics::register_diagnostics_route(r)?;
    inspect_archive::register_inspect_archive_route(r)?;
    gateway_key_inventory::register_gateway_key_inventory_route(r)?;
    tls_debug::register_tls_debug_route(r)?;
    handlers::tls_certificate::register_tls_certificate_routes(r)?;
    kms::register_kms_route(r)?;
    oidc::register_oidc_route(r)?;
    idp_compat::register_idp_compat_route(r)?;
    table_catalog::register_table_catalog_route(r)?;

    Ok(())
}
