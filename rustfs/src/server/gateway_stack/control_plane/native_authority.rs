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

//! Pre-body admission for the mounted native admin operations.

use super::ClaimedHead;
use crate::admin::handlers::site_replication::reject_site_replicator_on_public_admin;
use crate::admin::handlers::storage_units::AuthorizedStorageUnitsUpdate;
use crate::admin::{
    AdminResourceScope, authenticate_envelope_credentials, authenticate_envelope_credentials_with_context,
    authorize_authenticated_admin_envelope_with_context_and_scope, validate_admin_request, validate_admin_request_with_bucket,
};
use crate::app::{RequestCredentials, RequestEnvelope, RequestHead};
use crate::auth::get_session_token;
use crate::runtime_sources::ServerContextSlot;
use crate::shared_types::RemoteAddr;
use http::{Extensions, HeaderMap, HeaderValue, header};
use rustfs_gateway::{AuthSchemeRef, AuthzRequest, IdentityOrigin, RequestContext, ResourceShape, Subject};
use rustfs_gateway_dialect_rustfs_admin::native::ops;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Result, s3_error};
use rustfs_trusted_proxies::ClientInfo;
use std::sync::Arc;

/// Called after the host route admission and path preconditions, before the codec receives the body.
pub(super) async fn authorize(
    context: &RequestContext<'_>,
    request: &AuthzRequest<'_>,
    head: &ClaimedHead,
    server_ctx: &Arc<ServerContextSlot>,
) -> S3Result<()> {
    let identity = request
        .identity
        .filter(|identity| context.auth_scheme() == AuthSchemeRef::SigV4Header && identity.origin() == IdentityOrigin::AccessKey)
        .ok_or_else(|| s3_error!(AccessDenied, "header-signed admin identity required"))?;
    if matches!(
        request.operation,
        ops::get_v3_storage_units::NAME
            | ops::delete_v5_audit_targets_by_target::NAME
            | ops::delete_v5_buckets_by_bucket::NAME
            | ops::delete_v5_buckets_by_bucket_replication_targets_by_target::NAME
            | ops::delete_v5_groups_by_group::NAME
            | ops::delete_v5_identity_providers_by_provider::NAME
            | ops::delete_v5_notification_targets_by_target::NAME
            | ops::delete_v5_plugin_instances_by_instance::NAME
            | ops::delete_v5_policies_by_policy::NAME
            | ops::delete_v5_service_accounts_by_service_account::NAME
            | ops::delete_v5_tiers_by_tier::NAME
            | ops::delete_v5_uploads_by_upload::NAME
            | ops::delete_v5_users_by_user::NAME
            | ops::get_media_v5_artifacts_by_artifact::NAME
            | ops::get_v5_access_keys::NAME
            | ops::get_v5_access_keys_by_key::NAME
            | ops::get_v5_account::NAME
            | ops::get_v5_account_admin_status::NAME
            | ops::get_v5_account_mfa::NAME
            | ops::get_v5_account_usage::NAME
            | ops::get_v5_api_capabilities::NAME
            | ops::get_v5_artifacts_by_artifact::NAME
            | ops::get_v5_audit_targets::NAME
            | ops::get_v5_background_heal::NAME
            | ops::get_v5_batch_jobs::NAME
            | ops::get_v5_batch_jobs_by_job::NAME
            | ops::get_v5_batch_jobs_by_job_status::NAME
            | ops::get_v5_bucket_engines::NAME
            | ops::get_v5_bucket_summaries::NAME
            | ops::get_v5_buckets_by_bucket_backfill::NAME
            | ops::get_v5_buckets_by_bucket_durability::NAME
            | ops::get_v5_buckets_by_bucket_engine::NAME
            | ops::get_v5_buckets_by_bucket_etag_config::NAME
            | ops::get_v5_buckets_by_bucket_hourly_lifecycle::NAME
            | ops::get_v5_buckets_by_bucket_integrity_inventory::NAME
            | ops::get_v5_buckets_by_bucket_integrity_jobs_by_job::NAME
            | ops::get_v5_buckets_by_bucket_kv_overview::NAME
            | ops::get_v5_buckets_by_bucket_lifecycle::NAME
            | ops::get_v5_buckets_by_bucket_migration::NAME
            | ops::get_v5_buckets_by_bucket_migration_status::NAME
            | ops::get_v5_buckets_by_bucket_notifications::NAME
            | ops::get_v5_buckets_by_bucket_object_entries::NAME
            | ops::get_v5_buckets_by_bucket_quota::NAME
            | ops::get_v5_buckets_by_bucket_quota_stats::NAME
            | ops::get_v5_buckets_by_bucket_replication::NAME
            | ops::get_v5_buckets_by_bucket_replication_targets::NAME
            | ops::get_v5_buckets_by_bucket_settings::NAME
            | ops::get_v5_buckets_by_bucket_usage::NAME
            | ops::get_v5_cluster::NAME
            | ops::get_v5_cluster_snapshot::NAME
            | ops::get_v5_config_revisions::NAME
            | ops::get_v5_config_schemas_by_schema::NAME
            | ops::get_v5_config_sections_by_section::NAME
            | ops::get_v5_configuration::NAME
            | ops::get_v5_configuration_directives::NAME
            | ops::get_v5_data_usage::NAME
            | ops::get_v5_decommissions::NAME
            | ops::get_v5_delete_residue_inspection::NAME
            | ops::get_v5_delete_residues::NAME
            | ops::get_v5_delete_residues_by_residue::NAME
            | ops::get_v5_expiry_status::NAME
            | ops::get_v5_extension_instances::NAME
            | ops::get_v5_extensions::NAME
            | ops::get_v5_gateway_key_inventory::NAME
            | ops::get_v5_groups::NAME
            | ops::get_v5_groups_by_group::NAME
            | ops::get_v5_heal_jobs_by_job::NAME
            | ops::get_v5_heal_responsibilities::NAME
            | ops::get_v5_heal_summary::NAME
            | ops::get_v5_health_report::NAME
            | ops::get_v5_identity_providers::NAME
            | ops::get_v5_identity_providers_by_provider::NAME
            | ops::get_v5_integrity_readiness::NAME
            | ops::get_v5_kms::NAME
            | ops::get_v5_kms_backup_status::NAME
            | ops::get_v5_kms_config::NAME
            | ops::get_v5_kms_keys::NAME
            | ops::get_v5_kms_keys_by_key::NAME
            | ops::get_v5_kms_local_backup_status::NAME
            | ops::get_v5_kms_rekey_status::NAME
            | ops::get_v5_kms_status::NAME
            | ops::get_v5_legacy_replica_metadata::NAME
            | ops::get_v5_locks::NAME
            | ops::get_v5_log_entries::NAME
            | ops::get_v5_metric_samples::NAME
            | ops::get_v5_module_switches::NAME
            | ops::get_v5_nodes_by_node_heal_responsibilities::NAME
            | ops::get_v5_nodes_by_node_heal_responsibilities_by_responsibility::NAME
            | ops::get_v5_notification_targets::NAME
            | ops::get_v5_notification_targets_by_target_subscriptions::NAME
            | ops::get_v5_object_data_cache::NAME
            | ops::get_v5_oidc_runtime::NAME
            | ops::get_v5_operations::NAME
            | ops::get_v5_operations_by_operation::NAME
            | ops::get_v5_operations_by_operation_results::NAME
            | ops::get_v5_plugin_delegations_by_delegation::NAME
            | ops::get_v5_plugin_delegations_by_delegation_runs::NAME
            | ops::get_v5_plugin_delegations_by_delegation_runs_by_run::NAME
            | ops::get_v5_plugin_delegations_by_delegation_runs_by_run_events::NAME
            | ops::get_v5_plugin_instances::NAME
            | ops::get_v5_plugin_instances_by_instance::NAME
            | ops::get_v5_plugins::NAME
            | ops::get_v5_policies::NAME
            | ops::get_v5_policies_by_policy::NAME
            | ops::get_v5_pool_maintenance::NAME
            | ops::get_v5_pools::NAME
            | ops::get_v5_pools_by_pool::NAME
            | ops::get_v5_profiling_status::NAME
            | ops::get_v5_rebalance::NAME
            | ops::get_v5_recovery_records::NAME
            | ops::get_v5_recovery_records_by_record::NAME
            | ops::get_v5_release_info::NAME
            | ops::get_v5_replacement_recovery::NAME
            | ops::get_v5_replication_failures::NAME
            | ops::get_v5_replication_metrics::NAME
            | ops::get_v5_runtime_capabilities::NAME
            | ops::get_v5_scanner::NAME
            | ops::get_v5_scanner_config::NAME
            | ops::get_v5_scanner_progress::NAME
            | ops::get_v5_service_accounts::NAME
            | ops::get_v5_service_accounts_by_service_account::NAME
            | ops::get_v5_site_replication::NAME
            | ops::get_v5_site_replication_admin_endpoint::NAME
            | ops::get_v5_site_replication_metadata::NAME
            | ops::get_v5_site_replication_removal_capabilities::NAME
            | ops::get_v5_site_replication_repair_status::NAME
            | ops::get_v5_site_replication_status::NAME
            | ops::get_v5_site_resyncs_by_resync::NAME
            | ops::get_v5_storage::NAME
            | ops::get_v5_storage_units::NAME
            | ops::get_v5_temporary_accounts_by_temporary_account::NAME
            | ops::get_v5_tier_stats::NAME
            | ops::get_v5_tiers::NAME
            | ops::get_v5_tiers_by_tier_deletion_check::NAME
            | ops::get_v5_tiers_by_tier_latest_mutation::NAME
            | ops::get_v5_tiers_by_tier_mutations_by_mutation::NAME
            | ops::get_v5_tls_certificate::NAME
            | ops::get_v5_tls_diagnostics::NAME
            | ops::get_v5_top_locks::NAME
            | ops::get_v5_trace_entries::NAME
            | ops::get_v5_transition_jobs_by_job::NAME
            | ops::get_v5_transition_state::NAME
            | ops::get_v5_transition_transactions_by_transaction::NAME
            | ops::get_v5_uploads_by_upload::NAME
            | ops::get_v5_usage_recovery_intents_by_intent::NAME
            | ops::get_v5_users::NAME
            | ops::get_v5_users_by_user::NAME
            | ops::get_v5_users_by_user_mfa::NAME
            | ops::patch_v5_audit_targets_by_target::NAME
            | ops::patch_v5_buckets_by_bucket_durability::NAME
            | ops::patch_v5_buckets_by_bucket_etag_config::NAME
            | ops::patch_v5_buckets_by_bucket_hourly_lifecycle::NAME
            | ops::patch_v5_buckets_by_bucket_migration::NAME
            | ops::patch_v5_buckets_by_bucket_quota::NAME
            | ops::patch_v5_buckets_by_bucket_replication_targets_by_target::NAME
            | ops::patch_v5_buckets_by_bucket_settings::NAME
            | ops::patch_v5_config_sections_by_section::NAME
            | ops::patch_v5_configuration::NAME
            | ops::patch_v5_identity_providers_by_provider::NAME
            | ops::patch_v5_kms_config::NAME
            | ops::patch_v5_kms_keys_by_key::NAME
            | ops::patch_v5_module_switches::NAME
            | ops::patch_v5_notification_targets_by_target::NAME
            | ops::patch_v5_plugin_instances_by_instance::NAME
            | ops::patch_v5_policies_by_policy::NAME
            | ops::patch_v5_replication_sites_by_site::NAME
            | ops::patch_v5_service_accounts_by_service_account::NAME
            | ops::patch_v5_site_replication::NAME
            | ops::patch_v5_storage_units::NAME
            | ops::patch_v5_tiers_by_tier::NAME
            | ops::post_v5_access_keys_revoke_sessions::NAME
            | ops::post_v5_access_keys_search::NAME
            | ops::post_v5_account_begin_mfa_challenge::NAME
            | ops::post_v5_account_change_password::NAME
            | ops::post_v5_account_check_permissions::NAME
            | ops::post_v5_account_mfa_activate::NAME
            | ops::post_v5_account_mfa_disable::NAME
            | ops::post_v5_account_mfa_enroll::NAME
            | ops::post_v5_account_mfa_regenerate_recovery_codes::NAME
            | ops::post_v5_audit_targets::NAME
            | ops::post_v5_batch_jobs::NAME
            | ops::post_v5_batch_jobs_by_job_cancel::NAME
            | ops::post_v5_bucket_metadata_exports::NAME
            | ops::post_v5_bucket_metadata_imports::NAME
            | ops::post_v5_bucket_setups_by_setup_resume::NAME
            | ops::post_v5_buckets_by_bucket_backfill_cancel::NAME
            | ops::post_v5_buckets_by_bucket_backfill_start::NAME
            | ops::post_v5_buckets_by_bucket_durability_reset::NAME
            | ops::post_v5_buckets_by_bucket_etag_config_reset::NAME
            | ops::post_v5_buckets_by_bucket_integrity_jobs::NAME
            | ops::post_v5_buckets_by_bucket_integrity_jobs_by_job_cancel::NAME
            | ops::post_v5_buckets_by_bucket_integrity_jobs_by_job_pause::NAME
            | ops::post_v5_buckets_by_bucket_integrity_jobs_by_job_resume::NAME
            | ops::post_v5_buckets_by_bucket_integrity_jobs_create_from_manifest::NAME
            | ops::post_v5_buckets_by_bucket_kv_entries_verify_read::NAME
            | ops::post_v5_buckets_by_bucket_lifecycle_remove_rule::NAME
            | ops::post_v5_buckets_by_bucket_lifecycle_save_rule::NAME
            | ops::post_v5_buckets_by_bucket_migration_reset::NAME
            | ops::post_v5_buckets_by_bucket_notifications_remove_rule::NAME
            | ops::post_v5_buckets_by_bucket_notifications_save_rule::NAME
            | ops::post_v5_buckets_by_bucket_object_deletions::NAME
            | ops::post_v5_buckets_by_bucket_object_versions_search::NAME
            | ops::post_v5_buckets_by_bucket_objects_inspect::NAME
            | ops::post_v5_buckets_by_bucket_objects_modify_tags::NAME
            | ops::post_v5_buckets_by_bucket_quota_check::NAME
            | ops::post_v5_buckets_by_bucket_quota_clear::NAME
            | ops::post_v5_buckets_by_bucket_recover::NAME
            | ops::post_v5_buckets_by_bucket_repair_replica_metadata::NAME
            | ops::post_v5_buckets_by_bucket_repair_replica_tags::NAME
            | ops::post_v5_buckets_by_bucket_replication_remove_rule::NAME
            | ops::post_v5_buckets_by_bucket_replication_save_rule::NAME
            | ops::post_v5_buckets_by_bucket_replication_targets::NAME
            | ops::post_v5_buckets_by_bucket_settings_clear::NAME
            | ops::post_v5_buckets_migrate_quota_protocol::NAME
            | ops::post_v5_buckets_provision::NAME
            | ops::post_v5_cluster_start_rebalance::NAME
            | ops::post_v5_config_revisions_by_revision_restore::NAME
            | ops::post_v5_config_revisions_purge::NAME
            | ops::post_v5_config_sections_by_section_reset::NAME
            | ops::post_v5_decommissions::NAME
            | ops::post_v5_decommissions_by_decommission_cancel::NAME
            | ops::post_v5_decommissions_by_decommission_clear::NAME
            | ops::post_v5_delete_residues_by_residue_discard::NAME
            | ops::post_v5_diagnostic_reports::NAME
            | ops::post_v5_groups::NAME
            | ops::post_v5_groups_batch_modify_members::NAME
            | ops::post_v5_groups_by_group_add_members::NAME
            | ops::post_v5_groups_by_group_disable::NAME
            | ops::post_v5_groups_by_group_enable::NAME
            | ops::post_v5_groups_by_group_remove_members::NAME
            | ops::post_v5_heal_jobs::NAME
            | ops::post_v5_heal_jobs_by_job_cancel::NAME
            | ops::post_v5_heal_responsibilities_by_responsibility_accept_unverified_risk::NAME
            | ops::post_v5_heal_responsibilities_by_responsibility_recheck::NAME
            | ops::post_v5_heal_responsibilities_by_responsibility_refresh::NAME
            | ops::post_v5_iam_exports::NAME
            | ops::post_v5_iam_imports::NAME
            | ops::post_v5_identity_providers::NAME
            | ops::post_v5_identity_providers_by_provider_revoke_tokens::NAME
            | ops::post_v5_identity_providers_validate::NAME
            | ops::post_v5_inspection_archives::NAME
            | ops::post_v5_kms_backups::NAME
            | ops::post_v5_kms_clear_cache::NAME
            | ops::post_v5_kms_configure::NAME
            | ops::post_v5_kms_keys::NAME
            | ops::post_v5_kms_keys_by_key_add_tags::NAME
            | ops::post_v5_kms_keys_by_key_cancel_deletion::NAME
            | ops::post_v5_kms_keys_by_key_destroy::NAME
            | ops::post_v5_kms_keys_by_key_disable::NAME
            | ops::post_v5_kms_keys_by_key_enable::NAME
            | ops::post_v5_kms_keys_by_key_generate_data_key::NAME
            | ops::post_v5_kms_keys_by_key_remove_tags::NAME
            | ops::post_v5_kms_keys_by_key_rotate::NAME
            | ops::post_v5_kms_keys_by_key_schedule_deletion::NAME
            | ops::post_v5_kms_local_backups::NAME
            | ops::post_v5_kms_local_restores::NAME
            | ops::post_v5_kms_local_restores_abort::NAME
            | ops::post_v5_kms_local_restores_validate::NAME
            | ops::post_v5_kms_reconfigure::NAME
            | ops::post_v5_kms_rekey::NAME
            | ops::post_v5_kms_reload::NAME
            | ops::post_v5_kms_restores::NAME
            | ops::post_v5_kms_restores_by_restore_abort::NAME
            | ops::post_v5_kms_restores_validate::NAME
            | ops::post_v5_kms_start::NAME
            | ops::post_v5_kms_stop::NAME
            | ops::post_v5_legacy_replica_metadata_repair::NAME
            | ops::post_v5_locks_by_lock_force_unlock::NAME
            | ops::post_v5_nodes_by_node_freeze::NAME
            | ops::post_v5_nodes_by_node_heal_responsibilities_by_responsibility_accept_unverified_risk::NAME
            | ops::post_v5_nodes_by_node_heal_responsibilities_by_responsibility_recheck::NAME
            | ops::post_v5_nodes_by_node_heal_responsibilities_by_responsibility_refresh::NAME
            | ops::post_v5_nodes_by_node_restart::NAME
            | ops::post_v5_nodes_by_node_stop::NAME
            | ops::post_v5_nodes_by_node_unfreeze::NAME
            | ops::post_v5_notification_targets::NAME
            | ops::post_v5_object_data_cache_flush::NAME
            | ops::post_v5_object_transfers::NAME
            | ops::post_v5_object_zip_downloads::NAME
            | ops::post_v5_operations_by_operation_cancel::NAME
            | ops::post_v5_plugin_delegations::NAME
            | ops::post_v5_plugin_delegations_by_delegation_issue_attempt::NAME
            | ops::post_v5_plugin_delegations_by_delegation_revoke::NAME
            | ops::post_v5_plugin_delegations_by_delegation_runs::NAME
            | ops::post_v5_plugin_delegations_by_delegation_runs_by_run_cancel::NAME
            | ops::post_v5_plugin_delegations_by_delegation_runs_by_run_replay::NAME
            | ops::post_v5_plugin_instances::NAME
            | ops::post_v5_policies::NAME
            | ops::post_v5_policy_bindings_attach::NAME
            | ops::post_v5_policy_bindings_batch_replace::NAME
            | ops::post_v5_policy_bindings_detach::NAME
            | ops::post_v5_policy_bindings_replace::NAME
            | ops::post_v5_policy_bindings_search::NAME
            | ops::post_v5_pools_check_config::NAME
            | ops::post_v5_pools_enter_maintenance::NAME
            | ops::post_v5_pools_exit_maintenance::NAME
            | ops::post_v5_pools_preflight_reload::NAME
            | ops::post_v5_pools_reload::NAME
            | ops::post_v5_profiles::NAME
            | ops::post_v5_profiles_by_profile_stop::NAME
            | ops::post_v5_recovery_records_by_record_abandon_remote_cleanup::NAME
            | ops::post_v5_recovery_records_by_record_export::NAME
            | ops::post_v5_recovery_records_by_record_retry_transition::NAME
            | ops::post_v5_replication_diffs::NAME
            | ops::post_v5_scanner_reset_cycle::NAME
            | ops::post_v5_scanner_reset_usage::NAME
            | ops::post_v5_service_accounts::NAME
            | ops::post_v5_service_accounts_batch_delete::NAME
            | ops::post_v5_service_accounts_by_service_account_rotate_secret::NAME
            | ops::post_v5_service_accounts_issue::NAME
            | ops::post_v5_site_replication_add_sites::NAME
            | ops::post_v5_site_replication_edit_state::NAME
            | ops::post_v5_site_replication_remove_sites::NAME
            | ops::post_v5_site_replication_repair::NAME
            | ops::post_v5_site_replication_rotate_service_account::NAME
            | ops::post_v5_site_replication_test_network::NAME
            | ops::post_v5_site_resyncs::NAME
            | ops::post_v5_site_resyncs_by_resync_cancel::NAME
            | ops::post_v5_speed_tests::NAME
            | ops::post_v5_tiers::NAME
            | ops::post_v5_tiers_by_tier_mutations_by_mutation_cancel::NAME
            | ops::post_v5_tiers_by_tier_retry_cleanup::NAME
            | ops::post_v5_tiers_by_tier_verify::NAME
            | ops::post_v5_tiers_clear::NAME
            | ops::post_v5_tls_certificate_publish::NAME
            | ops::post_v5_transition_jobs::NAME
            | ops::post_v5_transition_jobs_by_job_cancel::NAME
            | ops::post_v5_transition_state_reconcile::NAME
            | ops::post_v5_transition_transactions_by_transaction_reconcile::NAME
            | ops::post_v5_uploads::NAME
            | ops::post_v5_users::NAME
            | ops::post_v5_users_batch_delete::NAME
            | ops::post_v5_users_by_user_disable::NAME
            | ops::post_v5_users_by_user_enable::NAME
            | ops::post_v5_users_by_user_reset_mfa::NAME
            | ops::post_v5_users_by_user_reset_secret::NAME
            | ops::post_v5_users_by_user_set_access::NAME
            | ops::post_v5_vector_buckets_by_vector_bucket_indexes_by_index_vectors_check_keys::NAME
            | ops::post_v5_vector_buckets_by_vector_bucket_indexes_by_index_vectors_query_by_key::NAME
            | ops::put_media_v5_uploads_by_upload::NAME
            | ops::put_v5_configuration_directives::NAME
            | ops::put_v5_scanner_config::NAME
            | ops::put_v5_site_replication_admin_endpoint::NAME
    ) {
        // The edge pins the operation and target. The serving instance checks
        // the caller's permissions for the selected scope.
        return check_native_target(request, &head.method, head.uri.path());
    }
    let accepted = context
        .headers()
        .ok_or_else(|| s3_error!(InternalError, "accepted admin headers are unavailable"))?;
    let mut headers = HeaderMap::new();
    for (name, value) in accepted.iter_raw() {
        headers.append(name.clone(), value.clone());
    }
    if !headers.contains_key(header::HOST)
        && let Some(authority) = head.uri.authority()
    {
        headers.insert(
            header::HOST,
            HeaderValue::from_str(authority.as_str())
                .map_err(|_| s3_error!(InternalError, "invalid accepted admin authority"))?,
        );
    }
    let session = get_session_token(&head.uri, &headers).map(str::to_owned);
    let credentials = RequestCredentials::without_secret_key(identity.access_key_id().to_owned(), session);
    if matches!(
        request.operation,
        ops::put_v3_storage_units::NAME | ops::get_v5_server_license::NAME | ops::post_v5_server_license_import::NAME
    ) {
        let required = permission(request)?;
        let transport = context.server_extensions();
        let mut extensions = Extensions::new();
        extensions.insert(Arc::clone(server_ctx));
        if let Some(peer) = transport.get::<Option<RemoteAddr>>() {
            extensions.insert(*peer);
        }
        if let Some(client) = transport.get::<ClientInfo>() {
            extensions.insert(client.clone());
        }
        let envelope = RequestEnvelope::from_parts(
            RequestHead {
                method: head.method.clone(),
                uri: head.uri.clone(),
                headers,
                credentials: Some(credentials),
                region: None,
                service: Some("s3".to_owned()),
            },
            extensions,
        );
        if request.operation != ops::put_v3_storage_units::NAME {
            let Permission::Admin { action, bucket: None } = required else {
                return Err(s3_error!(AccessDenied));
            };
            let input = envelope.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
            let (credential, owner) = authenticate_envelope_credentials_with_context(input, &envelope).await?;
            authorize_authenticated_admin_envelope_with_context_and_scope(
                &envelope,
                &credential,
                owner,
                vec![action],
                AdminResourceScope::bucket_object("", ""),
            )
            .await
            .map_err(crate::admin::handlers::admin_v5::pre_body_permission_error)?;
            return Ok(());
        }
        let permit = AuthorizedStorageUnitsUpdate::authorize(&envelope).await?;
        return head.record_storage_units_update(permit);
    }
    let (credentials, owner) = authenticate_envelope_credentials(&credentials).await?;
    let Permission::Admin { action, bucket } = permission(request)? else {
        return Ok(());
    };

    let extensions = context.server_extensions();
    let peer = extensions.get::<Option<RemoteAddr>>().copied().flatten().map(|peer| peer.0);
    let source = RequestEnvelope::policy_source_addr_from(peer, extensions.get::<ClientInfo>());
    match bucket {
        Some(bucket) => {
            validate_admin_request_with_bucket(&headers, &credentials, owner, false, vec![action], source, bucket).await?
        }
        None => validate_admin_request(&headers, &credentials, owner, false, vec![action], source).await?,
    }
    if request.operation == ops::put_v3_site_replication_remove_v2::NAME {
        reject_site_replicator_on_public_admin(&credentials)?;
    }
    Ok(())
}

const CROSS_BUCKET_TARGETS: &str = "/rustfs/admin/v5/buckets/-/replicationTargets";

fn check_native_target(request: &AuthzRequest<'_>, method: &http::Method, path: &str) -> S3Result<()> {
    // Only the literal collection selector is service-scoped. The handler
    // requires both the global grant and a grant on each source bucket.
    if path == CROSS_BUCKET_TARGETS {
        if method == http::Method::GET
            && request.operation == ops::get_v5_buckets_by_bucket_replication_targets::NAME
            && request.action == "admin:GetBucketTarget"
            && request.route_action == request.action
            && request.resource == ResourceShape::Service
            && request.target_origin == rustfs_gateway::TargetOrigin::Path
            && request.subject.is_none()
            && request.bucket.is_none()
            && request.route_bucket.is_none()
            && request.key.is_none()
            && request.route_key.is_none()
            && request.version_id.is_none()
            && request.copy_source_identity.is_none()
        {
            return Ok(());
        }
        return Err(s3_error!(AccessDenied, "unexpected cross-bucket target listing requirement"));
    }
    permission(request).map(|_| ())
}

#[derive(Debug, PartialEq, Eq)]
enum Permission<'a> {
    Caller,
    StorageUnitsRead,
    BucketRead,
    SectionRead,
    HourlyLifecycle,
    ReplicaRepair,
    Admin { action: Action, bucket: Option<&'a str> },
}

fn permission<'a>(request: &AuthzRequest<'a>) -> S3Result<Permission<'a>> {
    if request.operation == ops::get_v3_storage_units::NAME {
        if request.action == ops::get_v3_storage_units::AUTH.action
            && request.resource == ResourceShape::Service
            && matches!(request.subject, Some(Subject::Caller))
            && request.bucket.is_none()
            && request.key.is_none()
            && request.version_id.is_none()
            && request.route_bucket.is_none()
            && request.route_key.is_none()
            && request.copy_source_identity.is_none()
        {
            return Ok(Permission::StorageUnitsRead);
        }
        return Err(s3_error!(AccessDenied, "unexpected storage units read authorization requirement"));
    }
    if request.operation == ops::put_v3_storage_units::NAME {
        if request.action == ops::put_v3_storage_units::AUTH.action
            && request.resource == ResourceShape::Service
            && request.subject.is_none()
            && request.bucket.is_none()
            && request.key.is_none()
            && request.version_id.is_none()
            && request.route_bucket.is_none()
            && request.route_key.is_none()
            && request.copy_source_identity.is_none()
        {
            return Ok(Permission::Admin {
                action: Action::AdminAction(AdminAction::ConfigUpdateAdminAction),
                bucket: None,
            });
        }
        return Err(s3_error!(AccessDenied, "unexpected storage units update authorization requirement"));
    }
    if request.operation == ops::post_v4_account_permissions::NAME {
        if request.action == ops::post_v4_account_permissions::AUTH.action
            && request.resource == ResourceShape::Service
            && matches!(request.subject, Some(Subject::Caller))
        {
            return Ok(Permission::Caller);
        }
        return Err(s3_error!(AccessDenied, "permission queries require the caller subject"));
    }
    let caller_action = match request.operation {
        ops::post_v3_account_mfa_activate::NAME => Some(ops::post_v3_account_mfa_activate::AUTH.action),
        ops::post_v3_account_mfa_disable::NAME => Some(ops::post_v3_account_mfa_disable::AUTH.action),
        ops::post_v3_account_mfa_enroll::NAME => Some(ops::post_v3_account_mfa_enroll::AUTH.action),
        ops::post_v3_account_mfa_recovery_codes::NAME => Some(ops::post_v3_account_mfa_recovery_codes::AUTH.action),
        ops::get_v5_account::NAME => Some(ops::get_v5_account::AUTH.action),
        ops::get_v5_api_capabilities::NAME => Some(ops::get_v5_api_capabilities::AUTH.action),
        ops::get_v5_storage_units::NAME => Some(ops::get_v5_storage_units::AUTH.action),
        ops::get_v5_account_admin_status::NAME => Some(ops::get_v5_account_admin_status::AUTH.action),
        ops::get_v5_account_mfa::NAME => Some(ops::get_v5_account_mfa::AUTH.action),
        ops::get_v5_account_usage::NAME => Some(ops::get_v5_account_usage::AUTH.action),
        ops::post_v5_account_check_permissions::NAME => Some(ops::post_v5_account_check_permissions::AUTH.action),
        ops::post_v5_account_begin_mfa_challenge::NAME => Some(ops::post_v5_account_begin_mfa_challenge::AUTH.action),
        ops::post_v5_account_change_password::NAME => Some(ops::post_v5_account_change_password::AUTH.action),
        ops::post_v5_account_mfa_enroll::NAME => Some(ops::post_v5_account_mfa_enroll::AUTH.action),
        ops::post_v5_account_mfa_activate::NAME => Some(ops::post_v5_account_mfa_activate::AUTH.action),
        ops::post_v5_account_mfa_disable::NAME => Some(ops::post_v5_account_mfa_disable::AUTH.action),
        ops::post_v5_account_mfa_regenerate_recovery_codes::NAME => {
            Some(ops::post_v5_account_mfa_regenerate_recovery_codes::AUTH.action)
        }
        _ => None,
    };
    if let Some(action) = caller_action {
        if request.action == action
            && request.resource == ResourceShape::Service
            && matches!(request.subject, Some(Subject::Caller))
            && request.bucket.is_none()
            && request.route_bucket.is_none()
            && request.key.is_none()
            && request.route_key.is_none()
            && request.version_id.is_none()
            && request.copy_source_identity.is_none()
        {
            return Ok(Permission::Caller);
        }
        return Err(s3_error!(AccessDenied, "admin operation requires the caller subject"));
    }
    // Aggregate operations authorize the individual sections and their visible buckets in
    // the handler. A successful check for one action never grants another section.
    let v5_service = match request.operation {
        ops::delete_v5_audit_targets_by_target::NAME => {
            Some((ops::delete_v5_audit_targets_by_target::AUTH, Some(AdminAction::SetBucketTargetAction)))
        }
        ops::delete_v5_groups_by_group::NAME => {
            Some((ops::delete_v5_groups_by_group::AUTH, Some(AdminAction::RemoveUserFromGroupAdminAction)))
        }
        ops::delete_v5_identity_providers_by_provider::NAME => Some((
            ops::delete_v5_identity_providers_by_provider::AUTH,
            Some(AdminAction::ConfigUpdateAdminAction),
        )),
        ops::delete_v5_notification_targets_by_target::NAME => Some((
            ops::delete_v5_notification_targets_by_target::AUTH,
            Some(AdminAction::SetBucketTargetAction),
        )),
        ops::delete_v5_plugin_instances_by_instance::NAME => Some((
            ops::delete_v5_plugin_instances_by_instance::AUTH,
            Some(AdminAction::SetBucketTargetAction),
        )),
        ops::delete_v5_policies_by_policy::NAME => {
            Some((ops::delete_v5_policies_by_policy::AUTH, Some(AdminAction::DeletePolicyAdminAction)))
        }
        ops::delete_v5_service_accounts_by_service_account::NAME => {
            Some((ops::delete_v5_service_accounts_by_service_account::AUTH, None))
        }
        ops::delete_v5_tiers_by_tier::NAME => Some((ops::delete_v5_tiers_by_tier::AUTH, Some(AdminAction::SetTierAction))),
        ops::delete_v5_uploads_by_upload::NAME => Some((ops::delete_v5_uploads_by_upload::AUTH, None)),
        ops::delete_v5_users_by_user::NAME => {
            Some((ops::delete_v5_users_by_user::AUTH, Some(AdminAction::DeleteUserAdminAction)))
        }
        ops::get_media_v5_artifacts_by_artifact::NAME => Some((ops::get_media_v5_artifacts_by_artifact::AUTH, None)),
        ops::get_v5_access_keys::NAME => Some((ops::get_v5_access_keys::AUTH, Some(AdminAction::ListServiceAccountsAdminAction))),
        ops::get_v5_access_keys_by_key::NAME => {
            Some((ops::get_v5_access_keys_by_key::AUTH, Some(AdminAction::ListServiceAccountsAdminAction)))
        }
        ops::get_v5_artifacts_by_artifact::NAME => Some((ops::get_v5_artifacts_by_artifact::AUTH, None)),
        ops::get_v5_audit_targets::NAME => Some((ops::get_v5_audit_targets::AUTH, Some(AdminAction::GetBucketTargetAction))),
        ops::get_v5_background_heal::NAME => Some((ops::get_v5_background_heal::AUTH, Some(AdminAction::HealAdminAction))),
        ops::get_v5_batch_jobs::NAME => Some((ops::get_v5_batch_jobs::AUTH, Some(AdminAction::ListBatchJobsAction))),
        ops::get_v5_batch_jobs_by_job::NAME => {
            Some((ops::get_v5_batch_jobs_by_job::AUTH, Some(AdminAction::DescribeBatchJobAction)))
        }
        ops::get_v5_batch_jobs_by_job_status::NAME => {
            Some((ops::get_v5_batch_jobs_by_job_status::AUTH, Some(AdminAction::DescribeBatchJobAction)))
        }
        ops::get_v5_bucket_engines::NAME => Some((ops::get_v5_bucket_engines::AUTH, None)),
        ops::get_v5_bucket_summaries::NAME => Some((ops::get_v5_bucket_summaries::AUTH, None)),
        // Vector bucket and index names are not S3 resources. The handler binds
        // the native vector actions to the live index and bucket incarnation.
        ops::get_v5_cluster::NAME => Some((ops::get_v5_cluster::AUTH, Some(AdminAction::ServerInfoAdminAction))),
        ops::get_v5_cluster_snapshot::NAME => Some((ops::get_v5_cluster_snapshot::AUTH, None)),
        ops::get_v5_config_revisions::NAME => {
            Some((ops::get_v5_config_revisions::AUTH, Some(AdminAction::ConfigUpdateAdminAction)))
        }
        ops::get_v5_config_schemas_by_schema::NAME => {
            Some((ops::get_v5_config_schemas_by_schema::AUTH, Some(AdminAction::ConfigUpdateAdminAction)))
        }
        ops::get_v5_config_sections_by_section::NAME => {
            Some((ops::get_v5_config_sections_by_section::AUTH, Some(AdminAction::ConfigUpdateAdminAction)))
        }
        ops::get_v5_configuration::NAME => Some((ops::get_v5_configuration::AUTH, Some(AdminAction::ConfigUpdateAdminAction))),
        ops::get_v5_configuration_directives::NAME => {
            Some((ops::get_v5_configuration_directives::AUTH, Some(AdminAction::ConfigUpdateAdminAction)))
        }
        ops::get_v5_data_usage::NAME => Some((ops::get_v5_data_usage::AUTH, None)),
        ops::get_v5_decommissions::NAME => Some((ops::get_v5_decommissions::AUTH, None)),
        ops::get_v5_delete_residue_inspection::NAME => {
            Some((ops::get_v5_delete_residue_inspection::AUTH, Some(AdminAction::HealAdminAction)))
        }
        ops::get_v5_delete_residues::NAME => Some((ops::get_v5_delete_residues::AUTH, Some(AdminAction::HealAdminAction))),
        ops::get_v5_delete_residues_by_residue::NAME => {
            Some((ops::get_v5_delete_residues_by_residue::AUTH, Some(AdminAction::HealAdminAction)))
        }
        ops::get_v5_expiry_status::NAME => Some((ops::get_v5_expiry_status::AUTH, Some(AdminAction::ServerInfoAdminAction))),
        ops::get_v5_extension_instances::NAME => {
            Some((ops::get_v5_extension_instances::AUTH, Some(AdminAction::GetBucketTargetAction)))
        }
        ops::get_v5_extensions::NAME => Some((ops::get_v5_extensions::AUTH, Some(AdminAction::ServerInfoAdminAction))),
        ops::get_v5_gateway_key_inventory::NAME => {
            Some((ops::get_v5_gateway_key_inventory::AUTH, Some(AdminAction::InspectDataAction)))
        }
        ops::get_v5_groups::NAME => Some((ops::get_v5_groups::AUTH, Some(AdminAction::ListGroupsAdminAction))),
        ops::get_v5_groups_by_group::NAME => Some((ops::get_v5_groups_by_group::AUTH, Some(AdminAction::GetGroupAdminAction))),
        ops::get_v5_heal_jobs_by_job::NAME => Some((ops::get_v5_heal_jobs_by_job::AUTH, Some(AdminAction::HealAdminAction))),
        ops::get_v5_heal_responsibilities::NAME => {
            Some((ops::get_v5_heal_responsibilities::AUTH, Some(AdminAction::HealAdminAction)))
        }
        ops::get_v5_heal_summary::NAME => Some((ops::get_v5_heal_summary::AUTH, Some(AdminAction::HealAdminAction))),
        ops::get_v5_health_report::NAME => Some((ops::get_v5_health_report::AUTH, Some(AdminAction::HealthInfoAdminAction))),
        ops::get_v5_identity_providers::NAME => {
            Some((ops::get_v5_identity_providers::AUTH, Some(AdminAction::ServerInfoAdminAction)))
        }
        ops::get_v5_identity_providers_by_provider::NAME => {
            Some((ops::get_v5_identity_providers_by_provider::AUTH, Some(AdminAction::ServerInfoAdminAction)))
        }
        ops::get_v5_integrity_readiness::NAME => {
            Some((ops::get_v5_integrity_readiness::AUTH, Some(AdminAction::ServerInfoAdminAction)))
        }
        ops::get_v5_kms::NAME => Some((ops::get_v5_kms::AUTH, None)),
        ops::get_v5_kms_backup_status::NAME => Some((ops::get_v5_kms_backup_status::AUTH, None)),
        ops::get_v5_kms_config::NAME => Some((ops::get_v5_kms_config::AUTH, None)),
        ops::get_v5_kms_keys::NAME => Some((ops::get_v5_kms_keys::AUTH, None)),
        ops::get_v5_kms_keys_by_key::NAME => Some((ops::get_v5_kms_keys_by_key::AUTH, None)),
        ops::get_v5_kms_local_backup_status::NAME => Some((ops::get_v5_kms_local_backup_status::AUTH, None)),
        ops::get_v5_kms_rekey_status::NAME => Some((ops::get_v5_kms_rekey_status::AUTH, None)),
        ops::get_v5_kms_status::NAME => Some((ops::get_v5_kms_status::AUTH, None)),
        ops::get_v5_legacy_replica_metadata::NAME => {
            Some((ops::get_v5_legacy_replica_metadata::AUTH, Some(AdminAction::ReplicationDiff)))
        }
        ops::get_v5_locks::NAME => Some((ops::get_v5_locks::AUTH, Some(AdminAction::TopLocksAdminAction))),
        ops::get_v5_log_entries::NAME => Some((ops::get_v5_log_entries::AUTH, Some(AdminAction::ConsoleLogAdminAction))),
        ops::get_v5_metric_samples::NAME => Some((ops::get_v5_metric_samples::AUTH, Some(AdminAction::GetMetricsAction))),
        ops::get_v5_module_switches::NAME => Some((ops::get_v5_module_switches::AUTH, Some(AdminAction::ServerInfoAdminAction))),
        ops::get_v5_nodes_by_node_heal_responsibilities::NAME => {
            Some((ops::get_v5_nodes_by_node_heal_responsibilities::AUTH, Some(AdminAction::HealAdminAction)))
        }
        ops::get_v5_nodes_by_node_heal_responsibilities_by_responsibility::NAME => Some((
            ops::get_v5_nodes_by_node_heal_responsibilities_by_responsibility::AUTH,
            Some(AdminAction::HealAdminAction),
        )),
        ops::get_v5_notification_targets::NAME => {
            Some((ops::get_v5_notification_targets::AUTH, Some(AdminAction::GetBucketTargetAction)))
        }
        ops::get_v5_notification_targets_by_target_subscriptions::NAME => Some((
            ops::get_v5_notification_targets_by_target_subscriptions::AUTH,
            Some(AdminAction::GetBucketTargetAction),
        )),
        ops::get_v5_object_data_cache::NAME => {
            Some((ops::get_v5_object_data_cache::AUTH, Some(AdminAction::ServerInfoAdminAction)))
        }
        ops::get_v5_oidc_runtime::NAME => Some((ops::get_v5_oidc_runtime::AUTH, Some(AdminAction::ServerInfoAdminAction))),
        ops::get_v5_operations::NAME => Some((ops::get_v5_operations::AUTH, None)),
        ops::get_v5_operations_by_operation::NAME => Some((ops::get_v5_operations_by_operation::AUTH, None)),
        ops::get_v5_operations_by_operation_results::NAME => Some((ops::get_v5_operations_by_operation_results::AUTH, None)),
        ops::get_v5_plugin_delegations_by_delegation::NAME => Some((
            ops::get_v5_plugin_delegations_by_delegation::AUTH,
            Some(AdminAction::GetPluginDelegationAction),
        )),
        ops::get_v5_plugin_delegations_by_delegation_runs::NAME => Some((
            ops::get_v5_plugin_delegations_by_delegation_runs::AUTH,
            Some(AdminAction::ListPluginRunsAction),
        )),
        ops::get_v5_plugin_delegations_by_delegation_runs_by_run::NAME => Some((
            ops::get_v5_plugin_delegations_by_delegation_runs_by_run::AUTH,
            Some(AdminAction::GetPluginRunAction),
        )),
        ops::get_v5_plugin_delegations_by_delegation_runs_by_run_events::NAME => Some((
            ops::get_v5_plugin_delegations_by_delegation_runs_by_run_events::AUTH,
            Some(AdminAction::ListPluginRunsAction),
        )),
        ops::get_v5_plugin_instances::NAME => {
            Some((ops::get_v5_plugin_instances::AUTH, Some(AdminAction::GetBucketTargetAction)))
        }
        ops::get_v5_plugin_instances_by_instance::NAME => {
            Some((ops::get_v5_plugin_instances_by_instance::AUTH, Some(AdminAction::GetBucketTargetAction)))
        }
        ops::get_v5_plugins::NAME => Some((ops::get_v5_plugins::AUTH, Some(AdminAction::ServerInfoAdminAction))),
        ops::get_v5_policies::NAME => Some((ops::get_v5_policies::AUTH, Some(AdminAction::ListUserPoliciesAdminAction))),
        ops::get_v5_policies_by_policy::NAME => {
            Some((ops::get_v5_policies_by_policy::AUTH, Some(AdminAction::GetPolicyAdminAction)))
        }
        ops::get_v5_pool_maintenance::NAME => Some((ops::get_v5_pool_maintenance::AUTH, None)),
        ops::get_v5_pools::NAME => Some((ops::get_v5_pools::AUTH, None)),
        ops::get_v5_pools_by_pool::NAME => Some((ops::get_v5_pools_by_pool::AUTH, None)),
        ops::get_v5_profiling_status::NAME => Some((ops::get_v5_profiling_status::AUTH, Some(AdminAction::ProfilingAdminAction))),
        ops::get_v5_rebalance::NAME => Some((ops::get_v5_rebalance::AUTH, Some(AdminAction::RebalanceAdminAction))),
        ops::get_v5_recovery_records::NAME => Some((ops::get_v5_recovery_records::AUTH, Some(AdminAction::ListTierAction))),
        ops::get_v5_recovery_records_by_record::NAME => {
            Some((ops::get_v5_recovery_records_by_record::AUTH, Some(AdminAction::ListTierAction)))
        }
        ops::get_v5_release_info::NAME => Some((ops::get_v5_release_info::AUTH, Some(AdminAction::ServerInfoAdminAction))),
        ops::get_v5_replacement_recovery::NAME => {
            Some((ops::get_v5_replacement_recovery::AUTH, Some(AdminAction::HealAdminAction)))
        }
        ops::get_v5_replication_failures::NAME => {
            Some((ops::get_v5_replication_failures::AUTH, Some(AdminAction::ReplicationDiff)))
        }
        ops::get_v5_replication_metrics::NAME => {
            Some((ops::get_v5_replication_metrics::AUTH, Some(AdminAction::GetReplicationMetricsAction)))
        }
        ops::get_v5_runtime_capabilities::NAME => {
            Some((ops::get_v5_runtime_capabilities::AUTH, Some(AdminAction::ServerInfoAdminAction)))
        }
        ops::get_v5_scanner::NAME => Some((ops::get_v5_scanner::AUTH, Some(AdminAction::ServerInfoAdminAction))),
        ops::get_v5_scanner_config::NAME => Some((ops::get_v5_scanner_config::AUTH, Some(AdminAction::ServerInfoAdminAction))),
        ops::get_v5_scanner_progress::NAME => {
            Some((ops::get_v5_scanner_progress::AUTH, Some(AdminAction::ServerInfoAdminAction)))
        }
        ops::get_v5_server_license::NAME => Some((ops::get_v5_server_license::AUTH, Some(AdminAction::ServerInfoAdminAction))),
        ops::get_v5_service_accounts::NAME => {
            Some((ops::get_v5_service_accounts::AUTH, Some(AdminAction::ListServiceAccountsAdminAction)))
        }
        ops::get_v5_service_accounts_by_service_account::NAME => Some((
            ops::get_v5_service_accounts_by_service_account::AUTH,
            Some(AdminAction::ListServiceAccountsAdminAction),
        )),
        ops::get_v5_site_replication::NAME => {
            Some((ops::get_v5_site_replication::AUTH, Some(AdminAction::SiteReplicationInfoAction)))
        }
        ops::get_v5_site_replication_admin_endpoint::NAME => Some((
            ops::get_v5_site_replication_admin_endpoint::AUTH,
            Some(AdminAction::SiteReplicationAddAction),
        )),
        ops::get_v5_site_replication_metadata::NAME => {
            Some((ops::get_v5_site_replication_metadata::AUTH, Some(AdminAction::SiteReplicationInfoAction)))
        }
        ops::get_v5_site_replication_removal_capabilities::NAME => Some((
            ops::get_v5_site_replication_removal_capabilities::AUTH,
            Some(AdminAction::SiteReplicationRemoveAction),
        )),
        ops::get_v5_site_replication_repair_status::NAME => Some((
            ops::get_v5_site_replication_repair_status::AUTH,
            Some(AdminAction::SiteReplicationOperationAction),
        )),
        ops::get_v5_site_replication_status::NAME => {
            Some((ops::get_v5_site_replication_status::AUTH, Some(AdminAction::SiteReplicationInfoAction)))
        }
        ops::get_v5_site_resyncs_by_resync::NAME => {
            Some((ops::get_v5_site_resyncs_by_resync::AUTH, Some(AdminAction::SiteReplicationResyncAction)))
        }
        ops::get_v5_storage::NAME => Some((ops::get_v5_storage::AUTH, Some(AdminAction::StorageInfoAdminAction))),
        ops::get_v5_temporary_accounts_by_temporary_account::NAME => Some((
            ops::get_v5_temporary_accounts_by_temporary_account::AUTH,
            Some(AdminAction::ListTemporaryAccountsAdminAction),
        )),
        ops::get_v5_tier_stats::NAME => Some((ops::get_v5_tier_stats::AUTH, Some(AdminAction::ListTierAction))),
        ops::get_v5_tiers::NAME => Some((ops::get_v5_tiers::AUTH, Some(AdminAction::ListTierAction))),
        ops::get_v5_tiers_by_tier_deletion_check::NAME => {
            Some((ops::get_v5_tiers_by_tier_deletion_check::AUTH, Some(AdminAction::ListTierAction)))
        }
        ops::get_v5_tiers_by_tier_latest_mutation::NAME => {
            Some((ops::get_v5_tiers_by_tier_latest_mutation::AUTH, Some(AdminAction::ListTierAction)))
        }
        ops::get_v5_tiers_by_tier_mutations_by_mutation::NAME => {
            Some((ops::get_v5_tiers_by_tier_mutations_by_mutation::AUTH, Some(AdminAction::ListTierAction)))
        }
        ops::get_v5_tls_certificate::NAME => {
            Some((ops::get_v5_tls_certificate::AUTH, Some(AdminAction::TLSCertificateStatusAdminAction)))
        }
        ops::get_v5_tls_diagnostics::NAME => Some((ops::get_v5_tls_diagnostics::AUTH, Some(AdminAction::ProfilingAdminAction))),
        ops::get_v5_top_locks::NAME => Some((ops::get_v5_top_locks::AUTH, Some(AdminAction::TopLocksAdminAction))),
        ops::get_v5_trace_entries::NAME => Some((ops::get_v5_trace_entries::AUTH, Some(AdminAction::TraceAdminAction))),
        ops::get_v5_transition_jobs_by_job::NAME => {
            Some((ops::get_v5_transition_jobs_by_job::AUTH, Some(AdminAction::SetTierAction)))
        }
        ops::get_v5_transition_state::NAME => Some((ops::get_v5_transition_state::AUTH, Some(AdminAction::ListTierAction))),
        ops::get_v5_transition_transactions_by_transaction::NAME => Some((
            ops::get_v5_transition_transactions_by_transaction::AUTH,
            Some(AdminAction::ListTierAction),
        )),
        ops::get_v5_uploads_by_upload::NAME => Some((ops::get_v5_uploads_by_upload::AUTH, None)),
        ops::get_v5_usage_recovery_intents_by_intent::NAME => Some((
            ops::get_v5_usage_recovery_intents_by_intent::AUTH,
            Some(AdminAction::ConfigUpdateAdminAction),
        )),
        ops::get_v5_users::NAME => Some((ops::get_v5_users::AUTH, Some(AdminAction::ListUsersAdminAction))),
        ops::get_v5_users_by_user::NAME => Some((ops::get_v5_users_by_user::AUTH, Some(AdminAction::GetUserAdminAction))),
        ops::get_v5_users_by_user_mfa::NAME => Some((ops::get_v5_users_by_user_mfa::AUTH, Some(AdminAction::GetUserAdminAction))),
        ops::patch_v5_audit_targets_by_target::NAME => {
            Some((ops::patch_v5_audit_targets_by_target::AUTH, Some(AdminAction::SetBucketTargetAction)))
        }
        ops::patch_v5_config_sections_by_section::NAME => {
            Some((ops::patch_v5_config_sections_by_section::AUTH, Some(AdminAction::ConfigUpdateAdminAction)))
        }
        ops::patch_v5_configuration::NAME => {
            Some((ops::patch_v5_configuration::AUTH, Some(AdminAction::ConfigUpdateAdminAction)))
        }
        ops::patch_v5_identity_providers_by_provider::NAME => Some((
            ops::patch_v5_identity_providers_by_provider::AUTH,
            Some(AdminAction::ConfigUpdateAdminAction),
        )),
        ops::patch_v5_kms_config::NAME => Some((ops::patch_v5_kms_config::AUTH, None)),
        ops::patch_v5_kms_keys_by_key::NAME => Some((ops::patch_v5_kms_keys_by_key::AUTH, None)),
        ops::patch_v5_module_switches::NAME => {
            Some((ops::patch_v5_module_switches::AUTH, Some(AdminAction::ConfigUpdateAdminAction)))
        }
        ops::patch_v5_notification_targets_by_target::NAME => Some((
            ops::patch_v5_notification_targets_by_target::AUTH,
            Some(AdminAction::SetBucketTargetAction),
        )),
        ops::patch_v5_plugin_instances_by_instance::NAME => {
            Some((ops::patch_v5_plugin_instances_by_instance::AUTH, Some(AdminAction::SetBucketTargetAction)))
        }
        ops::patch_v5_policies_by_policy::NAME => {
            Some((ops::patch_v5_policies_by_policy::AUTH, Some(AdminAction::CreatePolicyAdminAction)))
        }
        ops::patch_v5_replication_sites_by_site::NAME => {
            Some((ops::patch_v5_replication_sites_by_site::AUTH, Some(AdminAction::SiteReplicationAddAction)))
        }
        ops::patch_v5_service_accounts_by_service_account::NAME => {
            Some((ops::patch_v5_service_accounts_by_service_account::AUTH, None))
        }
        ops::patch_v5_site_replication::NAME => {
            Some((ops::patch_v5_site_replication::AUTH, Some(AdminAction::SiteReplicationAddAction)))
        }
        ops::patch_v5_storage_units::NAME => {
            Some((ops::patch_v5_storage_units::AUTH, Some(AdminAction::ConfigUpdateAdminAction)))
        }
        ops::patch_v5_tiers_by_tier::NAME => Some((ops::patch_v5_tiers_by_tier::AUTH, Some(AdminAction::SetTierAction))),
        ops::post_v5_access_keys_revoke_sessions::NAME => Some((
            ops::post_v5_access_keys_revoke_sessions::AUTH,
            Some(AdminAction::RemoveServiceAccountAdminAction),
        )),
        ops::post_v5_access_keys_search::NAME => {
            Some((ops::post_v5_access_keys_search::AUTH, Some(AdminAction::ListServiceAccountsAdminAction)))
        }
        ops::post_v5_audit_targets::NAME => Some((ops::post_v5_audit_targets::AUTH, Some(AdminAction::SetBucketTargetAction))),
        ops::post_v5_batch_jobs::NAME => Some((ops::post_v5_batch_jobs::AUTH, Some(AdminAction::StartBatchJobAction))),
        ops::post_v5_batch_jobs_by_job_cancel::NAME => {
            Some((ops::post_v5_batch_jobs_by_job_cancel::AUTH, Some(AdminAction::CancelBatchJobAction)))
        }
        ops::post_v5_bucket_metadata_exports::NAME => Some((ops::post_v5_bucket_metadata_exports::AUTH, None)),
        ops::post_v5_bucket_metadata_imports::NAME => Some((ops::post_v5_bucket_metadata_imports::AUTH, None)),
        ops::post_v5_bucket_setups_by_setup_resume::NAME => Some((ops::post_v5_bucket_setups_by_setup_resume::AUTH, None)),
        ops::post_v5_buckets_migrate_quota_protocol::NAME => Some((
            ops::post_v5_buckets_migrate_quota_protocol::AUTH,
            Some(AdminAction::SetBucketQuotaAdminAction),
        )),
        ops::post_v5_buckets_provision::NAME => Some((ops::post_v5_buckets_provision::AUTH, None)),
        ops::post_v5_cluster_start_rebalance::NAME => {
            Some((ops::post_v5_cluster_start_rebalance::AUTH, Some(AdminAction::RebalanceAdminAction)))
        }
        ops::post_v5_config_revisions_by_revision_restore::NAME => Some((
            ops::post_v5_config_revisions_by_revision_restore::AUTH,
            Some(AdminAction::ConfigUpdateAdminAction),
        )),
        ops::post_v5_config_revisions_purge::NAME => {
            Some((ops::post_v5_config_revisions_purge::AUTH, Some(AdminAction::ConfigUpdateAdminAction)))
        }
        ops::post_v5_config_sections_by_section_reset::NAME => Some((
            ops::post_v5_config_sections_by_section_reset::AUTH,
            Some(AdminAction::ConfigUpdateAdminAction),
        )),
        ops::post_v5_decommissions::NAME => Some((ops::post_v5_decommissions::AUTH, Some(AdminAction::DecommissionAdminAction))),
        ops::post_v5_decommissions_by_decommission_cancel::NAME => Some((
            ops::post_v5_decommissions_by_decommission_cancel::AUTH,
            Some(AdminAction::DecommissionAdminAction),
        )),
        ops::post_v5_decommissions_by_decommission_clear::NAME => Some((
            ops::post_v5_decommissions_by_decommission_clear::AUTH,
            Some(AdminAction::DecommissionAdminAction),
        )),
        ops::post_v5_delete_residues_by_residue_discard::NAME => {
            Some((ops::post_v5_delete_residues_by_residue_discard::AUTH, Some(AdminAction::HealAdminAction)))
        }
        ops::post_v5_diagnostic_reports::NAME => {
            Some((ops::post_v5_diagnostic_reports::AUTH, Some(AdminAction::HealthInfoAdminAction)))
        }
        ops::post_v5_groups::NAME => Some((ops::post_v5_groups::AUTH, Some(AdminAction::AddUserToGroupAdminAction))),
        ops::post_v5_groups_batch_modify_members::NAME => Some((ops::post_v5_groups_batch_modify_members::AUTH, None)),
        ops::post_v5_groups_by_group_add_members::NAME => Some((
            ops::post_v5_groups_by_group_add_members::AUTH,
            Some(AdminAction::AddUserToGroupAdminAction),
        )),
        ops::post_v5_groups_by_group_disable::NAME => {
            Some((ops::post_v5_groups_by_group_disable::AUTH, Some(AdminAction::DisableGroupAdminAction)))
        }
        ops::post_v5_groups_by_group_enable::NAME => {
            Some((ops::post_v5_groups_by_group_enable::AUTH, Some(AdminAction::EnableGroupAdminAction)))
        }
        ops::post_v5_groups_by_group_remove_members::NAME => Some((
            ops::post_v5_groups_by_group_remove_members::AUTH,
            Some(AdminAction::RemoveUserFromGroupAdminAction),
        )),
        ops::post_v5_heal_jobs::NAME => Some((ops::post_v5_heal_jobs::AUTH, Some(AdminAction::HealAdminAction))),
        ops::post_v5_heal_jobs_by_job_cancel::NAME => {
            Some((ops::post_v5_heal_jobs_by_job_cancel::AUTH, Some(AdminAction::HealAdminAction)))
        }
        ops::post_v5_heal_responsibilities_by_responsibility_accept_unverified_risk::NAME => Some((
            ops::post_v5_heal_responsibilities_by_responsibility_accept_unverified_risk::AUTH,
            Some(AdminAction::HealAdminAction),
        )),
        ops::post_v5_heal_responsibilities_by_responsibility_recheck::NAME => Some((
            ops::post_v5_heal_responsibilities_by_responsibility_recheck::AUTH,
            Some(AdminAction::HealAdminAction),
        )),
        ops::post_v5_heal_responsibilities_by_responsibility_refresh::NAME => Some((
            ops::post_v5_heal_responsibilities_by_responsibility_refresh::AUTH,
            Some(AdminAction::HealAdminAction),
        )),
        ops::post_v5_iam_exports::NAME => Some((ops::post_v5_iam_exports::AUTH, Some(AdminAction::ExportIAMAction))),
        ops::post_v5_iam_imports::NAME => Some((ops::post_v5_iam_imports::AUTH, Some(AdminAction::ImportIAMAction))),
        ops::post_v5_identity_providers::NAME => {
            Some((ops::post_v5_identity_providers::AUTH, Some(AdminAction::ConfigUpdateAdminAction)))
        }
        ops::post_v5_identity_providers_by_provider_revoke_tokens::NAME => Some((
            ops::post_v5_identity_providers_by_provider_revoke_tokens::AUTH,
            Some(AdminAction::RemoveServiceAccountAdminAction),
        )),
        ops::post_v5_identity_providers_validate::NAME => {
            Some((ops::post_v5_identity_providers_validate::AUTH, Some(AdminAction::ServerInfoAdminAction)))
        }
        ops::post_v5_inspection_archives::NAME => {
            Some((ops::post_v5_inspection_archives::AUTH, Some(AdminAction::InspectDataAction)))
        }
        ops::post_v5_kms_backups::NAME => Some((ops::post_v5_kms_backups::AUTH, None)),
        ops::post_v5_kms_clear_cache::NAME => Some((ops::post_v5_kms_clear_cache::AUTH, None)),
        ops::post_v5_kms_configure::NAME => Some((ops::post_v5_kms_configure::AUTH, None)),
        ops::post_v5_kms_keys::NAME => Some((ops::post_v5_kms_keys::AUTH, None)),
        ops::post_v5_kms_keys_by_key_add_tags::NAME => Some((ops::post_v5_kms_keys_by_key_add_tags::AUTH, None)),
        ops::post_v5_kms_keys_by_key_cancel_deletion::NAME => Some((ops::post_v5_kms_keys_by_key_cancel_deletion::AUTH, None)),
        ops::post_v5_kms_keys_by_key_destroy::NAME => Some((ops::post_v5_kms_keys_by_key_destroy::AUTH, None)),
        ops::post_v5_kms_keys_by_key_disable::NAME => Some((ops::post_v5_kms_keys_by_key_disable::AUTH, None)),
        ops::post_v5_kms_keys_by_key_enable::NAME => Some((ops::post_v5_kms_keys_by_key_enable::AUTH, None)),
        ops::post_v5_kms_keys_by_key_generate_data_key::NAME => {
            Some((ops::post_v5_kms_keys_by_key_generate_data_key::AUTH, None))
        }
        ops::post_v5_kms_keys_by_key_remove_tags::NAME => Some((ops::post_v5_kms_keys_by_key_remove_tags::AUTH, None)),
        ops::post_v5_kms_keys_by_key_rotate::NAME => Some((ops::post_v5_kms_keys_by_key_rotate::AUTH, None)),
        ops::post_v5_kms_keys_by_key_schedule_deletion::NAME => {
            Some((ops::post_v5_kms_keys_by_key_schedule_deletion::AUTH, None))
        }
        ops::post_v5_kms_local_backups::NAME => Some((ops::post_v5_kms_local_backups::AUTH, None)),
        ops::post_v5_kms_local_restores::NAME => Some((ops::post_v5_kms_local_restores::AUTH, None)),
        ops::post_v5_kms_local_restores_abort::NAME => Some((ops::post_v5_kms_local_restores_abort::AUTH, None)),
        ops::post_v5_kms_local_restores_validate::NAME => Some((ops::post_v5_kms_local_restores_validate::AUTH, None)),
        ops::post_v5_kms_reconfigure::NAME => Some((ops::post_v5_kms_reconfigure::AUTH, None)),
        ops::post_v5_kms_rekey::NAME => Some((ops::post_v5_kms_rekey::AUTH, None)),
        ops::post_v5_kms_reload::NAME => Some((ops::post_v5_kms_reload::AUTH, None)),
        ops::post_v5_kms_restores::NAME => Some((ops::post_v5_kms_restores::AUTH, None)),
        ops::post_v5_kms_restores_by_restore_abort::NAME => Some((ops::post_v5_kms_restores_by_restore_abort::AUTH, None)),
        ops::post_v5_kms_restores_validate::NAME => Some((ops::post_v5_kms_restores_validate::AUTH, None)),
        ops::post_v5_kms_start::NAME => Some((ops::post_v5_kms_start::AUTH, None)),
        ops::post_v5_kms_stop::NAME => Some((ops::post_v5_kms_stop::AUTH, None)),
        ops::post_v5_legacy_replica_metadata_repair::NAME => Some((ops::post_v5_legacy_replica_metadata_repair::AUTH, None)),
        ops::post_v5_locks_by_lock_force_unlock::NAME => {
            Some((ops::post_v5_locks_by_lock_force_unlock::AUTH, Some(AdminAction::ForceUnlockAdminAction)))
        }
        ops::post_v5_nodes_by_node_freeze::NAME => {
            Some((ops::post_v5_nodes_by_node_freeze::AUTH, Some(AdminAction::ServiceFreezeAdminAction)))
        }
        ops::post_v5_nodes_by_node_heal_responsibilities_by_responsibility_accept_unverified_risk::NAME => Some((
            ops::post_v5_nodes_by_node_heal_responsibilities_by_responsibility_accept_unverified_risk::AUTH,
            Some(AdminAction::HealAdminAction),
        )),
        ops::post_v5_nodes_by_node_heal_responsibilities_by_responsibility_recheck::NAME => Some((
            ops::post_v5_nodes_by_node_heal_responsibilities_by_responsibility_recheck::AUTH,
            Some(AdminAction::HealAdminAction),
        )),
        ops::post_v5_nodes_by_node_heal_responsibilities_by_responsibility_refresh::NAME => Some((
            ops::post_v5_nodes_by_node_heal_responsibilities_by_responsibility_refresh::AUTH,
            Some(AdminAction::HealAdminAction),
        )),
        ops::post_v5_nodes_by_node_restart::NAME => {
            Some((ops::post_v5_nodes_by_node_restart::AUTH, Some(AdminAction::ServiceRestartAdminAction)))
        }
        ops::post_v5_nodes_by_node_stop::NAME => {
            Some((ops::post_v5_nodes_by_node_stop::AUTH, Some(AdminAction::ServiceStopAdminAction)))
        }
        ops::post_v5_nodes_by_node_unfreeze::NAME => {
            Some((ops::post_v5_nodes_by_node_unfreeze::AUTH, Some(AdminAction::ServiceFreezeAdminAction)))
        }
        ops::post_v5_notification_targets::NAME => {
            Some((ops::post_v5_notification_targets::AUTH, Some(AdminAction::SetBucketTargetAction)))
        }
        ops::post_v5_object_data_cache_flush::NAME => {
            Some((ops::post_v5_object_data_cache_flush::AUTH, Some(AdminAction::ConfigUpdateAdminAction)))
        }
        ops::post_v5_object_transfers::NAME => Some((ops::post_v5_object_transfers::AUTH, None)),
        ops::post_v5_object_zip_downloads::NAME => Some((ops::post_v5_object_zip_downloads::AUTH, None)),
        ops::post_v5_operations_by_operation_cancel::NAME => Some((ops::post_v5_operations_by_operation_cancel::AUTH, None)),
        ops::post_v5_plugin_delegations::NAME => {
            Some((ops::post_v5_plugin_delegations::AUTH, Some(AdminAction::CreatePluginDelegationAction)))
        }
        ops::post_v5_plugin_delegations_by_delegation_issue_attempt::NAME => Some((
            ops::post_v5_plugin_delegations_by_delegation_issue_attempt::AUTH,
            Some(AdminAction::IssuePluginAttemptAction),
        )),
        ops::post_v5_plugin_delegations_by_delegation_revoke::NAME => Some((
            ops::post_v5_plugin_delegations_by_delegation_revoke::AUTH,
            Some(AdminAction::RevokePluginDelegationAction),
        )),
        ops::post_v5_plugin_delegations_by_delegation_runs::NAME => Some((
            ops::post_v5_plugin_delegations_by_delegation_runs::AUTH,
            Some(AdminAction::SubmitPluginJobAction),
        )),
        ops::post_v5_plugin_delegations_by_delegation_runs_by_run_cancel::NAME => Some((
            ops::post_v5_plugin_delegations_by_delegation_runs_by_run_cancel::AUTH,
            Some(AdminAction::CancelPluginRunAction),
        )),
        ops::post_v5_plugin_delegations_by_delegation_runs_by_run_replay::NAME => Some((
            ops::post_v5_plugin_delegations_by_delegation_runs_by_run_replay::AUTH,
            Some(AdminAction::ReplayPluginRunAction),
        )),
        ops::post_v5_plugin_instances::NAME => {
            Some((ops::post_v5_plugin_instances::AUTH, Some(AdminAction::SetBucketTargetAction)))
        }
        ops::post_v5_policies::NAME => Some((ops::post_v5_policies::AUTH, Some(AdminAction::CreatePolicyAdminAction))),
        ops::post_v5_policy_bindings_attach::NAME => {
            Some((ops::post_v5_policy_bindings_attach::AUTH, Some(AdminAction::AttachPolicyAdminAction)))
        }
        ops::post_v5_policy_bindings_batch_replace::NAME => Some((
            ops::post_v5_policy_bindings_batch_replace::AUTH,
            Some(AdminAction::AttachPolicyAdminAction),
        )),
        ops::post_v5_policy_bindings_detach::NAME => {
            Some((ops::post_v5_policy_bindings_detach::AUTH, Some(AdminAction::AttachPolicyAdminAction)))
        }
        ops::post_v5_policy_bindings_replace::NAME => {
            Some((ops::post_v5_policy_bindings_replace::AUTH, Some(AdminAction::AttachPolicyAdminAction)))
        }
        ops::post_v5_policy_bindings_search::NAME => Some((ops::post_v5_policy_bindings_search::AUTH, None)),
        ops::post_v5_pools_check_config::NAME => {
            Some((ops::post_v5_pools_check_config::AUTH, Some(AdminAction::DecommissionAdminAction)))
        }
        ops::post_v5_pools_enter_maintenance::NAME => {
            Some((ops::post_v5_pools_enter_maintenance::AUTH, Some(AdminAction::DecommissionAdminAction)))
        }
        ops::post_v5_pools_exit_maintenance::NAME => {
            Some((ops::post_v5_pools_exit_maintenance::AUTH, Some(AdminAction::DecommissionAdminAction)))
        }
        ops::post_v5_pools_preflight_reload::NAME => {
            Some((ops::post_v5_pools_preflight_reload::AUTH, Some(AdminAction::DecommissionAdminAction)))
        }
        ops::post_v5_pools_reload::NAME => Some((ops::post_v5_pools_reload::AUTH, Some(AdminAction::DecommissionAdminAction))),
        ops::post_v5_profiles::NAME => Some((ops::post_v5_profiles::AUTH, Some(AdminAction::ProfilingAdminAction))),
        ops::post_v5_profiles_by_profile_stop::NAME => {
            Some((ops::post_v5_profiles_by_profile_stop::AUTH, Some(AdminAction::ProfilingAdminAction)))
        }
        ops::post_v5_recovery_records_by_record_abandon_remote_cleanup::NAME => Some((
            ops::post_v5_recovery_records_by_record_abandon_remote_cleanup::AUTH,
            Some(AdminAction::SetTierAction),
        )),
        ops::post_v5_recovery_records_by_record_export::NAME => {
            Some((ops::post_v5_recovery_records_by_record_export::AUTH, Some(AdminAction::SetTierAction)))
        }
        ops::post_v5_recovery_records_by_record_retry_transition::NAME => Some((
            ops::post_v5_recovery_records_by_record_retry_transition::AUTH,
            Some(AdminAction::SetTierAction),
        )),
        ops::post_v5_replication_diffs::NAME => Some((ops::post_v5_replication_diffs::AUTH, None)),
        ops::post_v5_scanner_reset_cycle::NAME => {
            Some((ops::post_v5_scanner_reset_cycle::AUTH, Some(AdminAction::ConfigUpdateAdminAction)))
        }
        ops::post_v5_scanner_reset_usage::NAME => {
            Some((ops::post_v5_scanner_reset_usage::AUTH, Some(AdminAction::ConfigUpdateAdminAction)))
        }
        ops::post_v5_server_license_import::NAME => {
            Some((ops::post_v5_server_license_import::AUTH, Some(AdminAction::ConfigUpdateAdminAction)))
        }
        ops::post_v5_service_accounts::NAME => {
            Some((ops::post_v5_service_accounts::AUTH, Some(AdminAction::CreateServiceAccountAdminAction)))
        }
        ops::post_v5_service_accounts_batch_delete::NAME => Some((ops::post_v5_service_accounts_batch_delete::AUTH, None)),
        ops::post_v5_service_accounts_by_service_account_rotate_secret::NAME => {
            Some((ops::post_v5_service_accounts_by_service_account_rotate_secret::AUTH, None))
        }
        ops::post_v5_service_accounts_issue::NAME => Some((
            ops::post_v5_service_accounts_issue::AUTH,
            Some(AdminAction::CreateServiceAccountAdminAction),
        )),
        ops::post_v5_site_replication_add_sites::NAME => {
            Some((ops::post_v5_site_replication_add_sites::AUTH, Some(AdminAction::SiteReplicationAddAction)))
        }
        ops::post_v5_site_replication_edit_state::NAME => Some((
            ops::post_v5_site_replication_edit_state::AUTH,
            Some(AdminAction::SiteReplicationOperationAction),
        )),
        ops::post_v5_site_replication_remove_sites::NAME => Some((
            ops::post_v5_site_replication_remove_sites::AUTH,
            Some(AdminAction::SiteReplicationRemoveAction),
        )),
        ops::post_v5_site_replication_repair::NAME => Some((
            ops::post_v5_site_replication_repair::AUTH,
            Some(AdminAction::SiteReplicationOperationAction),
        )),
        ops::post_v5_site_replication_rotate_service_account::NAME => Some((
            ops::post_v5_site_replication_rotate_service_account::AUTH,
            Some(AdminAction::SiteReplicationOperationAction),
        )),
        ops::post_v5_site_replication_test_network::NAME => Some((
            ops::post_v5_site_replication_test_network::AUTH,
            Some(AdminAction::SiteReplicationOperationAction),
        )),
        ops::post_v5_site_resyncs::NAME => {
            Some((ops::post_v5_site_resyncs::AUTH, Some(AdminAction::SiteReplicationResyncAction)))
        }
        ops::post_v5_site_resyncs_by_resync_cancel::NAME => Some((
            ops::post_v5_site_resyncs_by_resync_cancel::AUTH,
            Some(AdminAction::SiteReplicationResyncAction),
        )),
        ops::post_v5_speed_tests::NAME => Some((ops::post_v5_speed_tests::AUTH, Some(AdminAction::HealthInfoAdminAction))),
        ops::post_v5_tiers::NAME => Some((ops::post_v5_tiers::AUTH, Some(AdminAction::SetTierAction))),
        ops::post_v5_tiers_by_tier_mutations_by_mutation_cancel::NAME => Some((
            ops::post_v5_tiers_by_tier_mutations_by_mutation_cancel::AUTH,
            Some(AdminAction::SetTierAction),
        )),
        ops::post_v5_tiers_by_tier_retry_cleanup::NAME => {
            Some((ops::post_v5_tiers_by_tier_retry_cleanup::AUTH, Some(AdminAction::SetTierAction)))
        }
        ops::post_v5_tiers_by_tier_verify::NAME => {
            Some((ops::post_v5_tiers_by_tier_verify::AUTH, Some(AdminAction::ListTierAction)))
        }
        ops::post_v5_tiers_clear::NAME => Some((ops::post_v5_tiers_clear::AUTH, Some(AdminAction::SetTierAction))),
        ops::post_v5_tls_certificate_publish::NAME => Some((
            ops::post_v5_tls_certificate_publish::AUTH,
            Some(AdminAction::TLSCertificatePublishAdminAction),
        )),
        ops::post_v5_transition_jobs::NAME => Some((ops::post_v5_transition_jobs::AUTH, Some(AdminAction::SetTierAction))),
        ops::post_v5_transition_jobs_by_job_cancel::NAME => {
            Some((ops::post_v5_transition_jobs_by_job_cancel::AUTH, Some(AdminAction::SetTierAction)))
        }
        ops::post_v5_transition_state_reconcile::NAME => {
            Some((ops::post_v5_transition_state_reconcile::AUTH, Some(AdminAction::SetTierAction)))
        }
        ops::post_v5_transition_transactions_by_transaction_reconcile::NAME => Some((
            ops::post_v5_transition_transactions_by_transaction_reconcile::AUTH,
            Some(AdminAction::SetTierAction),
        )),
        ops::post_v5_uploads::NAME => Some((ops::post_v5_uploads::AUTH, None)),
        ops::post_v5_users::NAME => Some((ops::post_v5_users::AUTH, Some(AdminAction::CreateUserAdminAction))),
        ops::post_v5_users_batch_delete::NAME => {
            Some((ops::post_v5_users_batch_delete::AUTH, Some(AdminAction::DeleteUserAdminAction)))
        }
        ops::post_v5_users_by_user_disable::NAME => {
            Some((ops::post_v5_users_by_user_disable::AUTH, Some(AdminAction::DisableUserAdminAction)))
        }
        ops::post_v5_users_by_user_enable::NAME => {
            Some((ops::post_v5_users_by_user_enable::AUTH, Some(AdminAction::EnableUserAdminAction)))
        }
        ops::post_v5_users_by_user_reset_mfa::NAME => {
            Some((ops::post_v5_users_by_user_reset_mfa::AUTH, Some(AdminAction::EnableUserAdminAction)))
        }
        ops::post_v5_users_by_user_reset_secret::NAME => {
            Some((ops::post_v5_users_by_user_reset_secret::AUTH, Some(AdminAction::CreateUserAdminAction)))
        }
        ops::post_v5_users_by_user_set_access::NAME => Some((ops::post_v5_users_by_user_set_access::AUTH, None)),
        ops::post_v5_vector_buckets_by_vector_bucket_indexes_by_index_vectors_check_keys::NAME => Some((
            ops::post_v5_vector_buckets_by_vector_bucket_indexes_by_index_vectors_check_keys::AUTH,
            None,
        )),
        ops::post_v5_vector_buckets_by_vector_bucket_indexes_by_index_vectors_query_by_key::NAME => Some((
            ops::post_v5_vector_buckets_by_vector_bucket_indexes_by_index_vectors_query_by_key::AUTH,
            None,
        )),
        ops::put_media_v5_uploads_by_upload::NAME => Some((ops::put_media_v5_uploads_by_upload::AUTH, None)),
        ops::put_v5_configuration_directives::NAME => {
            Some((ops::put_v5_configuration_directives::AUTH, Some(AdminAction::ConfigUpdateAdminAction)))
        }
        ops::put_v5_scanner_config::NAME => Some((ops::put_v5_scanner_config::AUTH, Some(AdminAction::ConfigUpdateAdminAction))),
        ops::put_v5_site_replication_admin_endpoint::NAME => Some((
            ops::put_v5_site_replication_admin_endpoint::AUTH,
            Some(AdminAction::SiteReplicationAddAction),
        )),
        _ => None,
    };
    if let Some((auth, required)) = v5_service {
        if !auth.actions().contains(&request.action)
            || request.resource != ResourceShape::Service
            || request.subject.is_some()
            || request.bucket.is_some()
            || request.route_bucket.is_some()
            || request.key.is_some()
            || request.route_key.is_some()
            || request.version_id.is_some()
            || request.copy_source_identity.is_some()
        {
            return Err(s3_error!(AccessDenied, "unexpected v5 service read authorization requirement"));
        }
        return match required {
            Some(admin) => {
                let action = Action::AdminAction(admin);
                if request.action != <&str>::from(&action) {
                    return Err(s3_error!(AccessDenied, "unexpected v5 service action"));
                }
                Ok(Permission::Admin { action, bucket: None })
            }
            None => Ok(Permission::SectionRead),
        };
    }
    let v5_bucket = match request.operation {
        ops::delete_v5_buckets_by_bucket::NAME => Some(ops::delete_v5_buckets_by_bucket::AUTH),
        ops::delete_v5_buckets_by_bucket_replication_targets_by_target::NAME => {
            Some(ops::delete_v5_buckets_by_bucket_replication_targets_by_target::AUTH)
        }
        ops::get_v5_buckets_by_bucket_backfill::NAME => Some(ops::get_v5_buckets_by_bucket_backfill::AUTH),
        ops::get_v5_buckets_by_bucket_durability::NAME => Some(ops::get_v5_buckets_by_bucket_durability::AUTH),
        ops::get_v5_buckets_by_bucket_engine::NAME => Some(ops::get_v5_buckets_by_bucket_engine::AUTH),
        ops::get_v5_buckets_by_bucket_etag_config::NAME => Some(ops::get_v5_buckets_by_bucket_etag_config::AUTH),
        ops::get_v5_buckets_by_bucket_hourly_lifecycle::NAME => Some(ops::get_v5_buckets_by_bucket_hourly_lifecycle::AUTH),
        ops::get_v5_buckets_by_bucket_integrity_inventory::NAME => Some(ops::get_v5_buckets_by_bucket_integrity_inventory::AUTH),
        ops::get_v5_buckets_by_bucket_integrity_jobs_by_job::NAME => {
            Some(ops::get_v5_buckets_by_bucket_integrity_jobs_by_job::AUTH)
        }
        ops::get_v5_buckets_by_bucket_kv_overview::NAME => Some(ops::get_v5_buckets_by_bucket_kv_overview::AUTH),
        ops::get_v5_buckets_by_bucket_lifecycle::NAME => Some(ops::get_v5_buckets_by_bucket_lifecycle::AUTH),
        ops::get_v5_buckets_by_bucket_migration::NAME => Some(ops::get_v5_buckets_by_bucket_migration::AUTH),
        ops::get_v5_buckets_by_bucket_migration_status::NAME => Some(ops::get_v5_buckets_by_bucket_migration_status::AUTH),
        ops::get_v5_buckets_by_bucket_notifications::NAME => Some(ops::get_v5_buckets_by_bucket_notifications::AUTH),
        ops::get_v5_buckets_by_bucket_object_entries::NAME => Some(ops::get_v5_buckets_by_bucket_object_entries::AUTH),
        ops::get_v5_buckets_by_bucket_quota::NAME => Some(ops::get_v5_buckets_by_bucket_quota::AUTH),
        ops::get_v5_buckets_by_bucket_quota_stats::NAME => Some(ops::get_v5_buckets_by_bucket_quota_stats::AUTH),
        ops::get_v5_buckets_by_bucket_replication::NAME => Some(ops::get_v5_buckets_by_bucket_replication::AUTH),
        ops::get_v5_buckets_by_bucket_replication_targets::NAME => Some(ops::get_v5_buckets_by_bucket_replication_targets::AUTH),
        ops::get_v5_buckets_by_bucket_settings::NAME => Some(ops::get_v5_buckets_by_bucket_settings::AUTH),
        ops::get_v5_buckets_by_bucket_usage::NAME => Some(ops::get_v5_buckets_by_bucket_usage::AUTH),
        ops::patch_v5_buckets_by_bucket_durability::NAME => Some(ops::patch_v5_buckets_by_bucket_durability::AUTH),
        ops::patch_v5_buckets_by_bucket_etag_config::NAME => Some(ops::patch_v5_buckets_by_bucket_etag_config::AUTH),
        ops::patch_v5_buckets_by_bucket_hourly_lifecycle::NAME => Some(ops::patch_v5_buckets_by_bucket_hourly_lifecycle::AUTH),
        ops::patch_v5_buckets_by_bucket_migration::NAME => Some(ops::patch_v5_buckets_by_bucket_migration::AUTH),
        ops::patch_v5_buckets_by_bucket_quota::NAME => Some(ops::patch_v5_buckets_by_bucket_quota::AUTH),
        ops::patch_v5_buckets_by_bucket_replication_targets_by_target::NAME => {
            Some(ops::patch_v5_buckets_by_bucket_replication_targets_by_target::AUTH)
        }
        ops::patch_v5_buckets_by_bucket_settings::NAME => Some(ops::patch_v5_buckets_by_bucket_settings::AUTH),
        ops::post_v5_buckets_by_bucket_backfill_cancel::NAME => Some(ops::post_v5_buckets_by_bucket_backfill_cancel::AUTH),
        ops::post_v5_buckets_by_bucket_backfill_start::NAME => Some(ops::post_v5_buckets_by_bucket_backfill_start::AUTH),
        ops::post_v5_buckets_by_bucket_durability_reset::NAME => Some(ops::post_v5_buckets_by_bucket_durability_reset::AUTH),
        ops::post_v5_buckets_by_bucket_etag_config_reset::NAME => Some(ops::post_v5_buckets_by_bucket_etag_config_reset::AUTH),
        ops::post_v5_buckets_by_bucket_integrity_jobs::NAME => Some(ops::post_v5_buckets_by_bucket_integrity_jobs::AUTH),
        ops::post_v5_buckets_by_bucket_integrity_jobs_by_job_cancel::NAME => {
            Some(ops::post_v5_buckets_by_bucket_integrity_jobs_by_job_cancel::AUTH)
        }
        ops::post_v5_buckets_by_bucket_integrity_jobs_by_job_pause::NAME => {
            Some(ops::post_v5_buckets_by_bucket_integrity_jobs_by_job_pause::AUTH)
        }
        ops::post_v5_buckets_by_bucket_integrity_jobs_by_job_resume::NAME => {
            Some(ops::post_v5_buckets_by_bucket_integrity_jobs_by_job_resume::AUTH)
        }
        ops::post_v5_buckets_by_bucket_integrity_jobs_create_from_manifest::NAME => {
            Some(ops::post_v5_buckets_by_bucket_integrity_jobs_create_from_manifest::AUTH)
        }
        ops::post_v5_buckets_by_bucket_kv_entries_verify_read::NAME => {
            Some(ops::post_v5_buckets_by_bucket_kv_entries_verify_read::AUTH)
        }
        ops::post_v5_buckets_by_bucket_lifecycle_remove_rule::NAME => {
            Some(ops::post_v5_buckets_by_bucket_lifecycle_remove_rule::AUTH)
        }
        ops::post_v5_buckets_by_bucket_lifecycle_save_rule::NAME => {
            Some(ops::post_v5_buckets_by_bucket_lifecycle_save_rule::AUTH)
        }
        ops::post_v5_buckets_by_bucket_migration_reset::NAME => Some(ops::post_v5_buckets_by_bucket_migration_reset::AUTH),
        ops::post_v5_buckets_by_bucket_notifications_remove_rule::NAME => {
            Some(ops::post_v5_buckets_by_bucket_notifications_remove_rule::AUTH)
        }
        ops::post_v5_buckets_by_bucket_notifications_save_rule::NAME => {
            Some(ops::post_v5_buckets_by_bucket_notifications_save_rule::AUTH)
        }
        ops::post_v5_buckets_by_bucket_object_deletions::NAME => Some(ops::post_v5_buckets_by_bucket_object_deletions::AUTH),
        ops::post_v5_buckets_by_bucket_object_versions_search::NAME => {
            Some(ops::post_v5_buckets_by_bucket_object_versions_search::AUTH)
        }
        ops::post_v5_buckets_by_bucket_objects_inspect::NAME => Some(ops::post_v5_buckets_by_bucket_objects_inspect::AUTH),
        ops::post_v5_buckets_by_bucket_objects_modify_tags::NAME => {
            Some(ops::post_v5_buckets_by_bucket_objects_modify_tags::AUTH)
        }
        ops::post_v5_buckets_by_bucket_quota_check::NAME => Some(ops::post_v5_buckets_by_bucket_quota_check::AUTH),
        ops::post_v5_buckets_by_bucket_quota_clear::NAME => Some(ops::post_v5_buckets_by_bucket_quota_clear::AUTH),
        ops::post_v5_buckets_by_bucket_recover::NAME => Some(ops::post_v5_buckets_by_bucket_recover::AUTH),
        ops::post_v5_buckets_by_bucket_repair_replica_metadata::NAME => {
            Some(ops::post_v5_buckets_by_bucket_repair_replica_metadata::AUTH)
        }
        ops::post_v5_buckets_by_bucket_repair_replica_tags::NAME => {
            Some(ops::post_v5_buckets_by_bucket_repair_replica_tags::AUTH)
        }
        ops::post_v5_buckets_by_bucket_replication_remove_rule::NAME => {
            Some(ops::post_v5_buckets_by_bucket_replication_remove_rule::AUTH)
        }
        ops::post_v5_buckets_by_bucket_replication_save_rule::NAME => {
            Some(ops::post_v5_buckets_by_bucket_replication_save_rule::AUTH)
        }
        ops::post_v5_buckets_by_bucket_replication_targets::NAME => {
            Some(ops::post_v5_buckets_by_bucket_replication_targets::AUTH)
        }
        ops::post_v5_buckets_by_bucket_settings_clear::NAME => Some(ops::post_v5_buckets_by_bucket_settings_clear::AUTH),
        _ => None,
    };
    if let Some(auth) = v5_bucket {
        if auth.actions().contains(&request.action)
            && request.resource == ResourceShape::Bucket
            && request.bucket.is_some()
            && request.route_bucket == request.bucket
            && request.subject.is_none()
            && request.key.is_none()
            && request.route_key.is_none()
            && request.version_id.is_none()
            && request.copy_source_identity.is_none()
        {
            return Ok(Permission::BucketRead);
        }
        return Err(s3_error!(AccessDenied, "unexpected v5 bucket read authorization requirement"));
    }
    let lifecycle_action = match request.operation {
        ops::get_v4_buckets_by_bucket_lifecycle_hourly::NAME => Some("s3:GetLifecycleConfiguration"),
        ops::put_v4_buckets_by_bucket_lifecycle_hourly::NAME => Some("s3:PutLifecycleConfiguration"),
        _ => None,
    };
    if let Some(action) = lifecycle_action {
        if request.action != action
            || request.resource != ResourceShape::Bucket
            || request.bucket.is_none()
            || request.subject.is_some()
        {
            return Err(s3_error!(AccessDenied, "unexpected hourly lifecycle authorization requirement"));
        }
        // The handler evaluates the complete S3 policy, including bucket-policy
        // grants and explicit denials, and binds the result to the bucket incarnation.
        return Ok(Permission::HourlyLifecycle);
    }
    let replica_repair = match request.operation {
        ops::get_v3_replication_legacy_metadata::NAME => Some(("admin:ReplicationDiff", ResourceShape::Service)),
        ops::post_v3_replication_legacy_metadata::NAME => Some(("admin:RepairReplicationMetadata", ResourceShape::Service)),
        ops::post_v3_replication_replica_metadata_by_bucket::NAME => {
            Some(("admin:RepairReplicationMetadata", ResourceShape::Bucket))
        }
        ops::post_v3_replication_replica_tags_by_bucket::NAME => Some(("s3:ReplicateTags", ResourceShape::Bucket)),
        _ => None,
    };
    if let Some((action, shape)) = replica_repair {
        if request.action != action
            || request.resource != shape
            || (shape == ResourceShape::Bucket && request.bucket.is_none())
            || request.subject.is_some()
        {
            return Err(s3_error!(AccessDenied, "unexpected replica repair authorization requirement"));
        }
        // The handler authorizes the object and version from the signed
        // request. A service- or bucket-level policy check cannot substitute.
        return Ok(Permission::ReplicaRepair);
    }
    let (action, shape) = match request.operation {
        ops::delete_v3_bucket_etag_by_bucket::NAME
        | ops::get_v3_bucket_etag_by_bucket::NAME
        | ops::put_v3_bucket_etag_by_bucket::NAME => (AdminAction::ConfigUpdateAdminAction, ResourceShape::Bucket),
        ops::get_v3_site_replication_remove_v2_capabilities::NAME
        | ops::put_v3_site_replication_peer_remove_v2::NAME
        | ops::put_v3_site_replication_remove_v2::NAME => (AdminAction::SiteReplicationRemoveAction, ResourceShape::Service),
        ops::delete_v3_target_by_target_type_by_target_name::NAME => (AdminAction::SetBucketTargetAction, ResourceShape::Service),
        ops::get_v4_heal_delete_residue::NAME
        | ops::get_v4_heal_delete_residue_inspect::NAME
        | ops::post_v4_heal_delete_residue_discard::NAME
        | ops::get_v4_heal_mrf_cluster::NAME
        | ops::get_v4_heal_mrf_cluster_responsibilities::NAME
        | ops::get_v4_heal_mrf_cluster_responsibilities_by_node_id_by_id::NAME
        | ops::post_v4_heal_mrf_cluster_responsibilities_actions::NAME => (AdminAction::HealAdminAction, ResourceShape::Service),
        ops::get_v3_version_check::NAME | ops::get_v3_scanner_config::NAME | ops::get_v3_scanner_progress::NAME => {
            (AdminAction::ServerInfoAdminAction, ResourceShape::Service)
        }
        ops::put_v3_scanner_config::NAME => (AdminAction::ConfigUpdateAdminAction, ResourceShape::Service),
        ops::get_v3_pools_maintenance_status::NAME => match request.action {
            "admin:ServerInfo" => (AdminAction::ServerInfoAdminAction, ResourceShape::Service),
            "admin:Decommission" => (AdminAction::DecommissionAdminAction, ResourceShape::Service),
            _ => return Err(s3_error!(AccessDenied, "unexpected pool maintenance status action")),
        },
        ops::post_v3_pools_config_check::NAME
        | ops::post_v3_pools_maintenance_enter::NAME
        | ops::post_v3_pools_maintenance_exit::NAME
        | ops::post_v3_pools_preflight::NAME
        | ops::post_v3_pools_reload::NAME => (AdminAction::DecommissionAdminAction, ResourceShape::Service),
        _ => return Err(s3_error!(InternalError, "unregistered native admin operation")),
    };
    let action = Action::AdminAction(action);
    if request.action != <&str>::from(&action) || request.resource != shape || request.subject.is_some() {
        return Err(s3_error!(AccessDenied, "unexpected admin authorization requirement"));
    }
    let bucket = if shape == ResourceShape::Bucket {
        Some(
            request
                .bucket
                .ok_or_else(|| s3_error!(AccessDenied, "admin bucket is unavailable"))?
                .as_str(),
        )
    } else {
        None
    };
    Ok(Permission::Admin { action, bucket })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_gateway::{BucketName, TargetOrigin};
    use rustfs_gateway_core::op::AuthRequirement;
    use rustfs_s3_types::S3ErrorCode;

    #[test]
    fn server_license_routes_require_the_exact_action_before_reading_the_body() {
        for (name, action, expected) in [
            (ops::get_v5_server_license::NAME, "admin:ServerInfo", AdminAction::ServerInfoAdminAction),
            (
                ops::post_v5_server_license_import::NAME,
                "admin:ConfigUpdate",
                AdminAction::ConfigUpdateAdminAction,
            ),
        ] {
            let mut req = route(name, AuthRequirement::new(action, ResourceShape::Service), None);
            assert_eq!(
                permission(&req).unwrap(),
                Permission::Admin {
                    action: Action::AdminAction(expected),
                    bucket: None
                }
            );
            req.action = "admin:ListUsers";
            assert_eq!(permission(&req).unwrap_err().code(), &S3ErrorCode::AccessDenied);
        }
    }

    fn route<'a>(operation: &'static str, auth: AuthRequirement, bucket: Option<&'a BucketName>) -> AuthzRequest<'a> {
        AuthzRequest {
            operation,
            action: auth.action,
            resource: auth.resource,
            bucket,
            key: None,
            copy_source_identity: None,
            version_id: None,
            route_action: auth.action,
            route_bucket: bucket,
            route_key: None,
            identity: None,
            target_origin: TargetOrigin::Path,
            subject: None,
        }
    }

    #[test]
    fn v5_reads_bind_the_declared_subject_and_bucket() {
        use ops::{
            get_v5_account as account, get_v5_api_capabilities as discovery, get_v5_buckets_by_bucket_kv_overview as kv,
            get_v5_buckets_by_bucket_quota as quota, get_v5_buckets_by_bucket_quota_stats as stats,
            get_v5_release_info as release, get_v5_runtime_capabilities as runtime, get_v5_storage_units as units,
        };

        let bucket = BucketName::new("photos").unwrap();
        for (name, auth) in [
            (account::NAME, account::AUTH),
            (ops::get_v5_account_admin_status::NAME, ops::get_v5_account_admin_status::AUTH),
            (ops::get_v5_account_mfa::NAME, ops::get_v5_account_mfa::AUTH),
            (ops::get_v5_account_usage::NAME, ops::get_v5_account_usage::AUTH),
            (
                ops::post_v5_account_begin_mfa_challenge::NAME,
                ops::post_v5_account_begin_mfa_challenge::AUTH,
            ),
            (ops::post_v5_account_check_permissions::NAME, ops::post_v5_account_check_permissions::AUTH),
            (ops::post_v5_account_change_password::NAME, ops::post_v5_account_change_password::AUTH),
            (ops::post_v5_account_mfa_enroll::NAME, ops::post_v5_account_mfa_enroll::AUTH),
            (ops::post_v5_account_mfa_activate::NAME, ops::post_v5_account_mfa_activate::AUTH),
            (ops::post_v5_account_mfa_disable::NAME, ops::post_v5_account_mfa_disable::AUTH),
            (
                ops::post_v5_account_mfa_regenerate_recovery_codes::NAME,
                ops::post_v5_account_mfa_regenerate_recovery_codes::AUTH,
            ),
            (discovery::NAME, discovery::AUTH),
            (units::NAME, units::AUTH),
        ] {
            let mut read = route(name, auth, None);
            assert!(permission(&read).is_err());
            read.subject = Some(&Subject::Caller);
            assert_eq!(permission(&read).unwrap(), Permission::Caller);
            read.route_bucket = Some(&bucket);
            assert!(permission(&read).is_err());
        }

        let other = BucketName::new("other-bucket").unwrap();
        for (name, auth) in [(kv::NAME, kv::AUTH), (quota::NAME, quota::AUTH), (stats::NAME, stats::AUTH)] {
            let mut read = route(name, auth, Some(&bucket));
            for &action in auth.actions() {
                read.action = action;
                assert_eq!(permission(&read).unwrap(), Permission::BucketRead);
            }
            read.action = if name == kv::NAME {
                "admin:SetBucketQuota"
            } else {
                "s3:GetObject"
            };
            assert!(permission(&read).is_err());
            read.action = auth.action;
            read.route_bucket = Some(&other);
            assert!(permission(&read).is_err());
            assert!(permission(&route(name, auth, None)).is_err());
        }
        for (name, auth) in [
            (runtime::NAME, runtime::AUTH),
            (release::NAME, release::AUTH),
            (ops::get_v5_module_switches::NAME, ops::get_v5_module_switches::AUTH),
            (ops::get_v5_oidc_runtime::NAME, ops::get_v5_oidc_runtime::AUTH),
            (ops::get_v5_identity_providers::NAME, ops::get_v5_identity_providers::AUTH),
            (
                ops::get_v5_identity_providers_by_provider::NAME,
                ops::get_v5_identity_providers_by_provider::AUTH,
            ),
        ] {
            let mut read = route(name, auth, None);
            assert_eq!(
                permission(&read).unwrap(),
                Permission::Admin {
                    action: Action::AdminAction(AdminAction::ServerInfoAdminAction),
                    bucket: None
                }
            );
            read.action = "admin:StorageInfo";
            assert!(permission(&read).is_err());
        }
    }

    #[test]
    fn v5_directory_routes_reject_substituted_actions_or_subjects() {
        for (name, auth, action) in [
            (
                ops::get_v5_users_by_user_mfa::NAME,
                ops::get_v5_users_by_user_mfa::AUTH,
                AdminAction::GetUserAdminAction,
            ),
            (
                ops::get_v5_audit_targets::NAME,
                ops::get_v5_audit_targets::AUTH,
                AdminAction::GetBucketTargetAction,
            ),
            (
                ops::get_v5_notification_targets::NAME,
                ops::get_v5_notification_targets::AUTH,
                AdminAction::GetBucketTargetAction,
            ),
            (ops::get_v5_users::NAME, ops::get_v5_users::AUTH, AdminAction::ListUsersAdminAction),
            (
                ops::get_v5_users_by_user::NAME,
                ops::get_v5_users_by_user::AUTH,
                AdminAction::GetUserAdminAction,
            ),
            (ops::get_v5_groups::NAME, ops::get_v5_groups::AUTH, AdminAction::ListGroupsAdminAction),
            (
                ops::post_v5_groups::NAME,
                ops::post_v5_groups::AUTH,
                AdminAction::AddUserToGroupAdminAction,
            ),
            (
                ops::post_v5_groups_by_group_add_members::NAME,
                ops::post_v5_groups_by_group_add_members::AUTH,
                AdminAction::AddUserToGroupAdminAction,
            ),
            (
                ops::post_v5_groups_by_group_disable::NAME,
                ops::post_v5_groups_by_group_disable::AUTH,
                AdminAction::DisableGroupAdminAction,
            ),
            (
                ops::post_v5_groups_by_group_enable::NAME,
                ops::post_v5_groups_by_group_enable::AUTH,
                AdminAction::EnableGroupAdminAction,
            ),
            (
                ops::post_v5_groups_by_group_remove_members::NAME,
                ops::post_v5_groups_by_group_remove_members::AUTH,
                AdminAction::RemoveUserFromGroupAdminAction,
            ),
            (
                ops::get_v5_groups_by_group::NAME,
                ops::get_v5_groups_by_group::AUTH,
                AdminAction::GetGroupAdminAction,
            ),
            (
                ops::get_v5_policies::NAME,
                ops::get_v5_policies::AUTH,
                AdminAction::ListUserPoliciesAdminAction,
            ),
            (
                ops::get_v5_policies_by_policy::NAME,
                ops::get_v5_policies_by_policy::AUTH,
                AdminAction::GetPolicyAdminAction,
            ),
        ] {
            let mut read = route(name, auth, None);
            assert_eq!(
                permission(&read).unwrap(),
                Permission::Admin {
                    action: Action::AdminAction(action),
                    bucket: None
                }
            );
            read.subject = Some(&Subject::Caller);
            assert!(permission(&read).is_err());
            read.subject = None;
            read.action = "admin:ServerInfo";
            read.route_action = read.action;
            assert!(permission(&read).is_err());
        }
    }

    #[test]
    fn user_access_defers_only_the_requested_membership_and_policy_actions() {
        use ops::post_v5_users_by_user_set_access as batch;
        let mut request = route(batch::NAME, batch::AUTH, None);
        for action in [
            "admin:AttachUserOrGroupPolicy",
            "admin:AddUserToGroup",
            "admin:RemoveUserFromGroup",
        ] {
            request.action = action;
            assert_eq!(permission(&request).unwrap(), Permission::SectionRead);
        }
        request.subject = Some(&Subject::Caller);
        assert!(permission(&request).is_err());
        request.subject = None;
        request.action = "admin:EnableGroup";
        assert!(permission(&request).is_err());
    }

    #[test]
    fn group_batches_defer_both_member_actions_only_for_the_service() {
        use ops::post_v5_groups_batch_modify_members as batch;
        let mut request = route(batch::NAME, batch::AUTH, None);
        for action in ["admin:AddUserToGroup", "admin:RemoveUserFromGroup"] {
            request.action = action;
            assert_eq!(permission(&request).unwrap(), Permission::SectionRead);
        }
        request.subject = Some(&Subject::Caller);
        assert!(permission(&request).is_err());
        request.subject = None;
        request.action = "admin:EnableGroup";
        assert!(permission(&request).is_err());
    }

    #[test]
    fn bucket_engine_reads_keep_service_discovery_separate_from_the_named_bucket() {
        use ops::{get_v5_bucket_engines as list, get_v5_buckets_by_bucket_engine as get};
        let bucket = BucketName::new("photos").unwrap();
        let other = BucketName::new("other-bucket").unwrap();
        let mut service = route(list::NAME, list::AUTH, None);
        for action in ["s3:ListAllMyBuckets", "s3:ListBucket", "s3:GetBucketLocation"] {
            service.action = action;
            assert_eq!(permission(&service).unwrap(), Permission::SectionRead);
        }
        service.route_bucket = Some(&bucket);
        assert!(permission(&service).is_err());
        service.route_bucket = None;
        service.action = "s3:GetObject";
        assert!(permission(&service).is_err());
        let mut named = route(get::NAME, get::AUTH, Some(&bucket));
        assert_eq!(named.action, "s3:GetBucketLocation");
        assert_eq!(permission(&named).unwrap(), Permission::BucketRead);
        named.route_bucket = Some(&other);
        assert!(permission(&named).is_err());
        named.route_bucket = Some(&bucket);
        named.action = "s3:ListBucket";
        assert!(permission(&named).is_err());
    }

    #[test]
    fn v5_lists_preserve_the_service_and_path_bucket_authorization_shapes() {
        use ops::{get_v5_bucket_summaries as summaries, get_v5_buckets_by_bucket_object_entries as entries};
        let bucket = BucketName::new("photos").unwrap();
        let other = BucketName::new("other-bucket").unwrap();
        let mut service = route(summaries::NAME, summaries::AUTH, None);
        assert_eq!(service.action, "s3:ListAllMyBuckets");
        assert_eq!(permission(&service).unwrap(), Permission::SectionRead);
        service.action = "s3:ListBucket";
        assert!(permission(&service).is_err());
        service.action = summaries::AUTH.action;
        service.route_bucket = Some(&bucket);
        assert!(permission(&service).is_err());
        let mut listing = route(entries::NAME, entries::AUTH, Some(&bucket));
        assert_eq!(listing.action, "s3:ListBucket");
        assert_eq!(permission(&listing).unwrap(), Permission::BucketRead);
        listing.route_bucket = Some(&other);
        assert!(permission(&listing).is_err());
        listing.route_bucket = Some(&bucket);
        listing.action = "s3:ListAllMyBuckets";
        assert!(permission(&listing).is_err());
    }

    #[test]
    fn v5_bucket_deletion_object_tags_and_archives_keep_their_signed_scope() {
        use ops::{
            delete_v5_buckets_by_bucket as delete, post_v5_buckets_by_bucket_objects_modify_tags as tags,
            post_v5_object_zip_downloads as zip,
        };
        let bucket = BucketName::new("photos").unwrap();
        let other = BucketName::new("other-bucket").unwrap();
        for (name, auth) in [(delete::NAME, delete::AUTH), (tags::NAME, tags::AUTH)] {
            let mut request = route(name, auth, Some(&bucket));
            assert_eq!(permission(&request).unwrap(), Permission::BucketRead);
            request.route_bucket = Some(&other);
            assert!(permission(&request).is_err());
            request.route_bucket = Some(&bucket);
            request.action = "s3:PutObject";
            assert!(permission(&request).is_err());
        }
        let mut request = route(zip::NAME, zip::AUTH, None);
        assert_eq!(permission(&request).unwrap(), Permission::SectionRead);
        request.route_bucket = Some(&bucket);
        assert!(permission(&request).is_err());
        request.route_bucket = None;
        request.action = "s3:PutObject";
        assert!(permission(&request).is_err());
    }

    #[test]
    fn v5_settings_and_signed_object_reads_are_bound_to_the_path_bucket() {
        use ops::{
            get_v5_buckets_by_bucket_settings as settings, post_v5_buckets_by_bucket_kv_entries_verify_read as verify,
            post_v5_buckets_by_bucket_object_versions_search as versions, post_v5_buckets_by_bucket_objects_inspect as inspect,
        };
        let bucket = BucketName::new("photos").unwrap();
        let other = BucketName::new("different").unwrap();
        for (name, auth) in [
            (settings::NAME, settings::AUTH),
            (
                ops::get_v5_buckets_by_bucket_lifecycle::NAME,
                ops::get_v5_buckets_by_bucket_lifecycle::AUTH,
            ),
            (
                ops::get_v5_buckets_by_bucket_notifications::NAME,
                ops::get_v5_buckets_by_bucket_notifications::AUTH,
            ),
            (inspect::NAME, inspect::AUTH),
            (verify::NAME, verify::AUTH),
            (versions::NAME, versions::AUTH),
        ] {
            let mut request = route(name, auth, Some(&bucket));
            assert_eq!(permission(&request).unwrap(), Permission::BucketRead);
            request.route_bucket = Some(&other);
            assert!(permission(&request).is_err());
            request.route_bucket = Some(&bucket);
            request.action = "s3:PutObject";
            assert!(permission(&request).is_err());
        }
    }

    #[test]
    fn cross_bucket_target_listing_requires_the_exact_get_and_service_scope() {
        use http::Method;
        use ops::get_v5_buckets_by_bucket_replication_targets as targets;

        let bucket = BucketName::new("photos").unwrap();
        let mut request = route(targets::NAME, targets::AUTH, None);
        request.resource = ResourceShape::Service;
        assert!(check_native_target(&request, &Method::GET, CROSS_BUCKET_TARGETS).is_ok());
        for other in [
            "/rustfs/admin/v5/buckets/photos/replicationTargets",
            "/rustfs/admin/v5/buckets/%2D/replicationTargets",
            "/rustfs/admin/v5/buckets/-/replication",
        ] {
            assert!(check_native_target(&request, &Method::GET, other).is_err());
        }
        assert!(check_native_target(&request, &Method::POST, CROSS_BUCKET_TARGETS).is_err());
        request.route_bucket = Some(&bucket);
        assert!(check_native_target(&request, &Method::GET, CROSS_BUCKET_TARGETS).is_err());
        request.route_bucket = None;
        request.action = "admin:SetBucketTarget";
        assert!(check_native_target(&request, &Method::GET, CROSS_BUCKET_TARGETS).is_err());
        request.action = "admin:GetBucketTarget";
        request.operation = ops::get_v5_buckets_by_bucket_replication::NAME;
        assert!(check_native_target(&request, &Method::GET, CROSS_BUCKET_TARGETS).is_err());
    }

    #[test]
    fn v5_bucket_replication_auth_stays_in_the_handler() {
        use ops::{get_v5_buckets_by_bucket_replication as snapshot, get_v5_buckets_by_bucket_replication_targets as targets};
        let bucket = BucketName::new("photos").unwrap();
        let other = BucketName::new("different").unwrap();
        for (name, auth, allowed_actions) in [
            (
                snapshot::NAME,
                snapshot::AUTH,
                &["s3:GetReplicationConfiguration", "admin:GetBucketTarget"][..],
            ),
            (targets::NAME, targets::AUTH, &["admin:GetBucketTarget"][..]),
        ] {
            let mut request = route(name, auth, Some(&bucket));
            assert_eq!(auth.actions(), allowed_actions);
            for &action in allowed_actions {
                request.action = action;
                assert_eq!(permission(&request).unwrap(), Permission::BucketRead);
            }
            request.route_bucket = Some(&other);
            assert!(permission(&request).is_err());
            request.route_bucket = Some(&bucket);
            request.action = "s3:PutReplicationConfiguration";
            assert!(permission(&request).is_err());
            if name == targets::NAME {
                request.action = "s3:GetReplicationConfiguration";
                assert!(permission(&request).is_err());
            }
        }
    }

    #[test]
    fn v5_migration_reads_require_the_existing_global_action_and_bound_bucket() {
        let bucket = BucketName::new("photos").unwrap();
        let other = BucketName::new("different").unwrap();
        for (name, auth) in [
            (ops::get_v5_buckets_by_bucket_backfill::NAME, ops::get_v5_buckets_by_bucket_backfill::AUTH),
            (
                ops::get_v5_buckets_by_bucket_migration::NAME,
                ops::get_v5_buckets_by_bucket_migration::AUTH,
            ),
            (
                ops::get_v5_buckets_by_bucket_migration_status::NAME,
                ops::get_v5_buckets_by_bucket_migration_status::AUTH,
            ),
        ] {
            let mut request = route(name, auth, Some(&bucket));
            assert_eq!(auth.actions(), &["admin:GetBucketOnDemandMigration"]);
            assert_eq!(permission(&request).unwrap(), Permission::BucketRead);
            request.route_bucket = Some(&other);
            assert!(permission(&request).is_err());
            request.route_bucket = Some(&bucket);
            request.action = "admin:SetBucketOnDemandMigration";
            assert!(permission(&request).is_err());
        }
    }

    #[test]
    fn v5_bucket_modes_hourly_rules_usage_and_integrity_are_bound_to_the_path_bucket() {
        let bucket = BucketName::new("photos").unwrap();
        let other = BucketName::new("other-bucket").unwrap();
        for (name, auth) in [
            (
                ops::get_v5_buckets_by_bucket_durability::NAME,
                ops::get_v5_buckets_by_bucket_durability::AUTH,
            ),
            (
                ops::get_v5_buckets_by_bucket_etag_config::NAME,
                ops::get_v5_buckets_by_bucket_etag_config::AUTH,
            ),
            (
                ops::get_v5_buckets_by_bucket_hourly_lifecycle::NAME,
                ops::get_v5_buckets_by_bucket_hourly_lifecycle::AUTH,
            ),
            (
                ops::get_v5_buckets_by_bucket_integrity_inventory::NAME,
                ops::get_v5_buckets_by_bucket_integrity_inventory::AUTH,
            ),
            (
                ops::get_v5_buckets_by_bucket_integrity_jobs_by_job::NAME,
                ops::get_v5_buckets_by_bucket_integrity_jobs_by_job::AUTH,
            ),
            (
                ops::post_v5_buckets_by_bucket_integrity_jobs_create_from_manifest::NAME,
                ops::post_v5_buckets_by_bucket_integrity_jobs_create_from_manifest::AUTH,
            ),
            (
                ops::post_v5_buckets_by_bucket_integrity_jobs::NAME,
                ops::post_v5_buckets_by_bucket_integrity_jobs::AUTH,
            ),
            (
                ops::post_v5_buckets_by_bucket_integrity_jobs_by_job_cancel::NAME,
                ops::post_v5_buckets_by_bucket_integrity_jobs_by_job_cancel::AUTH,
            ),
            (
                ops::post_v5_buckets_by_bucket_integrity_jobs_by_job_pause::NAME,
                ops::post_v5_buckets_by_bucket_integrity_jobs_by_job_pause::AUTH,
            ),
            (
                ops::post_v5_buckets_by_bucket_integrity_jobs_by_job_resume::NAME,
                ops::post_v5_buckets_by_bucket_integrity_jobs_by_job_resume::AUTH,
            ),
            (
                ops::post_v5_buckets_by_bucket_quota_check::NAME,
                ops::post_v5_buckets_by_bucket_quota_check::AUTH,
            ),
            (ops::post_v5_buckets_by_bucket_recover::NAME, ops::post_v5_buckets_by_bucket_recover::AUTH),
            (
                ops::patch_v5_buckets_by_bucket_replication_targets_by_target::NAME,
                ops::patch_v5_buckets_by_bucket_replication_targets_by_target::AUTH,
            ),
            (
                ops::post_v5_buckets_by_bucket_repair_replica_metadata::NAME,
                ops::post_v5_buckets_by_bucket_repair_replica_metadata::AUTH,
            ),
            (
                ops::post_v5_buckets_by_bucket_repair_replica_tags::NAME,
                ops::post_v5_buckets_by_bucket_repair_replica_tags::AUTH,
            ),
            (
                ops::post_v5_buckets_by_bucket_replication_targets::NAME,
                ops::post_v5_buckets_by_bucket_replication_targets::AUTH,
            ),
            (ops::get_v5_buckets_by_bucket_usage::NAME, ops::get_v5_buckets_by_bucket_usage::AUTH),
            (
                ops::patch_v5_buckets_by_bucket_durability::NAME,
                ops::patch_v5_buckets_by_bucket_durability::AUTH,
            ),
            (
                ops::patch_v5_buckets_by_bucket_etag_config::NAME,
                ops::patch_v5_buckets_by_bucket_etag_config::AUTH,
            ),
            (
                ops::patch_v5_buckets_by_bucket_hourly_lifecycle::NAME,
                ops::patch_v5_buckets_by_bucket_hourly_lifecycle::AUTH,
            ),
            (
                ops::post_v5_buckets_by_bucket_durability_reset::NAME,
                ops::post_v5_buckets_by_bucket_durability_reset::AUTH,
            ),
            (
                ops::post_v5_buckets_by_bucket_etag_config_reset::NAME,
                ops::post_v5_buckets_by_bucket_etag_config_reset::AUTH,
            ),
        ] {
            let mut request = route(name, auth, Some(&bucket));
            for &action in auth.actions() {
                request.action = action;
                assert_eq!(permission(&request).unwrap(), Permission::BucketRead);
            }
            request.route_bucket = Some(&other);
            assert!(permission(&request).is_err());
            request.route_bucket = Some(&bucket);
            request.action = "s3:PutObject";
            assert!(permission(&request).is_err());
        }
    }

    #[test]
    fn v5_object_actions_and_migration_changes_reject_scope_and_action_mismatches() {
        use ops::{
            patch_v5_buckets_by_bucket_migration as edit, post_v5_buckets_by_bucket_backfill_start as start,
            post_v5_buckets_by_bucket_migration_reset as reset, post_v5_buckets_by_bucket_object_deletions as deletion,
            post_v5_object_transfers as transfer,
        };
        let bucket = BucketName::new("photos").unwrap();
        let other = BucketName::new("different").unwrap();
        for (name, auth) in [
            (start::NAME, start::AUTH),
            (edit::NAME, edit::AUTH),
            (reset::NAME, reset::AUTH),
            (deletion::NAME, deletion::AUTH),
        ] {
            let mut request = route(name, auth, Some(&bucket));
            for &action in auth.actions() {
                request.action = action;
                assert_eq!(permission(&request).unwrap(), Permission::BucketRead);
            }
            request.route_bucket = Some(&other);
            assert!(permission(&request).is_err());
            request.route_bucket = Some(&bucket);
            request.action = "s3:PutObject";
            assert!(permission(&request).is_err());
        }
        let mut request = route(transfer::NAME, transfer::AUTH, None);
        for &action in transfer::AUTH.actions() {
            request.action = action;
            assert_eq!(permission(&request).unwrap(), Permission::SectionRead);
        }
        request.route_bucket = Some(&bucket);
        assert!(permission(&request).is_err());
        request.route_bucket = None;
        request.action = "s3:ForceDeleteObject";
        assert!(permission(&request).is_err());
    }

    #[test]
    fn v5_backfill_cancel_requires_the_existing_global_write_action_and_bound_bucket() {
        use ops::post_v5_buckets_by_bucket_backfill_cancel as cancel;
        let bucket = BucketName::new("photos").unwrap();
        let other = BucketName::new("different").unwrap();
        let mut request = route(cancel::NAME, cancel::AUTH, Some(&bucket));
        assert_eq!(cancel::AUTH.actions(), &["admin:SetBucketOnDemandMigration"]);
        assert_eq!(permission(&request).unwrap(), Permission::BucketRead);
        request.route_bucket = Some(&other);
        assert!(permission(&request).is_err());
        request.route_bucket = Some(&bucket);
        request.action = "admin:GetBucketOnDemandMigration";
        assert!(permission(&request).is_err());
    }

    #[test]
    fn v5_replication_target_deletion_requires_the_bound_target_write_action() {
        use ops::delete_v5_buckets_by_bucket_replication_targets_by_target as delete;
        let bucket = BucketName::new("photos").unwrap();
        let other = BucketName::new("different").unwrap();
        let mut request = route(delete::NAME, delete::AUTH, Some(&bucket));
        assert_eq!(delete::AUTH.actions(), &["admin:SetBucketTarget"]);
        assert_eq!(permission(&request).unwrap(), Permission::BucketRead);
        request.route_bucket = Some(&other);
        assert!(permission(&request).is_err());
        request.route_bucket = Some(&bucket);
        request.action = "admin:GetBucketTarget";
        assert!(permission(&request).is_err());
    }

    #[test]
    fn v5_bucket_replication_rule_changes_require_the_bound_write_action() {
        use ops::{
            post_v5_buckets_by_bucket_replication_remove_rule as remove, post_v5_buckets_by_bucket_replication_save_rule as save,
        };
        let bucket = BucketName::new("photos").unwrap();
        let other = BucketName::new("different").unwrap();
        for (name, auth) in [(remove::NAME, remove::AUTH), (save::NAME, save::AUTH)] {
            let mut request = route(name, auth, Some(&bucket));
            assert_eq!(auth.actions(), &["s3:PutReplicationConfiguration"]);
            assert_eq!(permission(&request).unwrap(), Permission::BucketRead);
            request.route_bucket = Some(&other);
            assert!(permission(&request).is_err());
            request.route_bucket = Some(&bucket);
            request.action = "s3:GetReplicationConfiguration";
            assert!(permission(&request).is_err());
        }
    }

    #[test]
    fn v5_tier_routes_require_the_service_scoped_list_action() {
        use ops::{get_v5_tiers as tiers, get_v5_tiers_by_tier_deletion_check as deletion_check};
        let bucket = BucketName::new("photos").unwrap();
        for (name, auth) in [(tiers::NAME, tiers::AUTH), (deletion_check::NAME, deletion_check::AUTH)] {
            let mut request = route(name, auth, None);
            assert_eq!(
                permission(&request).unwrap(),
                Permission::Admin {
                    action: Action::AdminAction(AdminAction::ListTierAction),
                    bucket: None
                }
            );
            request.route_bucket = Some(&bucket);
            assert!(permission(&request).is_err());
            request.route_bucket = None;
            request.action = "admin:SetTier";
            assert!(permission(&request).is_err());
        }
    }

    #[test]
    fn v5_operation_cancellation_defers_only_its_declared_run_permissions() {
        use ops::post_v5_operations_by_operation_cancel as cancel;
        let mut request = route(cancel::NAME, cancel::AUTH, None);
        for action in [
            "admin:Rebalance",
            "kms:Rekey",
            "admin:AddUserToGroup",
            "admin:RemoveUserFromGroup",
            "s3:ListBucket",
            "s3:ListBucketVersions",
            "s3:DeleteObject",
            "s3:DeleteObjectVersion",
        ] {
            request.action = action;
            assert_eq!(permission(&request).unwrap(), Permission::SectionRead);
        }
        request.action = "s3:GetReplicationConfiguration";
        assert!(permission(&request).is_err());
    }

    #[test]
    fn v5_kms_reads_require_service_control_without_a_bucket_or_key() {
        use ops::{get_v5_kms as overview, get_v5_kms_status as status};

        let bucket = BucketName::new("other-bucket").unwrap();
        for (name, auth) in [(overview::NAME, overview::AUTH), (status::NAME, status::AUTH)] {
            assert_eq!(auth.actions(), &["kms:ServiceControl"]);
            let mut read = route(name, auth, None);
            assert_eq!(permission(&read).unwrap(), Permission::SectionRead);
            for action in ["kms:Configure", "kms:Rekey", "admin:ServerInfo", "admin:*"] {
                read.action = action;
                assert!(permission(&read).is_err());
            }
            read.action = auth.action;
            read.route_bucket = Some(&bucket);
            assert!(permission(&read).is_err());
            read.route_bucket = None;
            read.subject = Some(&Subject::Caller);
            assert!(permission(&read).is_err());
        }
    }

    #[test]
    fn v5_configuration_backup_and_certificate_status_do_not_share_permissions() {
        use ops::{get_v5_kms_backup_status as backup, get_v5_kms_config as config, get_v5_tls_certificate as tls};

        for (name, auth, action, permission_expected) in [
            (config::NAME, config::AUTH, "kms:Configure", Permission::SectionRead),
            (
                ops::get_v5_kms_local_backup_status::NAME,
                ops::get_v5_kms_local_backup_status::AUTH,
                "kms:Backup",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_local_backups::NAME,
                ops::post_v5_kms_local_backups::AUTH,
                "kms:Backup",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_local_restores::NAME,
                ops::post_v5_kms_local_restores::AUTH,
                "kms:Restore",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_local_restores_abort::NAME,
                ops::post_v5_kms_local_restores_abort::AUTH,
                "kms:Restore",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_local_restores_validate::NAME,
                ops::post_v5_kms_local_restores_validate::AUTH,
                "kms:Restore",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_backups::NAME,
                ops::post_v5_kms_backups::AUTH,
                "kms:Backup",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_restores_validate::NAME,
                ops::post_v5_kms_restores_validate::AUTH,
                "kms:Restore",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_restores::NAME,
                ops::post_v5_kms_restores::AUTH,
                "kms:Restore",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_restores_by_restore_abort::NAME,
                ops::post_v5_kms_restores_by_restore_abort::AUTH,
                "kms:Restore",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_service_accounts_batch_delete::NAME,
                ops::post_v5_service_accounts_batch_delete::AUTH,
                "admin:RemoveServiceAccount",
                Permission::SectionRead,
            ),
            (
                ops::patch_v5_service_accounts_by_service_account::NAME,
                ops::patch_v5_service_accounts_by_service_account::AUTH,
                "admin:UpdateServiceAccount",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_service_accounts_by_service_account_rotate_secret::NAME,
                ops::post_v5_service_accounts_by_service_account_rotate_secret::AUTH,
                "admin:UpdateServiceAccount",
                Permission::SectionRead,
            ),
            (
                ops::delete_v5_service_accounts_by_service_account::NAME,
                ops::delete_v5_service_accounts_by_service_account::AUTH,
                "admin:RemoveServiceAccount",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_configure::NAME,
                ops::post_v5_kms_configure::AUTH,
                "kms:Configure",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_reconfigure::NAME,
                ops::post_v5_kms_reconfigure::AUTH,
                "kms:Configure",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_start::NAME,
                ops::post_v5_kms_start::AUTH,
                "kms:ServiceControl",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_stop::NAME,
                ops::post_v5_kms_stop::AUTH,
                "kms:ServiceControl",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_reload::NAME,
                ops::post_v5_kms_reload::AUTH,
                "kms:ServiceControl",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_clear_cache::NAME,
                ops::post_v5_kms_clear_cache::AUTH,
                "kms:ClearCache",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_keys_by_key_destroy::NAME,
                ops::post_v5_kms_keys_by_key_destroy::AUTH,
                "kms:DeleteKey",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_keys_by_key_generate_data_key::NAME,
                ops::post_v5_kms_keys_by_key_generate_data_key::AUTH,
                "kms:GenerateDataKey",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_rekey::NAME,
                ops::post_v5_kms_rekey::AUTH,
                "kms:Rekey",
                Permission::SectionRead,
            ),
            (
                ops::patch_v5_kms_keys_by_key::NAME,
                ops::patch_v5_kms_keys_by_key::AUTH,
                "kms:UpdateKeyDescription",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_keys_by_key_add_tags::NAME,
                ops::post_v5_kms_keys_by_key_add_tags::AUTH,
                "kms:TagResource",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_keys_by_key_remove_tags::NAME,
                ops::post_v5_kms_keys_by_key_remove_tags::AUTH,
                "kms:UntagResource",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_keys_by_key_enable::NAME,
                ops::post_v5_kms_keys_by_key_enable::AUTH,
                "kms:EnableKey",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_keys_by_key_disable::NAME,
                ops::post_v5_kms_keys_by_key_disable::AUTH,
                "kms:DisableKey",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_keys_by_key_schedule_deletion::NAME,
                ops::post_v5_kms_keys_by_key_schedule_deletion::AUTH,
                "kms:DeleteKey",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_keys_by_key_cancel_deletion::NAME,
                ops::post_v5_kms_keys_by_key_cancel_deletion::AUTH,
                "kms:DeleteKey",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_keys_by_key_rotate::NAME,
                ops::post_v5_kms_keys_by_key_rotate::AUTH,
                "kms:RotateKey",
                Permission::SectionRead,
            ),
            (
                ops::post_v5_kms_keys::NAME,
                ops::post_v5_kms_keys::AUTH,
                "kms:Configure",
                Permission::SectionRead,
            ),
            (
                ops::patch_v5_kms_config::NAME,
                ops::patch_v5_kms_config::AUTH,
                "kms:Configure",
                Permission::SectionRead,
            ),
            (backup::NAME, backup::AUTH, "kms:Backup", Permission::SectionRead),
            (
                tls::NAME,
                tls::AUTH,
                "admin:TLSCertificateStatus",
                Permission::Admin {
                    action: Action::AdminAction(AdminAction::TLSCertificateStatusAdminAction),
                    bucket: None,
                },
            ),
        ] {
            assert_eq!(auth.actions(), &[action]);
            let mut read = route(name, auth, None);
            assert_eq!(permission(&read).unwrap(), permission_expected);
            for other in [
                "kms:ServiceControl",
                "kms:Configure",
                "kms:Backup",
                "admin:TLSCertificatePublish",
                "admin:TLSCertificateStatus",
            ] {
                if other != action {
                    read.action = other;
                    assert!(permission(&read).is_err());
                }
            }
            read.action = action;
            read.subject = Some(&Subject::Caller);
            assert!(permission(&read).is_err());
        }
    }

    #[test]
    fn v5_service_reads_validate_scope_before_dispatching_independent_sections() {
        use ops::{
            get_v5_background_heal as background, get_v5_cluster as cluster, get_v5_cluster_snapshot as snapshot,
            get_v5_data_usage as usage, get_v5_expiry_status as expiry, get_v5_heal_summary as summary,
            get_v5_health_report as health, get_v5_object_data_cache as cache, get_v5_operations as operations,
            get_v5_operations_by_operation as operation, get_v5_operations_by_operation_results as operation_results,
            get_v5_profiling_status as profiling, get_v5_replacement_recovery as recovery, get_v5_scanner as scanner,
            get_v5_site_replication as topology, get_v5_site_replication_status as status,
            get_v5_site_resyncs_by_resync as resync, get_v5_storage as storage, get_v5_tls_diagnostics as tls,
            get_v5_usage_recovery_intents_by_intent as intent,
            post_v5_vector_buckets_by_vector_bucket_indexes_by_index_vectors_check_keys as vector_keys,
            post_v5_vector_buckets_by_vector_bucket_indexes_by_index_vectors_query_by_key as vector_query,
        };
        let bucket = BucketName::new("other-bucket").unwrap();
        assert_eq!(background::AUTH.actions(), &["admin:Heal"]);
        assert_eq!(
            ops::post_v5_policy_bindings_search::AUTH.actions(),
            &["admin:ListGroups", "admin:ListUsers", "admin:ListUserPolicies"]
        );
        assert_eq!(summary::AUTH.actions(), &["admin:Heal"]);
        assert_eq!(cache::AUTH.actions(), &["admin:ServerInfo"]);
        assert_eq!(profiling::AUTH.actions(), &["admin:Profiling"]);
        assert_eq!(recovery::AUTH.actions(), &["admin:Heal"]);
        assert_eq!(tls::AUTH.actions(), &["admin:Profiling"]);
        assert_eq!(scanner::AUTH.actions(), &["admin:ServerInfo"]);
        assert_eq!(ops::get_v5_scanner_config::AUTH.actions(), &["admin:ServerInfo"]);
        assert_eq!(ops::get_v5_scanner_progress::AUTH.actions(), &["admin:ServerInfo"]);
        assert_eq!(ops::put_v5_scanner_config::AUTH.actions(), &["admin:ConfigUpdate"]);
        assert_eq!(expiry::AUTH.actions(), &["admin:ServerInfo"]);
        assert_eq!(intent::AUTH.actions(), &["admin:ConfigUpdate"]);
        assert_eq!(resync::AUTH.actions(), &["admin:SiteReplicationResync"]);
        assert_eq!(topology::AUTH.actions(), &["admin:SiteReplicationInfo"]);
        assert_eq!(status::AUTH.actions(), &["admin:SiteReplicationInfo"]);
        for (name, auth, expected) in [
            (background::NAME, background::AUTH, Some(AdminAction::HealAdminAction)),
            (
                ops::get_v5_configuration_directives::NAME,
                ops::get_v5_configuration_directives::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::get_v5_configuration::NAME,
                ops::get_v5_configuration::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::put_v5_configuration_directives::NAME,
                ops::put_v5_configuration_directives::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::patch_v5_configuration::NAME,
                ops::patch_v5_configuration::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::post_v5_config_revisions_by_revision_restore::NAME,
                ops::post_v5_config_revisions_by_revision_restore::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::post_v5_config_revisions_purge::NAME,
                ops::post_v5_config_revisions_purge::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::post_v5_iam_imports::NAME,
                ops::post_v5_iam_imports::AUTH,
                Some(AdminAction::ImportIAMAction),
            ),
            (
                ops::post_v5_inspection_archives::NAME,
                ops::post_v5_inspection_archives::AUTH,
                Some(AdminAction::InspectDataAction),
            ),
            (
                ops::post_v5_tls_certificate_publish::NAME,
                ops::post_v5_tls_certificate_publish::AUTH,
                Some(AdminAction::TLSCertificatePublishAdminAction),
            ),
            (
                ops::post_v5_plugin_delegations_by_delegation_runs::NAME,
                ops::post_v5_plugin_delegations_by_delegation_runs::AUTH,
                Some(AdminAction::SubmitPluginJobAction),
            ),
            (
                ops::get_v5_plugin_delegations_by_delegation_runs::NAME,
                ops::get_v5_plugin_delegations_by_delegation_runs::AUTH,
                Some(AdminAction::ListPluginRunsAction),
            ),
            (
                ops::get_v5_plugin_delegations_by_delegation_runs_by_run::NAME,
                ops::get_v5_plugin_delegations_by_delegation_runs_by_run::AUTH,
                Some(AdminAction::GetPluginRunAction),
            ),
            (
                ops::get_v5_plugin_delegations_by_delegation_runs_by_run_events::NAME,
                ops::get_v5_plugin_delegations_by_delegation_runs_by_run_events::AUTH,
                Some(AdminAction::ListPluginRunsAction),
            ),
            (
                ops::post_v5_plugin_delegations_by_delegation_runs_by_run_cancel::NAME,
                ops::post_v5_plugin_delegations_by_delegation_runs_by_run_cancel::AUTH,
                Some(AdminAction::CancelPluginRunAction),
            ),
            (
                ops::post_v5_plugin_delegations_by_delegation_runs_by_run_replay::NAME,
                ops::post_v5_plugin_delegations_by_delegation_runs_by_run_replay::AUTH,
                Some(AdminAction::ReplayPluginRunAction),
            ),
            (
                ops::post_v5_identity_providers::NAME,
                ops::post_v5_identity_providers::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::patch_v5_identity_providers_by_provider::NAME,
                ops::patch_v5_identity_providers_by_provider::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::delete_v5_identity_providers_by_provider::NAME,
                ops::delete_v5_identity_providers_by_provider::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::post_v5_identity_providers_validate::NAME,
                ops::post_v5_identity_providers_validate::AUTH,
                Some(AdminAction::ServerInfoAdminAction),
            ),
            (
                ops::post_v5_access_keys_revoke_sessions::NAME,
                ops::post_v5_access_keys_revoke_sessions::AUTH,
                Some(AdminAction::RemoveServiceAccountAdminAction),
            ),
            (
                ops::post_v5_identity_providers_by_provider_revoke_tokens::NAME,
                ops::post_v5_identity_providers_by_provider_revoke_tokens::AUTH,
                Some(AdminAction::RemoveServiceAccountAdminAction),
            ),
            (
                ops::post_v5_plugin_delegations::NAME,
                ops::post_v5_plugin_delegations::AUTH,
                Some(AdminAction::CreatePluginDelegationAction),
            ),
            (
                ops::get_v5_plugin_delegations_by_delegation::NAME,
                ops::get_v5_plugin_delegations_by_delegation::AUTH,
                Some(AdminAction::GetPluginDelegationAction),
            ),
            (
                ops::post_v5_plugin_delegations_by_delegation_issue_attempt::NAME,
                ops::post_v5_plugin_delegations_by_delegation_issue_attempt::AUTH,
                Some(AdminAction::IssuePluginAttemptAction),
            ),
            (
                ops::post_v5_plugin_delegations_by_delegation_revoke::NAME,
                ops::post_v5_plugin_delegations_by_delegation_revoke::AUTH,
                Some(AdminAction::RevokePluginDelegationAction),
            ),
            (
                ops::post_v5_policy_bindings_batch_replace::NAME,
                ops::post_v5_policy_bindings_batch_replace::AUTH,
                Some(AdminAction::AttachPolicyAdminAction),
            ),
            (
                ops::post_v5_users_batch_delete::NAME,
                ops::post_v5_users_batch_delete::AUTH,
                Some(AdminAction::DeleteUserAdminAction),
            ),
            (
                ops::get_v5_gateway_key_inventory::NAME,
                ops::get_v5_gateway_key_inventory::AUTH,
                Some(AdminAction::InspectDataAction),
            ),
            (
                ops::post_v5_service_accounts::NAME,
                ops::post_v5_service_accounts::AUTH,
                Some(AdminAction::CreateServiceAccountAdminAction),
            ),
            (
                ops::post_v5_service_accounts_issue::NAME,
                ops::post_v5_service_accounts_issue::AUTH,
                Some(AdminAction::CreateServiceAccountAdminAction),
            ),
            (
                ops::post_v5_users_by_user_reset_mfa::NAME,
                ops::post_v5_users_by_user_reset_mfa::AUTH,
                Some(AdminAction::EnableUserAdminAction),
            ),
            (
                ops::get_v5_batch_jobs::NAME,
                ops::get_v5_batch_jobs::AUTH,
                Some(AdminAction::ListBatchJobsAction),
            ),
            (
                ops::get_v5_batch_jobs_by_job::NAME,
                ops::get_v5_batch_jobs_by_job::AUTH,
                Some(AdminAction::DescribeBatchJobAction),
            ),
            (
                ops::get_v5_batch_jobs_by_job_status::NAME,
                ops::get_v5_batch_jobs_by_job_status::AUTH,
                Some(AdminAction::DescribeBatchJobAction),
            ),
            (
                ops::post_v5_batch_jobs::NAME,
                ops::post_v5_batch_jobs::AUTH,
                Some(AdminAction::StartBatchJobAction),
            ),
            (
                ops::post_v5_batch_jobs_by_job_cancel::NAME,
                ops::post_v5_batch_jobs_by_job_cancel::AUTH,
                Some(AdminAction::CancelBatchJobAction),
            ),
            (
                ops::get_v5_config_sections_by_section::NAME,
                ops::get_v5_config_sections_by_section::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::get_v5_config_schemas_by_schema::NAME,
                ops::get_v5_config_schemas_by_schema::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::get_v5_config_revisions::NAME,
                ops::get_v5_config_revisions::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::patch_v5_config_sections_by_section::NAME,
                ops::patch_v5_config_sections_by_section::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::post_v5_config_sections_by_section_reset::NAME,
                ops::post_v5_config_sections_by_section_reset::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::post_v5_users::NAME,
                ops::post_v5_users::AUTH,
                Some(AdminAction::CreateUserAdminAction),
            ),
            (
                ops::post_v5_users_by_user_reset_secret::NAME,
                ops::post_v5_users_by_user_reset_secret::AUTH,
                Some(AdminAction::CreateUserAdminAction),
            ),
            (
                ops::post_v5_audit_targets::NAME,
                ops::post_v5_audit_targets::AUTH,
                Some(AdminAction::SetBucketTargetAction),
            ),
            (
                ops::patch_v5_audit_targets_by_target::NAME,
                ops::patch_v5_audit_targets_by_target::AUTH,
                Some(AdminAction::SetBucketTargetAction),
            ),
            (
                ops::delete_v5_audit_targets_by_target::NAME,
                ops::delete_v5_audit_targets_by_target::AUTH,
                Some(AdminAction::SetBucketTargetAction),
            ),
            (
                ops::post_v5_notification_targets::NAME,
                ops::post_v5_notification_targets::AUTH,
                Some(AdminAction::SetBucketTargetAction),
            ),
            (
                ops::patch_v5_notification_targets_by_target::NAME,
                ops::patch_v5_notification_targets_by_target::AUTH,
                Some(AdminAction::SetBucketTargetAction),
            ),
            (
                ops::delete_v5_notification_targets_by_target::NAME,
                ops::delete_v5_notification_targets_by_target::AUTH,
                Some(AdminAction::SetBucketTargetAction),
            ),
            (
                ops::post_v5_users_by_user_enable::NAME,
                ops::post_v5_users_by_user_enable::AUTH,
                Some(AdminAction::EnableUserAdminAction),
            ),
            (
                ops::post_v5_users_by_user_disable::NAME,
                ops::post_v5_users_by_user_disable::AUTH,
                Some(AdminAction::DisableUserAdminAction),
            ),
            (
                ops::delete_v5_users_by_user::NAME,
                ops::delete_v5_users_by_user::AUTH,
                Some(AdminAction::DeleteUserAdminAction),
            ),
            (
                ops::post_v5_policy_bindings_attach::NAME,
                ops::post_v5_policy_bindings_attach::AUTH,
                Some(AdminAction::AttachPolicyAdminAction),
            ),
            (
                ops::post_v5_policy_bindings_detach::NAME,
                ops::post_v5_policy_bindings_detach::AUTH,
                Some(AdminAction::AttachPolicyAdminAction),
            ),
            (
                ops::post_v5_policy_bindings_replace::NAME,
                ops::post_v5_policy_bindings_replace::AUTH,
                Some(AdminAction::AttachPolicyAdminAction),
            ),
            (
                ops::post_v5_plugin_instances::NAME,
                ops::post_v5_plugin_instances::AUTH,
                Some(AdminAction::SetBucketTargetAction),
            ),
            (
                ops::patch_v5_plugin_instances_by_instance::NAME,
                ops::patch_v5_plugin_instances_by_instance::AUTH,
                Some(AdminAction::SetBucketTargetAction),
            ),
            (
                ops::delete_v5_plugin_instances_by_instance::NAME,
                ops::delete_v5_plugin_instances_by_instance::AUTH,
                Some(AdminAction::SetBucketTargetAction),
            ),
            (
                ops::post_v5_profiles::NAME,
                ops::post_v5_profiles::AUTH,
                Some(AdminAction::ProfilingAdminAction),
            ),
            (
                ops::post_v5_profiles_by_profile_stop::NAME,
                ops::post_v5_profiles_by_profile_stop::AUTH,
                Some(AdminAction::ProfilingAdminAction),
            ),
            (
                ops::post_v5_policies::NAME,
                ops::post_v5_policies::AUTH,
                Some(AdminAction::CreatePolicyAdminAction),
            ),
            (
                ops::patch_v5_policies_by_policy::NAME,
                ops::patch_v5_policies_by_policy::AUTH,
                Some(AdminAction::CreatePolicyAdminAction),
            ),
            (
                ops::delete_v5_policies_by_policy::NAME,
                ops::delete_v5_policies_by_policy::AUTH,
                Some(AdminAction::DeletePolicyAdminAction),
            ),
            (
                ops::get_v5_extensions::NAME,
                ops::get_v5_extensions::AUTH,
                Some(AdminAction::ServerInfoAdminAction),
            ),
            (
                ops::get_v5_extension_instances::NAME,
                ops::get_v5_extension_instances::AUTH,
                Some(AdminAction::GetBucketTargetAction),
            ),
            (
                ops::get_v5_plugins::NAME,
                ops::get_v5_plugins::AUTH,
                Some(AdminAction::ServerInfoAdminAction),
            ),
            (
                ops::get_v5_plugin_instances::NAME,
                ops::get_v5_plugin_instances::AUTH,
                Some(AdminAction::GetBucketTargetAction),
            ),
            (
                ops::get_v5_plugin_instances_by_instance::NAME,
                ops::get_v5_plugin_instances_by_instance::AUTH,
                Some(AdminAction::GetBucketTargetAction),
            ),
            (
                ops::delete_v5_groups_by_group::NAME,
                ops::delete_v5_groups_by_group::AUTH,
                Some(AdminAction::RemoveUserFromGroupAdminAction),
            ),
            (
                ops::patch_v5_storage_units::NAME,
                ops::patch_v5_storage_units::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::patch_v5_module_switches::NAME,
                ops::patch_v5_module_switches::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (
                ops::post_v5_speed_tests::NAME,
                ops::post_v5_speed_tests::AUTH,
                Some(AdminAction::HealthInfoAdminAction),
            ),
            (
                ops::get_v5_notification_targets_by_target_subscriptions::NAME,
                ops::get_v5_notification_targets_by_target_subscriptions::AUTH,
                Some(AdminAction::GetBucketTargetAction),
            ),
            (
                ops::get_v5_heal_responsibilities::NAME,
                ops::get_v5_heal_responsibilities::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (
                ops::get_v5_nodes_by_node_heal_responsibilities::NAME,
                ops::get_v5_nodes_by_node_heal_responsibilities::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (
                ops::get_v5_nodes_by_node_heal_responsibilities_by_responsibility::NAME,
                ops::get_v5_nodes_by_node_heal_responsibilities_by_responsibility::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (ops::get_v5_locks::NAME, ops::get_v5_locks::AUTH, Some(AdminAction::TopLocksAdminAction)),
            (
                ops::get_v5_top_locks::NAME,
                ops::get_v5_top_locks::AUTH,
                Some(AdminAction::TopLocksAdminAction),
            ),
            (
                ops::post_v5_locks_by_lock_force_unlock::NAME,
                ops::post_v5_locks_by_lock_force_unlock::AUTH,
                Some(AdminAction::ForceUnlockAdminAction),
            ),
            (
                ops::post_v5_heal_responsibilities_by_responsibility_refresh::NAME,
                ops::post_v5_heal_responsibilities_by_responsibility_refresh::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (
                ops::post_v5_heal_responsibilities_by_responsibility_recheck::NAME,
                ops::post_v5_heal_responsibilities_by_responsibility_recheck::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (
                ops::post_v5_heal_responsibilities_by_responsibility_accept_unverified_risk::NAME,
                ops::post_v5_heal_responsibilities_by_responsibility_accept_unverified_risk::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (
                ops::post_v5_nodes_by_node_heal_responsibilities_by_responsibility_refresh::NAME,
                ops::post_v5_nodes_by_node_heal_responsibilities_by_responsibility_refresh::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (
                ops::post_v5_nodes_by_node_heal_responsibilities_by_responsibility_recheck::NAME,
                ops::post_v5_nodes_by_node_heal_responsibilities_by_responsibility_recheck::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (
                ops::post_v5_nodes_by_node_heal_responsibilities_by_responsibility_accept_unverified_risk::NAME,
                ops::post_v5_nodes_by_node_heal_responsibilities_by_responsibility_accept_unverified_risk::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (
                ops::post_v5_nodes_by_node_freeze::NAME,
                ops::post_v5_nodes_by_node_freeze::AUTH,
                Some(AdminAction::ServiceFreezeAdminAction),
            ),
            (
                ops::post_v5_nodes_by_node_unfreeze::NAME,
                ops::post_v5_nodes_by_node_unfreeze::AUTH,
                Some(AdminAction::ServiceFreezeAdminAction),
            ),
            (
                ops::post_v5_object_data_cache_flush::NAME,
                ops::post_v5_object_data_cache_flush::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (summary::NAME, summary::AUTH, Some(AdminAction::HealAdminAction)),
            (
                ops::post_v5_pools_check_config::NAME,
                ops::post_v5_pools_check_config::AUTH,
                Some(AdminAction::DecommissionAdminAction),
            ),
            (
                ops::post_v5_pools_enter_maintenance::NAME,
                ops::post_v5_pools_enter_maintenance::AUTH,
                Some(AdminAction::DecommissionAdminAction),
            ),
            (
                ops::post_v5_pools_exit_maintenance::NAME,
                ops::post_v5_pools_exit_maintenance::AUTH,
                Some(AdminAction::DecommissionAdminAction),
            ),
            (
                ops::post_v5_pools_preflight_reload::NAME,
                ops::post_v5_pools_preflight_reload::AUTH,
                Some(AdminAction::DecommissionAdminAction),
            ),
            (
                ops::post_v5_heal_jobs::NAME,
                ops::post_v5_heal_jobs::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (
                ops::get_v5_heal_jobs_by_job::NAME,
                ops::get_v5_heal_jobs_by_job::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (
                ops::post_v5_heal_jobs_by_job_cancel::NAME,
                ops::post_v5_heal_jobs_by_job_cancel::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (
                ops::get_v5_delete_residue_inspection::NAME,
                ops::get_v5_delete_residue_inspection::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (
                ops::get_v5_delete_residues::NAME,
                ops::get_v5_delete_residues::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (
                ops::get_v5_delete_residues_by_residue::NAME,
                ops::get_v5_delete_residues_by_residue::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (
                ops::post_v5_delete_residues_by_residue_discard::NAME,
                ops::post_v5_delete_residues_by_residue_discard::AUTH,
                Some(AdminAction::HealAdminAction),
            ),
            (
                ops::get_v5_log_entries::NAME,
                ops::get_v5_log_entries::AUTH,
                Some(AdminAction::ConsoleLogAdminAction),
            ),
            (
                ops::get_v5_trace_entries::NAME,
                ops::get_v5_trace_entries::AUTH,
                Some(AdminAction::TraceAdminAction),
            ),
            (
                ops::get_v5_metric_samples::NAME,
                ops::get_v5_metric_samples::AUTH,
                Some(AdminAction::GetMetricsAction),
            ),
            (cache::NAME, cache::AUTH, Some(AdminAction::ServerInfoAdminAction)),
            (profiling::NAME, profiling::AUTH, Some(AdminAction::ProfilingAdminAction)),
            (recovery::NAME, recovery::AUTH, Some(AdminAction::HealAdminAction)),
            (tls::NAME, tls::AUTH, Some(AdminAction::ProfilingAdminAction)),
            (
                ops::get_v5_scanner_config::NAME,
                ops::get_v5_scanner_config::AUTH,
                Some(AdminAction::ServerInfoAdminAction),
            ),
            (
                ops::get_v5_scanner_progress::NAME,
                ops::get_v5_scanner_progress::AUTH,
                Some(AdminAction::ServerInfoAdminAction),
            ),
            (
                ops::put_v5_scanner_config::NAME,
                ops::put_v5_scanner_config::AUTH,
                Some(AdminAction::ConfigUpdateAdminAction),
            ),
            (scanner::NAME, scanner::AUTH, Some(AdminAction::ServerInfoAdminAction)),
            (expiry::NAME, expiry::AUTH, Some(AdminAction::ServerInfoAdminAction)),
            (intent::NAME, intent::AUTH, Some(AdminAction::ConfigUpdateAdminAction)),
            (resync::NAME, resync::AUTH, Some(AdminAction::SiteReplicationResyncAction)),
            (topology::NAME, topology::AUTH, Some(AdminAction::SiteReplicationInfoAction)),
            (status::NAME, status::AUTH, Some(AdminAction::SiteReplicationInfoAction)),
            (
                ops::get_v5_integrity_readiness::NAME,
                ops::get_v5_integrity_readiness::AUTH,
                Some(AdminAction::ServerInfoAdminAction),
            ),
            (
                ops::get_v5_site_replication_metadata::NAME,
                ops::get_v5_site_replication_metadata::AUTH,
                Some(AdminAction::SiteReplicationInfoAction),
            ),
            (
                ops::get_v5_site_replication_repair_status::NAME,
                ops::get_v5_site_replication_repair_status::AUTH,
                Some(AdminAction::SiteReplicationOperationAction),
            ),
            (
                ops::get_v5_site_replication_removal_capabilities::NAME,
                ops::get_v5_site_replication_removal_capabilities::AUTH,
                Some(AdminAction::SiteReplicationRemoveAction),
            ),
            (cluster::NAME, cluster::AUTH, Some(AdminAction::ServerInfoAdminAction)),
            (storage::NAME, storage::AUTH, Some(AdminAction::StorageInfoAdminAction)),
            (health::NAME, health::AUTH, Some(AdminAction::HealthInfoAdminAction)),
            (snapshot::NAME, snapshot::AUTH, None),
            (ops::post_v5_policy_bindings_search::NAME, ops::post_v5_policy_bindings_search::AUTH, None),
            (usage::NAME, usage::AUTH, None),
            (
                ops::get_v5_legacy_replica_metadata::NAME,
                ops::get_v5_legacy_replica_metadata::AUTH,
                Some(AdminAction::ReplicationDiff),
            ),
            (
                ops::get_v5_recovery_records::NAME,
                ops::get_v5_recovery_records::AUTH,
                Some(AdminAction::ListTierAction),
            ),
            (
                ops::get_v5_recovery_records_by_record::NAME,
                ops::get_v5_recovery_records_by_record::AUTH,
                Some(AdminAction::ListTierAction),
            ),
            (
                ops::get_v5_replication_failures::NAME,
                ops::get_v5_replication_failures::AUTH,
                Some(AdminAction::ReplicationDiff),
            ),
            (
                ops::get_v5_replication_metrics::NAME,
                ops::get_v5_replication_metrics::AUTH,
                Some(AdminAction::GetReplicationMetricsAction),
            ),
            (
                ops::get_v5_tier_stats::NAME,
                ops::get_v5_tier_stats::AUTH,
                Some(AdminAction::ListTierAction),
            ),
            (
                ops::get_v5_tiers_by_tier_latest_mutation::NAME,
                ops::get_v5_tiers_by_tier_latest_mutation::AUTH,
                Some(AdminAction::ListTierAction),
            ),
            (
                ops::get_v5_tiers_by_tier_mutations_by_mutation::NAME,
                ops::get_v5_tiers_by_tier_mutations_by_mutation::AUTH,
                Some(AdminAction::ListTierAction),
            ),
            (
                ops::get_v5_transition_jobs_by_job::NAME,
                ops::get_v5_transition_jobs_by_job::AUTH,
                Some(AdminAction::SetTierAction),
            ),
            (
                ops::get_v5_transition_state::NAME,
                ops::get_v5_transition_state::AUTH,
                Some(AdminAction::ListTierAction),
            ),
            (
                ops::get_v5_transition_transactions_by_transaction::NAME,
                ops::get_v5_transition_transactions_by_transaction::AUTH,
                Some(AdminAction::ListTierAction),
            ),
            (
                ops::post_v5_buckets_migrate_quota_protocol::NAME,
                ops::post_v5_buckets_migrate_quota_protocol::AUTH,
                Some(AdminAction::SetBucketQuotaAdminAction),
            ),
            (
                ops::post_v5_site_replication_test_network::NAME,
                ops::post_v5_site_replication_test_network::AUTH,
                Some(AdminAction::SiteReplicationOperationAction),
            ),
            (
                ops::post_v5_tiers_by_tier_verify::NAME,
                ops::post_v5_tiers_by_tier_verify::AUTH,
                Some(AdminAction::ListTierAction),
            ),
            (
                ops::delete_v5_tiers_by_tier::NAME,
                ops::delete_v5_tiers_by_tier::AUTH,
                Some(AdminAction::SetTierAction),
            ),
            (
                ops::patch_v5_replication_sites_by_site::NAME,
                ops::patch_v5_replication_sites_by_site::AUTH,
                Some(AdminAction::SiteReplicationAddAction),
            ),
            (
                ops::patch_v5_site_replication::NAME,
                ops::patch_v5_site_replication::AUTH,
                Some(AdminAction::SiteReplicationAddAction),
            ),
            (
                ops::patch_v5_tiers_by_tier::NAME,
                ops::patch_v5_tiers_by_tier::AUTH,
                Some(AdminAction::SetTierAction),
            ),
            (
                ops::post_v5_bucket_metadata_exports::NAME,
                ops::post_v5_bucket_metadata_exports::AUTH,
                None,
            ),
            (
                ops::post_v5_bucket_metadata_imports::NAME,
                ops::post_v5_bucket_metadata_imports::AUTH,
                None,
            ),
            (
                ops::post_v5_legacy_replica_metadata_repair::NAME,
                ops::post_v5_legacy_replica_metadata_repair::AUTH,
                None,
            ),
            (
                ops::post_v5_recovery_records_by_record_export::NAME,
                ops::post_v5_recovery_records_by_record_export::AUTH,
                Some(AdminAction::SetTierAction),
            ),
            (ops::post_v5_replication_diffs::NAME, ops::post_v5_replication_diffs::AUTH, None),
            (
                ops::post_v5_site_replication_edit_state::NAME,
                ops::post_v5_site_replication_edit_state::AUTH,
                Some(AdminAction::SiteReplicationOperationAction),
            ),
            (
                ops::post_v5_site_replication_rotate_service_account::NAME,
                ops::post_v5_site_replication_rotate_service_account::AUTH,
                Some(AdminAction::SiteReplicationOperationAction),
            ),
            (
                ops::post_v5_site_resyncs::NAME,
                ops::post_v5_site_resyncs::AUTH,
                Some(AdminAction::SiteReplicationResyncAction),
            ),
            (
                ops::post_v5_site_resyncs_by_resync_cancel::NAME,
                ops::post_v5_site_resyncs_by_resync_cancel::AUTH,
                Some(AdminAction::SiteReplicationResyncAction),
            ),
            (ops::post_v5_tiers::NAME, ops::post_v5_tiers::AUTH, Some(AdminAction::SetTierAction)),
            (
                ops::post_v5_tiers_by_tier_mutations_by_mutation_cancel::NAME,
                ops::post_v5_tiers_by_tier_mutations_by_mutation_cancel::AUTH,
                Some(AdminAction::SetTierAction),
            ),
            (
                ops::post_v5_tiers_by_tier_retry_cleanup::NAME,
                ops::post_v5_tiers_by_tier_retry_cleanup::AUTH,
                Some(AdminAction::SetTierAction),
            ),
            (
                ops::post_v5_tiers_clear::NAME,
                ops::post_v5_tiers_clear::AUTH,
                Some(AdminAction::SetTierAction),
            ),
            (
                ops::post_v5_transition_jobs::NAME,
                ops::post_v5_transition_jobs::AUTH,
                Some(AdminAction::SetTierAction),
            ),
            (
                ops::post_v5_transition_jobs_by_job_cancel::NAME,
                ops::post_v5_transition_jobs_by_job_cancel::AUTH,
                Some(AdminAction::SetTierAction),
            ),
            (
                ops::post_v5_recovery_records_by_record_abandon_remote_cleanup::NAME,
                ops::post_v5_recovery_records_by_record_abandon_remote_cleanup::AUTH,
                Some(AdminAction::SetTierAction),
            ),
            (
                ops::post_v5_recovery_records_by_record_retry_transition::NAME,
                ops::post_v5_recovery_records_by_record_retry_transition::AUTH,
                Some(AdminAction::SetTierAction),
            ),
            (
                ops::get_v5_site_replication_admin_endpoint::NAME,
                ops::get_v5_site_replication_admin_endpoint::AUTH,
                Some(AdminAction::SiteReplicationAddAction),
            ),
            (
                ops::put_v5_site_replication_admin_endpoint::NAME,
                ops::put_v5_site_replication_admin_endpoint::AUTH,
                Some(AdminAction::SiteReplicationAddAction),
            ),
            (
                ops::post_v5_site_replication_add_sites::NAME,
                ops::post_v5_site_replication_add_sites::AUTH,
                Some(AdminAction::SiteReplicationAddAction),
            ),
            (
                ops::post_v5_site_replication_remove_sites::NAME,
                ops::post_v5_site_replication_remove_sites::AUTH,
                Some(AdminAction::SiteReplicationRemoveAction),
            ),
            (
                ops::post_v5_site_replication_repair::NAME,
                ops::post_v5_site_replication_repair::AUTH,
                Some(AdminAction::SiteReplicationOperationAction),
            ),
            (
                ops::post_v5_transition_state_reconcile::NAME,
                ops::post_v5_transition_state_reconcile::AUTH,
                Some(AdminAction::SetTierAction),
            ),
            (
                ops::post_v5_transition_transactions_by_transaction_reconcile::NAME,
                ops::post_v5_transition_transactions_by_transaction_reconcile::AUTH,
                Some(AdminAction::SetTierAction),
            ),
            (operations::NAME, operations::AUTH, None),
            (operation::NAME, operation::AUTH, None),
            (operation_results::NAME, operation_results::AUTH, None),
            (vector_keys::NAME, vector_keys::AUTH, None),
            (vector_query::NAME, vector_query::AUTH, None),
        ] {
            let mut read = route(name, auth, None);
            let expected = expected.map_or(Permission::SectionRead, |action| Permission::Admin {
                action: Action::AdminAction(action),
                bucket: None,
            });
            for &action in auth.actions() {
                read.action = action;
                assert_eq!(permission(&read).unwrap(), expected);
            }
            read.action = if auth.actions().contains(&"admin:Heal") {
                resync::AUTH.action
            } else {
                "admin:Heal"
            };
            assert!(permission(&read).is_err(), "{name} must reject {}", read.action);
            read.action = auth.action;
            read.route_bucket = Some(&bucket);
            assert!(permission(&read).is_err());
            read.route_bucket = None;
            read.subject = Some(&Subject::Caller);
            assert!(permission(&read).is_err());
        }
    }

    #[test]
    fn storage_units_read_is_credential_only_and_write_requires_exact_config_update_shape() {
        use ops::{get_v3_storage_units as get, put_v3_storage_units as put};

        let bucket = BucketName::new("other-bucket").expect("valid bucket name");
        let mut read = route(get::NAME, get::AUTH, None);
        read.subject = Some(&Subject::Caller);
        assert_eq!(permission(&read).unwrap(), Permission::StorageUnitsRead);
        read.action = put::AUTH.action;
        assert_eq!(permission(&read).unwrap_err().code(), &S3ErrorCode::AccessDenied);
        read.action = get::AUTH.action;
        read.subject = None;
        assert_eq!(permission(&read).unwrap_err().code(), &S3ErrorCode::AccessDenied);
        read.subject = Some(&Subject::Caller);
        read.bucket = Some(&bucket);
        assert_eq!(permission(&read).unwrap_err().code(), &S3ErrorCode::AccessDenied);

        let mut write = route(put::NAME, put::AUTH, None);
        assert_eq!(
            permission(&write).unwrap(),
            Permission::Admin {
                action: Action::AdminAction(AdminAction::ConfigUpdateAdminAction),
                bucket: None,
            }
        );
        write.action = get::AUTH.action;
        assert_eq!(permission(&write).unwrap_err().code(), &S3ErrorCode::AccessDenied);
        write.action = put::AUTH.action;
        write.subject = Some(&Subject::Caller);
        assert_eq!(permission(&write).unwrap_err().code(), &S3ErrorCode::AccessDenied);
        write.subject = None;
        write.route_bucket = Some(&bucket);
        assert_eq!(permission(&write).unwrap_err().code(), &S3ErrorCode::AccessDenied);
    }

    #[test]
    fn hourly_lifecycle_routes_require_the_matching_bucket_action() {
        use ops::{get_v4_buckets_by_bucket_lifecycle_hourly as get, put_v4_buckets_by_bucket_lifecycle_hourly as put};

        let bucket = BucketName::new("runner-cache").expect("valid bucket name");
        for (operation, auth, wrong_action) in [
            (get::NAME, get::AUTH, put::AUTH.action),
            (put::NAME, put::AUTH, get::AUTH.action),
        ] {
            let mut request = route(operation, auth, Some(&bucket));
            assert_eq!(permission(&request).unwrap(), Permission::HourlyLifecycle);
            request.action = wrong_action;
            assert_eq!(permission(&request).unwrap_err().code(), &S3ErrorCode::AccessDenied);
            assert_eq!(permission(&route(operation, auth, None)).unwrap_err().code(), &S3ErrorCode::AccessDenied);
        }
    }

    #[test]
    fn replica_repair_keeps_version_authority_with_the_signed_handlers() {
        use ops::{
            get_v3_replication_legacy_metadata as preview, post_v3_replication_legacy_metadata as source,
            post_v3_replication_replica_metadata_by_bucket as metadata, post_v3_replication_replica_tags_by_bucket as tags,
        };

        let bucket = BucketName::new("destination").expect("valid bucket name");
        for (operation, auth, bucket) in [
            (preview::NAME, preview::AUTH, None),
            (source::NAME, source::AUTH, None),
            (metadata::NAME, metadata::AUTH, Some(&bucket)),
            (tags::NAME, tags::AUTH, Some(&bucket)),
        ] {
            let mut request = route(operation, auth, bucket);
            assert_eq!(permission(&request).unwrap(), Permission::ReplicaRepair);
            request.action = "admin:Heal";
            assert_eq!(permission(&request).unwrap_err().code(), &S3ErrorCode::AccessDenied);
            request.action = auth.action;
            request.subject = Some(&Subject::Caller);
            assert_eq!(permission(&request).unwrap_err().code(), &S3ErrorCode::AccessDenied);
        }
        for (operation, auth) in [(metadata::NAME, metadata::AUTH), (tags::NAME, tags::AUTH)] {
            assert_eq!(permission(&route(operation, auth, None)).unwrap_err().code(), &S3ErrorCode::AccessDenied);
        }
    }

    #[test]
    fn etag_permissions_use_the_bucket_bound_by_each_operation() {
        for (operation, auth) in [
            (ops::get_v3_bucket_etag_by_bucket::NAME, ops::get_v3_bucket_etag_by_bucket::AUTH),
            (ops::put_v3_bucket_etag_by_bucket::NAME, ops::put_v3_bucket_etag_by_bucket::AUTH),
            (ops::delete_v3_bucket_etag_by_bucket::NAME, ops::delete_v3_bucket_etag_by_bucket::AUTH),
        ] {
            for name in ["first-bucket", "second-bucket"] {
                let bucket = BucketName::new(name).expect("valid bucket name");
                let mut request = route(operation, auth, Some(&bucket));
                assert_eq!(
                    permission(&request).unwrap(),
                    Permission::Admin {
                        action: Action::AdminAction(AdminAction::ConfigUpdateAdminAction),
                        bucket: Some(name),
                    }
                );
                request.action = "admin:Heal";
                assert_eq!(permission(&request).unwrap_err().code(), &S3ErrorCode::AccessDenied);
                request.action = auth.action;
                request.subject = Some(&Subject::Caller);
                assert_eq!(permission(&request).unwrap_err().code(), &S3ErrorCode::AccessDenied);
            }
            assert_eq!(permission(&route(operation, auth, None)).unwrap_err().code(), &S3ErrorCode::AccessDenied);
        }
    }

    #[test]
    fn service_caller_and_unknown_permissions_stay_fail_closed() {
        for (operation, auth, expected) in [
            (
                ops::get_v3_version_check::NAME,
                ops::get_v3_version_check::AUTH,
                AdminAction::ServerInfoAdminAction,
            ),
            (
                ops::get_v3_scanner_config::NAME,
                ops::get_v3_scanner_config::AUTH,
                AdminAction::ServerInfoAdminAction,
            ),
            (
                ops::get_v3_scanner_progress::NAME,
                ops::get_v3_scanner_progress::AUTH,
                AdminAction::ServerInfoAdminAction,
            ),
            (
                ops::put_v3_scanner_config::NAME,
                ops::put_v3_scanner_config::AUTH,
                AdminAction::ConfigUpdateAdminAction,
            ),
            (
                ops::get_v4_heal_delete_residue::NAME,
                ops::get_v4_heal_delete_residue::AUTH,
                AdminAction::HealAdminAction,
            ),
            (
                ops::get_v4_heal_delete_residue_inspect::NAME,
                ops::get_v4_heal_delete_residue_inspect::AUTH,
                AdminAction::HealAdminAction,
            ),
            (
                ops::post_v4_heal_delete_residue_discard::NAME,
                ops::post_v4_heal_delete_residue_discard::AUTH,
                AdminAction::HealAdminAction,
            ),
            (
                ops::get_v4_heal_mrf_cluster::NAME,
                ops::get_v4_heal_mrf_cluster::AUTH,
                AdminAction::HealAdminAction,
            ),
            (
                ops::get_v4_heal_mrf_cluster_responsibilities::NAME,
                ops::get_v4_heal_mrf_cluster_responsibilities::AUTH,
                AdminAction::HealAdminAction,
            ),
            (
                ops::get_v4_heal_mrf_cluster_responsibilities_by_node_id_by_id::NAME,
                ops::get_v4_heal_mrf_cluster_responsibilities_by_node_id_by_id::AUTH,
                AdminAction::HealAdminAction,
            ),
            (
                ops::post_v4_heal_mrf_cluster_responsibilities_actions::NAME,
                ops::post_v4_heal_mrf_cluster_responsibilities_actions::AUTH,
                AdminAction::HealAdminAction,
            ),
            (
                ops::delete_v3_target_by_target_type_by_target_name::NAME,
                ops::delete_v3_target_by_target_type_by_target_name::AUTH,
                AdminAction::SetBucketTargetAction,
            ),
            (
                ops::get_v3_site_replication_remove_v2_capabilities::NAME,
                ops::get_v3_site_replication_remove_v2_capabilities::AUTH,
                AdminAction::SiteReplicationRemoveAction,
            ),
            (
                ops::put_v3_site_replication_peer_remove_v2::NAME,
                ops::put_v3_site_replication_peer_remove_v2::AUTH,
                AdminAction::SiteReplicationRemoveAction,
            ),
            (
                ops::put_v3_site_replication_remove_v2::NAME,
                ops::put_v3_site_replication_remove_v2::AUTH,
                AdminAction::SiteReplicationRemoveAction,
            ),
            (
                ops::post_v3_pools_config_check::NAME,
                ops::post_v3_pools_config_check::AUTH,
                AdminAction::DecommissionAdminAction,
            ),
            (
                ops::post_v3_pools_maintenance_enter::NAME,
                ops::post_v3_pools_maintenance_enter::AUTH,
                AdminAction::DecommissionAdminAction,
            ),
            (
                ops::post_v3_pools_maintenance_exit::NAME,
                ops::post_v3_pools_maintenance_exit::AUTH,
                AdminAction::DecommissionAdminAction,
            ),
            (
                ops::post_v3_pools_preflight::NAME,
                ops::post_v3_pools_preflight::AUTH,
                AdminAction::DecommissionAdminAction,
            ),
            (
                ops::post_v3_pools_reload::NAME,
                ops::post_v3_pools_reload::AUTH,
                AdminAction::DecommissionAdminAction,
            ),
        ] {
            let mut req = route(operation, auth, None);
            assert_eq!(
                permission(&req).unwrap(),
                Permission::Admin {
                    action: Action::AdminAction(expected),
                    bucket: None,
                }
            );
            req.action = "admin:ListUsers";
            assert_eq!(permission(&req).unwrap_err().code(), &S3ErrorCode::AccessDenied);
            req.action = auth.action;
            req.subject = Some(&Subject::Caller);
            assert_eq!(permission(&req).unwrap_err().code(), &S3ErrorCode::AccessDenied);
        }

        for (wire, expected) in [
            ("admin:ServerInfo", AdminAction::ServerInfoAdminAction),
            ("admin:Decommission", AdminAction::DecommissionAdminAction),
        ] {
            let mut req = route(
                ops::get_v3_pools_maintenance_status::NAME,
                AuthRequirement::new(wire, ResourceShape::Service),
                None,
            );
            assert_eq!(
                permission(&req).unwrap(),
                Permission::Admin {
                    action: Action::AdminAction(expected),
                    bucket: None,
                }
            );
            req.subject = Some(&Subject::Caller);
            assert_eq!(permission(&req).unwrap_err().code(), &S3ErrorCode::AccessDenied);
        }
        let wrong_maint = route(
            ops::get_v3_pools_maintenance_status::NAME,
            AuthRequirement::new("admin:Heal", ResourceShape::Service),
            None,
        );
        assert_eq!(permission(&wrong_maint).unwrap_err().code(), &S3ErrorCode::AccessDenied);

        let mut permissions = route(ops::post_v4_account_permissions::NAME, ops::post_v4_account_permissions::AUTH, None);
        assert_eq!(permission(&permissions).unwrap_err().code(), &S3ErrorCode::AccessDenied);
        permissions.subject = Some(&Subject::Caller);
        assert_eq!(permission(&permissions).unwrap(), Permission::Caller);
        permissions.action = "admin:Heal";
        assert_eq!(permission(&permissions).unwrap_err().code(), &S3ErrorCode::AccessDenied);

        for unmounted in ["rustfs:UnknownNativeAdmin", super::super::NAME] {
            let auth = AuthRequirement::new("admin:ServerInfo", ResourceShape::Service);
            assert_eq!(permission(&route(unmounted, auth, None)).unwrap_err().code(), &S3ErrorCode::InternalError);
        }
    }
}
