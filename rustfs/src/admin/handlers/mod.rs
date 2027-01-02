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

mod access_keys_v5;
pub mod account;
pub(crate) mod account_audit;
pub mod account_info;
pub mod account_permissions;
pub(crate) mod account_usage_v5;
pub(crate) mod admin_v5;
mod artifact_v5;
pub(crate) use artifact_v5::diagnostic_report_v5::start_diagnostic_cleanup;
pub mod audit;
mod audit_runtime_config;
mod background_heal_v5;
pub mod batch_job;
mod batch_jobs_v5;
mod bucket_delete_v5;
pub(crate) mod bucket_engines_v5;
mod bucket_lifecycle_v5;
pub mod bucket_meta;
mod bucket_meta_v5;
mod bucket_modes_v5;
mod bucket_notifications_v5;
mod bucket_provision_v5;
pub mod bucket_recovery;
mod bucket_recovery_v5;
mod bucket_replication_v5;
pub(crate) mod bucket_settings_v5;
pub(crate) mod bucket_summaries_v5;
mod bucket_usage_v5;
pub mod cluster_snapshot;
pub(crate) mod cluster_v5;
pub mod config_admin;
mod console_api;
pub(crate) const CONSOLE_KV_BODY_LIMIT: usize = (1 << 20) + 1024;
#[cfg(feature = "bucket-engines")]
mod console_kv;
mod console_sessions;
mod decommission_v5;
mod delete_residue_v5;
pub mod diagnostics;
mod diagnostics_v5;
pub mod durability;
pub mod etag;
pub mod event;
pub mod extensions;
pub mod gateway_key_inventory;
pub mod group;
pub(crate) mod groups_v5;
pub mod heal;
mod heal_summary_v5;
pub mod health;
pub(crate) mod health_report_v5;
pub(crate) mod hourly_lifecycle;
mod hourly_v5;
pub(crate) mod iam_directory_v5;
pub(crate) mod iam_error;
pub(crate) mod identity_providers_v5;
pub mod idp_compat;
pub mod ilm_transition;
pub mod inspect_archive;
pub(crate) mod inspection_v5;
pub mod integrity;
mod integrity_v5;
pub mod is_admin;
pub mod kms;
pub mod kms_audit;
pub mod kms_backup;
pub mod kms_dynamic;
pub mod kms_key_lifecycle;
pub mod kms_key_metadata;
pub mod kms_keys;
pub mod kms_management;
pub mod kms_rekey;
mod kms_v5;
pub(crate) mod kv_overview;
mod kv_verify_v5;
mod license_v5;
pub mod mfa;
pub mod module_switch;
mod mutation_receipt_v5;
mod mutation_v5;
mod node_control_v5;
mod notification_rules_v5;
mod notify_runtime_access;
pub(crate) mod object_api;
mod object_changes;
pub mod object_data_cache;
mod object_deletion_v5;
mod object_download;
pub(crate) mod object_entries_v5;
mod object_tags_v5;
mod object_transfer_v5;
mod object_upload;
pub(crate) mod object_versions_v5;
pub mod object_zip_download;
mod observation_stream;
mod observations_v5;
pub mod oidc;
pub mod on_demand_migration;
mod operation_cancel_v5;
mod operation_claims_v5;
pub(crate) mod pagination_v5;
pub mod plugin_attempt;
pub mod plugin_delegation;
mod plugin_delegations_v5;
mod plugin_runs_v5;
pub mod plugins_catalog;
pub mod plugins_instances;
pub mod policies;
pub(crate) mod policies_v5;
mod policy_preview_v5;
mod pool_actions_v5;
mod pool_inventory_v5;
mod pool_operations_v5;
pub mod pools;
mod pools_v5;
pub mod profile;
pub mod profile_admin;
pub mod quota;
mod quota_check_v5;
mod quota_migration_v5;
pub mod realtime;
pub mod rebalance;
mod recovery_identity;
mod replacement_recovery_v5;
pub mod replication;
pub(crate) mod runtime_v5;
pub(crate) mod s3_extension;
pub mod scanner;
mod scanner_v5;
mod self_service_v5;
pub mod service_account;
mod service_accounts_v5;
pub mod site_replication;
mod site_resync_v5;
pub mod storage_units;
pub mod sts;
pub mod system;
pub mod table_catalog;
mod target_descriptor;
mod target_directory_v5;
mod target_lists_v5;
mod target_read;
mod temporary_accounts_v5;
pub mod tier;
mod tier_lists_v5;
pub mod tls_certificate;
pub mod tls_debug;
pub mod trace;
mod upload_v5;
pub mod usage_prefix;
pub(crate) mod usage_v5;
pub mod user;
pub mod user_iam;
pub mod user_lifecycle;
pub mod user_policy_binding;
pub(crate) mod users_v5;
mod vector_keys_v5;
mod vector_query_v5;
pub mod version_check;

mod request_error {
    use rustfs_s3_types::{S3Error, s3_error};

    pub(super) fn invalid() -> S3Error {
        s3_error!(InvalidArgument)
    }

    pub(super) fn unavailable() -> S3Error {
        s3_error!(ServiceUnavailable)
    }
}

/// Serialize `payload` as the body of an admin JSON response.
///
/// Routes reached through the `/minio/admin` compat prefix carry an encrypted
/// body; `encode_compatible_admin_payload` decides that from the path, so every
/// handler must go through here rather than serializing directly, or a
/// MinIO client gets plaintext where it expects ciphertext.
pub(crate) fn owned_admin_json_response<T: serde::Serialize>(
    path: &str,
    secret_key: &str,
    status: http::StatusCode,
    payload: &T,
) -> rustfs_s3_types::S3Result<crate::admin::operation::AdminResponse> {
    let body = serde_json::to_vec(payload).map_err(|e| {
        rustfs_s3_types::S3Error::with_message(rustfs_s3_types::S3ErrorCode::InternalError, format!("serialize error: {e}"))
    })?;
    let (body, content_type) = crate::admin::utils::encode_compatible_admin_payload(path, secret_key, body)?;

    let mut header = hyper::HeaderMap::new();
    header.insert(http::header::CONTENT_TYPE, content_type.parse().expect("valid header value"));
    Ok(crate::admin::operation::AdminResponse::with_headers(
        status,
        rustfs_s3_types::Body::from(body),
        header,
    ))
}

fn supervise_admin_mutation_erased(
    operation: &'static str,
    mutation: futures::future::BoxFuture<'static, rustfs_s3_types::S3Result<Box<dyn std::any::Any + Send>>>,
) -> futures::future::BoxFuture<'static, rustfs_s3_types::S3Result<Box<dyn std::any::Any + Send>>> {
    Box::pin(async move {
        tokio::spawn(mutation).await.map_err(|err| {
            let outcome = if err.is_cancelled() { "cancelled" } else { "panicked" };
            rustfs_s3_types::s3_error!(InternalError, "{} task {}", operation, outcome)
        })?
    })
}

pub(crate) fn supervise_admin_mutation<T>(
    operation: &'static str,
    mutation: impl std::future::Future<Output = rustfs_s3_types::S3Result<T>> + Send + 'static,
) -> futures::future::BoxFuture<'static, rustfs_s3_types::S3Result<T>>
where
    T: Send + 'static,
{
    use futures::FutureExt as _;

    let erased = async move {
        let value = mutation.await?;
        Ok(Box::new(value) as Box<dyn std::any::Any + Send>)
    }
    .boxed();
    async move {
        let boxed = supervise_admin_mutation_erased(operation, erased).await?;
        boxed
            .downcast::<T>()
            .map(|value| *value)
            .map_err(|_| rustfs_s3_types::s3_error!(InternalError, "{} task type mismatch", operation))
    }
    .boxed()
}

// Keep v5 examples on the same private projections as the HTTP handlers.
#[cfg(test)]
fn assert_v5_golden(file: &str, value: &impl serde::Serialize) {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../contracts/golden/v5");
    let path = dir.join(file);
    let mut value = serde_json::to_value(value).expect("serialize v5 response");
    value.sort_all_objects();
    let wire = serde_json::to_string_pretty(&value).expect("format v5 response") + "\n";
    if std::env::var("UPDATE_GOLDEN").is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true")) {
        std::fs::create_dir_all(dir).expect("create v5 fixture directory");
        std::fs::write(&path, &wire).expect("save v5 fixture");
    }
    let expected = std::fs::read_to_string(&path).unwrap_or_else(|err| panic!("{}: {err}", path.display()));
    assert_eq!(wire, expected, "v5 contract drift in {file}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn owned_admin_json_response_encrypts_only_on_the_compat_prefix() {
        let payload = serde_json::json!({"users": ["alice", "bob"]});
        let plain = serde_json::to_vec(&payload).expect("payload serializes");

        let (status, headers, mut body) =
            owned_admin_json_response("/rustfs/admin/v3/list-users", "secret", http::StatusCode::OK, &payload)
                .expect("serializes")
                .into_parts();
        assert_eq!(status, http::StatusCode::OK);
        assert_eq!(headers.len(), 1);
        assert_eq!(
            headers.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        assert_eq!(body.store_all_limited(4096).await.expect("body reads").as_ref(), plain.as_slice());

        let (status, headers, mut body) =
            owned_admin_json_response("/minio/admin/v3/list-users", "secret", http::StatusCode::OK, &payload)
                .expect("serializes compat payload")
                .into_parts();
        assert_eq!(status, http::StatusCode::OK);
        assert_eq!(headers.len(), 1);
        assert_eq!(
            headers.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
            Some("application/octet-stream")
        );
        let encrypted = body.store_all_limited(4096).await.expect("compat body reads");
        assert_ne!(encrypted.as_ref(), plain.as_slice());
        let decrypted = rustfs_crypto::decrypt_stream_io(b"secret", &encrypted).expect("compat payload decrypts");
        assert_eq!(decrypted, plain);
    }

    #[test]
    fn test_handler_struct_creation() {
        // Test that handler structs can be created
        let _account_handler = account_info::AccountInfoHandler {};
        let _get_config_kv_handler = config_admin::GetConfigKVHandler {};
        let _set_config_kv_handler = config_admin::SetConfigKVHandler {};
        let _del_config_kv_handler = config_admin::DelConfigKVHandler {};
        let _help_config_kv_handler = config_admin::HelpConfigKVHandler {};
        let _get_config_handler = config_admin::GetConfigHandler {};
        let _set_config_handler = config_admin::SetConfigHandler {};
        let _list_audit_targets = audit::ListAuditTargets {};
        let _get_module_switches = module_switch::GetModuleSwitchesHandler {};
        let _get_storage_units = storage_units::GetStorageUnitsHandler {};
        let _update_storage_units = storage_units::UpdateStorageUnitsHandler {};
        let _get_version_check = version_check::GetVersionCheckHandler {};
        let _get_cluster_snapshot = cluster_snapshot::GetClusterSnapshotHandler {};
        let _get_extension_catalog = extensions::GetExtensionCatalogHandler {};
        let _list_extension_instances = extensions::ListExtensionInstancesHandler {};
        let _get_plugin_catalog = plugins_catalog::GetPluginCatalogHandler {};
        let _create_object_zip_download = object_zip_download::CreateObjectZipDownloadHandler {};
        let _set_on_demand_migration = on_demand_migration::SetBucketOnDemandMigrationHandler {};
        let _get_on_demand_migration = on_demand_migration::GetBucketOnDemandMigrationHandler {};
        let _delete_on_demand_migration = on_demand_migration::DeleteBucketOnDemandMigrationHandler {};
        let _on_demand_migration_status = on_demand_migration::GetBucketOnDemandMigrationStatusHandler {};
        let _list_plugin_instances = plugins_instances::ListPluginInstancesHandler {};
        let _get_plugin_instance = plugins_instances::GetPluginInstanceHandler {};
        let _put_plugin_instance = plugins_instances::PutPluginInstanceHandler {};
        let _delete_plugin_instance = plugins_instances::DeletePluginInstanceHandler {};
        let _update_module_switches = module_switch::UpdateModuleSwitchesHandler {};
        let _service_handler = system::ServiceHandle {};
        let _server_info_handler = system::ServerInfoHandler {};
        let _inspect_data_handler = system::InspectDataHandler {};
        let _storage_info_handler = system::StorageInfoHandler {};
        let _data_usage_handler = system::DataUsageInfoHandler {};
        let _metrics_handler = realtime::MetricsHandler {};
        let _recover_orphaned_bucket = bucket_recovery::RecoverOrphanedBucketHandler {};
        let _profile_handler = profile_admin::ProfileHandler {};
        let _profile_status_handler = profile_admin::ProfileStatusHandler {};
        let _tls_status_handler = tls_debug::TlsStatusHandler {};
        let _heal_handler = heal::HealHandler {};
        let _bg_heal_handler = heal::BackgroundHealStatusHandler {};
        let _replacement_recovery_status_handler = heal::ReplacementRecoveryStatusHandler {};
        let _replication_metrics_handler = replication::GetReplicationMetricsHandler {};
        let _set_remote_target_handler = replication::SetRemoteTargetHandler {};
        let _list_remote_target_handler = replication::ListRemoteTargetHandler {};
        let _remove_remote_target_handler = replication::RemoveRemoteTargetHandler {};
        let _scanner_status_handler = scanner::ScannerStatusHandler {};
        let _scanner_progress_handler = scanner::ScannerProgressHandler {};
        let _scanner_config_handler = scanner::ScannerConfigHandler {};
        let _scanner_config_update_handler = scanner::ScannerConfigUpdateHandler {};
        let _scanner_cycle_state_reset_handler = scanner::ScannerCycleStateResetHandler {};
        let _scanner_usage_state_reset_handler = scanner::ScannerUsageStateResetHandler {};
        let _ilm_expiry_status_handler = scanner::IlmExpiryStatusHandler {};
        let _manual_transition_handler = ilm_transition::ManualTransitionRunHandler {};
        let _manual_transition_status_handler = ilm_transition::ManualTransitionJobStatusHandler {};
        let _manual_transition_cancel_handler = ilm_transition::ManualTransitionJobCancelHandler {};
        let _site_replication_add_handler = site_replication::SiteReplicationAddHandler {};
        let _site_replication_info_handler = site_replication::SiteReplicationInfoHandler {};
        let _site_replication_status_handler = site_replication::SiteReplicationStatusHandler {};
        let _table_catalog_config_handler = table_catalog::GetCatalogConfigHandler {};

        // Just verify they can be created without panicking
        // Test passes if we reach this point without panicking
    }

    #[tokio::test]
    async fn supervised_admin_mutation_survives_waiter_cancellation() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (completed_tx, completed_rx) = tokio::sync::oneshot::channel();

        let waiter = tokio::spawn(async move {
            supervise_admin_mutation("test mutation", async move {
                let _ = started_tx.send(());
                let _ = release_rx.await;
                let _ = completed_tx.send(());
                Ok(())
            })
            .await
        });

        started_rx.await.expect("mutation started");
        waiter.abort();
        release_tx.send(()).expect("release mutation");
        tokio::time::timeout(std::time::Duration::from_secs(1), completed_rx)
            .await
            .expect("detached mutation should complete")
            .expect("completion signal");
    }

    #[tokio::test]
    async fn supervised_admin_mutation_does_not_expose_panic_payload() {
        let error = supervise_admin_mutation::<()>("test mutation", async {
            panic!("do-not-expose-payload");
        })
        .await
        .expect_err("panicking mutation should fail");

        let rendered = error.to_string();
        assert!(rendered.contains("panicked"));
        assert!(!rendered.contains("do-not-expose-payload"));
    }

    // Note: Testing the actual async handler implementations requires:
    // 1. Owned admin request setup with proper headers, URI, and credentials
    // 2. Global object store initialization
    // 3. IAM system initialization
    // 4. Mock or real backend services
    // 5. Authentication and authorization setup
    //
    // These are better suited for integration tests with proper test infrastructure.
    // The current tests focus on data structures and basic functionality that can be
    // tested in isolation without complex dependencies.
}
