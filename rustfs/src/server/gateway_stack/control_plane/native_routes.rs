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

//! Native admin routes served ahead of the host's control-plane catch-all.
//!
//! Admin routes with native pre-body admission are mounted here. Object Lambda requests route
//! through `GatewayStack::object_lambda_fallback`, preserving header-signed and presigned
//! `?lambdaArn=...` requests (#1577).

use super::{Host, NAME, ROUTER};
use rustfs_gateway::ServiceBuilder;
use rustfs_gateway_core::dialect::{ClaimedRoute, DialectBuilder, OverlayRow};
use rustfs_gateway_core::route::ShadowingDecl;
use rustfs_gateway_dialect_rustfs_admin::{AdminOperation, native::ops};
use std::sync::Arc;

const fn shadows_control_plane(winner: &'static str) -> ShadowingDecl {
    ShadowingDecl {
        winner,
        shadowed: NAME,
        reason: "The registered admin handler precedes the control-plane catch-all.",
        evidence: &[ROUTER],
    }
}

macro_rules! native_routes {
    ($($module:ident::$operation:ident),+ $(,)?) => {
        const ROWS: &[OverlayRow] = &[$(ops::$module::OVERLAY_ROW),+];

        pub(super) fn declare(builder: DialectBuilder) -> DialectBuilder {
            $(
                let builder = builder.declare_claimed::<ops::$module::$operation>(ClaimedRoute {
                    precedence: ops::$module::$operation::PRECEDENCE,
                    rows: ops::$module::$operation::rows(),
                    shadows: const { &[shadows_control_plane(ops::$module::NAME)] },
                    bucket_param: ops::$module::$operation::BUCKET,
                });
            )+
            builder
        }

        pub(super) fn register(builder: ServiceBuilder, host: &Arc<Host>) -> ServiceBuilder {
            builder$(.register::<ops::$module::$operation, _>(Arc::clone(host)))+
        }
    };
}

native_routes!(
    delete_v3_bucket_etag_by_bucket::DeleteV3BucketEtagByBucket,
    delete_v3_target_by_target_type_by_target_name::DeleteV3TargetByTargetTypeByTargetName,
    delete_v5_audit_targets_by_target::DeleteV5AuditTargetsByTarget,
    delete_v5_buckets_by_bucket::DeleteV5BucketsByBucket,
    delete_v5_buckets_by_bucket_replication_targets_by_target::DeleteV5BucketsByBucketReplicationTargetsByTarget,
    delete_v5_groups_by_group::DeleteV5GroupsByGroup,
    delete_v5_identity_providers_by_provider::DeleteV5IdentityProvidersByProvider,
    delete_v5_notification_targets_by_target::DeleteV5NotificationTargetsByTarget,
    delete_v5_plugin_instances_by_instance::DeleteV5PluginInstancesByInstance,
    delete_v5_policies_by_policy::DeleteV5PoliciesByPolicy,
    delete_v5_service_accounts_by_service_account::DeleteV5ServiceAccountsByServiceAccount,
    delete_v5_tiers_by_tier::DeleteV5TiersByTier,
    delete_v5_uploads_by_upload::DeleteV5UploadsByUpload,
    delete_v5_users_by_user::DeleteV5UsersByUser,
    get_media_v5_artifacts_by_artifact::GetMediaV5ArtifactsByArtifact,
    get_v3_bucket_etag_by_bucket::GetV3BucketEtagByBucket,
    get_v3_pools_maintenance_status::GetV3PoolsMaintenanceStatus,
    get_v3_replication_legacy_metadata::GetV3ReplicationLegacyMetadata,
    get_v3_scanner_config::GetV3ScannerConfig,
    get_v3_scanner_progress::GetV3ScannerProgress,
    get_v3_site_replication_remove_v2_capabilities::GetV3SiteReplicationRemoveV2Capabilities,
    get_v3_storage_units::GetV3StorageUnits,
    get_v3_version_check::GetV3VersionCheck,
    get_v4_buckets_by_bucket_lifecycle_hourly::GetV4BucketsByBucketLifecycleHourly,
    get_v4_heal_delete_residue::GetV4HealDeleteResidue,
    get_v4_heal_delete_residue_inspect::GetV4HealDeleteResidueInspect,
    get_v4_heal_mrf_cluster::GetV4HealMrfCluster,
    get_v4_heal_mrf_cluster_responsibilities::GetV4HealMrfClusterResponsibilities,
    get_v4_heal_mrf_cluster_responsibilities_by_node_id_by_id::GetV4HealMrfClusterResponsibilitiesByNodeIdById,
    get_v5_access_keys::GetV5AccessKeys,
    get_v5_access_keys_by_key::GetV5AccessKeysByKey,
    get_v5_account::GetV5Account,
    get_v5_account_admin_status::GetV5AccountAdminStatus,
    get_v5_account_mfa::GetV5AccountMfa,
    get_v5_account_usage::GetV5AccountUsage,
    get_v5_api_capabilities::GetV5ApiCapabilities,
    get_v5_artifacts_by_artifact::GetV5ArtifactsByArtifact,
    get_v5_audit_targets::GetV5AuditTargets,
    get_v5_background_heal::GetV5BackgroundHeal,
    get_v5_batch_jobs::GetV5BatchJobs,
    get_v5_batch_jobs_by_job::GetV5BatchJobsByJob,
    get_v5_batch_jobs_by_job_status::GetV5BatchJobsByJobStatus,
    get_v5_bucket_engines::GetV5BucketEngines,
    get_v5_bucket_summaries::GetV5BucketSummaries,
    get_v5_buckets_by_bucket_backfill::GetV5BucketsByBucketBackfill,
    get_v5_buckets_by_bucket_durability::GetV5BucketsByBucketDurability,
    get_v5_buckets_by_bucket_engine::GetV5BucketsByBucketEngine,
    get_v5_buckets_by_bucket_etag_config::GetV5BucketsByBucketEtagConfig,
    get_v5_buckets_by_bucket_hourly_lifecycle::GetV5BucketsByBucketHourlyLifecycle,
    get_v5_buckets_by_bucket_integrity_inventory::GetV5BucketsByBucketIntegrityInventory,
    get_v5_buckets_by_bucket_integrity_jobs_by_job::GetV5BucketsByBucketIntegrityJobsByJob,
    get_v5_buckets_by_bucket_kv_overview::GetV5BucketsByBucketKvOverview,
    get_v5_buckets_by_bucket_lifecycle::GetV5BucketsByBucketLifecycle,
    get_v5_buckets_by_bucket_migration::GetV5BucketsByBucketMigration,
    get_v5_buckets_by_bucket_migration_status::GetV5BucketsByBucketMigrationStatus,
    get_v5_buckets_by_bucket_notifications::GetV5BucketsByBucketNotifications,
    get_v5_buckets_by_bucket_object_entries::GetV5BucketsByBucketObjectEntries,
    get_v5_buckets_by_bucket_quota::GetV5BucketsByBucketQuota,
    get_v5_buckets_by_bucket_quota_stats::GetV5BucketsByBucketQuotaStats,
    get_v5_buckets_by_bucket_replication::GetV5BucketsByBucketReplication,
    get_v5_buckets_by_bucket_replication_targets::GetV5BucketsByBucketReplicationTargets,
    get_v5_buckets_by_bucket_settings::GetV5BucketsByBucketSettings,
    get_v5_buckets_by_bucket_usage::GetV5BucketsByBucketUsage,
    get_v5_cluster::GetV5Cluster,
    get_v5_cluster_snapshot::GetV5ClusterSnapshot,
    get_v5_config_revisions::GetV5ConfigRevisions,
    get_v5_config_schemas_by_schema::GetV5ConfigSchemasBySchema,
    get_v5_config_sections_by_section::GetV5ConfigSectionsBySection,
    get_v5_configuration::GetV5Configuration,
    get_v5_configuration_directives::GetV5ConfigurationDirectives,
    get_v5_data_usage::GetV5DataUsage,
    get_v5_decommissions::GetV5Decommissions,
    get_v5_delete_residue_inspection::GetV5DeleteResidueInspection,
    get_v5_delete_residues::GetV5DeleteResidues,
    get_v5_delete_residues_by_residue::GetV5DeleteResiduesByResidue,
    get_v5_expiry_status::GetV5ExpiryStatus,
    get_v5_extension_instances::GetV5ExtensionInstances,
    get_v5_extensions::GetV5Extensions,
    get_v5_gateway_key_inventory::GetV5GatewayKeyInventory,
    get_v5_groups::GetV5Groups,
    get_v5_groups_by_group::GetV5GroupsByGroup,
    get_v5_heal_jobs_by_job::GetV5HealJobsByJob,
    get_v5_heal_responsibilities::GetV5HealResponsibilities,
    get_v5_heal_summary::GetV5HealSummary,
    get_v5_health_report::GetV5HealthReport,
    get_v5_identity_providers::GetV5IdentityProviders,
    get_v5_identity_providers_by_provider::GetV5IdentityProvidersByProvider,
    get_v5_oidc_runtime::GetV5OidcRuntime,
    get_v5_integrity_readiness::GetV5IntegrityReadiness,
    get_v5_kms::GetV5Kms,
    get_v5_kms_backup_status::GetV5KmsBackupStatus,
    get_v5_kms_config::GetV5KmsConfig,
    get_v5_kms_keys::GetV5KmsKeys,
    get_v5_kms_keys_by_key::GetV5KmsKeysByKey,
    get_v5_kms_local_backup_status::GetV5KmsLocalBackupStatus,
    get_v5_kms_rekey_status::GetV5KmsRekeyStatus,
    get_v5_kms_status::GetV5KmsStatus,
    get_v5_legacy_replica_metadata::GetV5LegacyReplicaMetadata,
    get_v5_locks::GetV5Locks,
    get_v5_log_entries::GetV5LogEntries,
    get_v5_metric_samples::GetV5MetricSamples,
    get_v5_module_switches::GetV5ModuleSwitches,
    get_v5_nodes_by_node_heal_responsibilities::GetV5NodesByNodeHealResponsibilities,
    get_v5_nodes_by_node_heal_responsibilities_by_responsibility::GetV5NodesByNodeHealResponsibilitiesByResponsibility,
    get_v5_notification_targets::GetV5NotificationTargets,
    get_v5_notification_targets_by_target_subscriptions::GetV5NotificationTargetsByTargetSubscriptions,
    get_v5_object_data_cache::GetV5ObjectDataCache,
    get_v5_operations::GetV5Operations,
    get_v5_operations_by_operation::GetV5OperationsByOperation,
    get_v5_operations_by_operation_results::GetV5OperationsByOperationResults,
    get_v5_plugin_delegations_by_delegation::GetV5PluginDelegationsByDelegation,
    get_v5_plugin_delegations_by_delegation_runs::GetV5PluginDelegationsByDelegationRuns,
    get_v5_plugin_delegations_by_delegation_runs_by_run::GetV5PluginDelegationsByDelegationRunsByRun,
    get_v5_plugin_delegations_by_delegation_runs_by_run_events::GetV5PluginDelegationsByDelegationRunsByRunEvents,
    get_v5_plugin_instances::GetV5PluginInstances,
    get_v5_plugin_instances_by_instance::GetV5PluginInstancesByInstance,
    get_v5_plugins::GetV5Plugins,
    get_v5_policies::GetV5Policies,
    get_v5_policies_by_policy::GetV5PoliciesByPolicy,
    get_v5_pool_maintenance::GetV5PoolMaintenance,
    get_v5_pools::GetV5Pools,
    get_v5_pools_by_pool::GetV5PoolsByPool,
    get_v5_profiling_status::GetV5ProfilingStatus,
    get_v5_rebalance::GetV5Rebalance,
    get_v5_recovery_records::GetV5RecoveryRecords,
    get_v5_recovery_records_by_record::GetV5RecoveryRecordsByRecord,
    get_v5_release_info::GetV5ReleaseInfo,
    get_v5_replacement_recovery::GetV5ReplacementRecovery,
    get_v5_replication_failures::GetV5ReplicationFailures,
    get_v5_replication_metrics::GetV5ReplicationMetrics,
    get_v5_runtime_capabilities::GetV5RuntimeCapabilities,
    get_v5_scanner::GetV5Scanner,
    get_v5_scanner_config::GetV5ScannerConfig,
    get_v5_scanner_progress::GetV5ScannerProgress,
    get_v5_server_license::GetV5ServerLicense,
    get_v5_service_accounts::GetV5ServiceAccounts,
    get_v5_service_accounts_by_service_account::GetV5ServiceAccountsByServiceAccount,
    get_v5_site_replication::GetV5SiteReplication,
    get_v5_site_replication_admin_endpoint::GetV5SiteReplicationAdminEndpoint,
    get_v5_site_replication_metadata::GetV5SiteReplicationMetadata,
    get_v5_site_replication_removal_capabilities::GetV5SiteReplicationRemovalCapabilities,
    get_v5_site_replication_repair_status::GetV5SiteReplicationRepairStatus,
    get_v5_site_replication_status::GetV5SiteReplicationStatus,
    get_v5_site_resyncs_by_resync::GetV5SiteResyncsByResync,
    get_v5_storage::GetV5Storage,
    get_v5_storage_units::GetV5StorageUnits,
    get_v5_temporary_accounts_by_temporary_account::GetV5TemporaryAccountsByTemporaryAccount,
    get_v5_tier_stats::GetV5TierStats,
    get_v5_tiers::GetV5Tiers,
    get_v5_tiers_by_tier_deletion_check::GetV5TiersByTierDeletionCheck,
    get_v5_tiers_by_tier_latest_mutation::GetV5TiersByTierLatestMutation,
    get_v5_tiers_by_tier_mutations_by_mutation::GetV5TiersByTierMutationsByMutation,
    get_v5_tls_certificate::GetV5TlsCertificate,
    get_v5_tls_diagnostics::GetV5TlsDiagnostics,
    get_v5_top_locks::GetV5TopLocks,
    get_v5_trace_entries::GetV5TraceEntries,
    get_v5_transition_jobs_by_job::GetV5TransitionJobsByJob,
    get_v5_transition_state::GetV5TransitionState,
    get_v5_transition_transactions_by_transaction::GetV5TransitionTransactionsByTransaction,
    get_v5_uploads_by_upload::GetV5UploadsByUpload,
    get_v5_usage_recovery_intents_by_intent::GetV5UsageRecoveryIntentsByIntent,
    get_v5_users::GetV5Users,
    get_v5_users_by_user::GetV5UsersByUser,
    get_v5_users_by_user_mfa::GetV5UsersByUserMfa,
    patch_v5_audit_targets_by_target::PatchV5AuditTargetsByTarget,
    patch_v5_buckets_by_bucket_durability::PatchV5BucketsByBucketDurability,
    patch_v5_buckets_by_bucket_etag_config::PatchV5BucketsByBucketEtagConfig,
    patch_v5_buckets_by_bucket_hourly_lifecycle::PatchV5BucketsByBucketHourlyLifecycle,
    patch_v5_buckets_by_bucket_migration::PatchV5BucketsByBucketMigration,
    patch_v5_buckets_by_bucket_quota::PatchV5BucketsByBucketQuota,
    patch_v5_buckets_by_bucket_replication_targets_by_target::PatchV5BucketsByBucketReplicationTargetsByTarget,
    patch_v5_buckets_by_bucket_settings::PatchV5BucketsByBucketSettings,
    post_v3_account_mfa_activate::PostV3AccountMfaActivate,
    post_v3_account_mfa_disable::PostV3AccountMfaDisable,
    post_v3_account_mfa_enroll::PostV3AccountMfaEnroll,
    post_v3_account_mfa_recovery_codes::PostV3AccountMfaRecoveryCodes,
    post_v3_pools_config_check::PostV3PoolsConfigCheck,
    post_v3_pools_maintenance_enter::PostV3PoolsMaintenanceEnter,
    post_v3_pools_maintenance_exit::PostV3PoolsMaintenanceExit,
    post_v3_pools_preflight::PostV3PoolsPreflight,
    post_v3_pools_reload::PostV3PoolsReload,
    post_v3_replication_legacy_metadata::PostV3ReplicationLegacyMetadata,
    post_v3_replication_replica_metadata_by_bucket::PostV3ReplicationReplicaMetadataByBucket,
    post_v3_replication_replica_tags_by_bucket::PostV3ReplicationReplicaTagsByBucket,
    post_v4_account_permissions::PostV4AccountPermissions,
    post_v4_heal_delete_residue_discard::PostV4HealDeleteResidueDiscard,
    post_v4_heal_mrf_cluster_responsibilities_actions::PostV4HealMrfClusterResponsibilitiesActions,
    patch_v5_config_sections_by_section::PatchV5ConfigSectionsBySection,
    patch_v5_configuration::PatchV5Configuration,
    patch_v5_identity_providers_by_provider::PatchV5IdentityProvidersByProvider,
    patch_v5_kms_config::PatchV5KmsConfig,
    patch_v5_kms_keys_by_key::PatchV5KmsKeysByKey,
    patch_v5_module_switches::PatchV5ModuleSwitches,
    patch_v5_notification_targets_by_target::PatchV5NotificationTargetsByTarget,
    patch_v5_plugin_instances_by_instance::PatchV5PluginInstancesByInstance,
    patch_v5_policies_by_policy::PatchV5PoliciesByPolicy,
    patch_v5_replication_sites_by_site::PatchV5ReplicationSitesBySite,
    patch_v5_service_accounts_by_service_account::PatchV5ServiceAccountsByServiceAccount,
    patch_v5_site_replication::PatchV5SiteReplication,
    patch_v5_storage_units::PatchV5StorageUnits,
    patch_v5_tiers_by_tier::PatchV5TiersByTier,
    post_v5_access_keys_revoke_sessions::PostV5AccessKeysRevokeSessions,
    post_v5_access_keys_search::PostV5AccessKeysSearch,
    post_v5_account_begin_mfa_challenge::PostV5AccountBeginMfaChallenge,
    post_v5_account_change_password::PostV5AccountChangePassword,
    post_v5_account_check_permissions::PostV5AccountCheckPermissions,
    post_v5_account_mfa_activate::PostV5AccountMfaActivate,
    post_v5_account_mfa_disable::PostV5AccountMfaDisable,
    post_v5_account_mfa_enroll::PostV5AccountMfaEnroll,
    post_v5_account_mfa_regenerate_recovery_codes::PostV5AccountMfaRegenerateRecoveryCodes,
    post_v5_audit_targets::PostV5AuditTargets,
    post_v5_batch_jobs::PostV5BatchJobs,
    post_v5_batch_jobs_by_job_cancel::PostV5BatchJobsByJobCancel,
    post_v5_bucket_metadata_exports::PostV5BucketMetadataExports,
    post_v5_bucket_metadata_imports::PostV5BucketMetadataImports,
    post_v5_bucket_setups_by_setup_resume::PostV5BucketSetupsBySetupResume,
    post_v5_buckets_by_bucket_backfill_cancel::PostV5BucketsByBucketBackfillCancel,
    post_v5_buckets_by_bucket_backfill_start::PostV5BucketsByBucketBackfillStart,
    post_v5_buckets_by_bucket_durability_reset::PostV5BucketsByBucketDurabilityReset,
    post_v5_buckets_by_bucket_etag_config_reset::PostV5BucketsByBucketEtagConfigReset,
    post_v5_buckets_by_bucket_integrity_jobs::PostV5BucketsByBucketIntegrityJobs,
    post_v5_buckets_by_bucket_integrity_jobs_by_job_cancel::PostV5BucketsByBucketIntegrityJobsByJobCancel,
    post_v5_buckets_by_bucket_integrity_jobs_by_job_pause::PostV5BucketsByBucketIntegrityJobsByJobPause,
    post_v5_buckets_by_bucket_integrity_jobs_by_job_resume::PostV5BucketsByBucketIntegrityJobsByJobResume,
    post_v5_buckets_by_bucket_integrity_jobs_create_from_manifest::PostV5BucketsByBucketIntegrityJobsCreateFromManifest,
    post_v5_buckets_by_bucket_kv_entries_verify_read::PostV5BucketsByBucketKvEntriesVerifyRead,
    post_v5_buckets_by_bucket_lifecycle_remove_rule::PostV5BucketsByBucketLifecycleRemoveRule,
    post_v5_buckets_by_bucket_lifecycle_save_rule::PostV5BucketsByBucketLifecycleSaveRule,
    post_v5_buckets_by_bucket_migration_reset::PostV5BucketsByBucketMigrationReset,
    post_v5_buckets_by_bucket_notifications_remove_rule::PostV5BucketsByBucketNotificationsRemoveRule,
    post_v5_buckets_by_bucket_notifications_save_rule::PostV5BucketsByBucketNotificationsSaveRule,
    post_v5_buckets_by_bucket_object_deletions::PostV5BucketsByBucketObjectDeletions,
    post_v5_buckets_by_bucket_object_versions_search::PostV5BucketsByBucketObjectVersionsSearch,
    post_v5_buckets_by_bucket_objects_inspect::PostV5BucketsByBucketObjectsInspect,
    post_v5_buckets_by_bucket_objects_modify_tags::PostV5BucketsByBucketObjectsModifyTags,
    post_v5_buckets_by_bucket_quota_check::PostV5BucketsByBucketQuotaCheck,
    post_v5_buckets_by_bucket_quota_clear::PostV5BucketsByBucketQuotaClear,
    post_v5_buckets_by_bucket_recover::PostV5BucketsByBucketRecover,
    post_v5_buckets_by_bucket_repair_replica_metadata::PostV5BucketsByBucketRepairReplicaMetadata,
    post_v5_buckets_by_bucket_repair_replica_tags::PostV5BucketsByBucketRepairReplicaTags,
    post_v5_buckets_by_bucket_replication_remove_rule::PostV5BucketsByBucketReplicationRemoveRule,
    post_v5_buckets_by_bucket_replication_save_rule::PostV5BucketsByBucketReplicationSaveRule,
    post_v5_buckets_by_bucket_replication_targets::PostV5BucketsByBucketReplicationTargets,
    post_v5_buckets_by_bucket_settings_clear::PostV5BucketsByBucketSettingsClear,
    post_v5_buckets_migrate_quota_protocol::PostV5BucketsMigrateQuotaProtocol,
    post_v5_buckets_provision::PostV5BucketsProvision,
    post_v5_cluster_start_rebalance::PostV5ClusterStartRebalance,
    post_v5_config_revisions_by_revision_restore::PostV5ConfigRevisionsByRevisionRestore,
    post_v5_config_revisions_purge::PostV5ConfigRevisionsPurge,
    post_v5_config_sections_by_section_reset::PostV5ConfigSectionsBySectionReset,
    post_v5_decommissions::PostV5Decommissions,
    post_v5_decommissions_by_decommission_cancel::PostV5DecommissionsByDecommissionCancel,
    post_v5_decommissions_by_decommission_clear::PostV5DecommissionsByDecommissionClear,
    post_v5_delete_residues_by_residue_discard::PostV5DeleteResiduesByResidueDiscard,
    post_v5_diagnostic_reports::PostV5DiagnosticReports,
    post_v5_groups::PostV5Groups,
    post_v5_groups_batch_modify_members::PostV5GroupsBatchModifyMembers,
    post_v5_groups_by_group_add_members::PostV5GroupsByGroupAddMembers,
    post_v5_groups_by_group_disable::PostV5GroupsByGroupDisable,
    post_v5_groups_by_group_enable::PostV5GroupsByGroupEnable,
    post_v5_groups_by_group_remove_members::PostV5GroupsByGroupRemoveMembers,
    post_v5_heal_jobs::PostV5HealJobs,
    post_v5_heal_jobs_by_job_cancel::PostV5HealJobsByJobCancel,
    post_v5_heal_responsibilities_by_responsibility_accept_unverified_risk::PostV5HealResponsibilitiesByResponsibilityAcceptUnverifiedRisk,
    post_v5_heal_responsibilities_by_responsibility_recheck::PostV5HealResponsibilitiesByResponsibilityRecheck,
    post_v5_heal_responsibilities_by_responsibility_refresh::PostV5HealResponsibilitiesByResponsibilityRefresh,
    post_v5_iam_exports::PostV5IamExports,
    post_v5_iam_imports::PostV5IamImports,
    post_v5_identity_providers::PostV5IdentityProviders,
    post_v5_identity_providers_by_provider_revoke_tokens::PostV5IdentityProvidersByProviderRevokeTokens,
    post_v5_identity_providers_validate::PostV5IdentityProvidersValidate,
    post_v5_inspection_archives::PostV5InspectionArchives,
    post_v5_kms_backups::PostV5KmsBackups,
    post_v5_kms_clear_cache::PostV5KmsClearCache,
    post_v5_kms_configure::PostV5KmsConfigure,
    post_v5_kms_keys::PostV5KmsKeys,
    post_v5_kms_keys_by_key_add_tags::PostV5KmsKeysByKeyAddTags,
    post_v5_kms_keys_by_key_cancel_deletion::PostV5KmsKeysByKeyCancelDeletion,
    post_v5_kms_keys_by_key_destroy::PostV5KmsKeysByKeyDestroy,
    post_v5_kms_keys_by_key_disable::PostV5KmsKeysByKeyDisable,
    post_v5_kms_keys_by_key_enable::PostV5KmsKeysByKeyEnable,
    post_v5_kms_keys_by_key_generate_data_key::PostV5KmsKeysByKeyGenerateDataKey,
    post_v5_kms_keys_by_key_remove_tags::PostV5KmsKeysByKeyRemoveTags,
    post_v5_kms_keys_by_key_rotate::PostV5KmsKeysByKeyRotate,
    post_v5_kms_keys_by_key_schedule_deletion::PostV5KmsKeysByKeyScheduleDeletion,
    post_v5_kms_local_backups::PostV5KmsLocalBackups,
    post_v5_kms_local_restores::PostV5KmsLocalRestores,
    post_v5_kms_local_restores_abort::PostV5KmsLocalRestoresAbort,
    post_v5_kms_local_restores_validate::PostV5KmsLocalRestoresValidate,
    post_v5_kms_reconfigure::PostV5KmsReconfigure,
    post_v5_kms_rekey::PostV5KmsRekey,
    post_v5_kms_reload::PostV5KmsReload,
    post_v5_kms_restores::PostV5KmsRestores,
    post_v5_kms_restores_by_restore_abort::PostV5KmsRestoresByRestoreAbort,
    post_v5_kms_restores_validate::PostV5KmsRestoresValidate,
    post_v5_kms_start::PostV5KmsStart,
    post_v5_kms_stop::PostV5KmsStop,
    post_v5_legacy_replica_metadata_repair::PostV5LegacyReplicaMetadataRepair,
    post_v5_locks_by_lock_force_unlock::PostV5LocksByLockForceUnlock,
    post_v5_nodes_by_node_freeze::PostV5NodesByNodeFreeze,
    post_v5_nodes_by_node_heal_responsibilities_by_responsibility_accept_unverified_risk::PostV5NodesByNodeHealResponsibilitiesByResponsibilityAcceptUnverifiedRisk,
    post_v5_nodes_by_node_heal_responsibilities_by_responsibility_recheck::PostV5NodesByNodeHealResponsibilitiesByResponsibilityRecheck,
    post_v5_nodes_by_node_heal_responsibilities_by_responsibility_refresh::PostV5NodesByNodeHealResponsibilitiesByResponsibilityRefresh,
    post_v5_nodes_by_node_restart::PostV5NodesByNodeRestart,
    post_v5_nodes_by_node_stop::PostV5NodesByNodeStop,
    post_v5_nodes_by_node_unfreeze::PostV5NodesByNodeUnfreeze,
    post_v5_notification_targets::PostV5NotificationTargets,
    post_v5_object_data_cache_flush::PostV5ObjectDataCacheFlush,
    post_v5_object_transfers::PostV5ObjectTransfers,
    post_v5_object_zip_downloads::PostV5ObjectZipDownloads,
    post_v5_operations_by_operation_cancel::PostV5OperationsByOperationCancel,
    post_v5_plugin_delegations::PostV5PluginDelegations,
    post_v5_plugin_delegations_by_delegation_issue_attempt::PostV5PluginDelegationsByDelegationIssueAttempt,
    post_v5_plugin_delegations_by_delegation_revoke::PostV5PluginDelegationsByDelegationRevoke,
    post_v5_plugin_delegations_by_delegation_runs::PostV5PluginDelegationsByDelegationRuns,
    post_v5_plugin_delegations_by_delegation_runs_by_run_cancel::PostV5PluginDelegationsByDelegationRunsByRunCancel,
    post_v5_plugin_delegations_by_delegation_runs_by_run_replay::PostV5PluginDelegationsByDelegationRunsByRunReplay,
    post_v5_plugin_instances::PostV5PluginInstances,
    post_v5_policies::PostV5Policies,
    post_v5_policy_bindings_attach::PostV5PolicyBindingsAttach,
    post_v5_policy_bindings_batch_replace::PostV5PolicyBindingsBatchReplace,
    post_v5_policy_bindings_detach::PostV5PolicyBindingsDetach,
    post_v5_policy_bindings_replace::PostV5PolicyBindingsReplace,
    post_v5_policy_bindings_search::PostV5PolicyBindingsSearch,
    post_v5_pools_check_config::PostV5PoolsCheckConfig,
    post_v5_pools_enter_maintenance::PostV5PoolsEnterMaintenance,
    post_v5_pools_exit_maintenance::PostV5PoolsExitMaintenance,
    post_v5_pools_preflight_reload::PostV5PoolsPreflightReload,
    post_v5_pools_reload::PostV5PoolsReload,
    post_v5_profiles::PostV5Profiles,
    post_v5_profiles_by_profile_stop::PostV5ProfilesByProfileStop,
    post_v5_recovery_records_by_record_abandon_remote_cleanup::PostV5RecoveryRecordsByRecordAbandonRemoteCleanup,
    post_v5_recovery_records_by_record_export::PostV5RecoveryRecordsByRecordExport,
    post_v5_recovery_records_by_record_retry_transition::PostV5RecoveryRecordsByRecordRetryTransition,
    post_v5_replication_diffs::PostV5ReplicationDiffs,
    post_v5_scanner_reset_cycle::PostV5ScannerResetCycle,
    post_v5_scanner_reset_usage::PostV5ScannerResetUsage,
    post_v5_server_license_import::PostV5ServerLicenseImport,
    post_v5_service_accounts::PostV5ServiceAccounts,
    post_v5_service_accounts_batch_delete::PostV5ServiceAccountsBatchDelete,
    post_v5_service_accounts_by_service_account_rotate_secret::PostV5ServiceAccountsByServiceAccountRotateSecret,
    post_v5_service_accounts_issue::PostV5ServiceAccountsIssue,
    post_v5_site_replication_add_sites::PostV5SiteReplicationAddSites,
    post_v5_site_replication_edit_state::PostV5SiteReplicationEditState,
    post_v5_site_replication_remove_sites::PostV5SiteReplicationRemoveSites,
    post_v5_site_replication_repair::PostV5SiteReplicationRepair,
    post_v5_site_replication_rotate_service_account::PostV5SiteReplicationRotateServiceAccount,
    post_v5_site_replication_test_network::PostV5SiteReplicationTestNetwork,
    post_v5_site_resyncs::PostV5SiteResyncs,
    post_v5_site_resyncs_by_resync_cancel::PostV5SiteResyncsByResyncCancel,
    post_v5_speed_tests::PostV5SpeedTests,
    post_v5_tiers::PostV5Tiers,
    post_v5_tiers_by_tier_mutations_by_mutation_cancel::PostV5TiersByTierMutationsByMutationCancel,
    post_v5_tiers_by_tier_retry_cleanup::PostV5TiersByTierRetryCleanup,
    post_v5_tiers_by_tier_verify::PostV5TiersByTierVerify,
    post_v5_tiers_clear::PostV5TiersClear,
    post_v5_tls_certificate_publish::PostV5TlsCertificatePublish,
    post_v5_transition_jobs::PostV5TransitionJobs,
    post_v5_transition_jobs_by_job_cancel::PostV5TransitionJobsByJobCancel,
    post_v5_transition_state_reconcile::PostV5TransitionStateReconcile,
    post_v5_transition_transactions_by_transaction_reconcile::PostV5TransitionTransactionsByTransactionReconcile,
    post_v5_uploads::PostV5Uploads,
    post_v5_users::PostV5Users,
    post_v5_users_batch_delete::PostV5UsersBatchDelete,
    post_v5_users_by_user_disable::PostV5UsersByUserDisable,
    post_v5_users_by_user_enable::PostV5UsersByUserEnable,
    post_v5_users_by_user_reset_mfa::PostV5UsersByUserResetMfa,
    post_v5_users_by_user_reset_secret::PostV5UsersByUserResetSecret,
    post_v5_users_by_user_set_access::PostV5UsersByUserSetAccess,
    post_v5_vector_buckets_by_vector_bucket_indexes_by_index_vectors_check_keys::PostV5VectorBucketsByVectorBucketIndexesByIndexVectorsCheckKeys,
    post_v5_vector_buckets_by_vector_bucket_indexes_by_index_vectors_query_by_key::PostV5VectorBucketsByVectorBucketIndexesByIndexVectorsQueryByKey,
    put_media_v5_uploads_by_upload::PutMediaV5UploadsByUpload,
    put_v3_bucket_etag_by_bucket::PutV3BucketEtagByBucket,
    put_v3_scanner_config::PutV3ScannerConfig,
    put_v3_site_replication_peer_remove_v2::PutV3SiteReplicationPeerRemoveV2,
    put_v3_site_replication_remove_v2::PutV3SiteReplicationRemoveV2,
    put_v3_storage_units::PutV3StorageUnits,
    put_v4_buckets_by_bucket_lifecycle_hourly::PutV4BucketsByBucketLifecycleHourly,
    put_v5_configuration_directives::PutV5ConfigurationDirectives,
    put_v5_scanner_config::PutV5ScannerConfig,
    put_v5_site_replication_admin_endpoint::PutV5SiteReplicationAdminEndpoint,
);

pub(super) fn append_rows(rows: &mut Vec<OverlayRow>) {
    rows.extend_from_slice(ROWS);
}

pub(super) fn contains(name: &str) -> bool {
    ROWS.iter().any(|row| row.name == name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_gateway_dialect_rustfs_admin::{ROUTES, RouteRecord, native};

    #[test]
    fn native_admin_route_precedence_and_tier_mutation_control_plane_dispatch() {
        let dialect = super::super::dialect().expect("control-plane dialect");
        let object_lambda_dialect = super::super::object_lambda_dialect().expect("object-lambda dialect");
        let fallback = dialect
            .claimed_operations()
            .iter()
            .find(|op| op.name() == NAME)
            .expect("control-plane catch-all");
        let added: Vec<_> = native::ROUTES
            .iter()
            .filter(|record| !ROUTES.iter().any(|old| old.operation == record.operation))
            .collect();
        let deferred: Vec<_> = added.iter().copied().filter(|record| !contains(record.operation)).collect();

        // Tier mutations and status changes use the host's contextual checks.
        // Gateway also describes scanner and logout routes for hosts that implement them.
        let mut fallback_routes: Vec<_> = deferred
            .iter()
            .map(|route| (route.method, route.path, route.operation))
            .collect();
        fallback_routes.sort_unstable();
        assert_eq!(
            fallback_routes,
            [
                (
                    "DELETE",
                    "/rustfs/admin/v3/tier/{tier}/mutations/{mutation_id}",
                    "rustfs:DeleteV3TierByTierMutationsByMutationId"
                ),
                ("GET", "/rustfs/admin/v3/tier/{tier}/mutation", "rustfs:GetV3TierByTierMutation"),
                (
                    "GET",
                    "/rustfs/admin/v3/tier/{tier}/mutations/{mutation_id}",
                    "rustfs:GetV3TierByTierMutationsByMutationId"
                ),
                (
                    "POST",
                    "/rustfs/admin/v3/oidc/backchannel-logout/{provider_id}",
                    "rustfs:PostV3OidcBackchannelLogoutByProviderId"
                ),
                ("PUT", "/rustfs/admin/v3/set-group-status", "rustfs:PutV3SetGroupStatusDisabled"),
                ("PUT", "/rustfs/admin/v3/set-group-status", "rustfs:PutV3SetGroupStatusEnabled"),
                ("PUT", "/rustfs/admin/v3/set-user-status", "rustfs:PutV3SetUserStatusDisabled"),
                ("PUT", "/rustfs/admin/v3/set-user-status", "rustfs:PutV3SetUserStatusEnabled"),
            ],
            "unexpected routes on the control-plane catch-all"
        );
        let (v5, legacy) = added
            .iter()
            .copied()
            .partition::<Vec<&RouteRecord>, _>(|record| crate::admin::route_table::is_admin_v5_path(record.path));
        assert_eq!(legacy.iter().filter(|record| record.method == "GET").count(), 16);
        assert_eq!(legacy.iter().filter(|record| record.method != "GET").count(), 25);

        // A newly declared method must reach the native dialect on its exact verb and path.
        let spec: serde_json::Value = serde_json::from_str(include_str!("../../../admin/openapi.v5.json")).unwrap();
        let mut declared = Vec::new();
        for (path, verbs) in spec["paths"].as_object().unwrap() {
            // Gateway route records use the Rust field names for these parameters.
            let path = path
                .replace("{vectorBucket}", "{vector_bucket}")
                .replace("{serviceAccount}", "{service_account}")
                .replace("{temporaryAccount}", "{temporary_account}");
            for (verb, operation) in verbs.as_object().unwrap() {
                let base = crate::admin::router::v5_operation_base(operation).unwrap();
                declared.push(format!("{} {base}{path}", verb.to_ascii_uppercase()));
            }
        }
        let mut mounted = v5
            .iter()
            .map(|record| format!("{} {}", record.method, record.path))
            .collect::<Vec<_>>();
        declared.sort_unstable();
        mounted.sort_unstable();
        assert_eq!(mounted, declared);

        // Some native routes, including MFA, also exist in the legacy table.
        let mounted_routes = native::ROUTES
            .iter()
            .filter(|record| contains(record.operation))
            .collect::<Vec<_>>();
        assert_eq!(ROWS.len(), mounted_routes.len());

        for record in mounted_routes.into_iter().chain(deferred) {
            assert!(
                !object_lambda_dialect
                    .claimed_operations()
                    .iter()
                    .any(|op| op.name() == record.operation),
                "{} must not be declared on object-lambda fallback dialect",
                record.operation
            );
            if !contains(record.operation) {
                assert!(!dialect.claimed_operations().iter().any(|op| op.name() == record.operation));
                for template in [record.path, record.alias.expect("MinIO alias")] {
                    let path = template
                        .replace("{tier}", "COLD")
                        .replace("{mutation_id}", "example")
                        .replace("{provider_id}", "example");
                    assert!(fallback.entries().iter().any(|entry| entry.template().matches(&path)), "{path}");
                }
                continue;
            }
            let op = dialect
                .claimed_operations()
                .iter()
                .find(|op| op.name() == record.operation)
                .expect("mounted native operation");
            assert!(op.precedence() < fallback.precedence());
            assert!(
                op.shadows()
                    .iter()
                    .any(|shadow| shadow.winner == record.operation && shadow.shadowed == NAME)
            );
            let v5 = crate::admin::route_table::is_admin_v5_path(record.path);
            assert_eq!(record.alias.is_none(), v5, "{}", record.path);
            assert_eq!(op.entries().len(), if v5 { 1 } else { 2 });
            for (entry, path) in op.entries().iter().zip(std::iter::once(record.path).chain(record.alias)) {
                let path = path
                    .split('/')
                    .map(|segment| {
                        if let Some((_, suffix)) = segment.strip_prefix('{').and_then(|param| param.split_once('}')) {
                            format!("example{suffix}")
                        } else {
                            segment.to_owned()
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("/");
                assert!(entry.template().matches(&path), "{path}");
                assert_eq!(entry.bucket_param(), record.bucket);
                assert!(fallback.entries().iter().any(|other| other.template().matches(&path)));
            }
        }
    }
}
