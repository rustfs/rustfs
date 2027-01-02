// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Admin v5 operations. Legacy clients retain their own wire formats.

use super::artifact_v5::inspection::CreateInspectionArchiveV5Handler;
use super::config_admin::directives_v5::GetConfigurationDirectivesHandler;
use super::config_admin::directives_v5::UpdateConfigurationDirectivesHandler;
use super::delete_residue_v5::InspectDeleteResidueV5Handler;
use super::integrity_v5::CreateIntegrityJobFromManifestV5Handler;
use super::{
    access_keys_v5::{
        GetAccessKeyV5Handler, ListAccessKeysV5Handler, RevokeAccessKeySessionsV5Handler, SearchAccessKeysV5Handler,
    },
    account::{ChangeOwnPasswordHandler, GetAccountAdminStatusV5Handler, GetAccountMfaV5Handler, GetAccountV5Handler},
    account_permissions::CheckAccountPermissionsV5Handler,
    account_usage_v5::GetAccountUsageV5Handler,
    artifact_v5::diagnostic_report_v5::CreateDiagnosticReportV5Handler,
    artifact_v5::profile_v5::{self, CreateProfileV5Handler, StopProfileV5Handler},
    artifact_v5::{CreateBucketMetadataExportV5Handler, CreateIamExport, DownloadArtifact, GetArtifact},
    background_heal_v5::GetBackgroundHealV5Handler,
    batch_jobs_v5::{
        CancelBatchJobV5Handler, CreateBatchJobV5Handler, GetBatchJobStatusV5Handler, GetBatchJobV5Handler,
        ListBatchJobsV5Handler,
    },
    bucket_delete_v5::DeleteBucketV5Handler,
    bucket_lifecycle_v5::{GetBucketLifecycleV5Handler, RemoveBucketLifecycleRuleV5Handler, SaveBucketLifecycleRuleV5Handler},
    bucket_meta_v5::CreateBucketMetadataImportV5Handler,
    bucket_modes_v5::{
        GetBucketDurabilityV5Handler, GetBucketEtagConfigV5Handler, ResetBucketDurabilityV5Handler,
        ResetBucketEtagConfigV5Handler, UpdateBucketDurabilityV5Handler, UpdateBucketEtagConfigV5Handler,
    },
    bucket_notifications_v5::{
        GetBucketNotificationsV5Handler, RemoveBucketNotificationRuleV5Handler, SaveBucketNotificationRuleV5Handler,
    },
    bucket_provision_v5::{ProvisionBucketV5Handler, ResumeBucketProvisioningV5Handler},
    bucket_recovery_v5::RecoverOrphanedBucketV5Handler,
    bucket_replication_v5::{
        CreateReplicationTargetV5Handler, DeleteReplicationTargetV5Handler, GetBucketReplicationV5Handler, GetOperationV5Handler,
        ListOperationResultsV5Handler, ListOperationsV5Handler, ListReplicationTargetsV5Handler,
        RemoveBucketReplicationRuleV5Handler, SaveBucketReplicationRuleV5Handler, UpdateReplicationTargetV5Handler,
    },
    bucket_settings_v5::{ClearBucketSettingV5Handler, GetBucketSettingsV5Handler, UpdateBucketSettingsV5Handler},
    bucket_summaries_v5::ListBucketSummariesV5Handler,
    bucket_usage_v5::GetBucketUsageV5Handler,
    cluster_v5::{GetClusterSnapshotV5Handler, GetClusterV5Handler, GetStorageV5Handler},
    config_admin::reads_v5::{GetConfigSchemaV5Handler, GetConfigSectionV5Handler, ListConfigRevisionsV5Handler},
    config_admin::writes_v5::{
        ResetConfigSectionV5Handler, UpdateConfigSectionV5Handler,
        configuration::{
            self, GetConfigurationV5Handler, PurgeConfigRevisionsV5Handler, RestoreConfigRevisionV5Handler,
            UpdateConfigurationV5Handler,
        },
    },
    decommission_v5::{CancelDecommissionV5Handler, ClearDecommissionV5Handler, CreateDecommissionV5Handler},
    delete_residue_v5::{DiscardDeleteResidueV5Handler, GetDeleteResidueV5Handler, ListDeleteResiduesV5Handler},
    diagnostics::GetTopLocksV5Handler,
    diagnostics::locks_v5::{ForceUnlockV5Handler, ListLocksV5Handler},
    diagnostics::speed_v5::CreateSpeedTestV5Handler,
    diagnostics_v5::{GetObjectDataCacheV5Handler, GetProfilingStatusV5Handler, GetTlsDiagnosticsV5Handler},
    gateway_key_inventory::GetGatewayKeyInventoryV5Handler,
    groups_v5::{
        CreateGroupV5Handler, DeleteGroupV5Handler, GetGroupV5Handler, GroupMutationV5Handler, ListGroupsV5Handler,
        batch::{BatchModifyGroupMembersV5Handler, PrincipalBatchV5Handler},
    },
    heal::jobs_v5::{CancelHealJobV5Handler, CreateHealJobV5Handler, GetHealJobV5Handler},
    heal::responsibilities_v5::{
        AcceptHealUnverifiedRiskV5Handler, AcceptNodeHealUnverifiedRiskV5Handler, GetNodeHealResponsibilityV5Handler,
        ListHealResponsibilitiesV5Handler, ListNodeHealResponsibilitiesV5Handler, RecheckHealResponsibilityV5Handler,
        RecheckNodeHealResponsibilityV5Handler, RefreshHealResponsibilityV5Handler, RefreshNodeHealResponsibilityV5Handler,
    },
    heal_summary_v5::GetHealSummaryV5Handler,
    health_report_v5::GetHealthReportV5Handler,
    hourly_v5::{GetHourlyLifecycleV5Handler, UpdateHourlyLifecycleV5Handler},
    identity_providers_v5::{
        GetIdentityProviderV5Handler, ListIdentityProvidersV5Handler, writes::IdentityProviderWriteV5Handler,
    },
    ilm_transition::{
        AbandonRemoteCleanupV5Handler, CancelTransitionJobV5Handler, CreateTransitionJobV5Handler, ExportRecoveryRecordV5Handler,
        GetRecoveryRecordV5Handler, GetTransitionJobV5Handler, GetTransitionStateV5Handler, GetTransitionTransactionV5Handler,
        ListRecoveryRecordsV5Handler,
        reconcile_v5::{
            ReconcileTransitionStateV5Handler, ReconcileTransitionTransactionV5Handler, RetryTransitionRecoveryV5Handler,
        },
    },
    inspection_v5::InspectObjectV5Handler,
    integrity_v5::{
        CancelIntegrityJobV5Handler, CreateIntegrityJobV5Handler, GetBucketIntegrityInventoryV5Handler, GetIntegrityJobV5Handler,
        GetIntegrityReadinessV5Handler, PauseIntegrityJobV5Handler, ResumeIntegrityJobV5Handler,
    },
    kms_backup::v5::KmsBackupV5Handler,
    kms_v5::{
        CreateKmsKeyV5Handler, GetKmsBackupStatusV5Handler, GetKmsConfigV5Handler, GetKmsKeyV5Handler,
        GetKmsLocalBackupStatusV5Handler, GetKmsStatusV5Handler, GetKmsV5Handler, KeyLifecycleV5Handler,
        KmsConfigurationV5Handler, KmsMetadataV5Handler, KmsServiceV5Handler, ListKmsKeysV5Handler, OneShotKmsV5Handler,
        RekeyKmsV5Handler, RotateKmsKeyV5Handler, UpdateKmsConfigV5Handler,
    },
    kv_overview::GetKvOverviewV5Handler,
    kv_verify_v5::VerifyKvEntryReadV5Handler,
    license_v5::{GetServerLicenseV5Handler, ImportServerLicenseV5Handler},
    mfa::{
        AccountMfaActivateHandler, AccountMfaDisableHandler, AccountMfaEnrollHandler, AccountMfaRecoveryCodesHandler,
        BeginMfaChallengeV5Handler,
    },
    module_switch::{GetModuleSwitchesV5Handler, UpdateModuleSwitchesV5Handler},
    node_control_v5::{FreezeNodeV5Handler, RestartNodeV5Handler, StopNodeV5Handler, UnfreezeNodeV5Handler},
    object_data_cache::flush_v5::FlushObjectDataCacheV5Handler,
    object_deletion_v5::CreateObjectDeletionV5Handler,
    object_entries_v5::ListObjectEntriesV5Handler,
    object_tags_v5::ModifyObjectTagsV5Handler,
    object_transfer_v5::CreateObjectTransferV5Handler,
    object_versions_v5::SearchObjectVersionsV5Handler,
    object_zip_download::CreateObjectZipDownloadV5Handler,
    observations_v5::ListObservationsV5Handler,
    on_demand_migration::{
        BucketMigrationRead, CancelBucketBackfillV5Handler, ResetBucketMigrationV5Handler, StartBucketBackfillV5Handler,
        UpdateBucketMigrationV5Handler,
    },
    operation_cancel_v5::{CancelOperationV5Handler, GetKmsRekeyStatusV5Handler},
    plugin_attempt::Issue,
    plugin_delegations_v5::PluginDelegationV5Handler,
    plugin_runs_v5::PluginRunV5Handler,
    plugins_instances::reads_v5::{
        GetPluginInstanceV5Handler, ListExtensionInstancesV5Handler, ListExtensionsV5Handler, ListPluginInstancesV5Handler,
        ListPluginsV5Handler,
    },
    plugins_instances::writes_v5::targets::{
        CreateAuditTargetV5Handler, CreateNotificationTargetV5Handler, DeleteAuditTargetV5Handler,
        DeleteNotificationTargetV5Handler, UpdateAuditTargetV5Handler, UpdateNotificationTargetV5Handler,
    },
    plugins_instances::writes_v5::{CreatePluginInstanceV5Handler, DeletePluginInstanceV5Handler, UpdatePluginInstanceV5Handler},
    policies::bindings_v5::{
        SearchPolicyBindingsV5Handler,
        edit::{AttachPoliciesV5Handler, DetachPoliciesV5Handler, ReplacePolicyBindingsV5Handler},
    },
    policies::mutations_v5::{CreatePolicyV5Handler, DeletePolicyV5Handler, UpdatePolicyV5Handler},
    policies_v5::{GetPolicyV5Handler, ListPoliciesV5Handler},
    pool_actions_v5::{
        CheckPoolConfigV5Handler, EnterPoolMaintenanceV5Handler, ExitPoolMaintenanceV5Handler, PreflightPoolReloadV5Handler,
        ReloadPoolsV5Handler,
    },
    pools_v5::PoolRead,
    quota::{ClearBucketQuotaV5Handler, GetBucketQuotaStatsV5Handler, GetBucketQuotaV5Handler, UpdateBucketQuotaV5Handler},
    quota_check_v5::CheckBucketQuotaV5Handler,
    quota_migration_v5::MigrateQuotaProtocolV5Handler,
    rebalance::start_v5::StartRebalanceV5Handler,
    replacement_recovery_v5::GetReplacementRecoveryV5Handler,
    replication::{
        CreateReplicationDiffV5Handler, GetLegacyReplicaMetadataV5Handler, GetReplicationMetricsV5Handler,
        ListReplicationFailuresV5Handler, RepairLegacyReplicaMetadataV5Handler, RepairReplicaMetadataV5Handler,
        RepairReplicaTagsV5Handler,
    },
    runtime_v5::{GetReleaseInfoV5Handler, GetRuntimeCapabilitiesV5Handler},
    scanner::control_v5::{GetScannerConfigV5Handler, GetScannerProgressV5Handler, UpdateScannerConfigV5Handler},
    scanner::reset_v5::{ResetScannerCycleV5Handler, ResetScannerUsageV5Handler},
    scanner_v5::{GetExpiryStatusV5Handler, GetScannerV5Handler, GetUsageRecoveryIntentV5Handler},
    service_account::ServiceAccountWriteV5Handler,
    service_accounts_v5::{GetServiceAccountV5Handler, ListServiceAccountsV5Handler},
    site_replication::member_v5::UpdateReplicationSiteV5Handler,
    site_replication::rotation_v5::RotateSiteServiceAccountV5Handler,
    site_replication::{
        EditSiteReplicationStateV5Handler, GetSiteAdminEndpointHandler, GetSiteRemovalCapabilitiesV5Handler,
        GetSiteRepairStatusV5Handler, GetSiteReplicationMetadataV5Handler, GetSiteReplicationStatusV5Handler,
        GetSiteReplicationV5Handler, SiteAdminEndpointHandler, TestSiteNetworkV5Handler, UpdateSiteReplicationV5Handler,
    },
    site_replication::{
        add_v5::AddReplicationSitesV5Handler, removal_v5::RemoveReplicationSitesV5Handler,
        repair_v5::RepairSiteReplicationV5Handler,
    },
    site_resync_v5::{CancelSiteResyncV5Handler, CreateSiteResyncV5Handler, GetSiteResyncV5Handler},
    storage_units::{GetStorageUnitsV5Handler, UpdateStorageUnitsV5Handler},
    target_lists_v5::subscriptions::ListTargetSubscriptionsV5Handler,
    target_lists_v5::{ListAuditTargetsV5Handler, ListNotificationTargetsV5Handler},
    temporary_accounts_v5::GetTemporaryAccountV5Handler,
    tier::{
        CancelTierMutationV5Handler, ClearTiersV5Handler, CreateTierV5Handler, DeleteTierV5Handler,
        GetLatestTierMutationV5Handler, GetTierDeletionCheckV5Handler, GetTierMutationV5Handler, GetTierStatsV5Handler,
        RetryTierCleanupV5Handler, UpdateTierV5Handler, VerifyTierV5Handler,
    },
    tier_lists_v5::ListTiersV5Handler,
    tls_certificate::{
        GetTlsCertificateV5Handler,
        publish_v5::{self as tls_publication, PublishTlsCertificateV5Handler},
    },
    upload_v5::{CreateUpload, DeleteUpload, GetUpload, WriteUpload},
    usage_v5::GetDataUsageV5Handler,
    user::iam_import_v5::CreateIamImportV5Handler,
    users_v5::{
        GetUserMfaV5Handler, GetUserV5Handler, ListUsersV5Handler, ResetUserMfaV5Handler, SetUserAccessV5Handler,
        UserCredentialV5Handler, UserMutationV5Handler,
    },
    vector_keys_v5::CheckVectorKeysV5Handler,
    vector_query_v5::QueryVectorsByKeyV5Handler,
};
use crate::admin::auth::authenticate_envelope_credentials_with_context;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{
    app_context_from_envelope, current_notification_system_for_context, object_store_from_envelope,
};
use crate::admin::storage_api::runtime::ECStore;
pub(super) use crate::admin::storage_api::runtime::supports_revisioned_writes;
use crate::server::ADMIN_PREFIX;
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use matchit::Params;
use rustfs_protos::proto_gen::node_service::AdminV5PeerCapabilities;
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::{Arc, LazyLock};

static PEER_CONTRACT_REVISION: LazyLock<String> =
    LazyLock::new(|| faster_hex::hex_string(&Sha256::digest(include_bytes!("../openapi.v5.json"))));

pub(crate) fn register(router: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    for (method, path, operation) in [
        (Method::GET, "/v5/apiCapabilities", AdminOperation(&GetApiCapabilitiesHandler)),
        (Method::GET, "/v5/operations/{operation}", AdminOperation(&GetOperationV5Handler)),
        (Method::GET, "/v5/operations", AdminOperation(&ListOperationsV5Handler)),
        (Method::DELETE, "/v5/buckets/{bucket}", AdminOperation(&DeleteBucketV5Handler)),
        (
            Method::POST,
            "/v5/buckets/{bucket}/objects:modifyTags",
            AdminOperation(&ModifyObjectTagsV5Handler),
        ),
        (Method::POST, "/v5/objectZipDownloads", AdminOperation(&CreateObjectZipDownloadV5Handler)),
        (
            Method::POST,
            "/v5/buckets/{bucket}/objectDeletions",
            AdminOperation(&CreateObjectDeletionV5Handler),
        ),
        (Method::POST, "/v5/objectTransfers", AdminOperation(&CreateObjectTransferV5Handler)),
        (
            Method::PATCH,
            "/v5/buckets/{bucket}/migration",
            AdminOperation(&UpdateBucketMigrationV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/migration:reset",
            AdminOperation(&ResetBucketMigrationV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/backfill:start",
            AdminOperation(&StartBucketBackfillV5Handler),
        ),
        (
            Method::GET,
            "/v5/buckets/{bucket}/durability",
            AdminOperation(&GetBucketDurabilityV5Handler),
        ),
        (
            Method::PATCH,
            "/v5/buckets/{bucket}/durability",
            AdminOperation(&UpdateBucketDurabilityV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/durability:reset",
            AdminOperation(&ResetBucketDurabilityV5Handler),
        ),
        (
            Method::GET,
            "/v5/buckets/{bucket}/etagConfig",
            AdminOperation(&GetBucketEtagConfigV5Handler),
        ),
        (
            Method::PATCH,
            "/v5/buckets/{bucket}/etagConfig",
            AdminOperation(&UpdateBucketEtagConfigV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/etagConfig:reset",
            AdminOperation(&ResetBucketEtagConfigV5Handler),
        ),
        (
            Method::GET,
            "/v5/buckets/{bucket}/hourlyLifecycle",
            AdminOperation(&GetHourlyLifecycleV5Handler),
        ),
        (
            Method::PATCH,
            "/v5/buckets/{bucket}/hourlyLifecycle",
            AdminOperation(&UpdateHourlyLifecycleV5Handler),
        ),
        (Method::GET, "/v5/buckets/{bucket}/usage", AdminOperation(&GetBucketUsageV5Handler)),
        (Method::GET, "/v5/integrityReadiness", AdminOperation(&GetIntegrityReadinessV5Handler)),
        (
            Method::GET,
            "/v5/buckets/{bucket}/integrityInventory",
            AdminOperation(&GetBucketIntegrityInventoryV5Handler),
        ),
        (
            Method::GET,
            "/v5/buckets/{bucket}/integrityJobs/{job}",
            AdminOperation(&GetIntegrityJobV5Handler),
        ),
        (
            Method::GET,
            "/v5/siteReplication/adminEndpoint",
            AdminOperation(&GetSiteAdminEndpointHandler),
        ),
        (
            Method::PUT,
            "/v5/siteReplication/adminEndpoint",
            AdminOperation(&SiteAdminEndpointHandler),
        ),
        (
            Method::GET,
            "/v5/siteReplication/metadata",
            AdminOperation(&GetSiteReplicationMetadataV5Handler),
        ),
        (
            Method::GET,
            "/v5/siteReplication/repairStatus",
            AdminOperation(&GetSiteRepairStatusV5Handler),
        ),
        (
            Method::GET,
            "/v5/siteReplication/removalCapabilities",
            AdminOperation(&GetSiteRemovalCapabilitiesV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/quota:check",
            AdminOperation(&CheckBucketQuotaV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets:migrateQuotaProtocol",
            AdminOperation(&MigrateQuotaProtocolV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/integrityJobs:createFromManifest",
            AdminOperation(&CreateIntegrityJobFromManifestV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/integrityJobs",
            AdminOperation(&CreateIntegrityJobV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/integrityJobs/{job}:pause",
            AdminOperation(&PauseIntegrityJobV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/integrityJobs/{job}:resume",
            AdminOperation(&ResumeIntegrityJobV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/integrityJobs/{job}:cancel",
            AdminOperation(&CancelIntegrityJobV5Handler),
        ),
        (Method::GET, "/v5/tierStats", AdminOperation(&GetTierStatsV5Handler)),
        (Method::POST, "/v5/tiers/{tier}:verify", AdminOperation(&VerifyTierV5Handler)),
        (
            Method::GET,
            "/v5/tiers/{tier}/latestMutation",
            AdminOperation(&GetLatestTierMutationV5Handler),
        ),
        (
            Method::GET,
            "/v5/tiers/{tier}/mutations/{mutation}",
            AdminOperation(&GetTierMutationV5Handler),
        ),
        (Method::GET, "/v5/batchJobs", AdminOperation(&ListBatchJobsV5Handler)),
        (Method::GET, "/v5/batchJobs/{job}", AdminOperation(&GetBatchJobV5Handler)),
        (Method::GET, "/v5/batchJobs/{job}/status", AdminOperation(&GetBatchJobStatusV5Handler)),
        (Method::POST, "/v5/batchJobs", AdminOperation(&CreateBatchJobV5Handler)),
        (Method::POST, "/v5/batchJobs/{job}:cancel", AdminOperation(&CancelBatchJobV5Handler)),
        (Method::GET, "/v5/transitionJobs/{job}", AdminOperation(&GetTransitionJobV5Handler)),
        (
            Method::GET,
            "/v5/transitionTransactions/{transaction}",
            AdminOperation(&GetTransitionTransactionV5Handler),
        ),
        (Method::GET, "/v5/transitionState", AdminOperation(&GetTransitionStateV5Handler)),
        (Method::GET, "/v5/recoveryRecords", AdminOperation(&ListRecoveryRecordsV5Handler)),
        (Method::GET, "/v5/recoveryRecords/{record}", AdminOperation(&GetRecoveryRecordV5Handler)),
        (Method::GET, "/v5/replicationMetrics", AdminOperation(&GetReplicationMetricsV5Handler)),
        (Method::GET, "/v5/replicationFailures", AdminOperation(&ListReplicationFailuresV5Handler)),
        (
            Method::GET,
            "/v5/legacyReplicaMetadata",
            AdminOperation(&GetLegacyReplicaMetadataV5Handler),
        ),
        (Method::POST, "/v5/siteReplication:testNetwork", AdminOperation(&TestSiteNetworkV5Handler)),
        (
            Method::POST,
            "/v5/buckets/{bucket}:recover",
            AdminOperation(&RecoverOrphanedBucketV5Handler),
        ),
        (
            Method::POST,
            "/v5/bucketMetadataExports",
            AdminOperation(&CreateBucketMetadataExportV5Handler),
        ),
        (
            Method::POST,
            "/v5/bucketMetadataImports",
            AdminOperation(&CreateBucketMetadataImportV5Handler),
        ),
        (Method::POST, "/v5/replicationDiffs", AdminOperation(&CreateReplicationDiffV5Handler)),
        (
            Method::POST,
            "/v5/buckets/{bucket}:repairReplicaMetadata",
            AdminOperation(&RepairReplicaMetadataV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}:repairReplicaTags",
            AdminOperation(&RepairReplicaTagsV5Handler),
        ),
        (
            Method::POST,
            "/v5/legacyReplicaMetadata:repair",
            AdminOperation(&RepairLegacyReplicaMetadataV5Handler),
        ),
        (Method::POST, "/v5/siteResyncs", AdminOperation(&CreateSiteResyncV5Handler)),
        (
            Method::POST,
            "/v5/siteResyncs/{resync}:cancel",
            AdminOperation(&CancelSiteResyncV5Handler),
        ),
        (Method::PATCH, "/v5/siteReplication", AdminOperation(&UpdateSiteReplicationV5Handler)),
        (
            Method::POST,
            "/v5/siteReplication:editState",
            AdminOperation(&EditSiteReplicationStateV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/replicationTargets",
            AdminOperation(&CreateReplicationTargetV5Handler),
        ),
        (
            Method::PATCH,
            "/v5/buckets/{bucket}/replicationTargets/{target}",
            AdminOperation(&UpdateReplicationTargetV5Handler),
        ),
        (
            Method::POST,
            "/v5/siteReplication:rotateServiceAccount",
            AdminOperation(&RotateSiteServiceAccountV5Handler),
        ),
        (
            Method::PATCH,
            "/v5/replicationSites/{site}",
            AdminOperation(&UpdateReplicationSiteV5Handler),
        ),
        (Method::POST, "/v5/tiers", AdminOperation(&CreateTierV5Handler)),
        (Method::PATCH, "/v5/tiers/{tier}", AdminOperation(&UpdateTierV5Handler)),
        (Method::DELETE, "/v5/tiers/{tier}", AdminOperation(&DeleteTierV5Handler)),
        (Method::POST, "/v5/tiers:clear", AdminOperation(&ClearTiersV5Handler)),
        (Method::POST, "/v5/tiers/{tier}:retryCleanup", AdminOperation(&RetryTierCleanupV5Handler)),
        (
            Method::POST,
            "/v5/tiers/{tier}/mutations/{mutation}:cancel",
            AdminOperation(&CancelTierMutationV5Handler),
        ),
        (
            Method::POST,
            "/v5/recoveryRecords/{record}:export",
            AdminOperation(&ExportRecoveryRecordV5Handler),
        ),
        (Method::POST, "/v5/transitionJobs", AdminOperation(&CreateTransitionJobV5Handler)),
        (
            Method::POST,
            "/v5/transitionJobs/{job}:cancel",
            AdminOperation(&CancelTransitionJobV5Handler),
        ),
        (
            Method::POST,
            "/v5/transitionTransactions/{transaction}:reconcile",
            AdminOperation(&ReconcileTransitionTransactionV5Handler),
        ),
        (
            Method::POST,
            "/v5/transitionState:reconcile",
            AdminOperation(&ReconcileTransitionStateV5Handler),
        ),
        (
            Method::POST,
            "/v5/recoveryRecords/{record}:abandonRemoteCleanup",
            AdminOperation(&AbandonRemoteCleanupV5Handler),
        ),
        (
            Method::POST,
            "/v5/recoveryRecords/{record}:retryTransition",
            AdminOperation(&RetryTransitionRecoveryV5Handler),
        ),
        (
            Method::POST,
            "/v5/siteReplication:addSites",
            AdminOperation(&AddReplicationSitesV5Handler),
        ),
        (
            Method::POST,
            "/v5/siteReplication:removeSites",
            AdminOperation(&RemoveReplicationSitesV5Handler),
        ),
        (
            Method::POST,
            "/v5/siteReplication:repair",
            AdminOperation(&RepairSiteReplicationV5Handler),
        ),
        (Method::POST, "/v5/buckets:provision", AdminOperation(&ProvisionBucketV5Handler)),
        (
            Method::POST,
            "/v5/bucketSetups/{setup}:resume",
            AdminOperation(&ResumeBucketProvisioningV5Handler),
        ),
        (Method::POST, "/v5/iamImports", AdminOperation(&CreateIamImportV5Handler)),
        (Method::POST, "/v5/uploads", AdminOperation(&CreateUpload)),
        (Method::GET, "/v5/uploads/{upload}", AdminOperation(&GetUpload)),
        (Method::DELETE, "/v5/uploads/{upload}", AdminOperation(&DeleteUpload)),
        (Method::PUT, "/media/v5/uploads/{upload}", AdminOperation(&WriteUpload)),
        (Method::POST, "/v5/iamExports", AdminOperation(&CreateIamExport)),
        (Method::GET, "/v5/artifacts/{artifact}", AdminOperation(&GetArtifact)),
        (Method::GET, "/media/v5/artifacts/{artifact}", AdminOperation(&DownloadArtifact)),
        (
            Method::POST,
            "/v5/operations/{operation}:cancel",
            AdminOperation(&CancelOperationV5Handler),
        ),
        (
            Method::GET,
            "/v5/operations/{operation}/results",
            AdminOperation(&ListOperationResultsV5Handler),
        ),
        (Method::GET, "/v5/buckets/{bucket}/quota", AdminOperation(&GetBucketQuotaV5Handler)),
        (Method::PATCH, "/v5/buckets/{bucket}/quota", AdminOperation(&UpdateBucketQuotaV5Handler)),
        (
            Method::POST,
            "/v5/buckets/{bucket}/quota:clear",
            AdminOperation(&ClearBucketQuotaV5Handler),
        ),
        (Method::GET, "/v5/account", AdminOperation(&GetAccountV5Handler)),
        (Method::GET, "/v5/account/usage", AdminOperation(&GetAccountUsageV5Handler)),
        (Method::GET, "/v5/account/adminStatus", AdminOperation(&GetAccountAdminStatusV5Handler)),
        (Method::GET, "/v5/account/mfa", AdminOperation(&GetAccountMfaV5Handler)),
        (Method::POST, "/v5/account:changePassword", AdminOperation(&ChangeOwnPasswordHandler::V5)),
        (Method::POST, "/v5/account/mfa:enroll", AdminOperation(&AccountMfaEnrollHandler::V5)),
        (Method::POST, "/v5/account/mfa:activate", AdminOperation(&AccountMfaActivateHandler::V5)),
        (Method::POST, "/v5/account/mfa:disable", AdminOperation(&AccountMfaDisableHandler::V5)),
        (
            Method::POST,
            "/v5/account/mfa:regenerateRecoveryCodes",
            AdminOperation(&AccountMfaRecoveryCodesHandler::V5),
        ),
        (Method::POST, "/v5/account:beginMfaChallenge", AdminOperation(&BeginMfaChallengeV5Handler)),
        (
            Method::POST,
            "/v5/account:checkPermissions",
            AdminOperation(&CheckAccountPermissionsV5Handler),
        ),
        (Method::GET, "/v5/users", AdminOperation(&ListUsersV5Handler)),
        (Method::POST, "/v5/users/{user}:setAccess", AdminOperation(&SetUserAccessV5Handler)),
        (Method::POST, "/v5/users", AdminOperation(&UserCredentialV5Handler::Create)),
        (
            Method::POST,
            "/v5/users/{user}:resetSecret",
            AdminOperation(&UserCredentialV5Handler::Reset),
        ),
        (Method::GET, "/v5/users/{user}", AdminOperation(&GetUserV5Handler)),
        (Method::DELETE, "/v5/users/{user}", AdminOperation(&UserMutationV5Handler::Delete)),
        (Method::POST, "/v5/users/{user}:enable", AdminOperation(&UserMutationV5Handler::Enable)),
        (Method::POST, "/v5/users/{user}:disable", AdminOperation(&UserMutationV5Handler::Disable)),
        (Method::GET, "/v5/users/{user}/mfa", AdminOperation(&GetUserMfaV5Handler)),
        (Method::POST, "/v5/users/{user}:resetMfa", AdminOperation(&ResetUserMfaV5Handler)),
        (Method::GET, "/v5/serviceAccounts", AdminOperation(&ListServiceAccountsV5Handler)),
        (
            Method::GET,
            "/v5/serviceAccounts/{service_account}",
            AdminOperation(&GetServiceAccountV5Handler),
        ),
        (Method::POST, "/v5/serviceAccounts", AdminOperation(&ServiceAccountWriteV5Handler::Create)),
        (
            Method::POST,
            "/v5/serviceAccounts:issue",
            AdminOperation(&ServiceAccountWriteV5Handler::Issue),
        ),
        (
            Method::PATCH,
            "/v5/serviceAccounts/{service_account}",
            AdminOperation(&ServiceAccountWriteV5Handler::Update),
        ),
        (
            Method::POST,
            "/v5/serviceAccounts/{service_account}:rotateSecret",
            AdminOperation(&ServiceAccountWriteV5Handler::RotateSecret),
        ),
        (
            Method::DELETE,
            "/v5/serviceAccounts/{service_account}",
            AdminOperation(&ServiceAccountWriteV5Handler::Delete),
        ),
        (Method::GET, "/v5/accessKeys", AdminOperation(&ListAccessKeysV5Handler)),
        (Method::GET, "/v5/accessKeys/{key}", AdminOperation(&GetAccessKeyV5Handler)),
        (Method::POST, "/v5/accessKeys:search", AdminOperation(&SearchAccessKeysV5Handler)),
        (
            Method::POST,
            "/v5/accessKeys:revokeSessions",
            AdminOperation(&RevokeAccessKeySessionsV5Handler),
        ),
        (
            Method::GET,
            "/v5/temporaryAccounts/{temporary_account}",
            AdminOperation(&GetTemporaryAccountV5Handler),
        ),
        (Method::GET, "/v5/oidcRuntime", AdminOperation(&super::oidc::GetOidcRuntimeV5Handler {})),
        (Method::GET, "/v5/identityProviders", AdminOperation(&ListIdentityProvidersV5Handler)),
        (
            Method::GET,
            "/v5/identityProviders/{provider}",
            AdminOperation(&GetIdentityProviderV5Handler),
        ),
        (
            Method::POST,
            "/v5/identityProviders",
            AdminOperation(&IdentityProviderWriteV5Handler::Create),
        ),
        (
            Method::PATCH,
            "/v5/identityProviders/{provider}",
            AdminOperation(&IdentityProviderWriteV5Handler::Update),
        ),
        (
            Method::DELETE,
            "/v5/identityProviders/{provider}",
            AdminOperation(&IdentityProviderWriteV5Handler::Delete),
        ),
        (
            Method::POST,
            "/v5/identityProviders:validate",
            AdminOperation(&IdentityProviderWriteV5Handler::Validate),
        ),
        (
            Method::POST,
            "/v5/identityProviders/{provider}:revokeTokens",
            AdminOperation(&IdentityProviderWriteV5Handler::RevokeTokens),
        ),
        (
            Method::POST,
            "/v5/policyBindings:batchReplace",
            AdminOperation(&PrincipalBatchV5Handler::ReplaceBindings),
        ),
        (
            Method::POST,
            "/v5/users:batchDelete",
            AdminOperation(&PrincipalBatchV5Handler::DeleteUsers),
        ),
        (
            Method::POST,
            "/v5/serviceAccounts:batchDelete",
            AdminOperation(&PrincipalBatchV5Handler::DeleteServiceAccounts),
        ),
        (Method::GET, "/v5/groups", AdminOperation(&ListGroupsV5Handler)),
        (Method::POST, "/v5/groups", AdminOperation(&CreateGroupV5Handler)),
        (
            Method::POST,
            "/v5/groups:batchModifyMembers",
            AdminOperation(&BatchModifyGroupMembersV5Handler),
        ),
        (Method::GET, "/v5/groups/{group}", AdminOperation(&GetGroupV5Handler)),
        (Method::DELETE, "/v5/groups/{group}", AdminOperation(&DeleteGroupV5Handler)),
        (
            Method::POST,
            "/v5/groups/{group}:addMembers",
            AdminOperation(&GroupMutationV5Handler::AddMembers),
        ),
        (
            Method::POST,
            "/v5/groups/{group}:removeMembers",
            AdminOperation(&GroupMutationV5Handler::RemoveMembers),
        ),
        (Method::POST, "/v5/groups/{group}:enable", AdminOperation(&GroupMutationV5Handler::Enable)),
        (
            Method::POST,
            "/v5/groups/{group}:disable",
            AdminOperation(&GroupMutationV5Handler::Disable),
        ),
        (Method::GET, "/v5/policies", AdminOperation(&ListPoliciesV5Handler)),
        (Method::POST, "/v5/policies", AdminOperation(&CreatePolicyV5Handler)),
        (Method::GET, "/v5/policies/{policy}", AdminOperation(&GetPolicyV5Handler)),
        (Method::PATCH, "/v5/policies/{policy}", AdminOperation(&UpdatePolicyV5Handler)),
        (Method::DELETE, "/v5/policies/{policy}", AdminOperation(&DeletePolicyV5Handler)),
        (Method::POST, "/v5/policyBindings:search", AdminOperation(&SearchPolicyBindingsV5Handler)),
        (Method::POST, "/v5/policyBindings:attach", AdminOperation(&AttachPoliciesV5Handler)),
        (Method::POST, "/v5/policyBindings:detach", AdminOperation(&DetachPoliciesV5Handler)),
        (
            Method::POST,
            "/v5/policyBindings:replace",
            AdminOperation(&ReplacePolicyBindingsV5Handler),
        ),
        (
            Method::GET,
            "/v5/configuration/directives",
            AdminOperation(&GetConfigurationDirectivesHandler),
        ),
        (
            Method::PUT,
            "/v5/configuration/directives",
            AdminOperation(&UpdateConfigurationDirectivesHandler),
        ),
        (Method::GET, "/v5/deleteResidueInspection", AdminOperation(&InspectDeleteResidueV5Handler)),
        (Method::GET, "/v5/configuration", AdminOperation(&GetConfigurationV5Handler)),
        (Method::PATCH, "/v5/configuration", AdminOperation(&UpdateConfigurationV5Handler)),
        (
            Method::POST,
            "/v5/configRevisions/{revision}:restore",
            AdminOperation(&RestoreConfigRevisionV5Handler),
        ),
        (Method::POST, "/v5/configRevisions:purge", AdminOperation(&PurgeConfigRevisionsV5Handler)),
        (Method::GET, "/v5/configSections/{section}", AdminOperation(&GetConfigSectionV5Handler)),
        (
            Method::PATCH,
            "/v5/configSections/{section}",
            AdminOperation(&UpdateConfigSectionV5Handler),
        ),
        (
            Method::POST,
            "/v5/configSections/{section}:reset",
            AdminOperation(&ResetConfigSectionV5Handler),
        ),
        (Method::GET, "/v5/configSchemas/{schema}", AdminOperation(&GetConfigSchemaV5Handler)),
        (Method::GET, "/v5/configRevisions", AdminOperation(&ListConfigRevisionsV5Handler)),
        (Method::GET, "/v5/storageUnits", AdminOperation(&GetStorageUnitsV5Handler)),
        (Method::PATCH, "/v5/storageUnits", AdminOperation(&UpdateStorageUnitsV5Handler)),
        (Method::GET, "/v5/moduleSwitches", AdminOperation(&GetModuleSwitchesV5Handler)),
        (Method::PATCH, "/v5/moduleSwitches", AdminOperation(&UpdateModuleSwitchesV5Handler)),
        (Method::GET, "/v5/extensions", AdminOperation(&ListExtensionsV5Handler)),
        (Method::GET, "/v5/extensionInstances", AdminOperation(&ListExtensionInstancesV5Handler)),
        (Method::GET, "/v5/plugins", AdminOperation(&ListPluginsV5Handler)),
        (Method::GET, "/v5/pluginInstances", AdminOperation(&ListPluginInstancesV5Handler)),
        (Method::GET, "/v5/pluginInstances/{instance}", AdminOperation(&GetPluginInstanceV5Handler)),
        (Method::POST, "/v5/pluginInstances", AdminOperation(&CreatePluginInstanceV5Handler)),
        (
            Method::PATCH,
            "/v5/pluginInstances/{instance}",
            AdminOperation(&UpdatePluginInstanceV5Handler),
        ),
        (
            Method::DELETE,
            "/v5/pluginInstances/{instance}",
            AdminOperation(&DeletePluginInstanceV5Handler),
        ),
        (Method::GET, "/v5/auditTargets", AdminOperation(&ListAuditTargetsV5Handler)),
        (Method::GET, "/v5/notificationTargets", AdminOperation(&ListNotificationTargetsV5Handler)),
        (Method::POST, "/v5/auditTargets", AdminOperation(&CreateAuditTargetV5Handler)),
        (Method::PATCH, "/v5/auditTargets/{target}", AdminOperation(&UpdateAuditTargetV5Handler)),
        (Method::DELETE, "/v5/auditTargets/{target}", AdminOperation(&DeleteAuditTargetV5Handler)),
        (
            Method::POST,
            "/v5/notificationTargets",
            AdminOperation(&CreateNotificationTargetV5Handler),
        ),
        (
            Method::PATCH,
            "/v5/notificationTargets/{target}",
            AdminOperation(&UpdateNotificationTargetV5Handler),
        ),
        (
            Method::DELETE,
            "/v5/notificationTargets/{target}",
            AdminOperation(&DeleteNotificationTargetV5Handler),
        ),
        (
            Method::GET,
            "/v5/notificationTargets/{target}/subscriptions",
            AdminOperation(&ListTargetSubscriptionsV5Handler),
        ),
        (Method::GET, "/v5/buckets/{bucket}/kvOverview", AdminOperation(&GetKvOverviewV5Handler)),
        (
            Method::POST,
            "/v5/buckets/{bucket}/kvEntries:verifyRead",
            AdminOperation(&VerifyKvEntryReadV5Handler),
        ),
        (
            Method::GET,
            "/v5/buckets/{bucket}/quotaStats",
            AdminOperation(&GetBucketQuotaStatsV5Handler),
        ),
        (Method::GET, "/v5/runtimeCapabilities", AdminOperation(&GetRuntimeCapabilitiesV5Handler)),
        (Method::GET, "/v5/releaseInfo", AdminOperation(&GetReleaseInfoV5Handler)),
        (Method::GET, "/v5/cluster", AdminOperation(&GetClusterV5Handler)),
        (Method::GET, "/v5/pools", AdminOperation(&PoolRead::ListPools)),
        (Method::GET, "/v5/pools/{pool}", AdminOperation(&PoolRead::GetPool)),
        (Method::GET, "/v5/poolMaintenance", AdminOperation(&PoolRead::GetPoolMaintenance)),
        (Method::GET, "/v5/decommissions", AdminOperation(&PoolRead::ListDecommissions)),
        (Method::POST, "/v5/pools:checkConfig", AdminOperation(&CheckPoolConfigV5Handler)),
        (Method::POST, "/v5/pools:enterMaintenance", AdminOperation(&EnterPoolMaintenanceV5Handler)),
        (Method::POST, "/v5/pools:exitMaintenance", AdminOperation(&ExitPoolMaintenanceV5Handler)),
        (Method::POST, "/v5/pools:preflightReload", AdminOperation(&PreflightPoolReloadV5Handler)),
        (Method::POST, "/v5/pools:reload", AdminOperation(&ReloadPoolsV5Handler)),
        (Method::POST, "/v5/nodes/{node}:restart", AdminOperation(&RestartNodeV5Handler)),
        (Method::POST, "/v5/nodes/{node}:stop", AdminOperation(&StopNodeV5Handler)),
        (Method::POST, "/v5/nodes/{node}:freeze", AdminOperation(&FreezeNodeV5Handler)),
        (Method::POST, "/v5/nodes/{node}:unfreeze", AdminOperation(&UnfreezeNodeV5Handler)),
        (Method::POST, "/v5/objectDataCache:flush", AdminOperation(&FlushObjectDataCacheV5Handler)),
        (Method::POST, "/v5/scanner:resetCycle", AdminOperation(&ResetScannerCycleV5Handler)),
        (Method::POST, "/v5/scanner:resetUsage", AdminOperation(&ResetScannerUsageV5Handler)),
        (Method::POST, "/v5/decommissions", AdminOperation(&CreateDecommissionV5Handler)),
        (
            Method::POST,
            "/v5/decommissions/{decommission}:cancel",
            AdminOperation(&CancelDecommissionV5Handler),
        ),
        (
            Method::POST,
            "/v5/decommissions/{decommission}:clear",
            AdminOperation(&ClearDecommissionV5Handler),
        ),
        (Method::POST, "/v5/cluster:startRebalance", AdminOperation(&StartRebalanceV5Handler)),
        (Method::POST, "/v5/speedTests", AdminOperation(&CreateSpeedTestV5Handler)),
        (Method::POST, "/v5/diagnosticReports", AdminOperation(&CreateDiagnosticReportV5Handler)),
        (Method::POST, "/v5/healJobs", AdminOperation(&CreateHealJobV5Handler)),
        (Method::GET, "/v5/healJobs/{job}", AdminOperation(&GetHealJobV5Handler)),
        (Method::POST, "/v5/healJobs/{job}:cancel", AdminOperation(&CancelHealJobV5Handler)),
        (
            Method::GET,
            "/v5/healResponsibilities",
            AdminOperation(&ListHealResponsibilitiesV5Handler),
        ),
        (
            Method::GET,
            "/v5/nodes/{node}/healResponsibilities",
            AdminOperation(&ListNodeHealResponsibilitiesV5Handler),
        ),
        (
            Method::GET,
            "/v5/nodes/{node}/healResponsibilities/{responsibility}",
            AdminOperation(&GetNodeHealResponsibilityV5Handler),
        ),
        (
            Method::POST,
            "/v5/healResponsibilities/{responsibility}:refresh",
            AdminOperation(&RefreshHealResponsibilityV5Handler),
        ),
        (
            Method::POST,
            "/v5/healResponsibilities/{responsibility}:recheck",
            AdminOperation(&RecheckHealResponsibilityV5Handler),
        ),
        (
            Method::POST,
            "/v5/healResponsibilities/{responsibility}:acceptUnverifiedRisk",
            AdminOperation(&AcceptHealUnverifiedRiskV5Handler),
        ),
        (
            Method::POST,
            "/v5/nodes/{node}/healResponsibilities/{responsibility}:refresh",
            AdminOperation(&RefreshNodeHealResponsibilityV5Handler),
        ),
        (
            Method::POST,
            "/v5/nodes/{node}/healResponsibilities/{responsibility}:recheck",
            AdminOperation(&RecheckNodeHealResponsibilityV5Handler),
        ),
        (
            Method::POST,
            "/v5/nodes/{node}/healResponsibilities/{responsibility}:acceptUnverifiedRisk",
            AdminOperation(&AcceptNodeHealUnverifiedRiskV5Handler),
        ),
        (Method::GET, "/v5/topLocks", AdminOperation(&GetTopLocksV5Handler)),
        (Method::GET, "/v5/locks", AdminOperation(&ListLocksV5Handler {})),
        (Method::POST, "/v5/locks/{lock}:forceUnlock", AdminOperation(&ForceUnlockV5Handler {})),
        (Method::GET, "/v5/deleteResidues", AdminOperation(&ListDeleteResiduesV5Handler)),
        (Method::GET, "/v5/deleteResidues/{residue}", AdminOperation(&GetDeleteResidueV5Handler)),
        (
            Method::POST,
            "/v5/deleteResidues/{residue}:discard",
            AdminOperation(&DiscardDeleteResidueV5Handler),
        ),
        (Method::GET, "/v5/logEntries", AdminOperation(&ListObservationsV5Handler::LogEntries)),
        (Method::GET, "/v5/traceEntries", AdminOperation(&ListObservationsV5Handler::TraceEntries)),
        (
            Method::GET,
            "/v5/metricSamples",
            AdminOperation(&ListObservationsV5Handler::MetricSamples),
        ),
        (Method::GET, "/v5/rebalance", AdminOperation(&PoolRead::GetRebalance)),
        (Method::GET, "/v5/kms", AdminOperation(&GetKmsV5Handler)),
        (Method::POST, "/v5/kms:configure", AdminOperation(&KmsConfigurationV5Handler::Configure)),
        (
            Method::POST,
            "/v5/kms:reconfigure",
            AdminOperation(&KmsConfigurationV5Handler::Reconfigure),
        ),
        (Method::POST, "/v5/kms:start", AdminOperation(&KmsServiceV5Handler::Start)),
        (Method::POST, "/v5/kms:stop", AdminOperation(&KmsServiceV5Handler::Stop)),
        (Method::POST, "/v5/kms:reload", AdminOperation(&KmsServiceV5Handler::Reload)),
        (Method::POST, "/v5/kms:clearCache", AdminOperation(&KmsServiceV5Handler::ClearCache)),
        (Method::GET, "/v5/kms/status", AdminOperation(&GetKmsStatusV5Handler)),
        (Method::GET, "/v5/kms/config", AdminOperation(&GetKmsConfigV5Handler)),
        (Method::PATCH, "/v5/kms/config", AdminOperation(&UpdateKmsConfigV5Handler)),
        (Method::GET, "/v5/kmsKeys", AdminOperation(&ListKmsKeysV5Handler)),
        (Method::GET, "/v5/kmsKeys/{key}", AdminOperation(&GetKmsKeyV5Handler)),
        (Method::POST, "/v5/kmsKeys", AdminOperation(&CreateKmsKeyV5Handler)),
        (Method::PATCH, "/v5/kmsKeys/{key}", AdminOperation(&KmsMetadataV5Handler::Update)),
        (Method::POST, "/v5/kmsKeys/{key}:addTags", AdminOperation(&KmsMetadataV5Handler::AddTags)),
        (
            Method::POST,
            "/v5/kmsKeys/{key}:removeTags",
            AdminOperation(&KmsMetadataV5Handler::RemoveTags),
        ),
        (Method::POST, "/v5/kmsKeys/{key}:enable", AdminOperation(&KeyLifecycleV5Handler::Enable)),
        (Method::POST, "/v5/kmsKeys/{key}:disable", AdminOperation(&KeyLifecycleV5Handler::Disable)),
        (
            Method::POST,
            "/v5/kmsKeys/{key}:scheduleDeletion",
            AdminOperation(&KeyLifecycleV5Handler::ScheduleDeletion),
        ),
        (
            Method::POST,
            "/v5/kmsKeys/{key}:cancelDeletion",
            AdminOperation(&KeyLifecycleV5Handler::CancelDeletion),
        ),
        (Method::POST, "/v5/kmsKeys/{key}:rotate", AdminOperation(&RotateKmsKeyV5Handler)),
        (Method::POST, "/v5/kmsKeys/{key}:destroy", AdminOperation(&OneShotKmsV5Handler::Destroy)),
        (
            Method::POST,
            "/v5/kmsKeys/{key}:generateDataKey",
            AdminOperation(&OneShotKmsV5Handler::GenerateDataKey),
        ),
        (Method::GET, "/v5/kms/backupStatus", AdminOperation(&GetKmsBackupStatusV5Handler)),
        (Method::POST, "/v5/pluginDelegations", AdminOperation(&PluginDelegationV5Handler::Create)),
        (
            Method::GET,
            "/v5/pluginDelegations/{delegation}",
            AdminOperation(&PluginDelegationV5Handler::Get),
        ),
        (
            Method::POST,
            "/v5/pluginDelegations/{delegation}:revoke",
            AdminOperation(&PluginDelegationV5Handler::Revoke),
        ),
        (
            Method::POST,
            "/v5/pluginDelegations/{delegation}:issueAttempt",
            AdminOperation(&Issue::V5),
        ),
        (
            Method::POST,
            "/v5/pluginDelegations/{delegation}/runs",
            AdminOperation(&PluginRunV5Handler::Create),
        ),
        (
            Method::GET,
            "/v5/pluginDelegations/{delegation}/runs/{run}",
            AdminOperation(&PluginRunV5Handler::Get),
        ),
        (
            Method::GET,
            "/v5/pluginDelegations/{delegation}/runs",
            AdminOperation(&PluginRunV5Handler::List),
        ),
        (
            Method::GET,
            "/v5/pluginDelegations/{delegation}/runs/{run}/events",
            AdminOperation(&PluginRunV5Handler::Events),
        ),
        (
            Method::POST,
            "/v5/pluginDelegations/{delegation}/runs/{run}:cancel",
            AdminOperation(&PluginRunV5Handler::Cancel),
        ),
        (
            Method::POST,
            "/v5/pluginDelegations/{delegation}/runs/{run}:replay",
            AdminOperation(&PluginRunV5Handler::Replay),
        ),
        (Method::GET, "/v5/gatewayKeyInventory", AdminOperation(&GetGatewayKeyInventoryV5Handler)),
        (Method::POST, "/v5/inspectionArchives", AdminOperation(&CreateInspectionArchiveV5Handler)),
        (Method::GET, "/v5/tlsCertificate", AdminOperation(&GetTlsCertificateV5Handler)),
        (
            Method::POST,
            "/v5/tlsCertificate:publish",
            AdminOperation(&PublishTlsCertificateV5Handler),
        ),
        (Method::GET, "/v5/kms/rekeyStatus", AdminOperation(&GetKmsRekeyStatusV5Handler)),
        (
            Method::GET,
            "/v5/kms/localBackupStatus",
            AdminOperation(&GetKmsLocalBackupStatusV5Handler),
        ),
        (Method::POST, "/v5/kmsLocalBackups", AdminOperation(&KmsBackupV5Handler::LocalBackup)),
        (
            Method::POST,
            "/v5/kmsLocalRestores:validate",
            AdminOperation(&KmsBackupV5Handler::LocalValidate),
        ),
        (Method::POST, "/v5/kmsLocalRestores", AdminOperation(&KmsBackupV5Handler::LocalRestore)),
        (
            Method::POST,
            "/v5/kmsLocalRestores:abort",
            AdminOperation(&KmsBackupV5Handler::LocalAbort),
        ),
        (Method::POST, "/v5/kmsBackups", AdminOperation(&KmsBackupV5Handler::Backup)),
        (Method::POST, "/v5/kmsRestores:validate", AdminOperation(&KmsBackupV5Handler::Validate)),
        (Method::POST, "/v5/kmsRestores", AdminOperation(&KmsBackupV5Handler::Restore)),
        (
            Method::POST,
            "/v5/kmsRestores/{restore}:abort",
            AdminOperation(&KmsBackupV5Handler::Abort),
        ),
        (Method::POST, "/v5/kms:rekey", AdminOperation(&RekeyKmsV5Handler)),
        (Method::GET, "/v5/storage", AdminOperation(&GetStorageV5Handler)),
        (Method::GET, "/v5/clusterSnapshot", AdminOperation(&GetClusterSnapshotV5Handler)),
        (Method::GET, "/v5/dataUsage", AdminOperation(&GetDataUsageV5Handler)),
        (Method::GET, "/v5/healthReport", AdminOperation(&GetHealthReportV5Handler)),
        (Method::GET, "/v5/backgroundHeal", AdminOperation(&GetBackgroundHealV5Handler)),
        (Method::GET, "/v5/healSummary", AdminOperation(&GetHealSummaryV5Handler)),
        (Method::GET, "/v5/replacementRecovery", AdminOperation(&GetReplacementRecoveryV5Handler)),
        (Method::GET, "/v5/objectDataCache", AdminOperation(&GetObjectDataCacheV5Handler)),
        (Method::GET, "/v5/profilingStatus", AdminOperation(&GetProfilingStatusV5Handler)),
        (Method::POST, "/v5/profiles", AdminOperation(&CreateProfileV5Handler)),
        (Method::POST, "/v5/profiles/{profile}:stop", AdminOperation(&StopProfileV5Handler)),
        (Method::GET, "/v5/tlsDiagnostics", AdminOperation(&GetTlsDiagnosticsV5Handler)),
        (Method::GET, "/v5/scanner", AdminOperation(&GetScannerV5Handler)),
        (Method::GET, "/v5/scanner/progress", AdminOperation(&GetScannerProgressV5Handler)),
        (Method::GET, "/v5/scanner/config", AdminOperation(&GetScannerConfigV5Handler)),
        (Method::PUT, "/v5/scanner/config", AdminOperation(&UpdateScannerConfigV5Handler)),
        (Method::GET, "/v5/expiryStatus", AdminOperation(&GetExpiryStatusV5Handler)),
        (
            Method::GET,
            "/v5/usageRecoveryIntents/{intent}",
            AdminOperation(&GetUsageRecoveryIntentV5Handler),
        ),
        (Method::GET, "/v5/siteReplication", AdminOperation(&GetSiteReplicationV5Handler)),
        (
            Method::GET,
            "/v5/siteReplication/status",
            AdminOperation(&GetSiteReplicationStatusV5Handler),
        ),
        (Method::GET, "/v5/siteResyncs/{resync}", AdminOperation(&GetSiteResyncV5Handler)),
        (Method::GET, "/v5/bucketSummaries", AdminOperation(&ListBucketSummariesV5Handler)),
        (
            Method::GET,
            "/v5/buckets/{bucket}/objectEntries",
            AdminOperation(&ListObjectEntriesV5Handler),
        ),
        (Method::GET, "/v5/buckets/{bucket}/settings", AdminOperation(&GetBucketSettingsV5Handler)),
        (
            Method::PATCH,
            "/v5/buckets/{bucket}/settings",
            AdminOperation(&UpdateBucketSettingsV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/settings:clear",
            AdminOperation(&ClearBucketSettingV5Handler),
        ),
        (
            Method::GET,
            "/v5/buckets/{bucket}/notifications",
            AdminOperation(&GetBucketNotificationsV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/notifications:saveRule",
            AdminOperation(&SaveBucketNotificationRuleV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/notifications:removeRule",
            AdminOperation(&RemoveBucketNotificationRuleV5Handler),
        ),
        (
            Method::GET,
            "/v5/buckets/{bucket}/lifecycle",
            AdminOperation(&GetBucketLifecycleV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/lifecycle:saveRule",
            AdminOperation(&SaveBucketLifecycleRuleV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/lifecycle:removeRule",
            AdminOperation(&RemoveBucketLifecycleRuleV5Handler),
        ),
        (
            Method::GET,
            "/v5/buckets/{bucket}/replication",
            AdminOperation(&GetBucketReplicationV5Handler),
        ),
        (
            Method::GET,
            "/v5/buckets/{bucket}/replicationTargets",
            AdminOperation(&ListReplicationTargetsV5Handler),
        ),
        (
            Method::DELETE,
            "/v5/buckets/{bucket}/replicationTargets/{target}",
            AdminOperation(&DeleteReplicationTargetV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/replication:removeRule",
            AdminOperation(&RemoveBucketReplicationRuleV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/replication:saveRule",
            AdminOperation(&SaveBucketReplicationRuleV5Handler),
        ),
        (
            Method::GET,
            "/v5/buckets/{bucket}/migration",
            AdminOperation(&BucketMigrationRead::Config),
        ),
        (
            Method::GET,
            "/v5/buckets/{bucket}/migrationStatus",
            AdminOperation(&BucketMigrationRead::Status),
        ),
        (
            Method::GET,
            "/v5/buckets/{bucket}/backfill",
            AdminOperation(&BucketMigrationRead::Backfill),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/backfill:cancel",
            AdminOperation(&CancelBucketBackfillV5Handler),
        ),
        (Method::GET, "/v5/tiers", AdminOperation(&ListTiersV5Handler)),
        (
            Method::GET,
            "/v5/tiers/{tier}/deletionCheck",
            AdminOperation(&GetTierDeletionCheckV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/objectVersions:search",
            AdminOperation(&SearchObjectVersionsV5Handler),
        ),
        (
            Method::POST,
            "/v5/buckets/{bucket}/objects:inspect",
            AdminOperation(&InspectObjectV5Handler),
        ),
        (
            Method::POST,
            "/v5/vectorBuckets/{vector_bucket}/indexes/{index}/vectors:checkKeys",
            AdminOperation(&CheckVectorKeysV5Handler),
        ),
        (
            Method::POST,
            "/v5/vectorBuckets/{vector_bucket}/indexes/{index}/vectors:queryByKey",
            AdminOperation(&QueryVectorsByKeyV5Handler),
        ),
        (Method::GET, "/v5/serverLicense", AdminOperation(&GetServerLicenseV5Handler)),
        (Method::POST, "/v5/serverLicense:import", AdminOperation(&ImportServerLicenseV5Handler)),
    ] {
        router.insert(method, &format!("{ADMIN_PREFIX}{path}"), operation)?;
    }
    Ok(())
}

struct GetApiCapabilitiesHandler;

/// The edge verifies the signed payload before dispatch. Read-only POST
/// methods accept a single, bounded JSON object and no query overrides.
pub(super) async fn read_json_body<T: serde::de::DeserializeOwned>(req: &mut AdminRequest) -> S3Result<T> {
    let limit = match req.uri().path() {
        "/rustfs/admin/v5/account:checkPermissions" => super::account_permissions::MAX_BODY_SIZE,
        _ => 16 * 1024,
    };
    read_limited_json_body(req, limit).await
}

pub(super) async fn read_limited_json_body<T: serde::de::DeserializeOwned>(req: &mut AdminRequest, limit: usize) -> S3Result<T> {
    if req.uri().query().is_some_and(|query| !query.is_empty()) {
        return Err(s3_error!(InvalidRequest));
    }
    read_json_body_with_validated_query(req, limit).await
}

pub(super) async fn read_json_body_with_validated_query<T: serde::de::DeserializeOwned>(
    req: &mut AdminRequest,
    limit: usize,
) -> S3Result<T> {
    let mut types = req.headers().get_all(header::CONTENT_TYPE).iter();
    let media_type = types.next().and_then(|value| value.to_str().ok()).unwrap_or_default();
    let mut parts = media_type.split(';').map(str::trim);
    if types.next().is_some()
        || !parts
            .next()
            .is_some_and(|value| value.eq_ignore_ascii_case("application/json"))
        || parts.next().is_some_and(|value| !value.eq_ignore_ascii_case("charset=utf-8"))
        || parts.next().is_some()
        || req.headers().contains_key(header::CONTENT_ENCODING)
    {
        return Err(s3_error!(InvalidRequest));
    }
    let body = req
        .take_body()
        .store_all_limited(limit)
        .await
        .map_err(|_| s3_error!(InvalidRequest))?;
    // serde also accepts a positional array for structs. Decode the named
    // fields directly so duplicate names cannot be collapsed by a Value map.
    if !body.trim_ascii_start().starts_with(b"{") {
        return Err(s3_error!(InvalidRequest));
    }
    serde_json::from_slice(&body).map_err(|_| s3_error!(InvalidRequest))
}

pub(crate) fn json_headers(headers: &mut HeaderMap) {
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
}

/// Do not expose S3 messages, IAM policy evaluations or dependency errors to the client.
pub(crate) fn error_body(code: StatusCode) -> Bytes {
    let (status, reason, message) = match code {
        StatusCode::BAD_REQUEST => ("INVALID_ARGUMENT", "INVALID_REQUEST", "The request is invalid."),
        StatusCode::UNAUTHORIZED => ("UNAUTHENTICATED", "INVALID_CREDENTIALS", "A valid SigV4 header signature is required."),
        StatusCode::FORBIDDEN => ("PERMISSION_DENIED", "ACCESS_DENIED", "The caller does not have permission."),
        StatusCode::NOT_FOUND => ("NOT_FOUND", "NOT_FOUND", "The requested resource was not found."),
        StatusCode::METHOD_NOT_ALLOWED => (
            "UNIMPLEMENTED",
            "METHOD_NOT_ALLOWED",
            "The HTTP method is not supported for this resource.",
        ),
        StatusCode::CONFLICT => ("ABORTED", "OPERATION_ABORTED", "The operation conflicts with the current resource state."),
        StatusCode::PRECONDITION_FAILED => ("FAILED_PRECONDITION", "PRECONDITION_FAILED", "A request precondition was not met."),
        StatusCode::PAYLOAD_TOO_LARGE => ("RESOURCE_EXHAUSTED", "PAYLOAD_TOO_LARGE", "The request body is too large."),
        StatusCode::NOT_IMPLEMENTED => ("UNIMPLEMENTED", "NOT_IMPLEMENTED", "The operation is not supported by this deployment."),
        StatusCode::TOO_MANY_REQUESTS => ("RESOURCE_EXHAUSTED", "RATE_LIMITED", "Too many requests."),
        StatusCode::SERVICE_UNAVAILABLE => ("UNAVAILABLE", "SERVICE_UNAVAILABLE", "The service is temporarily unavailable."),
        _ => ("INTERNAL", "INTERNAL_ERROR", "The request could not be completed."),
    };
    error_details(code, status, reason, message)
}

pub(super) fn error_details(code: StatusCode, status: &str, reason: &str, message: &str) -> Bytes {
    Bytes::from(
        json!({"error": {
            "code": code.as_u16(), "status": status, "message": message,
            "details": [{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "domain": "admin.rustfs.com", "reason": reason}]
        }})
        .to_string(),
    )
}

pub(crate) const PRE_BODY_PERMISSION_DENIED: &str = "AdminV5PermissionDenied";

/// Preserve an authenticated policy denial through the gateway's S3 error writer.
/// A rejected signature or session must still produce an unauthenticated response.
pub(crate) fn pre_body_permission_error(error: S3Error) -> S3Error {
    if error.code() != &S3ErrorCode::AccessDenied {
        return error;
    }
    let mut denied = S3Error::with_message(
        S3ErrorCode::Custom(PRE_BODY_PERMISSION_DENIED.into()),
        "The caller does not have permission.",
    );
    denied.set_status_code(StatusCode::FORBIDDEN);
    denied
}

pub(super) const UPLOAD_STATE_CHANGED: &str = "UploadStateChanged";

fn upload_state_changed_body() -> Bytes {
    error_details(
        StatusCode::CONFLICT,
        "ABORTED",
        "UPLOAD_STATE_CHANGED",
        "The upload state changed. Read its current state.",
    )
}

pub(crate) fn handler_error(error: rustfs_s3_types::S3Error) -> Result<AdminResponse, StatusCode> {
    let status = error.status_code().unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    if status == StatusCode::CONFLICT && error.code().as_str() == "HealAlreadyRunning" {
        let body = error_details(status, "ABORTED", "HEAL_ALREADY_RUNNING", "The requested Heal task is already running.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "HealOverlappingPaths" {
        let body = error_details(
            status,
            "ABORTED",
            "HEAL_OVERLAPPING_PATHS",
            "The requested scope overlaps another Heal task.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::SERVICE_UNAVAILABLE && error.code().as_str() == "HealQueueFull" {
        let body = error_details(status, "UNAVAILABLE", "HEAL_QUEUE_FULL", "The Heal queue is full.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "ReplicationTargetInUse" {
        let body = error_details(
            status,
            "ABORTED",
            "REPLICATION_TARGET_IN_USE",
            "A replication rule still references this target.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::BAD_REQUEST && error.code().as_str() == "ReplicationDestinationMissingLockError" {
        let body = error_details(
            status,
            "INVALID_ARGUMENT",
            "REPLICATION_DESTINATION_MISSING_LOCK",
            "The replication destination bucket must have object locking enabled.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::BAD_REQUEST && error.code().as_str() == "SiteManagedReplicationTarget" {
        let body = error_details(
            status,
            "INVALID_ARGUMENT",
            "SITE_MANAGED_REPLICATION_TARGET",
            "Change this target through the site topology.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::NOT_FOUND && error.code().as_str() == "SiteAdminEndpointNotFound" {
        let body = error_details(
            status,
            "NOT_FOUND",
            "SITE_ADMIN_ENDPOINT_NOT_FOUND",
            "No management endpoint is registered for this site.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::PRECONDITION_FAILED && error.code().as_str() == "UserInUse" {
        let body = error_details(
            status,
            "FAILED_PRECONDITION",
            "USER_IN_USE",
            "Resolve the user's dependencies before changing this account.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::PRECONDITION_FAILED && error.code().as_str() == "PolicyInUse" {
        let body = error_details(status, "FAILED_PRECONDITION", "POLICY_IN_USE", "Remove the policy assignments first.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "IdentityProviderAlreadyExists" {
        let body = error_details(
            status,
            "ALREADY_EXISTS",
            "IDENTITY_PROVIDER_ALREADY_EXISTS",
            "The identity provider already exists.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "ServiceAccountAlreadyExists" {
        let body = error_details(
            status,
            "ALREADY_EXISTS",
            "SERVICE_ACCOUNT_ALREADY_EXISTS",
            "The access key is already in use.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "UserAlreadyExists" {
        let body = error_details(status, "ALREADY_EXISTS", "USER_ALREADY_EXISTS", "The user already exists.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "PolicyAlreadyExists" {
        let body = error_details(status, "ALREADY_EXISTS", "POLICY_ALREADY_EXISTS", "The policy already exists.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::PRECONDITION_FAILED && error.code().as_str() == "GroupNotEmpty" {
        let body = error_details(
            status,
            "FAILED_PRECONDITION",
            "GROUP_NOT_EMPTY",
            "Remove all members before deleting the group.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::PRECONDITION_FAILED && error.code().as_str() == "LdapBindingSourceUnavailable" {
        let body = error_details(
            status,
            "FAILED_PRECONDITION",
            "LDAP_BINDING_SOURCE_UNAVAILABLE",
            "LDAP policy bindings cannot be distinguished from built-in mappings.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code() == &S3ErrorCode::BucketNotEmpty {
        let body = error_details(status, "FAILED_PRECONDITION", "BUCKET_NOT_EMPTY", "The bucket is not empty.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT
        && matches!(error.code(), S3ErrorCode::BucketAlreadyExists | S3ErrorCode::BucketAlreadyOwnedByYou)
    {
        let body = error_details(status, "ALREADY_EXISTS", "BUCKET_ALREADY_EXISTS", "The bucket already exists.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "ObjectAlreadyExists" {
        let body = error_details(
            status,
            "ALREADY_EXISTS",
            "OBJECT_ALREADY_EXISTS",
            "The destination object already exists.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "TargetAlreadyExists" {
        let body = error_details(status, "ALREADY_EXISTS", "TARGET_ALREADY_EXISTS", "The target already exists.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "PluginInstanceAlreadyExists" {
        let body = error_details(
            status,
            "ALREADY_EXISTS",
            "PLUGIN_INSTANCE_ALREADY_EXISTS",
            "The plugin instance already exists.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::BAD_REQUEST && error.code().as_str() == "TierInvalidCredentials" {
        let body = error_details(
            status,
            "INVALID_ARGUMENT",
            "TIER_INVALID_CREDENTIALS",
            "Remote tier credentials were rejected.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "TierAlreadyExists" {
        let body = error_details(status, "ALREADY_EXISTS", "TIER_ALREADY_EXISTS", "The tier already exists.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "TierInUse" {
        let body = error_details(status, "FAILED_PRECONDITION", "TIER_IN_USE", "The tier is still in use.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "DecommissionNotPoolLeader" {
        let body = error_details(
            status,
            "ABORTED",
            "DECOMMISSION_NOT_POOL_LEADER",
            "Submit this operation to the management listener of the pool's first node.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::SERVICE_UNAVAILABLE && error.code().as_str() == "TierProofStalled" {
        let body = error_details(
            status,
            "UNAVAILABLE",
            "TIER_PROOF_STALLED",
            "The tier reference check stopped making progress.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "TierMutationCancelled" {
        let body = error_details(status, "ABORTED", "TIER_MUTATION_CANCELLED", "The tier mutation was cancelled.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "KmsKeyAlreadyExists" {
        let body = error_details(status, "ALREADY_EXISTS", "KMS_KEY_ALREADY_EXISTS", "The KMS key already exists.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "GroupAlreadyExists" {
        let body = error_details(status, "ALREADY_EXISTS", "GROUP_ALREADY_EXISTS", "The group already exists.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "RequestIdReused" {
        let body = error_details(status, "ABORTED", "REQUEST_ID_REUSED", "The request ID belongs to another request.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == UPLOAD_STATE_CHANGED {
        return Ok(AdminResponse::new(status, Body::from(upload_state_changed_body())));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "BackfillRunChanged" {
        let body = error_details(
            status,
            "ABORTED",
            "BACKFILL_RUN_CHANGED",
            "Read the current backfill before requesting cancellation again.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "KvBindingChanged" {
        let body = error_details(
            status,
            "ABORTED",
            "KV_BINDING_CHANGED",
            "The KV binding changed. Refresh the bucket before verifying.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "EtagMismatch" {
        let body = error_details(status, "ABORTED", "ETAG_MISMATCH", "The resource has changed. Read its current etag.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "ObjectLockPrecondition" {
        let body = error_details(
            status,
            "FAILED_PRECONDITION",
            "OBJECT_LOCK_PRECONDITION",
            "The bucket must have Object Lock and full versioning enabled.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "OnDemandMigrationBackfillRunning" {
        let body = error_details(
            status,
            "FAILED_PRECONDITION",
            "BACKFILL_RUNNING",
            "A backfill is already running for this bucket.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "OnDemandMigrationNotReady" {
        let body = error_details(
            status,
            "FAILED_PRECONDITION",
            "MIGRATION_NOT_READY",
            "On-demand migration must be enabled and configured for this bucket.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::CONFLICT && error.code().as_str() == "VersioningPrecondition" {
        let body = error_details(
            status,
            "FAILED_PRECONDITION",
            "VERSIONING_PRECONDITION",
            "The bucket configuration does not permit the requested versioning state.",
        );
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    if status == StatusCode::BAD_REQUEST && error.code().as_str() == "InvalidPageToken" {
        let body = error_details(status, "INVALID_ARGUMENT", "INVALID_PAGE_TOKEN", "The page token is invalid.");
        return Ok(AdminResponse::new(status, Body::from(body)));
    }
    Err(status)
}

pub(crate) fn response(result: Result<AdminResponse, StatusCode>) -> AdminResponse {
    let (status, mut headers, body) = match result {
        Ok(response) => response.into_parts(),
        Err(status) => (status, HeaderMap::new(), Body::from(error_body(status))),
    };
    if status.is_success() && headers.contains_key(header::CONTENT_TYPE) {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    } else {
        json_headers(&mut headers);
    }
    AdminResponse::with_headers(status, body, headers)
}

pub(crate) fn method_not_allowed(allowed: &str) -> Result<AdminResponse, StatusCode> {
    let status = StatusCode::METHOD_NOT_ALLOWED;
    let mut headers = HeaderMap::new();
    headers.insert(
        header::ALLOW,
        HeaderValue::from_str(allowed).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
    );
    Ok(AdminResponse::with_headers(status, Body::from(error_body(status)), headers))
}

/// Replace only the wire body of an edge rejection. Preserve request IDs, CORS
/// and the transport's connection verdict, but never reuse the old framing.
pub(crate) fn write_error<B>(
    response: &mut http::Response<B>,
    status: StatusCode,
    head: bool,
    make_body: impl FnOnce(Bytes) -> B,
) {
    let upload_conflict = status == StatusCode::CONFLICT
        && response
            .extensions()
            .get::<rustfs_gateway::S3Error>()
            .and_then(rustfs_gateway::S3Error::code)
            .is_some_and(|code| code.as_str() == UPLOAD_STATE_CHANGED);
    *response.status_mut() = status;
    let headers = response.headers_mut();
    json_headers(headers);
    if status == StatusCode::UNAUTHORIZED {
        headers.insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("AWS4-HMAC-SHA256"));
    }
    headers.remove(header::CONTENT_ENCODING);
    headers.remove(header::TRANSFER_ENCODING);
    let body = if upload_conflict {
        upload_state_changed_body()
    } else {
        error_body(status)
    };
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(body.len()));
    *response.body_mut() = make_body(if head { Bytes::new() } else { body });
}

fn all_endpoints_local(pools: &crate::storage_api::cluster::EndpointServerPools) -> bool {
    !pools.0.is_empty()
        && pools.0.iter().all(|pool| {
            let endpoints = pool.endpoints.as_ref();
            !endpoints.is_empty() && endpoints.iter().all(|endpoint| endpoint.is_local)
        })
}

pub(super) fn valid_etag(etag: &str) -> bool {
    etag.strip_prefix('"')
        .and_then(|etag| etag.strip_suffix('"'))
        .is_some_and(|digest| digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit()))
}

pub(super) fn decommission_not_pool_leader() -> S3Error {
    let mut error = S3Error::new(S3ErrorCode::Custom("DecommissionNotPoolLeader".into()));
    error.set_status_code(StatusCode::CONFLICT);
    error
}

pub(super) fn etag_mismatch() -> S3Error {
    let mut error = S3Error::new(S3ErrorCode::Custom("EtagMismatch".into()));
    error.set_status_code(StatusCode::CONFLICT);
    error
}

pub(super) fn single_node_deployment(store: &ECStore) -> bool {
    store
        .instance_endpoint_snapshot()
        .is_some_and(|pools| all_endpoints_local(&pools))
}

pub(super) fn can_write_local_settings(store: &ECStore) -> bool {
    single_node_deployment(store) && supports_revisioned_writes(store)
}

fn is_conditional_kms_key_write(name: &str) -> bool {
    matches!(
        name,
        "UpdateKmsKey"
            | "AddKmsKeyTags"
            | "RemoveKmsKeyTags"
            | "EnableKmsKey"
            | "DisableKmsKey"
            | "ScheduleKmsKeyDeletion"
            | "CancelKmsKeyDeletion"
    )
}

pub(super) fn local_methods(disabled: &[String]) -> Vec<&'static str> {
    // Only the build-time method list is shared. Each request filters its own copy for the current deployment.
    static DEFAULT_METHODS: LazyLock<Vec<&'static str>> = LazyLock::new(|| compute_local_methods(&[]));
    if disabled.is_empty() {
        return DEFAULT_METHODS.to_vec();
    }
    compute_local_methods(disabled)
}

fn compute_local_methods(disabled: &[String]) -> Vec<&'static str> {
    let methods = [
        "GetApiCapabilities",
        "GetOperation",
        "CancelOperation",
        "ListOperations",
        "ListOperationResults",
        "CreateIamImport",
        "CreateUpload",
        "GetUpload",
        "DeleteUpload",
        "WriteUpload",
        "CreateIamExport",
        "GetArtifact",
        "DownloadArtifact",
        "GetBucketQuota",
        "UpdateBucketQuota",
        "ClearBucketQuota",
        "GetAccount",
        "GetAccountUsage",
        "GetAccountAdminStatus",
        "GetAccountMfa",
        "ChangeAccountPassword",
        "EnrollAccountMfa",
        "ActivateAccountMfa",
        "DisableAccountMfa",
        "RegenerateMfaRecoveryCodes",
        "BeginMfaChallenge",
        "CheckAccountPermissions",
        "ListUsers",
        "GetUser",
        "CreateUser",
        "SetUserAccess",
        "ResetUserSecret",
        "ResetUserMfa",
        "EnableUser",
        "DisableUser",
        "DeleteUser",
        "GetUserMfa",
        "ListServiceAccounts",
        "GetServiceAccount",
        "CreateServiceAccount",
        "IssueServiceAccount",
        "UpdateServiceAccount",
        "RotateServiceAccountSecret",
        "DeleteServiceAccount",
        "ListAccessKeys",
        "GetAccessKey",
        "SearchAccessKeys",
        "RevokeAccessKeySessions",
        "GetTemporaryAccount",
        "GetOidcRuntime",
        "ListIdentityProviders",
        "GetIdentityProvider",
        "CreateIdentityProvider",
        "UpdateIdentityProvider",
        "DeleteIdentityProvider",
        "ValidateIdentityProvider",
        "RevokeIdentityProviderTokens",
        "ListGroups",
        "CreateGroup",
        "DeleteGroup",
        "BatchReplacePolicyBindings",
        "BatchDeleteUsers",
        "BatchDeleteServiceAccounts",
        "BatchModifyGroupMembers",
        "AddGroupMembers",
        "RemoveGroupMembers",
        "EnableGroup",
        "DisableGroup",
        "GetGroup",
        "ListPolicies",
        "GetPolicy",
        "CreatePolicy",
        "UpdatePolicy",
        "DeletePolicy",
        "SearchPolicyBindings",
        "AttachPolicies",
        "DetachPolicies",
        "ReplacePolicyBindings",
        "GetConfiguration",
        "UpdateConfiguration",
        "GetConfigurationDirectives",
        "UpdateConfigurationDirectives",
        "RestoreConfigRevision",
        "PurgeConfigRevisions",
        "GetConfigSection",
        "UpdateConfigSection",
        "ResetConfigSection",
        "GetConfigSchema",
        "ListConfigRevisions",
        "GetStorageUnits",
        "UpdateStorageUnits",
        "GetServerLicense",
        "ImportServerLicense",
        "GetModuleSwitches",
        "UpdateModuleSwitches",
        "ListExtensions",
        "ListExtensionInstances",
        "ListPlugins",
        "ListPluginInstances",
        "GetPluginInstance",
        "CreatePluginInstance",
        "UpdatePluginInstance",
        "DeletePluginInstance",
        "ListAuditTargets",
        "ListNotificationTargets",
        "CreateAuditTarget",
        "UpdateAuditTarget",
        "DeleteAuditTarget",
        "CreateNotificationTarget",
        "UpdateNotificationTarget",
        "DeleteNotificationTarget",
        "ListTargetSubscriptions",
        "GetKvOverview",
        "VerifyKvEntryRead",
        "GetBucketQuotaStats",
        "GetRuntimeCapabilities",
        "GetReleaseInfo",
        "GetCluster",
        "ListPools",
        "GetPool",
        "GetPoolMaintenance",
        "ListDecommissions",
        "CheckPoolConfig",
        "EnterPoolMaintenance",
        "ExitPoolMaintenance",
        "PreflightPoolReload",
        "ReloadPools",
        "RestartNode",
        "StopNode",
        "FreezeNode",
        "UnfreezeNode",
        "FlushObjectDataCache",
        "ResetScannerCycle",
        "ResetScannerUsage",
        "CreateDecommission",
        "CancelDecommission",
        "ClearDecommission",
        "StartRebalance",
        "CreateSpeedTest",
        "CreateDiagnosticReport",
        "CreateHealJob",
        "GetHealJob",
        "CancelHealJob",
        "ListHealResponsibilities",
        "ListNodeHealResponsibilities",
        "GetNodeHealResponsibility",
        "RefreshHealResponsibility",
        "RecheckHealResponsibility",
        "AcceptHealUnverifiedRisk",
        "RefreshNodeHealResponsibility",
        "RecheckNodeHealResponsibility",
        "AcceptNodeHealUnverifiedRisk",
        "GetTopLocks",
        "ListLocks",
        "ForceUnlock",
        "ListDeleteResidues",
        "GetDeleteResidue",
        "DiscardDeleteResidue",
        "InspectDeleteResidue",
        "ListLogEntries",
        "ListTraceEntries",
        "ListMetricSamples",
        "GetRebalance",
        "GetKms",
        "ConfigureKms",
        "ReconfigureKms",
        "StartKms",
        "StopKms",
        "ReloadKms",
        "ClearKmsCache",
        "GetKmsStatus",
        "GetKmsConfig",
        "UpdateKmsConfig",
        "ListKmsKeys",
        "GetKmsKey",
        "CreateKmsKey",
        "UpdateKmsKey",
        "AddKmsKeyTags",
        "RemoveKmsKeyTags",
        "EnableKmsKey",
        "DisableKmsKey",
        "ScheduleKmsKeyDeletion",
        "CancelKmsKeyDeletion",
        "RotateKmsKey",
        "DestroyKmsKey",
        "GenerateDataKey",
        "GetKmsLocalBackupStatus",
        "CreateKmsLocalBackup",
        "ValidateKmsLocalRestore",
        "CreateKmsLocalRestore",
        "AbortKmsLocalRestore",
        "CreateKmsBackup",
        "ValidateKmsRestore",
        "CreateKmsRestore",
        "AbortKmsRestore",
        "GetKmsBackupStatus",
        "CreatePluginDelegation",
        "GetPluginDelegation",
        "RevokePluginDelegation",
        "IssuePluginAttempt",
        "CreatePluginRun",
        "GetPluginRun",
        "ListPluginRuns",
        "ListPluginRunEvents",
        "CancelPluginRun",
        "ReplayPluginRun",
        "GetGatewayKeyInventory",
        "CreateInspectionArchive",
        "GetTlsCertificate",
        "PublishTlsCertificate",
        "GetKmsRekeyStatus",
        "RekeyKms",
        "GetStorage",
        "GetClusterSnapshot",
        "GetDataUsage",
        "GetHealthReport",
        "GetBackgroundHeal",
        "GetHealSummary",
        "GetReplacementRecovery",
        "GetObjectDataCache",
        "GetProfilingStatus",
        "CreateProfile",
        "StopProfile",
        "GetTlsDiagnostics",
        "GetScanner",
        "GetScannerProgress",
        "GetScannerConfig",
        "UpdateScannerConfig",
        "GetExpiryStatus",
        "GetUsageRecoveryIntent",
        "GetSiteReplication",
        "GetSiteReplicationStatus",
        "GetSiteResync",
        "ListBucketSummaries",
        "ProvisionBucket",
        "ResumeBucketProvisioning",
        "DeleteBucket",
        "ListObjectEntries",
        "GetBucketSettings",
        "UpdateBucketSettings",
        "ClearBucketSetting",
        "GetBucketNotifications",
        "GetBucketReplication",
        "GetBucketMigration",
        "GetBucketMigrationStatus",
        "GetBucketBackfill",
        "CancelBucketBackfill",
        "ListReplicationTargets",
        "DeleteReplicationTarget",
        "RemoveBucketReplicationRule",
        "SaveBucketReplicationRule",
        "SaveBucketNotificationRule",
        "RemoveBucketNotificationRule",
        "GetBucketLifecycle",
        "SaveBucketLifecycleRule",
        "RemoveBucketLifecycleRule",
        "ListTiers",
        "GetTierDeletionCheck",
        "SearchObjectVersions",
        "InspectObject",
        "ModifyObjectTags",
        "CreateObjectZipDownload",
        "CreateObjectDeletion",
        "CreateObjectTransfer",
        "UpdateBucketMigration",
        "ResetBucketMigration",
        "StartBucketBackfill",
        "GetBucketDurability",
        "UpdateBucketDurability",
        "ResetBucketDurability",
        "GetBucketEtagConfig",
        "UpdateBucketEtagConfig",
        "ResetBucketEtagConfig",
        "GetHourlyLifecycle",
        "UpdateHourlyLifecycle",
        "GetBucketUsage",
        "GetIntegrityReadiness",
        "GetBucketIntegrityInventory",
        "GetIntegrityJob",
        "GetSiteAdminEndpoint",
        "RegisterSiteAdminEndpoint",
        "GetSiteReplicationMetadata",
        "GetSiteRepairStatus",
        "GetSiteRemovalCapabilities",
        "CheckBucketQuota",
        "MigrateQuotaProtocol",
        "CreateIntegrityJob",
        "CreateIntegrityJobFromManifest",
        "PauseIntegrityJob",
        "ResumeIntegrityJob",
        "CancelIntegrityJob",
        "GetTierStats",
        "VerifyTier",
        "GetLatestTierMutation",
        "GetTierMutation",
        "ListBatchJobs",
        "GetBatchJob",
        "GetBatchJobStatus",
        "CreateBatchJob",
        "CancelBatchJob",
        "GetTransitionJob",
        "GetTransitionTransaction",
        "GetTransitionState",
        "ListRecoveryRecords",
        "GetRecoveryRecord",
        "GetReplicationMetrics",
        "ListReplicationFailures",
        "GetLegacyReplicaMetadata",
        "TestSiteNetwork",
        "RecoverOrphanedBucket",
        "CreateBucketMetadataExport",
        "CreateBucketMetadataImport",
        "CreateReplicationDiff",
        "RepairReplicaMetadata",
        "RepairReplicaTags",
        "RepairLegacyReplicaMetadata",
        "CreateSiteResync",
        "CancelSiteResync",
        "UpdateSiteReplication",
        "EditSiteReplicationState",
        "CreateReplicationTarget",
        "UpdateReplicationTarget",
        "RotateSiteServiceAccount",
        "UpdateReplicationSite",
        "CreateTier",
        "UpdateTier",
        "DeleteTier",
        "ClearTiers",
        "RetryTierCleanup",
        "CancelTierMutation",
        "ExportRecoveryRecord",
        "CreateTransitionJob",
        "CancelTransitionJob",
        "ReconcileTransitionTransaction",
        "ReconcileTransitionState",
        "AbandonRemoteCleanup",
        "RetryTransitionRecovery",
        "AddReplicationSites",
        "RemoveReplicationSites",
        "RepairSiteReplication",
        "CheckVectorKeys",
        "QueryVectorsByKey",
    ];
    let supports_section = ["GetCluster", "GetStorage", "GetDataUsage"]
        .iter()
        .any(|name| !disabled.iter().any(|disabled| disabled == name));
    methods
        .into_iter()
        .filter(|name| !matches!(*name, "GetKvOverview" | "VerifyKvEntryRead") || cfg!(feature = "bucket-engines"))
        .filter(|name| *name != "GetClusterSnapshot" || supports_section)
        .filter(|name| {
            !matches!(
                *name,
                "SaveBucketReplicationRule"
                    | "FlushObjectDataCache"
                    | "ResetScannerCycle"
                    | "ResetScannerUsage"
                    | "ReloadPools"
                    | "StartRebalance"
                    | "CreateSpeedTest"
                    | "CreateDiagnosticReport"
                    | "CreateIamImport"
                    | "CreateIamExport"
                    | "BatchReplacePolicyBindings"
                    | "BatchDeleteUsers"
                    | "BatchDeleteServiceAccounts"
                    | "BatchModifyGroupMembers"
                    | "ProvisionBucket"
                    | "CreateObjectDeletion"
                    | "CreateObjectTransfer"
                    | "StartBucketBackfill"
                    | "MigrateQuotaProtocol"
                    | "TestSiteNetwork"
                    | "CreateBucketMetadataExport"
                    | "CreateBucketMetadataImport"
                    | "CreateReplicationDiff"
                    | "RepairLegacyReplicaMetadata"
                    | "RotateSiteServiceAccount"
                    | "DeleteTier"
                    | "ClearTiers"
                    | "RetryTierCleanup"
                    | "ExportRecoveryRecord"
                    | "ReconcileTransitionTransaction"
                    | "ReconcileTransitionState"
                    | "RetryTransitionRecovery"
                    | "AddReplicationSites"
                    | "RemoveReplicationSites"
                    | "RepairSiteReplication"
                    | "ResumeBucketProvisioning"
                    | "RotateKmsKey"
                    | "ReloadKms"
                    | "RekeyKms"
            ) || !disabled.iter().any(|disabled| disabled == "GetOperation")
        })
        .filter(|name| !super::kms_backup::v5::dependency_disabled(name, disabled))
        .filter(|name| *name != "CreateInspectionArchive" || !super::inspect_archive::v5::dependency_disabled(disabled))
        .filter(|name| *name != "PublishTlsCertificate" || !tls_publication::dependency_disabled(disabled))
        .filter(|name| {
            *name != "RekeyKms"
                || !disabled
                    .iter()
                    .any(|method| matches!(method.as_str(), "CancelOperation" | "GetKmsRekeyStatus"))
        })
        .filter(|name| !matches!(*name, "StopKms" | "ReloadKms") || !disabled.iter().any(|method| method == "GetKms"))
        .filter(|name| {
            !matches!(
                *name,
                "CreateObjectDeletion" | "BatchReplacePolicyBindings" | "BatchDeleteUsers" | "BatchDeleteServiceAccounts"
            ) || !disabled
                .iter()
                .any(|disabled| matches!(disabled.as_str(), "ListOperationResults" | "CancelOperation"))
        })
        .filter(|name| {
            !matches!(*name, "RestartNode" | "StopNode") || (cfg!(unix) && !disabled.iter().any(|method| method == "GetCluster"))
        })
        .filter(|name| !matches!(*name, "FreezeNode" | "UnfreezeNode") || !disabled.iter().any(|method| method == "GetCluster"))
        .filter(|name| *name != "FreezeNode" || !disabled.iter().any(|method| method == "UnfreezeNode"))
        .filter(|name| {
            !matches!(*name, "ResetScannerCycle" | "ResetScannerUsage") || !disabled.iter().any(|method| method == "GetScanner")
        })
        .filter(|name| {
            *name != "ReloadPools"
                || !disabled
                    .iter()
                    .any(|method| matches!(method.as_str(), "PreflightPoolReload" | "ListPools" | "GetPoolMaintenance"))
        })
        .filter(|name| {
            !matches!(*name, "CreateDecommission" | "CancelDecommission" | "ClearDecommission")
                || !disabled
                    .iter()
                    .any(|method| matches!(method.as_str(), "ListPools" | "ListDecommissions"))
        })
        .filter(|name| {
            *name != "StartRebalance"
                || !disabled
                    .iter()
                    .any(|method| matches!(method.as_str(), "GetRebalance" | "CancelOperation"))
        })
        .filter(|name| {
            *name != "CreateDiagnosticReport"
                || !disabled
                    .iter()
                    .any(|method| matches!(method.as_str(), "GetArtifact" | "DownloadArtifact"))
        })
        .filter(|name| {
            !matches!(*name, "CreateProfile" | "StopProfile")
                || !disabled
                    .iter()
                    .any(|method| matches!(method.as_str(), "GetOperation" | "GetArtifact" | "DownloadArtifact"))
        })
        .filter(|name| {
            *name != "CreateProfile"
                || !disabled
                    .iter()
                    .any(|method| matches!(method.as_str(), "GetProfilingStatus" | "StopProfile"))
        })
        .filter(|name| *name != "CreateHealJob" || !disabled.iter().any(|method| method == "GetHealJob"))
        .filter(|name| {
            *name != "UpdateConfigurationDirectives" || !disabled.iter().any(|method| method == "GetConfigurationDirectives")
        })
        .filter(|name| *name != "CreateIntegrityJobFromManifest" || !disabled.iter().any(|method| method == "GetIntegrityJob"))
        .filter(|name| *name != "RegisterSiteAdminEndpoint" || !disabled.iter().any(|method| method == "GetSiteAdminEndpoint"))
        .filter(|name| {
            !matches!(*name, "ConfigureKms" | "ReconfigureKms" | "UpdateKmsConfig")
                || !disabled.iter().any(|method| method == "GetKmsConfig")
        })
        .filter(|name| {
            !(is_conditional_kms_key_write(name) || matches!(*name, "RotateKmsKey" | "DestroyKmsKey"))
                || !disabled.iter().any(|method| method == "GetKmsKey")
        })
        .filter(|name| {
            !matches!(*name, "UpdatePluginInstance" | "DeletePluginInstance")
                || !disabled.iter().any(|method| method == "GetPluginInstance")
        })
        .filter(|name| {
            !matches!(*name, "UpdateAuditTarget" | "DeleteAuditTarget")
                || !disabled.iter().any(|method| method == "ListAuditTargets")
        })
        .filter(|name| {
            !matches!(*name, "UpdateNotificationTarget" | "DeleteNotificationTarget")
                || !disabled.iter().any(|method| method == "ListNotificationTargets")
        })
        .filter(|name| !matches!(*name, "CreateTier" | "UpdateTier") || !disabled.iter().any(|method| method == "ListTiers"))
        .filter(|name| {
            !matches!(*name, "CreateTransitionJob" | "CancelTransitionJob")
                || !disabled.iter().any(|method| method == "GetTransitionJob")
        })
        .filter(|name| !configuration::dependency_disabled(name, disabled))
        .filter(|name| {
            !matches!(*name, "UpdateConfigSection" | "ResetConfigSection")
                || !disabled
                    .iter()
                    .any(|method| matches!(method.as_str(), "GetConfigSection" | "GetConfigSchema"))
        })
        .filter(|name| *name != "UpdateStorageUnits" || !disabled.iter().any(|method| method == "GetStorageUnits"))
        .filter(|name| *name != "UpdateModuleSwitches" || !disabled.iter().any(|method| method == "GetModuleSwitches"))
        .filter(|name| {
            !matches!(*name, "UpdateServiceAccount" | "RotateServiceAccountSecret" | "DeleteServiceAccount")
                || !disabled.iter().any(|method| method == "GetServiceAccount")
        })
        .filter(|name| {
            !matches!(
                *name,
                "UpdateIdentityProvider" | "DeleteIdentityProvider" | "RevokeIdentityProviderTokens"
            ) || !disabled.iter().any(|method| method == "GetIdentityProvider")
        })
        .filter(|name| match *name {
            "CreateIamImport" => !disabled.iter().any(|method| {
                matches!(
                    method.as_str(),
                    "CreateUpload" | "WriteUpload" | "GetUpload" | "ListOperationResults" | "ListOperations"
                )
            }),
            "BatchDeleteUsers" => !disabled
                .iter()
                .any(|method| matches!(method.as_str(), "ListUsers" | "ListOperations")),
            "BatchDeleteServiceAccounts" => !disabled
                .iter()
                .any(|method| matches!(method.as_str(), "ListServiceAccounts" | "ListOperations")),
            "BatchReplacePolicyBindings" => !disabled
                .iter()
                .any(|method| matches!(method.as_str(), "SearchPolicyBindings" | "ListOperations")),
            _ => true,
        })
        .filter(|name| *name != "SetUserAccess" || !disabled.iter().any(|method| method == "GetUser"))
        .filter(|name| *name != "ResetUserMfa" || !disabled.iter().any(|method| method == "GetUserMfa"))
        .filter(|name| *name != "ForceUnlock" || !disabled.iter().any(|method| method == "ListLocks"))
        .filter(|name| {
            let required = match *name {
                "RefreshHealResponsibility" | "RecheckHealResponsibility" | "AcceptHealUnverifiedRisk" => {
                    "ListHealResponsibilities"
                }
                "RefreshNodeHealResponsibility" | "RecheckNodeHealResponsibility" | "AcceptNodeHealUnverifiedRisk" => {
                    "GetNodeHealResponsibility"
                }
                _ => return true,
            };
            !disabled.iter().any(|method| method == required)
        })
        .filter(|name| {
            !matches!(*name, "EnterPoolMaintenance" | "PreflightPoolReload")
                || !disabled.iter().any(|method| method == "ListPools")
        })
        .filter(|name| {
            *name != "EnterPoolMaintenance"
                || !disabled
                    .iter()
                    .any(|method| matches!(method.as_str(), "GetPoolMaintenance" | "ExitPoolMaintenance"))
        })
        .filter(|name| match *name {
            "CreateBatchJob" => !disabled
                .iter()
                .any(|m| matches!(m.as_str(), "GetBatchJob" | "GetBatchJobStatus" | "CancelBatchJob")),
            "CancelBatchJob" => !disabled.iter().any(|m| m == "GetBatchJob"),
            _ => true,
        })
        .filter(|name| *name != "ProvisionBucket" || !disabled.iter().any(|disabled| disabled == "ResumeBucketProvisioning"))
        .filter(|name| !disabled.iter().any(|disabled| disabled == name))
        .collect()
}

/// Methods enabled for use across management nodes of a single cluster.
pub(crate) fn cluster_methods(disabled: &[String]) -> Vec<&'static str> {
    local_methods(disabled)
        .into_iter()
        .filter(|method| {
            matches!(
                *method,
                "GetApiCapabilities"
                    | "GetBucketSettings"
                    | "GetBucketLifecycle"
                    | "ListNotificationTargets"
                    | "ListReplicationTargets"
                    | "GetBucketNotifications"
                    | "GetBucketQuota"
                    | "UpdateBucketSettings"
                    | "ClearBucketSetting"
                    | "RemoveBucketLifecycleRule"
                    | "SaveBucketLifecycleRule"
                    | "RemoveBucketNotificationRule"
                    | "SaveBucketNotificationRule"
                    | "DeleteBucket"
                    | "UpdateBucketQuota"
                    | "ClearBucketQuota"
                    | "RemoveBucketReplicationRule"
                    | "DeleteReplicationTarget"
                    | "GetKvOverview"
                    | "VerifyKvEntryRead"
                    | "BeginMfaChallenge"
                    | "GetKms"
                    | "ReloadKms"
                    | "GetAccount"
                    | "GetAccountAdminStatus"
                    | "CheckAccountPermissions"
                    | "ListPools"
                    | "GetPool"
                    | "ListDecommissions"
                    | "CreateDecommission"
                    | "CancelDecommission"
                    | "ClearDecommission"
                    | "ListAccessKeys"
                    | "GetAccessKey"
                    | "SearchAccessKeys"
                    | "RevokeAccessKeySessions"
                    | "ListUsers"
                    | "GetUser"
                    | "ListPolicies"
                    | "GetPolicy"
                    | "GetGroup"
                    | "ListServiceAccounts"
                    | "CreatePolicy"
                    | "UpdatePolicy"
                    | "DeletePolicy"
                    | "SearchPolicyBindings"
                    | "AttachPolicies"
                    | "DetachPolicies"
                    | "ReplacePolicyBindings"
                    | "CreateUser"
                    | "ResetUserSecret"
                    | "SetUserAccess"
                    | "EnableUser"
                    | "DisableUser"
                    | "DeleteUser"
                    | "GetPoolMaintenance"
                    | "ListTiers"
                    | "CreateTier"
                    | "UpdateTier"
                    | "GetTransitionJob"
                    | "CreateTransitionJob"
                    | "CancelTransitionJob"
                    | "CheckPoolConfig"
                    | "EnterPoolMaintenance"
                    | "ExitPoolMaintenance"
                    | "PreflightPoolReload"
                    | "GetCluster"
                    | "GetStorage"
                    | "GetServerLicense"
                    | "ImportServerLicense"
                    | "ReloadPools"
                    | "RestartNode"
                    | "StopNode"
                    | "FreezeNode"
                    | "UnfreezeNode"
                    | "FlushObjectDataCache"
                    | "ResetScannerCycle"
                    | "ResetScannerUsage"
                    | "GetRebalance"
                    | "StartRebalance"
                    | "CancelOperation"
                    | "CreateSpeedTest"
                    | "CreateDiagnosticReport"
                    | "GetArtifact"
                    | "DownloadArtifact"
                    | "CreateHealJob"
                    | "GetHealJob"
                    | "CancelHealJob"
                    | "ListHealResponsibilities"
                    | "ListNodeHealResponsibilities"
                    | "GetNodeHealResponsibility"
                    | "RefreshHealResponsibility"
                    | "RecheckHealResponsibility"
                    | "AcceptHealUnverifiedRisk"
                    | "RefreshNodeHealResponsibility"
                    | "RecheckNodeHealResponsibility"
                    | "AcceptNodeHealUnverifiedRisk"
                    | "ListDeleteResidues"
                    | "InspectDeleteResidue"
                    | "GetConfigurationDirectives"
                    | "GetDeleteResidue"
                    | "DiscardDeleteResidue"
                    | "ListLogEntries"
                    | "ListTraceEntries"
                    | "ListMetricSamples"
                    | "GetBackgroundHeal"
                    | "GetTopLocks"
                    | "GetHealSummary"
                    | "GetReplacementRecovery"
                    | "GetConfigSection"
                    | "GetConfigSchema"
                    | "ListConfigRevisions"
                    | "GetObjectDataCache"
                    | "GetProfilingStatus"
                    | "GetTlsDiagnostics"
                    | "GetScanner"
                    | "GetScannerProgress"
                    | "GetScannerConfig"
                    | "UpdateScannerConfig"
                    | "GetExpiryStatus"
                    | "GetUsageRecoveryIntent"
                    | "GetBucketReplication"
                    | "CreateReplicationTarget"
                    | "UpdateReplicationTarget"
                    | "GetOperation"
                    | "GetSiteReplication"
                    | "GetSiteReplicationStatus"
                    | "GetSiteAdminEndpoint"
                    | "RegisterSiteAdminEndpoint"
                    | "GetSiteRemovalCapabilities"
                    | "GetSiteResync"
                    | "ListBucketSummaries"
                    | "AddReplicationSites"
                    | "RemoveReplicationSites"
                    | "UpdateSiteReplication"
                    | "UpdateReplicationSite"
                    | "RotateSiteServiceAccount"
                    | "CreateSiteResync"
                    | "CancelSiteResync"
                    | "ListOperations"
                    | "ListOperationResults"
                    | "ProvisionBucket"
                    | "ResumeBucketProvisioning"
                    | "SaveBucketReplicationRule"
            )
        })
        .filter(|method| match *method {
            "UpdateSiteReplication" | "UpdateReplicationSite" | "RotateSiteServiceAccount" => !disabled
                .iter()
                .any(|name| matches!(name.as_str(), "GetSiteReplication" | "GetSiteAdminEndpoint")),
            "AddReplicationSites" | "RemoveReplicationSites" => !disabled.iter().any(|name| {
                matches!(name.as_str(), "GetSiteReplication" | "GetSiteAdminEndpoint")
                    || (*method == "RemoveReplicationSites" && name == "GetSiteRemovalCapabilities")
            }),
            "CreateSiteResync" | "CancelSiteResync" => !disabled
                .iter()
                .any(|name| matches!(name.as_str(), "GetSiteReplication" | "GetSiteResync")),
            "CreatePolicy" | "UpdatePolicy" | "DeletePolicy" => !disabled.iter().any(|name| name == "GetPolicy"),
            "AttachPolicies" | "DetachPolicies" | "ReplacePolicyBindings" => !disabled
                .iter()
                .any(|name| matches!(name.as_str(), "GetUser" | "GetPolicy" | "SearchPolicyBindings")),
            "CreateUser" | "ResetUserSecret" | "EnableUser" | "DisableUser" | "DeleteUser" => {
                !disabled.iter().any(|name| name == "GetUser")
            }
            "SetUserAccess" => !disabled.iter().any(|name| matches!(name.as_str(), "GetGroup" | "GetPolicy")),
            _ => true,
        })
        .collect()
}

pub(crate) fn peer_capabilities(methods: &[&str]) -> AdminV5PeerCapabilities {
    AdminV5PeerCapabilities {
        contract_revision: PEER_CONTRACT_REVISION.clone(),
        methods: methods.iter().map(|method| (*method).to_owned()).collect(),
    }
}

// Only the inter-node probe carries these capabilities. Old members must
// not mistake support for the local v5 methods for a distributed writer.
const OBJECT_WRITES: [&str; 7] = [
    "CreateObjectUpload",
    "CreateEmptyObject",
    "RestoreObjectVersion",
    "UpdateObjectProtection",
    "ModifyObjectTags",
    "CreateObjectDeletion",
    "CreateObjectTransfer",
];

fn object_write_enabled(method: &str, disabled: &[String]) -> bool {
    OBJECT_WRITES.contains(&method)
        && !disabled.iter().any(|off| {
            off == method
                || matches!(
                    (method, off.as_str()),
                    ("CreateObjectTransfer" | "CreateObjectDeletion", "GetOperation")
                        | ("CreateObjectDeletion", "ListOperationResults" | "CancelOperation")
                        | ("CreateObjectUpload", "WriteObjectUploadPart" | "CompleteObjectUpload" | "ListOperations")
                )
        })
}

fn object_method_enabled(name: &str, disabled: &[String]) -> bool {
    if OBJECT_WRITES.contains(&name) {
        return object_write_enabled(name, disabled);
    }
    !disabled.iter().any(|method| method == name)
}

pub(crate) fn management_peer_capabilities(methods: &[&str], disabled: &[String]) -> AdminV5PeerCapabilities {
    let mut caps = peer_capabilities(methods);
    caps.methods.extend(
        super::object_api::methods()
            .filter(|name| object_method_enabled(name, disabled))
            .map(|name| format!("distributed-v2/{name}")),
    );
    caps
}

const OBJECT_FEATURE: &str = "OBJECT_MANAGEMENT_V2";

fn object_features(disabled: &[String], remote: Option<&[AdminV5PeerCapabilities]>, can_write: bool) -> Vec<String> {
    let enabled: Vec<_> = super::object_api::methods()
        .filter(|name| object_method_enabled(name, disabled))
        .filter(|name| can_write || !OBJECT_WRITES.contains(name))
        .filter(|name| {
            // A returning legacy peer must not prevent the current listener
            // from checking an existing grant, polling or cancelling by ID.
            matches!(*name, "ReadObjectDownload" | "GetObjectUpload" | "DeleteObjectUpload")
                || remote.is_none_or(|peers| all_object_peers_support(peers, name))
        })
        .collect();
    if enabled.len() == super::object_api::methods().len() {
        return vec![OBJECT_FEATURE.to_owned()];
    }
    enabled.into_iter().map(|name| format!("{OBJECT_FEATURE}/{name}")).collect()
}

// A failed peer probe cannot advertise general operation history. The local
// listener can still resolve the caller's own upload IDs under the same ACL.
fn local_upload_history(disabled: &[String], methods: &[&str]) -> bool {
    !methods.contains(&"ListOperations")
        && !disabled
            .iter()
            .any(|name| matches!(name.as_str(), "ListOperations" | "GetObjectUpload"))
}

pub(super) async fn object_writes_available(req: &AdminRequest, store: &ECStore, method: &str) -> bool {
    if !object_write_enabled(method, req.disabled_v5_methods.as_deref().unwrap_or_default()) || !supports_revisioned_writes(store)
    {
        return false;
    }
    let Some(endpoints) = store.instance_endpoint_snapshot() else { return false };
    if all_endpoints_local(&endpoints) {
        return true;
    }
    let context = app_context_from_envelope(req.envelope());
    let Some(notification) = current_notification_system_for_context(context.as_deref()) else {
        return false;
    };
    let Some(peers) = notification.admin_v5_peer_capabilities(&endpoints).await else { return false };
    store
        .instance_endpoint_snapshot()
        .is_some_and(|now| Arc::ptr_eq(&now, &endpoints))
        && all_object_peers_support(&peers, method)
}

fn all_object_peers_support(peers: &[AdminV5PeerCapabilities], method: &str) -> bool {
    let entry = format!("distributed-v2/{method}");
    !peers.is_empty()
        && peers
            .iter()
            .all(|peer| peer.contract_revision == *PEER_CONTRACT_REVISION && peer.methods.contains(&entry))
}

fn intersect_peer_methods(mut methods: Vec<&'static str>, peers: &[AdminV5PeerCapabilities]) -> Vec<&'static str> {
    if peers.is_empty() || peers.iter().any(|peer| peer.contract_revision != *PEER_CONTRACT_REVISION) {
        return Vec::new();
    }
    methods.retain(|method| {
        peers
            .iter()
            .all(|peer| peer.methods.iter().any(|enabled| enabled.as_str() == *method))
    });
    methods
}

fn local_pool_methods(disabled: &[String], pools: usize) -> Vec<&'static str> {
    filter_pool_count(local_methods(disabled), pools)
}

fn filter_pool_count(mut methods: Vec<&'static str>, pools: usize) -> Vec<&'static str> {
    if pools < 2 {
        methods.retain(|method| !matches!(*method, "CreateDecommission" | "CancelDecommission" | "ClearDecommission"));
    }
    methods
}

fn retain_available_batch_jobs(methods: &mut Vec<&'static str>, store: &ECStore) {
    if store.id.is_nil()
        || crate::admin::runtime_sources::current_replication_pool_handle().is_none()
        || !store
            .weak_instance_ctx()
            .upgrade()
            .is_some_and(|ctx| !ctx.lock_manager().is_disabled())
    {
        methods.retain(|name| {
            !matches!(
                *name,
                "ListBatchJobs" | "GetBatchJob" | "GetBatchJobStatus" | "CreateBatchJob" | "CancelBatchJob"
            )
        });
    }
}

pub(super) async fn deployment_methods(req: &AdminRequest, store: &ECStore) -> Vec<&'static str> {
    deployment_offer(req, store, None).await
}

// Keep the legacy method list and the management-only features on the same
// topology snapshot and probe. Never advertise a V2 method as a V5 route.
async fn deployment_offer(req: &AdminRequest, store: &ECStore, objects: Option<&mut Vec<String>>) -> Vec<&'static str> {
    let Some(endpoints) = store.instance_endpoint_snapshot() else {
        return Vec::new();
    };
    let disabled = req.disabled_v5_methods.as_deref().unwrap_or_default();
    if all_endpoints_local(&endpoints) {
        let mut methods = local_pool_methods(disabled, store.pools.len());
        retain_available_batch_jobs(&mut methods, store);
        if !profile_v5::supported(store) {
            methods.retain(|method| !matches!(*method, "CreateProfile" | "StopProfile"));
        }
        if !super::kms_v5::conditional_writes_available(req) {
            let transit = super::kms_v5::transit_deletion_available(req);
            methods.retain(|method| {
                !is_conditional_kms_key_write(method)
                    || (transit && matches!(*method, "ScheduleKmsKeyDeletion" | "CancelKmsKeyDeletion"))
            });
        }
        if !super::kms_v5::rotation_available(req) {
            methods.retain(|method| *method != "RotateKmsKey");
        }
        if !tls_publication::available(req, store) {
            methods.retain(|method| *method != "PublishTlsCertificate");
        }
        super::kms_backup::v5::retain_methods(req, &mut methods);
        super::kms_v5::retain_one_shot_methods(req, &mut methods);
        if !super::kms_v5::rekey_available(req) {
            methods.retain(|method| *method != "RekeyKms");
        }
        if !super::groups_v5::can_delete_group(store) {
            methods.retain(|method| *method != "DeleteGroup");
        }
        if !can_write_local_settings(store) {
            methods.retain(|method| {
                !matches!(
                    *method,
                    "AddReplicationSites"
                        | "RemoveReplicationSites"
                        | "UpdateSiteReplication"
                        | "UpdateReplicationSite"
                        | "RotateSiteServiceAccount"
                        | "CreateSiteResync"
                        | "CancelSiteResync"
                        | "UpdateStorageUnits"
                        | "ImportServerLicense"
                        | "CreateTransitionJob"
                        | "CancelTransitionJob"
                        | "GetConfiguration"
                        | "UpdateConfiguration"
                        | "UpdateConfigurationDirectives"
                        | "CreateInspectionArchive"
                        | "RestoreConfigRevision"
                        | "PurgeConfigRevisions"
                        | "UpdateConfigSection"
                        | "ResetConfigSection"
                        | "UpdateKmsKey"
                        | "AddKmsKeyTags"
                        | "RemoveKmsKeyTags"
                        | "EnableKmsKey"
                        | "DisableKmsKey"
                        | "ScheduleKmsKeyDeletion"
                        | "CancelKmsKeyDeletion"
                        | "RotateKmsKey"
                        | "RekeyKms"
                        | "DestroyKmsKey"
                        | "GenerateDataKey"
                        | "ConfigureKms"
                        | "ReconfigureKms"
                        | "StartKms"
                        | "StopKms"
                        | "ReloadKms"
                        | "ClearKmsCache"
                        | "UpdateModuleSwitches"
                        | "CreatePluginInstance"
                        | "UpdatePluginInstance"
                        | "CreateAuditTarget"
                        | "UpdateAuditTarget"
                        | "DeleteAuditTarget"
                        | "CreateNotificationTarget"
                        | "UpdateNotificationTarget"
                        | "DeleteNotificationTarget"
                        | "DeletePluginInstance"
                ) && !is_iam_write(method)
            });
        }
        if !super::diagnostics::locks_v5::supported(store).await {
            methods.retain(|method| !matches!(*method, "ListLocks" | "ForceUnlock"));
        }
        if let Some(features) = objects {
            *features = object_features(disabled, None, supports_revisioned_writes(store));
        }
        return methods;
    }

    let context = app_context_from_envelope(req.envelope());
    let Some(notification) = current_notification_system_for_context(context.as_deref()) else {
        return Vec::new();
    };
    let Some(peers) = notification.admin_v5_peer_capabilities(&endpoints).await else {
        return Vec::new();
    };
    if !store
        .instance_endpoint_snapshot()
        .is_some_and(|current| Arc::ptr_eq(&current, &endpoints))
    {
        return Vec::new();
    }
    if let Some(features) = objects {
        *features = object_features(disabled, Some(&peers), supports_revisioned_writes(store));
    }
    let mut methods = filter_pool_count(intersect_peer_methods(cluster_methods(disabled), &peers), store.pools.len());
    if !supports_revisioned_writes(store) {
        methods.retain(|method| {
            !is_iam_write(method)
                && !matches!(
                    *method,
                    "AddReplicationSites"
                        | "RemoveReplicationSites"
                        | "UpdateSiteReplication"
                        | "UpdateReplicationSite"
                        | "RotateSiteServiceAccount"
                        | "CreateSiteResync"
                        | "CancelSiteResync"
                        | "CreateDecommission"
                        | "CancelDecommission"
                        | "ClearDecommission"
                        | "CreateTier"
                        | "UpdateTier"
                        | "CreateTransitionJob"
                        | "CancelTransitionJob"
                        | "ReloadKms"
                        | "UpdateBucketSettings"
                        | "ClearBucketSetting"
                        | "RemoveBucketLifecycleRule"
                        | "SaveBucketLifecycleRule"
                        | "RemoveBucketNotificationRule"
                        | "SaveBucketNotificationRule"
                        | "DeleteBucket"
                        | "UpdateBucketQuota"
                        | "ClearBucketQuota"
                        | "RemoveBucketReplicationRule"
                        | "DeleteReplicationTarget"
                        | "ImportServerLicense"
                )
        });
    }
    methods
}

#[cfg(test)]
fn render_capabilities(enabled: Vec<&str>, single_node: bool, strict_paths: bool) -> Value {
    render_deployment_capabilities(enabled, single_node, strict_paths, true, true)
}

fn render_deployment_capabilities(
    enabled: Vec<&str>,
    single_node: bool,
    strict_paths: bool,
    inactive_site: bool,
    local_bucket_auth: bool,
) -> Value {
    let mut views = Vec::new();
    if enabled.contains(&"GetBucketQuota") {
        views.push(json!({"method": "GetBucketQuota", "views": ["FULL", "CONFIG"]}));
    }
    if enabled.contains(&"GetAccount") {
        views.push(json!({"method": "GetAccount", "views": ["BASIC", "SESSION"]}));
    }
    if enabled.contains(&"GetUser") {
        views.push(json!({"method": "GetUser", "views": ["BASIC", "DETAIL", "ACCESS"]}));
    }
    if enabled.contains(&"GetServiceAccount") {
        views.push(json!({"method": "GetServiceAccount", "views": ["BASIC", "WITH_PARENT_POLICY"]}));
    }
    if enabled.contains(&"ListNotificationTargets") {
        views.push(json!({"method": "ListNotificationTargets", "views": ["FULL", "ARN", "ONLINE"]}));
    }
    if enabled.contains(&"GetHealJob") {
        views.push(json!({"method": "GetHealJob", "views": ["AUTOMATIC", "REPAIR", "EXECUTION"]}));
    }
    for method in ["GetReplacementRecovery", "GetObjectDataCache"] {
        if enabled.contains(&method) {
            views.push(json!({"method": method, "views": ["BASIC", "DETAIL"]}));
        }
    }
    if enabled.contains(&"GetKmsRekeyStatus") {
        views.push(json!({"method": "GetKmsRekeyStatus", "views": ["BASIC", "FULL"]}));
    }
    if enabled.contains(&"GetBucketMigrationStatus") {
        views.push(json!({"method": "GetBucketMigrationStatus", "views": ["BASIC", "MANAGEMENT"]}));
    }
    if enabled.contains(&"ListTiers") {
        views.push(json!({"method": "ListTiers", "views": ["BASIC", "WITH_STATS"]}));
    }
    if enabled.contains(&"ListPools") {
        let mut supported = vec!["BASIC", "OPERATIONS"];
        if enabled.contains(&"ListDecommissions") && enabled.contains(&"GetRebalance") {
            supported.push("DETAIL");
        }
        views.push(json!({"method": "ListPools", "views": supported}));
    }
    for method in ["ListDecommissions", "GetRebalance"] {
        if enabled.contains(&method) && enabled.contains(&"GetRebalance") {
            views.push(json!({"method": method, "views": ["BASIC", "DETAIL"]}));
        }
    }
    if enabled.contains(&"GetBucketUsage") {
        views.push(json!({"method": "GetBucketUsage", "views": ["BASIC", "DETAIL"]}));
    }
    if enabled.contains(&"GetAccountUsage") {
        views.push(json!({"method": "GetAccountUsage", "views": ["SNAPSHOT", "snapshot", "DETAIL"]}));
    }
    if enabled.contains(&"GetSiteReplication") {
        views.push(json!({"method": "GetSiteReplication", "views": ["BASIC", "HEALTH"]}));
    }
    if enabled.contains(&"ListBucketSummaries") {
        views.push(json!({"method": "ListBucketSummaries", "views": ["BASIC", "FULL", "CATALOG"]}));
    }
    for method in [
        "GetCluster",
        "GetStorage",
        "GetHealthReport",
        "GetScanner",
        "GetExpiryStatus",
        "ListMetricSamples",
        "GetPoolMaintenance",
        "GetDataUsage",
        "GetReplicationMetrics",
        "GetIntegrityReadiness",
        "GetBucketIntegrityInventory",
        "GetIntegrityJob",
        "GetLatestTierMutation",
        "GetTierMutation",
        "GetTransitionJob",
        "ListDeleteResidues",
        "DiscardDeleteResidue",
    ] {
        if enabled.contains(&method) {
            views.push(json!({"method":method,"views":["DETAIL"]}));
        }
    }
    for (method, dependencies) in [
        ("GetClusterSnapshot", &["GetCluster", "GetStorage", "GetDataUsage"][..]),
        (
            "ListExtensions",
            &[
                "GetClusterSnapshot",
                "GetCluster",
                "GetStorage",
                "GetDataUsage",
                "GetRuntimeCapabilities",
            ][..],
        ),
        ("GetHealSummary", &["GetBackgroundHeal"][..]),
        ("ListReplicationFailures", &["GetReplicationMetrics"][..]),
    ] {
        if enabled.contains(&method) && dependencies.iter().all(|dep| enabled.contains(dep)) {
            views.push(json!({"method":method,"views":["DETAIL"]}));
        }
    }
    if enabled.contains(&"GetKmsConfig") {
        views.push(json!({"method":"GetKmsConfig","views":["REVISION_ONLY"]}));
    }
    if enabled.contains(&"ListHealResponsibilities") {
        views.push(json!({"method":"ListHealResponsibilities","views":["SUMMARY","DETAIL"]}));
    }
    if enabled.contains(&"GetNodeHealResponsibility") {
        views.push(json!({"method":"GetNodeHealResponsibility","views":["DETAIL","DIAGNOSTICS","RECEIPT"]}));
    }
    let mut features = Vec::new();
    if strict_paths {
        features.push("STRICT_PATH_SEGMENTS");
    }
    if enabled.contains(&"GetClusterSnapshot") {
        features.push("CLUSTER_SECTIONS");
    }
    if local_bucket_auth && enabled.contains(&"ListBucketSummaries") {
        features.push("BUCKET_KIND_FILTER");
    }
    if ["GetBucketQuota", "UpdateBucketQuota", "ClearBucketQuota"]
        .iter()
        .all(|method| enabled.contains(method))
    {
        features.push("BUCKET_QUOTA_REQUEST_ID");
    }
    if enabled.contains(&"GetBucketSettings") {
        features.push("BUCKET_SETTINGS_NAVIGATION");
        views.push(json!({"method": "GetBucketSettings", "views": ["NAVIGATION"]}));
    }
    let has_settings_write = enabled.contains(&"GetBucketSettings") && enabled.contains(&"UpdateBucketSettings");
    if has_settings_write && enabled.contains(&"ClearBucketSetting") {
        features.push("BUCKET_SETTINGS_CORS_WRITE");
        features.push("BUCKET_SETTINGS_ENCRYPTION_WRITE");
        features.push("BUCKET_SETTINGS_POLICY_WRITE");
    }
    if has_settings_write {
        features.push("BUCKET_SETTINGS_OBJECT_LOCK_WRITE");
        features.push("BUCKET_SETTINGS_VERSIONING_WRITE");
    }
    if [
        ("GetBucketLifecycle", "ListTiers"),
        ("GetBucketReplication", "ListReplicationTargets"),
        ("GetBucketNotifications", "ListNotificationTargets"),
    ]
    .iter()
    .any(|(read, list)| enabled.contains(read) && enabled.contains(list))
    {
        features.push("CANDIDATE_PAGING");
    }
    if enabled.contains(&"ListObjectEntries") {
        features.push("OBJECT_DELETED_VIEW");
    }
    if enabled.contains(&"SaveBucketReplicationRule") && enabled.contains(&"GetOperation") {
        features.push("SHARED_TARGET_CONFIRMATION");
    }
    if enabled.contains(&"GetSiteReplicationStatus") {
        features.push("SITE_DRIFT_PAGING");
    }
    if enabled.contains(&"CreateObjectZipDownload") {
        features.push("ZIP_PREFIX_SELECTION");
    }
    if enabled.contains(&"GetModuleSwitches") && enabled.contains(&"UpdateModuleSwitches") {
        features.push("MODULE_CONVERGENCE");
    }
    if single_node && inactive_site && enabled.contains(&"CreateUser") {
        features.push("CREATE_USER_INITIAL_ACCESS");
    }
    if (!single_node || !inactive_site) && enabled.contains(&"SetUserAccess") {
        features.push("USER_ACCESS_POLICIES_ONLY");
    }
    let mut result = json!({
        "name": "apiCapabilities",
        "apiVersion": "v5",
        "methods": enabled
    });
    if !enabled.is_empty() {
        result["supportedViews"] = json!(views);
    }
    if !features.is_empty() {
        result["features"] = json!(features);
    }
    result
}

fn is_iam_write(method: &str) -> bool {
    matches!(
        method,
        "CreateUser"
            | "CreateIamImport"
            | "SetUserAccess"
            | "ResetUserSecret"
            | "ResetUserMfa"
            | "CreateServiceAccount"
            | "IssueServiceAccount"
            | "BatchReplacePolicyBindings"
            | "BatchDeleteUsers"
            | "BatchDeleteServiceAccounts"
            | "CreateIdentityProvider"
            | "UpdateIdentityProvider"
            | "DeleteIdentityProvider"
            | "RevokeAccessKeySessions"
            | "RevokeIdentityProviderTokens"
            | "UpdateServiceAccount"
            | "RotateServiceAccountSecret"
            | "DeleteServiceAccount"
            | "EnableUser"
            | "DisableUser"
            | "DeleteUser"
            | "CreatePolicy"
            | "UpdatePolicy"
            | "DeletePolicy"
            | "AttachPolicies"
            | "DetachPolicies"
            | "ReplacePolicyBindings"
    )
}

pub(super) fn replicated_iam_write(method: &str) -> bool {
    matches!(
        method,
        "CreateUser" | "EnableUser" | "DisableUser" | "DeleteUser" | "CreatePolicy" | "SetUserAccess"
    )
}

fn requires_inactive_site_replication(method: &str) -> bool {
    method == "ProvisionBucket"
        || super::groups_v5::is_group_write(method)
        || (is_iam_write(method) && method != "RevokeAccessKeySessions" && !replicated_iam_write(method))
}

#[async_trait::async_trait]
impl Operation for GetApiCapabilitiesHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let credentials = req
            .credentials()
            .ok_or_else(|| s3_error!(AccessDenied, "authentication required"))?;
        let (cred, owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        if req.uri().query().is_some_and(|query| !query.is_empty()) {
            return Err(s3_error!(InvalidArgument, "apiCapabilities takes no query parameters"));
        }
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let single_node = single_node_deployment(&store);
        // If the topology or a probe is unavailable, keep only local recovery
        // routes. A successful probe replaces these with the negotiated offer.
        let mut objects = if req.management_listener() {
            object_features(req.disabled_v5_methods.as_deref().unwrap_or_default(), Some(&[]), false)
        } else {
            Vec::new()
        };
        let mut methods = deployment_offer(&req, &store, req.management_listener().then_some(&mut objects)).await;
        let inactive_site = if methods
            .iter()
            .any(|method| requires_inactive_site_replication(method) || *method == "CreateUser")
        {
            crate::site_replication::site_replication_inactive_on(store)
                .await
                .unwrap_or(false)
        } else {
            true
        };
        if !inactive_site {
            methods.retain(|method| !requires_inactive_site_replication(method));
        }
        let strict_paths = req
            .envelope()
            .server_context()
            .and_then(|slot| slot.admin_v5_strict_paths.get())
            .copied()
            .unwrap_or(false);
        if req.management_listener() && local_upload_history(req.disabled_v5_methods.as_deref().unwrap_or_default(), &methods) {
            objects.push("OBJECT_UPLOAD_HISTORY".to_owned());
        }
        // Kind filtering needs per-bucket checks. Direct root uses the local
        // owner path even when other callers rely on an external evaluator.
        let direct_root = owner && cred.session_token.is_empty() && !cred.is_service_account();
        let local_bucket_auth =
            direct_root || !rustfs_iam::sys::IamSys::<rustfs_iam::store::object::ObjectStore>::is_policy_plugin_ready();
        let mut offer = render_deployment_capabilities(methods, single_node, strict_paths, inactive_site, local_bucket_auth);
        if !objects.is_empty() {
            let features = offer
                .as_object_mut()
                .and_then(|offer| offer.entry("features").or_insert_with(|| json!([])).as_array_mut())
                .ok_or_else(|| s3_error!(InternalError))?;
            features.extend(objects.into_iter().map(Value::String));
        }
        Ok(AdminResponse::new(StatusCode::OK, Body::from(offer.to_string())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;

    fn capabilities(single_node: bool, disabled: &[String]) -> Value {
        let methods = if single_node { local_methods(disabled) } else { Vec::new() };
        render_capabilities(methods, single_node, false)
    }

    #[test]
    fn path_signing_mode_is_specific_to_the_listener_and_independent_of_method_availability() {
        for single in [true, false] {
            let baseline = render_capabilities(Vec::new(), single, false);
            let strict = render_capabilities(Vec::new(), single, true);
            assert_eq!(baseline, json!({"name":"apiCapabilities","apiVersion":"v5","methods":[]}));
            assert!(baseline.get("features").is_none());
            assert_eq!(strict["features"], json!(["STRICT_PATH_SEGMENTS"]));
            assert_eq!(strict["methods"], baseline["methods"]);
            assert_eq!(strict["supportedViews"], baseline["supportedViews"]);
        }
    }

    #[test]
    fn default_methods_are_isolated_from_rollbacks_and_deployment_filters() {
        let all = compute_local_methods(&[]);
        assert_eq!(local_methods(&[]), all);

        let disabled = ["GetBucketQuota".to_owned(), "GetScanner".to_owned()];
        let reduced = local_methods(&disabled);
        assert_eq!(reduced, compute_local_methods(&disabled));
        assert!(!reduced.contains(&"GetBucketQuota"));
        assert!(!reduced.contains(&"ResetScannerCycle"));
        assert!(reduced.contains(&"GetStorageUnits"));

        assert!(!local_pool_methods(&[], 1).contains(&"CreateDecommission"));
        assert!(local_pool_methods(&[], 2).contains(&"CreateDecommission"));
        assert_eq!(local_methods(&[]), all);
    }

    #[test]
    fn generic_conflicts_do_not_report_an_internal_failure() {
        let body: Value = serde_json::from_slice(&error_body(StatusCode::CONFLICT)).unwrap();
        assert_eq!(body["error"]["code"], 409);
        assert_eq!(body["error"]["status"], "ABORTED");
        assert_eq!(body["error"]["details"][0]["reason"], "OPERATION_ABORTED");
    }

    #[test]
    fn archive_success_preserves_its_content_type_and_disables_caching() {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/zip"));
        let (_, headers, _) =
            response(Ok(AdminResponse::with_headers(StatusCode::OK, Body::from("zip bytes"), headers))).into_parts();

        assert_eq!(headers[header::CONTENT_TYPE], "application/zip");
        assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    }

    #[tokio::test]
    async fn discovery_requires_a_verified_identity() {
        let req = TestRequest::new(Method::GET, "/rustfs/admin/v5/apiCapabilities").build();
        let error = GetApiCapabilitiesHandler
            .call(req, Params::new())
            .await
            .expect_err("no credentials");
        assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
    }

    #[test]
    fn cluster_console_bucket_methods_require_all_peers_and_honor_disables() {
        let methods = cluster_methods(&[]);
        let full = peer_capabilities(&methods);
        let offer = render_capabilities(intersect_peer_methods(methods.clone(), std::slice::from_ref(&full)), false, false);
        assert!(offer["features"].as_array().unwrap().contains(&json!("CANDIDATE_PAGING")));
        assert!(offer["supportedViews"].as_array().unwrap().iter().any(|item| {
            item["method"] == "ListNotificationTargets" && item["views"].as_array().unwrap().contains(&json!("ARN"))
        }));
        for name in [
            "GetBucketSettings",
            "GetBucketLifecycle",
            "ListNotificationTargets",
            "ListReplicationTargets",
            "GetBucketNotifications",
            "GetBucketQuota",
            "UpdateBucketSettings",
            "ClearBucketSetting",
            "RemoveBucketLifecycleRule",
            "SaveBucketLifecycleRule",
            "RemoveBucketNotificationRule",
            "SaveBucketNotificationRule",
            "DeleteBucket",
            "UpdateBucketQuota",
            "ClearBucketQuota",
            "RemoveBucketReplicationRule",
            "DeleteReplicationTarget",
        ] {
            let other = cluster_methods(&[name.into()]);
            let partial = peer_capabilities(&other);
            assert!(!other.contains(&name), "{name}");
            assert!(
                intersect_peer_methods(methods.clone(), std::slice::from_ref(&full)).contains(&name),
                "{name}"
            );
            assert!(
                !intersect_peer_methods(methods.clone(), &[full.clone(), partial]).contains(&name),
                "{name}"
            );
        }
    }

    #[cfg(feature = "bucket-engines")]
    #[test]
    fn cluster_kv_reads_require_support_from_every_member() {
        let methods = cluster_methods(&[]);
        let full = peer_capabilities(&methods);
        let old = peer_capabilities(&cluster_methods(&["GetKvOverview".into(), "VerifyKvEntryRead".into()]));
        for name in ["GetKvOverview", "VerifyKvEntryRead"] {
            assert!(intersect_peer_methods(methods.clone(), std::slice::from_ref(&full)).contains(&name));
            assert!(!intersect_peer_methods(methods.clone(), &[full.clone(), old.clone()]).contains(&name));
        }
        assert!(!methods.contains(&"CreateObjectDeletion"));
    }

    #[test]
    fn object_discovery_intersects_the_management_contract_independently_of_legacy_writes() {
        let methods = cluster_methods(&[]);
        let full = management_peer_capabilities(&methods, &[]);
        let peers = std::slice::from_ref(&full);
        assert_eq!(object_features(&[], Some(peers), true), [OBJECT_FEATURE]);
        let old = peer_capabilities(&methods);
        let recovery = [
            "OBJECT_MANAGEMENT_V2/ReadObjectDownload",
            "OBJECT_MANAGEMENT_V2/GetObjectUpload",
            "OBJECT_MANAGEMENT_V2/DeleteObjectUpload",
        ];
        assert_eq!(object_features(&[], Some(&[old]), true), recovery);
        assert_eq!(object_features(&[], Some(&[]), false), recovery);
        let legacy = intersect_peer_methods(methods.clone(), peers);
        assert!(legacy.contains(&"ListBucketSummaries"));
        assert!(!legacy.contains(&"CreateObjectDeletion"));
        let off = ["CompleteObjectUpload".to_owned()];
        let limited = management_peer_capabilities(&methods, &off);
        let available = object_features(&[], Some(&[full, limited]), true);
        assert_eq!(available, object_features(&off, None, true));
        for method in ["InspectObject", "ReadObjectDownload", "DeleteObjectUpload", "GetObjectUpload"] {
            assert!(available.contains(&format!("{OBJECT_FEATURE}/{method}")));
        }
        for method in ["CreateObjectUpload", "CompleteObjectUpload"] {
            assert!(!available.contains(&format!("{OBJECT_FEATURE}/{method}")));
        }
    }

    #[test]
    fn object_discovery_only_offers_local_upload_history_when_allowed_and_not_already_negotiated() {
        assert!(local_upload_history(&[], &[]));
        assert!(local_upload_history(&[], &["GetOperation"]));
        assert!(!local_upload_history(&[], &["ListOperations"]));
        for disabled in ["ListOperations", "GetObjectUpload"] {
            assert!(!local_upload_history(&[disabled.to_owned()], &[]));
        }
    }

    #[test]
    fn object_writes_require_explicit_support_on_every_peer() {
        let enabled = management_peer_capabilities(&["GetOperation"], &[]);
        let legacy = peer_capabilities(&["GetOperation", "CreateObjectUpload"]);
        let disabled = management_peer_capabilities(&["GetOperation"], &["CreateObjectUpload".to_owned()]);
        let no_status = management_peer_capabilities(&[], &["GetOperation".to_owned()]);
        for method in ["CreateObjectDeletion", "CreateObjectTransfer"] {
            assert!(!all_object_peers_support(std::slice::from_ref(&no_status), method));
        }
        assert!(!object_write_enabled("CreateObjectUpload", &["CompleteObjectUpload".to_owned()]));
        assert!(object_write_enabled("UpdateObjectProtection", &["GetOperation".to_owned()]));
        let mut unknown = enabled.clone();
        unknown.contract_revision.clear();
        assert!(!all_object_peers_support(&[], "CreateObjectUpload"));
        for method in OBJECT_WRITES {
            assert!(all_object_peers_support(std::slice::from_ref(&enabled), method));
        }
        assert!(all_object_peers_support(std::slice::from_ref(&disabled), "CreateEmptyObject"));
        assert_eq!(
            intersect_peer_methods(vec!["GetOperation"], &[enabled.clone(), legacy.clone()]),
            vec!["GetOperation"]
        );
        for incompatible in [legacy, disabled, unknown] {
            assert!(!all_object_peers_support(&[enabled.clone(), incompatible], "CreateObjectUpload"));
        }
    }

    #[test]
    fn unknown_peer_support_cannot_enable_a_method_or_view() {
        let mut old_peer = peer_capabilities(&cluster_methods(&[]));
        old_peer.contract_revision.clear();
        assert!(intersect_peer_methods(cluster_methods(&[]), &[]).is_empty());
        assert!(intersect_peer_methods(cluster_methods(&[]), &[old_peer]).is_empty());
        assert_eq!(
            capabilities(false, &[]),
            json!({"name": "apiCapabilities", "apiVersion": "v5", "methods": []})
        );
    }

    #[test]
    fn cluster_tier_changes_require_every_peer_to_offer_the_revision_read() {
        let all = cluster_methods(&[]);
        let peer = peer_capabilities(&all);
        let available = intersect_peer_methods(all.clone(), &[peer]);
        let no_read = peer_capabilities(&cluster_methods(&["ListTiers".to_owned()]));
        let limited = intersect_peer_methods(all, &[no_read]);
        for method in ["ListTiers", "CreateTier", "UpdateTier"] {
            assert!(available.contains(&method));
            assert!(!limited.contains(&method));
        }
        assert!(limited.contains(&"GetCluster"));
        assert!(!available.contains(&"DeleteTier"));
    }

    #[test]
    fn site_admin_endpoint_writes_need_the_registration_read() {
        for methods in [local_methods, cluster_methods] {
            let enabled = methods(&[]);
            assert!(enabled.contains(&"GetSiteAdminEndpoint"));
            assert!(enabled.contains(&"RegisterSiteAdminEndpoint"));
            assert!(!methods(&["GetSiteAdminEndpoint".into()]).contains(&"RegisterSiteAdminEndpoint"));
            assert!(!methods(&["RegisterSiteAdminEndpoint".into()]).contains(&"RegisterSiteAdminEndpoint"));
        }
    }

    #[test]
    fn kms_reload_requires_overview_and_receipt_support_on_every_member() {
        let methods = cluster_methods(&[]);
        assert!(methods.contains(&"GetKms"));
        assert!(methods.contains(&"ReloadKms"));
        let ready = peer_capabilities(&methods);
        assert!(intersect_peer_methods(methods.clone(), std::slice::from_ref(&ready)).contains(&"ReloadKms"));
        for disabled in ["GetKms", "GetOperation", "ReloadKms"] {
            let peer = cluster_methods(&[disabled.into()]);
            assert!(!peer.contains(&"ReloadKms"));
            assert!(!intersect_peer_methods(methods.clone(), &[ready.clone(), peer_capabilities(&peer)]).contains(&"ReloadKms"));
        }
    }

    #[test]
    fn kms_service_controls_keep_their_scope_and_read_dependencies() {
        for method in [
            "StartKms",
            "StopKms",
            "ReloadKms",
            "ClearKmsCache",
            "ConfigureKms",
            "ReconfigureKms",
        ] {
            assert!(local_methods(&[]).contains(&method));
            assert_eq!(cluster_methods(&[]).contains(&method), method == "ReloadKms");
            assert!(!local_methods(&[method.into()]).contains(&method));
            assert_eq!(
                local_methods(&["GetKms".into()]).contains(&method),
                matches!(method, "StartKms" | "ClearKmsCache" | "ConfigureKms" | "ReconfigureKms")
            );
            assert_eq!(local_methods(&["GetOperation".into()]).contains(&method), method != "ReloadKms");
            assert_eq!(
                local_methods(&["GetKmsConfig".into()]).contains(&method),
                !matches!(method, "ConfigureKms" | "ReconfigureKms")
            );
        }
    }

    #[test]
    fn local_bundles_have_independent_recovery_dependencies() {
        for name in [
            "GetKmsLocalBackupStatus",
            "CreateKmsLocalBackup",
            "ValidateKmsLocalRestore",
            "CreateKmsLocalRestore",
            "AbortKmsLocalRestore",
        ] {
            assert!(local_methods(&[]).contains(&name));
            assert!(!cluster_methods(&[]).contains(&name));
            assert!(!local_methods(&[name.into()]).contains(&name));
            for media in ["CreateUpload", "GetArtifact", "DownloadArtifact", "GetOperation"] {
                assert!(local_methods(&[media.into()]).contains(&name));
            }
        }
        for dependency in ["ValidateKmsLocalRestore", "AbortKmsLocalRestore"] {
            assert!(!local_methods(&[dependency.into()]).contains(&"CreateKmsLocalRestore"));
        }
    }

    #[test]
    fn kms_recovery_is_local_and_requires_its_media_and_receipt_routes() {
        for (method, dependencies) in [
            ("CreateKmsBackup", &["GetOperation", "GetArtifact", "DownloadArtifact"][..]),
            ("ValidateKmsRestore", &["CreateUpload", "WriteUpload", "GetUpload"][..]),
            (
                "CreateKmsRestore",
                &[
                    "CreateUpload",
                    "WriteUpload",
                    "GetUpload",
                    "GetOperation",
                    "ValidateKmsRestore",
                    "AbortKmsRestore",
                ][..],
            ),
            ("AbortKmsRestore", &["GetOperation"][..]),
        ] {
            assert!(local_methods(&[]).contains(&method));
            assert!(!cluster_methods(&[]).contains(&method));
            assert!(!local_methods(&[method.into()]).contains(&method));
            for dependency in dependencies {
                assert!(!local_methods(&[(*dependency).into()]).contains(&method));
            }
            assert!(local_methods(&["GetKmsKey".into()]).contains(&method));
        }
    }

    #[test]
    fn rekey_requires_status_and_generation_bound_operation_controls() {
        assert!(local_methods(&[]).contains(&"RekeyKms"));
        for disabled in ["GetKmsRekeyStatus", "GetOperation", "CancelOperation", "RekeyKms"] {
            assert!(!local_methods(&[disabled.into()]).contains(&"RekeyKms"));
        }
        assert!(local_methods(&["GetKmsKey".into()]).contains(&"RekeyKms"));
        assert!(!cluster_methods(&[]).contains(&"RekeyKms"));
    }

    #[test]
    fn one_shot_kms_operations_never_need_job_routes_or_other_key_mutations() {
        for name in ["DestroyKmsKey", "GenerateDataKey"] {
            assert!(local_methods(&[]).contains(&name));
            for disabled in ["GetOperation", "ListKmsKeys", "ScheduleKmsKeyDeletion", "UpdateKmsKey"] {
                assert!(local_methods(&[disabled.into()]).contains(&name));
            }
            assert_eq!(local_methods(&["GetKmsKey".into()]).contains(&name), name == "GenerateDataKey");
            assert!(!local_methods(&[name.into()]).contains(&name));
            assert!(!cluster_methods(&[]).contains(&name));
        }
    }

    #[test]
    fn conditional_kms_rotation_needs_key_and_operation_reads_but_is_independent_of_local_edits() {
        assert!(local_methods(&[]).contains(&"RotateKmsKey"));
        for disabled in ["GetOperation", "GetKmsKey", "RotateKmsKey"] {
            assert!(!local_methods(&[disabled.into()]).contains(&"RotateKmsKey"));
        }
        assert!(local_methods(&["UpdateKmsKey".into()]).contains(&"RotateKmsKey"));
        assert!(!cluster_methods(&[]).contains(&"RotateKmsKey"));
    }

    #[test]
    fn inspection_archive_needs_local_key_upload_and_complete_artifact_routes() {
        assert!(local_methods(&[]).contains(&"CreateInspectionArchive"));
        assert!(!cluster_methods(&[]).contains(&"CreateInspectionArchive"));
        for disabled in [
            "GetArtifact",
            "DownloadArtifact",
            "GetOperation",
            "CreateUpload",
            "GetUpload",
            "WriteUpload",
            "DeleteUpload",
            "CreateInspectionArchive",
        ] {
            assert!(!local_methods(&[disabled.into()]).contains(&"CreateInspectionArchive"));
        }
    }

    #[test]
    fn certificate_publication_needs_local_media_status_and_operation_routes() {
        assert!(local_methods(&[]).contains(&"PublishTlsCertificate"));
        assert!(!cluster_methods(&[]).contains(&"PublishTlsCertificate"));
        for disabled in [
            "GetTlsCertificate",
            "GetOperation",
            "CreateUpload",
            "GetUpload",
            "WriteUpload",
            "DeleteUpload",
            "PublishTlsCertificate",
        ] {
            assert!(!local_methods(&[disabled.into()]).contains(&"PublishTlsCertificate"));
        }
    }

    #[test]
    fn conditional_kms_key_edits_require_the_detail_read_and_a_local_provider() {
        for name in [
            "UpdateKmsKey",
            "AddKmsKeyTags",
            "RemoveKmsKeyTags",
            "EnableKmsKey",
            "DisableKmsKey",
            "ScheduleKmsKeyDeletion",
            "CancelKmsKeyDeletion",
        ] {
            assert!(local_methods(&[]).contains(&name));
            assert!(local_methods(&["ListKmsKeys".into()]).contains(&name));
            assert!(!local_methods(&["GetKmsKey".into()]).contains(&name));
            assert!(!local_methods(&[name.into()]).contains(&name));
            assert!(!cluster_methods(&[]).contains(&name));
        }
    }

    #[test]
    fn configuration_reads_are_independently_negotiated_across_peers() {
        let reads = ["GetConfigSection", "GetConfigSchema", "ListConfigRevisions"];
        for disabled in reads {
            let peer = peer_capabilities(&cluster_methods(&[disabled.to_owned()]));
            let common = intersect_peer_methods(cluster_methods(&[]), &[peer]);
            for read in reads {
                assert!(local_methods(&[]).contains(&read));
                assert_eq!(common.contains(&read), read != disabled);
            }
        }
    }

    #[test]
    fn configuration_requires_local_observation_and_all_write_dependencies() {
        for method in [
            "GetConfiguration",
            "UpdateConfiguration",
            "RestoreConfigRevision",
            "PurgeConfigRevisions",
        ] {
            assert!(local_methods(&[]).contains(&method));
            assert!(!cluster_methods(&[]).contains(&method));
            assert!(!local_methods(&[method.into()]).contains(&method));
        }
        for method in ["UpdateConfiguration", "RestoreConfigRevision", "PurgeConfigRevisions"] {
            assert!(!local_methods(&["GetConfiguration".into()]).contains(&method));
        }
        let no_history = local_methods(&["ListConfigRevisions".into()]);
        assert!(no_history.contains(&"UpdateConfiguration"));
        assert!(!no_history.contains(&"RestoreConfigRevision") && !no_history.contains(&"PurgeConfigRevisions"));
        let no_status = local_methods(&["GetOperation".into()]);
        assert!(no_status.contains(&"PurgeConfigRevisions"));
        assert!(!no_status.contains(&"RestoreConfigRevision"));
    }

    #[test]
    fn section_edits_require_both_reads_and_a_local_deployment() {
        for method in ["UpdateConfigSection", "ResetConfigSection"] {
            assert!(local_methods(&[]).contains(&method));
            assert!(local_methods(&["ListConfigRevisions".to_owned()]).contains(&method));
            assert!(!cluster_methods(&[]).contains(&method));
            for dependency in ["GetConfigSection", "GetConfigSchema", method] {
                assert!(!local_methods(&[dependency.to_owned()]).contains(&method));
            }
        }
    }

    #[test]
    fn batch_job_submission_requires_a_readable_and_cancelable_worker() {
        assert!(local_methods(&[]).contains(&"CreateBatchJob"));
        for dependency in ["GetBatchJob", "GetBatchJobStatus", "CancelBatchJob"] {
            let methods = local_methods(&[dependency.to_owned()]);
            assert!(!methods.contains(&dependency));
            assert!(!methods.contains(&"CreateBatchJob"));
            assert!(methods.contains(&"ListBatchJobs"));
        }
        assert!(!local_methods(&["GetBatchJob".to_owned()]).contains(&"CancelBatchJob"));
        // A peer cannot stop the node-local resync worker.
        for method in [
            "ListBatchJobs",
            "GetBatchJob",
            "GetBatchJobStatus",
            "CreateBatchJob",
            "CancelBatchJob",
        ] {
            assert!(!cluster_methods(&[]).contains(&method));
        }
    }

    #[test]
    fn local_profile_sampling_requires_stop_and_the_complete_artifact_read_path() {
        for name in ["CreateProfile", "StopProfile"] {
            assert!(local_methods(&[]).contains(&name));
            assert!(!cluster_methods(&[]).contains(&name));
            for dependency in ["StopProfile", "GetOperation", "GetArtifact", "DownloadArtifact"] {
                assert!(!local_methods(&[dependency.to_owned()]).contains(&name));
            }
        }
        for disabled in ["CreateProfile", "GetProfilingStatus"] {
            let methods = local_methods(&[disabled.to_owned()]);
            assert!(!methods.contains(&"CreateProfile"));
            assert!(methods.contains(&"StopProfile"));
        }
    }

    #[test]
    fn oidc_writes_require_standalone_and_the_current_provider_read_path() {
        for method in [
            "CreateIdentityProvider",
            "UpdateIdentityProvider",
            "DeleteIdentityProvider",
            "RevokeIdentityProviderTokens",
        ] {
            assert!(local_methods(&[]).contains(&method));
            assert!(!local_methods(&[method.to_owned()]).contains(&method));
            assert!(!cluster_methods(&[]).contains(&method));
            assert!(is_iam_write(method));
            assert_eq!(requires_inactive_site_replication(method), method != "CreatePolicy");
            assert_eq!(
                local_methods(&["GetIdentityProvider".into()]).contains(&method),
                method == "CreateIdentityProvider"
            );
        }
        assert!(local_methods(&["GetIdentityProvider".into()]).contains(&"ValidateIdentityProvider"));
        assert!(!requires_inactive_site_replication("ValidateIdentityProvider"));
    }

    #[test]
    fn set_user_access_requires_the_target_and_cluster_binding_reads() {
        assert!(local_methods(&[]).contains(&"SetUserAccess"));
        for method in ["GetUser", "SetUserAccess"] {
            assert!(!local_methods(&[method.to_string()]).contains(&"SetUserAccess"));
        }
        assert!(cluster_methods(&[]).contains(&"SetUserAccess"));
        for dependency in ["GetGroup", "GetUser", "GetPolicy", "SetUserAccess"] {
            let peer = peer_capabilities(&cluster_methods(&[dependency.to_owned()]));
            assert!(!intersect_peer_methods(cluster_methods(&[]), &[peer]).contains(&"SetUserAccess"));
        }
        assert!(is_iam_write("SetUserAccess"));
        assert!(!requires_inactive_site_replication("SetUserAccess"));
    }

    #[test]
    fn iam_import_requires_staging_results_and_local_writes() {
        assert!(local_methods(&[]).contains(&"CreateIamImport"));
        assert!(!cluster_methods(&[]).contains(&"CreateIamImport"));
        assert!(is_iam_write("CreateIamImport"));
        assert!(requires_inactive_site_replication("CreateIamImport"));
        for method in [
            "CreateIamImport",
            "CreateUpload",
            "GetUpload",
            "WriteUpload",
            "GetOperation",
            "ListOperations",
            "ListOperationResults",
        ] {
            assert!(!local_methods(&[method.into()]).contains(&"CreateIamImport"), "{method}");
        }
        assert!(local_methods(&["CancelOperation".into()]).contains(&"CreateIamImport"));
    }

    #[test]
    fn principal_batches_require_their_read_paths_and_local_writes() {
        for (method, read) in [
            ("BatchDeleteUsers", "ListUsers"),
            ("BatchDeleteServiceAccounts", "ListServiceAccounts"),
            ("BatchReplacePolicyBindings", "SearchPolicyBindings"),
        ] {
            assert!(local_methods(&[]).contains(&method));
            assert!(!cluster_methods(&[]).contains(&method));
            assert!(is_iam_write(method));
            assert_eq!(requires_inactive_site_replication(method), method != "CreatePolicy");
            for dependency in [
                method,
                read,
                "GetOperation",
                "ListOperations",
                "ListOperationResults",
                "CancelOperation",
            ] {
                assert!(!local_methods(&[dependency.to_owned()]).contains(&method));
            }
        }
    }

    #[test]
    fn service_account_writes_require_local_locks_and_inactive_site_replication() {
        for method in [
            "CreateServiceAccount",
            "IssueServiceAccount",
            "UpdateServiceAccount",
            "RotateServiceAccountSecret",
            "DeleteServiceAccount",
        ] {
            assert!(local_methods(&[]).contains(&method));
            assert!(!local_methods(&[method.to_owned()]).contains(&method));
            assert!(!cluster_methods(&[]).contains(&method));
            assert!(is_iam_write(method));
            assert_eq!(requires_inactive_site_replication(method), method != "CreatePolicy");
            assert_eq!(
                local_methods(&["GetServiceAccount".into()]).contains(&method),
                matches!(method, "CreateServiceAccount" | "IssueServiceAccount")
            );
        }
        assert!(!requires_inactive_site_replication("GetServiceAccount"));
    }

    #[test]
    fn user_writes_require_locks_and_supported_site_publication() {
        for method in [
            "CreateUser",
            "ResetUserSecret",
            "ResetUserMfa",
            "EnableUser",
            "DisableUser",
            "DeleteUser",
        ] {
            assert!(local_methods(&[]).contains(&method));
            assert!(!local_methods(&[method.to_owned()]).contains(&method));
            assert_eq!(
                cluster_methods(&[]).contains(&method),
                matches!(method, "CreateUser" | "ResetUserSecret" | "EnableUser" | "DisableUser" | "DeleteUser")
            );
            assert!(is_iam_write(method));
            assert_eq!(
                requires_inactive_site_replication(method),
                matches!(method, "ResetUserSecret" | "ResetUserMfa")
            );
        }
        assert!(!requires_inactive_site_replication("RevokeAccessKeySessions"));
        assert!(!requires_inactive_site_replication("GetUser"));
        assert!(!local_methods(&["GetUserMfa".into()]).contains(&"ResetUserMfa"));
        assert!(local_methods(&["ResetUserMfa".into()]).contains(&"GetUserMfa"));
    }

    #[test]
    fn policy_writes_require_locks_and_supported_site_publication() {
        for method in [
            "CreatePolicy",
            "UpdatePolicy",
            "DeletePolicy",
            "AttachPolicies",
            "DetachPolicies",
            "ReplacePolicyBindings",
        ] {
            assert!(local_methods(&[]).contains(&method));
            assert!(!local_methods(&[method.to_owned()]).contains(&method));
            assert!(cluster_methods(&[]).contains(&method));
            assert!(!cluster_methods(&["GetPolicy".into()]).contains(&method));
            assert!(
                !intersect_peer_methods(cluster_methods(&[]), &[peer_capabilities(&cluster_methods(&[method.into()]))])
                    .contains(&method)
            );
            assert_eq!(requires_inactive_site_replication(method), method != "CreatePolicy");
        }
        for method in ["AttachPolicies", "DetachPolicies", "ReplacePolicyBindings"] {
            for read in ["SearchPolicyBindings", "GetUser"] {
                assert!(!cluster_methods(&[read.into()]).contains(&method));
            }
        }
        assert!(!requires_inactive_site_replication("GetPolicy"));
    }

    #[test]
    fn site_replication_keeps_recovery_but_disables_new_bucket_setup_and_group_writes() {
        assert!(requires_inactive_site_replication("ProvisionBucket"));
        assert!(requires_inactive_site_replication("CreateGroup"));
        assert!(requires_inactive_site_replication("DeleteGroup"));
        assert!(!cluster_methods(&[]).contains(&"DeleteGroup"));
        assert!(!local_methods(&["DeleteGroup".to_owned()]).contains(&"DeleteGroup"));
        assert!(!requires_inactive_site_replication("ResumeBucketProvisioning"));
    }

    #[test]
    fn background_actions_require_their_receipt_methods() {
        let actions = ["CreateObjectDeletion", "CreateObjectTransfer", "StartBucketBackfill"];
        let all = local_methods(&[]);
        let no_read = local_methods(&["GetOperation".to_owned()]);
        for action in actions {
            assert!(all.contains(&action));
            assert!(!no_read.contains(&action));
        }
        for disabled in ["CancelOperation", "ListOperationResults"] {
            let methods = local_methods(&[disabled.to_owned()]);
            assert!(!methods.contains(&"CreateObjectDeletion"));
            assert!(methods.contains(&"CreateObjectTransfer"));
        }
    }

    #[test]
    fn cluster_login_and_permission_checks_require_peer_support() {
        let all = cluster_methods(&[]);
        let methods = intersect_peer_methods(all.clone(), &[peer_capabilities(&all)]);
        let login = [
            "BeginMfaChallenge",
            "GetAccount",
            "GetAccountAdminStatus",
            "CheckAccountPermissions",
        ];
        for method in login {
            assert!(methods.contains(&method), "{method}");
            let peer = peer_capabilities(&cluster_methods(&[method.to_owned()]));
            let negotiated = intersect_peer_methods(all.clone(), &[peer]);
            assert!(!negotiated.contains(&method));
            assert!(negotiated.contains(&"GetCluster"));
        }
        assert!(!methods.contains(&"ResetUserMfa"));
        assert!(!methods.contains(&"ChangeAccountPassword"));
        let offer = render_capabilities(methods, false, false);
        assert!(offer["supportedViews"].as_array().unwrap().contains(&json!({
            "method": "GetAccount",
            "views": ["BASIC", "SESSION"]
        })));
    }

    #[test]
    fn deployment_capabilities_remove_methods_disabled_on_any_peer() {
        let disabled_remote = peer_capabilities(&cluster_methods(&["GetOperation".to_owned()]));
        let disabled_local = cluster_methods(&["ListOperationResults".to_owned()]);
        let methods = intersect_peer_methods(disabled_local, &[disabled_remote]);
        assert!(methods.contains(&"ListOperations"));
        assert!(!methods.contains(&"GetOperation"));
        assert!(!methods.contains(&"ListOperationResults"));
        assert!(!methods.contains(&"SaveBucketReplicationRule"));
        assert!(!methods.contains(&"ProvisionBucket"));
        assert!(!methods.contains(&"ResumeBucketProvisioning"));
        let rollback = peer_capabilities(&cluster_methods(&["ResumeBucketProvisioning".to_owned()]));
        let full = cluster_methods(&[]);
        assert!(full.contains(&"ProvisionBucket"));
        assert!(full.contains(&"ResumeBucketProvisioning"));
        let mixed = intersect_peer_methods(full, &[rollback]);
        assert!(!mixed.contains(&"ProvisionBucket"));
        assert!(!mixed.contains(&"ResumeBucketProvisioning"));
    }

    #[test]
    fn maintenance_starts_require_their_follow_up_methods_on_each_peer() {
        let local = cluster_methods(&[]);
        for (disabled, start, other) in [
            ("GetHealJob", "CreateHealJob", "CancelHealJob"),
            ("GetOperation", "StartRebalance", "GetRebalance"),
            ("CancelOperation", "StartRebalance", "GetRebalance"),
            ("GetRebalance", "StartRebalance", "CancelOperation"),
            ("GetOperation", "CreateSpeedTest", "GetScanner"),
            ("GetOperation", "CreateDiagnosticReport", "GetArtifact"),
            ("GetArtifact", "CreateDiagnosticReport", "DownloadArtifact"),
            ("DownloadArtifact", "CreateDiagnosticReport", "GetArtifact"),
            ("GetOperation", "ReloadPools", "ExitPoolMaintenance"),
            ("ListPools", "ReloadPools", "ExitPoolMaintenance"),
            ("PreflightPoolReload", "ReloadPools", "GetPoolMaintenance"),
            ("GetPoolMaintenance", "ReloadPools", "ExitPoolMaintenance"),
            ("GetOperation", "ResetScannerCycle", "GetScanner"),
            ("GetOperation", "FlushObjectDataCache", "GetObjectDataCache"),
            ("UnfreezeNode", "FreezeNode", "GetCluster"),
            ("GetCluster", "UnfreezeNode", "GetObjectDataCache"),
            ("GetCluster", "FreezeNode", "GetObjectDataCache"),
            ("GetOperation", "ResetScannerUsage", "GetScanner"),
            ("GetScanner", "ResetScannerCycle", "GetOperation"),
            ("GetScanner", "ResetScannerUsage", "GetOperation"),
            ("ListPools", "EnterPoolMaintenance", "ExitPoolMaintenance"),
            ("ListPools", "PreflightPoolReload", "CheckPoolConfig"),
            ("GetPoolMaintenance", "EnterPoolMaintenance", "ExitPoolMaintenance"),
            ("ExitPoolMaintenance", "EnterPoolMaintenance", "GetPoolMaintenance"),
        ] {
            let limited = cluster_methods(&[disabled.to_owned()]);
            let common = intersect_peer_methods(local.clone(), &[peer_capabilities(&limited)]);
            assert!(local.contains(&start));
            assert!(!common.contains(&start));
            assert!(common.contains(&other));
        }
    }

    #[test]
    fn decommission_writes_require_multiple_pools_and_readable_revisions() {
        for method in ["CreateDecommission", "CancelDecommission", "ClearDecommission"] {
            assert!(local_pool_methods(&[], 2).contains(&method));
            assert!(!local_pool_methods(&[], 1).contains(&method));
            assert!(filter_pool_count(cluster_methods(&[]), 2).contains(&method));
            assert!(!filter_pool_count(cluster_methods(&[]), 1).contains(&method));
            for disabled in ["ListPools", "ListDecommissions"] {
                assert!(!local_pool_methods(&[disabled.to_owned()], 2).contains(&method));
                let peer = peer_capabilities(&cluster_methods(&[disabled.to_owned()]));
                assert!(!intersect_peer_methods(cluster_methods(&[]), &[peer]).contains(&method));
            }
        }
    }

    #[test]
    fn node_control_discovery_needs_a_generation_on_every_peer() {
        let all = cluster_methods(&[]);
        let no_cluster = peer_capabilities(&cluster_methods(&["GetCluster".to_owned()]));
        let mixed = intersect_peer_methods(all.clone(), &[no_cluster]);
        for method in ["RestartNode", "StopNode"] {
            assert_eq!(all.contains(&method), cfg!(unix));
            assert!(!mixed.contains(&method));
        }
        assert!(mixed.contains(&"GetScanner"));
    }

    #[test]
    fn cluster_maintenance_reads_require_independent_support_on_every_peer() {
        let all = peer_capabilities(&cluster_methods(&[]));
        let enabled = intersect_peer_methods(cluster_methods(&[]), std::slice::from_ref(&all));
        for (disabled, unaffected) in [
            ("ListPools", "GetHealSummary"),
            ("GetPool", "GetHealSummary"),
            ("GetPoolMaintenance", "GetHealSummary"),
            ("CheckPoolConfig", "GetHealSummary"),
            ("EnterPoolMaintenance", "GetHealSummary"),
            ("ExitPoolMaintenance", "GetHealSummary"),
            ("PreflightPoolReload", "GetHealSummary"),
            ("CreateHealJob", "GetHealSummary"),
            ("GetHealJob", "GetHealSummary"),
            ("CancelHealJob", "GetHealSummary"),
            ("ListDeleteResidues", "GetHealSummary"),
            ("GetDeleteResidue", "GetHealSummary"),
            ("DiscardDeleteResidue", "GetHealSummary"),
            ("ListLogEntries", "GetHealSummary"),
            ("ListTraceEntries", "GetHealSummary"),
            ("ListMetricSamples", "GetHealSummary"),
            ("GetBackgroundHeal", "GetSiteResync"),
            ("GetHealSummary", "GetReplacementRecovery"),
            ("GetReplacementRecovery", "GetObjectDataCache"),
            ("GetObjectDataCache", "GetProfilingStatus"),
            ("GetProfilingStatus", "GetTlsDiagnostics"),
            ("GetTlsDiagnostics", "GetHealSummary"),
            ("GetSiteResync", "GetBackgroundHeal"),
            ("GetScannerProgress", "GetScannerConfig"),
            ("GetScannerConfig", "UpdateScannerConfig"),
            ("UpdateScannerConfig", "GetScannerProgress"),
            ("GetScanner", "GetExpiryStatus"),
            ("GetExpiryStatus", "GetUsageRecoveryIntent"),
            ("GetUsageRecoveryIntent", "GetScanner"),
        ] {
            assert!(enabled.contains(&disabled));
            let limited = cluster_methods(&[disabled.to_owned()]);
            for methods in [
                intersect_peer_methods(limited.clone(), std::slice::from_ref(&all)),
                intersect_peer_methods(cluster_methods(&[]), &[all.clone(), peer_capabilities(&limited)]),
            ] {
                assert!(!methods.contains(&disabled));
                assert!(methods.contains(&unaffected));
            }
        }
    }

    #[test]
    fn group_batches_require_operation_reads_but_not_the_other_way_around() {
        let no_read = local_methods(&["GetOperation".to_owned()]);
        assert!(!no_read.contains(&"BatchModifyGroupMembers"));
        assert!(no_read.contains(&"AddGroupMembers"));
        let no_batch = local_methods(&["BatchModifyGroupMembers".to_owned()]);
        assert!(no_batch.contains(&"GetOperation"));
        assert!(!no_batch.contains(&"BatchModifyGroupMembers"));
        assert!(!cluster_methods(&[]).contains(&"BatchModifyGroupMembers"));
    }

    #[test]
    fn quota_request_ids_require_both_mutations_and_the_configuration_read() {
        let advertised = capabilities(true, &[]);
        assert!(
            advertised["features"]
                .as_array()
                .unwrap()
                .contains(&json!("BUCKET_QUOTA_REQUEST_ID"))
        );
        for method in ["GetBucketQuota", "UpdateBucketQuota", "ClearBucketQuota"] {
            let degraded = capabilities(true, &[method.to_owned()]);
            assert!(
                !degraded["features"]
                    .as_array()
                    .unwrap()
                    .contains(&json!("BUCKET_QUOTA_REQUEST_ID"))
            );
        }
    }

    #[test]
    fn stopping_replication_saves_preserves_operation_reads() {
        for (disabled, reads_available) in [("GetOperation", false), ("SaveBucketReplicationRule", true)] {
            let advertised = capabilities(true, &[disabled.to_owned()]);
            let methods = advertised["methods"].as_array().unwrap();
            assert_eq!(methods.iter().any(|method| method == "GetOperation"), reads_available);
            assert!(!methods.iter().any(|method| method == "SaveBucketReplicationRule"));
        }
    }

    #[test]
    fn settings_writes_need_their_read_and_a_local_deployment() {
        assert!(local_methods(&[]).contains(&"UpdateStorageUnits"));
        assert!(!local_methods(&["GetStorageUnits".to_owned()]).contains(&"UpdateStorageUnits"));
        assert!(local_methods(&["UpdateStorageUnits".to_owned()]).contains(&"GetStorageUnits"));
        assert!(!cluster_methods(&[]).contains(&"UpdateStorageUnits"));
        assert!(!local_methods(&["GetModuleSwitches".to_owned()]).contains(&"UpdateModuleSwitches"));
        assert!(local_methods(&["UpdateModuleSwitches".to_owned()]).contains(&"GetModuleSwitches"));
        assert!(!cluster_methods(&[]).contains(&"UpdateModuleSwitches"));
    }

    #[test]
    fn target_write_capabilities_require_their_own_revision_source() {
        for (list, create, update, delete, other) in [
            (
                "ListAuditTargets",
                "CreateAuditTarget",
                "UpdateAuditTarget",
                "DeleteAuditTarget",
                "UpdateNotificationTarget",
            ),
            (
                "ListNotificationTargets",
                "CreateNotificationTarget",
                "UpdateNotificationTarget",
                "DeleteNotificationTarget",
                "UpdateAuditTarget",
            ),
        ] {
            let methods = local_methods(&[list.to_owned()]);
            assert!(methods.contains(&create) && methods.contains(&other));
            assert!(!methods.contains(&update) && !methods.contains(&delete));
            for method in [create, update, delete] {
                assert!(local_methods(&[]).contains(&method));
                assert!(!cluster_methods(&[]).contains(&method));
                assert!(local_methods(&[method.to_owned()]).contains(&list));
            }
        }
    }

    #[test]
    fn plugin_versions_are_required_only_for_conditional_mutations() {
        let disabled = local_methods(&["GetPluginInstance".to_owned()]);
        assert!(disabled.contains(&"CreatePluginInstance"));
        assert!(disabled.contains(&"ListPluginInstances"));
        for method in ["UpdatePluginInstance", "DeletePluginInstance"] {
            assert!(local_methods(&[]).contains(&method));
            assert!(!disabled.contains(&method));
            assert!(local_methods(&[method.to_owned()]).contains(&"GetPluginInstance"));
            assert!(!cluster_methods(&[]).contains(&method));
        }
        assert!(!cluster_methods(&[]).contains(&"CreatePluginInstance"));
    }

    #[test]
    fn distributed_assignments_advertise_only_the_supported_shape() {
        let methods = vec!["CreateUser", "SetUserAccess"];
        assert_eq!(
            render_capabilities(methods.clone(), true, false)["features"],
            json!(["CREATE_USER_INITIAL_ACCESS"])
        );
        assert_eq!(
            render_capabilities(methods, false, false)["features"],
            json!(["USER_ACCESS_POLICIES_ONLY"])
        );
        assert!(
            render_capabilities(vec!["CreateUser"], false, false)
                .get("features")
                .is_none()
        );
    }

    #[test]
    fn site_writes_require_the_command_and_its_reads_on_every_peer() {
        let methods = cluster_methods(&[]);
        assert!(methods.contains(&"GetStorage"));
        for (command, read) in [
            ("UpdateSiteReplication", "GetSiteReplication"),
            ("UpdateReplicationSite", "GetSiteAdminEndpoint"),
            ("RotateSiteServiceAccount", "GetOperation"),
            ("AddReplicationSites", "GetSiteAdminEndpoint"),
            ("AddReplicationSites", "GetOperation"),
            ("RemoveReplicationSites", "GetSiteRemovalCapabilities"),
            ("RemoveReplicationSites", "GetOperation"),
            ("CreateSiteResync", "GetSiteResync"),
            ("CancelSiteResync", "GetSiteResync"),
        ] {
            assert!(methods.contains(&command));
            for missing in [command, read, "GetSiteReplication"] {
                let peer = peer_capabilities(&cluster_methods(&[missing.to_owned()]));
                let common = intersect_peer_methods(methods.clone(), &[peer]);
                assert!(!common.contains(&command), "{command} without {missing}");
                assert!(common.contains(&"GetStorage"));
            }
        }
    }

    #[test]
    fn optional_features_follow_the_final_method_intersection() {
        for (method, feature) in [
            ("CreateUser", "CREATE_USER_INITIAL_ACCESS"),
            ("ListBucketSummaries", "BUCKET_KIND_FILTER"),
            ("ListObjectEntries", "OBJECT_DELETED_VIEW"),
            ("GetSiteReplicationStatus", "SITE_DRIFT_PAGING"),
            ("CreateObjectZipDownload", "ZIP_PREFIX_SELECTION"),
        ] {
            assert_eq!(render_capabilities(vec![method], true, false)["features"], json!([feature]));
            let disabled = capabilities(true, &[method.to_owned()]);
            assert!(!disabled["features"].as_array().unwrap().contains(&json!(feature)));
        }
        for (read, list, feature) in [
            ("GetBucketLifecycle", "ListTiers", "CANDIDATE_PAGING"),
            ("GetBucketReplication", "ListReplicationTargets", "CANDIDATE_PAGING"),
            ("GetBucketNotifications", "ListNotificationTargets", "CANDIDATE_PAGING"),
            ("SaveBucketReplicationRule", "GetOperation", "SHARED_TARGET_CONFIRMATION"),
            ("GetModuleSwitches", "UpdateModuleSwitches", "MODULE_CONVERGENCE"),
        ] {
            assert_eq!(render_capabilities(vec![read, list], true, false)["features"], json!([feature]));
            for method in [read, list] {
                assert!(render_capabilities(vec![method], true, false).get("features").is_none());
            }
        }
        let peer = peer_capabilities(&cluster_methods(&["GetSiteReplicationStatus".to_owned()]));
        let negotiated = render_capabilities(intersect_peer_methods(cluster_methods(&[]), &[peer]), false, false);
        assert!(
            !negotiated["methods"]
                .as_array()
                .unwrap()
                .contains(&json!("GetSiteReplicationStatus"))
        );
        assert!(
            !negotiated["features"]
                .as_array()
                .unwrap()
                .contains(&json!("SITE_DRIFT_PAGING"))
        );
    }

    #[test]
    fn disabling_the_snapshot_or_every_section_removes_the_aggregate_feature() {
        for disabled in [
            vec!["GetClusterSnapshot".to_owned()],
            vec!["GetCluster".to_owned(), "GetStorage".to_owned(), "GetDataUsage".to_owned()],
        ] {
            let advertised = capabilities(true, &disabled);
            assert!(
                !advertised["methods"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|m| m == "GetClusterSnapshot")
            );
            assert_eq!(
                advertised["features"],
                json!([
                    "BUCKET_KIND_FILTER",
                    "BUCKET_QUOTA_REQUEST_ID",
                    "BUCKET_SETTINGS_NAVIGATION",
                    "BUCKET_SETTINGS_CORS_WRITE",
                    "BUCKET_SETTINGS_ENCRYPTION_WRITE",
                    "BUCKET_SETTINGS_POLICY_WRITE",
                    "BUCKET_SETTINGS_OBJECT_LOCK_WRITE",
                    "BUCKET_SETTINGS_VERSIONING_WRITE",
                    "CANDIDATE_PAGING",
                    "OBJECT_DELETED_VIEW",
                    "SHARED_TARGET_CONFIRMATION",
                    "SITE_DRIFT_PAGING",
                    "ZIP_PREFIX_SELECTION",
                    "MODULE_CONVERGENCE",
                    "CREATE_USER_INITIAL_ACCESS"
                ])
            );
        }
        assert_eq!(
            capabilities(true, &["GetCluster".to_owned()])["features"],
            json!([
                "CLUSTER_SECTIONS",
                "BUCKET_KIND_FILTER",
                "BUCKET_QUOTA_REQUEST_ID",
                "BUCKET_SETTINGS_NAVIGATION",
                "BUCKET_SETTINGS_CORS_WRITE",
                "BUCKET_SETTINGS_ENCRYPTION_WRITE",
                "BUCKET_SETTINGS_POLICY_WRITE",
                "BUCKET_SETTINGS_OBJECT_LOCK_WRITE",
                "BUCKET_SETTINGS_VERSIONING_WRITE",
                "CANDIDATE_PAGING",
                "OBJECT_DELETED_VIEW",
                "SHARED_TARGET_CONFIRMATION",
                "SITE_DRIFT_PAGING",
                "ZIP_PREFIX_SELECTION",
                "MODULE_CONVERGENCE",
                "CREATE_USER_INITIAL_ACCESS"
            ]),
        );
    }

    #[test]
    fn bucket_settings_write_discovery_requires_all_settings_methods() {
        assert_eq!(
            capabilities(true, &["GetBucketSettings".to_owned()])["features"],
            json!([
                "CLUSTER_SECTIONS",
                "BUCKET_KIND_FILTER",
                "BUCKET_QUOTA_REQUEST_ID",
                "CANDIDATE_PAGING",
                "OBJECT_DELETED_VIEW",
                "SHARED_TARGET_CONFIRMATION",
                "SITE_DRIFT_PAGING",
                "ZIP_PREFIX_SELECTION",
                "MODULE_CONVERGENCE",
                "CREATE_USER_INITIAL_ACCESS"
            ])
        );
        assert_eq!(
            capabilities(true, &["UpdateBucketSettings".to_owned()])["features"],
            json!([
                "CLUSTER_SECTIONS",
                "BUCKET_KIND_FILTER",
                "BUCKET_QUOTA_REQUEST_ID",
                "BUCKET_SETTINGS_NAVIGATION",
                "CANDIDATE_PAGING",
                "OBJECT_DELETED_VIEW",
                "SHARED_TARGET_CONFIRMATION",
                "SITE_DRIFT_PAGING",
                "ZIP_PREFIX_SELECTION",
                "MODULE_CONVERGENCE",
                "CREATE_USER_INITIAL_ACCESS"
            ])
        );
        assert_eq!(
            capabilities(true, &["ClearBucketSetting".to_owned()])["features"],
            json!([
                "CLUSTER_SECTIONS",
                "BUCKET_KIND_FILTER",
                "BUCKET_QUOTA_REQUEST_ID",
                "BUCKET_SETTINGS_NAVIGATION",
                "BUCKET_SETTINGS_OBJECT_LOCK_WRITE",
                "BUCKET_SETTINGS_VERSIONING_WRITE",
                "CANDIDATE_PAGING",
                "OBJECT_DELETED_VIEW",
                "SHARED_TARGET_CONFIRMATION",
                "SITE_DRIFT_PAGING",
                "ZIP_PREFIX_SELECTION",
                "MODULE_CONVERGENCE",
                "CREATE_USER_INITIAL_ACCESS"
            ])
        );
    }

    #[test]
    fn detail_views_require_all_aggregated_methods() {
        for (method, dependency) in [
            ("GetClusterSnapshot", "GetDataUsage"),
            ("ListExtensions", "GetRuntimeCapabilities"),
            ("GetHealSummary", "GetBackgroundHeal"),
            ("ListReplicationFailures", "GetReplicationMetrics"),
        ] {
            let published = |disabled: &[String]| {
                capabilities(true, disabled)["supportedViews"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|entry| entry["method"] == method && entry["views"] == json!(["DETAIL"]))
            };
            assert!(published(&[]), "{method}");
            assert!(!published(&[dependency.to_owned()]), "{method} depends on {dependency}");
        }
    }

    #[test]
    fn server_license_discovery_respects_peers_and_disabled_methods() {
        let all = cluster_methods(&[]);
        let import = "ImportServerLicense";
        let show = "GetServerLicense";
        assert!(all.contains(&show) && all.contains(&import));
        let reader = peer_capabilities(&cluster_methods(&[import.to_owned()]));
        let common = intersect_peer_methods(all, &[reader]);
        assert!(common.contains(&show));
        assert!(!common.contains(&import));
        assert!(!local_methods(&[show.to_owned()]).contains(&show));
    }

    #[test]
    fn cluster_transition_jobs_require_status_read_on_every_peer() {
        let all = cluster_methods(&[]);
        let peer = peer_capabilities(&all);
        let available = intersect_peer_methods(all.clone(), &[peer]);
        let no_read = peer_capabilities(&cluster_methods(&["GetTransitionJob".to_owned()]));
        let limited = intersect_peer_methods(all.clone(), &[no_read]);
        for method in ["GetTransitionJob", "CreateTransitionJob", "CancelTransitionJob"] {
            assert!(available.contains(&method), "{method}");
            assert!(!limited.contains(&method), "{method}");
        }
        assert!(!local_methods(&["GetTransitionJob".to_owned()]).contains(&"CreateTransitionJob"));
        assert!(!local_methods(&["GetTransitionJob".to_owned()]).contains(&"CancelTransitionJob"));
        for disabled in ["CreateTransitionJob", "CancelTransitionJob"] {
            let partial = peer_capabilities(&cluster_methods(&[disabled.to_owned()]));
            let common = intersect_peer_methods(all.clone(), &[partial]);
            assert!(common.contains(&"GetTransitionJob"));
            assert!(!common.contains(&disabled));
        }
    }

    #[test]
    fn active_sites_advertise_only_replicated_user_operations() {
        let mut methods = vec![
            "CreateUser",
            "DeleteUser",
            "SetUserAccess",
            "ResetUserSecret",
            "ReplacePolicyBindings",
            "RevokeAccessKeySessions",
        ];
        methods.retain(|method| !requires_inactive_site_replication(method));
        let doc = render_deployment_capabilities(methods, true, false, false, true);
        assert_eq!(
            doc["methods"],
            json!(["CreateUser", "DeleteUser", "SetUserAccess", "RevokeAccessKeySessions"])
        );
        assert!(doc.to_string().contains("USER_ACCESS_POLICIES_ONLY"));
        for method in ["EnableUser", "DisableUser"] {
            assert!(!cluster_methods(&["GetUser".into()]).contains(&method));
            let peer = peer_capabilities(&cluster_methods(&[method.to_owned()]));
            assert!(!intersect_peer_methods(cluster_methods(&[]), &[peer]).contains(&method));
        }
        assert!(!doc.to_string().contains("CREATE_USER_INITIAL_ACCESS"));
    }

    #[test]
    fn discovery_matches_the_openapi_contract() {
        use std::collections::BTreeSet;
        let doc: Value = serde_json::from_str(include_str!("../openapi.v5.json")).expect("v5 OpenAPI document");
        let paths = doc["paths"].as_object().unwrap();
        let mut declared: BTreeSet<_> = paths
            .values()
            .flat_map(|entry| entry.as_object().unwrap().values())
            .map(|operation| operation["operationId"].as_str().unwrap())
            .collect();
        let local = capabilities(true, &[]);
        let methods = local["methods"].as_array().unwrap();
        assert_eq!(
            declared.len(),
            paths.values().map(|entry| entry.as_object().unwrap().len()).sum::<usize>()
        );
        if !cfg!(feature = "bucket-engines") {
            assert!(declared.remove("GetKvOverview"));
            assert!(declared.remove("VerifyKvEntryRead"));
        }
        assert_eq!(declared.len(), methods.len());
        assert_eq!(declared, methods.iter().map(|method| method.as_str().unwrap()).collect());
        let views_by_method = local["supportedViews"].as_array().unwrap();
        for operation in paths.values().flat_map(|verbs| verbs.as_object().unwrap().values()) {
            if operation["parameters"]
                .as_array()
                .is_some_and(|parameters| parameters.iter().any(|parameter| parameter["name"] == "view"))
                && methods.contains(&operation["operationId"])
            {
                assert!(
                    views_by_method
                        .iter()
                        .any(|entry| entry["method"] == operation["operationId"]),
                    "missing view discovery for {}",
                    operation["operationId"]
                );
            }
        }
        for views in views_by_method {
            let method = paths
                .values()
                .flat_map(|verbs| verbs.as_object().unwrap().values())
                .find(|operation| operation["operationId"] == views["method"])
                .unwrap();
            let view = method["parameters"]
                .as_array()
                .unwrap()
                .iter()
                .find(|param| param["name"] == "view")
                .unwrap();
            assert_eq!(view["schema"]["enum"], views["views"]);
        }
    }
}
