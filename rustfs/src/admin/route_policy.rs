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

use rustfs_security_governance::{
    AdminActionRef, AdminRouteMatrixError, AdminRouteSpec, HttpMethod, PublicRouteKind, RouteRiskLevel,
    validate_admin_route_specs,
};

const ALL_ADMIN: AdminActionRef = AdminActionRef::new("AllAdminActions");
const ATTACH_POLICY: AdminActionRef = AdminActionRef::new("AttachPolicyAdminAction");
const CONFIG_UPDATE: AdminActionRef = AdminActionRef::new("ConfigUpdateAdminAction");
const TLS_CERTIFICATE_PUBLISH: AdminActionRef = AdminActionRef::new("TLSCertificatePublishAdminAction");
const TLS_CERTIFICATE_STATUS: AdminActionRef = AdminActionRef::new("TLSCertificateStatusAdminAction");
const CONSOLE_LOG: AdminActionRef = AdminActionRef::new("ConsoleLogAdminAction");
const COMMIT_TABLE: AdminActionRef = AdminActionRef::new("CommitTableAction");
const ISSUE_PLUGIN_ATTEMPT: AdminActionRef = AdminActionRef::new("IssuePluginAttemptAction");
const SUBMIT_PLUGIN_JOB: AdminActionRef = AdminActionRef::new("SubmitPluginJobAction");
const GET_PLUGIN_RUN: AdminActionRef = AdminActionRef::new("GetPluginRunAction");
const CANCEL_PLUGIN_RUN: AdminActionRef = AdminActionRef::new("CancelPluginRunAction");
const LIST_PLUGIN_RUNS: AdminActionRef = AdminActionRef::new("ListPluginRunsAction");
const REPLAY_PLUGIN_RUN: AdminActionRef = AdminActionRef::new("ReplayPluginRunAction");
const GET_PLUGIN_DELEGATION: AdminActionRef = AdminActionRef::new("GetPluginDelegationAction");
const CREATE_PLUGIN_DELEGATION: AdminActionRef = AdminActionRef::new("CreatePluginDelegationAction");
const REVOKE_PLUGIN_DELEGATION: AdminActionRef = AdminActionRef::new("RevokePluginDelegationAction");
const CREATE_POLICY: AdminActionRef = AdminActionRef::new("CreatePolicyAdminAction");
const ADD_USER_TO_GROUP: AdminActionRef = AdminActionRef::new("AddUserToGroupAdminAction");
const CREATE_USER: AdminActionRef = AdminActionRef::new("CreateUserAdminAction");
const CREATE_SERVICE_ACCOUNT: AdminActionRef = AdminActionRef::new("CreateServiceAccountAdminAction");
const CREATE_TABLE: AdminActionRef = AdminActionRef::new("CreateTableAction");
const DECOMMISSION: AdminActionRef = AdminActionRef::new("DecommissionAdminAction");
const DELETE_POLICY: AdminActionRef = AdminActionRef::new("DeletePolicyAdminAction");
const DELETE_TABLE: AdminActionRef = AdminActionRef::new("DeleteTableAction");
const DELETE_TABLE_NAMESPACE: AdminActionRef = AdminActionRef::new("DeleteTableNamespaceAction");
const DELETE_USER: AdminActionRef = AdminActionRef::new("DeleteUserAdminAction");
const DISABLE_GROUP: AdminActionRef = AdminActionRef::new("DisableGroupAdminAction");
const DISABLE_USER: AdminActionRef = AdminActionRef::new("DisableUserAdminAction");
const ENABLE_GROUP: AdminActionRef = AdminActionRef::new("EnableGroupAdminAction");
const ENABLE_USER: AdminActionRef = AdminActionRef::new("EnableUserAdminAction");
const EXPORT_BUCKET_METADATA: AdminActionRef = AdminActionRef::new("ExportBucketMetadataAction");
const EXPORT_IAM: AdminActionRef = AdminActionRef::new("ExportIAMAction");
const FORCE_UNLOCK: AdminActionRef = AdminActionRef::new("ForceUnlockAdminAction");
const GET_BUCKET_TARGET: AdminActionRef = AdminActionRef::new("GetBucketTargetAction");
const GET_BUCKET_ON_DEMAND_MIGRATION: AdminActionRef = AdminActionRef::new("GetBucketOnDemandMigrationAction");
const GET_GROUP: AdminActionRef = AdminActionRef::new("GetGroupAdminAction");
const GET_USER: AdminActionRef = AdminActionRef::new("GetUserAdminAction");
const GET_METRICS: AdminActionRef = AdminActionRef::new("GetMetricsAction");
const GET_POLICY: AdminActionRef = AdminActionRef::new("GetPolicyAdminAction");
const GET_REPLICATION_METRICS: AdminActionRef = AdminActionRef::new("GetReplicationMetricsAction");
const GET_TABLE: AdminActionRef = AdminActionRef::new("GetTableAction");
const GET_TABLE_BUCKET: AdminActionRef = AdminActionRef::new("GetTableBucketAction");
const GET_TABLE_CATALOG: AdminActionRef = AdminActionRef::new("GetTableCatalogAction");
const GET_TABLE_CREDENTIALS: AdminActionRef = AdminActionRef::new("GetTableCredentialsAction");
const GET_TABLE_LIFECYCLE: AdminActionRef = AdminActionRef::new("GetTableLifecycleAction");
const GET_TABLE_METADATA: AdminActionRef = AdminActionRef::new("GetTableMetadataAction");
const GET_TABLE_METADATA_LOCATION: AdminActionRef = AdminActionRef::new("GetTableMetadataLocationAction");
const GET_TABLE_NAMESPACE: AdminActionRef = AdminActionRef::new("GetTableNamespaceAction");
const HEAL: AdminActionRef = AdminActionRef::new("HealAdminAction");
const HEALTH_INFO: AdminActionRef = AdminActionRef::new("HealthInfoAdminAction");
const IMPORT_BUCKET_METADATA: AdminActionRef = AdminActionRef::new("ImportBucketMetadataAction");
const RECOVER_ORPHANED_BUCKET: AdminActionRef = AdminActionRef::new("RecoverOrphanedBucketAction");
const IMPORT_IAM: AdminActionRef = AdminActionRef::new("ImportIAMAction");
const INSPECT_DATA: AdminActionRef = AdminActionRef::new("InspectDataAction");
const KMS_BACKUP: AdminActionRef = AdminActionRef::new("kms:Backup");
const KMS_CLEAR_CACHE: AdminActionRef = AdminActionRef::new("kms:ClearCache");
const KMS_CONFIGURE: AdminActionRef = AdminActionRef::new("kms:Configure");
const KMS_DELETE_KEY: AdminActionRef = AdminActionRef::new("kms:DeleteKey");
const KMS_DESCRIBE_KEY: AdminActionRef = AdminActionRef::new("kms:DescribeKey");
const KMS_DISABLE_KEY: AdminActionRef = AdminActionRef::new("kms:DisableKey");
const KMS_ENABLE_KEY: AdminActionRef = AdminActionRef::new("kms:EnableKey");
const KMS_GENERATE_DATA_KEY: AdminActionRef = AdminActionRef::new("kms:GenerateDataKey");
const KMS_LIST_KEYS: AdminActionRef = AdminActionRef::new("kms:ListKeys");
const KMS_REKEY: AdminActionRef = AdminActionRef::new("kms:Rekey");
const KMS_RESTORE: AdminActionRef = AdminActionRef::new("kms:Restore");
const KMS_ROTATE_KEY: AdminActionRef = AdminActionRef::new("kms:RotateKey");
const KMS_SERVICE_CONTROL: AdminActionRef = AdminActionRef::new("kms:ServiceControl");
const KMS_TAG_RESOURCE: AdminActionRef = AdminActionRef::new("kms:TagResource");
const KMS_UNTAG_RESOURCE: AdminActionRef = AdminActionRef::new("kms:UntagResource");
const KMS_UPDATE_KEY_DESCRIPTION: AdminActionRef = AdminActionRef::new("kms:UpdateKeyDescription");
const LIST_GROUPS: AdminActionRef = AdminActionRef::new("ListGroupsAdminAction");
const LIST_TEMPORARY_ACCOUNTS: AdminActionRef = AdminActionRef::new("ListTemporaryAccountsAdminAction");
const LIST_TIER: AdminActionRef = AdminActionRef::new("ListTierAction");
const LIST_USER_POLICIES: AdminActionRef = AdminActionRef::new("ListUserPoliciesAdminAction");
const LIST_USERS: AdminActionRef = AdminActionRef::new("ListUsersAdminAction");
const MIGRATE_TABLE_CATALOG: AdminActionRef = AdminActionRef::new("MigrateTableCatalogAction");
const PROFILING: AdminActionRef = AdminActionRef::new("ProfilingAdminAction");
const REBALANCE: AdminActionRef = AdminActionRef::new("RebalanceAdminAction");
const REGISTER_TABLE: AdminActionRef = AdminActionRef::new("RegisterTableAction");
const REMOVE_SERVICE_ACCOUNT: AdminActionRef = AdminActionRef::new("RemoveServiceAccountAdminAction");
const REMOVE_USER_FROM_GROUP: AdminActionRef = AdminActionRef::new("RemoveUserFromGroupAdminAction");
const RUN_TABLE_MAINTENANCE: AdminActionRef = AdminActionRef::new("RunTableMaintenanceAction");
const SERVER_INFO: AdminActionRef = AdminActionRef::new("ServerInfoAdminAction");
const SERVICE_FREEZE: AdminActionRef = AdminActionRef::new("ServiceFreezeAdminAction");
const SERVICE_RESTART: AdminActionRef = AdminActionRef::new("ServiceRestartAdminAction");
const SERVICE_STOP: AdminActionRef = AdminActionRef::new("ServiceStopAdminAction");
const SERVER_UPDATE: AdminActionRef = AdminActionRef::new("ServerUpdateAdminAction");
const SET_BUCKET_QUOTA: AdminActionRef = AdminActionRef::new("SetBucketQuotaAdminAction");
const SET_BUCKET_TARGET: AdminActionRef = AdminActionRef::new("SetBucketTargetAction");
const SET_BUCKET_ON_DEMAND_MIGRATION: AdminActionRef = AdminActionRef::new("SetBucketOnDemandMigrationAction");
const SET_TABLE: AdminActionRef = AdminActionRef::new("SetTableAction");
const SET_TABLE_BUCKET: AdminActionRef = AdminActionRef::new("SetTableBucketAction");
const SET_TABLE_LIFECYCLE: AdminActionRef = AdminActionRef::new("SetTableLifecycleAction");
const SET_TABLE_METADATA_LOCATION: AdminActionRef = AdminActionRef::new("SetTableMetadataLocationAction");
const SET_TABLE_NAMESPACE: AdminActionRef = AdminActionRef::new("SetTableNamespaceAction");
const UPDATE_TABLE_NAMESPACE_PROPERTIES: AdminActionRef = AdminActionRef::new("UpdateTableNamespacePropertiesAction");
const SET_TIER: AdminActionRef = AdminActionRef::new("SetTierAction");
const SITE_REPLICATION_ADD: AdminActionRef = AdminActionRef::new("SiteReplicationAddAction");
const SITE_REPLICATION_INFO: AdminActionRef = AdminActionRef::new("SiteReplicationInfoAction");
const SITE_REPLICATION_OPERATION: AdminActionRef = AdminActionRef::new("SiteReplicationOperationAction");
const SITE_REPLICATION_REMOVE: AdminActionRef = AdminActionRef::new("SiteReplicationRemoveAction");
const SITE_REPLICATION_RESYNC: AdminActionRef = AdminActionRef::new("SiteReplicationResyncAction");
const STORAGE_INFO: AdminActionRef = AdminActionRef::new("StorageInfoAdminAction");
// MinIO admin compat: batch jobs and replication diff.
const START_BATCH_JOB: AdminActionRef = AdminActionRef::new("StartBatchJobAction");
const LIST_BATCH_JOBS: AdminActionRef = AdminActionRef::new("ListBatchJobsAction");
const DESCRIBE_BATCH_JOB: AdminActionRef = AdminActionRef::new("DescribeBatchJobAction");
const CANCEL_BATCH_JOB: AdminActionRef = AdminActionRef::new("CancelBatchJobAction");
const REPLICATION_DIFF: AdminActionRef = AdminActionRef::new("ReplicationDiff");
const REPAIR_REPLICATION_METADATA: AdminActionRef = AdminActionRef::new("RepairReplicationMetadata");
const TOP_LOCKS: AdminActionRef = AdminActionRef::new("TopLocksAdminAction");
const TRACE: AdminActionRef = AdminActionRef::new("TraceAdminAction");

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeferredRoutePolicyReason {
    ContextualAuthorization,
    CredentialOnly,
    MultipleActions,
    NotImplemented,
    S3Action,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DeferredAdminRoutePolicy {
    method: HttpMethod,
    path: &'static str,
    reason: DeferredRoutePolicyReason,
}

impl DeferredAdminRoutePolicy {
    pub const fn new(method: HttpMethod, path: &'static str, reason: DeferredRoutePolicyReason) -> Self {
        Self { method, path, reason }
    }

    pub const fn method(self) -> HttpMethod {
        self.method
    }

    pub const fn path(self) -> &'static str {
        self.path
    }

    pub const fn reason(self) -> DeferredRoutePolicyReason {
        self.reason
    }
}

// Keep the access class and risk explicit on every row. Prefixes are joined at
// compile time so the inventory remains a flat, ordered slice of static paths.
macro_rules! route_policies {
    ($($prefix:literal { $($kind:ident $method:ident $path:literal => $access:expr, $risk:ident;)+ })+) => {
        &[$($(
            AdminRouteSpec::$kind(HttpMethod::$method, concat!($prefix, $path), $access, RouteRiskLevel::$risk),
        )+)+]
    };
}

pub const ADMIN_ROUTE_POLICY_SPECS: &[AdminRouteSpec] = route_policies! {
    "" {
        public Get "/health" => PublicRouteKind::Health, Normal;
        public Head "/health" => PublicRouteKind::Health, Normal;
        public Get "/health/ready" => PublicRouteKind::Health, Normal;
        public Head "/health/ready" => PublicRouteKind::Health, Normal;
        public Post "/" => PublicRouteKind::StsFormPost, Sensitive;
        admin Get "/profile/cpu" => PROFILING, High;
        admin Get "/profile/memory" => PROFILING, High;
    }
    "/rustfs/admin" {
        admin Get "/peer/v5/siteReplication/removalCapabilities" => SITE_REPLICATION_REMOVE, Sensitive;
        admin Put "/peer/v5/siteReplication/removeMember" => SITE_REPLICATION_REMOVE, High;
        admin Get "/peer/v5/siteReplication/metadata" => SITE_REPLICATION_INFO, Sensitive;
        admin Post "/peer/v5/siteReplication/speedTest" => SITE_REPLICATION_OPERATION, High;
        admin Put "/peer/v5/siteReplication/join" => SITE_REPLICATION_ADD, High;
        admin Put "/peer/v5/siteReplication/bucketOperations" => SITE_REPLICATION_OPERATION, High;
        admin Put "/peer/v5/siteReplication/iamItem" => SITE_REPLICATION_OPERATION, High;
        admin Put "/peer/v5/siteReplication/bucketMetadata" => SITE_REPLICATION_OPERATION, High;
        admin Get "/peer/v5/siteReplication/identityProviderSettings" => SITE_REPLICATION_ADD, High;
        admin Put "/peer/v5/siteReplication/editCapabilities" => SITE_REPLICATION_OPERATION, High;
        admin Put "/peer/v5/siteReplication/edit" => SITE_REPLICATION_OPERATION, High;
        admin Put "/peer/v5/siteReplication/remove" => SITE_REPLICATION_REMOVE, High;
        public Get "/auth/v5/oidc/providers" => PublicRouteKind::OidcBootstrap, Sensitive;
        public Get "/auth/v5/oidc/authorize/{provider_id}" => PublicRouteKind::OidcBootstrap, Sensitive;
        public Get "/auth/v5/oidc/callback/{provider_id}" => PublicRouteKind::OidcBootstrap, Sensitive;
        public Get "/auth/v5/oidc/logout" => PublicRouteKind::OidcBootstrap, Sensitive;
        public Post "/auth/v5/oidc/backchannel-logout/{provider_id}" => PublicRouteKind::OidcBootstrap, High;
        admin Get "/media/v5/replicaRepair" => REPLICATION_DIFF, Sensitive;
        admin Post "/media/v5/replicaRepair" => REPAIR_REPLICATION_METADATA, High;
        admin Post "/media/v5/speedTest" => HEALTH_INFO, High;
        admin Get "/media/v5/speedTest" => HEALTH_INFO, High;
        admin Get "/media/v5/inspectData" => INSPECT_DATA, High;
        admin Post "/media/v5/inspectData" => INSPECT_DATA, High;
        admin Get "/v5/runtimeCapabilities" => SERVER_INFO, Sensitive;
        admin Get "/v5/releaseInfo" => SERVER_INFO, Sensitive;
        admin Get "/v5/moduleSwitches" => SERVER_INFO, Sensitive;
        admin Patch "/v5/moduleSwitches" => CONFIG_UPDATE, High;
        admin Patch "/v5/storageUnits" => CONFIG_UPDATE, High;
        admin Get "/v5/configSections/{section}" => CONFIG_UPDATE, High;
        admin Get "/v5/configSchemas/{schema}" => CONFIG_UPDATE, High;
        admin Patch "/v5/configSections/{section}" => CONFIG_UPDATE, High;
        admin Post "/v5/configSections/{section}:reset" => CONFIG_UPDATE, High;
        admin Get "/v5/configRevisions" => CONFIG_UPDATE, High;
        admin Get "/v5/configuration/directives" => CONFIG_UPDATE, High;
        admin Put "/v5/configuration/directives" => CONFIG_UPDATE, High;
        admin Get "/v5/deleteResidueInspection" => HEAL, Sensitive;
        admin Get "/media/v5/realtime" => GET_METRICS, Sensitive;
        admin Get "/v5/configuration" => CONFIG_UPDATE, High;
        admin Patch "/v5/configuration" => CONFIG_UPDATE, High;
        admin Post "/v5/configRevisions/{revision}:restore" => CONFIG_UPDATE, High;
        admin Post "/v5/configRevisions:purge" => CONFIG_UPDATE, High;
        admin Get "/v5/extensions" => SERVER_INFO, Sensitive;
        admin Get "/v5/extensionInstances" => GET_BUCKET_TARGET, Sensitive;
        admin Get "/v5/plugins" => SERVER_INFO, Sensitive;
        admin Get "/v5/pluginInstances" => GET_BUCKET_TARGET, Sensitive;
        admin Get "/v5/pluginInstances/{instance}" => GET_BUCKET_TARGET, Sensitive;
        admin Post "/v5/pluginInstances" => SET_BUCKET_TARGET, High;
        admin Patch "/v5/pluginInstances/{instance}" => SET_BUCKET_TARGET, High;
        admin Delete "/v5/pluginInstances/{instance}" => SET_BUCKET_TARGET, High;
        admin Get "/v5/auditTargets" => GET_BUCKET_TARGET, Sensitive;
        admin Get "/v5/notificationTargets" => GET_BUCKET_TARGET, Sensitive;
        admin Post "/v5/auditTargets" => SET_BUCKET_TARGET, High;
        admin Patch "/v5/auditTargets/{target}" => SET_BUCKET_TARGET, High;
        admin Delete "/v5/auditTargets/{target}" => SET_BUCKET_TARGET, High;
        admin Post "/v5/notificationTargets" => SET_BUCKET_TARGET, High;
        admin Patch "/v5/notificationTargets/{target}" => SET_BUCKET_TARGET, High;
        admin Delete "/v5/notificationTargets/{target}" => SET_BUCKET_TARGET, High;
        admin Get "/v5/notificationTargets/{target}/subscriptions" => GET_BUCKET_TARGET, Sensitive;
        admin Get "/v5/tiers" => LIST_TIER, Sensitive;
        admin Get "/v5/tiers/{tier}/deletionCheck" => LIST_TIER, Sensitive;
        admin Get "/v5/users" => LIST_USERS, Sensitive;
        admin Post "/v5/users" => CREATE_USER, High;
        admin Post "/v5/users/{user}:resetSecret" => CREATE_USER, High;
        admin Delete "/v5/users/{user}" => DELETE_USER, High;
        admin Post "/v5/users/{user}:resetMfa" => ENABLE_USER, High;
        admin Post "/v5/users/{user}:enable" => ENABLE_USER, High;
        admin Post "/v5/users/{user}:disable" => DISABLE_USER, High;
        admin Get "/v5/users/{user}/mfa" => GET_USER, Sensitive;
        admin Get "/v5/oidcRuntime" => SERVER_INFO, Sensitive;
        admin Get "/v5/identityProviders" => SERVER_INFO, Sensitive;
        admin Get "/v5/identityProviders/{provider}" => SERVER_INFO, Sensitive;
        admin Post "/v5/identityProviders" => CONFIG_UPDATE, High;
        admin Patch "/v5/identityProviders/{provider}" => CONFIG_UPDATE, High;
        admin Delete "/v5/identityProviders/{provider}" => CONFIG_UPDATE, High;
        admin Post "/v5/identityProviders:validate" => SERVER_INFO, Sensitive;
        admin Post "/v5/identityProviders/{provider}:revokeTokens" => REMOVE_SERVICE_ACCOUNT, High;
        admin Post "/v5/policyBindings:batchReplace" => ATTACH_POLICY, High;
        admin Post "/v5/iamImports" => IMPORT_IAM, High;
        admin Post "/v5/users:batchDelete" => DELETE_USER, High;
        admin Get "/v5/groups" => LIST_GROUPS, Sensitive;
        admin Post "/v5/groups" => ADD_USER_TO_GROUP, High;
        admin Get "/v5/groups/{group}" => GET_GROUP, Sensitive;
        admin Delete "/v5/groups/{group}" => REMOVE_USER_FROM_GROUP, High;
        admin Post "/v5/groups/{group}:addMembers" => ADD_USER_TO_GROUP, High;
        admin Post "/v5/groups/{group}:removeMembers" => REMOVE_USER_FROM_GROUP, High;
        admin Post "/v5/groups/{group}:enable" => ENABLE_GROUP, High;
        admin Post "/v5/groups/{group}:disable" => DISABLE_GROUP, High;
        admin Get "/v5/policies" => LIST_USER_POLICIES, Sensitive;
        admin Post "/v5/policyBindings:attach" => ATTACH_POLICY, High;
        admin Post "/v5/policyBindings:detach" => ATTACH_POLICY, High;
        admin Post "/v5/policyBindings:replace" => ATTACH_POLICY, High;
        admin Post "/v5/policies" => CREATE_POLICY, High;
        admin Patch "/v5/policies/{policy}" => CREATE_POLICY, High;
        admin Delete "/v5/policies/{policy}" => DELETE_POLICY, High;
        admin Get "/v5/policies/{policy}" => GET_POLICY, Sensitive;
        admin Get "/v5/cluster" => SERVER_INFO, Sensitive;
        admin Get "/v5/serverLicense" => SERVER_INFO, Sensitive;
        admin Post "/v5/serverLicense:import" => CONFIG_UPDATE, High;
        admin Post "/v5/pools:checkConfig" => DECOMMISSION, High;
        admin Post "/v5/pools:enterMaintenance" => DECOMMISSION, High;
        admin Post "/v5/pools:exitMaintenance" => DECOMMISSION, High;
        admin Post "/v5/pools:preflightReload" => DECOMMISSION, High;
        admin Post "/v5/pools:reload" => DECOMMISSION, High;
        admin Post "/v5/nodes/{node}:restart" => SERVICE_RESTART, High;
        admin Post "/v5/nodes/{node}:stop" => SERVICE_STOP, High;
        admin Post "/v5/nodes/{node}:freeze" => SERVICE_FREEZE, High;
        admin Post "/v5/nodes/{node}:unfreeze" => SERVICE_FREEZE, High;
        admin Post "/v5/objectDataCache:flush" => CONFIG_UPDATE, High;
        admin Post "/v5/scanner:resetCycle" => CONFIG_UPDATE, High;
        admin Post "/v5/scanner:resetUsage" => CONFIG_UPDATE, High;
        admin Post "/v5/decommissions" => DECOMMISSION, High;
        admin Post "/v5/decommissions/{decommission}:cancel" => DECOMMISSION, High;
        admin Post "/v5/decommissions/{decommission}:clear" => DECOMMISSION, High;
        admin Post "/v5/cluster:startRebalance" => REBALANCE, High;
        admin Post "/v5/speedTests" => HEALTH_INFO, High;
        admin Post "/v5/diagnosticReports" => HEALTH_INFO, High;
        admin Post "/v5/healJobs" => HEAL, High;
        admin Get "/v5/healJobs/{job}" => HEAL, Sensitive;
        admin Post "/v5/healJobs/{job}:cancel" => HEAL, High;
        admin Get "/v5/healResponsibilities" => HEAL, Sensitive;
        admin Get "/v5/nodes/{node}/healResponsibilities" => HEAL, Sensitive;
        admin Get "/v5/nodes/{node}/healResponsibilities/{responsibility}" => HEAL, Sensitive;
        admin Post "/v5/healResponsibilities/{responsibility}:refresh" => HEAL, High;
        admin Post "/v5/healResponsibilities/{responsibility}:recheck" => HEAL, High;
        admin Post "/v5/healResponsibilities/{responsibility}:acceptUnverifiedRisk" => HEAL, High;
        admin Post "/v5/nodes/{node}/healResponsibilities/{responsibility}:refresh" => HEAL, High;
        admin Post "/v5/nodes/{node}/healResponsibilities/{responsibility}:recheck" => HEAL, High;
        admin Post "/v5/nodes/{node}/healResponsibilities/{responsibility}:acceptUnverifiedRisk" => HEAL, High;
        admin Get "/v5/topLocks" => TOP_LOCKS, Sensitive;
        admin Get "/v5/locks" => TOP_LOCKS, Sensitive;
        admin Post "/v5/locks/{lock}:forceUnlock" => FORCE_UNLOCK, High;
        admin Get "/v5/deleteResidues" => HEAL, Sensitive;
        admin Get "/v5/deleteResidues/{residue}" => HEAL, Sensitive;
        admin Post "/v5/deleteResidues/{residue}:discard" => HEAL, High;
        admin Get "/v5/logEntries" => CONSOLE_LOG, Sensitive;
        admin Get "/v5/traceEntries" => TRACE, Sensitive;
        admin Get "/v5/metricSamples" => GET_METRICS, Sensitive;
        admin Get "/v5/rebalance" => REBALANCE, Sensitive;
        admin Get "/v5/kms" => KMS_SERVICE_CONTROL, Sensitive;
        admin Post "/v5/kms:configure" => KMS_CONFIGURE, High;
        admin Post "/v5/kms:reconfigure" => KMS_CONFIGURE, High;
        admin Post "/v5/kms:start" => KMS_SERVICE_CONTROL, High;
        admin Post "/v5/kms:stop" => KMS_SERVICE_CONTROL, High;
        admin Post "/v5/kms:reload" => KMS_SERVICE_CONTROL, High;
        admin Post "/v5/kms:clearCache" => KMS_CLEAR_CACHE, High;
        admin Get "/v5/kms/status" => KMS_SERVICE_CONTROL, Sensitive;
        admin Get "/v5/kms/config" => KMS_CONFIGURE, Sensitive;
        admin Patch "/v5/kms/config" => KMS_CONFIGURE, High;
        admin Get "/v5/kmsKeys" => KMS_LIST_KEYS, Sensitive;
        admin Get "/v5/kmsKeys/{key}" => KMS_DESCRIBE_KEY, Sensitive;
        admin Post "/v5/kmsKeys" => KMS_CONFIGURE, High;
        admin Patch "/v5/kmsKeys/{key}" => KMS_UPDATE_KEY_DESCRIPTION, High;
        admin Post "/v5/kmsKeys/{key}:addTags" => KMS_TAG_RESOURCE, High;
        admin Post "/v5/kmsKeys/{key}:removeTags" => KMS_UNTAG_RESOURCE, High;
        admin Post "/v5/kmsKeys/{key}:enable" => KMS_ENABLE_KEY, High;
        admin Post "/v5/kmsKeys/{key}:disable" => KMS_DISABLE_KEY, High;
        admin Post "/v5/kmsKeys/{key}:scheduleDeletion" => KMS_DELETE_KEY, High;
        admin Post "/v5/kmsKeys/{key}:cancelDeletion" => KMS_DELETE_KEY, High;
        admin Post "/v5/kmsKeys/{key}:rotate" => KMS_ROTATE_KEY, High;
        admin Post "/v5/kmsKeys/{key}:destroy" => KMS_DELETE_KEY, Critical;
        admin Post "/v5/kmsKeys/{key}:generateDataKey" => KMS_GENERATE_DATA_KEY, High;
        admin Get "/v5/kms/backupStatus" => KMS_BACKUP, Sensitive;
        admin Post "/v5/pluginDelegations" => CREATE_PLUGIN_DELEGATION, High;
        admin Get "/v5/pluginDelegations/{delegation}" => GET_PLUGIN_DELEGATION, Sensitive;
        admin Post "/v5/pluginDelegations/{delegation}:revoke" => REVOKE_PLUGIN_DELEGATION, High;
        admin Post "/v5/pluginDelegations/{delegation}:issueAttempt" => ISSUE_PLUGIN_ATTEMPT, High;
        admin Post "/v5/pluginDelegations/{delegation}/runs" => SUBMIT_PLUGIN_JOB, High;
        admin Get "/v5/pluginDelegations/{delegation}/runs/{run}" => GET_PLUGIN_RUN, Sensitive;
        admin Get "/v5/pluginDelegations/{delegation}/runs" => LIST_PLUGIN_RUNS, Sensitive;
        admin Get "/v5/pluginDelegations/{delegation}/runs/{run}/events" => LIST_PLUGIN_RUNS, Sensitive;
        admin Post "/v5/pluginDelegations/{delegation}/runs/{run}:cancel" => CANCEL_PLUGIN_RUN, Sensitive;
        admin Post "/v5/pluginDelegations/{delegation}/runs/{run}:replay" => REPLAY_PLUGIN_RUN, Sensitive;
        admin Get "/v5/gatewayKeyInventory" => INSPECT_DATA, High;
        admin Post "/v5/inspectionArchives" => INSPECT_DATA, High;
        admin Get "/v5/tlsCertificate" => TLS_CERTIFICATE_STATUS, Sensitive;
        admin Post "/v5/tlsCertificate:publish" => TLS_CERTIFICATE_PUBLISH, High;
        admin Get "/v5/kms/rekeyStatus" => KMS_REKEY, Sensitive;
        admin Get "/v5/kms/localBackupStatus" => KMS_BACKUP, Sensitive;
        admin Post "/v5/kmsLocalBackups" => KMS_BACKUP, High;
        admin Post "/v5/kmsLocalRestores:validate" => KMS_RESTORE, Sensitive;
        admin Post "/v5/kmsLocalRestores" => KMS_RESTORE, High;
        admin Post "/v5/kmsLocalRestores:abort" => KMS_RESTORE, High;
        admin Post "/v5/kmsBackups" => KMS_BACKUP, High;
        admin Post "/v5/kmsRestores:validate" => KMS_RESTORE, Sensitive;
        admin Post "/v5/kmsRestores" => KMS_RESTORE, High;
        admin Post "/v5/kmsRestores/{restore}:abort" => KMS_RESTORE, High;
        admin Post "/v5/kms:rekey" => KMS_REKEY, High;
        admin Get "/v5/storage" => STORAGE_INFO, Sensitive;
        admin Get "/v5/healthReport" => HEALTH_INFO, Sensitive;
        admin Get "/v5/backgroundHeal" => HEAL, Sensitive;
        admin Get "/v5/healSummary" => HEAL, Sensitive;
        admin Get "/v5/replacementRecovery" => HEAL, Sensitive;
        admin Get "/v5/objectDataCache" => SERVER_INFO, Sensitive;
        admin Get "/v5/profilingStatus" => PROFILING, High;
        admin Post "/v5/profiles" => PROFILING, High;
        admin Post "/v5/profiles/{profile}:stop" => PROFILING, High;
        admin Get "/v5/tlsDiagnostics" => PROFILING, High;
        admin Get "/v5/scanner" => SERVER_INFO, Sensitive;
        admin Get "/v5/scanner/progress" => SERVER_INFO, Sensitive;
        admin Get "/v5/scanner/config" => SERVER_INFO, Sensitive;
        admin Put "/v5/scanner/config" => CONFIG_UPDATE, High;
        admin Get "/v5/expiryStatus" => SERVER_INFO, Sensitive;
        admin Get "/v5/usageRecoveryIntents/{intent}" => CONFIG_UPDATE, High;
        admin Get "/v5/siteReplication" => SITE_REPLICATION_INFO, Sensitive;
        admin Get "/v5/siteReplication/status" => SITE_REPLICATION_INFO, Sensitive;
        admin Get "/v5/siteResyncs/{resync}" => SITE_REPLICATION_RESYNC, Sensitive;
        admin Get "/v3/is-admin" => ALL_ADMIN, Sensitive;
        admin Get "/v3/list-users" => LIST_USERS, Sensitive;
        admin Delete "/v3/remove-user" => DELETE_USER, High;
        // Resetting somebody else's secret key is the same capability as creating
        // them, so it carries the same action.
        admin Put "/v3/set-user-secret-key" => CREATE_USER, High;
        admin Get "/v3/user/mfa" => GET_USER, Sensitive;
        // Clearing another identity's second factor is break-glass: whoever can
        // re-enable a disabled account can already take the identity over, so this
        // shares that action rather than inventing a weaker one.
        admin Delete "/v3/user/mfa" => ENABLE_USER, High;
        admin Get "/v3/groups" => LIST_GROUPS, Sensitive;
        admin Get "/v3/group" => GET_GROUP, Sensitive;
        admin Delete "/v3/group/{group}" => REMOVE_USER_FROM_GROUP, High;
        admin Get "/v3/temporary-account-info" => LIST_TEMPORARY_ACCOUNTS, Sensitive;
        admin Get "/v5/temporaryAccounts/{temporary_account}" => LIST_TEMPORARY_ACCOUNTS, Sensitive;
        admin Post "/v5/serviceAccounts" => CREATE_SERVICE_ACCOUNT, High;
        admin Post "/v5/serviceAccounts:issue" => CREATE_SERVICE_ACCOUNT, High;
        admin Put "/v3/add-service-accounts" => CREATE_SERVICE_ACCOUNT, High;
        admin Put "/v3/add-service-account" => CREATE_SERVICE_ACCOUNT, High;
        admin Get "/v3/export-iam" => EXPORT_IAM, High;
        admin Put "/v3/import-iam" => IMPORT_IAM, High;
        admin Put "/v3/import-iam-v2" => IMPORT_IAM, High;
        admin Post "/v3/revoke-tokens/{user_provider}" => REMOVE_SERVICE_ACCOUNT, High;
        admin Get "/v3/idp-config/{idp_type}" => SERVER_INFO, Sensitive;
        admin Get "/v3/idp-config/{idp_type}/{name}" => SERVER_INFO, Sensitive;
        admin Put "/v3/idp-config/{idp_type}/{name}" => CONFIG_UPDATE, High;
        admin Post "/v3/idp-config/{idp_type}/{name}" => CONFIG_UPDATE, High;
        admin Delete "/v3/idp-config/{idp_type}/{name}" => CONFIG_UPDATE, High;
        admin Put "/v3/idp/ldap/add-service-account" => CREATE_SERVICE_ACCOUNT, High;
        admin Post "/v3/idp/ldap/policy/{operation}" => ATTACH_POLICY, High;
        admin Get "/v3/list-canned-policies" => LIST_USER_POLICIES, Sensitive;
        admin Get "/v3/info-canned-policy" => GET_POLICY, Sensitive;
        admin Put "/v3/add-canned-policy" => CREATE_POLICY, High;
        admin Delete "/v3/remove-canned-policy" => DELETE_POLICY, High;
        admin Put "/v3/set-user-or-group-policy" => ATTACH_POLICY, High;
        admin Put "/v3/set-policy" => ATTACH_POLICY, High;
        admin Post "/v3/idp/builtin/policy/attach" => ATTACH_POLICY, High;
        admin Post "/v3/idp/builtin/policy/detach" => ATTACH_POLICY, High;
        admin Get "/v3/target/list" => GET_BUCKET_TARGET, Sensitive;
        admin Put "/v3/target/{target_type}/{target_name}" => SET_BUCKET_TARGET, High;
        admin Delete "/v3/target/{target_type}/{target_name}" => SET_BUCKET_TARGET, High;
        admin Delete "/v3/target/{target_type}/{target_name}/reset" => SET_BUCKET_TARGET, High;
        admin Get "/v3/target/arns" => GET_BUCKET_TARGET, Sensitive;
        admin Get "/v3/target/{target_type}/{target_name}/subscriptions" => GET_BUCKET_TARGET, Sensitive;
        admin Get "/v3/info" => SERVER_INFO, Sensitive;
        admin Get "/v3/storageinfo" => STORAGE_INFO, Sensitive;
        admin Get "/v3/realtime" => GET_METRICS, Sensitive;
        admin Get "/v3/object-data-cache/stats" => SERVER_INFO, Sensitive;
        admin Post "/v3/object-data-cache/flush" => CONFIG_UPDATE, High;
        admin Post "/v3/pools/decommission" => DECOMMISSION, High;
        admin Post "/v3/pools/maintenance/enter" => DECOMMISSION, High;
        admin Post "/v3/pools/maintenance/exit" => DECOMMISSION, High;
        admin Post "/v3/pools/config/check" => DECOMMISSION, High;
        admin Post "/v3/pools/preflight" => DECOMMISSION, High;
        admin Post "/v3/pools/reload" => DECOMMISSION, High;
        admin Post "/v3/pools/cancel" => DECOMMISSION, High;
        admin Post "/v3/pools/clear" => DECOMMISSION, High;
        admin Post "/v3/rebalance/start" => REBALANCE, High;
        admin Get "/v3/rebalance/status" => REBALANCE, Sensitive;
        admin Post "/v3/rebalance/stop" => REBALANCE, High;
        admin Post "/v3/heal/" => HEAL, High;
        admin Post "/v3/heal/{bucket}" => HEAL, High;
        admin Post "/v3/heal/{bucket}/{*prefix}" => HEAL, High;
        admin Post "/v3/background-heal/status" => HEAL, High;
        admin Get "/v4/heal/mrf/cluster" => HEAL, Sensitive;
        admin Get "/v4/heal/mrf/cluster/responsibilities" => HEAL, Sensitive;
        admin Get "/v4/heal/mrf/cluster/responsibilities/{node_id}/{id}" => HEAL, Sensitive;
        admin Post "/v4/heal/mrf/cluster/responsibilities/actions" => HEAL, High;
        admin Get "/v4/heal/mrf/responsibilities" => HEAL, Sensitive;
        admin Post "/v4/heal/mrf/responsibilities/actions" => HEAL, High;
        admin Get "/v4/heal/delete-residue" => HEAL, Sensitive;
        admin Get "/v4/heal/delete-residue/inspect" => HEAL, Sensitive;
        admin Post "/v4/heal/delete-residue/discard" => HEAL, High;
        admin Get "/v4/heal/replacement-recovery" => HEAL, Sensitive;
        admin Get "/v3/tier" => LIST_TIER, Sensitive;
        admin Get "/v3/tier-stats" => LIST_TIER, Sensitive;
        admin Get "/v3/tier/{tier}" => LIST_TIER, Sensitive;
        admin Get "/v3/tier/{tier}/deletion-check" => LIST_TIER, Sensitive;
        admin Post "/v3/tier/{tier}/cleanup-retry" => SET_TIER, High;
        admin Get "/v3/tier/{tier}/mutation" => LIST_TIER, Sensitive;
        admin Get "/v3/tier/{tier}/mutations/{mutation_id}" => LIST_TIER, Sensitive;
        admin Delete "/v3/tier/{tier}/mutations/{mutation_id}" => SET_TIER, High;
        admin Delete "/v3/tier/{tiername}" => SET_TIER, High;
        admin Put "/v3/tier" => SET_TIER, High;
        admin Post "/v3/tier/{tiername}" => SET_TIER, High;
        admin Post "/v3/tier/clear" => SET_TIER, High;
        admin Put "/v3/set-bucket-quota" => SET_BUCKET_QUOTA, High;
        admin Put "/v3/quota/{bucket}" => SET_BUCKET_QUOTA, High;
        admin Delete "/v3/quota/{bucket}" => SET_BUCKET_QUOTA, High;
        admin Patch "/v5/buckets/{bucket}/quota" => SET_BUCKET_QUOTA, High;
        admin Post "/v5/buckets/{bucket}/quota:clear" => SET_BUCKET_QUOTA, High;
        admin Post "/v3/quota-migration" => SET_BUCKET_QUOTA, High;
        admin Put "/v3/bucket-durability/{bucket}" => CONFIG_UPDATE, High;
        admin Get "/v3/bucket-durability/{bucket}" => CONFIG_UPDATE, Sensitive;
        admin Delete "/v3/bucket-durability/{bucket}" => CONFIG_UPDATE, High;
        admin Put "/v3/bucket-etag/{bucket}" => CONFIG_UPDATE, High;
        admin Get "/v3/bucket-etag/{bucket}" => CONFIG_UPDATE, Sensitive;
        admin Delete "/v3/bucket-etag/{bucket}" => CONFIG_UPDATE, High;
        admin Put "/v3/on-demand-migration/{bucket}" => SET_BUCKET_ON_DEMAND_MIGRATION, High;
        admin Get "/v3/on-demand-migration/{bucket}" => GET_BUCKET_ON_DEMAND_MIGRATION, Sensitive;
        admin Delete "/v3/on-demand-migration/{bucket}" => SET_BUCKET_ON_DEMAND_MIGRATION, High;
        admin Get "/v3/on-demand-migration/{bucket}/status" => GET_BUCKET_ON_DEMAND_MIGRATION, Sensitive;
        admin Post "/v3/on-demand-migration/{bucket}/backfill" => SET_BUCKET_ON_DEMAND_MIGRATION, High;
        admin Get "/v3/on-demand-migration/{bucket}/backfill" => GET_BUCKET_ON_DEMAND_MIGRATION, Sensitive;
        admin Get "/v5/buckets/{bucket}/migration" => GET_BUCKET_ON_DEMAND_MIGRATION, Sensitive;
        admin Get "/v5/buckets/{bucket}/migrationStatus" => GET_BUCKET_ON_DEMAND_MIGRATION, Sensitive;
        admin Get "/v5/buckets/{bucket}/backfill" => GET_BUCKET_ON_DEMAND_MIGRATION, Sensitive;
        admin Post "/v5/buckets/{bucket}/backfill:cancel" => SET_BUCKET_ON_DEMAND_MIGRATION, High;
        admin Patch "/v5/buckets/{bucket}/migration" => SET_BUCKET_ON_DEMAND_MIGRATION, High;
        admin Post "/v5/buckets/{bucket}/migration:reset" => SET_BUCKET_ON_DEMAND_MIGRATION, High;
        admin Post "/v5/buckets/{bucket}/backfill:start" => SET_BUCKET_ON_DEMAND_MIGRATION, High;
        admin Get "/v5/buckets/{bucket}/durability" => CONFIG_UPDATE, Sensitive;
        admin Patch "/v5/buckets/{bucket}/durability" => CONFIG_UPDATE, High;
        admin Post "/v5/buckets/{bucket}/durability:reset" => CONFIG_UPDATE, High;
        admin Get "/v5/buckets/{bucket}/etagConfig" => CONFIG_UPDATE, Sensitive;
        admin Patch "/v5/buckets/{bucket}/etagConfig" => CONFIG_UPDATE, High;
        admin Post "/v5/buckets/{bucket}/etagConfig:reset" => CONFIG_UPDATE, High;
        admin Get "/v5/integrityReadiness" => SERVER_INFO, Sensitive;
        admin Get "/v5/buckets/{bucket}/integrityInventory" => INSPECT_DATA, Sensitive;
        admin Get "/v5/buckets/{bucket}/integrityJobs/{job}" => DESCRIBE_BATCH_JOB, Sensitive;
        admin Get "/v5/siteReplication/adminEndpoint" => SITE_REPLICATION_ADD, Sensitive;
        admin Put "/v5/siteReplication/adminEndpoint" => SITE_REPLICATION_ADD, High;
        admin Get "/v5/siteReplication/metadata" => SITE_REPLICATION_INFO, Sensitive;
        admin Get "/v5/siteReplication/repairStatus" => SITE_REPLICATION_OPERATION, Sensitive;
        admin Get "/v5/siteReplication/removalCapabilities" => SITE_REPLICATION_REMOVE, Sensitive;
        admin Post "/v5/buckets:migrateQuotaProtocol" => SET_BUCKET_QUOTA, High;
        admin Post "/v5/buckets/{bucket}/integrityJobs:createFromManifest" => START_BATCH_JOB, High;
        admin Post "/v5/buckets/{bucket}/integrityJobs" => START_BATCH_JOB, High;
        admin Post "/v5/buckets/{bucket}/integrityJobs/{job}:pause" => START_BATCH_JOB, High;
        admin Post "/v5/buckets/{bucket}/integrityJobs/{job}:resume" => START_BATCH_JOB, High;
        admin Post "/v5/buckets/{bucket}/integrityJobs/{job}:cancel" => START_BATCH_JOB, High;
        admin Get "/v5/tierStats" => LIST_TIER, Sensitive;
        admin Post "/v5/tiers/{tier}:verify" => LIST_TIER, Sensitive;
        admin Get "/v5/tiers/{tier}/latestMutation" => LIST_TIER, Sensitive;
        admin Get "/v5/tiers/{tier}/mutations/{mutation}" => LIST_TIER, Sensitive;
        admin Get "/v5/batchJobs" => LIST_BATCH_JOBS, Sensitive;
        admin Get "/v5/batchJobs/{job}" => DESCRIBE_BATCH_JOB, Sensitive;
        admin Get "/v5/batchJobs/{job}/status" => DESCRIBE_BATCH_JOB, Sensitive;
        admin Post "/v5/batchJobs" => START_BATCH_JOB, High;
        admin Post "/v5/batchJobs/{job}:cancel" => CANCEL_BATCH_JOB, High;
        admin Get "/v5/transitionJobs/{job}" => SET_TIER, Sensitive;
        admin Get "/v5/transitionTransactions/{transaction}" => LIST_TIER, Sensitive;
        admin Get "/v5/transitionState" => LIST_TIER, Sensitive;
        admin Get "/v5/recoveryRecords" => LIST_TIER, Sensitive;
        admin Get "/v5/recoveryRecords/{record}" => LIST_TIER, Sensitive;
        admin Get "/v5/replicationMetrics" => GET_REPLICATION_METRICS, Sensitive;
        admin Get "/v5/replicationFailures" => REPLICATION_DIFF, Sensitive;
        admin Get "/v5/legacyReplicaMetadata" => REPLICATION_DIFF, Sensitive;
        admin Post "/v5/siteReplication:testNetwork" => SITE_REPLICATION_OPERATION, High;
        admin Post "/v5/buckets/{bucket}:recover" => RECOVER_ORPHANED_BUCKET, High;
        admin Post "/v5/siteResyncs" => SITE_REPLICATION_RESYNC, High;
        admin Post "/v5/siteResyncs/{resync}:cancel" => SITE_REPLICATION_RESYNC, High;
        admin Patch "/v5/siteReplication" => SITE_REPLICATION_ADD, High;
        admin Post "/v5/siteReplication:editState" => SITE_REPLICATION_OPERATION, High;
        admin Post "/v5/buckets/{bucket}/replicationTargets" => SET_BUCKET_TARGET, High;
        admin Patch "/v5/buckets/{bucket}/replicationTargets/{target}" => SET_BUCKET_TARGET, High;
        admin Post "/v5/siteReplication:rotateServiceAccount" => SITE_REPLICATION_OPERATION, High;
        admin Patch "/v5/replicationSites/{site}" => SITE_REPLICATION_ADD, High;
        admin Post "/v5/tiers" => SET_TIER, High;
        admin Patch "/v5/tiers/{tier}" => SET_TIER, High;
        admin Delete "/v5/tiers/{tier}" => SET_TIER, High;
        admin Post "/v5/tiers:clear" => SET_TIER, High;
        admin Post "/v5/tiers/{tier}:retryCleanup" => SET_TIER, High;
        admin Post "/v5/tiers/{tier}/mutations/{mutation}:cancel" => SET_TIER, High;
        admin Post "/v5/recoveryRecords/{record}:export" => SET_TIER, High;
        admin Post "/v5/transitionJobs" => SET_TIER, High;
        admin Post "/v5/transitionJobs/{job}:cancel" => SET_TIER, High;
        admin Post "/v5/transitionTransactions/{transaction}:reconcile" => SET_TIER, High;
        admin Post "/v5/transitionState:reconcile" => SET_TIER, High;
        admin Post "/v5/recoveryRecords/{record}:abandonRemoteCleanup" => SET_TIER, High;
        admin Post "/v5/recoveryRecords/{record}:retryTransition" => SET_TIER, High;
        admin Post "/v5/siteReplication:addSites" => SITE_REPLICATION_ADD, Sensitive;
        admin Post "/v5/siteReplication:removeSites" => SITE_REPLICATION_REMOVE, High;
        admin Post "/v5/siteReplication:repair" => SITE_REPLICATION_OPERATION, High;
        admin Get "/export-bucket-metadata" => EXPORT_BUCKET_METADATA, High;
        admin Get "/v3/export-bucket-metadata" => EXPORT_BUCKET_METADATA, High;
        admin Put "/import-bucket-metadata" => IMPORT_BUCKET_METADATA, High;
        admin Put "/v3/import-bucket-metadata" => IMPORT_BUCKET_METADATA, High;
        admin Post "/v3/recover-orphaned-bucket/{bucket}" => RECOVER_ORPHANED_BUCKET, High;
        admin Get "/v3/get-config-kv" => CONFIG_UPDATE, High;
        admin Put "/v3/set-config-kv" => CONFIG_UPDATE, High;
        admin Delete "/v3/del-config-kv" => CONFIG_UPDATE, High;
        admin Get "/v3/help-config-kv" => CONFIG_UPDATE, High;
        admin Get "/v3/list-config-history-kv" => CONFIG_UPDATE, High;
        admin Delete "/v3/clear-config-history-kv" => CONFIG_UPDATE, High;
        admin Put "/v3/restore-config-history-kv" => CONFIG_UPDATE, High;
        admin Get "/v3/config" => CONFIG_UPDATE, High;
        admin Put "/v3/config" => CONFIG_UPDATE, High;
        admin Get "/v3/tls/certificate-state" => TLS_CERTIFICATE_STATUS, Sensitive;
        admin Post "/v3/tls/certificate" => TLS_CERTIFICATE_PUBLISH, High;
        admin Get "/v3/scanner/status" => SERVER_INFO, Sensitive;
        admin Get "/v3/scanner/progress" => SERVER_INFO, Sensitive;
        admin Get "/v3/scanner/config" => SERVER_INFO, Sensitive;
        admin Put "/v3/scanner/config" => CONFIG_UPDATE, High;
        admin Post "/v3/scanner/cycle-state/reset" => CONFIG_UPDATE, High;
        admin Post "/v3/scanner/usage-state/reset" => CONFIG_UPDATE, High;
        admin Get "/v3/scanner/usage-state/recovery-intents/{intent_id}" => CONFIG_UPDATE, High;
        admin Get "/v3/ilm/expiry/status" => SERVER_INFO, Sensitive;
        admin Get "/v3/ilm/recovery/records" => LIST_TIER, Sensitive;
        admin Get "/v3/ilm/recovery/records/{control_id}" => LIST_TIER, Sensitive;
        admin Post "/v3/ilm/recovery/records/{control_id}" => SET_TIER, High;
        admin Get "/v3/ilm/recovery/exports/{export_id}" => SET_TIER, High;
        admin Post "/v3/ilm/transition/run" => SET_TIER, High;
        admin Get "/v3/ilm/transition/jobs/{job_id}" => SET_TIER, High;
        admin Delete "/v3/ilm/transition/jobs/{job_id}" => SET_TIER, High;
        admin Get "/v3/ilm/transition/reconcile/{transaction_id}" => LIST_TIER, High;
        admin Post "/v3/ilm/transition/reconcile/{transaction_id}" => SET_TIER, High;
        admin Get "/v3/ilm/transition/state/reconcile" => LIST_TIER, High;
        admin Post "/v3/ilm/transition/state/reconcile" => SET_TIER, High;
        admin Get "/v3/audit/target/list" => GET_BUCKET_TARGET, Sensitive;
        admin Put "/v3/audit/target/{target_type}/{target_name}" => SET_BUCKET_TARGET, High;
        admin Delete "/v3/audit/target/{target_type}/{target_name}/reset" => SET_BUCKET_TARGET, High;
        admin Get "/v3/module-switches" => SERVER_INFO, Sensitive;
        admin Put "/v3/module-switches" => CONFIG_UPDATE, High;
        admin Put "/v3/storage-units" => CONFIG_UPDATE, High;
        admin Get "/v3/version-check" => SERVER_INFO, Sensitive;
        admin Get "/v4/cluster/snapshot" => SERVER_INFO, Sensitive;
        admin Get "/v4/extensions/catalog" => SERVER_INFO, Sensitive;
        admin Get "/v4/extensions/instances" => GET_BUCKET_TARGET, Sensitive;
        admin Get "/v4/runtime/capabilities" => SERVER_INFO, Sensitive;
        admin Post "/v3/plugin-delegations/{id}/issue-attempt" => ISSUE_PLUGIN_ATTEMPT, High;
        admin Post "/v3/plugin-delegations/{id}/submit" => SUBMIT_PLUGIN_JOB, High;
        admin Post "/v3/plugin-delegations/{id}/runs/query" => GET_PLUGIN_RUN, Sensitive;
        admin Post "/v3/plugin-delegations/{id}/runs/history" => LIST_PLUGIN_RUNS, Sensitive;
        admin Post "/v3/plugin-delegations/{id}/runs/cancel" => CANCEL_PLUGIN_RUN, Sensitive;
        admin Post "/v3/plugin-delegations/{id}/runs/page" => LIST_PLUGIN_RUNS, Sensitive;
        admin Post "/v3/plugin-delegations/{id}/runs/replay" => REPLAY_PLUGIN_RUN, Sensitive;
        admin Get "/v3/plugin-delegations/{id}" => GET_PLUGIN_DELEGATION, Sensitive;
        admin Post "/v3/plugin-delegations" => CREATE_PLUGIN_DELEGATION, High;
        admin Post "/v3/plugin-delegations/{id}/revoke" => REVOKE_PLUGIN_DELEGATION, High;
        admin Get "/v4/plugins/catalog" => SERVER_INFO, Sensitive;
        admin Get "/v4/plugins/instances" => GET_BUCKET_TARGET, Sensitive;
        admin Get "/v4/plugins/instances/{id}" => GET_BUCKET_TARGET, Sensitive;
        admin Put "/v4/plugins/instances/{id}" => SET_BUCKET_TARGET, High;
        admin Delete "/v4/plugins/instances/{id}" => SET_BUCKET_TARGET, High;
        admin Get "/v3/replicationmetrics" => GET_REPLICATION_METRICS, Sensitive;
        admin Get "/v3/list-remote-targets" => GET_BUCKET_TARGET, Sensitive;
        admin Put "/v3/set-remote-target" => SET_BUCKET_TARGET, High;
        admin Delete "/v3/remove-remote-target" => SET_BUCKET_TARGET, High;
        admin Delete "/v5/buckets/{bucket}/replicationTargets/{target}" => SET_BUCKET_TARGET, High;
        admin Put "/v3/site-replication/add" => SITE_REPLICATION_ADD, High;
        admin Get "/v3/site-replication/admin-endpoint" => SITE_REPLICATION_ADD, Sensitive;
        admin Put "/v3/site-replication/admin-endpoint" => SITE_REPLICATION_ADD, High;
        admin Put "/v3/site-replication/remove" => SITE_REPLICATION_REMOVE, High;
        admin Put "/v3/site-replication/remove-v2" => SITE_REPLICATION_REMOVE, High;
        admin Get "/v3/site-replication/remove-v2/capabilities" => SITE_REPLICATION_REMOVE, Sensitive;
        admin Put "/v3/site-replication/peer/remove-v2" => SITE_REPLICATION_REMOVE, High;
        admin Get "/v3/site-replication/info" => SITE_REPLICATION_INFO, Sensitive;
        admin Get "/v3/site-replication/metainfo" => SITE_REPLICATION_INFO, Sensitive;
        admin Get "/v3/site-replication/status" => SITE_REPLICATION_INFO, Sensitive;
        admin Post "/v3/site-replication/devnull" => SITE_REPLICATION_OPERATION, High;
        admin Post "/v3/site-replication/netperf" => SITE_REPLICATION_OPERATION, High;
        admin Post "/v3/site-replication/rotate-svc-acct" => SITE_REPLICATION_OPERATION, Sensitive;
        admin Put "/v3/site-replication/join" => SITE_REPLICATION_ADD, High;
        admin Put "/v3/site-replication/peer/join" => SITE_REPLICATION_ADD, High;
        admin Put "/v3/site-replication/peer/bucket-ops" => SITE_REPLICATION_OPERATION, High;
        admin Put "/v3/site-replication/peer/iam-item" => SITE_REPLICATION_OPERATION, High;
        admin Put "/v3/site-replication/peer/bucket-meta" => SITE_REPLICATION_OPERATION, High;
        admin Get "/v3/site-replication/peer/idp-settings" => SITE_REPLICATION_ADD, High;
        admin Put "/v3/site-replication/edit" => SITE_REPLICATION_ADD, High;
        admin Put "/v3/site-replication/peer/edit-capabilities" => SITE_REPLICATION_OPERATION, High;
        admin Put "/v3/site-replication/peer/edit" => SITE_REPLICATION_OPERATION, High;
        admin Put "/v3/site-replication/peer/remove" => SITE_REPLICATION_REMOVE, High;
        admin Put "/v3/site-replication/resync/op" => SITE_REPLICATION_RESYNC, High;
        admin Put "/v3/site-replication/state/edit" => SITE_REPLICATION_OPERATION, High;
        admin Put "/v3/site-replication/repair" => SITE_REPLICATION_OPERATION, High;
        admin Get "/v3/site-replication/repair/status" => SITE_REPLICATION_OPERATION, Sensitive;
        admin Get "/debug/pprof/profile" => PROFILING, High;
        admin Get "/debug/pprof/status" => PROFILING, High;
        admin Get "/debug/tls/status" => PROFILING, High;
        // MinIO-compatible diagnostics: lock inspection / force-unlock, health/OBD info,
        // console log, and the speedtest harness family.
        admin Get "/v3/top/locks" => TOP_LOCKS, Sensitive;
        admin Post "/v3/force-unlock" => FORCE_UNLOCK, High;
        admin Get "/v3/healthinfo" => HEALTH_INFO, Sensitive;
        admin Get "/v3/obdinfo" => HEALTH_INFO, Sensitive;
        admin Get "/v3/log" => CONSOLE_LOG, Sensitive;
        admin Post "/v3/speedtest" => HEALTH_INFO, High;
        admin Post "/v3/speedtest/object" => HEALTH_INFO, High;
        admin Post "/v3/speedtest/drive" => HEALTH_INFO, High;
        admin Post "/v3/speedtest/net" => HEALTH_INFO, High;
        admin Post "/v3/speedtest/site" => HEALTH_INFO, High;
        admin Post "/v3/speedtest/client/devnull" => HEALTH_INFO, High;
        admin Get "/v3/speedtest/client/devnull" => HEALTH_INFO, High;
        admin Get "/v3/inspect-data" => INSPECT_DATA, High;
        admin Post "/v3/inspect-data" => INSPECT_DATA, High;
        admin Post "/v4/inspect/archive" => INSPECT_DATA, High;
        admin Get "/v3/gateway-key-inventory" => INSPECT_DATA, High;
        // MinIO-compatible profiling / trace endpoints.
        admin Post "/v3/profiling/start" => PROFILING, High;
        admin Get "/v3/profiling/download" => PROFILING, Sensitive;
        admin Post "/v3/profile" => PROFILING, High;
        admin Get "/v3/trace" => TRACE, Sensitive;
        // MinIO-compatible service control: binary update.
        admin Post "/v3/update" => SERVER_UPDATE, High;
        admin Post "/v3/kms/create-key" => KMS_CONFIGURE, High;
        admin Post "/v3/kms/key/create" => KMS_CONFIGURE, High;
        admin Get "/v3/kms/describe-key" => KMS_DESCRIBE_KEY, Sensitive;
        admin Get "/v3/kms/key/status" => KMS_DESCRIBE_KEY, Sensitive;
        admin Get "/v3/kms/list-keys" => KMS_LIST_KEYS, Sensitive;
        admin Post "/v3/kms/generate-data-key" => KMS_GENERATE_DATA_KEY, High;
        admin Get "/v3/kms/status" => KMS_SERVICE_CONTROL, Sensitive;
        admin Post "/v3/kms/status" => KMS_SERVICE_CONTROL, High;
        admin Get "/v3/kms/config" => KMS_CONFIGURE, Sensitive;
        admin Post "/v3/kms/clear-cache" => KMS_CLEAR_CACHE, High;
        admin Post "/v3/kms/configure" => KMS_CONFIGURE, High;
        admin Post "/v3/kms/start" => KMS_SERVICE_CONTROL, High;
        admin Post "/v3/kms/stop" => KMS_SERVICE_CONTROL, High;
        admin Post "/v3/kms/reload" => KMS_SERVICE_CONTROL, High;
        admin Get "/v3/kms/service-status" => KMS_SERVICE_CONTROL, Sensitive;
        admin Post "/v3/kms/reconfigure" => KMS_CONFIGURE, High;
        admin Post "/v3/kms/keys" => KMS_CONFIGURE, High;
        // Critical rather than High: destroying a master key makes every object
        // encrypted under it permanently unreadable, and nothing on the server can
        // bring those objects back (rustfs/backlog#1585). The waiting window and
        // cancel-deletion are the only recovery path, which is why the route below
        // that reopens it stays merely High.
        admin Delete "/v3/kms/keys/delete" => KMS_DELETE_KEY, Critical;
        admin Post "/v3/kms/keys/cancel-deletion" => KMS_DELETE_KEY, High;
        admin Get "/v3/kms/keys" => KMS_LIST_KEYS, Sensitive;
        admin Get "/v3/kms/keys/{key_id}" => KMS_DESCRIBE_KEY, Sensitive;
        admin Post "/v3/kms/keys/enable" => KMS_ENABLE_KEY, High;
        admin Post "/v3/kms/keys/disable" => KMS_DISABLE_KEY, High;
        admin Post "/v3/kms/keys/rotate" => KMS_ROTATE_KEY, High;
        // The rekey sweep walks and rewrites object metadata across buckets, so it
        // carries its own cluster-scoped action rather than reusing a per-key one.
        admin Post "/v3/kms/keys/rekey" => KMS_REKEY, High;
        admin Get "/v3/kms/keys/rekey/status" => KMS_REKEY, Sensitive;
        admin Post "/v3/kms/keys/rekey/cancel" => KMS_REKEY, High;
        // Backup and restore act on the material of every key at once, so they
        // carry their own actions rather than reusing any per-key one.
        admin Get "/v3/kms/backup" => KMS_BACKUP, Sensitive;
        admin Post "/v3/kms/backup" => KMS_BACKUP, High;
        admin Post "/v3/kms/restore/dry-run" => KMS_RESTORE, Sensitive;
        admin Post "/v3/kms/restore" => KMS_RESTORE, High;
        admin Post "/v3/kms/restore/abort" => KMS_RESTORE, High;
        admin Post "/v3/kms/keys/update-description" => KMS_UPDATE_KEY_DESCRIPTION, High;
        admin Post "/v3/kms/keys/tag" => KMS_TAG_RESOURCE, High;
        admin Post "/v3/kms/keys/untag" => KMS_UNTAG_RESOURCE, High;
        public Get "/v3/oidc/providers" => PublicRouteKind::OidcBootstrap, Sensitive;
        public Get "/v3/oidc/authorize/{provider_id}" => PublicRouteKind::OidcBootstrap, Sensitive;
        public Get "/v3/oidc/callback/{provider_id}" => PublicRouteKind::OidcBootstrap, Sensitive;
        public Get "/v3/oidc/logout" => PublicRouteKind::OidcBootstrap, Sensitive;
        public Post "/v3/oidc/backchannel-logout/{provider_id}" => PublicRouteKind::OidcBootstrap, High;
        admin Get "/v3/oidc/config" => SERVER_INFO, Sensitive;
        admin Put "/v3/oidc/config/{provider_id}" => CONFIG_UPDATE, High;
        admin Delete "/v3/oidc/config/{provider_id}" => CONFIG_UPDATE, High;
        admin Post "/v3/oidc/validate" => SERVER_INFO, High;
    }
    "/iceberg/v1" {
        admin Get "/config" => GET_TABLE_CATALOG, Sensitive;
        admin Put "/buckets/{warehouse}" => SET_TABLE_BUCKET, High;
        admin Delete "/buckets/{warehouse}" => SET_TABLE_BUCKET, High;
        admin Get "/buckets/{warehouse}" => GET_TABLE_BUCKET, Sensitive;
        admin Get "/{warehouse}/catalog/directory" => GET_TABLE_CATALOG, Sensitive;
        admin Post "/{warehouse}/catalog/directory" => MIGRATE_TABLE_CATALOG, High;
        admin Delete "/{warehouse}/catalog/directory" => MIGRATE_TABLE_CATALOG, High;
        admin Post "/{warehouse}/catalog/backup" => MIGRATE_TABLE_CATALOG, High;
        admin Post "/{warehouse}/catalog/restore" => MIGRATE_TABLE_CATALOG, High;
        admin Post "/{warehouse}/catalog/backup/export" => MIGRATE_TABLE_CATALOG, High;
        admin Post "/{warehouse}/catalog/backup/import" => MIGRATE_TABLE_CATALOG, High;
        admin Post "/{warehouse}/catalog/backup/prepare" => MIGRATE_TABLE_CATALOG, High;
        admin Post "/{warehouse}/catalog/warehouse-index/backfill" => MIGRATE_TABLE_CATALOG, High;
        admin Get "/{warehouse}/namespaces" => GET_TABLE_NAMESPACE, Sensitive;
        admin Post "/{warehouse}/namespaces" => SET_TABLE_NAMESPACE, High;
        admin Get "/{warehouse}/namespaces/{namespace}" => GET_TABLE_NAMESPACE, Sensitive;
        admin Head "/{warehouse}/namespaces/{namespace}" => GET_TABLE_NAMESPACE, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/properties" => UPDATE_TABLE_NAMESPACE_PROPERTIES, High;
        admin Delete "/{warehouse}/namespaces/{namespace}" => DELETE_TABLE_NAMESPACE, High;
        admin Post "/{warehouse}/tables/rename" => SET_TABLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables" => GET_TABLE, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/tables" => CREATE_TABLE, High;
        admin Post "/{warehouse}/namespaces/{namespace}/register" => REGISTER_TABLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/views" => GET_TABLE_METADATA, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/views" => CREATE_TABLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}" => GET_TABLE_METADATA, Sensitive;
        admin Head "/{warehouse}/namespaces/{namespace}/tables/{table}" => GET_TABLE, Sensitive;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/credentials" => GET_TABLE_CREDENTIALS, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}" => COMMIT_TABLE, High;
        admin Delete "/{warehouse}/namespaces/{namespace}/tables/{table}" => DELETE_TABLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/views/{view}" => GET_TABLE_METADATA, Sensitive;
        admin Head "/{warehouse}/namespaces/{namespace}/views/{view}" => GET_TABLE, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/views/{view}" => COMMIT_TABLE, High;
        admin Delete "/{warehouse}/namespaces/{namespace}/views/{view}" => DELETE_TABLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/refs" => GET_TABLE_METADATA, Sensitive;
        admin Put "/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}" => COMMIT_TABLE, High;
        admin Delete "/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}" => COMMIT_TABLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location" => GET_TABLE_METADATA_LOCATION, Sensitive;
        admin Put "/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location" => SET_TABLE_METADATA_LOCATION, High;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/metadata" => RUN_TABLE_MAINTENANCE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/config" => GET_TABLE_LIFECYCLE, Sensitive;
        admin Put "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/config" => SET_TABLE_LIFECYCLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}" => GET_TABLE_LIFECYCLE, Sensitive;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/scheduler" => GET_TABLE_LIFECYCLE, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/scheduler/run" => RUN_TABLE_MAINTENANCE, High;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/worker/run" => RUN_TABLE_MAINTENANCE, High;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}/heartbeat" => RUN_TABLE_MAINTENANCE, High;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}/quarantine" => RUN_TABLE_MAINTENANCE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/export" => GET_TABLE_METADATA, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/import" => REGISTER_TABLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external" => GET_TABLE_METADATA, Sensitive;
        admin Put "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external" => REGISTER_TABLE, High;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external/sync" => SET_TABLE_METADATA_LOCATION, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/diagnostics" => GET_TABLE_METADATA, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/recovery" => COMMIT_TABLE, High;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/rollback" => COMMIT_TABLE, High;
    }
    "/_iceberg/v1" {
        admin Get "/config" => GET_TABLE_CATALOG, Sensitive;
        admin Delete "/buckets/{warehouse}" => SET_TABLE_BUCKET, High;
        admin Put "/buckets/{warehouse}" => SET_TABLE_BUCKET, High;
        admin Get "/buckets/{warehouse}" => GET_TABLE_BUCKET, Sensitive;
        admin Get "/{warehouse}/catalog/directory" => GET_TABLE_CATALOG, Sensitive;
        admin Post "/{warehouse}/catalog/directory" => MIGRATE_TABLE_CATALOG, High;
        admin Delete "/{warehouse}/catalog/directory" => MIGRATE_TABLE_CATALOG, High;
        admin Post "/{warehouse}/catalog/backup" => MIGRATE_TABLE_CATALOG, High;
        admin Post "/{warehouse}/catalog/restore" => MIGRATE_TABLE_CATALOG, High;
        admin Post "/{warehouse}/catalog/backup/export" => MIGRATE_TABLE_CATALOG, High;
        admin Post "/{warehouse}/catalog/backup/import" => MIGRATE_TABLE_CATALOG, High;
        admin Post "/{warehouse}/catalog/backup/prepare" => MIGRATE_TABLE_CATALOG, High;
        admin Post "/{warehouse}/catalog/warehouse-index/backfill" => MIGRATE_TABLE_CATALOG, High;
        admin Get "/{warehouse}/namespaces" => GET_TABLE_NAMESPACE, Sensitive;
        admin Post "/{warehouse}/namespaces" => SET_TABLE_NAMESPACE, High;
        admin Get "/{warehouse}/namespaces/{namespace}" => GET_TABLE_NAMESPACE, Sensitive;
        admin Head "/{warehouse}/namespaces/{namespace}" => GET_TABLE_NAMESPACE, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/properties" => UPDATE_TABLE_NAMESPACE_PROPERTIES, High;
        admin Delete "/{warehouse}/namespaces/{namespace}" => DELETE_TABLE_NAMESPACE, High;
        admin Post "/{warehouse}/tables/rename" => SET_TABLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables" => GET_TABLE, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/tables" => CREATE_TABLE, High;
        admin Post "/{warehouse}/namespaces/{namespace}/register" => REGISTER_TABLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/views" => GET_TABLE_METADATA, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/views" => CREATE_TABLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}" => GET_TABLE_METADATA, Sensitive;
        admin Head "/{warehouse}/namespaces/{namespace}/tables/{table}" => GET_TABLE, Sensitive;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/credentials" => GET_TABLE_CREDENTIALS, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}" => COMMIT_TABLE, High;
        admin Delete "/{warehouse}/namespaces/{namespace}/tables/{table}" => DELETE_TABLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/views/{view}" => GET_TABLE_METADATA, Sensitive;
        admin Head "/{warehouse}/namespaces/{namespace}/views/{view}" => GET_TABLE, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/views/{view}" => COMMIT_TABLE, High;
        admin Delete "/{warehouse}/namespaces/{namespace}/views/{view}" => DELETE_TABLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/refs" => GET_TABLE_METADATA, Sensitive;
        admin Put "/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}" => COMMIT_TABLE, High;
        admin Delete "/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}" => COMMIT_TABLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location" => GET_TABLE_METADATA_LOCATION, Sensitive;
        admin Put "/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location" => SET_TABLE_METADATA_LOCATION, High;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/metadata" => RUN_TABLE_MAINTENANCE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/config" => GET_TABLE_LIFECYCLE, Sensitive;
        admin Put "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/config" => SET_TABLE_LIFECYCLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}" => GET_TABLE_LIFECYCLE, Sensitive;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/scheduler" => GET_TABLE_LIFECYCLE, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/scheduler/run" => RUN_TABLE_MAINTENANCE, High;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/worker/run" => RUN_TABLE_MAINTENANCE, High;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}/heartbeat" => RUN_TABLE_MAINTENANCE, High;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}/quarantine" => RUN_TABLE_MAINTENANCE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/export" => GET_TABLE_METADATA, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/import" => REGISTER_TABLE, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external" => GET_TABLE_METADATA, Sensitive;
        admin Put "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external" => REGISTER_TABLE, High;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external/sync" => SET_TABLE_METADATA_LOCATION, High;
        admin Get "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/diagnostics" => GET_TABLE_METADATA, Sensitive;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/recovery" => COMMIT_TABLE, High;
        admin Post "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/rollback" => COMMIT_TABLE, High;
    }
    "/rustfs/admin" {
        admin Get "/v3/integrity/readiness" => SERVER_INFO, Sensitive;
        admin Get "/v3/integrity/{bucket}/inventory" => INSPECT_DATA, Sensitive;
        admin Post "/v3/integrity/{bucket}/jobs" => START_BATCH_JOB, High;
        admin Get "/v3/integrity/{bucket}/jobs/{job_id}" => DESCRIBE_BATCH_JOB, Sensitive;
        admin Post "/v3/integrity/{bucket}/jobs/{job_id}/control" => START_BATCH_JOB, High;
        // MinIO admin compat: batch job lifecycle (backlog#613).
        admin Post "/v3/start-job" => START_BATCH_JOB, High;
        admin Get "/v3/list-jobs" => LIST_BATCH_JOBS, Sensitive;
        admin Get "/v3/status-job" => DESCRIBE_BATCH_JOB, Sensitive;
        admin Get "/v3/describe-job" => DESCRIBE_BATCH_JOB, Sensitive;
        admin Delete "/v3/cancel-job" => CANCEL_BATCH_JOB, High;
        // MinIO admin compat: replication diff / MRF inspection (backlog#611).
        admin Post "/v3/replication/diff" => REPLICATION_DIFF, Sensitive;
        // The default stream enumerates object names/version ids and requires
        // ReplicationDiff (MinIO parity); only ?aggregate=true relaxes to
        // GetReplicationMetrics in the handler.
        admin Get "/v3/replication/mrf" => REPLICATION_DIFF, Sensitive;
        admin Get "/v3/replication/legacy-metadata" => REPLICATION_DIFF, Sensitive;
        admin Post "/v3/replication/legacy-metadata" => REPAIR_REPLICATION_METADATA, High;
    }
};

macro_rules! deferred_policies {
    ($($prefix:literal { $($method:ident $path:literal => $reason:ident;)+ })+) => {
        &[$($(
            DeferredAdminRoutePolicy::new(HttpMethod::$method, concat!($prefix, $path), DeferredRoutePolicyReason::$reason),
        )+)+]
    };
}

pub const DEFERRED_ADMIN_ROUTE_POLICIES: &[DeferredAdminRoutePolicy] = deferred_policies! {
    "/rustfs/admin" {
        Get "/v5/accessKeys" => ContextualAuthorization;
        Get "/v5/accessKeys/{key}" => ContextualAuthorization;
        Post "/v5/accessKeys:search" => ContextualAuthorization;
        Post "/v5/policyBindings:search" => MultipleActions;
        Patch "/v5/serviceAccounts/{service_account}" => ContextualAuthorization;
        Post "/v5/serviceAccounts/{service_account}:rotateSecret" => ContextualAuthorization;
        Delete "/v5/serviceAccounts/{service_account}" => ContextualAuthorization;
        Get "/v5/serviceAccounts" => ContextualAuthorization;
        Get "/v5/serviceAccounts/{service_account}" => ContextualAuthorization;
        Post "/v5/vectorBuckets/{vector_bucket}/indexes/{index}/vectors:checkKeys" => S3Action;
        Post "/v5/vectorBuckets/{vector_bucket}/indexes/{index}/vectors:queryByKey" => MultipleActions;
        Get "/v5/bucketSummaries" => S3Action;
        Get "/v5/buckets/{bucket}/settings" => MultipleActions;
        Patch "/v5/buckets/{bucket}/settings" => MultipleActions;
        Post "/v5/buckets/{bucket}/settings:clear" => MultipleActions;
        Get "/v5/buckets/{bucket}/lifecycle" => MultipleActions;
        Post "/v5/buckets/{bucket}/lifecycle:saveRule" => MultipleActions;
        Post "/v5/buckets/{bucket}/lifecycle:removeRule" => MultipleActions;
        Get "/v5/buckets/{bucket}/replication" => MultipleActions;
        Get "/v5/buckets/{bucket}/replicationTargets" => MultipleActions;
        Post "/v5/buckets/{bucket}/replication:removeRule" => MultipleActions;
        Post "/v5/serviceAccounts:batchDelete" => ContextualAuthorization;
        Post "/v5/users/{user}:setAccess" => MultipleActions;
        Post "/v5/groups:batchModifyMembers" => MultipleActions;
        Post "/v5/buckets:provision" => MultipleActions;
        Delete "/v5/buckets/{bucket}" => S3Action;
        Post "/v5/buckets/{bucket}/objects:modifyTags" => MultipleActions;
        Post "/v5/objectZipDownloads" => MultipleActions;
        Post "/v5/buckets/{bucket}/objectDeletions" => MultipleActions;
        Post "/v5/objectTransfers" => MultipleActions;
        Get "/v5/buckets/{bucket}/hourlyLifecycle" => S3Action;
        Patch "/v5/buckets/{bucket}/hourlyLifecycle" => S3Action;
        Get "/v5/buckets/{bucket}/usage" => MultipleActions;
        Post "/v5/buckets/{bucket}/quota:check" => MultipleActions;
        Post "/v5/bucketMetadataExports" => ContextualAuthorization;
        Post "/v5/bucketMetadataImports" => ContextualAuthorization;
        Post "/v5/replicationDiffs" => ContextualAuthorization;
        Post "/v5/buckets/{bucket}:repairReplicaMetadata" => MultipleActions;
        Post "/v5/buckets/{bucket}:repairReplicaTags" => S3Action;
        Post "/v5/legacyReplicaMetadata:repair" => ContextualAuthorization;
        Post "/v5/bucketSetups/{setup}:resume" => MultipleActions;
        Post "/v5/buckets/{bucket}/replication:saveRule" => MultipleActions;
        Get "/v5/operations/{operation}" => ContextualAuthorization;
        Post "/v5/operations/{operation}:cancel" => ContextualAuthorization;
        Get "/v5/operations" => ContextualAuthorization;
        Get "/v5/operations/{operation}/results" => ContextualAuthorization;
        Post "/v5/uploads" => ContextualAuthorization;
        Get "/v5/uploads/{upload}" => ContextualAuthorization;
        Delete "/v5/uploads/{upload}" => ContextualAuthorization;
        Put "/media/v5/uploads/{upload}" => ContextualAuthorization;
        Post "/v5/iamExports" => ContextualAuthorization;
        Get "/v5/artifacts/{artifact}" => ContextualAuthorization;
        Get "/media/v5/artifacts/{artifact}" => ContextualAuthorization;
        Get "/v5/buckets/{bucket}/notifications" => MultipleActions;
        Post "/v5/buckets/{bucket}/notifications:saveRule" => MultipleActions;
        Post "/v5/buckets/{bucket}/notifications:removeRule" => MultipleActions;
        Post "/v5/buckets/{bucket}/objectVersions:search" => S3Action;
        Post "/v5/buckets/{bucket}/objects:inspect" => MultipleActions;
        Get "/v5/buckets/{bucket}/objectEntries" => S3Action;
        Get "/v5/apiCapabilities" => CredentialOnly;
        Get "/v5/buckets/{bucket}/quota" => S3Action;
        Get "/v5/buckets/{bucket}/kvOverview" => S3Action;
        Post "/v5/buckets/{bucket}/kvEntries:verifyRead" => S3Action;
        Get "/v5/buckets/{bucket}/quotaStats" => S3Action;
        Get "/v5/account" => CredentialOnly;
        Get "/v5/account/usage" => S3Action;
        Get "/v5/account/adminStatus" => CredentialOnly;
        Get "/v5/account/mfa" => CredentialOnly;
        Get "/v5/users/{user}" => ContextualAuthorization;
        Post "/v5/account:changePassword" => ContextualAuthorization;
        Post "/v5/account/mfa:enroll" => ContextualAuthorization;
        Post "/v5/account/mfa:activate" => ContextualAuthorization;
        Post "/v5/account/mfa:disable" => ContextualAuthorization;
        Post "/v5/account/mfa:regenerateRecoveryCodes" => ContextualAuthorization;
        Post "/v5/account:beginMfaChallenge" => CredentialOnly;
        Post "/v5/account:checkPermissions" => CredentialOnly;
        Get "/v5/clusterSnapshot" => MultipleActions;
        Get "/v5/dataUsage" => MultipleActions;
        Get "/v5/pools" => MultipleActions;
        Get "/v5/pools/{pool}" => MultipleActions;
        Get "/v5/poolMaintenance" => MultipleActions;
        Get "/v5/decommissions" => MultipleActions;
        Get "/v5/storageUnits" => CredentialOnly;
        Post "/peer/v5/replicaRepair/tags/{bucket}" => S3Action;
        Post "/v3/replication/replica-tags/{bucket}" => S3Action;
        Post "/peer/v5/replicaRepair/metadata/{bucket}" => MultipleActions;
        Post "/v3/replication/replica-metadata/{bucket}" => MultipleActions;
        Put "/v3/set-group-status" => MultipleActions;
        Put "/v3/set-user-status" => MultipleActions;
        Put "/v3/update-group-members" => MultipleActions;
        Get "/v3/accountinfo" => S3Action;
        Get "/v4/buckets/{bucket}/lifecycle/hourly" => S3Action;
        Put "/v4/buckets/{bucket}/lifecycle/hourly" => S3Action;
        Post "/v4/account/permissions" => CredentialOnly;
        // Self-service reads need only authentication. Mutation handlers also enforce
        // credential eligibility, operation-specific proofs and explicit policy denies.
        Get "/v3/account/info" => CredentialOnly;
        Post "/v3/account/password" => ContextualAuthorization;
        Get "/v3/account/mfa" => CredentialOnly;
        Get "/v3/storage-units" => CredentialOnly;
        Post "/v3/account/mfa/enroll" => ContextualAuthorization;
        Post "/v3/account/mfa/activate" => ContextualAuthorization;
        Post "/v3/account/mfa/disable" => ContextualAuthorization;
        Post "/v3/account/mfa/recovery-codes" => ContextualAuthorization;
        // The login challenge is signed with the identity's own credentials, so
        // possession of them is the whole authorization.
        Get "/v3/mfa/challenge" => CredentialOnly;
        Get "/v3/user-info" => ContextualAuthorization;
        Put "/v3/add-user" => ContextualAuthorization;
        Post "/v3/update-service-account" => ContextualAuthorization;
        Get "/v3/info-service-account" => ContextualAuthorization;
        Get "/v3/info-access-key" => ContextualAuthorization;
        Get "/v3/list-service-accounts" => ContextualAuthorization;
        Get "/v3/list-access-keys-bulk" => MultipleActions;
        Delete "/v3/delete-service-accounts" => ContextualAuthorization;
        Delete "/v3/delete-service-account" => ContextualAuthorization;
        Get "/v3/idp/builtin/policy-entities" => MultipleActions;
        Get "/v3/idp/ldap/policy-entities" => MultipleActions;
        Get "/v3/idp/ldap/list-access-keys" => ContextualAuthorization;
        Get "/v3/idp/ldap/list-access-keys-bulk" => MultipleActions;
        Get "/v3/idp/openid/list-access-keys-bulk" => MultipleActions;
        Post "/v3/service" => MultipleActions;
        Get "/v3/datausageinfo" => MultipleActions;
        Get "/v3/usage/{bucket}" => MultipleActions;
        Post "/v3/object-zip-downloads" => S3Action;
        Get "/media/v5/objectZipDownloads/{id}.zip" => CredentialOnly;
        Get "/v3/object-zip-downloads/{id}.zip" => CredentialOnly;
        Get "/v3/pools/list" => MultipleActions;
        Get "/v3/pools/status" => MultipleActions;
        Get "/v3/decommission/status" => MultipleActions;
        Get "/v3/pools/maintenance/status" => MultipleActions;
        Get "/v3/get-bucket-quota" => S3Action;
        Get "/v3/quota/{bucket}" => S3Action;
        Get "/v3/quota-stats/{bucket}" => S3Action;
        Post "/v3/quota-check/{bucket}" => S3Action;
    }
    "" {
        // S3-shaped extension routes (handlers::s3_extension), keyed `?<sub-resource>/<bucket>`.
        // Each authorizes one S3 action on the bucket: reset and reset-status
        // s3:ResetBucketReplicationState, check s3:PutReplicationConfiguration, both
        // metrics s3:GetReplicationConfiguration; the listen routes
        // s3:ListenNotification and s3:ListenBucketNotification.
        Put "?replication-reset/{bucket}" => S3Action;
        Get "?replication-reset-status/{bucket}" => S3Action;
        Get "?replication-check/{bucket}" => S3Action;
        Get "?replication-metrics=2/{bucket}" => S3Action;
        Get "?replication-metrics/{bucket}" => S3Action;
        Get "?events/" => S3Action;
        Get "?events/{bucket}" => S3Action;
    }
};

#[allow(
    dead_code,
    reason = "asserted by this file's tests; the lib target cannot see test-only consumers (backlog#1823)"
)]
pub fn validate_admin_route_policy_specs() -> Result<(), AdminRouteMatrixError> {
    validate_admin_route_specs(ADMIN_ROUTE_POLICY_SPECS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::router::{AdminOperation, S3Router};
    use hyper::Method;
    use serial_test::serial;
    use std::collections::BTreeSet;
    use temp_env::with_var;

    #[test]
    fn admin_route_policy_specs_validate() {
        assert!(validate_admin_route_policy_specs().is_ok());
    }

    #[test]
    fn plugin_submit_route_is_registered_as_high_risk_authenticated_action() {
        let path = "/rustfs/admin/v3/plugin-delegations/{id}/submit";
        assert_action(HttpMethod::Post, path, SUBMIT_PLUGIN_JOB);
        let spec = ADMIN_ROUTE_POLICY_SPECS
            .iter()
            .find(|spec| spec.method() == HttpMethod::Post && spec.path() == path)
            .expect("submit route policy");
        assert_eq!(spec.risk_level(), RouteRiskLevel::High);
    }

    #[test]
    fn plugin_run_query_route_uses_dedicated_authenticated_action() {
        let path = "/rustfs/admin/v3/plugin-delegations/{id}/runs/query";
        assert_action(HttpMethod::Post, path, GET_PLUGIN_RUN);
        let spec = ADMIN_ROUTE_POLICY_SPECS
            .iter()
            .find(|spec| spec.method() == HttpMethod::Post && spec.path() == path)
            .expect("plugin run query route policy");
        assert_eq!(spec.risk_level(), RouteRiskLevel::Sensitive);
    }

    #[test]
    fn plugin_run_history_route_uses_list_action() {
        let path = "/rustfs/admin/v3/plugin-delegations/{id}/runs/history";
        assert_action(HttpMethod::Post, path, LIST_PLUGIN_RUNS);
        let spec = ADMIN_ROUTE_POLICY_SPECS
            .iter()
            .find(|spec| spec.method() == HttpMethod::Post && spec.path() == path)
            .expect("plugin run history route policy");
        assert_eq!(spec.risk_level(), RouteRiskLevel::Sensitive);
    }

    #[test]
    fn plugin_run_cancel_route_uses_dedicated_authenticated_action() {
        let path = "/rustfs/admin/v3/plugin-delegations/{id}/runs/cancel";
        assert_action(HttpMethod::Post, path, CANCEL_PLUGIN_RUN);
        let spec = ADMIN_ROUTE_POLICY_SPECS
            .iter()
            .find(|spec| spec.method() == HttpMethod::Post && spec.path() == path)
            .expect("plugin run cancel route policy");
        assert_eq!(spec.risk_level(), RouteRiskLevel::Sensitive);
    }

    #[test]
    fn plugin_run_page_route_uses_dedicated_authenticated_action() {
        let path = "/rustfs/admin/v3/plugin-delegations/{id}/runs/page";
        assert_action(HttpMethod::Post, path, LIST_PLUGIN_RUNS);
        let spec = ADMIN_ROUTE_POLICY_SPECS
            .iter()
            .find(|spec| spec.method() == HttpMethod::Post && spec.path() == path)
            .expect("plugin run page route policy");
        assert_eq!(spec.risk_level(), RouteRiskLevel::Sensitive);
    }

    #[test]
    fn plugin_run_replay_route_uses_dedicated_authenticated_action() {
        let path = "/rustfs/admin/v3/plugin-delegations/{id}/runs/replay";
        assert_action(HttpMethod::Post, path, REPLAY_PLUGIN_RUN);
        let spec = ADMIN_ROUTE_POLICY_SPECS
            .iter()
            .find(|spec| spec.method() == HttpMethod::Post && spec.path() == path)
            .expect("plugin run replay route policy");
        assert_eq!(spec.risk_level(), RouteRiskLevel::Sensitive);
    }

    #[test]
    fn route_policy_inventory_has_no_internal_overlap() {
        let mut seen = BTreeSet::new();

        for spec in ADMIN_ROUTE_POLICY_SPECS {
            let key = route_key(spec.method(), spec.path());
            assert!(seen.insert(key), "duplicate direct route policy for {}", spec.path());
        }

        for policy in DEFERRED_ADMIN_ROUTE_POLICIES {
            let key = route_key(policy.method(), policy.path());
            assert!(seen.insert(key), "deferred route overlaps direct policy for {}", policy.path());
        }
    }

    #[test]
    #[serial]
    fn route_policy_inventory_covers_registered_routes() {
        let router = with_var(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("true"), || {
            let mut router = S3Router::<AdminOperation>::new(false);
            super::super::register_admin_routes(&mut router).expect("register production admin routes");
            router
        });

        let registered = router.registered_routes().iter().cloned().collect::<BTreeSet<_>>();
        let inventory = route_policy_inventory_keys();

        assert_eq!(inventory, registered, "admin route policy inventory must cover every registered route");
    }

    #[test]
    fn route_policy_keeps_public_exceptions_explicit() {
        assert_public(HttpMethod::Get, "/health", PublicRouteKind::Health);
        assert_public(HttpMethod::Head, "/health/ready", PublicRouteKind::Health);
        assert_public(HttpMethod::Post, "/", PublicRouteKind::StsFormPost);
        assert_public(
            HttpMethod::Get,
            "/rustfs/admin/v3/oidc/authorize/{provider_id}",
            PublicRouteKind::OidcBootstrap,
        );
    }

    #[test]
    fn route_policy_keeps_table_catalog_outside_admin_prefix() {
        let table_specs = ADMIN_ROUTE_POLICY_SPECS
            .iter()
            .filter(|spec| spec.path().starts_with("/iceberg/v1") || spec.path().starts_with("/_iceberg/v1"));
        assert_eq!(table_specs.count(), 112);
        assert_action(HttpMethod::Put, "/iceberg/v1/buckets/{warehouse}", SET_TABLE_BUCKET);
        assert_action(HttpMethod::Delete, "/iceberg/v1/buckets/{warehouse}", SET_TABLE_BUCKET);
        assert_action(HttpMethod::Delete, "/_iceberg/v1/buckets/{warehouse}", SET_TABLE_BUCKET);
        assert_action(HttpMethod::Get, "/_iceberg/v1/buckets/{warehouse}", GET_TABLE_BUCKET);
        assert_action(HttpMethod::Get, "/iceberg/v1/{warehouse}/namespaces", GET_TABLE_NAMESPACE);
        assert_action(HttpMethod::Get, "/_iceberg/v1/{warehouse}/namespaces", GET_TABLE_NAMESPACE);
        assert_action(HttpMethod::Head, "/iceberg/v1/{warehouse}/namespaces/{namespace}", GET_TABLE_NAMESPACE);
        assert_action(HttpMethod::Head, "/_iceberg/v1/{warehouse}/namespaces/{namespace}", GET_TABLE_NAMESPACE);
        assert_action(
            HttpMethod::Post,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/properties",
            UPDATE_TABLE_NAMESPACE_PROPERTIES,
        );
        assert_action(
            HttpMethod::Post,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/properties",
            UPDATE_TABLE_NAMESPACE_PROPERTIES,
        );
        assert_action(HttpMethod::Post, "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables", CREATE_TABLE);
        assert_action(HttpMethod::Post, "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables", CREATE_TABLE);
        assert_action(HttpMethod::Post, "/iceberg/v1/{warehouse}/tables/rename", SET_TABLE);
        assert_action(HttpMethod::Post, "/_iceberg/v1/{warehouse}/tables/rename", SET_TABLE);
        assert_action(
            HttpMethod::Get,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/views",
            GET_TABLE_METADATA,
        );
        assert_action(HttpMethod::Post, "/_iceberg/v1/{warehouse}/namespaces/{namespace}/views", CREATE_TABLE);
        assert_action(
            HttpMethod::Get,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
            GET_TABLE_METADATA,
        );
        assert_action(
            HttpMethod::Get,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/credentials",
            GET_TABLE_CREDENTIALS,
        );
        assert_action(
            HttpMethod::Get,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/views/{view}",
            GET_TABLE_METADATA,
        );
        assert_action(
            HttpMethod::Head,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/views/{view}",
            GET_TABLE,
        );
        assert_action(
            HttpMethod::Post,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/views/{view}",
            COMMIT_TABLE,
        );
        assert_action(
            HttpMethod::Delete,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/views/{view}",
            DELETE_TABLE,
        );
        assert_action(
            HttpMethod::Get,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs",
            GET_TABLE_METADATA,
        );
        assert_action(
            HttpMethod::Put,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            COMMIT_TABLE,
        );
        assert_action(
            HttpMethod::Delete,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            COMMIT_TABLE,
        );
        assert_action(
            HttpMethod::Get,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
            GET_TABLE_METADATA,
        );
        assert_action(
            HttpMethod::Head,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
            GET_TABLE,
        );
        assert_action(
            HttpMethod::Head,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
            GET_TABLE,
        );
        assert_action(
            HttpMethod::Get,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/credentials",
            GET_TABLE_CREDENTIALS,
        );
        assert_action(
            HttpMethod::Get,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/credentials",
            GET_TABLE_CREDENTIALS,
        );
        assert_action(
            HttpMethod::Post,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
            COMMIT_TABLE,
        );
        assert_action(
            HttpMethod::Post,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}",
            COMMIT_TABLE,
        );
        assert_action(
            HttpMethod::Get,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location",
            GET_TABLE_METADATA_LOCATION,
        );
        assert_action(
            HttpMethod::Put,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location",
            SET_TABLE_METADATA_LOCATION,
        );
        assert_action(
            HttpMethod::Post,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/metadata",
            RUN_TABLE_MAINTENANCE,
        );
        assert_action(
            HttpMethod::Post,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/metadata",
            RUN_TABLE_MAINTENANCE,
        );
        assert_action(
            HttpMethod::Put,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/config",
            SET_TABLE_LIFECYCLE,
        );
        assert_action(
            HttpMethod::Get,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}",
            GET_TABLE_LIFECYCLE,
        );
        assert_action(
            HttpMethod::Get,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/scheduler",
            GET_TABLE_LIFECYCLE,
        );
        assert_action(
            HttpMethod::Get,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/scheduler",
            GET_TABLE_LIFECYCLE,
        );
        assert_action(
            HttpMethod::Post,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/scheduler/run",
            RUN_TABLE_MAINTENANCE,
        );
        assert_action(
            HttpMethod::Post,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/scheduler/run",
            RUN_TABLE_MAINTENANCE,
        );
        assert_action(
            HttpMethod::Post,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/worker/run",
            RUN_TABLE_MAINTENANCE,
        );
        assert_action(
            HttpMethod::Post,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}/heartbeat",
            RUN_TABLE_MAINTENANCE,
        );
        assert_action(
            HttpMethod::Post,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}/quarantine",
            RUN_TABLE_MAINTENANCE,
        );
        assert_action(
            HttpMethod::Post,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}/quarantine",
            RUN_TABLE_MAINTENANCE,
        );
        assert_action(HttpMethod::Get, "/iceberg/v1/{warehouse}/catalog/directory", GET_TABLE_CATALOG);
        assert_action(HttpMethod::Post, "/iceberg/v1/{warehouse}/catalog/directory", MIGRATE_TABLE_CATALOG);
        assert_action(HttpMethod::Delete, "/iceberg/v1/{warehouse}/catalog/directory", MIGRATE_TABLE_CATALOG);
        assert_action(HttpMethod::Get, "/_iceberg/v1/{warehouse}/catalog/directory", GET_TABLE_CATALOG);
        assert_action(HttpMethod::Post, "/_iceberg/v1/{warehouse}/catalog/directory", MIGRATE_TABLE_CATALOG);
        assert_action(HttpMethod::Delete, "/_iceberg/v1/{warehouse}/catalog/directory", MIGRATE_TABLE_CATALOG);
        assert_action(HttpMethod::Post, "/iceberg/v1/{warehouse}/catalog/backup", MIGRATE_TABLE_CATALOG);
        assert_action(HttpMethod::Post, "/_iceberg/v1/{warehouse}/catalog/backup", MIGRATE_TABLE_CATALOG);
        assert_action(HttpMethod::Post, "/iceberg/v1/{warehouse}/catalog/restore", MIGRATE_TABLE_CATALOG);
        assert_action(HttpMethod::Post, "/_iceberg/v1/{warehouse}/catalog/restore", MIGRATE_TABLE_CATALOG);
        assert_action(HttpMethod::Post, "/iceberg/v1/{warehouse}/catalog/backup/export", MIGRATE_TABLE_CATALOG);
        assert_action(HttpMethod::Post, "/_iceberg/v1/{warehouse}/catalog/backup/export", MIGRATE_TABLE_CATALOG);
        assert_action(HttpMethod::Post, "/iceberg/v1/{warehouse}/catalog/backup/import", MIGRATE_TABLE_CATALOG);
        assert_action(HttpMethod::Post, "/_iceberg/v1/{warehouse}/catalog/backup/import", MIGRATE_TABLE_CATALOG);
        assert_action(HttpMethod::Post, "/iceberg/v1/{warehouse}/catalog/backup/prepare", MIGRATE_TABLE_CATALOG);
        assert_action(HttpMethod::Post, "/_iceberg/v1/{warehouse}/catalog/backup/prepare", MIGRATE_TABLE_CATALOG);
        assert_action(
            HttpMethod::Post,
            "/iceberg/v1/{warehouse}/catalog/warehouse-index/backfill",
            MIGRATE_TABLE_CATALOG,
        );
        assert_action(
            HttpMethod::Post,
            "/_iceberg/v1/{warehouse}/catalog/warehouse-index/backfill",
            MIGRATE_TABLE_CATALOG,
        );
        assert_action(
            HttpMethod::Post,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/import",
            REGISTER_TABLE,
        );
        assert_action(
            HttpMethod::Get,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external",
            GET_TABLE_METADATA,
        );
        assert_action(
            HttpMethod::Put,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external",
            REGISTER_TABLE,
        );
        assert_action(
            HttpMethod::Post,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external/sync",
            SET_TABLE_METADATA_LOCATION,
        );
        assert_action(
            HttpMethod::Post,
            "/iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/recovery",
            COMMIT_TABLE,
        );
        assert_action(
            HttpMethod::Post,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/recovery",
            COMMIT_TABLE,
        );
        assert_action(
            HttpMethod::Post,
            "/_iceberg/v1/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/rollback",
            COMMIT_TABLE,
        );
    }

    #[test]
    fn route_policy_preserves_settings_update_authority() {
        assert_action(HttpMethod::Put, "/rustfs/admin/v3/module-switches", CONFIG_UPDATE);
        assert_action(HttpMethod::Patch, "/rustfs/admin/v5/moduleSwitches", CONFIG_UPDATE);
        assert_not_action(HttpMethod::Patch, "/rustfs/admin/v5/moduleSwitches", SERVER_INFO);
        assert_action(HttpMethod::Put, "/rustfs/admin/v3/storage-units", CONFIG_UPDATE);
        for path in [
            "/rustfs/admin/v5/configSections/{section}",
            "/rustfs/admin/v5/configSchemas/{schema}",
            "/rustfs/admin/v5/configRevisions",
        ] {
            assert_action(HttpMethod::Get, path, CONFIG_UPDATE);
            assert_not_action(HttpMethod::Get, path, SERVER_INFO);
        }
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/configuration", CONFIG_UPDATE);
        assert_action(HttpMethod::Patch, "/rustfs/admin/v5/configuration", CONFIG_UPDATE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/configRevisions/{revision}:restore", CONFIG_UPDATE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/configRevisions:purge", CONFIG_UPDATE);
        assert_action(HttpMethod::Patch, "/rustfs/admin/v5/configSections/{section}", CONFIG_UPDATE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/configSections/{section}:reset", CONFIG_UPDATE);
        assert_action(HttpMethod::Patch, "/rustfs/admin/v5/storageUnits", CONFIG_UPDATE);
        assert_not_action(HttpMethod::Patch, "/rustfs/admin/v5/storageUnits", SERVER_INFO);
    }

    #[test]
    fn route_policy_records_dedicated_kms_actions() {
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/kms/create-key", KMS_CONFIGURE);
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/kms/describe-key", KMS_DESCRIBE_KEY);
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/kms/list-keys", KMS_LIST_KEYS);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/kms/generate-data-key", KMS_GENERATE_DATA_KEY);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/kms/clear-cache", KMS_CLEAR_CACHE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/kms/configure", KMS_CONFIGURE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/kms/start", KMS_SERVICE_CONTROL);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/kms/reload", KMS_SERVICE_CONTROL);
        assert_action(HttpMethod::Delete, "/rustfs/admin/v3/kms/keys/delete", KMS_DELETE_KEY);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/kms/keys/cancel-deletion", KMS_DELETE_KEY);
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/kms/keys/{key_id}", KMS_DESCRIBE_KEY);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/kms/backup", KMS_BACKUP);
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/kms/backup", KMS_BACKUP);
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/kms/localBackupStatus", KMS_BACKUP);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v5/kms/localBackupStatus", KMS_RESTORE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsLocalBackups", KMS_BACKUP);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v5/kmsLocalBackups", KMS_RESTORE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsLocalRestores:validate", KMS_RESTORE);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v5/kmsLocalRestores:validate", KMS_BACKUP);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsLocalRestores", KMS_RESTORE);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v5/kmsLocalRestores", KMS_BACKUP);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsLocalRestores:abort", KMS_RESTORE);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v5/kmsLocalRestores:abort", KMS_BACKUP);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsBackups", KMS_BACKUP);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v5/kmsBackups", KMS_RESTORE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsRestores:validate", KMS_RESTORE);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v5/kmsRestores:validate", KMS_BACKUP);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsRestores", KMS_RESTORE);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v5/kmsRestores", KMS_BACKUP);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsRestores/{restore}:abort", KMS_RESTORE);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v5/kmsRestores/{restore}:abort", KMS_BACKUP);
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/kms/backupStatus", KMS_BACKUP);
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/kms/config", KMS_CONFIGURE);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v5/kms/config", KMS_SERVICE_CONTROL);
        assert_action(HttpMethod::Patch, "/rustfs/admin/v5/kms/config", KMS_CONFIGURE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsKeys", KMS_CONFIGURE);
        assert_action(HttpMethod::Patch, "/rustfs/admin/v5/kmsKeys/{key}", KMS_UPDATE_KEY_DESCRIPTION);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsKeys/{key}:addTags", KMS_TAG_RESOURCE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsKeys/{key}:removeTags", KMS_UNTAG_RESOURCE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsKeys/{key}:enable", KMS_ENABLE_KEY);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsKeys/{key}:disable", KMS_DISABLE_KEY);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsKeys/{key}:scheduleDeletion", KMS_DELETE_KEY);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsKeys/{key}:cancelDeletion", KMS_DELETE_KEY);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsKeys/{key}:rotate", KMS_ROTATE_KEY);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kms:rekey", KMS_REKEY);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v5/kms:rekey", KMS_ROTATE_KEY);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsKeys/{key}:destroy", KMS_DELETE_KEY);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/kmsKeys/{key}:generateDataKey", KMS_GENERATE_DATA_KEY);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v5/kmsKeys/{key}:destroy", KMS_GENERATE_DATA_KEY);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v5/kmsKeys/{key}:generateDataKey", KMS_DELETE_KEY);
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/kmsKeys", KMS_LIST_KEYS);
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/kmsKeys/{key}", KMS_DESCRIBE_KEY);
        assert_not_action(HttpMethod::Patch, "/rustfs/admin/v5/kms/config", KMS_SERVICE_CONTROL);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v5/kmsKeys", KMS_SERVICE_CONTROL);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/kms/restore", KMS_RESTORE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/kms/restore/dry-run", KMS_RESTORE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/kms/restore/abort", KMS_RESTORE);
        assert_action(
            HttpMethod::Post,
            "/rustfs/admin/v3/kms/keys/update-description",
            KMS_UPDATE_KEY_DESCRIPTION,
        );
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/kms/keys/tag", KMS_TAG_RESOURCE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/kms/keys/untag", KMS_UNTAG_RESOURCE);

        // Key metadata updates must not fall back to the service-configuration
        // action: holding it would otherwise imply the right to relabel keys.
        for path in [
            "/rustfs/admin/v3/kms/keys/update-description",
            "/rustfs/admin/v3/kms/keys/tag",
            "/rustfs/admin/v3/kms/keys/untag",
        ] {
            assert_not_action(HttpMethod::Post, path, KMS_CONFIGURE);
        }
    }

    #[test]
    fn route_policy_records_dedicated_tls_actions() {
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/tls/certificate-state", TLS_CERTIFICATE_STATUS);
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/tlsCertificate", TLS_CERTIFICATE_STATUS);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v5/tlsCertificate", TLS_CERTIFICATE_PUBLISH);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/tlsCertificate:publish", TLS_CERTIFICATE_PUBLISH);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v5/tlsCertificate:publish", TLS_CERTIFICATE_STATUS);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/tls/certificate", TLS_CERTIFICATE_PUBLISH);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v3/tls/certificate", CONFIG_UPDATE);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v3/tls/certificate-state", TLS_CERTIFICATE_PUBLISH);
    }

    /// `Critical` marks the routes whose worst case is permanent loss of user
    /// data, so the inventory is pinned in both directions: the KMS key
    /// deletion route may not be quietly downgraded, and no other route may be
    /// promoted without the same review.
    #[test]
    fn route_policy_reserves_critical_risk_for_unrecoverable_destruction() {
        let critical = ADMIN_ROUTE_POLICY_SPECS
            .iter()
            .filter(|spec| spec.risk_level() == RouteRiskLevel::Critical)
            .map(|spec| route_key(spec.method(), spec.path()))
            .collect::<BTreeSet<_>>();

        assert_eq!(
            critical,
            BTreeSet::from([
                route_key(HttpMethod::Delete, "/rustfs/admin/v3/kms/keys/delete"),
                route_key(HttpMethod::Post, "/rustfs/admin/v5/kmsKeys/{key}:destroy")
            ]),
            "the Critical set changed; classify the new route deliberately or restore the old one"
        );
    }

    /// The routes that recover from, or merely describe, a pending deletion are
    /// not Critical: refusing them is what leaves an operator without a way
    /// back.
    #[test]
    fn route_policy_keeps_kms_deletion_recovery_below_critical() {
        for (method, path) in [
            (HttpMethod::Post, "/rustfs/admin/v3/kms/keys/cancel-deletion"),
            (HttpMethod::Get, "/rustfs/admin/v3/kms/keys/{key_id}"),
            (HttpMethod::Get, "/rustfs/admin/v3/kms/keys"),
        ] {
            assert_risk_below_critical(method, path);
        }
    }

    /// Backup and restore expose the whole key inventory at once, so no other
    /// KMS action may reach them: holding `kms:Configure` or a per-key action
    /// must not be enough.
    #[test]
    fn route_policy_isolates_backup_and_restore_from_other_kms_actions() {
        for (method, path) in [
            (HttpMethod::Get, "/rustfs/admin/v3/kms/backup"),
            (HttpMethod::Post, "/rustfs/admin/v3/kms/backup"),
            (HttpMethod::Post, "/rustfs/admin/v3/kms/restore"),
            (HttpMethod::Post, "/rustfs/admin/v3/kms/restore/dry-run"),
            (HttpMethod::Post, "/rustfs/admin/v3/kms/restore/abort"),
        ] {
            for action in [
                SERVER_INFO,
                KMS_CONFIGURE,
                KMS_DESCRIBE_KEY,
                KMS_LIST_KEYS,
                KMS_SERVICE_CONTROL,
                KMS_DELETE_KEY,
            ] {
                assert_not_action(method, path, action);
            }
        }

        // Backup and restore are separate privileges: neither implies the
        // other.
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v3/kms/backup", KMS_RESTORE);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v3/kms/restore", KMS_BACKUP);
    }

    #[test]
    fn route_policy_rejects_server_info_for_sensitive_kms_actions() {
        for (method, path) in [
            (HttpMethod::Post, "/rustfs/admin/v3/kms/generate-data-key"),
            (HttpMethod::Post, "/rustfs/admin/v3/kms/clear-cache"),
            (HttpMethod::Post, "/rustfs/admin/v3/kms/configure"),
            (HttpMethod::Delete, "/rustfs/admin/v3/kms/keys/delete"),
            (HttpMethod::Post, "/rustfs/admin/v3/kms/keys/cancel-deletion"),
            (HttpMethod::Post, "/rustfs/admin/v3/kms/keys/update-description"),
            (HttpMethod::Post, "/rustfs/admin/v3/kms/keys/tag"),
            (HttpMethod::Post, "/rustfs/admin/v3/kms/keys/untag"),
        ] {
            assert_not_action(method, path, SERVER_INFO);
        }
    }

    #[test]
    fn route_policy_allows_server_info_for_ilm_expiry_status() {
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/ilm/expiry/status", SERVER_INFO);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v3/ilm/expiry/status", SET_TIER);
    }

    #[test]
    fn delete_residue_routes_require_heal_admin() {
        assert_action(HttpMethod::Get, "/rustfs/admin/v4/heal/delete-residue", HEAL);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v4/heal/delete-residue", SERVER_INFO);
        assert_action(HttpMethod::Get, "/rustfs/admin/v4/heal/delete-residue/inspect", HEAL);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v4/heal/delete-residue/inspect", SERVER_INFO);
        assert_action(HttpMethod::Post, "/rustfs/admin/v4/heal/delete-residue/discard", HEAL);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v4/heal/delete-residue/discard", SERVER_INFO);
    }

    #[test]
    fn license_inspection_and_installation_have_distinct_permissions() {
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/serverLicense", SERVER_INFO);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v5/serverLicense", CONFIG_UPDATE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/serverLicense:import", CONFIG_UPDATE);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v5/serverLicense:import", SERVER_INFO);
    }

    #[test]
    fn route_policy_requires_config_update_for_scanner_cycle_reset() {
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/scanner/cycle-state/reset", CONFIG_UPDATE);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v3/scanner/cycle-state/reset", SERVER_INFO);
    }

    #[test]
    fn route_policy_requires_server_info_for_scanner_progress_and_config_reads() {
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/scanner/progress", SERVER_INFO);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v3/scanner/progress", CONFIG_UPDATE);
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/scanner/config", SERVER_INFO);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v3/scanner/config", CONFIG_UPDATE);
        assert_action(HttpMethod::Put, "/rustfs/admin/v3/scanner/config", CONFIG_UPDATE);
        assert_not_action(HttpMethod::Put, "/rustfs/admin/v3/scanner/config", SERVER_INFO);
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/scanner/progress", SERVER_INFO);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v5/scanner/progress", CONFIG_UPDATE);
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/scanner/config", SERVER_INFO);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v5/scanner/config", CONFIG_UPDATE);
        assert_action(HttpMethod::Put, "/rustfs/admin/v5/scanner/config", CONFIG_UPDATE);
        assert_not_action(HttpMethod::Put, "/rustfs/admin/v5/scanner/config", SERVER_INFO);
    }

    #[test]
    fn route_policy_requires_config_update_for_scanner_usage_reset() {
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/scanner/usage-state/reset", CONFIG_UPDATE);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v3/scanner/usage-state/reset", SERVER_INFO);
    }

    #[test]
    fn storage_units_read_is_credential_only_and_write_requires_config_update() {
        assert_deferred(
            HttpMethod::Get,
            "/rustfs/admin/v3/storage-units",
            DeferredRoutePolicyReason::CredentialOnly,
        );
        assert_action(HttpMethod::Put, "/rustfs/admin/v3/storage-units", CONFIG_UPDATE);
    }

    #[test]
    fn route_policy_requires_config_update_for_scanner_usage_recovery_intent() {
        assert_action(
            HttpMethod::Get,
            "/rustfs/admin/v3/scanner/usage-state/recovery-intents/{intent_id}",
            CONFIG_UPDATE,
        );
        assert_not_action(
            HttpMethod::Get,
            "/rustfs/admin/v3/scanner/usage-state/recovery-intents/{intent_id}",
            SERVER_INFO,
        );
    }

    #[test]
    fn route_policy_uses_tier_actions_for_mutation_status_and_cancel() {
        for path in [
            "/rustfs/admin/v3/tier/{tier}/mutation",
            "/rustfs/admin/v3/tier/{tier}/mutations/{mutation_id}",
        ] {
            assert_action(HttpMethod::Get, path, LIST_TIER);
            assert_not_action(HttpMethod::Get, path, SET_TIER);
        }
        let cancel = "/rustfs/admin/v3/tier/{tier}/mutations/{mutation_id}";
        assert_action(HttpMethod::Delete, cancel, SET_TIER);
        assert_not_action(HttpMethod::Delete, cancel, LIST_TIER);
    }

    #[test]
    fn route_policy_uses_tier_actions_for_transition_routes() {
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/tier/{tier}/deletion-check", LIST_TIER);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/tier/{tier}/cleanup-retry", SET_TIER);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v3/tier/{tier}/deletion-check", SET_TIER);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v3/tier/{tier}/cleanup-retry", LIST_TIER);
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/ilm/recovery/records", LIST_TIER);
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/ilm/recovery/records/{control_id}", LIST_TIER);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/ilm/recovery/records/{control_id}", SET_TIER);
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/ilm/recovery/exports/{export_id}", SET_TIER);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/ilm/transition/run", SET_TIER);
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/ilm/transition/jobs/{job_id}", SET_TIER);
        assert_action(HttpMethod::Delete, "/rustfs/admin/v3/ilm/transition/jobs/{job_id}", SET_TIER);
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/ilm/transition/reconcile/{transaction_id}", LIST_TIER);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/ilm/transition/reconcile/{transaction_id}", SET_TIER);
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/ilm/transition/state/reconcile", LIST_TIER);
        assert_action(HttpMethod::Post, "/rustfs/admin/v3/ilm/transition/state/reconcile", SET_TIER);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v3/ilm/transition/run", SERVER_INFO);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v3/ilm/recovery/records", SERVER_INFO);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v3/ilm/transition/jobs/{job_id}", SERVER_INFO);
        assert_not_action(HttpMethod::Delete, "/rustfs/admin/v3/ilm/transition/jobs/{job_id}", SERVER_INFO);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v3/ilm/transition/reconcile/{transaction_id}", SET_TIER);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v3/ilm/transition/reconcile/{transaction_id}", LIST_TIER);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v3/ilm/transition/state/reconcile", SET_TIER);
        assert_not_action(HttpMethod::Post, "/rustfs/admin/v3/ilm/transition/state/reconcile", LIST_TIER);
    }

    #[test]
    fn self_service_mutation_routes_defer_policy_to_handlers() {
        for path in [
            "/rustfs/admin/v5/account:changePassword",
            "/rustfs/admin/v5/account/mfa:enroll",
            "/rustfs/admin/v5/account/mfa:activate",
            "/rustfs/admin/v5/account/mfa:disable",
            "/rustfs/admin/v5/account/mfa:regenerateRecoveryCodes",
            "/rustfs/admin/v3/account/password",
            "/rustfs/admin/v3/account/mfa/enroll",
            "/rustfs/admin/v3/account/mfa/activate",
            "/rustfs/admin/v3/account/mfa/disable",
            "/rustfs/admin/v3/account/mfa/recovery-codes",
        ] {
            assert_deferred(HttpMethod::Post, path, DeferredRoutePolicyReason::ContextualAuthorization);
        }
        assert_deferred(HttpMethod::Get, "/rustfs/admin/v3/account/mfa", DeferredRoutePolicyReason::CredentialOnly);
    }

    #[test]
    fn route_policy_matches_legacy_handler_actions() {
        let peer_edit = "/rustfs/admin/v3/site-replication/peer/edit";
        assert_action(HttpMethod::Put, peer_edit, SITE_REPLICATION_OPERATION);
        assert_not_action(HttpMethod::Put, peer_edit, SITE_REPLICATION_ADD);
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/list-remote-targets", GET_BUCKET_TARGET);
        for method in [HttpMethod::Get, HttpMethod::Post] {
            assert_action(method, "/rustfs/admin/v3/inspect-data", INSPECT_DATA);
        }
        for (method, path) in [
            (HttpMethod::Post, "/rustfs/admin/v3/service"),
            (HttpMethod::Put, "/rustfs/admin/v3/set-user-status"),
            (HttpMethod::Get, "/rustfs/admin/v3/decommission/status"),
        ] {
            assert_deferred(method, path, DeferredRoutePolicyReason::MultipleActions);
        }
    }

    #[test]
    fn route_policy_keeps_contextual_auth_deferred() {
        assert_deferred(
            HttpMethod::Put,
            "/rustfs/admin/v3/set-group-status",
            DeferredRoutePolicyReason::MultipleActions,
        );
        assert_deferred(
            HttpMethod::Get,
            "/rustfs/admin/v3/info-service-account",
            DeferredRoutePolicyReason::ContextualAuthorization,
        );
        assert_deferred(
            HttpMethod::Get,
            "/rustfs/admin/v3/datausageinfo",
            DeferredRoutePolicyReason::MultipleActions,
        );
        assert_deferred(HttpMethod::Get, "/rustfs/admin/v3/accountinfo", DeferredRoutePolicyReason::S3Action);
        assert_deferred(
            HttpMethod::Post,
            "/rustfs/admin/v4/account/permissions",
            DeferredRoutePolicyReason::CredentialOnly,
        );
        assert_deferred(
            HttpMethod::Post,
            "/rustfs/admin/v3/object-zip-downloads",
            DeferredRoutePolicyReason::S3Action,
        );
        assert_deferred(
            HttpMethod::Get,
            "/rustfs/admin/v3/object-zip-downloads/{id}.zip",
            DeferredRoutePolicyReason::CredentialOnly,
        );
    }

    #[test]
    fn route_policy_binds_maintenance_and_observations_to_their_existing_actions() {
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/pools:checkConfig", DECOMMISSION);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/pools:enterMaintenance", DECOMMISSION);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/pools:exitMaintenance", DECOMMISSION);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/pools:preflightReload", DECOMMISSION);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/pools:reload", DECOMMISSION);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/nodes/{node}:restart", SERVICE_RESTART);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/nodes/{node}:freeze", SERVICE_FREEZE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/nodes/{node}:unfreeze", SERVICE_FREEZE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/objectDataCache:flush", CONFIG_UPDATE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/nodes/{node}:stop", SERVICE_STOP);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/scanner:resetCycle", CONFIG_UPDATE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/scanner:resetUsage", CONFIG_UPDATE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/decommissions", DECOMMISSION);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/decommissions/{decommission}:cancel", DECOMMISSION);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/decommissions/{decommission}:clear", DECOMMISSION);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/cluster:startRebalance", REBALANCE);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/diagnosticReports", HEALTH_INFO);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/profiles", PROFILING);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/profiles/{profile}:stop", PROFILING);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/healJobs", HEAL);
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/healJobs/{job}", HEAL);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/healJobs/{job}:cancel", HEAL);
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/deleteResidues", HEAL);
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/deleteResidues/{residue}", HEAL);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/deleteResidues/{residue}:discard", HEAL);
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/logEntries", CONSOLE_LOG);
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/traceEntries", TRACE);
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/metricSamples", GET_METRICS);
    }

    #[test]
    fn route_policy_maps_metrics_to_explicit_admin_action() {
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/realtime", GET_METRICS);
    }

    #[test]
    fn route_policy_splits_on_demand_migration_into_set_and_get_actions() {
        assert_action(
            HttpMethod::Put,
            "/rustfs/admin/v3/on-demand-migration/{bucket}",
            SET_BUCKET_ON_DEMAND_MIGRATION,
        );
        assert_action(
            HttpMethod::Delete,
            "/rustfs/admin/v3/on-demand-migration/{bucket}",
            SET_BUCKET_ON_DEMAND_MIGRATION,
        );
        assert_action(
            HttpMethod::Get,
            "/rustfs/admin/v3/on-demand-migration/{bucket}",
            GET_BUCKET_ON_DEMAND_MIGRATION,
        );
        assert_action(
            HttpMethod::Get,
            "/rustfs/admin/v3/on-demand-migration/{bucket}/status",
            GET_BUCKET_ON_DEMAND_MIGRATION,
        );
        // Backfill control (start/cancel) is a write; reading the checkpoint is not.
        assert_action(
            HttpMethod::Post,
            "/rustfs/admin/v3/on-demand-migration/{bucket}/backfill",
            SET_BUCKET_ON_DEMAND_MIGRATION,
        );
        assert_action(
            HttpMethod::Get,
            "/rustfs/admin/v3/on-demand-migration/{bucket}/backfill",
            GET_BUCKET_ON_DEMAND_MIGRATION,
        );
        assert_not_action(
            HttpMethod::Get,
            "/rustfs/admin/v3/on-demand-migration/{bucket}/backfill",
            SET_BUCKET_ON_DEMAND_MIGRATION,
        );
        // Reads never require the write action, and the routes are not bucket-target routes.
        assert_not_action(
            HttpMethod::Get,
            "/rustfs/admin/v3/on-demand-migration/{bucket}",
            SET_BUCKET_ON_DEMAND_MIGRATION,
        );
        assert_not_action(HttpMethod::Put, "/rustfs/admin/v3/on-demand-migration/{bucket}", SET_BUCKET_TARGET);
    }

    #[test]
    fn route_policy_requires_dedicated_inspect_action_for_encrypted_archive() {
        assert_action(HttpMethod::Post, "/rustfs/admin/v4/inspect/archive", INSPECT_DATA);
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/inspectionArchives", INSPECT_DATA);
    }

    #[test]
    fn route_policy_requires_inspect_action_for_gateway_key_inventory() {
        assert_action(HttpMethod::Post, "/rustfs/admin/v5/pluginDelegations", CREATE_PLUGIN_DELEGATION);
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/pluginDelegations/{delegation}", GET_PLUGIN_DELEGATION);
        assert_action(
            HttpMethod::Post,
            "/rustfs/admin/v5/pluginDelegations/{delegation}:revoke",
            REVOKE_PLUGIN_DELEGATION,
        );
        assert_action(
            HttpMethod::Post,
            "/rustfs/admin/v5/pluginDelegations/{delegation}:issueAttempt",
            ISSUE_PLUGIN_ATTEMPT,
        );
        assert_action(
            HttpMethod::Post,
            "/rustfs/admin/v5/pluginDelegations/{delegation}/runs",
            SUBMIT_PLUGIN_JOB,
        );
        assert_action(
            HttpMethod::Get,
            "/rustfs/admin/v5/pluginDelegations/{delegation}/runs/{run}",
            GET_PLUGIN_RUN,
        );
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/pluginDelegations/{delegation}/runs", LIST_PLUGIN_RUNS);
        assert_action(
            HttpMethod::Get,
            "/rustfs/admin/v5/pluginDelegations/{delegation}/runs/{run}/events",
            LIST_PLUGIN_RUNS,
        );
        assert_action(
            HttpMethod::Post,
            "/rustfs/admin/v5/pluginDelegations/{delegation}/runs/{run}:cancel",
            CANCEL_PLUGIN_RUN,
        );
        assert_action(
            HttpMethod::Post,
            "/rustfs/admin/v5/pluginDelegations/{delegation}/runs/{run}:replay",
            REPLAY_PLUGIN_RUN,
        );
        assert_action(HttpMethod::Get, "/rustfs/admin/v5/gatewayKeyInventory", INSPECT_DATA);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v5/gatewayKeyInventory", SERVER_INFO);
        assert_action(HttpMethod::Get, "/rustfs/admin/v3/gateway-key-inventory", INSPECT_DATA);
        assert_not_action(HttpMethod::Get, "/rustfs/admin/v3/gateway-key-inventory", SERVER_INFO);
    }

    #[test]
    fn route_policy_requires_operation_for_site_replication_diagnostics() {
        for path in [
            "/rustfs/admin/v3/site-replication/devnull",
            "/rustfs/admin/v3/site-replication/netperf",
        ] {
            assert_action(HttpMethod::Post, path, SITE_REPLICATION_OPERATION);
            assert_not_action(HttpMethod::Post, path, SITE_REPLICATION_INFO);
        }
    }

    #[test]
    fn route_policy_accepts_minio_style_site_replication_join_alias() {
        assert_action(HttpMethod::Put, "/rustfs/admin/v3/site-replication/join", SITE_REPLICATION_ADD);
    }

    #[test]
    fn route_policy_requires_operation_for_site_replication_repair() {
        assert_action(HttpMethod::Put, "/rustfs/admin/v3/site-replication/repair", SITE_REPLICATION_OPERATION);
        assert_action(
            HttpMethod::Get,
            "/rustfs/admin/v3/site-replication/repair/status",
            SITE_REPLICATION_OPERATION,
        );
    }

    fn route_policy_inventory_keys() -> BTreeSet<String> {
        ADMIN_ROUTE_POLICY_SPECS
            .iter()
            .map(|spec| route_key(spec.method(), spec.path()))
            .chain(
                DEFERRED_ADMIN_ROUTE_POLICIES
                    .iter()
                    .map(|policy| route_key(policy.method(), policy.path())),
            )
            .collect()
    }

    fn route_key(method: HttpMethod, path: &str) -> String {
        format!("{}|{}", method.as_str(), path)
    }

    fn assert_action(method: HttpMethod, path: &str, action: AdminActionRef) {
        let spec = ADMIN_ROUTE_POLICY_SPECS
            .iter()
            .find(|spec| spec.method() == method && spec.path() == path)
            .expect("expected direct route policy");
        assert_eq!(spec.access().admin_action(), Some(action));
    }

    fn assert_not_action(method: HttpMethod, path: &str, action: AdminActionRef) {
        let spec = ADMIN_ROUTE_POLICY_SPECS
            .iter()
            .find(|spec| spec.method() == method && spec.path() == path)
            .expect("expected direct route policy");
        assert_ne!(spec.access().admin_action(), Some(action));
    }

    fn assert_risk_below_critical(method: HttpMethod, path: &str) {
        let spec = ADMIN_ROUTE_POLICY_SPECS
            .iter()
            .find(|spec| spec.method() == method && spec.path() == path)
            .expect("expected direct route policy");
        assert_ne!(spec.risk_level(), RouteRiskLevel::Critical, "{path} must not be Critical");
    }

    fn assert_public(method: HttpMethod, path: &str, kind: PublicRouteKind) {
        let spec = ADMIN_ROUTE_POLICY_SPECS
            .iter()
            .find(|spec| spec.method() == method && spec.path() == path)
            .expect("expected public route policy");
        assert_eq!(spec.access().public_kind(), Some(kind));
    }

    fn assert_deferred(method: HttpMethod, path: &str, reason: DeferredRoutePolicyReason) {
        let policy = DEFERRED_ADMIN_ROUTE_POLICIES
            .iter()
            .find(|policy| policy.method() == method && policy.path() == path)
            .expect("expected deferred route policy");
        assert_eq!(policy.reason(), reason);
    }

    #[test]
    fn method_mapping_matches_registered_route_format() {
        assert_eq!(route_key(HttpMethod::Get, "/health"), Method::GET.as_str().to_string() + "|/health");
    }
}
