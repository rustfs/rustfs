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

use crate::admin::{
    handlers::health,
    router::{AdminOperation, S3Router},
    storage_api::replication::{AUDITED_REPLICA_REPAIR_PATH, REPLICA_TAG_REPAIR_PATH},
};
use crate::server::{
    ADMIN_PREFIX, HEALTH_PREFIX, HEALTH_READY_PATH, MINIO_ADMIN_PREFIX, PROFILE_CPU_PATH, PROFILE_MEMORY_PATH,
    TABLE_CATALOG_COMPAT_PREFIX, TABLE_CATALOG_PREFIX,
};
use hyper::Method;
use serial_test::serial;
use std::collections::BTreeSet;
use temp_env::with_var;

fn admin_path(path: &str) -> String {
    format!("{}{}", ADMIN_PREFIX, path)
}

fn compat_admin_alias_path(path: &str) -> String {
    format!("{}{}", MINIO_ADMIN_PREFIX, path)
}

fn table_catalog_path(path: &str) -> String {
    format!("{}{}", TABLE_CATALOG_PREFIX, path)
}

fn compat_table_catalog_path(path: &str) -> String {
    format!("{}{}", TABLE_CATALOG_COMPAT_PREFIX, path)
}

#[derive(Debug)]
struct RouteMatrixEntry {
    method: Method,
    pattern: String,
    sample: String,
}

fn route(method: Method, pattern: impl Into<String>) -> RouteMatrixEntry {
    let pattern = pattern.into();
    RouteMatrixEntry {
        method,
        sample: pattern.clone(),
        pattern,
    }
}

fn route_sample(method: Method, pattern: impl Into<String>, sample: impl Into<String>) -> RouteMatrixEntry {
    RouteMatrixEntry {
        method,
        pattern: pattern.into(),
        sample: sample.into(),
    }
}

fn admin_route(method: Method, pattern: &str) -> RouteMatrixEntry {
    route(method, admin_path(pattern))
}

fn admin_route_sample(method: Method, pattern: &str, sample: &str) -> RouteMatrixEntry {
    route_sample(method, admin_path(pattern), admin_path(sample))
}

fn table_route(method: Method, pattern: &str) -> RouteMatrixEntry {
    route(method, table_catalog_path(pattern))
}

fn table_route_sample(method: Method, pattern: &str, sample: &str) -> RouteMatrixEntry {
    route_sample(method, table_catalog_path(pattern), table_catalog_path(sample))
}

fn compat_table_route(method: Method, pattern: &str) -> RouteMatrixEntry {
    route(method, compat_table_catalog_path(pattern))
}

fn compat_table_route_sample(method: Method, pattern: &str, sample: &str) -> RouteMatrixEntry {
    route_sample(method, compat_table_catalog_path(pattern), compat_table_catalog_path(sample))
}

fn route_key(method: &Method, path: &str) -> String {
    format!("{}|{}", method.as_str(), path)
}

fn route_key_set(routes: &[RouteMatrixEntry]) -> BTreeSet<String> {
    routes.iter().map(|route| route_key(&route.method, &route.pattern)).collect()
}

fn assert_route(router: &S3Router<AdminOperation>, method: Method, path: &str) {
    assert!(
        router.contains_route(method.clone(), path),
        "expected route missing: {} {}",
        method.as_str(),
        path
    );
}

fn registered_admin_router() -> S3Router<AdminOperation> {
    with_var(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("true"), || {
        let mut router = S3Router::new(false);
        super::register_admin_routes(&mut router).expect("register production admin routes");
        router
    })
}

fn expected_admin_route_matrix() -> Vec<RouteMatrixEntry> {
    vec![
        admin_route(Method::GET, "/v5/apiCapabilities"),
        admin_route(Method::GET, "/v5/serverLicense"),
        admin_route(Method::POST, "/v5/serverLicense:import"),
        admin_route(Method::POST, "/v5/uploads"),
        admin_route_sample(Method::GET, "/v5/uploads/{upload}", "/v5/uploads/example"),
        admin_route_sample(Method::DELETE, "/v5/uploads/{upload}", "/v5/uploads/example"),
        admin_route_sample(Method::PUT, "/media/v5/uploads/{upload}", "/media/v5/uploads/example"),
        admin_route(Method::POST, "/v5/iamExports"),
        admin_route_sample(Method::GET, "/v5/artifacts/{artifact}", "/v5/artifacts/example"),
        admin_route_sample(Method::GET, "/media/v5/artifacts/{artifact}", "/media/v5/artifacts/example"),
        admin_route_sample(Method::GET, "/v5/buckets/{bucket}/quota", "/v5/buckets/photos/quota"),
        admin_route_sample(Method::PATCH, "/v5/buckets/{bucket}/quota", "/v5/buckets/photos/quota"),
        admin_route_sample(Method::POST, "/v5/buckets/{bucket}/quota:clear", "/v5/buckets/photos/quota:clear"),
        admin_route(Method::GET, "/v5/account"),
        admin_route(Method::GET, "/v5/account/usage"),
        admin_route(Method::GET, "/v5/account/adminStatus"),
        admin_route(Method::GET, "/v5/account/mfa"),
        admin_route(Method::POST, "/v5/account:changePassword"),
        admin_route(Method::POST, "/v5/account/mfa:enroll"),
        admin_route(Method::POST, "/v5/account/mfa:activate"),
        admin_route(Method::POST, "/v5/account/mfa:disable"),
        admin_route(Method::POST, "/v5/account/mfa:regenerateRecoveryCodes"),
        admin_route(Method::POST, "/v5/account:beginMfaChallenge"),
        admin_route(Method::POST, "/v5/account:checkPermissions"),
        admin_route_sample(Method::GET, "/v5/configSections/{section}", "/v5/configSections/notify_webhook:primary"),
        admin_route_sample(
            Method::PATCH,
            "/v5/configSections/{section}",
            "/v5/configSections/identity_openid:primary",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/configSections/{section}:reset",
            "/v5/configSections/identity_openid:primary:reset",
        ),
        admin_route_sample(Method::GET, "/v5/configSchemas/{schema}", "/v5/configSchemas/scanner"),
        admin_route(Method::GET, "/v5/configRevisions"),
        admin_route(Method::GET, "/v5/configuration"),
        admin_route(Method::PATCH, "/v5/configuration"),
        admin_route_sample(
            Method::POST,
            "/v5/configRevisions/{revision}:restore",
            "/v5/configRevisions/22af8946-73b1-4d42-89b4-e3656d2a64aa:restore",
        ),
        admin_route(Method::POST, "/v5/configRevisions:purge"),
        admin_route(Method::GET, "/v5/storageUnits"),
        admin_route(Method::PATCH, "/v5/storageUnits"),
        admin_route_sample(Method::GET, "/v5/buckets/{bucket}/kvOverview", "/v5/buckets/photos/kvOverview"),
        admin_route_sample(
            Method::POST,
            "/v5/buckets/{bucket}/kvEntries:verifyRead",
            "/v5/buckets/photos/kvEntries:verifyRead",
        ),
        admin_route_sample(Method::GET, "/v5/buckets/{bucket}/quotaStats", "/v5/buckets/photos/quotaStats"),
        admin_route(Method::GET, "/v5/runtimeCapabilities"),
        admin_route(Method::GET, "/v5/releaseInfo"),
        admin_route(Method::GET, "/v5/moduleSwitches"),
        admin_route(Method::PATCH, "/v5/moduleSwitches"),
        admin_route(Method::GET, "/v5/extensions"),
        admin_route(Method::GET, "/v5/extensionInstances"),
        admin_route(Method::GET, "/v5/plugins"),
        admin_route(Method::GET, "/v5/pluginInstances"),
        admin_route_sample(
            Method::GET,
            "/v5/pluginInstances/{instance}",
            "/v5/pluginInstances/builtin:webhook:notify:primary",
        ),
        admin_route(Method::POST, "/v5/pluginInstances"),
        admin_route_sample(
            Method::PATCH,
            "/v5/pluginInstances/{instance}",
            "/v5/pluginInstances/builtin:webhook:notify:primary",
        ),
        admin_route_sample(
            Method::DELETE,
            "/v5/pluginInstances/{instance}",
            "/v5/pluginInstances/builtin:webhook:notify:primary",
        ),
        admin_route(Method::GET, "/v5/auditTargets"),
        admin_route(Method::GET, "/v5/notificationTargets"),
        admin_route(Method::POST, "/v5/auditTargets"),
        admin_route_sample(Method::PATCH, "/v5/auditTargets/{target}", "/v5/auditTargets/webhook:primary"),
        admin_route_sample(Method::DELETE, "/v5/auditTargets/{target}", "/v5/auditTargets/webhook:primary"),
        admin_route(Method::POST, "/v5/notificationTargets"),
        admin_route_sample(
            Method::PATCH,
            "/v5/notificationTargets/{target}",
            "/v5/notificationTargets/webhook:primary",
        ),
        admin_route_sample(
            Method::DELETE,
            "/v5/notificationTargets/{target}",
            "/v5/notificationTargets/webhook:primary",
        ),
        admin_route_sample(
            Method::GET,
            "/v5/notificationTargets/{target}/subscriptions",
            "/v5/notificationTargets/webhook:primary/subscriptions",
        ),
        admin_route(Method::GET, "/v5/users"),
        admin_route(Method::POST, "/v5/users"),
        admin_route_sample(Method::POST, "/v5/users/{user}:setAccess", "/v5/users/example:setAccess"),
        admin_route_sample(Method::POST, "/v5/users/{user}:resetSecret", "/v5/users/example:resetSecret"),
        admin_route_sample(Method::POST, "/v5/users/{user}:resetMfa", "/v5/users/example:resetMfa"),
        admin_route_sample(Method::GET, "/v5/users/{user}", "/v5/users/example"),
        admin_route_sample(Method::DELETE, "/v5/users/{user}", "/v5/users/example"),
        admin_route_sample(Method::POST, "/v5/users/{user}:enable", "/v5/users/example:enable"),
        admin_route_sample(Method::POST, "/v5/users/{user}:disable", "/v5/users/example:disable"),
        admin_route_sample(Method::GET, "/v5/users/{user}/mfa", "/v5/users/example/mfa"),
        admin_route(Method::GET, "/v5/serviceAccounts"),
        admin_route_sample(Method::GET, "/v5/serviceAccounts/{service_account}", "/v5/serviceAccounts/example"),
        admin_route(Method::POST, "/v5/serviceAccounts"),
        admin_route(Method::POST, "/v5/serviceAccounts:issue"),
        admin_route_sample(Method::PATCH, "/v5/serviceAccounts/{service_account}", "/v5/serviceAccounts/example"),
        admin_route_sample(
            Method::POST,
            "/v5/serviceAccounts/{service_account}:rotateSecret",
            "/v5/serviceAccounts/example:rotateSecret",
        ),
        admin_route_sample(Method::DELETE, "/v5/serviceAccounts/{service_account}", "/v5/serviceAccounts/example"),
        admin_route(Method::GET, "/v5/accessKeys"),
        admin_route_sample(Method::GET, "/v5/accessKeys/{key}", "/v5/accessKeys/example"),
        admin_route(Method::POST, "/v5/accessKeys:search"),
        admin_route(Method::POST, "/v5/accessKeys:revokeSessions"),
        admin_route_sample(Method::GET, "/v5/temporaryAccounts/{temporary_account}", "/v5/temporaryAccounts/example"),
        admin_route(Method::GET, "/peer/v5/siteReplication/removalCapabilities"),
        admin_route(Method::PUT, "/peer/v5/siteReplication/removeMember"),
        admin_route(Method::GET, "/peer/v5/siteReplication/metadata"),
        admin_route(Method::POST, "/peer/v5/siteReplication/speedTest"),
        admin_route(Method::PUT, "/peer/v5/siteReplication/join"),
        admin_route(Method::PUT, "/peer/v5/siteReplication/bucketOperations"),
        admin_route(Method::PUT, "/peer/v5/siteReplication/iamItem"),
        admin_route(Method::PUT, "/peer/v5/siteReplication/bucketMetadata"),
        admin_route(Method::GET, "/peer/v5/siteReplication/identityProviderSettings"),
        admin_route(Method::PUT, "/peer/v5/siteReplication/editCapabilities"),
        admin_route(Method::PUT, "/peer/v5/siteReplication/edit"),
        admin_route(Method::PUT, "/peer/v5/siteReplication/remove"),
        admin_route(Method::GET, "/auth/v5/oidc/providers"),
        admin_route_sample(Method::GET, "/auth/v5/oidc/authorize/{provider_id}", "/auth/v5/oidc/authorize/default"),
        admin_route_sample(Method::GET, "/auth/v5/oidc/callback/{provider_id}", "/auth/v5/oidc/callback/default"),
        admin_route(Method::GET, "/auth/v5/oidc/logout"),
        admin_route_sample(
            Method::POST,
            "/auth/v5/oidc/backchannel-logout/{provider_id}",
            "/auth/v5/oidc/backchannel-logout/default",
        ),
        admin_route(Method::GET, "/media/v5/replicaRepair"),
        admin_route(Method::POST, "/media/v5/replicaRepair"),
        admin_route_sample(
            Method::GET,
            "/media/v5/objectZipDownloads/{id}.zip",
            "/media/v5/objectZipDownloads/eacb62ab-a6bd-4365-baaa-eebf7566432c.zip",
        ),
        admin_route(Method::POST, "/media/v5/speedTest"),
        admin_route(Method::GET, "/media/v5/speedTest"),
        admin_route(Method::GET, "/media/v5/inspectData"),
        admin_route(Method::POST, "/media/v5/inspectData"),
        admin_route_sample(
            Method::POST,
            "/peer/v5/replicaRepair/tags/{bucket}",
            "/peer/v5/replicaRepair/tags/demo-bucket",
        ),
        admin_route_sample(
            Method::POST,
            "/peer/v5/replicaRepair/metadata/{bucket}",
            "/peer/v5/replicaRepair/metadata/demo-bucket",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/buckets/{bucket}/integrityJobs:createFromManifest",
            "/v5/buckets/example-bucket/integrityJobs:createFromManifest",
        ),
        admin_route(Method::GET, "/v5/configuration/directives"),
        admin_route(Method::PUT, "/v5/configuration/directives"),
        admin_route(Method::GET, "/v5/deleteResidueInspection"),
        admin_route(Method::GET, "/media/v5/realtime"),
        admin_route(Method::GET, "/v5/oidcRuntime"),
        admin_route(Method::GET, "/v5/identityProviders"),
        admin_route_sample(Method::GET, "/v5/identityProviders/{provider}", "/v5/identityProviders/oidc:default"),
        admin_route(Method::POST, "/v5/identityProviders"),
        admin_route_sample(Method::PATCH, "/v5/identityProviders/{provider}", "/v5/identityProviders/oidc:default"),
        admin_route_sample(Method::DELETE, "/v5/identityProviders/{provider}", "/v5/identityProviders/oidc:default"),
        admin_route(Method::POST, "/v5/identityProviders:validate"),
        admin_route_sample(
            Method::POST,
            "/v5/identityProviders/{provider}:revokeTokens",
            "/v5/identityProviders/oidc:default:revokeTokens",
        ),
        admin_route(Method::POST, "/v5/policyBindings:batchReplace"),
        admin_route(Method::POST, "/v5/users:batchDelete"),
        admin_route(Method::POST, "/v5/serviceAccounts:batchDelete"),
        admin_route(Method::GET, "/v5/groups"),
        admin_route(Method::POST, "/v5/groups"),
        admin_route(Method::POST, "/v5/groups:batchModifyMembers"),
        admin_route(Method::POST, "/v5/buckets:provision"),
        admin_route(Method::DELETE, "/v5/buckets/{bucket}"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/objects:modifyTags"),
        admin_route(Method::POST, "/v5/objectZipDownloads"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/objectDeletions"),
        admin_route(Method::POST, "/v5/objectTransfers"),
        admin_route(Method::PATCH, "/v5/buckets/{bucket}/migration"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/migration:reset"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/backfill:start"),
        admin_route(Method::GET, "/v5/buckets/{bucket}/durability"),
        admin_route(Method::PATCH, "/v5/buckets/{bucket}/durability"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/durability:reset"),
        admin_route(Method::GET, "/v5/buckets/{bucket}/etagConfig"),
        admin_route(Method::PATCH, "/v5/buckets/{bucket}/etagConfig"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/etagConfig:reset"),
        admin_route(Method::GET, "/v5/buckets/{bucket}/hourlyLifecycle"),
        admin_route(Method::PATCH, "/v5/buckets/{bucket}/hourlyLifecycle"),
        admin_route(Method::GET, "/v5/buckets/{bucket}/usage"),
        admin_route(Method::GET, "/v5/integrityReadiness"),
        admin_route(Method::GET, "/v5/buckets/{bucket}/integrityInventory"),
        admin_route(Method::GET, "/v5/buckets/{bucket}/integrityJobs/{job}"),
        admin_route(Method::GET, "/v5/siteReplication/adminEndpoint"),
        admin_route(Method::PUT, "/v5/siteReplication/adminEndpoint"),
        admin_route(Method::GET, "/v5/siteReplication/metadata"),
        admin_route(Method::GET, "/v5/siteReplication/repairStatus"),
        admin_route(Method::GET, "/v5/siteReplication/removalCapabilities"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/quota:check"),
        admin_route(Method::POST, "/v5/buckets:migrateQuotaProtocol"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/integrityJobs"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/integrityJobs/{job}:pause"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/integrityJobs/{job}:resume"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/integrityJobs/{job}:cancel"),
        admin_route(Method::GET, "/v5/tierStats"),
        admin_route(Method::POST, "/v5/tiers/{tier}:verify"),
        admin_route(Method::GET, "/v5/tiers/{tier}/latestMutation"),
        admin_route(Method::GET, "/v5/tiers/{tier}/mutations/{mutation}"),
        admin_route(Method::GET, "/v5/batchJobs"),
        admin_route(Method::GET, "/v5/batchJobs/{job}"),
        admin_route(Method::GET, "/v5/batchJobs/{job}/status"),
        admin_route(Method::POST, "/v5/batchJobs"),
        admin_route(Method::POST, "/v5/batchJobs/{job}:cancel"),
        admin_route(Method::GET, "/v5/transitionJobs/{job}"),
        admin_route(Method::GET, "/v5/transitionTransactions/{transaction}"),
        admin_route(Method::GET, "/v5/transitionState"),
        admin_route(Method::GET, "/v5/recoveryRecords"),
        admin_route(Method::GET, "/v5/recoveryRecords/{record}"),
        admin_route(Method::GET, "/v5/replicationMetrics"),
        admin_route(Method::GET, "/v5/replicationFailures"),
        admin_route(Method::GET, "/v5/legacyReplicaMetadata"),
        admin_route(Method::POST, "/v5/siteReplication:testNetwork"),
        admin_route(Method::POST, "/v5/buckets/{bucket}:recover"),
        admin_route(Method::POST, "/v5/bucketMetadataExports"),
        admin_route(Method::POST, "/v5/iamImports"),
        admin_route(Method::POST, "/v5/bucketMetadataImports"),
        admin_route(Method::POST, "/v5/replicationDiffs"),
        admin_route(Method::POST, "/v5/buckets/{bucket}:repairReplicaMetadata"),
        admin_route(Method::POST, "/v5/buckets/{bucket}:repairReplicaTags"),
        admin_route(Method::POST, "/v5/legacyReplicaMetadata:repair"),
        admin_route(Method::POST, "/v5/siteResyncs"),
        admin_route(Method::POST, "/v5/siteResyncs/{resync}:cancel"),
        admin_route(Method::PATCH, "/v5/siteReplication"),
        admin_route(Method::POST, "/v5/siteReplication:editState"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/replicationTargets"),
        admin_route(Method::PATCH, "/v5/buckets/{bucket}/replicationTargets/{target}"),
        admin_route(Method::POST, "/v5/siteReplication:rotateServiceAccount"),
        admin_route(Method::PATCH, "/v5/replicationSites/{site}"),
        admin_route(Method::POST, "/v5/tiers"),
        admin_route(Method::PATCH, "/v5/tiers/{tier}"),
        admin_route(Method::DELETE, "/v5/tiers/{tier}"),
        admin_route(Method::POST, "/v5/tiers:clear"),
        admin_route(Method::POST, "/v5/tiers/{tier}:retryCleanup"),
        admin_route(Method::POST, "/v5/tiers/{tier}/mutations/{mutation}:cancel"),
        admin_route(Method::POST, "/v5/recoveryRecords/{record}:export"),
        admin_route(Method::POST, "/v5/transitionJobs"),
        admin_route(Method::POST, "/v5/transitionJobs/{job}:cancel"),
        admin_route(Method::POST, "/v5/transitionTransactions/{transaction}:reconcile"),
        admin_route(Method::POST, "/v5/transitionState:reconcile"),
        admin_route(Method::POST, "/v5/recoveryRecords/{record}:abandonRemoteCleanup"),
        admin_route(Method::POST, "/v5/recoveryRecords/{record}:retryTransition"),
        admin_route(Method::POST, "/v5/siteReplication:addSites"),
        admin_route(Method::POST, "/v5/siteReplication:removeSites"),
        admin_route(Method::POST, "/v5/siteReplication:repair"),
        admin_route_sample(
            Method::POST,
            "/v5/bucketSetups/{setup}:resume",
            "/v5/bucketSetups/b953f371-9337-485b-88e7-55ea90ba3143:resume",
        ),
        admin_route_sample(Method::GET, "/v5/groups/{group}", "/v5/groups/example"),
        admin_route_sample(Method::DELETE, "/v5/groups/{group}", "/v5/groups/example"),
        admin_route_sample(Method::POST, "/v5/groups/{group}:addMembers", "/v5/groups/example:addMembers"),
        admin_route_sample(Method::POST, "/v5/groups/{group}:removeMembers", "/v5/groups/example:removeMembers"),
        admin_route_sample(Method::POST, "/v5/groups/{group}:enable", "/v5/groups/example:enable"),
        admin_route_sample(Method::POST, "/v5/groups/{group}:disable", "/v5/groups/example:disable"),
        admin_route(Method::GET, "/v5/policies"),
        admin_route(Method::POST, "/v5/policies"),
        admin_route_sample(Method::GET, "/v5/policies/{policy}", "/v5/policies/example"),
        admin_route_sample(Method::PATCH, "/v5/policies/{policy}", "/v5/policies/example"),
        admin_route_sample(Method::DELETE, "/v5/policies/{policy}", "/v5/policies/example"),
        admin_route(Method::POST, "/v5/policyBindings:attach"),
        admin_route(Method::POST, "/v5/policyBindings:detach"),
        admin_route(Method::POST, "/v5/policyBindings:replace"),
        admin_route(Method::POST, "/v5/policyBindings:search"),
        admin_route(Method::GET, "/v5/cluster"),
        admin_route(Method::GET, "/v5/pools"),
        admin_route_sample(
            Method::GET,
            "/v5/pools/{pool}",
            "/v5/pools/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        ),
        admin_route(Method::GET, "/v5/poolMaintenance"),
        admin_route(Method::GET, "/v5/decommissions"),
        admin_route(Method::POST, "/v5/pools:checkConfig"),
        admin_route(Method::POST, "/v5/pools:enterMaintenance"),
        admin_route(Method::POST, "/v5/pools:exitMaintenance"),
        admin_route(Method::POST, "/v5/pools:preflightReload"),
        admin_route(Method::POST, "/v5/pools:reload"),
        admin_route_sample(
            Method::POST,
            "/v5/nodes/{node}:restart",
            "/v5/nodes/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:restart",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/nodes/{node}:stop",
            "/v5/nodes/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:stop",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/nodes/{node}:freeze",
            "/v5/nodes/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:freeze",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/nodes/{node}:unfreeze",
            "/v5/nodes/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:unfreeze",
        ),
        admin_route(Method::POST, "/v5/objectDataCache:flush"),
        admin_route(Method::POST, "/v5/scanner:resetCycle"),
        admin_route(Method::POST, "/v5/scanner:resetUsage"),
        admin_route(Method::POST, "/v5/decommissions"),
        admin_route_sample(
            Method::POST,
            "/v5/decommissions/{decommission}:cancel",
            "/v5/decommissions/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:cancel",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/decommissions/{decommission}:clear",
            "/v5/decommissions/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:clear",
        ),
        admin_route(Method::POST, "/v5/cluster:startRebalance"),
        admin_route(Method::POST, "/v5/speedTests"),
        admin_route(Method::POST, "/v5/diagnosticReports"),
        admin_route(Method::POST, "/v5/healJobs"),
        admin_route_sample(Method::GET, "/v5/healJobs/{job}", "/v5/healJobs/b953f371-9337-485b-88e7-55ea90ba3143"),
        admin_route_sample(
            Method::POST,
            "/v5/healJobs/{job}:cancel",
            "/v5/healJobs/b953f371-9337-485b-88e7-55ea90ba3143:cancel",
        ),
        admin_route(Method::GET, "/v5/healResponsibilities"),
        admin_route_sample(
            Method::GET,
            "/v5/nodes/{node}/healResponsibilities",
            "/v5/nodes/sample/healResponsibilities",
        ),
        admin_route_sample(
            Method::GET,
            "/v5/nodes/{node}/healResponsibilities/{responsibility}",
            "/v5/nodes/sample/healResponsibilities/sample",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/healResponsibilities/{responsibility}:refresh",
            "/v5/healResponsibilities/sample:refresh",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/healResponsibilities/{responsibility}:recheck",
            "/v5/healResponsibilities/sample:recheck",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/healResponsibilities/{responsibility}:acceptUnverifiedRisk",
            "/v5/healResponsibilities/sample:acceptUnverifiedRisk",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/nodes/{node}/healResponsibilities/{responsibility}:refresh",
            "/v5/nodes/sample/healResponsibilities/sample:refresh",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/nodes/{node}/healResponsibilities/{responsibility}:recheck",
            "/v5/nodes/sample/healResponsibilities/sample:recheck",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/nodes/{node}/healResponsibilities/{responsibility}:acceptUnverifiedRisk",
            "/v5/nodes/sample/healResponsibilities/sample:acceptUnverifiedRisk",
        ),
        admin_route(Method::GET, "/v5/topLocks"),
        admin_route(Method::GET, "/v5/locks"),
        admin_route_sample(Method::POST, "/v5/locks/{lock}:forceUnlock", "/v5/locks/sample:forceUnlock"),
        admin_route(Method::GET, "/v5/deleteResidues"),
        admin_route_sample(Method::GET, "/v5/deleteResidues/{residue}", "/v5/deleteResidues/sample"),
        admin_route_sample(Method::POST, "/v5/deleteResidues/{residue}:discard", "/v5/deleteResidues/sample:discard"),
        admin_route(Method::GET, "/v5/logEntries"),
        admin_route(Method::GET, "/v5/traceEntries"),
        admin_route(Method::GET, "/v5/metricSamples"),
        admin_route(Method::GET, "/v5/rebalance"),
        admin_route(Method::GET, "/v5/kms"),
        admin_route(Method::POST, "/v5/kms:configure"),
        admin_route(Method::POST, "/v5/kms:reconfigure"),
        admin_route(Method::POST, "/v5/kms:start"),
        admin_route(Method::POST, "/v5/kms:stop"),
        admin_route(Method::POST, "/v5/kms:reload"),
        admin_route(Method::POST, "/v5/kms:clearCache"),
        admin_route(Method::GET, "/v5/kms/status"),
        admin_route(Method::GET, "/v5/kms/config"),
        admin_route(Method::PATCH, "/v5/kms/config"),
        admin_route(Method::POST, "/v5/kmsKeys"),
        admin_route(Method::GET, "/v5/kmsKeys"),
        admin_route(Method::GET, "/v5/kmsKeys/{key}"),
        admin_route(Method::PATCH, "/v5/kmsKeys/{key}"),
        admin_route(Method::POST, "/v5/kmsKeys/{key}:addTags"),
        admin_route(Method::POST, "/v5/kmsKeys/{key}:removeTags"),
        admin_route(Method::POST, "/v5/kmsKeys/{key}:enable"),
        admin_route(Method::POST, "/v5/kmsKeys/{key}:disable"),
        admin_route(Method::POST, "/v5/kmsKeys/{key}:scheduleDeletion"),
        admin_route(Method::POST, "/v5/kmsKeys/{key}:cancelDeletion"),
        admin_route(Method::POST, "/v5/kmsKeys/{key}:rotate"),
        admin_route(Method::POST, "/v5/kmsKeys/{key}:destroy"),
        admin_route(Method::POST, "/v5/kmsKeys/{key}:generateDataKey"),
        admin_route(Method::GET, "/v5/kms/localBackupStatus"),
        admin_route(Method::POST, "/v5/kmsLocalBackups"),
        admin_route(Method::POST, "/v5/kmsLocalRestores:validate"),
        admin_route(Method::POST, "/v5/kmsLocalRestores"),
        admin_route(Method::POST, "/v5/kmsLocalRestores:abort"),
        admin_route(Method::POST, "/v5/kmsBackups"),
        admin_route(Method::POST, "/v5/kmsRestores:validate"),
        admin_route(Method::POST, "/v5/kmsRestores"),
        admin_route(Method::POST, "/v5/kmsRestores/{restore}:abort"),
        admin_route(Method::GET, "/v5/kms/backupStatus"),
        admin_route(Method::GET, "/v5/tlsCertificate"),
        admin_route(Method::POST, "/v5/tlsCertificate:publish"),
        admin_route(Method::POST, "/v5/pluginDelegations"),
        admin_route_sample(
            Method::GET,
            "/v5/pluginDelegations/{delegation}",
            "/v5/pluginDelegations/0123456789abcdef0123456789abcdef",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/pluginDelegations/{delegation}:revoke",
            "/v5/pluginDelegations/0123456789abcdef0123456789abcdef:revoke",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/pluginDelegations/{delegation}:issueAttempt",
            "/v5/pluginDelegations/0123456789abcdef0123456789abcdef:issueAttempt",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/pluginDelegations/{delegation}/runs",
            "/v5/pluginDelegations/0123456789abcdef0123456789abcdef/runs",
        ),
        admin_route_sample(
            Method::GET,
            "/v5/pluginDelegations/{delegation}/runs/{run}",
            "/v5/pluginDelegations/0123456789abcdef0123456789abcdef/runs/4ec1cc6a-53ca-4a51-9370-801c08517df8",
        ),
        admin_route_sample(
            Method::GET,
            "/v5/pluginDelegations/{delegation}/runs",
            "/v5/pluginDelegations/0123456789abcdef0123456789abcdef/runs",
        ),
        admin_route_sample(
            Method::GET,
            "/v5/pluginDelegations/{delegation}/runs/{run}/events",
            "/v5/pluginDelegations/0123456789abcdef0123456789abcdef/runs/4ec1cc6a-53ca-4a51-9370-801c08517df8/events",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/pluginDelegations/{delegation}/runs/{run}:cancel",
            "/v5/pluginDelegations/0123456789abcdef0123456789abcdef/runs/4ec1cc6a-53ca-4a51-9370-801c08517df8:cancel",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/pluginDelegations/{delegation}/runs/{run}:replay",
            "/v5/pluginDelegations/0123456789abcdef0123456789abcdef/runs/4ec1cc6a-53ca-4a51-9370-801c08517df8:replay",
        ),
        admin_route(Method::GET, "/v5/gatewayKeyInventory"),
        admin_route(Method::POST, "/v5/inspectionArchives"),
        admin_route(Method::GET, "/v5/kms/rekeyStatus"),
        admin_route(Method::POST, "/v5/kms:rekey"),
        admin_route(Method::GET, "/v5/storage"),
        admin_route(Method::GET, "/v5/clusterSnapshot"),
        admin_route(Method::GET, "/v5/dataUsage"),
        admin_route(Method::GET, "/v5/healthReport"),
        admin_route(Method::GET, "/v5/backgroundHeal"),
        admin_route(Method::GET, "/v5/healSummary"),
        admin_route(Method::GET, "/v5/replacementRecovery"),
        admin_route(Method::GET, "/v5/objectDataCache"),
        admin_route(Method::GET, "/v5/profilingStatus"),
        admin_route(Method::POST, "/v5/profiles"),
        admin_route_sample(
            Method::POST,
            "/v5/profiles/{profile}:stop",
            "/v5/profiles/b953f371-9337-485b-88e7-55ea90ba3143:stop",
        ),
        admin_route(Method::GET, "/v5/tlsDiagnostics"),
        admin_route(Method::GET, "/v5/scanner"),
        admin_route(Method::GET, "/v5/scanner/progress"),
        admin_route(Method::GET, "/v5/scanner/config"),
        admin_route(Method::PUT, "/v5/scanner/config"),
        admin_route(Method::GET, "/v5/expiryStatus"),
        admin_route_sample(
            Method::GET,
            "/v5/usageRecoveryIntents/{intent}",
            "/v5/usageRecoveryIntents/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        ),
        admin_route(Method::GET, "/v5/siteReplication"),
        admin_route(Method::GET, "/v5/siteReplication/status"),
        admin_route_sample(Method::GET, "/v5/siteResyncs/{resync}", "/v5/siteResyncs/resync-example"),
        admin_route(Method::GET, "/v5/bucketEngines"),
        admin_route(Method::GET, "/v5/buckets/{bucket}/engine"),
        admin_route(Method::GET, "/v5/bucketSummaries"),
        admin_route(Method::GET, "/v5/buckets/{bucket}/objectEntries"),
        admin_route(Method::GET, "/v5/buckets/{bucket}/settings"),
        admin_route(Method::PATCH, "/v5/buckets/{bucket}/settings"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/settings:clear"),
        admin_route(Method::GET, "/v5/buckets/{bucket}/migration"),
        admin_route(Method::GET, "/v5/buckets/{bucket}/migrationStatus"),
        admin_route(Method::GET, "/v5/buckets/{bucket}/backfill"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/backfill:cancel"),
        admin_route(Method::GET, "/v5/buckets/{bucket}/replication"),
        admin_route(Method::GET, "/v5/buckets/{bucket}/replicationTargets"),
        admin_route(Method::DELETE, "/v5/buckets/{bucket}/replicationTargets/{target}"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/replication:removeRule"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/replication:saveRule"),
        admin_route(Method::GET, "/v5/operations"),
        admin_route_sample(
            Method::POST,
            "/v5/operations/{operation}:cancel",
            "/v5/operations/rebalance-example:cancel",
        ),
        admin_route_sample(Method::GET, "/v5/operations/{operation}", "/v5/operations/save-replication-rule-example"),
        admin_route_sample(
            Method::GET,
            "/v5/operations/{operation}/results",
            "/v5/operations/save-replication-rule-example/results",
        ),
        admin_route(Method::GET, "/v5/buckets/{bucket}/notifications"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/notifications:saveRule"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/notifications:removeRule"),
        admin_route(Method::GET, "/v5/buckets/{bucket}/lifecycle"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/lifecycle:saveRule"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/lifecycle:removeRule"),
        admin_route(Method::GET, "/v5/tiers"),
        admin_route_sample(Method::GET, "/v5/tiers/{tier}/deletionCheck", "/v5/tiers/HOT/deletionCheck"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/objectVersions:search"),
        admin_route(Method::POST, "/v5/buckets/{bucket}/objects:inspect"),
        admin_route_sample(
            Method::POST,
            "/v5/vectorBuckets/{vector_bucket}/indexes/{index}/vectors:checkKeys",
            "/v5/vectorBuckets/library/indexes/books/vectors:checkKeys",
        ),
        admin_route_sample(
            Method::POST,
            "/v5/vectorBuckets/{vector_bucket}/indexes/{index}/vectors:queryByKey",
            "/v5/vectorBuckets/library/indexes/books/vectors:queryByKey",
        ),
        admin_route_sample(Method::GET, "/v4/buckets/{bucket}/lifecycle/hourly", "/v4/buckets/cache/lifecycle/hourly"),
        admin_route_sample(Method::PUT, "/v4/buckets/{bucket}/lifecycle/hourly", "/v4/buckets/cache/lifecycle/hourly"),
        admin_route(Method::POST, "/v3/plugin-delegations"),
        admin_route_sample(Method::GET, "/v3/plugin-delegations/{id}", "/v3/plugin-delegations/test-delegation"),
        admin_route_sample(
            Method::POST,
            "/v3/plugin-delegations/{id}/revoke",
            "/v3/plugin-delegations/test-delegation/revoke",
        ),
        admin_route_sample(
            Method::POST,
            "/v3/plugin-delegations/{id}/submit",
            "/v3/plugin-delegations/test-delegation/submit",
        ),
        admin_route_sample(
            Method::POST,
            "/v3/plugin-delegations/{id}/runs/query",
            "/v3/plugin-delegations/test-delegation/runs/query",
        ),
        admin_route_sample(
            Method::POST,
            "/v3/plugin-delegations/{id}/runs/history",
            "/v3/plugin-delegations/test-delegation/runs/history",
        ),
        admin_route_sample(
            Method::POST,
            "/v3/plugin-delegations/{id}/runs/cancel",
            "/v3/plugin-delegations/test-delegation/runs/cancel",
        ),
        admin_route_sample(
            Method::POST,
            "/v3/plugin-delegations/{id}/runs/page",
            "/v3/plugin-delegations/test-delegation/runs/page",
        ),
        admin_route_sample(
            Method::POST,
            "/v3/plugin-delegations/{id}/runs/replay",
            "/v3/plugin-delegations/test-delegation/runs/replay",
        ),
        admin_route_sample(
            Method::POST,
            "/v3/plugin-delegations/{id}/issue-attempt",
            "/v3/plugin-delegations/test-delegation/issue-attempt",
        ),
        route(Method::GET, HEALTH_PREFIX),
        route(Method::HEAD, HEALTH_PREFIX),
        route(Method::GET, HEALTH_READY_PATH),
        route(Method::HEAD, HEALTH_READY_PATH),
        route(Method::GET, PROFILE_CPU_PATH),
        route(Method::GET, PROFILE_MEMORY_PATH),
        route(Method::POST, "/"),
        admin_route(Method::GET, "/v3/is-admin"),
        admin_route(Method::GET, "/v3/accountinfo"),
        admin_route(Method::POST, "/v4/account/permissions"),
        admin_route(Method::GET, "/v3/account/info"),
        admin_route(Method::POST, "/v3/account/password"),
        admin_route(Method::GET, "/v3/list-users"),
        admin_route(Method::GET, "/v3/user-info"),
        admin_route(Method::DELETE, "/v3/remove-user"),
        admin_route(Method::PUT, "/v3/add-user"),
        admin_route(Method::PUT, "/v3/set-user-status"),
        admin_route(Method::PUT, "/v3/set-user-secret-key"),
        admin_route(Method::GET, "/v3/account/mfa"),
        admin_route(Method::POST, "/v3/account/mfa/enroll"),
        admin_route(Method::POST, "/v3/account/mfa/activate"),
        admin_route(Method::POST, "/v3/account/mfa/disable"),
        admin_route(Method::POST, "/v3/account/mfa/recovery-codes"),
        admin_route(Method::GET, "/v3/mfa/challenge"),
        admin_route(Method::GET, "/v3/user/mfa"),
        admin_route(Method::DELETE, "/v3/user/mfa"),
        admin_route(Method::GET, "/v3/groups"),
        admin_route(Method::GET, "/v3/group"),
        admin_route_sample(Method::DELETE, "/v3/group/{group}", "/v3/group/test-group"),
        admin_route(Method::PUT, "/v3/set-group-status"),
        admin_route(Method::PUT, "/v3/update-group-members"),
        admin_route(Method::POST, "/v3/update-service-account"),
        admin_route(Method::GET, "/v3/info-service-account"),
        admin_route(Method::GET, "/v3/temporary-account-info"),
        admin_route(Method::GET, "/v3/info-access-key"),
        admin_route(Method::GET, "/v3/list-service-accounts"),
        admin_route(Method::GET, "/v3/list-access-keys-bulk"),
        admin_route(Method::DELETE, "/v3/delete-service-accounts"),
        admin_route(Method::DELETE, "/v3/delete-service-account"),
        admin_route(Method::PUT, "/v3/add-service-accounts"),
        admin_route(Method::PUT, "/v3/add-service-account"),
        admin_route(Method::GET, "/v3/export-iam"),
        admin_route(Method::PUT, "/v3/import-iam"),
        admin_route(Method::GET, "/v3/list-canned-policies"),
        admin_route(Method::GET, "/v3/info-canned-policy"),
        admin_route(Method::PUT, "/v3/add-canned-policy"),
        admin_route(Method::DELETE, "/v3/remove-canned-policy"),
        admin_route(Method::PUT, "/v3/set-user-or-group-policy"),
        admin_route(Method::PUT, "/v3/set-policy"),
        admin_route(Method::POST, "/v3/idp/builtin/policy/attach"),
        admin_route(Method::POST, "/v3/idp/builtin/policy/detach"),
        admin_route(Method::GET, "/v3/idp/builtin/policy-entities"),
        admin_route(Method::GET, "/v3/target/list"),
        admin_route_sample(Method::PUT, "/v3/target/{target_type}/{target_name}", "/v3/target/webhook/test-target"),
        admin_route_sample(Method::DELETE, "/v3/target/{target_type}/{target_name}", "/v3/target/webhook/test-target"),
        admin_route_sample(
            Method::DELETE,
            "/v3/target/{target_type}/{target_name}/reset",
            "/v3/target/webhook/test-target/reset",
        ),
        admin_route(Method::GET, "/v3/target/arns"),
        admin_route_sample(
            Method::GET,
            "/v3/target/{target_type}/{target_name}/subscriptions",
            "/v3/target/notify_webhook/test-target/subscriptions",
        ),
        admin_route(Method::POST, "/v3/service"),
        admin_route(Method::POST, "/v3/update"),
        admin_route(Method::GET, "/v3/info"),
        admin_route(Method::GET, "/v3/inspect-data"),
        admin_route(Method::POST, "/v3/inspect-data"),
        admin_route(Method::POST, "/v4/inspect/archive"),
        admin_route(Method::GET, "/v3/gateway-key-inventory"),
        admin_route(Method::GET, "/v3/storageinfo"),
        admin_route(Method::GET, "/v3/datausageinfo"),
        admin_route_sample(Method::GET, "/v3/usage/{bucket}", "/v3/usage/test-bucket"),
        admin_route(Method::GET, "/v3/realtime"),
        admin_route(Method::GET, "/v3/object-data-cache/stats"),
        admin_route(Method::POST, "/v3/object-data-cache/flush"),
        admin_route(Method::GET, "/v3/pools/list"),
        admin_route(Method::GET, "/v3/pools/status"),
        admin_route(Method::GET, "/v3/decommission/status"),
        admin_route(Method::POST, "/v3/pools/decommission"),
        admin_route(Method::POST, "/v3/pools/cancel"),
        admin_route(Method::POST, "/v3/pools/clear"),
        admin_route(Method::GET, "/v3/pools/maintenance/status"),
        admin_route(Method::POST, "/v3/pools/maintenance/enter"),
        admin_route(Method::POST, "/v3/pools/maintenance/exit"),
        admin_route(Method::POST, "/v3/pools/config/check"),
        admin_route(Method::POST, "/v3/pools/preflight"),
        admin_route(Method::POST, "/v3/pools/reload"),
        admin_route(Method::POST, "/v3/rebalance/start"),
        admin_route(Method::GET, "/v3/rebalance/status"),
        admin_route(Method::POST, "/v3/rebalance/stop"),
        admin_route(Method::POST, "/v3/heal/"),
        admin_route_sample(Method::POST, "/v3/heal/{bucket}", "/v3/heal/test-bucket"),
        admin_route_sample(Method::POST, "/v3/heal/{bucket}/{*prefix}", "/v3/heal/test-bucket/prefix"),
        admin_route(Method::POST, "/v3/background-heal/status"),
        admin_route(Method::GET, "/v4/heal/mrf/responsibilities"),
        admin_route(Method::POST, "/v4/heal/mrf/responsibilities/actions"),
        admin_route(Method::GET, "/v4/heal/mrf/cluster"),
        admin_route(Method::GET, "/v4/heal/mrf/cluster/responsibilities"),
        admin_route_sample(
            Method::GET,
            "/v4/heal/mrf/cluster/responsibilities/{node_id}/{id}",
            "/v4/heal/mrf/cluster/responsibilities/node/00000000-0000-4000-8000-000000000001",
        ),
        admin_route(Method::POST, "/v4/heal/mrf/cluster/responsibilities/actions"),
        admin_route(Method::GET, "/v4/heal/delete-residue"),
        admin_route(Method::GET, "/v4/heal/delete-residue/inspect"),
        admin_route(Method::POST, "/v4/heal/delete-residue/discard"),
        admin_route(Method::GET, "/v4/heal/replacement-recovery"),
        admin_route(Method::GET, "/v3/tier"),
        admin_route(Method::GET, "/v3/tier-stats"),
        admin_route_sample(Method::GET, "/v3/tier/{tier}", "/v3/tier/HOT"),
        admin_route_sample(Method::GET, "/v3/tier/{tier}/deletion-check", "/v3/tier/HOT/deletion-check"),
        admin_route_sample(Method::POST, "/v3/tier/{tier}/cleanup-retry", "/v3/tier/HOT/cleanup-retry"),
        admin_route_sample(Method::GET, "/v3/tier/{tier}/mutation", "/v3/tier/HOT/mutation"),
        admin_route_sample(
            Method::GET,
            "/v3/tier/{tier}/mutations/{mutation_id}",
            "/v3/tier/HOT/mutations/00000000-0000-4000-8000-000000000001",
        ),
        admin_route_sample(
            Method::DELETE,
            "/v3/tier/{tier}/mutations/{mutation_id}",
            "/v3/tier/HOT/mutations/00000000-0000-4000-8000-000000000001",
        ),
        admin_route_sample(Method::DELETE, "/v3/tier/{tiername}", "/v3/tier/HOT"),
        admin_route(Method::PUT, "/v3/tier"),
        admin_route_sample(Method::POST, "/v3/tier/{tiername}", "/v3/tier/HOT"),
        admin_route(Method::POST, "/v3/tier/clear"),
        admin_route(Method::GET, "/v3/ilm/expiry/status"),
        admin_route(Method::GET, "/v3/ilm/recovery/records"),
        admin_route_sample(
            Method::GET,
            "/v3/ilm/recovery/records/{control_id}",
            "/v3/ilm/recovery/records/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        ),
        admin_route_sample(
            Method::POST,
            "/v3/ilm/recovery/records/{control_id}",
            "/v3/ilm/recovery/records/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        ),
        admin_route_sample(
            Method::GET,
            "/v3/ilm/recovery/exports/{export_id}",
            "/v3/ilm/recovery/exports/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        ),
        admin_route(Method::POST, "/v3/ilm/transition/run"),
        admin_route_sample(
            Method::GET,
            "/v3/ilm/transition/jobs/{job_id}",
            "/v3/ilm/transition/jobs/11111111-1111-4111-8111-111111111111",
        ),
        admin_route_sample(
            Method::GET,
            "/v3/ilm/transition/reconcile/{transaction_id}",
            "/v3/ilm/transition/reconcile/11111111-1111-4111-8111-111111111111",
        ),
        admin_route_sample(
            Method::POST,
            "/v3/ilm/transition/reconcile/{transaction_id}",
            "/v3/ilm/transition/reconcile/11111111-1111-4111-8111-111111111111",
        ),
        admin_route(Method::GET, "/v3/ilm/transition/state/reconcile"),
        admin_route(Method::POST, "/v3/ilm/transition/state/reconcile"),
        admin_route_sample(
            Method::DELETE,
            "/v3/ilm/transition/jobs/{job_id}",
            "/v3/ilm/transition/jobs/11111111-1111-4111-8111-111111111111",
        ),
        admin_route(Method::PUT, "/v3/set-bucket-quota"),
        admin_route(Method::GET, "/v3/get-bucket-quota"),
        admin_route_sample(Method::PUT, "/v3/quota/{bucket}", "/v3/quota/test-bucket"),
        admin_route_sample(Method::GET, "/v3/quota/{bucket}", "/v3/quota/test-bucket"),
        admin_route_sample(Method::DELETE, "/v3/quota/{bucket}", "/v3/quota/test-bucket"),
        admin_route_sample(Method::GET, "/v3/quota-stats/{bucket}", "/v3/quota-stats/test-bucket"),
        admin_route_sample(Method::POST, "/v3/quota-check/{bucket}", "/v3/quota-check/test-bucket"),
        admin_route(Method::POST, "/v3/quota-migration"),
        admin_route_sample(Method::PUT, "/v3/bucket-durability/{bucket}", "/v3/bucket-durability/test-bucket"),
        admin_route_sample(Method::GET, "/v3/bucket-durability/{bucket}", "/v3/bucket-durability/test-bucket"),
        admin_route_sample(Method::DELETE, "/v3/bucket-durability/{bucket}", "/v3/bucket-durability/test-bucket"),
        admin_route_sample(Method::PUT, "/v3/bucket-etag/{bucket}", "/v3/bucket-etag/test-bucket"),
        admin_route_sample(Method::GET, "/v3/bucket-etag/{bucket}", "/v3/bucket-etag/test-bucket"),
        admin_route_sample(Method::DELETE, "/v3/bucket-etag/{bucket}", "/v3/bucket-etag/test-bucket"),
        admin_route_sample(Method::PUT, "/v3/on-demand-migration/{bucket}", "/v3/on-demand-migration/test-bucket"),
        admin_route_sample(Method::GET, "/v3/on-demand-migration/{bucket}", "/v3/on-demand-migration/test-bucket"),
        admin_route_sample(Method::DELETE, "/v3/on-demand-migration/{bucket}", "/v3/on-demand-migration/test-bucket"),
        admin_route_sample(
            Method::GET,
            "/v3/on-demand-migration/{bucket}/status",
            "/v3/on-demand-migration/test-bucket/status",
        ),
        admin_route_sample(
            Method::POST,
            "/v3/on-demand-migration/{bucket}/backfill",
            "/v3/on-demand-migration/test-bucket/backfill",
        ),
        admin_route_sample(
            Method::GET,
            "/v3/on-demand-migration/{bucket}/backfill",
            "/v3/on-demand-migration/test-bucket/backfill",
        ),
        admin_route(Method::GET, "/export-bucket-metadata"),
        admin_route(Method::GET, "/v3/export-bucket-metadata"),
        admin_route(Method::PUT, "/import-bucket-metadata"),
        admin_route(Method::PUT, "/v3/import-bucket-metadata"),
        admin_route_sample(
            Method::POST,
            "/v3/recover-orphaned-bucket/{bucket}",
            "/v3/recover-orphaned-bucket/test-bucket",
        ),
        admin_route(Method::GET, "/v3/get-config-kv"),
        admin_route(Method::PUT, "/v3/set-config-kv"),
        admin_route(Method::DELETE, "/v3/del-config-kv"),
        admin_route(Method::GET, "/v3/help-config-kv"),
        admin_route(Method::GET, "/v3/list-config-history-kv"),
        admin_route(Method::DELETE, "/v3/clear-config-history-kv"),
        admin_route(Method::PUT, "/v3/restore-config-history-kv"),
        admin_route(Method::GET, "/v3/config"),
        admin_route(Method::PUT, "/v3/config"),
        admin_route(Method::GET, "/v3/tls/certificate-state"),
        admin_route(Method::POST, "/v3/tls/certificate"),
        admin_route(Method::GET, "/v3/scanner/status"),
        admin_route(Method::GET, "/v3/scanner/progress"),
        admin_route(Method::GET, "/v3/scanner/config"),
        admin_route(Method::PUT, "/v3/scanner/config"),
        admin_route(Method::POST, "/v3/scanner/cycle-state/reset"),
        admin_route(Method::POST, "/v3/scanner/usage-state/reset"),
        admin_route_sample(
            Method::GET,
            "/v3/scanner/usage-state/recovery-intents/{intent_id}",
            "/v3/scanner/usage-state/recovery-intents/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        ),
        admin_route(Method::GET, "/v3/audit/target/list"),
        admin_route_sample(
            Method::PUT,
            "/v3/audit/target/{target_type}/{target_name}",
            "/v3/audit/target/audit_webhook/test-audit",
        ),
        admin_route_sample(
            Method::DELETE,
            "/v3/audit/target/{target_type}/{target_name}/reset",
            "/v3/audit/target/audit_webhook/test-audit/reset",
        ),
        admin_route(Method::GET, "/v3/module-switches"),
        admin_route(Method::PUT, "/v3/module-switches"),
        admin_route(Method::GET, "/v3/storage-units"),
        admin_route(Method::PUT, "/v3/storage-units"),
        admin_route(Method::GET, "/v3/version-check"),
        admin_route(Method::GET, "/v4/cluster/snapshot"),
        admin_route(Method::GET, "/v4/extensions/catalog"),
        admin_route(Method::GET, "/v4/extensions/instances"),
        admin_route(Method::GET, "/v4/runtime/capabilities"),
        admin_route(Method::POST, "/v3/object-zip-downloads"),
        admin_route_sample(
            Method::GET,
            "/v3/object-zip-downloads/{id}.zip",
            "/v3/object-zip-downloads/example-id.zip",
        ),
        admin_route(Method::GET, "/v4/plugins/catalog"),
        admin_route(Method::GET, "/v4/plugins/instances"),
        admin_route_sample(Method::GET, "/v4/plugins/instances/{id}", "/v4/plugins/instances/example-id"),
        admin_route_sample(Method::PUT, "/v4/plugins/instances/{id}", "/v4/plugins/instances/example-id"),
        admin_route_sample(Method::DELETE, "/v4/plugins/instances/{id}", "/v4/plugins/instances/example-id"),
        admin_route(Method::GET, "/v3/list-remote-targets"),
        admin_route(Method::GET, "/v3/replicationmetrics"),
        admin_route(Method::PUT, "/v3/set-remote-target"),
        admin_route(Method::DELETE, "/v3/remove-remote-target"),
        admin_route(Method::POST, "/v3/replication/diff"),
        admin_route(Method::GET, "/v3/replication/mrf"),
        admin_route(Method::GET, "/v3/replication/legacy-metadata"),
        admin_route(Method::POST, "/v3/replication/legacy-metadata"),
        admin_route_sample(
            Method::POST,
            "/v3/replication/replica-tags/{bucket}",
            "/v3/replication/replica-tags/demo-bucket",
        ),
        admin_route_sample(
            Method::POST,
            "/v3/replication/replica-metadata/{bucket}",
            "/v3/replication/replica-metadata/demo-bucket",
        ),
        // S3-shaped extension routes (handlers::s3_extension), keyed `?<sub-resource>/<bucket>`.
        route_sample(Method::PUT, "?replication-reset/{bucket}", "?replication-reset/demo-bucket"),
        route_sample(Method::GET, "?replication-reset-status/{bucket}", "?replication-reset-status/demo-bucket"),
        route_sample(Method::GET, "?replication-metrics=2/{bucket}", "?replication-metrics=2/demo-bucket"),
        route_sample(Method::GET, "?replication-metrics/{bucket}", "?replication-metrics/demo-bucket"),
        route_sample(Method::GET, "?replication-check/{bucket}", "?replication-check/demo-bucket"),
        route(Method::GET, "?events/"),
        route_sample(Method::GET, "?events/{bucket}", "?events/demo-bucket"),
        admin_route(Method::GET, "/v3/integrity/readiness"),
        admin_route_sample(Method::GET, "/v3/integrity/{bucket}/inventory", "/v3/integrity/example/inventory"),
        admin_route_sample(Method::POST, "/v3/integrity/{bucket}/jobs", "/v3/integrity/example/jobs"),
        admin_route_sample(
            Method::GET,
            "/v3/integrity/{bucket}/jobs/{job_id}",
            "/v3/integrity/example/jobs/11111111-1111-4111-8111-111111111111",
        ),
        admin_route_sample(
            Method::POST,
            "/v3/integrity/{bucket}/jobs/{job_id}/control",
            "/v3/integrity/example/jobs/11111111-1111-4111-8111-111111111111/control",
        ),
        admin_route(Method::POST, "/v3/start-job"),
        admin_route(Method::GET, "/v3/list-jobs"),
        admin_route(Method::GET, "/v3/status-job"),
        admin_route(Method::GET, "/v3/describe-job"),
        admin_route(Method::DELETE, "/v3/cancel-job"),
        admin_route(Method::PUT, "/v3/site-replication/add"),
        admin_route(Method::GET, "/v3/site-replication/admin-endpoint"),
        admin_route(Method::PUT, "/v3/site-replication/admin-endpoint"),
        admin_route(Method::PUT, "/v3/site-replication/remove"),
        admin_route(Method::PUT, "/v3/site-replication/remove-v2"),
        admin_route(Method::GET, "/v3/site-replication/remove-v2/capabilities"),
        admin_route(Method::PUT, "/v3/site-replication/peer/remove-v2"),
        admin_route(Method::GET, "/v3/site-replication/info"),
        admin_route(Method::GET, "/v3/site-replication/metainfo"),
        admin_route(Method::GET, "/v3/site-replication/status"),
        admin_route(Method::POST, "/v3/site-replication/devnull"),
        admin_route(Method::POST, "/v3/site-replication/netperf"),
        admin_route(Method::POST, "/v3/site-replication/rotate-svc-acct"),
        admin_route(Method::PUT, "/v3/site-replication/join"),
        admin_route(Method::PUT, "/v3/site-replication/peer/join"),
        admin_route(Method::PUT, "/v3/site-replication/peer/bucket-ops"),
        admin_route(Method::PUT, "/v3/site-replication/peer/iam-item"),
        admin_route(Method::PUT, "/v3/site-replication/peer/bucket-meta"),
        admin_route(Method::GET, "/v3/site-replication/peer/idp-settings"),
        admin_route(Method::PUT, "/v3/site-replication/edit"),
        admin_route(Method::PUT, "/v3/site-replication/peer/edit-capabilities"),
        admin_route(Method::PUT, "/v3/site-replication/peer/edit"),
        admin_route(Method::PUT, "/v3/site-replication/peer/remove"),
        admin_route(Method::PUT, "/v3/site-replication/resync/op"),
        admin_route(Method::PUT, "/v3/site-replication/state/edit"),
        admin_route(Method::PUT, "/v3/site-replication/repair"),
        admin_route(Method::GET, "/v3/site-replication/repair/status"),
        admin_route(Method::GET, "/debug/pprof/profile"),
        admin_route(Method::GET, "/debug/pprof/status"),
        admin_route(Method::POST, "/v3/profiling/start"),
        admin_route(Method::GET, "/v3/profiling/download"),
        admin_route(Method::POST, "/v3/profile"),
        admin_route(Method::GET, "/v3/trace"),
        admin_route(Method::GET, "/v3/top/locks"),
        admin_route(Method::POST, "/v3/force-unlock"),
        admin_route(Method::GET, "/v3/healthinfo"),
        admin_route(Method::GET, "/v3/obdinfo"),
        admin_route(Method::GET, "/v3/log"),
        admin_route(Method::POST, "/v3/speedtest"),
        admin_route(Method::POST, "/v3/speedtest/object"),
        admin_route(Method::POST, "/v3/speedtest/drive"),
        admin_route(Method::POST, "/v3/speedtest/net"),
        admin_route(Method::POST, "/v3/speedtest/site"),
        admin_route(Method::POST, "/v3/speedtest/client/devnull"),
        admin_route(Method::GET, "/v3/speedtest/client/devnull"),
        admin_route(Method::GET, "/debug/tls/status"),
        admin_route(Method::POST, "/v3/kms/create-key"),
        admin_route(Method::POST, "/v3/kms/key/create"),
        admin_route(Method::GET, "/v3/kms/describe-key"),
        admin_route(Method::GET, "/v3/kms/key/status"),
        admin_route(Method::GET, "/v3/kms/list-keys"),
        admin_route(Method::POST, "/v3/kms/generate-data-key"),
        admin_route(Method::GET, "/v3/kms/status"),
        admin_route(Method::POST, "/v3/kms/status"),
        admin_route(Method::GET, "/v3/kms/config"),
        admin_route(Method::POST, "/v3/kms/clear-cache"),
        admin_route(Method::POST, "/v3/kms/configure"),
        admin_route(Method::POST, "/v3/kms/start"),
        admin_route(Method::POST, "/v3/kms/stop"),
        admin_route(Method::POST, "/v3/kms/reload"),
        admin_route(Method::GET, "/v3/kms/service-status"),
        admin_route(Method::POST, "/v3/kms/reconfigure"),
        admin_route(Method::POST, "/v3/kms/keys"),
        admin_route(Method::DELETE, "/v3/kms/keys/delete"),
        admin_route(Method::POST, "/v3/kms/keys/cancel-deletion"),
        admin_route(Method::GET, "/v3/kms/keys"),
        admin_route_sample(Method::GET, "/v3/kms/keys/{key_id}", "/v3/kms/keys/test-key"),
        admin_route(Method::POST, "/v3/kms/keys/enable"),
        admin_route(Method::POST, "/v3/kms/keys/disable"),
        admin_route(Method::POST, "/v3/kms/keys/rotate"),
        admin_route(Method::POST, "/v3/kms/keys/rekey"),
        admin_route(Method::GET, "/v3/kms/keys/rekey/status"),
        admin_route(Method::POST, "/v3/kms/keys/rekey/cancel"),
        admin_route(Method::GET, "/v3/kms/backup"),
        admin_route(Method::POST, "/v3/kms/backup"),
        admin_route(Method::POST, "/v3/kms/restore/dry-run"),
        admin_route(Method::POST, "/v3/kms/restore"),
        admin_route(Method::POST, "/v3/kms/restore/abort"),
        admin_route(Method::POST, "/v3/kms/keys/update-description"),
        admin_route(Method::POST, "/v3/kms/keys/tag"),
        admin_route(Method::POST, "/v3/kms/keys/untag"),
        admin_route(Method::GET, "/v3/oidc/providers"),
        admin_route_sample(Method::GET, "/v3/oidc/authorize/{provider_id}", "/v3/oidc/authorize/default"),
        admin_route_sample(Method::GET, "/v3/oidc/callback/{provider_id}", "/v3/oidc/callback/default"),
        admin_route(Method::GET, "/v3/oidc/logout"),
        admin_route_sample(
            Method::POST,
            "/v3/oidc/backchannel-logout/{provider_id}",
            "/v3/oidc/backchannel-logout/default",
        ),
        admin_route(Method::GET, "/v3/oidc/config"),
        admin_route_sample(Method::PUT, "/v3/oidc/config/{provider_id}", "/v3/oidc/config/default"),
        admin_route_sample(Method::DELETE, "/v3/oidc/config/{provider_id}", "/v3/oidc/config/default"),
        admin_route(Method::POST, "/v3/oidc/validate"),
        // idp_compat (rustfs/backlog#609 #610 #616)
        admin_route(Method::PUT, "/v3/import-iam-v2"),
        admin_route_sample(Method::POST, "/v3/revoke-tokens/{user_provider}", "/v3/revoke-tokens/builtin"),
        admin_route_sample(Method::GET, "/v3/idp-config/{idp_type}", "/v3/idp-config/openid"),
        admin_route_sample(Method::GET, "/v3/idp-config/{idp_type}/{name}", "/v3/idp-config/openid/default"),
        admin_route_sample(Method::PUT, "/v3/idp-config/{idp_type}/{name}", "/v3/idp-config/openid/default"),
        admin_route_sample(Method::POST, "/v3/idp-config/{idp_type}/{name}", "/v3/idp-config/openid/default"),
        admin_route_sample(Method::DELETE, "/v3/idp-config/{idp_type}/{name}", "/v3/idp-config/openid/default"),
        admin_route(Method::PUT, "/v3/idp/ldap/add-service-account"),
        admin_route(Method::GET, "/v3/idp/ldap/list-access-keys"),
        admin_route(Method::GET, "/v3/idp/ldap/list-access-keys-bulk"),
        admin_route(Method::GET, "/v3/idp/ldap/policy-entities"),
        admin_route_sample(Method::POST, "/v3/idp/ldap/policy/{operation}", "/v3/idp/ldap/policy/attach"),
        admin_route(Method::GET, "/v3/idp/openid/list-access-keys-bulk"),
        table_route(Method::GET, "/config"),
        table_route_sample(Method::PUT, "/buckets/{warehouse}", "/buckets/analytics"),
        table_route_sample(Method::DELETE, "/buckets/{warehouse}", "/buckets/analytics"),
        table_route_sample(Method::GET, "/buckets/{warehouse}", "/buckets/analytics"),
        table_route_sample(Method::GET, "/{warehouse}/catalog/directory", "/analytics/catalog/directory"),
        table_route_sample(Method::POST, "/{warehouse}/catalog/directory", "/analytics/catalog/directory"),
        table_route_sample(Method::DELETE, "/{warehouse}/catalog/directory", "/analytics/catalog/directory"),
        table_route_sample(Method::POST, "/{warehouse}/catalog/backup", "/analytics/catalog/backup"),
        table_route_sample(Method::POST, "/{warehouse}/catalog/restore", "/analytics/catalog/restore"),
        table_route_sample(Method::POST, "/{warehouse}/catalog/backup/export", "/analytics/catalog/backup/export"),
        table_route_sample(Method::POST, "/{warehouse}/catalog/backup/import", "/analytics/catalog/backup/import"),
        table_route_sample(Method::POST, "/{warehouse}/catalog/backup/prepare", "/analytics/catalog/backup/prepare"),
        table_route_sample(
            Method::POST,
            "/{warehouse}/catalog/warehouse-index/backfill",
            "/analytics/catalog/warehouse-index/backfill",
        ),
        table_route_sample(Method::GET, "/{warehouse}/namespaces", "/analytics/namespaces"),
        table_route_sample(Method::POST, "/{warehouse}/namespaces", "/analytics/namespaces"),
        table_route_sample(Method::GET, "/{warehouse}/namespaces/{namespace}", "/analytics/namespaces/sales"),
        table_route_sample(Method::HEAD, "/{warehouse}/namespaces/{namespace}", "/analytics/namespaces/sales"),
        table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/properties",
            "/analytics/namespaces/sales/properties",
        ),
        table_route_sample(Method::DELETE, "/{warehouse}/namespaces/{namespace}", "/analytics/namespaces/sales"),
        table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables",
            "/analytics/namespaces/sales/tables",
        ),
        table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables",
            "/analytics/namespaces/sales/tables",
        ),
        table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/register",
            "/analytics/namespaces/sales/register",
        ),
        table_route_sample(Method::POST, "/{warehouse}/tables/rename", "/analytics/tables/rename"),
        table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/views",
            "/analytics/namespaces/sales/views",
        ),
        table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/views",
            "/analytics/namespaces/sales/views",
        ),
        table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}",
            "/analytics/namespaces/sales/tables/orders",
        ),
        table_route_sample(
            Method::HEAD,
            "/{warehouse}/namespaces/{namespace}/tables/{table}",
            "/analytics/namespaces/sales/tables/orders",
        ),
        table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/credentials",
            "/analytics/namespaces/sales/tables/orders/credentials",
        ),
        table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}",
            "/analytics/namespaces/sales/tables/orders",
        ),
        table_route_sample(
            Method::DELETE,
            "/{warehouse}/namespaces/{namespace}/tables/{table}",
            "/analytics/namespaces/sales/tables/orders",
        ),
        table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/views/{view}",
            "/analytics/namespaces/sales/views/recent_orders",
        ),
        table_route_sample(
            Method::HEAD,
            "/{warehouse}/namespaces/{namespace}/views/{view}",
            "/analytics/namespaces/sales/views/recent_orders",
        ),
        table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/views/{view}",
            "/analytics/namespaces/sales/views/recent_orders",
        ),
        table_route_sample(
            Method::DELETE,
            "/{warehouse}/namespaces/{namespace}/views/{view}",
            "/analytics/namespaces/sales/views/recent_orders",
        ),
        table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/refs",
            "/analytics/namespaces/sales/tables/orders/refs",
        ),
        table_route_sample(
            Method::PUT,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            "/analytics/namespaces/sales/tables/orders/refs/audit",
        ),
        table_route_sample(
            Method::DELETE,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            "/analytics/namespaces/sales/tables/orders/refs/audit",
        ),
        table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/metadata",
            "/analytics/namespaces/sales/tables/orders/maintenance/metadata",
        ),
        table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location",
            "/analytics/namespaces/sales/tables/orders/metadata-location",
        ),
        table_route_sample(
            Method::PUT,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location",
            "/analytics/namespaces/sales/tables/orders/metadata-location",
        ),
        table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/config",
            "/analytics/namespaces/sales/tables/orders/maintenance/config",
        ),
        table_route_sample(
            Method::PUT,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/config",
            "/analytics/namespaces/sales/tables/orders/maintenance/config",
        ),
        table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}",
            "/analytics/namespaces/sales/tables/orders/maintenance/jobs/job-1",
        ),
        table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/scheduler",
            "/analytics/namespaces/sales/tables/orders/maintenance/scheduler",
        ),
        table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/scheduler/run",
            "/analytics/namespaces/sales/tables/orders/maintenance/scheduler/run",
        ),
        table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/worker/run",
            "/analytics/namespaces/sales/tables/orders/maintenance/worker/run",
        ),
        table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}/heartbeat",
            "/analytics/namespaces/sales/tables/orders/maintenance/jobs/job-1/heartbeat",
        ),
        table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}/quarantine",
            "/analytics/namespaces/sales/tables/orders/maintenance/jobs/job-1/quarantine",
        ),
        table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/export",
            "/analytics/namespaces/sales/tables/orders/catalog/export",
        ),
        table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/import",
            "/analytics/namespaces/sales/tables/orders/catalog/import",
        ),
        table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external",
            "/analytics/namespaces/sales/tables/orders/catalog/external",
        ),
        table_route_sample(
            Method::PUT,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external",
            "/analytics/namespaces/sales/tables/orders/catalog/external",
        ),
        table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external/sync",
            "/analytics/namespaces/sales/tables/orders/catalog/external/sync",
        ),
        table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/diagnostics",
            "/analytics/namespaces/sales/tables/orders/catalog/diagnostics",
        ),
        table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/recovery",
            "/analytics/namespaces/sales/tables/orders/catalog/recovery",
        ),
        table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/rollback",
            "/analytics/namespaces/sales/tables/orders/catalog/rollback",
        ),
        compat_table_route(Method::GET, "/config"),
        compat_table_route_sample(Method::PUT, "/buckets/{warehouse}", "/buckets/analytics"),
        compat_table_route_sample(Method::DELETE, "/buckets/{warehouse}", "/buckets/analytics"),
        compat_table_route_sample(Method::GET, "/buckets/{warehouse}", "/buckets/analytics"),
        compat_table_route_sample(Method::GET, "/{warehouse}/catalog/directory", "/analytics/catalog/directory"),
        compat_table_route_sample(Method::POST, "/{warehouse}/catalog/directory", "/analytics/catalog/directory"),
        compat_table_route_sample(Method::DELETE, "/{warehouse}/catalog/directory", "/analytics/catalog/directory"),
        compat_table_route_sample(Method::POST, "/{warehouse}/catalog/backup", "/analytics/catalog/backup"),
        compat_table_route_sample(Method::POST, "/{warehouse}/catalog/restore", "/analytics/catalog/restore"),
        compat_table_route_sample(Method::POST, "/{warehouse}/catalog/backup/export", "/analytics/catalog/backup/export"),
        compat_table_route_sample(Method::POST, "/{warehouse}/catalog/backup/import", "/analytics/catalog/backup/import"),
        compat_table_route_sample(Method::POST, "/{warehouse}/catalog/backup/prepare", "/analytics/catalog/backup/prepare"),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/catalog/warehouse-index/backfill",
            "/analytics/catalog/warehouse-index/backfill",
        ),
        compat_table_route_sample(Method::GET, "/{warehouse}/namespaces", "/analytics/namespaces"),
        compat_table_route_sample(Method::POST, "/{warehouse}/namespaces", "/analytics/namespaces"),
        compat_table_route_sample(Method::GET, "/{warehouse}/namespaces/{namespace}", "/analytics/namespaces/sales"),
        compat_table_route_sample(Method::HEAD, "/{warehouse}/namespaces/{namespace}", "/analytics/namespaces/sales"),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/properties",
            "/analytics/namespaces/sales/properties",
        ),
        compat_table_route_sample(Method::DELETE, "/{warehouse}/namespaces/{namespace}", "/analytics/namespaces/sales"),
        compat_table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables",
            "/analytics/namespaces/sales/tables",
        ),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables",
            "/analytics/namespaces/sales/tables",
        ),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/register",
            "/analytics/namespaces/sales/register",
        ),
        compat_table_route_sample(Method::POST, "/{warehouse}/tables/rename", "/analytics/tables/rename"),
        compat_table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/views",
            "/analytics/namespaces/sales/views",
        ),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/views",
            "/analytics/namespaces/sales/views",
        ),
        compat_table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}",
            "/analytics/namespaces/sales/tables/orders",
        ),
        compat_table_route_sample(
            Method::HEAD,
            "/{warehouse}/namespaces/{namespace}/tables/{table}",
            "/analytics/namespaces/sales/tables/orders",
        ),
        compat_table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/credentials",
            "/analytics/namespaces/sales/tables/orders/credentials",
        ),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}",
            "/analytics/namespaces/sales/tables/orders",
        ),
        compat_table_route_sample(
            Method::DELETE,
            "/{warehouse}/namespaces/{namespace}/tables/{table}",
            "/analytics/namespaces/sales/tables/orders",
        ),
        compat_table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/views/{view}",
            "/analytics/namespaces/sales/views/recent_orders",
        ),
        compat_table_route_sample(
            Method::HEAD,
            "/{warehouse}/namespaces/{namespace}/views/{view}",
            "/analytics/namespaces/sales/views/recent_orders",
        ),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/views/{view}",
            "/analytics/namespaces/sales/views/recent_orders",
        ),
        compat_table_route_sample(
            Method::DELETE,
            "/{warehouse}/namespaces/{namespace}/views/{view}",
            "/analytics/namespaces/sales/views/recent_orders",
        ),
        compat_table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/refs",
            "/analytics/namespaces/sales/tables/orders/refs",
        ),
        compat_table_route_sample(
            Method::PUT,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            "/analytics/namespaces/sales/tables/orders/refs/audit",
        ),
        compat_table_route_sample(
            Method::DELETE,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/refs/{ref}",
            "/analytics/namespaces/sales/tables/orders/refs/audit",
        ),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/metadata",
            "/analytics/namespaces/sales/tables/orders/maintenance/metadata",
        ),
        compat_table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location",
            "/analytics/namespaces/sales/tables/orders/metadata-location",
        ),
        compat_table_route_sample(
            Method::PUT,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/metadata-location",
            "/analytics/namespaces/sales/tables/orders/metadata-location",
        ),
        compat_table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/config",
            "/analytics/namespaces/sales/tables/orders/maintenance/config",
        ),
        compat_table_route_sample(
            Method::PUT,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/config",
            "/analytics/namespaces/sales/tables/orders/maintenance/config",
        ),
        compat_table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}",
            "/analytics/namespaces/sales/tables/orders/maintenance/jobs/job-1",
        ),
        compat_table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/scheduler",
            "/analytics/namespaces/sales/tables/orders/maintenance/scheduler",
        ),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/scheduler/run",
            "/analytics/namespaces/sales/tables/orders/maintenance/scheduler/run",
        ),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/worker/run",
            "/analytics/namespaces/sales/tables/orders/maintenance/worker/run",
        ),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}/heartbeat",
            "/analytics/namespaces/sales/tables/orders/maintenance/jobs/job-1/heartbeat",
        ),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/maintenance/jobs/{job}/quarantine",
            "/analytics/namespaces/sales/tables/orders/maintenance/jobs/job-1/quarantine",
        ),
        compat_table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/export",
            "/analytics/namespaces/sales/tables/orders/catalog/export",
        ),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/import",
            "/analytics/namespaces/sales/tables/orders/catalog/import",
        ),
        compat_table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external",
            "/analytics/namespaces/sales/tables/orders/catalog/external",
        ),
        compat_table_route_sample(
            Method::PUT,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external",
            "/analytics/namespaces/sales/tables/orders/catalog/external",
        ),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/external/sync",
            "/analytics/namespaces/sales/tables/orders/catalog/external/sync",
        ),
        compat_table_route_sample(
            Method::GET,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/diagnostics",
            "/analytics/namespaces/sales/tables/orders/catalog/diagnostics",
        ),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/recovery",
            "/analytics/namespaces/sales/tables/orders/catalog/recovery",
        ),
        compat_table_route_sample(
            Method::POST,
            "/{warehouse}/namespaces/{namespace}/tables/{table}/catalog/rollback",
            "/analytics/namespaces/sales/tables/orders/catalog/rollback",
        ),
    ]
}

// registered_admin_router pins ENV_HEALTH_ENDPOINT_ENABLE because the
// production registration helper intentionally honors that environment switch.
#[test]
#[serial]
fn test_reverse_probe_targets_a_registered_devnull_route() {
    // The reverse-reachability probe used to send PUT while only POST is
    // routed for devnull, so every probe failed with 501 and every add/join
    // reported a false "not reachable" warning.
    let router = registered_admin_router();
    let connection = crate::site_replication::transport::PeerConnection::new("http://peer.example.com:9000", false, "")
        .expect("peer connection");
    let request = crate::admin::handlers::site_replication::devnull_probe_request(&connection, "site-replicator-0");
    assert_route(&router, request.method().clone(), request.path());
}

#[test]
fn v5_openapi_preserves_header_signing_and_wire_media() {
    use serde_json::{Value, json};

    let spec: Value = serde_json::from_str(include_str!("openapi.v5.json")).unwrap();
    let auth = &spec["components"]["securitySchemes"]["SigV4"];
    assert_eq!(auth["type"], "apiKey");
    assert_eq!(auth["in"], "header");
    assert_eq!(auth["name"], "Authorization");
    assert_eq!(spec["security"], json!([{"SigV4": []}]));

    let check_media = |operation: &str, message: &Value, expected: &str| {
        let content = message["content"].as_object().expect("wire content");
        assert_eq!(content.len(), 1, "{operation}");
        assert!(
            content.get(expected).is_some_and(|media| media["schema"].is_object()),
            "{operation}: {expected}"
        );
    };
    check_media("error", &spec["components"]["responses"]["Error"], "application/json");
    for entry in spec["paths"].as_object().unwrap().values() {
        for (verb, operation) in entry.as_object().unwrap() {
            let name = operation["operationId"].as_str().unwrap();
            assert_eq!(operation.get("security").unwrap_or(&spec["security"]), &spec["security"], "{name}");
            match (verb.as_str(), name) {
                ("get" | "delete", _) | (_, "BeginMfaChallenge" | "VerifyTier") => {
                    assert!(operation.get("requestBody").is_none(), "{name}");
                }
                _ => {
                    let media = if name == "WriteUpload" {
                        "application/octet-stream"
                    } else {
                        "application/json"
                    };
                    let body = &operation["requestBody"];
                    check_media(name, body, media);
                    let optional = matches!(
                        name,
                        "CancelOperation" | "StartKms" | "ClearKmsCache" | "CreateKmsBackup" | "CancelPluginRun"
                    );
                    assert_eq!(body["required"].as_bool().unwrap_or(false), !optional, "{name}");
                }
            }
            let responses = operation["responses"].as_object().unwrap();
            let status = match name {
                "CreateIntegrityJobFromManifest" => "201",
                "SaveBucketReplicationRule" | "StartBucketBackfill" => "202",
                _ => "200",
            };
            assert!(responses.contains_key(status), "{name} must declare HTTP {status}");
            for (code, response) in responses {
                if code.starts_with('2') {
                    if name == "DownloadArtifact" {
                        let content = response["content"].as_object().expect("artifact media");
                        assert_eq!(content.len(), 3);
                        for media in [
                            "application/zip",
                            "application/json",
                            "application/vnd.rustfs.inspect-archive.v1",
                        ] {
                            assert!(content[media]["schema"].is_object(), "{name}: {media}");
                        }
                    } else {
                        check_media(name, response, "application/json");
                    }
                }
            }
            assert_eq!(responses["default"]["$ref"], "#/components/responses/Error", "{name}");
        }
    }
}

#[test]
#[serial]
fn disabling_a_target_list_removes_its_conditional_writes_only() {
    for (method, collection, other) in [
        ("ListAuditTargets", "auditTargets", "notificationTargets"),
        ("ListNotificationTargets", "notificationTargets", "auditTargets"),
    ] {
        let mut router = registered_admin_router();
        router.disable_v5_methods(&[method.into()]).unwrap();
        let path = format!("/rustfs/admin/v5/{collection}");
        assert!(!router.contains_compatible_route(Method::GET, &path));
        assert!(router.contains_compatible_route(Method::POST, &path));
        for verb in [Method::PATCH, Method::DELETE] {
            assert!(!router.contains_compatible_route(verb.clone(), &format!("{path}/webhook:primary")));
            assert!(router.contains_compatible_route(verb, &format!("/rustfs/admin/v5/{other}/webhook:primary")));
        }
    }
}

#[test]
#[serial]
fn disabling_plugin_detail_keeps_create_but_removes_conditional_writes() {
    let mut router = registered_admin_router();
    router.disable_v5_methods(&["GetPluginInstance".into()]).unwrap();
    let path = "/rustfs/admin/v5/pluginInstances/builtin:webhook:notify:primary";
    for method in [Method::GET, Method::PATCH, Method::DELETE] {
        assert!(!router.contains_compatible_route(method, path));
    }
    assert!(router.contains_compatible_route(Method::POST, "/rustfs/admin/v5/pluginInstances"));
    assert!(
        router.contains_compatible_route(Method::DELETE, "/rustfs/admin/v4/plugins/instances/builtin:webhook:notify:primary")
    );
}

#[test]
#[serial]
fn v5_openapi_and_transport_contracts_match_registered_methods_and_paths() {
    let spec: serde_json::Value = serde_json::from_str(include_str!("openapi.v5.json")).unwrap();
    let base = spec["servers"][0]["url"].as_str().unwrap();
    assert_eq!(base, "/rustfs/admin/v5");
    let mut declared = BTreeSet::new();
    for (path, operations) in spec["paths"].as_object().unwrap() {
        let path = path
            .replace("{vectorBucket}", "{vector_bucket}")
            .replace("{serviceAccount}", "{service_account}")
            .replace("{temporaryAccount}", "{temporary_account}");
        for (verb, operation) in operations.as_object().unwrap() {
            let operation_base = super::router::v5_operation_base(operation).unwrap();
            declared.insert(format!("{}|{operation_base}{path}", verb.to_ascii_uppercase()));
        }
    }
    // Browser navigation, byte streams and the peer protocol are not
    // management JSON methods. Keep the independent transport set exact.
    for transport in [
        "GET|/rustfs/admin/media/v5/realtime",
        "POST|/rustfs/admin/peer/v5/replicaRepair/metadata/{bucket}",
        "POST|/rustfs/admin/peer/v5/replicaRepair/tags/{bucket}",
        "GET|/rustfs/admin/peer/v5/siteReplication/removalCapabilities",
        "PUT|/rustfs/admin/peer/v5/siteReplication/removeMember",
        "GET|/rustfs/admin/peer/v5/siteReplication/metadata",
        "POST|/rustfs/admin/peer/v5/siteReplication/speedTest",
        "PUT|/rustfs/admin/peer/v5/siteReplication/join",
        "PUT|/rustfs/admin/peer/v5/siteReplication/bucketOperations",
        "PUT|/rustfs/admin/peer/v5/siteReplication/iamItem",
        "PUT|/rustfs/admin/peer/v5/siteReplication/bucketMetadata",
        "GET|/rustfs/admin/peer/v5/siteReplication/identityProviderSettings",
        "PUT|/rustfs/admin/peer/v5/siteReplication/editCapabilities",
        "PUT|/rustfs/admin/peer/v5/siteReplication/edit",
        "PUT|/rustfs/admin/peer/v5/siteReplication/remove",
        "GET|/rustfs/admin/auth/v5/oidc/providers",
        "GET|/rustfs/admin/auth/v5/oidc/authorize/{provider_id}",
        "GET|/rustfs/admin/auth/v5/oidc/callback/{provider_id}",
        "GET|/rustfs/admin/auth/v5/oidc/logout",
        "POST|/rustfs/admin/auth/v5/oidc/backchannel-logout/{provider_id}",
        "GET|/rustfs/admin/media/v5/replicaRepair",
        "POST|/rustfs/admin/media/v5/replicaRepair",
        "GET|/rustfs/admin/media/v5/objectZipDownloads/{id}.zip",
        "POST|/rustfs/admin/media/v5/speedTest",
        "GET|/rustfs/admin/media/v5/speedTest",
        "GET|/rustfs/admin/media/v5/inspectData",
        "POST|/rustfs/admin/media/v5/inspectData",
    ] {
        assert!(declared.insert(transport.to_owned()));
    }
    let mut router = registered_admin_router();
    let registered = router
        .registered_routes()
        .iter()
        .filter(|key| {
            key.split_once('|')
                .is_some_and(|(_, path)| super::route_table::is_admin_v5_path(path))
        })
        .cloned()
        .collect::<BTreeSet<_>>();
    assert_eq!(registered, declared);
    for key in [
        "GET|/minio/admin/v5/account",
        "PUT|/minio/admin/media/v5/uploads/fixture",
        "GET|/minio/admin/media/v5/artifacts/fixture",
        "PUT|/rustfs/admin/media/v5/artifacts/fixture",
        "PUT|/rustfs/admin/v5/uploads/fixture",
        "GET|/rustfs/admin/media/v5/uploads/fixture",
        "GET|/rustfs/admin/v5/buckets/photos/quota:clear",
        "POST|/rustfs/admin/v5/buckets/photos/quota",
        "PATCH|/minio/admin/v5/buckets/photos/quota",
    ] {
        let (method, path) = key.split_once('|').unwrap();
        assert!(!router.contains_compatible_route(method.parse().unwrap(), path), "{key}");
    }
    router
        .disable_v5_methods(&[
            "GetServiceAccount".into(),
            "GetTemporaryAccount".into(),
            "DeleteReplicationTarget".into(),
            "ListOperations".into(),
            "ListOperationResults".into(),
            "WriteUpload".into(),
            "DownloadArtifact".into(),
        ])
        .unwrap();
    assert!(!router.contains_compatible_route(Method::GET, "/rustfs/admin/v5/operations"));
    assert!(!router.contains_compatible_route(Method::PUT, "/rustfs/admin/media/v5/uploads/fixture"));
    assert!(router.contains_compatible_route(Method::GET, "/rustfs/admin/v5/uploads/fixture"));
    assert!(!router.contains_compatible_route(Method::GET, "/rustfs/admin/media/v5/artifacts/fixture"));
    assert!(router.contains_compatible_route(Method::GET, "/rustfs/admin/v5/artifacts/fixture"));
    assert!(router.contains_compatible_route(Method::GET, "/rustfs/admin/v5/operations/save-replication-rule-example"));
    assert!(!router.contains_compatible_route(Method::GET, "/rustfs/admin/v5/operations/save-replication-rule-example/results"));
    assert!(!router.contains_compatible_route(Method::DELETE, "/rustfs/admin/v5/buckets/photos/replicationTargets/target"));
    assert!(router.contains_compatible_route(Method::GET, "/rustfs/admin/v5/buckets/photos/replicationTargets"));
    assert!(!router.contains_compatible_route(Method::GET, "/rustfs/admin/v5/serviceAccounts/example"));
    assert!(router.contains_compatible_route(Method::GET, "/rustfs/admin/v5/serviceAccounts"));
    assert!(!router.contains_compatible_route(Method::GET, "/rustfs/admin/v5/temporaryAccounts/example"));
    assert!(router.contains_compatible_route(Method::GET, "/rustfs/admin/v3/temporary-account-info"));
    for (disabled, reads_available) in [("GetOperation", false), ("SaveBucketReplicationRule", true)] {
        let mut operation_router = registered_admin_router();
        operation_router.disable_v5_methods(&[disabled.into()]).unwrap();
        assert_eq!(
            operation_router.contains_compatible_route(
                Method::GET,
                "/rustfs/admin/v5/operations/save-replication-rule-aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
            ),
            reads_available
        );
        assert!(
            !operation_router.contains_compatible_route(Method::POST, "/rustfs/admin/v5/buckets/photos/replication:saveRule")
        );
        assert!(
            operation_router.contains_compatible_route(Method::POST, "/rustfs/admin/v5/buckets/photos/replication:removeRule")
        );
    }
    for (disabled, retained) in [("GetBucketQuota", Method::PATCH), ("UpdateBucketQuota", Method::GET)] {
        let mut quota_router = registered_admin_router();
        quota_router.disable_v5_methods(&[disabled.into()]).unwrap();
        let path = "/rustfs/admin/v5/buckets/photos/quota";
        assert!(quota_router.contains_compatible_route(retained.clone(), path));
        let removed = if retained == Method::GET { Method::PATCH } else { Method::GET };
        assert!(!quota_router.contains_compatible_route(removed, path));
        assert!(quota_router.contains_compatible_route(Method::POST, "/rustfs/admin/v5/buckets/photos/quota:clear"));
    }
    let settings_routes = [
        ("GetBucketEngine", Method::GET, "/rustfs/admin/v5/buckets/photos/engine"),
        ("ListBucketEngines", Method::GET, "/rustfs/admin/v5/bucketEngines"),
        ("ListBucketSummaries", Method::GET, "/rustfs/admin/v5/bucketSummaries"),
        ("GetBucketSettings", Method::GET, "/rustfs/admin/v5/buckets/photos/settings"),
        ("UpdateBucketSettings", Method::PATCH, "/rustfs/admin/v5/buckets/photos/settings"),
        ("ClearBucketSetting", Method::POST, "/rustfs/admin/v5/buckets/photos/settings:clear"),
    ];
    for (disabled, _, _) in &settings_routes {
        let mut settings_router = registered_admin_router();
        settings_router.disable_v5_methods(&[(*disabled).into()]).unwrap();
        for (name, method, path) in &settings_routes {
            assert_eq!(settings_router.contains_compatible_route(method.clone(), path), disabled != name);
        }
    }
    router.disable_v5_methods(&["GetAccessKey".into()]).unwrap();
    assert!(!router.contains_compatible_route(Method::GET, "/rustfs/admin/v5/accessKeys/example"));
    assert!(router.contains_compatible_route(Method::GET, "/rustfs/admin/v3/info-access-key"));
}

#[test]
#[serial]
fn kms_service_control_stops_do_not_affect_independent_or_legacy_routes() {
    for disabled in ["StartKms", "StopKms", "ReloadKms", "ClearKmsCache", "GetKms", "GetOperation"] {
        let mut router = registered_admin_router();
        router.disable_v5_methods(&[disabled.into()]).expect("disable one method");
        for (method, suffix, legacy) in [
            ("StartKms", "start", "start"),
            ("StopKms", "stop", "stop"),
            ("ReloadKms", "reload", "reload"),
            ("ClearKmsCache", "clearCache", "clear-cache"),
        ] {
            let missing = disabled == method
                || (disabled == "GetKms" && matches!(method, "StopKms" | "ReloadKms"))
                || (disabled == "GetOperation" && method == "ReloadKms");
            assert_eq!(
                router.contains_compatible_route(Method::POST, &format!("/rustfs/admin/v5/kms:{suffix}")),
                !missing
            );
            assert!(router.contains_compatible_route(Method::POST, &format!("/rustfs/admin/v3/kms/{legacy}")));
        }
    }
}

#[test]
#[serial]
fn disabling_local_kms_restore_prerequisites_keeps_archive_recovery() {
    for disabled in ["ValidateKmsLocalRestore", "AbortKmsLocalRestore"] {
        let mut router = registered_admin_router();
        router.disable_v5_methods(&[disabled.into()]).expect("disable one method");
        assert!(!router.contains_compatible_route(Method::POST, "/rustfs/admin/v5/kmsLocalRestores"));
        assert!(router.contains_compatible_route(Method::POST, "/rustfs/admin/v5/kmsRestores"));
        assert!(router.contains_compatible_route(Method::POST, "/rustfs/admin/v5/kmsLocalBackups"));
    }
}

#[test]
#[serial]
fn disabling_kms_media_dependencies_keeps_original_backup_and_restore_routes() {
    for disabled in [
        "GetArtifact",
        "DownloadArtifact",
        "GetOperation",
        "CreateUpload",
        "WriteUpload",
        "GetUpload",
        "ValidateKmsRestore",
        "AbortKmsRestore",
    ] {
        let mut router = registered_admin_router();
        router.disable_v5_methods(&[disabled.into()]).expect("disable one method");
        let enabled = |path: &str| router.contains_compatible_route(Method::POST, path);
        assert_eq!(
            enabled("/rustfs/admin/v5/kmsBackups"),
            !matches!(disabled, "GetArtifact" | "DownloadArtifact" | "GetOperation")
        );
        assert_eq!(
            enabled("/rustfs/admin/v5/kmsRestores"),
            matches!(disabled, "GetArtifact" | "DownloadArtifact")
        );
        assert_eq!(
            enabled("/rustfs/admin/v5/kmsRestores:validate"),
            !matches!(disabled, "CreateUpload" | "WriteUpload" | "GetUpload" | "ValidateKmsRestore")
        );
        for path in ["backup", "restore", "restore/abort", "restore/dry-run"] {
            assert!(enabled(&format!("/rustfs/admin/v3/kms/{path}")));
        }
    }
}

#[test]
#[serial]
fn disabling_rekey_control_routes_keeps_legacy_sweeps_available() {
    for disabled in [
        "GetKmsRekeyStatus",
        "GetOperation",
        "CancelOperation",
        "RekeyKms",
        "RotateKmsKey",
    ] {
        let mut router = registered_admin_router();
        router.disable_v5_methods(&[disabled.into()]).expect("disable one method");
        assert_eq!(
            router.contains_compatible_route(Method::POST, "/rustfs/admin/v5/kms:rekey"),
            disabled == "RotateKmsKey"
        );
        assert!(router.contains_compatible_route(Method::POST, "/rustfs/admin/v3/kms/keys/rekey"));
        assert!(router.contains_compatible_route(Method::GET, "/rustfs/admin/v3/kms/keys/rekey/status"));
        assert!(router.contains_compatible_route(Method::POST, "/rustfs/admin/v3/kms/keys/rekey/cancel"));
    }
}

#[test]
#[serial]
fn conditional_kms_key_writes_require_a_live_revision_route() {
    let key = "/rustfs/admin/v5/kmsKeys/a%2Fb";
    let edits = [
        ("UpdateKmsKey", Method::PATCH, ""),
        ("AddKmsKeyTags", Method::POST, ":addTags"),
        ("RemoveKmsKeyTags", Method::POST, ":removeTags"),
        ("EnableKmsKey", Method::POST, ":enable"),
        ("DisableKmsKey", Method::POST, ":disable"),
        ("ScheduleKmsKeyDeletion", Method::POST, ":scheduleDeletion"),
        ("CancelKmsKeyDeletion", Method::POST, ":cancelDeletion"),
        ("RotateKmsKey", Method::POST, ":rotate"),
        ("DestroyKmsKey", Method::POST, ":destroy"),
    ];
    for disabled in [
        "GetKmsKey",
        "ListKmsKeys",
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
        "GetOperation",
    ] {
        let mut router = registered_admin_router();
        router.disable_v5_methods(&[disabled.into()]).expect("disable one KMS method");
        assert_eq!(router.contains_compatible_route(Method::GET, key), disabled != "GetKmsKey");
        for (name, method, suffix) in &edits {
            assert_eq!(
                router.contains_compatible_route(method.clone(), &format!("{key}{suffix}")),
                disabled != "GetKmsKey" && disabled != *name && !(disabled == "GetOperation" && *name == "RotateKmsKey")
            );
        }
        assert_eq!(
            router.contains_compatible_route(Method::POST, &format!("{key}:generateDataKey")),
            disabled != "GenerateDataKey"
        );
        assert!(router.contains_compatible_route(Method::POST, "/rustfs/admin/v3/kms/generate-data-key"));
        assert!(router.contains_compatible_route(Method::POST, "/rustfs/admin/v3/kms/keys/tag"));
        assert!(router.contains_compatible_route(Method::POST, "/rustfs/admin/v3/kms/keys/untag"));
        assert!(router.contains_compatible_route(Method::POST, "/rustfs/admin/v3/kms/keys/enable"));
        assert!(router.contains_compatible_route(Method::POST, "/rustfs/admin/v3/kms/keys/disable"));
        assert!(router.contains_compatible_route(Method::DELETE, "/rustfs/admin/v3/kms/keys/delete"));
        assert!(router.contains_compatible_route(Method::POST, "/rustfs/admin/v3/kms/keys/cancel-deletion"));
        assert!(router.contains_compatible_route(Method::POST, "/rustfs/admin/v3/kms/keys/rotate"));
    }
}

#[test]
#[serial]
fn inspection_archive_disabled_dependency_never_hides_v4() {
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
        let mut router = registered_admin_router();
        router.disable_v5_methods(&[disabled.into()]).unwrap();
        assert!(!router.contains_compatible_route(Method::POST, "/rustfs/admin/v5/inspectionArchives"));
        assert!(router.contains_compatible_route(Method::POST, "/rustfs/admin/v4/inspect/archive"));
    }
}

#[test]
#[serial]
fn certificate_publication_requires_all_media_dependencies_without_removing_v3() {
    for disabled in [
        "GetTlsCertificate",
        "GetOperation",
        "CreateUpload",
        "GetUpload",
        "WriteUpload",
        "DeleteUpload",
        "PublishTlsCertificate",
    ] {
        let mut router = registered_admin_router();
        router.disable_v5_methods(&[disabled.into()]).unwrap();
        assert!(!router.contains_compatible_route(Method::POST, "/rustfs/admin/v5/tlsCertificate:publish"));
        assert!(router.contains_compatible_route(Method::POST, "/rustfs/admin/v3/tls/certificate"));
        assert!(router.contains_compatible_route(Method::GET, "/rustfs/admin/v3/tls/certificate-state"));
    }
}

#[test]
#[serial]
fn configuration_routes_keep_legacy_access_and_drop_dependents() {
    let config = "/rustfs/admin/v5/configuration";
    let restore = "/rustfs/admin/v5/configRevisions/22af8946-73b1-4d42-89b4-e3656d2a64aa:restore";
    let purge = "/rustfs/admin/v5/configRevisions:purge";
    for disabled in [
        "GetConfiguration",
        "GetOperation",
        "GetConfigSchema",
        "ListConfigRevisions",
        "UpdateConfiguration",
        "PurgeConfigRevisions",
        "RestoreConfigRevision",
    ] {
        let mut router = registered_admin_router();
        router.disable_v5_methods(&[disabled.into()]).unwrap();
        let visible = disabled != "GetConfiguration";
        assert_eq!(router.contains_compatible_route(Method::GET, config), visible);
        assert_eq!(
            router.contains_compatible_route(Method::PATCH, config),
            visible && !matches!(disabled, "UpdateConfiguration" | "GetConfigSchema")
        );
        assert_eq!(
            router.contains_compatible_route(Method::POST, restore),
            visible
                && !matches!(
                    disabled,
                    "RestoreConfigRevision" | "GetOperation" | "GetConfigSchema" | "ListConfigRevisions"
                )
        );
        assert_eq!(
            router.contains_compatible_route(Method::POST, purge),
            visible && !matches!(disabled, "PurgeConfigRevisions" | "ListConfigRevisions")
        );
        assert!(router.contains_compatible_route(Method::GET, "/rustfs/admin/v3/config"));
        assert!(router.contains_compatible_route(Method::PUT, "/rustfs/admin/v3/config"));
        assert!(router.contains_compatible_route(Method::PUT, "/rustfs/admin/v3/restore-config-history-kv"));
        assert!(router.contains_compatible_route(Method::DELETE, "/rustfs/admin/v3/clear-config-history-kv"));
    }
}

#[test]
#[serial]
fn section_writes_follow_disabled_schema_and_revision_reads() {
    let section = "/rustfs/admin/v5/configSections/scanner";
    let reset = "/rustfs/admin/v5/configSections/scanner:reset";
    for disabled in [
        "GetConfigSection",
        "GetConfigSchema",
        "UpdateConfigSection",
        "ResetConfigSection",
        "ListConfigRevisions",
    ] {
        let mut router = registered_admin_router();
        router.disable_v5_methods(&[disabled.into()]).unwrap();
        let readable = !matches!(disabled, "GetConfigSection" | "GetConfigSchema");
        assert_eq!(router.contains_compatible_route(Method::GET, section), disabled != "GetConfigSection");
        assert_eq!(
            router.contains_compatible_route(Method::PATCH, section),
            readable && disabled != "UpdateConfigSection"
        );
        assert_eq!(
            router.contains_compatible_route(Method::POST, reset),
            readable && disabled != "ResetConfigSection"
        );
        assert!(router.contains_compatible_route(Method::PUT, "/rustfs/admin/v3/set-config-kv"));
        assert!(router.contains_compatible_route(Method::DELETE, "/rustfs/admin/v3/del-config-kv"));
    }
}

#[test]
#[serial]
fn settings_writes_follow_their_disabled_revision_read() {
    let units = "/rustfs/admin/v5/storageUnits";
    let switches = "/rustfs/admin/v5/moduleSwitches";
    for (read, update, path, other) in [
        ("GetStorageUnits", "UpdateStorageUnits", units, switches),
        ("GetModuleSwitches", "UpdateModuleSwitches", switches, units),
    ] {
        for disabled in [read, update] {
            let mut router = registered_admin_router();
            router.disable_v5_methods(&[disabled.into()]).unwrap();
            assert_eq!(router.contains_compatible_route(Method::GET, path), disabled == update);
            assert!(!router.contains_compatible_route(Method::PATCH, path));
            assert!(router.contains_compatible_route(Method::GET, other));
            assert!(router.contains_compatible_route(Method::PATCH, other));
        }
    }
}

#[test]
#[serial]
fn test_admin_route_matrix_matches_registered_routes() {
    let router = registered_admin_router();

    let matrix = expected_admin_route_matrix();
    let actual_routes = router.registered_routes();
    assert_eq!(
        actual_routes.len(),
        matrix.len(),
        "admin route matrix must account for every registered route"
    );

    let actual = actual_routes.iter().cloned().collect::<BTreeSet<_>>();
    let expected = route_key_set(&matrix);
    assert_eq!(actual, expected, "admin route registration changed without updating the matrix");

    for route in matrix {
        assert_route(&router, route.method, &route.sample);
    }
}

/// Compare registrations with the Gateway declarations for this host inventory. Multiple query forms
/// share one registered path; a MinIO admin alias canonicalizes to the same path, while a table
/// catalog alias is registered separately.
#[test]
#[serial]
fn admin_route_census() {
    use rustfs_gateway_dialect_rustfs_admin::{EXTENSION_ROUTES, native, ops};

    let router = registered_admin_router();
    let actual: BTreeSet<_> = router.registered_routes().iter().cloned().collect();
    let mut declared = BTreeSet::new();
    let mut register = |method: &str, path: &str| {
        let path = super::route_table::canonicalize_admin_path(path);
        declared.insert(format!("{method}|{path}"));
    };
    for row in native::host_routes() {
        register(row.method, row.path);
        if let Some(alias) = row.alias {
            register(row.method, alias);
        }
    }
    for row in native::STAYING {
        register(row.method, row.path);
    }
    for row in native::FORM_ROUTES {
        register(row.method, row.path);
    }
    for overlay in native::extensions::control_plane::ROWS {
        // Object Lambda dispatches directly to its handler, outside the internal admin router.
        if overlay.name == ops::invoke_object_lambda::NAME {
            continue;
        }
        let row = EXTENSION_ROUTES
            .iter()
            .find(|row| row.operation == overlay.name)
            .expect("the native control-plane extension has a route record");
        let target = match row.target {
            "service" => "",
            "bucket" => "{bucket}",
            target => panic!("unknown admin registration target {target} for {}", row.operation),
        };
        let (key, rule) = row.query;
        let value = match rule {
            "present" | "equals:" => String::new(),
            rule => format!("={}", rule.strip_prefix("equals:").expect("known query discriminator")),
        };
        register(row.method, &format!("?{key}{value}/{target}"));
    }
    let missing: Vec<_> = actual.difference(&declared).collect();
    let extra: Vec<_> = declared.difference(&actual).collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "gateway admin census: {} registered, {} declared; missing {missing:?}; extra {extra:?}",
        actual.len(),
        declared.len()
    );
    println!("gateway admin census: {} registered, {} declared", actual.len(), declared.len());
}

#[test]
#[serial]
fn test_admin_route_matrix_preserves_minio_admin_aliases() {
    let router = registered_admin_router();

    for route in expected_admin_route_matrix()
        .into_iter()
        .filter(|route| route.sample.starts_with(ADMIN_PREFIX))
    {
        let suffix = route
            .sample
            .strip_prefix(ADMIN_PREFIX)
            .expect("matrix route is already filtered by admin prefix");
        let alias = compat_admin_alias_path(suffix);
        assert_eq!(
            router.contains_compatible_route(route.method.clone(), &alias),
            !super::route_table::is_admin_v5_path(&route.pattern),
            "unexpected MinIO admin alias behavior: {} {}",
            route.method.as_str(),
            alias
        );
    }
}

#[test]
#[serial]
fn test_register_routes_cover_representative_admin_paths() {
    let router = registered_admin_router();
    assert_route(&router, Method::GET, HEALTH_PREFIX);
    assert_route(&router, Method::HEAD, HEALTH_PREFIX);
    assert_route(&router, Method::GET, HEALTH_READY_PATH);
    assert_route(&router, Method::HEAD, HEALTH_READY_PATH);
    assert_route(&router, Method::GET, PROFILE_CPU_PATH);
    assert_route(&router, Method::GET, PROFILE_MEMORY_PATH);

    assert_route(&router, Method::POST, "/");
    assert_route(&router, Method::GET, &admin_path("/v3/is-admin"));

    assert_route(&router, Method::GET, &admin_path("/v3/list-users"));
    assert_route(&router, Method::PUT, &admin_path("/v3/add-user"));
    assert_route(&router, Method::PUT, &admin_path("/v3/set-user-status"));
    assert_route(&router, Method::GET, &admin_path("/v3/groups"));
    assert_route(&router, Method::DELETE, &admin_path("/v3/group/test-group"));
    assert_route(&router, Method::PUT, &admin_path("/v3/update-group-members"));
    assert_route(&router, Method::PUT, &admin_path("/v3/add-service-accounts"));
    assert_route(&router, Method::PUT, &admin_path("/v3/add-service-account"));
    assert_route(&router, Method::GET, &admin_path("/v3/temporary-account-info"));
    assert_route(&router, Method::GET, &admin_path("/v3/info-access-key"));
    assert_route(&router, Method::GET, &admin_path("/v3/list-access-keys-bulk"));
    assert_route(&router, Method::GET, &admin_path("/v3/export-iam"));
    assert_route(&router, Method::PUT, &admin_path("/v3/import-iam"));
    assert_route(&router, Method::GET, &admin_path("/v3/list-canned-policies"));
    assert_route(&router, Method::PUT, &admin_path("/v3/set-policy"));
    assert_route(&router, Method::POST, &admin_path("/v3/idp/builtin/policy/attach"));
    assert_route(&router, Method::POST, &admin_path("/v3/idp/builtin/policy/detach"));
    assert_route(&router, Method::GET, &admin_path("/v3/idp/builtin/policy-entities"));
    assert_route(&router, Method::GET, &admin_path("/v3/target/list"));
    assert_route(&router, Method::GET, &admin_path("/v3/audit/target/list"));
    assert_route(&router, Method::GET, &admin_path("/v3/module-switches"));
    assert_route(&router, Method::PUT, &admin_path("/v3/module-switches"));
    assert_route(&router, Method::GET, &admin_path("/v3/storage-units"));
    assert_route(&router, Method::PUT, &admin_path("/v3/storage-units"));
    assert_route(&router, Method::GET, &admin_path("/v3/version-check"));
    assert_route(&router, Method::GET, &admin_path("/v4/cluster/snapshot"));
    assert_route(&router, Method::GET, &admin_path("/v4/extensions/catalog"));
    assert_route(&router, Method::GET, &admin_path("/v4/extensions/instances"));
    assert_route(&router, Method::GET, &admin_path("/v4/runtime/capabilities"));
    assert_route(&router, Method::POST, &admin_path("/v3/object-zip-downloads"));
    assert_route(&router, Method::GET, &admin_path("/v4/plugins/catalog"));
    assert_route(&router, Method::GET, &admin_path("/v4/plugins/instances"));
    assert_route(&router, Method::GET, &admin_path("/v4/plugins/instances/example-id"));
    assert_route(&router, Method::PUT, &admin_path("/v4/plugins/instances/example-id"));
    assert_route(&router, Method::DELETE, &admin_path("/v4/plugins/instances/example-id"));
    assert_route(&router, Method::PUT, &admin_path("/v3/audit/target/audit_webhook/test-audit"));
    assert_route(&router, Method::DELETE, &admin_path("/v3/audit/target/audit_webhook/test-audit/reset"));
    assert_route(&router, Method::GET, &admin_path("/v3/accountinfo"));
    assert_route(&router, Method::POST, &admin_path("/v4/account/permissions"));

    assert_route(&router, Method::GET, &admin_path("/v3/get-config-kv"));
    assert_route(&router, Method::PUT, &admin_path("/v3/set-config-kv"));
    assert_route(&router, Method::DELETE, &admin_path("/v3/del-config-kv"));
    assert_route(&router, Method::GET, &admin_path("/v3/help-config-kv"));
    assert_route(&router, Method::GET, &admin_path("/v3/list-config-history-kv"));
    assert_route(&router, Method::DELETE, &admin_path("/v3/clear-config-history-kv"));
    assert_route(&router, Method::PUT, &admin_path("/v3/restore-config-history-kv"));
    assert_route(&router, Method::GET, &admin_path("/v3/config"));
    assert_route(&router, Method::PUT, &admin_path("/v3/config"));
    assert_route(&router, Method::GET, &admin_path("/v3/scanner/status"));
    assert_route(&router, Method::GET, &admin_path("/v3/scanner/progress"));
    assert_route(&router, Method::GET, &admin_path("/v3/scanner/config"));
    assert_route(&router, Method::PUT, &admin_path("/v3/scanner/config"));
    assert_route(&router, Method::POST, &admin_path("/v3/scanner/cycle-state/reset"));
    assert_route(&router, Method::POST, &admin_path("/v3/scanner/usage-state/reset"));
    assert_route(
        &router,
        Method::GET,
        &admin_path("/v3/scanner/usage-state/recovery-intents/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
    );
    assert_route(&router, Method::GET, &admin_path("/v3/ilm/expiry/status"));
    assert_route(&router, Method::GET, &admin_path("/v3/ilm/recovery/records"));
    assert_route(
        &router,
        Method::GET,
        &admin_path("/v3/ilm/recovery/records/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
    );
    assert_route(
        &router,
        Method::POST,
        &admin_path("/v3/ilm/recovery/records/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
    );
    assert_route(
        &router,
        Method::GET,
        &admin_path("/v3/ilm/recovery/exports/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
    );
    assert_route(&router, Method::POST, &admin_path("/v3/ilm/transition/run"));
    assert_route(
        &router,
        Method::GET,
        &admin_path("/v3/ilm/transition/jobs/11111111-1111-4111-8111-111111111111"),
    );
    assert_route(
        &router,
        Method::DELETE,
        &admin_path("/v3/ilm/transition/jobs/11111111-1111-4111-8111-111111111111"),
    );
    assert_route(
        &router,
        Method::GET,
        &admin_path("/v3/ilm/transition/reconcile/11111111-1111-4111-8111-111111111111"),
    );
    assert_route(
        &router,
        Method::POST,
        &admin_path("/v3/ilm/transition/reconcile/11111111-1111-4111-8111-111111111111"),
    );
    assert_route(&router, Method::GET, &admin_path("/v3/ilm/transition/state/reconcile"));
    assert_route(&router, Method::POST, &admin_path("/v3/ilm/transition/state/reconcile"));

    assert_route(&router, Method::GET, &table_catalog_path("/config"));
    assert_route(&router, Method::PUT, &table_catalog_path("/buckets/analytics"));
    assert_route(&router, Method::GET, &table_catalog_path("/buckets/analytics"));
    assert_route(&router, Method::GET, &table_catalog_path("/analytics/namespaces"));
    assert_route(&router, Method::POST, &table_catalog_path("/analytics/namespaces"));
    assert_route(&router, Method::GET, &table_catalog_path("/analytics/namespaces/sales"));
    assert_route(&router, Method::DELETE, &table_catalog_path("/analytics/namespaces/sales"));
    assert_route(&router, Method::GET, &table_catalog_path("/analytics/namespaces/sales/tables"));
    assert_route(&router, Method::POST, &table_catalog_path("/analytics/namespaces/sales/tables"));
    assert_route(&router, Method::POST, &table_catalog_path("/analytics/namespaces/sales/register"));
    assert_route(&router, Method::POST, &table_catalog_path("/analytics/tables/rename"));
    assert_route(&router, Method::GET, &table_catalog_path("/analytics/namespaces/sales/views"));
    assert_route(&router, Method::POST, &table_catalog_path("/analytics/namespaces/sales/views"));
    assert_route(&router, Method::GET, &table_catalog_path("/analytics/namespaces/sales/tables/orders"));
    assert_route(
        &router,
        Method::GET,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/credentials"),
    );
    assert_route(&router, Method::POST, &table_catalog_path("/analytics/namespaces/sales/tables/orders"));
    assert_route(&router, Method::DELETE, &table_catalog_path("/analytics/namespaces/sales/tables/orders"));
    assert_route(
        &router,
        Method::GET,
        &table_catalog_path("/analytics/namespaces/sales/views/recent_orders"),
    );
    assert_route(
        &router,
        Method::HEAD,
        &table_catalog_path("/analytics/namespaces/sales/views/recent_orders"),
    );
    assert_route(
        &router,
        Method::POST,
        &table_catalog_path("/analytics/namespaces/sales/views/recent_orders"),
    );
    assert_route(
        &router,
        Method::DELETE,
        &table_catalog_path("/analytics/namespaces/sales/views/recent_orders"),
    );
    assert_route(
        &router,
        Method::GET,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/refs"),
    );
    assert_route(
        &router,
        Method::PUT,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/refs/audit"),
    );
    assert_route(
        &router,
        Method::DELETE,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/refs/audit"),
    );
    assert_route(
        &router,
        Method::POST,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/metadata"),
    );
    assert_route(
        &router,
        Method::GET,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/metadata-location"),
    );
    assert_route(
        &router,
        Method::PUT,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/metadata-location"),
    );
    assert_route(
        &router,
        Method::PUT,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/config"),
    );
    assert_route(
        &router,
        Method::GET,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/config"),
    );
    assert_route(
        &router,
        Method::GET,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/jobs/job-1"),
    );
    assert_route(
        &router,
        Method::GET,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/scheduler"),
    );
    assert_route(
        &router,
        Method::POST,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/scheduler/run"),
    );
    assert_route(
        &router,
        Method::POST,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/worker/run"),
    );
    assert_route(
        &router,
        Method::POST,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/jobs/job-1/heartbeat"),
    );
    assert_route(
        &router,
        Method::POST,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/jobs/job-1/quarantine"),
    );
    assert_route(
        &router,
        Method::GET,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/export"),
    );
    assert_route(
        &router,
        Method::POST,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/import"),
    );
    assert_route(
        &router,
        Method::GET,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/external"),
    );
    assert_route(
        &router,
        Method::PUT,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/external"),
    );
    assert_route(
        &router,
        Method::POST,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/external/sync"),
    );
    assert_route(
        &router,
        Method::GET,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/diagnostics"),
    );
    assert_route(
        &router,
        Method::POST,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/recovery"),
    );
    assert_route(
        &router,
        Method::POST,
        &table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/rollback"),
    );
    assert_route(&router, Method::GET, &compat_table_catalog_path("/config"));
    assert_route(&router, Method::PUT, &compat_table_catalog_path("/buckets/analytics"));
    assert_route(&router, Method::GET, &compat_table_catalog_path("/buckets/analytics"));
    assert_route(&router, Method::GET, &compat_table_catalog_path("/analytics/namespaces"));
    assert_route(&router, Method::POST, &compat_table_catalog_path("/analytics/namespaces"));
    assert_route(&router, Method::GET, &compat_table_catalog_path("/analytics/namespaces/sales"));
    assert_route(&router, Method::DELETE, &compat_table_catalog_path("/analytics/namespaces/sales"));
    assert_route(&router, Method::GET, &compat_table_catalog_path("/analytics/namespaces/sales/tables"));
    assert_route(&router, Method::POST, &compat_table_catalog_path("/analytics/namespaces/sales/tables"));
    assert_route(&router, Method::POST, &compat_table_catalog_path("/analytics/namespaces/sales/register"));
    assert_route(&router, Method::POST, &compat_table_catalog_path("/analytics/tables/rename"));
    assert_route(&router, Method::GET, &compat_table_catalog_path("/analytics/namespaces/sales/views"));
    assert_route(&router, Method::POST, &compat_table_catalog_path("/analytics/namespaces/sales/views"));
    assert_route(
        &router,
        Method::GET,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders"),
    );
    assert_route(
        &router,
        Method::GET,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/credentials"),
    );
    assert_route(
        &router,
        Method::POST,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders"),
    );
    assert_route(
        &router,
        Method::DELETE,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders"),
    );
    assert_route(
        &router,
        Method::GET,
        &compat_table_catalog_path("/analytics/namespaces/sales/views/recent_orders"),
    );
    assert_route(
        &router,
        Method::HEAD,
        &compat_table_catalog_path("/analytics/namespaces/sales/views/recent_orders"),
    );
    assert_route(
        &router,
        Method::POST,
        &compat_table_catalog_path("/analytics/namespaces/sales/views/recent_orders"),
    );
    assert_route(
        &router,
        Method::DELETE,
        &compat_table_catalog_path("/analytics/namespaces/sales/views/recent_orders"),
    );
    assert_route(
        &router,
        Method::GET,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/refs"),
    );
    assert_route(
        &router,
        Method::PUT,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/refs/audit"),
    );
    assert_route(
        &router,
        Method::DELETE,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/refs/audit"),
    );
    assert_route(
        &router,
        Method::POST,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/metadata"),
    );
    assert_route(
        &router,
        Method::GET,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/metadata-location"),
    );
    assert_route(
        &router,
        Method::PUT,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/metadata-location"),
    );
    assert_route(
        &router,
        Method::PUT,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/config"),
    );
    assert_route(
        &router,
        Method::GET,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/config"),
    );
    assert_route(
        &router,
        Method::GET,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/jobs/job-1"),
    );
    assert_route(
        &router,
        Method::GET,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/scheduler"),
    );
    assert_route(
        &router,
        Method::POST,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/scheduler/run"),
    );
    assert_route(
        &router,
        Method::POST,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/worker/run"),
    );
    assert_route(
        &router,
        Method::POST,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/jobs/job-1/heartbeat"),
    );
    assert_route(
        &router,
        Method::POST,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/maintenance/jobs/job-1/quarantine"),
    );
    assert_route(
        &router,
        Method::GET,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/export"),
    );
    assert_route(
        &router,
        Method::POST,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/import"),
    );
    assert_route(
        &router,
        Method::GET,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/external"),
    );
    assert_route(
        &router,
        Method::PUT,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/external"),
    );
    assert_route(
        &router,
        Method::POST,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/external/sync"),
    );
    assert_route(
        &router,
        Method::GET,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/diagnostics"),
    );
    assert_route(
        &router,
        Method::POST,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/recovery"),
    );
    assert_route(
        &router,
        Method::POST,
        &compat_table_catalog_path("/analytics/namespaces/sales/tables/orders/catalog/rollback"),
    );

    assert_route(&router, Method::POST, &admin_path("/v3/service"));
    assert_route(&router, Method::GET, &admin_path("/v3/info"));
    assert_route(&router, Method::GET, &admin_path("/v3/storageinfo"));
    assert_route(&router, Method::GET, &admin_path("/v3/realtime"));

    assert_route(&router, Method::GET, &admin_path("/v3/pools/list"));
    assert_route(&router, Method::GET, &admin_path("/v3/decommission/status"));
    assert_route(&router, Method::POST, &admin_path("/v3/rebalance/start"));
    assert_route(&router, Method::GET, &admin_path("/v3/rebalance/status"));
    assert_route(&router, Method::POST, &admin_path("/v3/heal/"));
    assert_route(&router, Method::POST, &admin_path("/v3/heal/test-bucket"));
    assert_route(&router, Method::POST, &admin_path("/v3/heal/test-bucket/prefix"));
    assert_route(&router, Method::POST, &admin_path("/v3/background-heal/status"));
    assert_route(&router, Method::GET, &admin_path("/v4/heal/mrf/responsibilities"));
    assert_route(&router, Method::POST, &admin_path("/v4/heal/mrf/responsibilities/actions"));
    assert_route(&router, Method::GET, &admin_path("/v4/heal/delete-residue"));
    assert_route(&router, Method::GET, &admin_path("/v4/heal/delete-residue/inspect"));
    assert_route(&router, Method::POST, &admin_path("/v4/heal/delete-residue/discard"));
    assert_route(&router, Method::GET, &admin_path("/v4/heal/replacement-recovery"));

    assert_route(&router, Method::GET, &admin_path("/v3/tier"));
    assert_route(&router, Method::GET, &admin_path("/v3/tier/HOT"));
    assert_route(&router, Method::POST, &admin_path("/v3/tier/clear"));
    assert_route(&router, Method::PUT, &admin_path("/v3/set-bucket-quota"));
    assert_route(&router, Method::GET, &admin_path("/v3/get-bucket-quota"));
    assert_route(&router, Method::PUT, &admin_path("/v3/quota/test-bucket"));
    assert_route(&router, Method::GET, &admin_path("/v3/quota-stats/test-bucket"));
    assert_route(&router, Method::POST, &admin_path("/v3/quota-migration"));
    assert_route(&router, Method::PUT, &admin_path("/v3/bucket-durability/test-bucket"));
    assert_route(&router, Method::GET, &admin_path("/v3/bucket-durability/test-bucket"));
    assert_route(&router, Method::DELETE, &admin_path("/v3/bucket-durability/test-bucket"));
    assert_route(&router, Method::PUT, &admin_path("/v3/bucket-etag/test-bucket"));
    assert_route(&router, Method::GET, &admin_path("/v3/bucket-etag/test-bucket"));
    assert_route(&router, Method::DELETE, &admin_path("/v3/bucket-etag/test-bucket"));
    assert_route(&router, Method::PUT, &admin_path("/v3/on-demand-migration/test-bucket"));
    assert_route(&router, Method::GET, &admin_path("/v3/on-demand-migration/test-bucket"));
    assert_route(&router, Method::DELETE, &admin_path("/v3/on-demand-migration/test-bucket"));
    assert_route(&router, Method::GET, &admin_path("/v3/on-demand-migration/test-bucket/status"));
    assert_route(&router, Method::POST, &admin_path("/v3/on-demand-migration/test-bucket/backfill"));
    assert_route(&router, Method::GET, &admin_path("/v3/on-demand-migration/test-bucket/backfill"));

    assert_route(&router, Method::GET, &admin_path("/export-bucket-metadata"));
    assert_route(&router, Method::GET, &admin_path("/v3/export-bucket-metadata"));
    assert_route(&router, Method::PUT, &admin_path("/import-bucket-metadata"));
    assert_route(&router, Method::PUT, &admin_path("/v3/import-bucket-metadata"));
    assert_route(&router, Method::POST, &admin_path("/v3/recover-orphaned-bucket/test-bucket"));
    assert_route(&router, Method::GET, &admin_path("/v3/list-remote-targets"));
    assert_route(&router, Method::PUT, &admin_path("/v3/set-remote-target"));
    assert_route(&router, Method::POST, &admin_path("/v3/replication/diff"));
    assert_route(&router, Method::GET, &admin_path("/v3/replication/mrf"));
    assert_route(&router, Method::GET, &admin_path("/v3/replication/legacy-metadata"));
    assert_route(&router, Method::POST, &admin_path("/v3/replication/legacy-metadata"));
    assert_route(&router, Method::POST, &format!("{REPLICA_TAG_REPAIR_PATH}/destination"));
    assert_route(&router, Method::POST, &format!("{AUDITED_REPLICA_REPAIR_PATH}/destination"));
    assert_route(&router, Method::POST, &admin_path("/v3/start-job"));
    assert_route(&router, Method::GET, &admin_path("/v3/list-jobs"));
    assert_route(&router, Method::GET, &admin_path("/v3/status-job"));
    assert_route(&router, Method::GET, &admin_path("/v3/describe-job"));
    assert_route(&router, Method::DELETE, &admin_path("/v3/cancel-job"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/add"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/remove"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/remove-v2"));
    assert_route(&router, Method::GET, &admin_path("/v3/site-replication/remove-v2/capabilities"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/peer/remove-v2"));
    assert_route(&router, Method::GET, &admin_path("/v3/site-replication/info"));
    assert_route(&router, Method::GET, &admin_path("/v3/site-replication/metainfo"));
    assert_route(&router, Method::GET, &admin_path("/v3/site-replication/status"));
    assert_route(&router, Method::POST, &admin_path("/v3/site-replication/devnull"));
    assert_route(&router, Method::POST, &admin_path("/v3/site-replication/netperf"));
    assert_route(&router, Method::POST, &admin_path("/v3/site-replication/rotate-svc-acct"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/join"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/peer/join"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/peer/bucket-ops"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/peer/iam-item"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/peer/bucket-meta"));
    assert_route(&router, Method::GET, &admin_path("/v3/site-replication/peer/idp-settings"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/edit"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/peer/edit-capabilities"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/peer/edit"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/peer/remove"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/resync/op"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/state/edit"));
    assert_route(&router, Method::PUT, &admin_path("/v3/site-replication/repair"));
    assert_route(&router, Method::GET, &admin_path("/v3/site-replication/repair/status"));
    assert_route(&router, Method::GET, &admin_path("/debug/pprof/profile"));
    assert_route(&router, Method::GET, &admin_path("/debug/tls/status"));

    assert_route(&router, Method::POST, &admin_path("/v3/kms/create-key"));
    assert_route(&router, Method::POST, &admin_path("/v3/kms/key/create"));
    assert_route(&router, Method::POST, &admin_path("/v3/kms/configure"));
    assert_route(&router, Method::POST, &admin_path("/v3/kms/reload"));
    assert_route(&router, Method::GET, &admin_path("/v3/kms/status"));
    assert_route(&router, Method::POST, &admin_path("/v3/kms/status"));
    assert_route(&router, Method::GET, &admin_path("/v3/kms/key/status"));
    assert_route(&router, Method::POST, &admin_path("/v3/kms/keys"));
    assert_route(&router, Method::GET, &admin_path("/v3/kms/keys"));
    assert_route(&router, Method::GET, &admin_path("/v3/kms/keys/test-key"));
    assert_route(&router, Method::GET, &admin_path("/v3/oidc/providers"));
    assert_route(&router, Method::GET, &admin_path("/v3/oidc/config"));
    assert_route(&router, Method::PUT, &admin_path("/v3/oidc/config/default"));
    assert_route(&router, Method::DELETE, &admin_path("/v3/oidc/config/default"));
    assert_route(&router, Method::POST, &admin_path("/v3/oidc/validate"));
    assert_route(&router, Method::GET, &admin_path("/v3/oidc/authorize/default"));
    assert_route(&router, Method::GET, &admin_path("/v3/oidc/callback/default"));
    assert_route(&router, Method::GET, &admin_path("/v3/oidc/logout"));
    assert_route(&router, Method::POST, &admin_path("/v3/oidc/backchannel-logout/default"));

    assert!(
        !router.contains_route(Method::GET, "/rustfs/rpc/read_file_stream"),
        "internode rpc routes should no longer be registered inside the admin router"
    );
}

#[test]
#[serial]
fn test_admin_alias_paths_match_existing_admin_routes() {
    let router = registered_admin_router();

    for (method, path) in [
        (Method::GET, compat_admin_alias_path("/v3/is-admin")),
        (Method::GET, compat_admin_alias_path("/v3/info")),
        (Method::GET, compat_admin_alias_path("/v3/storageinfo")),
        (Method::GET, compat_admin_alias_path("/v3/pools/list")),
        (Method::PUT, compat_admin_alias_path("/v3/add-service-account")),
        (Method::GET, compat_admin_alias_path("/v3/temporary-account-info")),
        (Method::GET, compat_admin_alias_path("/v3/info-access-key")),
        (Method::GET, compat_admin_alias_path("/v3/list-access-keys-bulk")),
        (Method::PUT, compat_admin_alias_path("/v3/set-policy")),
        (Method::PUT, compat_admin_alias_path("/v3/set-bucket-quota")),
        (Method::GET, compat_admin_alias_path("/v3/get-bucket-quota")),
        (Method::GET, compat_admin_alias_path("/v3/audit/target/list")),
        (Method::GET, compat_admin_alias_path("/v3/module-switches")),
        (Method::PUT, compat_admin_alias_path("/v3/module-switches")),
        (Method::GET, compat_admin_alias_path("/v3/storage-units")),
        (Method::PUT, compat_admin_alias_path("/v3/storage-units")),
        (Method::GET, compat_admin_alias_path("/v3/version-check")),
        (Method::PUT, compat_admin_alias_path("/v3/audit/target/audit_webhook/test-audit")),
        (Method::DELETE, compat_admin_alias_path("/v3/audit/target/audit_webhook/test-audit/reset")),
        (Method::POST, compat_admin_alias_path("/v3/heal/")),
        (Method::POST, compat_admin_alias_path("/v3/heal/test-bucket")),
        (Method::POST, compat_admin_alias_path("/v3/heal/test-bucket/prefix")),
        (Method::POST, compat_admin_alias_path("/v3/background-heal/status")),
        (Method::GET, compat_admin_alias_path("/v4/heal/mrf/responsibilities")),
        (Method::POST, compat_admin_alias_path("/v4/heal/mrf/responsibilities/actions")),
        (Method::GET, compat_admin_alias_path("/v3/tier/HOT")),
        (Method::GET, compat_admin_alias_path("/v3/export-bucket-metadata")),
        (Method::PUT, compat_admin_alias_path("/v3/import-bucket-metadata")),
        (Method::POST, compat_admin_alias_path("/v3/idp/builtin/policy/attach")),
        (Method::POST, compat_admin_alias_path("/v3/idp/builtin/policy/detach")),
        (Method::GET, compat_admin_alias_path("/v3/idp/builtin/policy-entities")),
        (Method::POST, compat_admin_alias_path("/v3/rebalance/start")),
        (Method::GET, compat_admin_alias_path("/v3/oidc/providers")),
        (Method::GET, compat_admin_alias_path("/v3/oidc/authorize/default")),
        (Method::GET, compat_admin_alias_path("/v3/oidc/callback/default")),
        (Method::GET, compat_admin_alias_path("/v3/oidc/logout")),
        (Method::POST, compat_admin_alias_path("/v3/oidc/backchannel-logout/default")),
        (Method::GET, compat_admin_alias_path("/v3/oidc/config")),
        (Method::PUT, compat_admin_alias_path("/v3/oidc/config/default")),
        (Method::PUT, compat_admin_alias_path("/v3/site-replication/add")),
        (Method::GET, compat_admin_alias_path("/v3/site-replication/info")),
        (Method::GET, compat_admin_alias_path("/v3/site-replication/status")),
        (Method::PUT, compat_admin_alias_path("/v3/site-replication/peer/join")),
        (Method::GET, compat_admin_alias_path("/export-bucket-metadata")),
        (Method::GET, compat_admin_alias_path("/v3/export-bucket-metadata")),
        (Method::PUT, compat_admin_alias_path("/import-bucket-metadata")),
        (Method::PUT, compat_admin_alias_path("/v3/import-bucket-metadata")),
        (Method::POST, compat_admin_alias_path("/v3/kms/key/create")),
        (Method::GET, compat_admin_alias_path("/v3/kms/keys/test-key")),
        (Method::GET, compat_admin_alias_path("/v3/kms/status")),
        (Method::POST, compat_admin_alias_path("/v3/kms/status")),
        (Method::GET, compat_admin_alias_path("/v3/kms/key/status")),
        (Method::GET, compat_admin_alias_path("/v3/get-config-kv")),
        (Method::PUT, compat_admin_alias_path("/v3/set-config-kv")),
        (Method::DELETE, compat_admin_alias_path("/v3/del-config-kv")),
        (Method::GET, compat_admin_alias_path("/v3/help-config-kv")),
        (Method::GET, compat_admin_alias_path("/v3/list-config-history-kv")),
        (Method::DELETE, compat_admin_alias_path("/v3/clear-config-history-kv")),
        (Method::PUT, compat_admin_alias_path("/v3/restore-config-history-kv")),
        (Method::GET, compat_admin_alias_path("/v3/config")),
        (Method::PUT, compat_admin_alias_path("/v3/config")),
        (Method::GET, compat_admin_alias_path("/v3/scanner/status")),
        (Method::GET, compat_admin_alias_path("/v3/scanner/progress")),
        (Method::GET, compat_admin_alias_path("/v3/scanner/config")),
        (Method::PUT, compat_admin_alias_path("/v3/scanner/config")),
        (Method::POST, compat_admin_alias_path("/v3/scanner/cycle-state/reset")),
        (Method::POST, compat_admin_alias_path("/v3/scanner/usage-state/reset")),
        (
            Method::GET,
            compat_admin_alias_path(
                "/v3/scanner/usage-state/recovery-intents/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            ),
        ),
        (Method::GET, compat_admin_alias_path("/v3/ilm/expiry/status")),
        (Method::PUT, compat_admin_alias_path("/v3/on-demand-migration/b")),
        (Method::GET, compat_admin_alias_path("/v3/on-demand-migration/b")),
        (Method::DELETE, compat_admin_alias_path("/v3/on-demand-migration/b")),
        (Method::GET, compat_admin_alias_path("/v3/on-demand-migration/b/status")),
        (Method::POST, compat_admin_alias_path("/v3/on-demand-migration/b/backfill")),
        (Method::GET, compat_admin_alias_path("/v3/on-demand-migration/b/backfill")),
    ] {
        assert!(
            router.contains_compatible_route(method.clone(), &path),
            "expected MinIO admin alias path to match: {} {}",
            method.as_str(),
            path
        );
    }
}

#[test]
#[serial]
fn test_health_routes_not_registered_when_disabled_by_env() {
    with_var(rustfs_config::ENV_HEALTH_ENDPOINT_ENABLE, Some("false"), || {
        let mut router: S3Router<AdminOperation> = S3Router::new(false);
        health::register_health_route(&mut router).expect("register health route");

        assert!(
            !router.contains_route(Method::GET, HEALTH_PREFIX),
            "GET /health must not be registered when health endpoint is disabled"
        );
        assert!(
            !router.contains_route(Method::HEAD, HEALTH_PREFIX),
            "HEAD /health must not be registered when health endpoint is disabled"
        );
        assert!(
            !router.contains_route(Method::GET, HEALTH_READY_PATH),
            "GET /health/ready must not be registered when health endpoint is disabled"
        );
        assert!(
            !router.contains_route(Method::HEAD, HEALTH_READY_PATH),
            "HEAD /health/ready must not be registered when health endpoint is disabled"
        );
        assert!(
            router.contains_route(Method::GET, PROFILE_CPU_PATH),
            "GET /profile/cpu must stay registered when health endpoint is disabled"
        );
        assert!(
            router.contains_route(Method::GET, PROFILE_MEMORY_PATH),
            "GET /profile/memory must stay registered when health endpoint is disabled"
        );
    });
}

fn extract_block_between_markers<'a>(src: &'a str, start_marker: &str, end_marker: &str) -> &'a str {
    let start = src
        .find(start_marker)
        .unwrap_or_else(|| panic!("Expected marker `{}` in source", start_marker));
    let after_start = &src[start..];
    let end = after_start
        .find(end_marker)
        .unwrap_or_else(|| panic!("Expected end marker `{}` in source", end_marker));
    &after_start[..end]
}

#[test]
fn test_replication_set_remote_target_compat_contract() {
    let replication_src = include_str!("handlers/replication.rs");
    let handler_block = extract_block_between_markers(
        replication_src,
        "impl Operation for SetRemoteTargetHandler",
        "pub struct ListRemoteTargetHandler",
    );

    assert!(
        handler_block.contains("read_compatible_admin_body("),
        "set-remote-target must decode MinIO-compatible encrypted admin payloads"
    );

    assert!(
        handler_block.contains("Body::from(arn_str)"),
        "set-remote-target must keep ARN success responses as plain JSON string body"
    );

    assert!(
        !handler_block.contains("encode_compatible_admin_payload("),
        "set-remote-target should not re-encrypt ARN success responses"
    );
}

#[test]
fn test_replication_diff_body_read_errors_are_not_ignored() {
    let replication_src = include_str!("handlers/replication.rs");
    let handler_block = extract_block_between_markers(
        replication_src,
        "impl Operation for ReplicationDiffHandler",
        "/// Failed-replication totals for one remote target",
    );

    assert!(
        handler_block.contains("read_optional_compatible_admin_body("),
        "replication diff must read the optional body through the compatible admin payload reader"
    );

    // Anchor on the call itself: rustfmt may wrap the `let` binding onto two
    // lines, which must not change what this contract checks.
    let body_read_block =
        extract_block_between_markers(handler_block, "read_optional_compatible_admin_body(", "if prefix.is_empty()");
    assert!(
        body_read_block.contains(".await?;"),
        "replication diff must fail closed when body read or MinIO-compatible decryption fails"
    );
    assert!(
        !body_read_block.contains(".unwrap_or_default()"),
        "replication diff must not silently treat body read/decryption failures as an empty request"
    );
}
