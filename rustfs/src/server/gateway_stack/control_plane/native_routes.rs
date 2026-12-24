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
    get_v3_bucket_etag_by_bucket::GetV3BucketEtagByBucket,
    get_v3_pools_maintenance_status::GetV3PoolsMaintenanceStatus,
    get_v3_replication_legacy_metadata::GetV3ReplicationLegacyMetadata,
    get_v3_storage_units::GetV3StorageUnits,
    get_v3_site_replication_remove_v2_capabilities::GetV3SiteReplicationRemoveV2Capabilities,
    get_v3_version_check::GetV3VersionCheck,
    get_v4_buckets_by_bucket_lifecycle_hourly::GetV4BucketsByBucketLifecycleHourly,
    get_v4_heal_delete_residue::GetV4HealDeleteResidue,
    get_v4_heal_delete_residue_inspect::GetV4HealDeleteResidueInspect,
    get_v4_heal_mrf_cluster::GetV4HealMrfCluster,
    get_v4_heal_mrf_cluster_responsibilities::GetV4HealMrfClusterResponsibilities,
    get_v4_heal_mrf_cluster_responsibilities_by_node_id_by_id::GetV4HealMrfClusterResponsibilitiesByNodeIdById,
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
    put_v3_bucket_etag_by_bucket::PutV3BucketEtagByBucket,
    put_v3_site_replication_peer_remove_v2::PutV3SiteReplicationPeerRemoveV2,
    put_v3_site_replication_remove_v2::PutV3SiteReplicationRemoveV2,
    put_v3_storage_units::PutV3StorageUnits,
    put_v4_buckets_by_bucket_lifecycle_hourly::PutV4BucketsByBucketLifecycleHourly,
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
    use rustfs_gateway_dialect_rustfs_admin::{ROUTES, native};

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

        // Tier mutations, anonymous OIDC back-channel logout, and query-discriminated
        // group-status updates use the control-plane catch-all so they retain their
        // host-specific admission, form/query decoding, and instance-scoped IAM lifecycle.
        let mut fallback_routes: Vec<_> = deferred
            .iter()
            .map(|route| (route.operation, route.method, route.path, route.query))
            .collect();
        fallback_routes.sort_unstable();
        assert_eq!(
            fallback_routes,
            [
                (
                    "rustfs:DeleteV3TierByTierMutationsByMutationId",
                    "DELETE",
                    "/rustfs/admin/v3/tier/{tier}/mutations/{mutation_id}",
                    None,
                ),
                ("rustfs:GetV3TierByTierMutation", "GET", "/rustfs/admin/v3/tier/{tier}/mutation", None,),
                (
                    "rustfs:GetV3TierByTierMutationsByMutationId",
                    "GET",
                    "/rustfs/admin/v3/tier/{tier}/mutations/{mutation_id}",
                    None,
                ),
                (
                    "rustfs:PostV3OidcBackchannelLogoutByProviderId",
                    "POST",
                    "/rustfs/admin/v3/oidc/backchannel-logout/{provider_id}",
                    None,
                ),
                (
                    "rustfs:PutV3SetGroupStatusDisabled",
                    "PUT",
                    "/rustfs/admin/v3/set-group-status",
                    Some(("status", "disabled")),
                ),
                (
                    "rustfs:PutV3SetGroupStatusEnabled",
                    "PUT",
                    "/rustfs/admin/v3/set-group-status",
                    Some(("status", "enabled")),
                ),
            ],
            "unexpected routes on the control-plane catch-all"
        );
        assert_eq!(added.iter().filter(|record| record.method == "GET").count(), 14);
        assert_eq!(added.iter().filter(|record| record.method != "GET").count(), 22);
        assert_eq!(ROWS.len() + deferred.len(), added.len());

        for record in added {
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
                        .split('/')
                        .map(|segment| if segment.starts_with('{') { "example" } else { segment })
                        .collect::<Vec<_>>()
                        .join("/");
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
            assert_eq!(op.entries().len(), 2);
            for (entry, path) in op.entries().iter().zip([record.path, record.alias.expect("MinIO alias")]) {
                let path = path
                    .split('/')
                    .map(|segment| if segment.starts_with('{') { "example" } else { segment })
                    .collect::<Vec<_>>()
                    .join("/");
                assert!(entry.template().matches(&path), "{path}");
                assert_eq!(entry.bucket_param(), record.bucket);
                assert!(fallback.entries().iter().any(|other| other.template().matches(&path)));
            }
        }
    }
}
