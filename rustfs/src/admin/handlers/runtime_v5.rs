// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Read-only runtime features and cached release information for Admin v5.

use super::system::{
    ReplicationCapabilities, ReplicationFeatureCapabilities, ReplicationFieldState, StorageClassCapabilities,
    build_runtime_capabilities_summary, runtime_capabilities_gate_actions,
};
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::object_store_from_envelope;
use crate::admin::storage_api::cluster::{CapabilityState, CapabilityStatus, TopologySnapshot};
use crate::runtime_capabilities::{runtime_observability_snapshot, topology_snapshot_from_endpoint_pools};
use crate::update::{VersionCheckSnapshot, current_version_check_snapshot_with_time};
use http::StatusCode;
use jiff::Timestamp;
use matchit::Params;
use rustfs_s3_types::{S3Result, s3_error};
use serde::Serialize;

pub(super) struct GetRuntimeCapabilitiesV5Handler;
pub(super) struct GetReleaseInfoV5Handler;

async fn authorize_server_info(req: &AdminRequest) -> S3Result<()> {
    if req.uri().query().is_some_and(|query| !query.is_empty()) {
        return Err(s3_error!(InvalidArgument, "unexpected query parameters"));
    }
    authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        runtime_capabilities_gate_actions(),
        AdminResourceScope::bucket_object("", ""),
    )
    .await?;
    Ok(())
}

fn json_response(value: &impl Serialize) -> S3Result<AdminResponse> {
    let body = serde_json::to_vec(value).map_err(|_| s3_error!(InternalError, "failed to serialize runtime information"))?;
    Ok(AdminResponse::new(StatusCode::OK, body.into()))
}

#[derive(Serialize)]
struct Feature {
    id: String,
    supported: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'static str>,
}

impl Feature {
    fn new(id: impl Into<String>, reason: Option<&'static str>) -> Self {
        Self {
            id: id.into(),
            supported: reason.is_none(),
            reason,
        }
    }
}

// Provider reasons can include local configuration. Only project stable states.
fn unsupported_reason(state: CapabilityState) -> Option<&'static str> {
    match state {
        CapabilityState::Supported => None,
        CapabilityState::Disabled => Some("DISABLED"),
        CapabilityState::Unsupported => Some("UNSUPPORTED"),
        CapabilityState::Unknown => Some("UNKNOWN"),
    }
}

fn replication_features(id: &'static str, group: ReplicationFeatureCapabilities) -> impl Iterator<Item = Feature> {
    let group_reason = unsupported_reason(group.status.state);
    std::iter::once(Feature::new(id, group_reason)).chain(group.fields.into_iter().map(move |field| {
        let reason = match field.state {
            ReplicationFieldState::Supported => group_reason,
            ReplicationFieldState::ReadOnlyHistorical => Some("READ_ONLY_HISTORICAL"),
            ReplicationFieldState::Unsupported => Some("UNSUPPORTED"),
        };
        Feature::new(format!("{id}.fields.{}", field.name), reason)
    }))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RuntimeCapabilities {
    name: &'static str,
    features: Vec<Feature>,
    sample_time: Timestamp,
}

impl RuntimeCapabilities {
    fn sample(topology: Option<&TopologySnapshot>) -> Self {
        let observability = runtime_observability_snapshot();
        // The v4 cluster snapshot summary measures current pressure, not feature support.
        let summary = build_runtime_capabilities_summary(&observability, topology, &CapabilityStatus::unknown(), None);
        let mut features = [
            ("observability", summary.observability.state),
            ("runtimeTelemetry", observability.runtime_telemetry.state),
            ("userspaceProfiling", summary.userspace_profiling.state),
            ("memorySampling", summary.memory_sampling.state),
            ("platform", summary.platform.state),
            ("topology", summary.topology.state),
            ("siteReplicationInfo", summary.site_replication_info.state),
            ("siteReplicationEdit", summary.site_replication_edit.state),
            ("siteReplicationResync", summary.site_replication_resync.state),
            ("siteReplicationRepair", summary.site_replication_repair.state),
            ("manualTransitionJobs", summary.manual_transition_jobs.state),
        ]
        .into_iter()
        .map(|(id, state)| Feature::new(id, unsupported_reason(state)))
        .collect::<Vec<_>>();
        let replication = ReplicationCapabilities::current();
        features.extend(replication_features("replication.bucketReplication", replication.bucket_replication));
        features.extend(replication_features("replication.remoteTargets", replication.remote_targets));
        for class in StorageClassCapabilities::current().supported_write_classes {
            features.push(Feature::new(format!("storageClasses.write.{class}"), None));
        }
        Self {
            name: "runtimeCapabilities",
            features,
            sample_time: Timestamp::now(),
        }
    }
}

#[async_trait::async_trait]
impl Operation for GetRuntimeCapabilitiesV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize_server_info(&req).await?;
        let endpoints = object_store_from_envelope(req.envelope()).and_then(|store| store.instance_endpoint_snapshot());
        let topology = endpoints.as_deref().map(topology_snapshot_from_endpoint_pools);
        json_response(&RuntimeCapabilities::sample(topology.as_ref()))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ReleaseInfo {
    name: &'static str,
    current_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    available_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    check_time: Option<Timestamp>,
}

impl ReleaseInfo {
    fn from_snapshot(snapshot: VersionCheckSnapshot, check_time: Option<Timestamp>) -> Self {
        Self {
            name: "releaseInfo",
            current_version: snapshot.current_version,
            available_version: snapshot.latest_version.filter(|_| snapshot.update_available),
            check_time,
        }
    }
}

#[async_trait::async_trait]
impl Operation for GetReleaseInfoV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize_server_info(&req).await?;
        let (snapshot, check_time) = current_version_check_snapshot_with_time();
        json_response(&ReleaseInfo::from_snapshot(snapshot, check_time))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::HashSet;

    #[test]
    fn runtime_features_keep_field_identity_and_writability_without_disclosing_inventory() {
        let snapshot = RuntimeCapabilities::sample(None);
        let mut ids = HashSet::new();
        for feature in &snapshot.features {
            assert!(ids.insert(feature.id.as_str()), "duplicate feature {}", feature.id);
            assert_eq!(feature.supported, feature.reason.is_none());
        }
        let snapshot = serde_json::to_value(&snapshot).unwrap();
        assert!(snapshot.get("advertised").is_none());
        assert!(snapshot.get("topology").is_none());
        assert!(snapshot.get("methods").is_none());
        let features = snapshot["features"].as_array().unwrap();
        for id in [
            "replication.bucketReplication",
            "replication.bucketReplication.fields.Rule.DeleteReplication.Status",
            "replication.remoteTargets",
            "replication.remoteTargets.fields.credentials.sessionToken",
            "storageClasses.write.STANDARD",
            "storageClasses.write.REDUCED_REDUNDANCY",
        ] {
            assert!(features.contains(&json!({"id": id, "supported": true})), "{id}");
        }
        for (id, reason) in [
            ("topology", "UNKNOWN"),
            ("replication.remoteTargets.fields.edge", "UNSUPPORTED"),
            (
                "replication.bucketReplication.fields.Destination.EncryptionConfiguration",
                "READ_ONLY_HISTORICAL",
            ),
        ] {
            assert!(features.contains(&json!({"id": id, "supported": false, "reason": reason})), "{id}");
        }
    }

    #[test]
    fn disabled_or_unknown_replication_never_enables_writes_or_forwards_provider_details() {
        for (status, reason) in [
            (CapabilityStatus::disabled(), "DISABLED"),
            (CapabilityStatus::unknown(), "UNKNOWN"),
            (CapabilityStatus::unsupported(), "UNSUPPORTED"),
        ] {
            let mut group = ReplicationCapabilities::current().remote_targets;
            group.status = status.with_reason("private provider details");
            let features = replication_features("replication.remoteTargets", group).collect::<Vec<_>>();
            assert!(features.iter().all(|feature| !feature.supported));
            let endpoint = features
                .iter()
                .find(|item| item.id == "replication.remoteTargets.fields.endpoint")
                .unwrap();
            assert_eq!(endpoint.reason, Some(reason));
            assert!(!serde_json::to_string(&features).unwrap().contains("private provider details"));
        }
    }

    #[test]
    fn release_info_distinguishes_unchecked_current_and_newer_releases() {
        let checked_at = "2026-01-02T03:04:05+08:00".parse::<Timestamp>().unwrap();
        let release = |latest: Option<&str>, update_available, check_time| {
            let snapshot = VersionCheckSnapshot {
                current_version: "1.0.6".into(),
                latest_version: latest.map(str::to_owned),
                update_available,
            };
            serde_json::to_value(ReleaseInfo::from_snapshot(snapshot, check_time)).unwrap()
        };
        assert_eq!(release(None, false, None), json!({"name": "releaseInfo", "currentVersion": "1.0.6"}));
        assert_eq!(
            release(Some("1.0.6"), false, Some(checked_at)),
            json!({"name": "releaseInfo", "currentVersion": "1.0.6", "checkTime": "2026-01-01T19:04:05Z"})
        );
        assert_eq!(
            release(Some("1.0.7"), true, Some(checked_at)),
            json!({"name": "releaseInfo", "currentVersion": "1.0.6", "availableVersion": "1.0.7", "checkTime": "2026-01-01T19:04:05Z"})
        );
    }
}
