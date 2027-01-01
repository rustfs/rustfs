// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Read-only cluster heal status. A partial response never claims cluster totals.

use super::heal::{BackgroundHealCoverageReason, ClusterHealStatusSnapshot, HealRuntimeState, collect_background_heal_status};
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::utils::owned_json_response;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_heal_contracts::heal_channel::HealScanMode;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Result, s3_error};
use serde::Serialize;

pub(super) struct GetBackgroundHealV5Handler;

#[derive(Serialize)]
struct Coverage {
    expected: String,
    responded: String,
    unknown: String,
    reasons: Vec<&'static str>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BackgroundHeal {
    name: &'static str,
    state: &'static str,
    partial: bool,
    coverage: Coverage,
    #[serde(skip_serializing_if = "Option::is_none")]
    queue_length: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    active_tasks: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    active_admin_tasks: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retrying_tasks: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    read_repair_count: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    healed_items: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bitrot_start_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bitrot_start_cycle: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    current_scan_mode: Option<&'static str>,
}

impl From<ClusterHealStatusSnapshot> for BackgroundHeal {
    fn from(status: ClusterHealStatusSnapshot) -> Self {
        let counts_known = status.complete && status.all_initialized;
        let ops = &status.operations;
        let read_repair_count = ops
            .queued_by_source
            .read_repair
            .checked_add(ops.active_by_source.read_repair)
            .and_then(|count| count.checked_add(ops.retrying_by_source.read_repair));
        let healed_items =
            if counts_known && status.completed_counts_known && status.progress.as_ref().is_none_or(|p| !p.counter_unknown) {
                let in_progress = status.progress.as_ref().map_or(0, |p| p.objects_healed);
                status
                    .completed_healed_objects
                    .checked_add(in_progress)
                    .map(|total| total.to_string())
            } else {
                None
            };
        let info = status.info;
        let bitrot_window = status.complete && (info.bitrot_start_time.is_some() || info.bitrot_start_cycle != 0);
        let coverage = status.coverage;
        Self {
            name: "backgroundHeal",
            state: match status.state {
                HealRuntimeState::Disabled => "DISABLED",
                HealRuntimeState::Uninitialized => "UNINITIALIZED",
                HealRuntimeState::Idle => "IDLE",
                HealRuntimeState::Active => "ACTIVE",
                HealRuntimeState::Degraded => "DEGRADED",
            },
            partial: !status.complete,
            coverage: Coverage {
                expected: coverage.expected.to_string(),
                responded: coverage.responded.to_string(),
                unknown: coverage.unknown.to_string(),
                reasons: coverage
                    .reasons
                    .into_iter()
                    .map(|reason| match reason {
                        BackgroundHealCoverageReason::NotificationSystemUnavailable => "NOTIFICATION_SYSTEM_UNAVAILABLE",
                        BackgroundHealCoverageReason::PeerTopologyIncomplete => "PEER_TOPOLOGY_INCOMPLETE",
                        BackgroundHealCoverageReason::PeerStatusUnsupported => "PEER_STATUS_UNSUPPORTED",
                        BackgroundHealCoverageReason::PeerStatusUnavailable => "PEER_STATUS_UNAVAILABLE",
                    })
                    .collect(),
            },
            queue_length: counts_known.then(|| ops.queue_length.to_string()),
            active_tasks: counts_known.then(|| ops.active_tasks.to_string()),
            active_admin_tasks: counts_known.then(|| ops.active_by_source.admin.to_string()),
            retrying_tasks: counts_known.then(|| ops.retrying_tasks.to_string()),
            read_repair_count: read_repair_count.filter(|_| counts_known).map(|count| count.to_string()),
            healed_items,
            bitrot_start_time: info
                .bitrot_start_time
                .filter(|_| status.complete)
                .map(|time| time.to_string()),
            bitrot_start_cycle: bitrot_window.then(|| info.bitrot_start_cycle.to_string()),
            current_scan_mode: match (status.complete && status.scan_mode_known, info.current_scan_mode) {
                (true, HealScanMode::Normal) => Some("NORMAL"),
                (true, HealScanMode::Deep) => Some("DEEP"),
                _ => None,
            },
        }
    }
}

#[async_trait::async_trait]
impl Operation for GetBackgroundHealV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.method() != Method::GET {
            return Err(s3_error!(MethodNotAllowed));
        }
        if req.uri().query().is_some() || !req.body_is_known_empty() {
            return Err(s3_error!(InvalidArgument));
        }
        authorize_admin_envelope_with_context_and_scope(
            req.envelope(),
            vec![Action::AdminAction(AdminAction::HealAdminAction)],
            AdminResourceScope::bucket_object("", ""),
        )
        .await?;
        let context = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let status = collect_background_heal_status(&context).await?;
        owned_json_response(StatusCode::OK, &BackgroundHeal::from(status))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::handlers::heal::merge_peer_heal_statuses;
    use crate::admin::operation::test_support::TestRequest;
    use crate::storage::rpc::node_service::heal::{
        NodeHealProgress, NodeHealStatusSnapshot, decode_node_heal_status, encode_node_heal_status,
    };
    use rustfs_heal::heal::progress::HealProgressState;
    use rustfs_s3_types::S3ErrorCode;
    use rustfs_scanner::scanner::BackgroundHealInfo;
    use serde_json::{Value, json};

    fn idle() -> NodeHealStatusSnapshot {
        NodeHealStatusSnapshot::for_test(true, true, BackgroundHealInfo::default(), Default::default(), None)
    }

    fn complete(nodes: Vec<NodeHealStatusSnapshot>) -> Value {
        let expected = nodes.len();
        let status = merge_peer_heal_statuses(nodes, Vec::new(), expected, None).unwrap();
        serde_json::to_value(BackgroundHeal::from(status)).unwrap()
    }

    #[test]
    fn golden_v5_background_heal_status() {
        let info = BackgroundHealInfo {
            bitrot_start_time: Some("2026-01-15T12:00:00Z".parse().unwrap()),
            bitrot_start_cycle: 4,
            current_scan_mode: HealScanMode::Normal,
        };
        let first =
            NodeHealStatusSnapshot::for_test(true, true, info, Default::default(), None).with_completed_healed_objects(42);
        let status = merge_peer_heal_statuses(vec![first, idle(), idle(), idle()], Vec::new(), 4, None).unwrap();
        super::super::assert_v5_golden("background_heal_status.json", &BackgroundHeal::from(status));
    }

    #[test]
    fn older_peers_have_no_completed_counter_but_a_measured_zero_is_reported() {
        for version in [1, 2, rustfs_protos::BACKGROUND_HEAL_STATUS_PROTOCOL_VERSION] {
            let encoded = encode_node_heal_status(&idle(), version).unwrap();
            let peer = decode_node_heal_status(&encoded).unwrap();
            let response = complete(vec![idle(), peer]);
            assert_eq!(response["state"], "IDLE");
            assert_eq!(response["partial"], false);
            assert_eq!(response["queueLength"], "0");
            assert_eq!(response.get("healedItems").and_then(Value::as_str), (version >= 3).then_some("0"));
            for absent in [
                "currentScanMode",
                "bitrotStartCycle",
                "bitrotStartTime",
                "sampleTime",
                "eexistFailures",
            ] {
                assert!(response.get(absent).is_none());
            }
        }
    }

    #[test]
    fn a_recorded_cycle_zero_and_an_unknown_scan_mode_remain_distinct() {
        for mode in [HealScanMode::Deep, HealScanMode::Unknown] {
            let info = BackgroundHealInfo {
                bitrot_start_time: Some("2026-01-15T12:00:00Z".parse().unwrap()),
                bitrot_start_cycle: 0,
                current_scan_mode: mode,
            };
            let response = complete(vec![NodeHealStatusSnapshot::for_test(true, true, info, Default::default(), None)]);
            assert_eq!(response["bitrotStartCycle"], "0");
            assert_eq!(
                response.get("currentScanMode").and_then(Value::as_str),
                (mode == HealScanMode::Deep).then_some("DEEP")
            );
            assert!(response.get("sampleTime").is_none());
        }
    }

    #[test]
    fn partial_coverage_preserves_observed_activity_without_claiming_cluster_totals() {
        let mut active = idle();
        active.operations.active_tasks = 2;
        active.operations.active_by_source.admin = 1;
        active.operations.active_by_source.read_repair = 1;
        assert_eq!(complete(vec![active])["activeAdminTasks"], "1");
        for (active_tasks, state) in [(0, "DEGRADED"), (1, "ACTIVE")] {
            let mut local = idle().with_completed_healed_objects(5);
            local.operations.active_tasks = active_tasks;
            let status = merge_peer_heal_statuses(vec![local], vec![Ok(None), Err("offline".into())], 3, None).unwrap();
            let response = serde_json::to_value(BackgroundHeal::from(status)).unwrap();
            assert_eq!(
                response,
                json!({
                    "name": "backgroundHeal",
                    "state": state,
                    "partial": true,
                    "coverage": {"expected":"3","responded":"1","unknown":"2","reasons":["PEER_STATUS_UNSUPPORTED","PEER_STATUS_UNAVAILABLE"]}
                })
            );
        }
        let status =
            merge_peer_heal_statuses(vec![idle()], Vec::new(), 1, Some(BackgroundHealCoverageReason::PeerTopologyIncomplete))
                .unwrap();
        let response = BackgroundHeal::from(status);
        assert!(response.partial);
        assert_eq!(response.state, "DEGRADED");
        assert_eq!(response.coverage.reasons, ["PEER_TOPOLOGY_INCOMPLETE"]);
        assert!(response.queue_length.is_none());
    }

    #[test]
    fn uninitialized_and_disabled_nodes_have_no_measured_totals() {
        for enabled in [false, true] {
            let node = NodeHealStatusSnapshot::for_test(enabled, false, Default::default(), Default::default(), None);
            let response = complete(vec![node.clone()]);
            assert_eq!(response["state"], if enabled { "UNINITIALIZED" } else { "DISABLED" });
            for response in [response, complete(vec![idle(), node])] {
                for absent in [
                    "queueLength",
                    "activeTasks",
                    "activeAdminTasks",
                    "retryingTasks",
                    "readRepairCount",
                    "healedItems",
                ] {
                    assert!(response.get(absent).is_none());
                }
            }
        }
    }

    #[test]
    fn known_progress_is_counted_without_object_names_and_unknown_or_overflowed_counters_are_absent() {
        let mut active = idle().with_completed_healed_objects(40);
        active.operations.active_tasks = 1;
        active.operations.active_by_source.read_repair = 1;
        active.progress = Some(NodeHealProgress {
            objects_healed: 2,
            progress_state: HealProgressState::Running,
            current_object: Some("private-key".into()),
            ..Default::default()
        });
        let response = complete(vec![active.clone()]);
        assert_eq!(response["state"], "ACTIVE");
        assert_eq!(response["healedItems"], "42");
        assert_eq!(response["readRepairCount"], "1");
        assert!(!response.to_string().contains("private-key"));
        let max = idle().with_completed_healed_objects(u64::MAX);
        assert_eq!(complete(vec![max.clone()])["healedItems"], u64::MAX.to_string());
        assert!(complete(vec![active.clone(), max]).get("healedItems").is_none());
        assert!(
            complete(vec![active.clone().with_completed_healed_objects(u64::MAX)])
                .get("healedItems")
                .is_none()
        );
        active.progress.as_mut().unwrap().counter_unknown = true;
        assert!(complete(vec![active]).get("healedItems").is_none());
    }

    #[tokio::test]
    async fn background_heal_rejects_selectors_payloads_and_non_reads() {
        let path = "/rustfs/admin/v5/backgroundHeal";
        for request in [
            TestRequest::new(Method::GET, format!("{path}?forceStart=true")),
            TestRequest::new(Method::GET, path).body(b"{}".to_vec()),
        ] {
            let result = GetBackgroundHealV5Handler.call(request.build(), Params::new()).await;
            assert!(matches!(result, Err(error) if error.code() == &S3ErrorCode::InvalidArgument));
        }
        let request = TestRequest::new(Method::POST, path).build();
        let result = GetBackgroundHealV5Handler.call(request, Params::new()).await;
        assert!(matches!(result, Err(error) if error.code() == &S3ErrorCode::MethodNotAllowed));
        let request = TestRequest::new(Method::GET, path).build();
        let result = GetBackgroundHealV5Handler.call(request, Params::new()).await;
        assert!(matches!(result, Err(error) if error.code() == &S3ErrorCode::InvalidRequest));
    }
}
