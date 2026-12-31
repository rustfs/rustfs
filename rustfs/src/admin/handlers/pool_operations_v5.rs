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

//! Read projections shared by the authorized operations view and singleton routes.

use super::operation_cancel_v5::rebalance_operation_name;
use crate::admin::operation::AdminRequest;
use crate::admin::runtime_sources::AppContext;
use crate::admin::storage_api::rebalance::{
    RebalStatus, RebalanceMeta, RebalanceStats, RebalanceStopPropagationRecord, decode_rebalance_stop_propagation_record,
};
use crate::pool_reload::{PoolMaintenanceState, read_reloads};
use rustfs_s3_types::{S3Result, s3_error};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::Duration;
use time::{UtcOffset, format_description::well_known::Rfc3339};
use tokio::time::timeout;
use uuid::Uuid;

const STATUS_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) async fn maintenance(req: &AdminRequest, app: &AppContext, names: &[String]) -> S3Result<Value> {
    let store = app.object_store();
    let record = timeout(STATUS_TIMEOUT, read_reloads(store.clone()))
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    let mut view = maintenance_view(store.id, names, record.as_ref().map(|snap| &snap.window));
    // These observations belong to this serving process, not the persisted
    // maintenance receipt. Read the same node before and after a reload.
    view["processPid"] = json!(std::process::id());
    view["topologyGeneration"] = json!(store.topology_generation().to_string());
    if let Some(volumes) = req
        .envelope()
        .server_context()
        .and_then(|slot| crate::pool_reload::active_volume_expressions(slot, &store))
    {
        view["activeVolumes"] = json!(volumes);
    }
    if let Some(receipt) = record.and_then(|snap| snap.receipts.into_iter().find(|row| row.pending.is_some())) {
        // A pending cutover is resumed by its own protocol, even across a mixed-version handoff.
        view["controlProtocol"] = json!("V5");
        super::pool_actions_v5::attach_recovery(req, &mut view, receipt).await;
    }
    Ok(view)
}

/// Probe peers only for the explicit detail view. Keep filesystem paths,
/// hashes, actor information and peer diagnostics out of the response.
pub(super) async fn maintenance_detail(req: &AdminRequest, app: &AppContext, names: &[String]) -> S3Result<Value> {
    let before = maintenance(req, app, names).await?;
    let status = crate::pool_reload::get_maintenance_status(req.envelope().server_context())
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    let mut view = maintenance(req, app, names).await?;
    if view["etag"] != before["etag"]
        || view["active"] != status.active
        || view["pendingCommit"] != status.pending_commit.is_some()
        || view["activeVolumes"] != json!(status.active_volumes)
        || status.active_pools.len() != names.len()
        || status.deployment_id != app.object_store().id.to_string()
        || status.topology_generation != app.object_store().topology_generation()
    {
        return Err(s3_error!(ServiceUnavailable));
    }

    view["deploymentId"] = json!(status.deployment_id);
    view["activePoolCount"] = json!(status.active_pools.len());
    view["activePools"] = json!(status.active_pools);
    view["configFileExists"] = json!(status.config_file_exists);
    view["configFileLocked"] = json!(status.config_file_locked);
    view["configFileChanged"] = json!(status.config_file_changed);
    view["peers"] = Value::Array(
        status
            .peers
            .into_iter()
            .map(|peer| {
                json!({
                "endpoint": peer.endpoint, "isLocal": peer.is_local, "reachable": peer.reachable,
                "maintenanceActive": peer.maintenance_active, "topologyGeneration": peer.topology_generation.to_string(),
                })
            })
            .collect(),
    );
    Ok(view)
}

pub(super) fn maintenance_view(deployment: Uuid, names: &[String], record: Option<&(PoolMaintenanceState, Uuid)>) -> Value {
    let mut revision = Sha256::new();
    revision.update(b"pool-maintenance-v5");
    revision.update(deployment.as_bytes());
    if let Some((state, generation)) = record {
        revision.update(generation.as_bytes());
        revision.update(state.epoch.to_be_bytes());
    }
    for name in names {
        revision.update(name.as_bytes());
        revision.update([0]);
    }
    let active = record.filter(|(state, _)| state.active).map(|(state, _)| state);
    // The native window is cluster-wide. Its stored geometry describes the old
    // topology during a pending cutover and cannot identify the new pool rows.
    let mut result = json!({
        "name": "poolMaintenance",
        "etag": format!("\"{}\"", faster_hex::hex_string(&revision.finalize())),
        "active": active.is_some(),
        "configLocked": active.is_some_and(|state| state.config_locked),
        "pools": if active.is_some() { names } else { &[] },
        "pendingCommit": active.is_some_and(|state| state.pending_commit.is_some()),
    });
    if let Some((state, generation)) = record.filter(|(state, _)| state.active) {
        // A v5 window keeps its identity through subsequent commit records.
        // Without that identity only the exact legacy record is addressable.
        let mut id = Sha256::new();
        id.update(b"pool-maintenance-window-v5");
        id.update(deployment.as_bytes());
        id.update(state.window_id.as_ref().unwrap_or(generation).as_bytes());
        result["maintenanceId"] = json!(faster_hex::hex_string(&id.finalize()));
        result["controlProtocol"] = json!(if state.window_id.is_some() && state.pending_commit.is_none() {
            "V5"
        } else {
            "V3"
        });
        if let Some(mode) = state.mode {
            result["mode"] = json!(mode.as_str().to_ascii_uppercase());
        }
        if let Some(owner) = state.entered_by.as_deref().filter(|owner| is_masked_owner(owner)) {
            result["owner"] = json!(owner);
        }
    }
    result
}

// Only the masked actor persisted by the native admin route is displayable.
// Older records can contain an unmasked access key or arbitrary actor text.
fn is_masked_owner(owner: &str) -> bool {
    let Some((first, last)) = owner.split_once("***") else { return false };
    matches!(first.len(), 1 | 4)
        && first.len() == last.len()
        && first
            .bytes()
            .chain(last.bytes())
            .all(|b| b.is_ascii_alphanumeric() || b"-_.@+=".contains(&b))
}

pub(super) async fn rebalance(app: &AppContext, names: &[String], detail: bool) -> S3Result<Value> {
    let store = app.object_store();
    let record = timeout(STATUS_TIMEOUT, RebalanceMeta::read_admin_snapshot(&store))
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    let Some(meta) = record else {
        return Ok(json!({"name":"rebalance", "state":"NOT_STARTED", "pools":[], "pendingTerminalReload":false}));
    };
    let mut view = current_rebalance_view(app, names, &meta)?;
    if detail {
        let status = super::rebalance::rebalance_detail(&meta);
        view["detail"] = serde_json::to_value(status).map_err(|_| s3_error!(ServiceUnavailable))?;
        view["detail"]["usageBasis"] = json!("AT_START");
    }
    Ok(view)
}

pub(super) fn current_rebalance_view(app: &AppContext, names: &[String], meta: &RebalanceMeta) -> S3Result<Value> {
    let store = app.object_store();
    let local = store.rebalance_meta.try_read().map_err(|_| s3_error!(ServiceUnavailable))?;
    let same_run = local.as_ref().is_some_and(|run| {
        run.id == meta.id
            && run.pool_stats.len() == names.len()
            && run.pool_stats.iter().zip(&meta.pool_stats).all(|(local, stored)| {
                local.participating == stored.participating
                    && local.info.start_time == stored.info.start_time
                    && local.init_capacity == stored.init_capacity
                    && local.init_free_space == stored.init_free_space
            })
    });
    drop(local);
    rebalance_view(store.id, names, meta, same_run)
}

pub(super) fn rebalance_view(deployment: Uuid, names: &[String], meta: &RebalanceMeta, same_run: bool) -> S3Result<Value> {
    let propagation = meta.stop_propagation_snapshot().map_err(|_| s3_error!(ServiceUnavailable))?;
    let running = meta
        .pool_stats
        .iter()
        .any(|stat| stat.participating && stat.info.status == RebalStatus::Started);
    let draining =
        meta.stop_requested || (running && meta.stopped_at.is_some()) || meta.pool_stats.iter().any(|stat| stat.info.stopping);
    let pending = draining
        || propagation
            .as_ref()
            .is_some_and(|record| !record.terminal_reload_failures.is_empty() || record.terminal_reload_attempt_at.is_none());
    let stopping = pending || propagation.as_ref().is_some_and(RebalanceStopPropagationRecord::has_failures);
    // A live run blocks topology reload. Terminal metadata, even with a matching
    // pool count, only records historical offsets and can survive replacement.
    let current = same_run && running && meta.pool_stats.len() == names.len();
    let mut pools = Vec::with_capacity(meta.pool_stats.len());
    for (index, stat) in meta.pool_stats.iter().enumerate() {
        let pool = if current {
            names[index].clone()
        } else {
            let mut hash = Sha256::new();
            hash.update(b"rebalance-history-v5");
            hash.update(deployment.as_bytes());
            hash.update(meta.id.as_bytes());
            hash.update([0]);
            hash.update(index.to_string().as_bytes());
            format!("pools/history-{}", faster_hex::hex_string(&hash.finalize()))
        };
        pools.push(pool_progress(pool, stat, stopping));
    }
    // A failed start can also require a terminal reload, without an operator stop.
    let rollback_pending = !draining
        && pending
        && propagation.as_ref().is_some_and(|record| {
            record.stop_attempt_at.is_none()
                && record.stop_failures.is_empty()
                && meta.pool_stats.iter().any(|stat| stat.info.status == RebalStatus::Failed)
        });
    let state = if rollback_pending {
        "UNKNOWN"
    } else if stopping {
        "STOPPING"
    } else if running {
        "RUNNING"
    } else if meta.pool_stats.iter().any(|stat| {
        (stat.participating && stat.info.status == RebalStatus::None)
            || (!stat.participating && stat.info.status == RebalStatus::Started)
    }) {
        "UNKNOWN"
    } else if meta.pool_stats.iter().any(|stat| stat.info.status == RebalStatus::Failed) {
        "FAILED"
    } else if meta.pool_stats.iter().any(|stat| stat.info.status == RebalStatus::Stopped) {
        "STOPPED"
    } else if meta.stopped_at.is_some() || meta.pool_stats.iter().any(|stat| stat.info.status == RebalStatus::Completed) {
        "COMPLETED"
    } else {
        "UNKNOWN"
    };
    let mut result = json!({
        "name":"rebalance", "state":state, "pools":pools, "pendingTerminalReload":pending,
        "poolBinding": if current { "CURRENT" } else { "HISTORICAL" },
    });
    if let Some(name) = rebalance_operation_name(&meta.id) {
        result["operation"] = json!(name);
    }
    if let Some(record) = propagation {
        let mut summary = json!({
            "stopFailureCount":record.stop_failures.len(),
            "terminalReloadFailureCount":record.terminal_reload_failures.len(),
        });
        for (key, value) in [
            ("stopAttemptTime", record.stop_attempt_at),
            ("terminalReloadAttemptTime", record.terminal_reload_attempt_at),
        ] {
            if let Some(value) = value {
                summary[key] = json!(
                    value
                        .to_offset(UtcOffset::UTC)
                        .format(&Rfc3339)
                        .map_err(|_| s3_error!(ServiceUnavailable))?
                );
            }
        }
        result["stopPropagation"] = summary;
    }
    Ok(result)
}

fn pool_progress(pool: String, stat: &RebalanceStats, stopping: bool) -> Value {
    let state = match stat.info.status {
        _ if stat.info.stopping => "STOPPING",
        RebalStatus::Started | RebalStatus::Stopped if stopping && stat.participating => "STOPPING",
        RebalStatus::Started if stat.participating => "RUNNING",
        RebalStatus::None if !stat.participating => "NOT_PARTICIPATING",
        RebalStatus::None | RebalStatus::Started => "UNKNOWN",
        RebalStatus::Completed => "COMPLETED",
        RebalStatus::Stopped => "STOPPED",
        RebalStatus::Failed => "FAILED",
    };
    let mut row = json!({"pool":pool, "state":state});
    if stat.participating && stat.info.start_time.is_some() {
        row["movedObjects"] = json!(stat.num_objects.to_string());
        row["movedVersions"] = json!(stat.num_versions.to_string());
        row["movedBytes"] = json!(stat.bytes.to_string());
    }
    let reason = if let Some(record) = stat
        .info
        .last_error
        .as_deref()
        .and_then(decode_rebalance_stop_propagation_record)
    {
        if !record.stop_failures.is_empty() {
            Some("STOP_PROPAGATION_FAILED")
        } else if !record.terminal_reload_failures.is_empty() {
            Some("TERMINAL_RELOAD_FAILED")
        } else {
            None
        }
    } else if stat.cleanup_warnings.count > 0 {
        Some("REBALANCE_CLEANUP_WARNING")
    } else if stat
        .info
        .last_error
        .as_deref()
        .is_some_and(|message| message.starts_with("deferred transient rebalance entry failure:"))
    {
        Some("REBALANCE_ENTRY_DEFERRED")
    } else if stat.info.last_error.is_some() {
        Some("REBALANCE_ERROR")
    } else {
        None
    };
    if let Some(reason) = reason {
        row["lastError"] = json!({"field":"state", "reason":reason});
    }
    row
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::storage_api::rebalance::{RebalanceInfo, encode_rebalance_stop_propagation_record};
    use crate::pool_reload::PendingReloadCommit;
    use crate::storage_api::pool_reload::TopologyReloadMode;
    use rustfs_s3_types::S3ErrorCode;
    use time::OffsetDateTime;

    fn run(status: RebalStatus) -> RebalanceMeta {
        RebalanceMeta {
            id: "private-run-id".into(),
            pool_stats: vec![
                RebalanceStats {
                    participating: true,
                    info: RebalanceInfo {
                        start_time: Some(OffsetDateTime::UNIX_EPOCH),
                        status,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                RebalanceStats::default(),
            ],
            ..Default::default()
        }
    }

    fn names() -> [String; 2] {
        ["pools/first".into(), "pools/second".into()]
    }

    #[test]
    fn golden_v5_rebalance_status_stopping() {
        let mut meta = run(RebalStatus::Started);
        meta.id = "01946a10-7c00-7000-8000-000000000001".into();
        meta.stopped_at = Some(OffsetDateTime::parse("2026-01-15T12:05:00Z", &Rfc3339).unwrap());
        meta.pool_stats[0].bytes = 2_147_483_648;
        meta.pool_stats[0].info.stopping = true;
        meta.pool_stats[0].info.last_error = Some(encode_rebalance_stop_propagation_record(&RebalanceStopPropagationRecord {
            stop_attempt_at: meta.stopped_at,
            stop_failures: vec!["node-2:9000".into()],
            terminal_reload_attempt_at: None,
            terminal_reload_failures: Vec::new(),
        }));
        let pools = [1, 2].map(|id| format!("pools/{id:064x}"));
        let status = rebalance_view(Uuid::from_u128(1), &pools, &meta, true).expect("stopping rebalance");
        assert!(!status.to_string().contains("node-2"));
        super::super::assert_v5_golden("rebalance_status_stopping.json", &status);
    }

    #[test]
    fn maintenance_snapshot_redacts_unverified_owners_and_binds_the_durable_revision() {
        let deployment = Uuid::new_v4();
        let mut record = (
            PoolMaintenanceState {
                active: true,
                mode: Some(TopologyReloadMode::Expand),
                epoch: 9,
                entered_by: Some("private-credential".into()),
                reason: Some("private-reason".into()),
                config_file_path: Some("/private-config".into()),
                ..Default::default()
            },
            Uuid::new_v4(),
        );
        let inactive = maintenance_view(deployment, &names(), None);
        assert_eq!(inactive["active"], false);
        assert_eq!(inactive["pools"], json!([]));
        assert!(inactive.get("controlProtocol").is_none());
        let window = maintenance_view(deployment, &names(), Some(&record));
        assert_eq!(window["active"], true);
        assert_eq!(window["pools"], json!(names()));
        assert_eq!(window["mode"], "EXPAND");
        assert_eq!(window["pendingCommit"], false);
        assert_eq!(window["controlProtocol"], "V3");
        assert!(window.get("owner").is_none());
        assert!(!window.to_string().contains("private"));
        assert_ne!(window["etag"], inactive["etag"]);
        assert_ne!(window["etag"], maintenance_view(Uuid::new_v4(), &names(), Some(&record))["etag"]);
        record.1 = Uuid::new_v4();
        assert_ne!(window["etag"], maintenance_view(deployment, &names(), Some(&record))["etag"]);

        record.0.entered_by = Some("user***2345".into());
        record.0.window_id = Some(Uuid::new_v4());
        assert_eq!(maintenance_view(deployment, &names(), Some(&record))["controlProtocol"], "V5");
        record.0.pending_commit = Some(PendingReloadCommit {
            mode: record.0.mode.expect("active mode"),
            target_generation: 2,
            target_volumes: vec!["private-volume".into()],
            unacknowledged_peers: vec!["private-peer".into()],
            started_at: "2026-01-01T00:00:00Z".into(),
            persist_config: true,
            expected_topologies: vec![],
        });
        let pending = maintenance_view(deployment, &names(), Some(&record));
        assert_eq!(pending["owner"], "user***2345");
        assert_eq!(pending["pendingCommit"], true);
        assert_eq!(pending["controlProtocol"], "V3");
        assert!(!pending.to_string().contains("private"));
        assert!(pending.get("operation").is_none() && pending.get("planId").is_none());
    }

    #[test]
    fn operation_name_is_from_the_persisted_run_generation() {
        let mut meta = run(RebalStatus::Started);
        meta.id = Uuid::new_v4().to_string();
        let view = rebalance_view(Uuid::new_v4(), &names(), &meta, true).expect("current run");
        assert_eq!(view["operation"], format!("operations/rebalance-{}", meta.id));
    }

    #[test]
    fn current_run_reports_measured_zero_but_never_fills_missing_progress() {
        let mut meta = run(RebalStatus::Started);
        let deployment = Uuid::new_v4();
        let running = rebalance_view(deployment, &names(), &meta, true).expect("current run");
        assert_eq!(running["state"], "RUNNING");
        assert_eq!(running["poolBinding"], "CURRENT");
        assert_eq!(
            running["pools"][0],
            json!({"pool":"pools/first","state":"RUNNING","movedBytes":"0","movedObjects":"0","movedVersions":"0"})
        );
        assert_eq!(running["pools"][1], json!({"pool":"pools/second","state":"NOT_PARTICIPATING"}));
        assert!(running.get("operation").is_none());
        meta.pool_stats[0].info.start_time = None;
        meta.pool_stats[0].info.stopping = true;
        let stopping = rebalance_view(deployment, &names(), &meta, true).expect("draining");
        assert_eq!(stopping["state"], "STOPPING");
        assert_eq!(stopping["pools"][0]["state"], "STOPPING");
        assert_eq!(stopping["pendingTerminalReload"], true);
        assert!(stopping["pools"][0].get("movedBytes").is_none());
    }

    #[test]
    fn historical_or_unbound_runs_never_reuse_current_pool_names() {
        let deployment = Uuid::new_v4();
        let mut meta = run(RebalStatus::Failed);
        meta.pool_stats[0].info.last_error = Some("private-address/private-key".into());
        meta.pool_stats[0].bytes = u64::MAX;
        let old = rebalance_view(deployment, &names(), &meta, true).expect("historical");
        assert_eq!(old["state"], "FAILED");
        assert_eq!(old["poolBinding"], "HISTORICAL");
        assert_eq!(old["pools"][0]["movedBytes"], u64::MAX.to_string());
        assert_eq!(old["pools"][0]["lastError"]["reason"], "REBALANCE_ERROR");
        assert!(!old.to_string().contains("private"));
        assert!(!old.to_string().contains("pools/first"));
        assert_ne!(old["pools"][0]["pool"], old["pools"][1]["pool"]);
        let changed = rebalance_view(deployment, &names()[..1], &meta, true).expect("shrunken topology");
        assert_eq!(changed["pools"], old["pools"]);
        meta.pool_stats[0].info.status = RebalStatus::Started;
        let unbound = rebalance_view(deployment, &names(), &meta, false).expect("unconfirmed local run");
        assert_eq!(unbound["poolBinding"], "HISTORICAL");
        meta.id = "replacement".into();
        let next = rebalance_view(deployment, &names(), &meta, false).expect("replacement");
        assert_ne!(next["pools"][0]["pool"], old["pools"][0]["pool"]);
    }

    #[test]
    fn failed_start_pending_reload_does_not_invent_a_stop_request() {
        let mut meta = run(RebalStatus::Failed);
        meta.stopped_at = Some(OffsetDateTime::UNIX_EPOCH);
        meta.pool_stats[0].info.last_error = Some(encode_rebalance_stop_propagation_record(&RebalanceStopPropagationRecord {
            terminal_reload_attempt_at: meta.stopped_at,
            terminal_reload_failures: vec!["private-peer".into()],
            ..Default::default()
        }));
        let result = rebalance_view(Uuid::new_v4(), &names(), &meta, true).expect("pending rollback");
        assert_eq!(result["state"], "UNKNOWN");
        assert_eq!(result["pendingTerminalReload"], true);
        assert_eq!(result["pools"][0]["state"], "FAILED");
        assert_eq!(result["pools"][0]["lastError"]["reason"], "TERMINAL_RELOAD_FAILED");
        assert!(result["stopPropagation"].get("stopAttemptTime").is_none());
        assert!(!result.to_string().contains("private"));
    }

    #[test]
    fn stop_propagation_and_terminal_reload_require_separate_acknowledgements() {
        let deployment = Uuid::new_v4();
        let mut meta = run(RebalStatus::Stopped);
        meta.stopped_at = Some(OffsetDateTime::UNIX_EPOCH);
        for (failed_stop, attempted_reload, failed_reload, state, pending) in [
            (true, false, false, "STOPPING", true),
            (true, true, false, "STOPPING", false),
            (false, true, true, "STOPPING", true),
            (false, true, false, "STOPPED", false),
        ] {
            let record = RebalanceStopPropagationRecord {
                stop_attempt_at: meta.stopped_at,
                stop_failures: if failed_stop { vec!["private-stop".into()] } else { vec![] },
                terminal_reload_attempt_at: attempted_reload.then_some(OffsetDateTime::UNIX_EPOCH),
                terminal_reload_failures: if failed_reload {
                    vec!["private-reload".into()]
                } else {
                    vec![]
                },
            };
            meta.pool_stats[0].info.last_error = Some(encode_rebalance_stop_propagation_record(&record));
            let value = rebalance_view(deployment, &names(), &meta, true).expect("observed stop attempt");
            assert_eq!(value["state"], state);
            assert_eq!(value["pools"][0]["state"], state);
            assert_eq!(value["pendingTerminalReload"], pending);
            assert_eq!(value["stopPropagation"]["stopFailureCount"], record.stop_failures.len());
            assert_eq!(
                value["stopPropagation"]["terminalReloadFailureCount"],
                record.terminal_reload_failures.len()
            );
            assert!(!value.to_string().contains("private"));
        }
        meta.pool_stats[1].info.last_error = Some(encode_rebalance_stop_propagation_record(&RebalanceStopPropagationRecord {
            stop_failures: vec!["private".into()],
            ..Default::default()
        }));
        let error = rebalance_view(deployment, &names(), &meta, true).expect_err("conflicting stop records");
        assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
        assert!(!error.to_string().contains("private"));
    }
}
