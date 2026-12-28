// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A maintenance change and its optional replay receipt share one object write.
//! Old records have no history. Peer messages and v3 status still contain only
//! the native state, never caller digests or replay data.

use super::*;
use crate::storage_api::pool_reload::{RebalStatus, RebalanceMeta, save_config_no_lock, with_config_object_write_lock};
use uuid::Uuid;

const RETENTION_SECONDS: i64 = 30 * 24 * 60 * 60;
const MAX_HISTORY_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WindowRequest {
    pub caller: [u8; 32],
    pub id: Uuid,
    pub digest: [u8; 32],
}

pub(crate) struct WindowCondition {
    pub store: Arc<ECStore>,
    pub topology: u64,
    pub revision: Option<Uuid>,
    pub request: Option<WindowRequest>,
    pub pools: Vec<String>,
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    request: WindowRequest,
    created: i64,
    epoch: u64,
    pools: Vec<String>,
    mode: Option<TopologyReloadMode>,
    owner: Option<String>,
    window_id: Option<Uuid>,
    generation: Option<Uuid>,
}

#[derive(Default, Deserialize, Serialize)]
struct History {
    #[serde(flatten)]
    reloads: operations::Journal,
    #[serde(default, skip_serializing_if = "Vec::is_empty", rename = "windowReceipts")]
    receipts: Vec<Receipt>,
}

#[derive(Serialize)]
struct Document<'a> {
    #[serde(flatten)]
    state: &'a PoolMaintenanceState,
    #[serde(flatten)]
    history: &'a History,
}

fn unavailable() -> PoolReloadError {
    PoolReloadError::Internal("maintenance record unavailable".into())
}

fn stale() -> PoolReloadError {
    PoolReloadError::Conflict("maintenance state changed".into())
}

impl History {
    fn read(data: &[u8], generation: Uuid, epoch: u64, now: i64) -> Result<Self, PoolReloadError> {
        let mut history: Self = serde_json::from_slice(data).map_err(|_| unavailable())?;
        history.receipts.retain(|r| now.saturating_sub(r.created) < RETENTION_SECONDS);
        for entry in &mut history.receipts {
            // The new data directory is chosen by the object store at commit.
            // Freeze it when superseding the record, before the next write.
            if entry.generation.is_none() {
                if entry.epoch != epoch {
                    return Err(unavailable());
                }
                entry.generation = Some(generation);
            }
        }
        Ok(history)
    }

    fn find(&self, request: WindowRequest) -> Result<Option<&Receipt>, PoolReloadError> {
        let result = self
            .receipts
            .iter()
            .find(|r| r.request.caller == request.caller && r.request.id == request.id);
        if result.is_some_and(|r| r.request.digest != request.digest) {
            return Err(PoolReloadError::Conflict("requestId already used".into()));
        }
        Ok(result)
    }

    fn append(
        &mut self,
        state: &PoolMaintenanceState,
        request: WindowRequest,
        pools: Vec<String>,
    ) -> Result<(), PoolReloadError> {
        if self.find(request)?.is_some() {
            return Err(stale());
        }
        self.receipts.push(Receipt {
            request,
            created: OffsetDateTime::now_utc().unix_timestamp(),
            epoch: state.epoch,
            pools,
            mode: state.mode,
            owner: state.entered_by.clone(),
            window_id: state.window_id,
            generation: None,
        });
        if serde_json::to_vec(&self.receipts).map_err(|_| unavailable())?.len() > MAX_HISTORY_BYTES {
            return Err(unavailable());
        }
        Ok(())
    }
}

pub(crate) struct WindowResult {
    pub record: (PoolMaintenanceState, Uuid),
    pub pools: Vec<String>,
}

pub(crate) async fn replay_window(store: Arc<ECStore>, request: WindowRequest) -> Result<Option<WindowResult>, PoolReloadError> {
    let Some((data, generation)) = read_window_data(store, false).await.map_err(|_| unavailable())? else {
        return Ok(None);
    };
    let state = decode_maintenance_snapshot(&data).map_err(|_| unavailable())?;
    let history = History::read(&data, generation, state.epoch, OffsetDateTime::now_utc().unix_timestamp())?;
    let Some(receipt) = history.find(request)? else { return Ok(None) };
    let state = PoolMaintenanceState {
        epoch: receipt.epoch,
        active: receipt.mode.is_some(),
        mode: receipt.mode,
        entered_by: receipt.owner.clone(),
        window_id: receipt.window_id,
        ..Default::default()
    };
    Ok(Some(WindowResult {
        record: (state, receipt.generation.ok_or_else(unavailable)?),
        pools: receipt.pools.clone(),
    }))
}

pub(super) async fn save(
    store: &Arc<ECStore>,
    state: &PoolMaintenanceState,
    expected_epoch: Option<u64>,
    condition: Option<WindowCondition>,
) -> Result<Option<WindowResult>, PoolReloadError> {
    save_inner(store, state, expected_epoch, condition, None).await
}

pub(super) async fn save_reload(
    store: &Arc<ECStore>,
    state: &PoolMaintenanceState,
    expected_epoch: Option<u64>,
    action: Option<operations::Event>,
) -> Result<(), PoolReloadError> {
    save_inner(store, state, expected_epoch, None, action).await.map(|_| ())
}

async fn save_inner(
    store: &Arc<ECStore>,
    state: &PoolMaintenanceState,
    expected_epoch: Option<u64>,
    condition: Option<WindowCondition>,
    action: Option<operations::Event>,
) -> Result<Option<WindowResult>, PoolReloadError> {
    if test_fault_enabled("fail_persist_maintenance") {
        return Err(PoolReloadError::Internal(
            "injected pool maintenance state persistence failure".to_string(),
        ));
    }
    let store = store.clone();
    let state = state.clone();
    with_config_object_write_lock(store.clone(), POOL_MAINTENANCE_CONFIG_FILE.into(), move |guard| async move {
        let current = read_window_data(store.clone(), true).await.map_err(|_| unavailable())?;
        let (epoch, revision, mut history, was_active, was_pending) = if let Some((bytes, generation)) = current {
            // A native abort can release an old window that lacks modern
            // projection fields. A v5 change requires a complete snapshot.
            let previous = if condition.is_some() {
                decode_maintenance_snapshot(&bytes).map_err(|_| unavailable())?
            } else {
                PoolMaintenanceState::from(
                    serde_json::from_slice::<PersistedMaintenanceRecord>(&bytes).map_err(|_| unavailable())?,
                )
            };
            let history = History::read(&bytes, generation, previous.epoch, OffsetDateTime::now_utc().unix_timestamp())?;
            (
                previous.epoch,
                Some(generation),
                history,
                previous.active,
                previous.pending_commit.is_some(),
            )
        } else {
            (0, None, History::default(), false, false)
        };
        if expected_epoch.is_some_and(|expected| expected != epoch) || state.epoch <= epoch {
            return Err(stale());
        }
        if state.active && !was_active {
            // A remote start can commit after enter_window's initial check.
            // Under the window writer, read rebalance.bin without refreshing
            // runtime state or acquiring start_gate in the reverse order.
            let current = RebalanceMeta::read_admin_snapshot(&store).await.map_err(|_| unavailable())?;
            if let Some(run) = current
                && (run.stop_requested
                    || run
                        .pool_stats
                        .iter()
                        .any(|pool| pool.info.stopping || pool.info.status == RebalStatus::Started)
                    || run
                        .stop_propagation_snapshot()
                        .map_err(|_| unavailable())?
                        .is_some_and(|p| p.has_failures() || p.terminal_reload_attempt_at.is_none()))
            {
                return Err(PoolReloadError::Conflict(
                    "rebalance is active or awaiting terminal acknowledgement".into(),
                ));
            }
        }
        // The peer that initiated a drain may not have refreshed this node.
        // Exclude a new window or cutover under the same window writer that
        // serializes with activation. Existing pending intents must still converge.
        if !store.single_pool() && ((state.active && !was_active) || (state.pending_commit.is_some() && !was_pending)) {
            let snapshot = store.admin_pool_meta_read_snapshot().await.map_err(|_| unavailable())?;
            if snapshot.pools.len() != store.pools.len()
                || snapshot
                    .pools
                    .iter()
                    .enumerate()
                    .any(|(idx, row)| row.id != idx || row.cmd_line != store.pools[idx].endpoints.cmd_line)
            {
                return Err(stale());
            }
            if snapshot.pools.iter().any(|row| {
                row.decommission
                    .as_ref()
                    .is_some_and(|info| info.has_decommission_state() && !info.complete && !info.failed && !info.canceled)
            }) {
                return Err(PoolReloadError::Conflict("decommission is active or queued".into()));
            }
        }
        if let Some(check) = &condition {
            if check.revision != revision || !Arc::ptr_eq(&store, &check.store) || check.topology != store.topology_generation() {
                return Err(stale());
            }
            if let Some(request) = check.request {
                history.append(&state, request, check.pools.clone())?;
            }
        }
        history
            .reloads
            .update(action, &state, revision, store.topology_generation())?;
        let payload = serde_json::to_vec(&Document {
            state: &state,
            history: &history,
        })
        .map_err(|_| unavailable())?;
        if payload.len() > MAX_MAINTENANCE_BYTES {
            return Err(unavailable());
        }
        save_config_no_lock(store.clone(), POOL_MAINTENANCE_CONFIG_FILE, payload, &guard)
            .await
            .map_err(|_| unavailable())?;
        let Some(check) = condition else { return Ok(None) };
        let (_, generation) = read_window_data(store, true)
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(unavailable)?;
        Ok(Some(WindowResult {
            record: (state, generation),
            pools: check.pools,
        }))
    })
    .await
    .map_err(|_| unavailable())?
}

#[cfg(test)]
mod tests;
