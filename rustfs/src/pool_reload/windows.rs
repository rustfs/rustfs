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
mod tests {
    use super::*;

    #[test]
    #[serial_test::serial]
    fn pool_window_rechecks_the_persisted_rebalance_even_when_the_local_runtime_is_cold() {
        use crate::storage_api::pool_reload::{RebalanceInfo, RebalanceStats, test_store_with_persisted_rebalance_meta};
        crate::app::gating_test_env::run_large_stack_test("pool-window-rebalance-cold", || async {
            let run = RebalanceMeta {
                id: Uuid::new_v4().to_string(),
                pool_stats: vec![RebalanceStats {
                    participating: true,
                    info: RebalanceInfo {
                        status: RebalStatus::Started,
                        start_time: Some(OffsetDateTime::now_utc()),
                        ..Default::default()
                    },
                    ..Default::default()
                }],
                ..Default::default()
            };
            let (_dirs, store) = test_store_with_persisted_rebalance_meta(run).await;
            *store.rebalance_meta.write().await = None;
            let state = PoolMaintenanceState {
                epoch: 1,
                active: true,
                mode: Some(TopologyReloadMode::Expand),
                config_locked: true,
                ..Default::default()
            };
            assert!(matches!(save(&store, &state, Some(0), None).await, Err(PoolReloadError::Conflict(_))));
            assert!(read_maintenance_snapshot(store).await.unwrap().is_none());
        });
    }

    #[test]
    #[serial_test::serial]
    fn rebalance_rechecks_the_durable_window_under_a_shared_lease() {
        crate::app::gating_test_env::run_large_stack_test("pool-window-rebalance-admission", || async {
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let guard = lock_maintenance_for_rebalance(store.clone()).await.unwrap();
            assert!(!guard.is_lock_lost());
            drop(guard);
            let state = PoolMaintenanceState {
                epoch: 1,
                active: true,
                mode: Some(TopologyReloadMode::Expand),
                config_locked: true,
                ..Default::default()
            };
            save(&store, &state, Some(0), None).await.unwrap();
            assert!(matches!(
                lock_maintenance_for_rebalance(store.clone()).await,
                Err(StorageError::PreconditionFailed)
            ));
            let closed = PoolMaintenanceState {
                epoch: 2,
                ..Default::default()
            };
            save(&store, &closed, Some(1), None).await.unwrap();
            let guard = lock_maintenance_for_rebalance(store).await.unwrap();
            assert!(!guard.is_lock_lost());
        });
    }

    #[test]
    #[serial_test::serial]
    fn decommission_window_coordinator_serializes_reload_before_the_maintenance_reader() {
        use crate::app::gating_test_env::{isolated_multi_pool_ecstore_with_context, run_large_stack_test};

        run_large_stack_test("pool-window-coordinator", || async {
            let (_dir, _paths, store, ctx) = isolated_multi_pool_ecstore_with_context().await;
            let manager = ctx.lock_manager().as_fast_lock_manager().expect("isolated namespace locks");
            let coordinator = coordinate_decommission_start(&store).await.expect("start preflight");
            let waiters = manager.current_lock_counts().1;
            let mut reload =
                tokio::spawn(with_config_object_write_lock(store.clone(), pool_coordinator_key(), |guard| async move {
                    !guard.is_lock_lost()
                }));
            timeout(Duration::from_secs(5), async {
                while manager.current_lock_counts().1 <= waiters {
                    assert!(!reload.is_finished(), "reload bypassed the preflight coordinator");
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("reload queued");
            // Admission must be able to read the maintenance object while the
            // other coordinator queues. Neither waiter holds a local start gate.
            let reader = lock_maintenance_for_decommission(store.clone(), true)
                .await
                .expect("maintenance reader");
            assert!(!coordinator.is_released());
            assert!(!reload.is_finished());
            drop(reader);
            drop(coordinator);
            assert!(
                timeout(Duration::from_secs(5), &mut reload)
                    .await
                    .expect("no lock cycle")
                    .expect("join reload")
                    .expect("reload grant")
            );
        });
    }

    #[test]
    #[serial_test::serial]
    fn pool_window_waits_for_decommission_and_rechecks_a_cold_nodes_durable_state() {
        use crate::app::gating_test_env::{isolated_multi_pool_ecstore_with_context, run_large_stack_test};
        run_large_stack_test("pool-window-decommission-writer", || async {
            let (_dir, _paths, store, ctx) = isolated_multi_pool_ecstore_with_context().await;
            let manager = ctx.lock_manager().as_fast_lock_manager().expect("isolated namespace locks");
            let before = store.pool_meta.read().await.clone();
            let lease = lock_maintenance_for_decommission(store.clone(), true)
                .await
                .expect("start lease");
            let waiters = manager.current_lock_counts().1;
            let writer = store.clone();
            let mut entering = tokio::spawn(async move {
                let state = PoolMaintenanceState {
                    epoch: 1,
                    active: true,
                    mode: Some(TopologyReloadMode::Expand),
                    config_locked: true,
                    ..Default::default()
                };
                save(&writer, &state, Some(0), None).await
            });
            timeout(Duration::from_secs(5), async {
                while manager.current_lock_counts().1 <= waiters {
                    assert!(!entering.is_finished(), "a writer bypassed the start lease");
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the maintenance writer must queue behind the shared lease");
            store
                .prepare_scanner_pause_backlog_retirement_for_test(0, 1024)
                .await
                .expect("publish active source");
            // Simulate a peer that has not received the pool metadata refresh.
            *store.pool_meta.write().await = before;
            assert!(!store.is_decommission_running().await);
            assert!(!lease.is_lock_lost());
            drop(lease);
            let result = timeout(Duration::from_secs(10), &mut entering)
                .await
                .expect("maintenance writer blocked")
                .expect("join writer");
            assert!(matches!(result, Err(PoolReloadError::Conflict(ref reason)) if reason.contains("decommission")));
            assert!(read_maintenance_snapshot(store).await.expect("window status").is_none());
        });
    }

    #[test]
    #[serial_test::serial]
    fn decommission_window_blocks_start_and_pending_cutover_blocks_control() {
        crate::app::gating_test_env::run_large_stack_test("pool-window-decommission-admission", || async {
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let state = PoolMaintenanceState {
                epoch: 1,
                active: true,
                mode: Some(TopologyReloadMode::Expand),
                config_locked: true,
                ..Default::default()
            };
            save(&store, &state, Some(0), None).await.expect("open expansion window");
            assert!(matches!(
                lock_maintenance_for_decommission(store.clone(), true).await,
                Err(StorageError::PreconditionFailed)
            ));
            drop(
                lock_maintenance_for_decommission(store.clone(), false)
                    .await
                    .expect("stop can still proceed"),
            );
            let pending = PoolMaintenanceState {
                epoch: 2,
                pending_commit: Some(PendingReloadCommit {
                    target_generation: 2,
                    target_volumes: vec!["new-pool".into()],
                    mode: TopologyReloadMode::Expand,
                    unacknowledged_peers: vec!["peer".into()],
                    started_at: "2026-12-10T00:00:00Z".into(),
                    persist_config: false,
                    expected_topologies: Vec::new(),
                }),
                ..state
            };
            save(&store, &pending, Some(1), None).await.expect("persist pending cutover");
            for starting in [true, false] {
                assert!(matches!(
                    lock_maintenance_for_decommission(store.clone(), starting).await,
                    Err(StorageError::PreconditionFailed)
                ));
            }
        });
    }

    fn request() -> WindowRequest {
        WindowRequest {
            caller: [1; 32],
            id: Uuid::new_v4(),
            digest: [2; 32],
        }
    }

    #[test]
    fn pool_window_history_preserves_native_shape_and_binds_replays_to_the_committed_generation() {
        let state = PoolMaintenanceState {
            active: true,
            epoch: 1,
            mode: Some(TopologyReloadMode::Expand),
            config_locked: true,
            entered_by: Some("safe***user".into()),
            ..Default::default()
        };
        let mut history = History::default();
        let old = serde_json::to_vec(&state).unwrap();
        assert_eq!(
            serde_json::to_vec(&Document {
                state: &state,
                history: &history
            })
            .unwrap(),
            old
        );
        let key = request();
        history.append(&state, key, vec!["pools/original".into()]).unwrap();
        let bytes = serde_json::to_vec(&Document {
            state: &state,
            history: &history,
        })
        .unwrap();
        let legacy = decode_maintenance_snapshot(&bytes).unwrap();
        assert_eq!(serde_json::to_vec(&legacy).unwrap(), old);
        let generation = Uuid::new_v4();
        let now = history.receipts[0].created;
        assert!(History::read(&bytes, generation, 2, now).is_err());
        let history = History::read(&bytes, generation, 1, now).unwrap();
        assert_eq!(history.find(key).unwrap().unwrap().generation, Some(generation));
        assert!(history.find(WindowRequest { caller: [3; 32], ..key }).unwrap().is_none());
        assert!(history.find(WindowRequest { digest: [3; 32], ..key }).is_err());
        let expired = History::read(&bytes, generation, 1, now + RETENTION_SECONDS).unwrap();
        assert!(expired.find(key).unwrap().is_none());
    }

    #[test]
    #[serial_test::serial]
    fn pool_window_competing_writers_cannot_replace_the_winner_or_reopen_it_after_native_exit() {
        crate::app::gating_test_env::run_large_stack_test("pool-window-race", || async {
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let state = PoolMaintenanceState {
                epoch: 1,
                active: true,
                mode: Some(TopologyReloadMode::Expand),
                config_locked: true,
                ..Default::default()
            };
            let condition = |request| WindowCondition {
                store: store.clone(),
                topology: store.topology_generation(),
                revision: None,
                request: Some(request),
                pools: vec!["pools/first".into()],
            };
            let first = request();
            let other = request();
            let (a, b) = tokio::join!(
                save(&store, &state, Some(0), Some(condition(first))),
                save(&store, &state, Some(0), Some(condition(other)))
            );
            assert_ne!(a.is_ok(), b.is_ok());
            let (key, loser, winner) = if a.is_ok() { (first, other, a) } else { (other, first, b) };
            let record = winner.unwrap().unwrap().record;
            assert_ne!(record.1, Uuid::nil());
            assert!(replay_window(store.clone(), loser).await.unwrap().is_none());
            let closed = PoolMaintenanceState {
                epoch: 2,
                ..Default::default()
            };
            let mut stale = condition(other);
            stale.revision = Some(Uuid::new_v4());
            assert!(save(&store, &closed, Some(1), Some(stale)).await.is_err());
            save(&store, &closed, Some(1), None).await.unwrap();
            assert!(save(&store, &state, Some(0), Some(condition(key))).await.is_err());
            let previous = replay_window(store.clone(), key).await.unwrap().unwrap();
            assert_eq!(previous.record.1, record.1);
            assert!(previous.record.0.active);
            assert!(!read_maintenance_snapshot(store).await.unwrap().unwrap().0.active);
        });
    }
}
