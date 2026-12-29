// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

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
        let mut reload = tokio::spawn(with_config_object_write_lock(store.clone(), pool_coordinator_key(), |guard| async move {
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
