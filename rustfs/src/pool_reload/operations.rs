// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The operation receipt lives in the maintenance object. A fresh request is
//! admitted by the same write as the cutover intent. On convergence, clearing
//! the fence and completing the receipt also share a single durable revision.

use super::*;
use crate::storage_api::pool_reload::{WriteCommitGuard, with_config_object_write_lock};
use uuid::Uuid;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Recovery {
    pub plan_id: String,
    pub topology: String,
    pub maintenance_id: String,
}

pub(crate) struct Approval {
    pub request: WindowRequest,
    pub recovery: Recovery,
    pub fingerprint: [u8; 32],
    pub expires: i64,
    pub store: Arc<ECStore>,
    pub topology: u64,
    pub revision: Uuid,
    pub resume: bool,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReloadReceipt {
    pub request: WindowRequest,
    pub created: OffsetDateTime,
    pub updated: OffsetDateTime,
    pub pending: Option<Recovery>,
    pub target: Option<[u8; 32]>,
    pub failed: bool,
    pub layout: Vec<(usize, usize)>,
}

impl ReloadReceipt {
    pub(crate) fn live(&self, now: OffsetDateTime) -> bool {
        self.pending.is_some() || now - self.updated < time::Duration::days(30)
    }
}

fn conflict() -> PoolReloadError {
    PoolReloadError::Conflict("pool reload approval no longer matches".into())
}

fn corrupt() -> PoolReloadError {
    PoolReloadError::Internal("unavailable pool operation record".into())
}

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Journal {
    #[serde(default, rename = "reloadReceipts", skip_serializing_if = "Vec::is_empty")]
    rows: Vec<ReloadReceipt>,
}

fn target_digest(pending: Option<&PendingReloadCommit>) -> Result<Option<[u8; 32]>, StorageError> {
    let Some(pending) = pending else { return Ok(None) };
    let bytes = serde_json::to_vec(&(pending.mode, &pending.target_volumes, &pending.expected_topologies))
        .map_err(|_| StorageError::CorruptedFormat)?;
    Ok(Some(Sha256::digest(bytes).into()))
}

impl Journal {
    pub(super) fn validate(&self, pending: Option<&PendingReloadCommit>) -> Result<(), StorageError> {
        let mut seen = HashSet::new();
        let mut active = false;
        for row in &self.rows {
            let request = row.request;
            if request.id.is_nil()
                || !seen.insert((request.caller, request.id))
                || row.layout.is_empty()
                || row
                    .layout
                    .iter()
                    .any(|&(sets, width)| sets == 0 || width == 0 || sets.checked_mul(width).is_none())
                || row.pending.is_some() != row.target.is_some()
                || row.pending.is_some() && (active || row.failed || row.target != target_digest(pending)?)
            {
                return Err(StorageError::CorruptedFormat);
            }
            active |= row.pending.is_some();
        }
        Ok(())
    }

    pub(super) fn update(
        &mut self,
        event: Option<Event>,
        state: &PoolMaintenanceState,
        revision: Option<Uuid>,
        topology: u64,
    ) -> Result<(), PoolReloadError> {
        let now = OffsetDateTime::now_utc();
        self.rows.retain(|row| row.live(now));
        let pending = self.rows.iter_mut().find(|row| row.pending.is_some());
        match (pending, event) {
            (None, None) => return Ok(()),
            (
                None,
                Some(Event::Admit {
                    request,
                    recovery,
                    layout,
                    generation,
                    expected,
                    expires,
                }),
            ) => {
                if Some(expected) != revision
                    || generation != topology
                    || now.unix_timestamp() >= expires
                    || self
                        .rows
                        .iter()
                        .any(|row| row.request.id == request.id && row.request.caller == request.caller)
                {
                    return Err(conflict());
                }
                self.rows.push(ReloadReceipt {
                    request,
                    created: now,
                    updated: now,
                    pending: state.pending_commit.is_some().then_some(recovery),
                    target: target_digest(state.pending_commit.as_ref()).map_err(|_| corrupt())?,
                    failed: false,
                    layout,
                });
            }
            (Some(row), Some(Event::Advance(key))) if row.request == key => {
                row.updated = now;
                if state.pending_commit.is_none() {
                    row.pending = None;
                    row.target = None;
                    row.failed = state.active;
                }
            }
            // Native pending windows have no v5 receipt and still take the
            // normal v3 recovery path. Never adopt or clear someone else's.
            _ => return Err(conflict()),
        }
        self.validate(state.pending_commit.as_ref()).map_err(|_| corrupt())?;
        if serde_json::to_vec(self).map_err(|_| corrupt())?.len() > 1024 * 1024 {
            return Err(corrupt());
        }
        Ok(())
    }
}

pub(super) enum Event {
    Admit {
        request: WindowRequest,
        recovery: Recovery,
        layout: Vec<(usize, usize)>,
        generation: u64,
        expected: Uuid,
        expires: i64,
    },
    Advance(WindowRequest),
}

impl Approval {
    pub(super) fn admit(&self, endpoints: &EndpointServerPools) -> Event {
        Event::Admit {
            request: self.request,
            recovery: self.recovery.clone(),
            layout: endpoints
                .as_ref()
                .iter()
                .map(|pool| (pool.set_count, pool.drives_per_set))
                .collect(),
            generation: self.topology,
            expected: self.revision,
            expires: self.expires,
        }
    }
}

pub(crate) struct ReloadSnapshot {
    pub window: (PoolMaintenanceState, Uuid),
    pub receipts: Vec<ReloadReceipt>,
}

pub(crate) async fn read_reloads(store: Arc<ECStore>) -> Result<Option<ReloadSnapshot>, StorageError> {
    let Some((bytes, generation)) = read_window_data(store, false).await? else { return Ok(None) };
    let window = decode_maintenance_snapshot(&bytes)?;
    let journal: Journal = serde_json::from_slice(&bytes).map_err(|_| StorageError::CorruptedFormat)?;
    journal.validate(window.pending_commit.as_ref())?;
    Ok(Some(ReloadSnapshot {
        window: (window, generation),
        receipts: journal.rows,
    }))
}

/// A successful subset cannot prove that every live writer is fenced.
fn fence_confirmed<'a>(expected: impl Iterator<Item = String>, acks: impl Iterator<Item = (&'a str, bool)>) -> bool {
    let mut waiting: HashSet<_> = expected.collect();
    for (peer, ok) in acks {
        if !ok || peer.is_empty() || !waiting.remove(peer) {
            return false;
        }
    }
    waiting.is_empty()
}

pub(super) fn all_writers_fenced(endpoints: &EndpointServerPools, results: &[(String, Result<(), String>)]) -> bool {
    let expected = endpoints
        .as_ref()
        .iter()
        .flat_map(|pool| pool.endpoints.as_ref().iter())
        .filter(|endpoint| !endpoint.is_local)
        .map(|endpoint| endpoint.host_port());
    fence_confirmed(expected, results.iter().map(|(peer, result)| (peer.as_str(), result.is_ok())))
}

pub(super) struct Attempt {
    pub approval: Option<Approval>,
    pub lock: WriteCommitGuard,
}

impl Attempt {
    pub(super) fn check_lock(&self) -> Result<(), PoolReloadError> {
        if self.lock.is_lock_lost() {
            return Err(conflict());
        }
        Ok(())
    }
    pub(super) async fn verify(&self, store: &Arc<ECStore>, state: &PoolMaintenanceState) -> Result<(), PoolReloadError> {
        self.check_lock()?;
        if self.approval.is_none() && state.pending_commit.is_none() {
            return Ok(());
        }
        let row = read_reloads(store.clone())
            .await
            .map_err(|_| corrupt())?
            .ok_or_else(conflict)?;
        let pending = row.receipts.iter().find(|receipt| receipt.pending.is_some());
        let Some(expected) = &self.approval else {
            return if pending.is_none() { Ok(()) } else { Err(conflict()) };
        };
        if !Arc::ptr_eq(&expected.store, store)
            || expected.topology != store.topology_generation()
            || expected.revision != row.window.1
            || state.epoch != row.window.0.epoch
            || state.mode != row.window.0.mode
            || !row.window.0.active
            || !state.active
            || expected.resume != state.pending_commit.is_some()
        {
            return Err(conflict());
        }
        if expected.resume {
            if !pending.is_some_and(|receipt| receipt.request == expected.request)
                || state.pending_commit != row.window.0.pending_commit
            {
                return Err(conflict());
            }
        } else if expected.expires <= OffsetDateTime::now_utc().unix_timestamp() {
            return Err(conflict());
        }
        Ok(())
    }
}

pub(crate) async fn apply_reload(
    slot: Option<&Arc<ServerContextSlot>>,
    actor: String,
    approval: Approval,
    volumes: Option<Vec<String>>,
) -> Result<(), PoolReloadError> {
    let runtime = resolve_runtime(slot)?;
    let request = PoolReloadRequest {
        volumes,
        require_maintenance: Some(true),
        ..Default::default()
    };
    orchestrate(runtime, request, actor, Some(approval)).await.map(|_| ())
}

pub(super) async fn orchestrate(
    runtime: Arc<PoolReloadRuntime>,
    request: PoolReloadRequest,
    actor: String,
    approval: Option<Approval>,
) -> Result<PoolHotReloadResponse, PoolReloadError> {
    // Unlike the per-node orchestration flag, this guard excludes another
    // coordinator during startup-file preparation. Do not hold the maintenance
    // object's own lock across peer RPCs or the topology swap.
    let store = resolve_store(&runtime)?;
    let key = format!("{POOL_MAINTENANCE_CONFIG_FILE}:reload");
    with_config_object_write_lock(store, key, move |lock| async move {
        let attempt = Attempt { approval, lock };
        execute_locked_reload(&runtime, request, &actor, &attempt).await
    })
    .await
    .map_err(|_| corrupt())?
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> WindowRequest {
        WindowRequest {
            caller: [1; 32],
            id: Uuid::new_v4(),
            digest: [2; 32],
        }
    }
    fn admission(request: WindowRequest, expected: Uuid, expires: i64) -> Event {
        Event::Admit {
            request,
            expected,
            expires,
            recovery: Recovery {
                plan_id: "sealed".into(),
                topology: "observed".into(),
                maintenance_id: "window".into(),
            },
            layout: vec![(2, 4)],
            generation: 7,
        }
    }
    fn intent() -> PoolMaintenanceState {
        PoolMaintenanceState {
            epoch: 2,
            active: true,
            config_locked: true,
            mode: Some(TopologyReloadMode::Expand),
            pending_commit: Some(PendingReloadCommit {
                target_generation: 8,
                target_volumes: vec!["/data/d{1...8}".into()],
                persist_config: false,
                mode: TopologyReloadMode::Expand,
                unacknowledged_peers: vec!["node2".into()],
                started_at: now_rfc3339(),
                expected_topologies: Vec::new(),
            }),
            ..Default::default()
        }
    }

    #[test]
    fn pool_reload_requires_fence_confirmation_from_every_current_remote_writer() {
        let expected = || ["a", "a", "b", "b"].into_iter().map(str::to_string);
        assert!(fence_confirmed(expected(), [("b", true), ("a", true)].into_iter()));
        assert!(!fence_confirmed(expected(), [("a", true)].into_iter()));
        assert!(!fence_confirmed(expected(), [("a", true), ("a", true)].into_iter()));
        assert!(!fence_confirmed(expected(), [("a", true), ("b", false)].into_iter()));
        assert!(!fence_confirmed(expected(), [("c", true), ("b", true)].into_iter()));
        assert!(fence_confirmed(std::iter::empty(), std::iter::empty()));
    }

    #[test]
    fn pool_reload_journal_does_not_admit_expired_or_changed_conditions() {
        let mut journal = Journal::default();
        let id = request();
        let revision = Uuid::new_v4();
        let now = OffsetDateTime::now_utc().unix_timestamp();
        let state = intent();
        for (observed, generation, expiry) in [
            (None, 7, now + 900),
            (Some(Uuid::new_v4()), 7, now + 900),
            (Some(revision), 8, now + 900),
            (Some(revision), 7, now),
        ] {
            assert!(
                journal
                    .update(Some(admission(id, revision, expiry)), &state, observed, generation)
                    .is_err()
            );
            assert!(journal.rows.is_empty());
        }
    }

    #[test]
    fn pool_reload_journal_resumes_only_the_admitted_target_and_request() {
        let mut journal = Journal::default();
        let key = request();
        let revision = Uuid::new_v4();
        let now = OffsetDateTime::now_utc();
        let pending = intent();
        journal
            .update(Some(admission(key, revision, now.unix_timestamp() + 900)), &pending, Some(revision), 7)
            .unwrap();
        let bytes = serde_json::to_vec(&journal).unwrap();
        let mut cold: Journal = serde_json::from_slice(&bytes).unwrap();
        let mut changed = pending.pending_commit.clone().unwrap();
        changed.target_volumes[0].push_str("-replaced");
        assert!(cold.validate(Some(&changed)).is_err());
        assert!(cold.validate(None).is_err());
        assert!(cold.rows[0].live(now + time::Duration::days(60)));
        let released = PoolMaintenanceState::default();
        for event in [
            None,
            Some(Event::Advance(request())),
            Some(Event::Advance(WindowRequest { caller: [9; 32], ..key })),
            Some(Event::Advance(WindowRequest { digest: [3; 32], ..key })),
        ] {
            assert!(cold.update(event, &released, Some(revision), 8).is_err());
        }
        cold.update(Some(Event::Advance(key)), &pending, None, 8).unwrap();
        cold.update(Some(Event::Advance(key)), &released, None, 8).unwrap();
        assert!(cold.rows[0].pending.is_none());
        assert!(!cold.rows[0].failed);
        assert!(!cold.rows[0].live(cold.rows[0].updated + time::Duration::days(30)));
        assert!(!serde_json::to_string(&cold).unwrap().contains("sealed"));
        assert!(
            cold.update(Some(admission(key, revision, now.unix_timestamp() + 900)), &pending, Some(revision), 7)
                .is_err()
        );
        let mut aborted = pending;
        aborted.pending_commit = None;
        journal.update(Some(Event::Advance(key)), &aborted, None, 7).unwrap();
        assert!(journal.rows[0].failed && journal.rows[0].pending.is_none());
    }

    #[test]
    #[serial_test::serial]
    fn pool_reload_receipt_and_window_share_one_committed_revision() {
        crate::app::gating_test_env::run_large_stack_test("pool-reload-receipt", || async {
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let mut entered = intent();
            entered.epoch = 1;
            entered.pending_commit = None;
            windows::save(&store, &entered, Some(0), None).await.unwrap();
            let before = read_reloads(store.clone()).await.unwrap().unwrap();
            let key = request();
            let mut event = admission(key, before.window.1, OffsetDateTime::now_utc().unix_timestamp() + 900);
            if let Event::Admit { generation, .. } = &mut event {
                *generation = store.topology_generation();
            }
            windows::save_reload(&store, &intent(), Some(1), Some(event)).await.unwrap();
            let persisted = read_reloads(store.clone()).await.unwrap().unwrap();
            assert!(persisted.window.0.pending_commit.is_some());
            assert_eq!(persisted.receipts.len(), 1);
            assert!(persisted.receipts[0].pending.is_some());
            let final_state = PoolMaintenanceState {
                epoch: 3,
                ..Default::default()
            };
            assert!(windows::save(&store, &final_state, Some(2), None).await.is_err());
            windows::save_reload(&store, &final_state, Some(2), Some(Event::Advance(key)))
                .await
                .unwrap();
            let done = read_reloads(store).await.unwrap().unwrap();
            assert!(!done.window.0.active);
            assert!(done.receipts[0].request == key);
            assert!(done.receipts[0].pending.is_none());
            assert!(!done.receipts[0].failed);
        });
    }
}
