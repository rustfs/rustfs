// Copyright 2026 RustFS Team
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

//! A batch owns one immutable destination and one registration per disk.
//! Nothing here is shared across requests or registered after the first read.
use super::*;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::OnceCell;

// This bounds only a follower waiting for another slot. Never put the
// actual per-slot read under this timer or detach an initializer.
const SHARED_WAIT: Duration = Duration::from_millis(5);
type Observation = Result<Option<Arc<ZonalStateMachine>>, ()>;
type Revision = (u64, Option<String>);

#[derive(Default)]
struct Evidence {
    denied: bool,
    newest: Option<Arc<ZonalStateMachine>>,
}

struct Batch {
    store: Arc<ECStore>,
    key: Arc<str>,
    generation: u64,
    floor: Option<Revision>,
    observation: OnceCell<Observation>,
    evidence: parking_lot::Mutex<Evidence>,
}

async fn observe(cell: &OnceCell<Observation>, read: impl Future<Output = Observation>) -> Option<Arc<ZonalStateMachine>> {
    let mut pending = Some(read);
    let initializing = AtomicBool::new(false);
    let result = {
        let shared = cell.get_or_init(|| {
            initializing.store(true, Ordering::Relaxed);
            let first = pending.take();
            async move { first.ok_or(())?.await }
        });
        tokio::pin!(shared);
        match tokio::time::timeout(SHARED_WAIT, shared.as_mut()).await {
            Ok(outcome) => Some(outcome),
            Err(_) if initializing.load(Ordering::Relaxed) => Some(shared.await),
            Err(_) => None,
        }
    };
    match result {
        Some(Ok(snapshot)) => snapshot.clone(),
        // An initializer that failed spent its attempt. Waiters still own
        // their independent read on a timeout, cancellation or I/O failure.
        Some(Err(())) | None => pending?.await.ok().flatten(),
    }
}

fn covers(snapshot: &ZonalStateMachine, floor: &Revision) -> bool {
    snapshot.applied_index > floor.0
        || (snapshot.applied_index == floor.0 && (floor.1.is_none() || floor.1 == snapshot.checkpoint_etag))
}

fn valid_revision(local: &ZonalStateMachine, observed: &ZonalStateMachine) -> bool {
    let Some(etag) = observed.checkpoint_etag.as_deref().filter(|tag| !tag.is_empty()) else {
        return false;
    };
    transaction::confirm_revision(local, observed.applied_index, Some(etag), true).is_ok()
}

impl Batch {
    fn live(&self) -> bool {
        !self.store.is_retired() && self.store.topology_generation() == self.generation
    }

    async fn authoritative(&self) -> Observation {
        if !self.live() || self.evidence.lock().denied {
            return Ok(None);
        }
        let checkpoint = load_state(&self.store, None).await.map_err(|_| ())?;
        let mut evidence = self.evidence.lock();
        if let Checkpoint::Loaded(state, _) = checkpoint
            && !evidence.denied
            && self.live()
            && self.floor.as_ref().is_none_or(|floor| covers(&state, floor))
            && let Some(prepared) = prepared_segment(&state, &self.key)
            && evidence.newest.as_ref().is_none_or(|other| {
                (state.applied_index != other.applied_index || state.checkpoint_etag == other.checkpoint_etag)
                    && prepared_segment(other, &self.key) == Some(prepared)
            })
        {
            let state: Arc<ZonalStateMachine> = Arc::from(state);
            if evidence
                .newest
                .as_ref()
                .is_none_or(|other| state.applied_index > other.applied_index)
            {
                evidence.newest = Some(state.clone());
            }
            return Ok(Some(state));
        }
        // A slow independent read cannot overrule an observed absence,
        // changed reservation, fork or rollback. I/O errors above stay local.
        evidence.denied = true;
        Ok(None)
    }

    // Called under the pool read guard. A newer observation is compatible
    // only while the same Prepared descriptor and destination remain live.
    fn decide(
        &self,
        state: &ZonalStateMachine,
        local: Option<&ZonalStateMachine>,
        meta: &PoolMeta,
        expected_slot: Option<(usize, usize)>,
        permit: &mut DirectoryPublication,
    ) -> Option<Decision> {
        let mut evidence = self.evidence.lock();
        if evidence.denied || !self.live() {
            return None;
        }
        let prepared = prepared_segment(state, &self.key)?;
        let Some(slot) = remote_segment_slot(&self.store, &self.key, state, meta, prepared)
            .filter(|slot| expected_slot.is_none_or(|expected| *slot == expected))
        else {
            evidence.denied = true;
            return None;
        };
        let newest = evidence.newest.clone();
        let mut latest = state;
        for other in [newest.as_deref(), local].into_iter().flatten() {
            if other.applied_index <= state.applied_index {
                if !valid_revision(other, state) {
                    evidence.denied = true;
                    return None;
                }
            } else if prepared_segment(other, &self.key) != Some(prepared)
                || remote_segment_slot(&self.store, &self.key, other, meta, prepared) != Some(slot)
                || (other.applied_index == latest.applied_index && other.checkpoint_etag != latest.checkpoint_etag)
            {
                evidence.denied = true;
                return None;
            } else if other.applied_index > latest.applied_index {
                latest = other;
            }
        }
        if expected_slot.is_none() && latest.applied_index > state.applied_index {
            return Some(Decision::Refresh((latest.applied_index, latest.checkpoint_etag.clone()), slot));
        }
        // A final rejected generation must never acquire another registration.
        permit.confirm(slot).ok()?;
        Some(Decision::Confirmed)
    }
}

enum Decision {
    Confirmed,
    Refresh(Revision, (usize, usize)),
}

// Consuming this item is the only way to use the batch's observation.
// The permit itself remains alive in the RPC item until its disk completes.
pub(crate) struct SegmentBatchItem {
    batch: Arc<Batch>,
    permit: Option<DirectoryPublication>,
}

impl SegmentBatchItem {
    pub(crate) fn register(store: &Arc<ECStore>, key: &Arc<str>, count: usize) -> std::vec::IntoIter<Self> {
        let batch = Arc::new(Batch {
            store: store.clone(),
            key: key.clone(),
            generation: store.topology_generation(),
            floor: global_express_engine()
                .filter(|engine| engine.cluster_id == store.id)
                .map(|engine| {
                    let local = engine.state.read();
                    (local.applied_index, local.checkpoint_etag.clone())
                }),
            observation: OnceCell::new(),
            evidence: parking_lot::Mutex::new(Evidence::default()),
        });
        // Eager collection is essential: a lazy iterator could grant an
        // already read decision to a registration created after a removal.
        (0..count)
            .map(|_| Self {
                batch: batch.clone(),
                permit: DirectoryPublication::register(key).ok(),
            })
            .collect::<Vec<_>>()
            .into_iter()
    }

    pub(crate) fn confirm<'a>(
        self,
        store: &'a Arc<ECStore>,
        key: &'a str,
    ) -> futures::future::BoxFuture<'a, Option<DirectoryPublication>> {
        Box::pin(async move {
            let Self { batch, permit } = self;
            let permit = permit?;
            if !Arc::ptr_eq(&batch.store, store) || batch.key.as_ref() != key || !batch.live() {
                return None;
            }
            let state = observe(&batch.observation, batch.authoritative()).await?;
            batch.finish(permit, state, global_express_engine).await
        })
    }
}

impl Batch {
    async fn finish(
        &self,
        mut permit: DirectoryPublication,
        mut state: Arc<ZonalStateMachine>,
        local_engine: impl Fn() -> Option<Arc<ExpressEngine>>,
    ) -> Option<DirectoryPublication> {
        let mut expected_slot = None;
        loop {
            let meta = read_pool_meta(&self.store.pool_meta).await.ok()?;
            let decision = {
                let engine = local_engine().filter(|engine| engine.cluster_id == self.store.id);
                let local = engine.as_ref().map(|engine| engine.state.read());
                self.decide(&state, local.as_deref(), &meta, expected_slot, &mut permit)?
            };
            let Decision::Refresh(floor, slot) = decision else { return Some(permit) };
            drop(meta);
            // One ordinary, independent GET under the original registration.
            // No pool or engine guard crosses the network read. Unrelated
            // progress during this second GET need not force a third GET.
            let fresh = self.authoritative().await.ok()??;
            if !covers(&fresh, &floor) || prepared_segment(&state, &self.key)? != prepared_segment(&fresh, &self.key)? {
                return None;
            }
            expected_slot = Some(slot);
            state = fresh;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_s3express::state::{DirectoryDecision, DirectoryOperation};

    fn snapshot(index: u64, etag: &str) -> Arc<ZonalStateMachine> {
        Arc::new(ZonalStateMachine {
            applied_index: index,
            checkpoint_etag: Some(etag.into()),
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn directory_segment_batch_only_shares_a_successful_read_within_one_group() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = AtomicUsize::new(0);
        let read = || async {
            calls.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            Ok(Some(snapshot(5, "state")))
        };
        let cell = OnceCell::new();
        let (a, b) = tokio::join!(observe(&cell, read()), observe(&cell, read()));
        assert!(Arc::ptr_eq(&a.expect("item A"), &b.expect("item B")));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let failed = OnceCell::new();
        assert!(observe(&failed, async { Err(()) }).await.is_none());
        for _ in 0..2 {
            assert!(observe(&failed, read()).await.is_some());
        }
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        let absent = OnceCell::new();
        assert!(observe(&absent, async { Ok(None) }).await.is_none());
        assert!(observe(&absent, read()).await.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        let interrupted = OnceCell::new();
        {
            let mut pending = Box::pin(observe(&interrupted, std::future::pending()));
            assert!(futures::poll!(&mut pending).is_pending());
        }
        assert!(!interrupted.initialized());
        assert!(observe(&interrupted, read()).await.is_some());
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn directory_segment_batch_slow_initializer_does_not_block_independent_slots() {
        let cell = OnceCell::new();
        let (send, receive) = tokio::sync::oneshot::channel();
        let mut first = Box::pin(observe(&cell, async {
            receive.await.map_err(|_| ())?;
            Ok(Some(snapshot(7, "original")))
        }));
        assert!(futures::poll!(first.as_mut()).is_pending());
        let started = tokio::time::Instant::now();
        let (failed, independent) = tokio::time::timeout(SHARED_WAIT * 4, async {
            tokio::join!(
                observe(&cell, async { Err(()) }),
                observe(&cell, async { Ok(Some(snapshot(9, "private"))) })
            )
        })
        .await
        .expect("independent slots must not inherit the stalled read");
        assert!(started.elapsed() >= SHARED_WAIT);
        assert!(failed.is_none());
        assert_eq!(independent.expect("healthy fallback").applied_index, 9);
        assert!(!cell.initialized());
        assert!(futures::poll!(first.as_mut()).is_pending());
        send.send(()).expect("initializer is still active");
        assert_eq!(first.await.expect("original read").applied_index, 7);
        assert!(cell.initialized());
    }

    #[test]
    fn directory_segment_batch_rejects_forks_regression_and_missing_revision() {
        let local = snapshot(5, "current");
        assert!(valid_revision(&local, &snapshot(5, "current")));
        assert!(valid_revision(&local, &snapshot(6, "newer")));
        assert!(!valid_revision(&local, &snapshot(4, "older")));
        assert!(!valid_revision(&local, &snapshot(5, "fork")));
        assert!(!valid_revision(&local, &snapshot(6, "")));
    }

    #[test]
    #[serial_test::serial]
    fn directory_segment_batch_binds_each_permit_to_prepared_key_and_live_set() {
        temp_env::with_var(ENV_RUSTFS_ZONES, Some("use1-az4"), || {
            crate::app::gating_test_env::run_large_stack_test("express-peer-batch", || async {
                let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
                let mut state = ZonalStateMachine::default();
                let registry = {
                    let meta = store.pool_meta.read().await;
                    directory_pools_from_meta(&store, &state, &meta).expect("topology")
                };
                let pool = registry.index_to_uuid[&1];
                state.pool_identities = registry.pools;
                let bucket = Uuid::new_v4();
                let object = Uuid::new_v4();
                let id = Uuid::new_v4();
                let key: Arc<str> = internal_physical_key(bucket, object, 1, id).into();
                state
                    .apply(
                        1,
                        ZonalCommand::CreateDirectoryBucket {
                            bucket_name: "logs--use1-az4--x-s3".into(),
                            bucket_instance_id: bucket,
                            account_id: "account".into(),
                            region: "us-east-1".into(),
                            zone_id: "use1-az4".into(),
                            primary_pool_uuid: pool,
                            allowed_pool_uuids: vec![pool],
                            topology_epoch: 1,
                            tags: BTreeMap::new(),
                            now_unix: 100,
                        },
                    )
                    .expect("directory bucket");
                state.applied_index = 2;
                state.directory_operations.insert(
                    id,
                    DirectoryOperation {
                        decision: DirectoryDecision::Prepared,
                        affected_keys: vec![],
                        bucket_instance_id: bucket,
                        object_id: object,
                        content_gen: 0,
                        segments: vec![PhysicalSegmentRef {
                            segment_id: 1,
                            attempt_id: id,
                            pool_uuid: pool,
                            set_idx: 0,
                            physical_key: key.to_string(),
                            layout_gen: 2,
                            offset_in_object: 0,
                            plain_len: 1,
                            sha256_hex: "01".repeat(32),
                            encryption: None,
                            inline_bytes: None,
                        }],
                    },
                );
                let publish = |state: &ZonalStateMachine| {
                    let store = store.clone();
                    let bytes = serde_json::to_vec(state).expect("encode");
                    async move {
                        store.pools[1]
                            .put_object(
                                RUSTFS_META_BUCKET,
                                EXPRESS_STATE_META_KEY,
                                &mut PutObjReader::from_vec(bytes),
                                &ObjectOptions::default(),
                            )
                            .await
                            .expect("publish");
                    }
                };
                publish(&state).await;
                let mut expired = SegmentBatchItem::register(&store, &key, 2).next().expect("ticket");
                let stale = Arc::get_mut(&mut expired.batch).expect("exclusive test batch");
                stale.generation = stale.generation.wrapping_add(1);
                assert!(expired.confirm(&store, &key).await.is_none());
                let mut items = SegmentBatchItem::register(&store, &key, 3);
                let wrong = internal_physical_key(bucket, object, 1, Uuid::new_v4());
                assert!(items.next().expect("item").confirm(&store, &wrong).await.is_none());
                let mut first = items
                    .next()
                    .expect("first")
                    .confirm(&store, &key)
                    .await
                    .expect("first permit");
                assert!(first.confirm((0, 0)).is_err());
                drop(first);
                let mut second = items
                    .next()
                    .expect("second")
                    .confirm(&store, &key)
                    .await
                    .expect("second permit");
                assert!(second.confirm((1, 1)).is_err());
                second.confirm((1, 0)).expect("correct set");
                drop(second);

                // Stall after the shared checkpoint read but before slot
                // confirmation. Other keys advance while pool metadata is busy.
                let mut items = SegmentBatchItem::register(&store, &key, 2);
                let item = items.next().expect("ticket");
                let previous = item.batch.authoritative().await.expect("read").expect("prepared");
                let engine = Arc::new(ExpressEngine::in_memory(store.id, "region".into(), "account".into(), b"test"));
                *engine.state.write() = previous.as_ref().clone();
                state.applied_index += 1;
                publish(&state).await;
                let Checkpoint::Loaded(newer, _) = load_state(&store, None).await.expect("newer checkpoint") else {
                    panic!("expected loaded checkpoint");
                };
                let lock = store
                    .new_ns_lock(RUSTFS_META_BUCKET, EXPRESS_STATE_META_KEY)
                    .await
                    .expect("checkpoint lock");
                let block = lock.get_write_lock(Duration::from_secs(5)).await.expect("hold checkpoint");
                let metadata = store.pool_meta.write().await;
                let mut retry = Box::pin(
                    item.batch
                        .finish(item.permit.expect("registration"), previous, || Some(engine.clone())),
                );
                assert!(futures::poll!(retry.as_mut()).is_pending());
                *engine.state.write() = *newer;
                drop(metadata);
                assert!(tokio::time::timeout(Duration::from_millis(50), retry.as_mut()).await.is_err());
                let free = tokio::time::timeout(Duration::from_secs(1), store.pool_meta.write())
                    .await
                    .expect("no pool read guard across the independent GET");
                drop(free);
                // An unrelated update while the second read is pending must
                // not force another lookup or reject the original owner.
                {
                    let mut local = engine.state.write();
                    local.applied_index += 1;
                    local.checkpoint_etag = Some("unrelated".into());
                }
                drop(block);
                let mut granted = tokio::time::timeout(Duration::from_secs(5), retry)
                    .await
                    .expect("independent check completes")
                    .expect("same Prepared operation");
                granted.confirm((1, 0)).expect("same physical destination");
                drop(granted);

                // The second pre-registered member sees an explicit removal.
                // It cannot use the prior positive proof or retry past it.
                let other = items.next().expect("second ticket");
                let saved = other.batch.authoritative().await.expect("read").expect("prepared");
                engine.state.write().directory_operations.clear();
                assert!(
                    other
                        .batch
                        .finish(other.permit.expect("registration"), saved, || Some(engine.clone()))
                        .await
                        .is_none()
                );
                assert!(other.batch.authoritative().await.expect("batch veto").is_none());

                state.applied_index += 1;
                state.directory_operations.get_mut(&id).expect("registered").segments[0].set_idx = 1;
                publish(&state).await;
                for item in SegmentBatchItem::register(&store, &key, 2) {
                    assert!(item.confirm(&store, &key).await.is_none());
                }
                state.applied_index += 1;
                state.directory_operations.remove(&id);
                publish(&state).await;
                for item in SegmentBatchItem::register(&store, &key, 2) {
                    assert!(item.confirm(&store, &key).await.is_none());
                }
            });
        });
    }
}
