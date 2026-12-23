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

//! Keeps replication that must queue for an upload slot off the shared workers.
//!
//! Replication workers serve every target of the node. An operation whose
//! endpoints have no upload slot to spare is parked in a lane and run later by
//! a task of that lane, so a saturated endpoint delays only its own objects.
//! Lanes are keyed by the operation's whole set of capped endpoints: an object
//! bound for a fast and a slow peer queues apart from objects bound only for
//! the fast one.

use super::replication_logging::{LOG_COMPONENT_ECSTORE, LOG_SUBSYSTEM_REPLICATION};
use crate::bucket::endpoint_upload_slots::{EndpointUploadSlots, UploadClaims};
use futures::future::BoxFuture;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracing::error;

const EVENT_REPLICATION_UPLOAD_LANE_TASK_FAILED: &str = "replication_upload_lane_task_failed";

/// Keys a lane runs beyond the slots of its tightest endpoint, so that uploads
/// always wait there to take over a slot that becomes free.
const LANE_SPARE: usize = 32;

/// Operations one lane holds. Past this the worker waits for room, which fills
/// its queue and sends further work to the MRF journal like any other backlog.
const LANE_CAPACITY: usize = 100_000;

/// Bucket and object name.
pub(super) type ObjectKey = (String, String);

/// The capped endpoints an operation uploads to, sorted.
pub(super) type LaneId = Arc<[String]>;

pub(super) enum Admission {
    /// Run now, with a share of every endpoint's limit.
    Run(UploadClaims),
    /// One of these endpoints, sorted by name, has no slot to spare.
    Park(Vec<Arc<EndpointUploadSlots>>),
}

pub(super) trait LaneOperation: Send + 'static {
    fn key(&self) -> ObjectKey;
    fn admission(&self) -> BoxFuture<'_, Admission>;
}

type Runner<T> = Box<dyn Fn(T) -> BoxFuture<'static, ()> + Send + Sync>;

struct Parked<T> {
    operation: T,
    _room: OwnedSemaphorePermit,
}

struct KeyQueue<T> {
    lane: LaneId,
    parked: VecDeque<Parked<T>>,
}

struct Lane {
    endpoints: Vec<Arc<EndpointUploadSlots>>,
    ready: VecDeque<ObjectKey>,
    running: usize,
    room: Arc<Semaphore>,
}

impl Lane {
    fn is_idle(&self) -> bool {
        self.running == 0 && self.ready.is_empty()
    }

    fn concurrency(&self) -> usize {
        let limit = self.endpoints.iter().map(|slots| slots.limit()).min();
        limit.unwrap_or_default().saturating_add(LANE_SPARE)
    }
}

struct State<T> {
    /// Keys with a parked or lane-run operation.
    keys: HashMap<ObjectKey, KeyQueue<T>>,
    /// Lanes with a ready or running key. A lane goes with its last key, or it
    /// would keep the slots of endpoints that no target uses any more.
    lanes: HashMap<LaneId, Lane>,
}

pub(super) struct UploadLanes<T> {
    state: Mutex<State<T>>,
    capacity: usize,
    run: Runner<T>,
}

impl<T: LaneOperation> UploadLanes<T> {
    /// `run` performs a parked operation, waiting for its upload slots.
    pub(super) fn new(run: impl Fn(T) -> BoxFuture<'static, ()> + Send + Sync + 'static) -> Arc<Self> {
        Self::with_capacity(LANE_CAPACITY, run)
    }

    fn with_capacity(capacity: usize, run: impl Fn(T) -> BoxFuture<'static, ()> + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                keys: HashMap::new(),
                lanes: HashMap::new(),
            }),
            capacity,
            run: Box::new(run),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Return `operation` with its claims when the caller should run it now, or
    /// take it over and return `None`.
    ///
    /// An operation on a key that already has one parked or running in a lane is
    /// parked behind it, whatever it needs: one worker used to run them in that
    /// order. Waits only while the lane is full.
    pub(super) async fn submit(self: &Arc<Self>, operation: T) -> Option<(T, UploadClaims)> {
        let key = operation.key();
        loop {
            let occupied = {
                let state = self.lock();
                state.keys.get(&key).and_then(|queue| {
                    let lane = state.lanes.get(&queue.lane)?;
                    Some(Arc::clone(&lane.room))
                })
            };
            // The lane that the key opens, unless it is queued already.
            let (room, opens) = match occupied {
                Some(room) => (room, None),
                None => match operation.admission().await {
                    Admission::Run(claims) => return Some((operation, claims)),
                    Admission::Park(endpoints) => {
                        let lane_id: LaneId = endpoints.iter().map(|slots| slots.endpoint().to_string()).collect();
                        (self.room(&lane_id), Some((lane_id, endpoints)))
                    }
                },
            };
            // Acquiring fails only on a closed semaphore, and these are never closed.
            let Ok(room) = room.acquire_owned().await else {
                return Some((operation, UploadClaims::default()));
            };

            let mut state = self.lock();
            if let Some(queue) = state.keys.get_mut(&key) {
                queue.parked.push_back(Parked { operation, _room: room });
                return None;
            }
            let Some((lane_id, endpoints)) = opens else {
                // The key finished while this waited for room; it may run now.
                continue;
            };
            let lane = state.lanes.entry(Arc::clone(&lane_id)).or_insert_with(|| Lane {
                endpoints: Vec::new(),
                ready: VecDeque::new(),
                running: 0,
                // A lane that was retired meanwhile keeps the room others wait for.
                room: Arc::clone(room.semaphore()),
            });
            // An endpoint gets new slots after its last target was removed.
            lane.endpoints = endpoints;
            lane.ready.push_back(key.clone());
            state.keys.insert(
                key,
                KeyQueue {
                    lane: Arc::clone(&lane_id),
                    parked: VecDeque::from([Parked { operation, _room: room }]),
                },
            );
            self.start_ready(&mut state, &lane_id);
            return None;
        }
    }

    /// Room for parked operations in the lane, which may not exist yet. Those
    /// that open a lane at the same moment bring rooms of their own, so it can
    /// hold a few operations more, at most one per worker.
    fn room(&self, lane_id: &LaneId) -> Arc<Semaphore> {
        let state = self.lock();
        let room = state.lanes.get(lane_id).map(|lane| Arc::clone(&lane.room));
        room.unwrap_or_else(|| Arc::new(Semaphore::new(self.capacity)))
    }

    fn start_ready(self: &Arc<Self>, state: &mut State<T>, lane_id: &LaneId) {
        let Some(lane) = state.lanes.get_mut(lane_id) else {
            return;
        };
        while lane.running < lane.concurrency()
            && let Some(key) = lane.ready.pop_front()
        {
            lane.running += 1;
            tokio::spawn(Arc::clone(self).run_key(key, Arc::clone(lane_id)));
        }
    }

    async fn run_key(self: Arc<Self>, key: ObjectKey, lane_id: LaneId) {
        while let Some(Parked { operation, _room: room }) = self.next_operation(&key, &lane_id) {
            drop(room);
            // A task of its own, so that a panic costs the operation and not the
            // key's place in the lane.
            if let Err(err) = tokio::spawn((self.run)(operation)).await {
                error!(
                    event = EVENT_REPLICATION_UPLOAD_LANE_TASK_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    bucket = %key.0,
                    object = %key.1,
                    error = %err,
                    "Parked replication operation did not finish"
                );
            }
        }
    }

    /// The key's next operation. When it has none, the key is released and the
    /// lane moves on, or is retired after its last key.
    fn next_operation(self: &Arc<Self>, key: &ObjectKey, lane_id: &LaneId) -> Option<Parked<T>> {
        let mut state = self.lock();
        if let Some(parked) = state.keys.get_mut(key).and_then(|queue| queue.parked.pop_front()) {
            return Some(parked);
        }
        state.keys.remove(key);
        if let Some(lane) = state.lanes.get_mut(lane_id) {
            lane.running -= 1;
        }
        self.start_ready(&mut state, lane_id);
        if state.lanes.get(lane_id).is_some_and(Lane::is_idle) {
            state.lanes.remove(lane_id);
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::mpsc;

    const WAIT: Duration = Duration::from_secs(60);
    /// Keys that a lane to an endpoint with one slot runs at once.
    const ONE_SLOT_CONCURRENCY: usize = LANE_SPARE + 1;

    /// Uploads to `endpoints`, or needs no slot when there are none.
    struct Operation {
        name: &'static str,
        object: String,
        endpoints: Vec<Arc<EndpointUploadSlots>>,
    }

    impl LaneOperation for Operation {
        fn key(&self) -> ObjectKey {
            ("bucket".to_string(), self.object.clone())
        }

        fn admission(&self) -> BoxFuture<'_, Admission> {
            Box::pin(async move {
                match UploadClaims::try_new(&self.endpoints) {
                    Some(claims) => Admission::Run(claims),
                    None => Admission::Park(self.endpoints.clone()),
                }
            })
        }
    }

    fn operation(name: &'static str, object: &str, endpoints: &[&Arc<EndpointUploadSlots>]) -> Operation {
        Operation {
            name,
            object: object.to_string(),
            endpoints: endpoints.iter().map(|slots| Arc::clone(slots)).collect(),
        }
    }

    fn endpoint(name: &str, limit: usize) -> Arc<EndpointUploadSlots> {
        let slots = EndpointUploadSlots::new(name.to_string(), 500);
        slots.set_limit(limit);
        Arc::new(slots)
    }

    /// Lanes whose operations take their slots and then report their name.
    fn reporting_lanes(capacity: usize) -> (Arc<UploadLanes<Operation>>, mpsc::UnboundedReceiver<&'static str>) {
        let (finished, reports) = mpsc::unbounded_channel();
        let lanes = UploadLanes::with_capacity(capacity, move |operation: Operation| {
            let finished = finished.clone();
            Box::pin(async move {
                let mut held = Vec::new();
                for slots in &operation.endpoints {
                    held.push(slots.acquire().await);
                }
                assert_ne!(operation.name, "panics", "requested by the test");
                let _ = finished.send(operation.name);
            })
        });
        (lanes, reports)
    }

    async fn next(reports: &mut mpsc::UnboundedReceiver<&'static str>) -> &'static str {
        tokio::time::timeout(WAIT, reports.recv())
            .await
            .expect("an operation should finish")
            .expect("lanes are alive")
    }

    #[tokio::test(start_paused = true)]
    async fn a_saturated_endpoint_parks_its_operations_and_no_others() {
        let (lanes, mut reports) = reporting_lanes(LANE_CAPACITY);
        let (slow, fast) = (endpoint("slow", 1), endpoint("fast", 1));
        let slot = slow.acquire().await.expect("the only slow slot");
        let running = slow.try_claim().expect("the upload holding it");

        assert!(lanes.submit(operation("to-slow", "a", &[&slow])).await.is_none());
        assert!(lanes.submit(operation("to-both", "b", &[&fast, &slow])).await.is_none());
        let (_, claims) = lanes
            .submit(operation("to-fast", "c", &[&fast]))
            .await
            .expect("the other endpoint has a slot, so the worker runs it");
        assert!(claims.share(Some(&fast)).is_some());
        assert!(
            lanes.submit(operation("no-upload", "d", &[])).await.is_some(),
            "an operation that uploads nothing needs no slot"
        );
        assert!(reports.try_recv().is_err(), "parked operations wait for the slow slot");

        drop((slot, running));
        let mut finished = [next(&mut reports).await, next(&mut reports).await];
        finished.sort_unstable();
        assert_eq!(finished, ["to-both", "to-slow"]);
    }

    #[tokio::test(start_paused = true)]
    async fn operations_on_one_key_keep_their_order_behind_a_parked_one() {
        let (lanes, mut reports) = reporting_lanes(LANE_CAPACITY);
        let slow = endpoint("slow", 1);
        let slot = slow.acquire().await.expect("the only slot");
        let running = slow.try_claim().expect("the upload holding it");

        assert!(lanes.submit(operation("put", "key", &[&slow])).await.is_none());
        assert!(
            lanes.submit(operation("delete", "key", &[])).await.is_none(),
            "a delete must not overtake the parked put of its key"
        );
        assert!(lanes.submit(operation("put again", "key", &[&slow])).await.is_none());
        tokio::task::yield_now().await;
        assert!(
            lanes.submit(operation("last delete", "key", &[])).await.is_none(),
            "nor once the put has left the queue and waits for its slot"
        );

        drop((slot, running));
        for expected in ["put", "delete", "put again", "last delete"] {
            assert_eq!(next(&mut reports).await, expected);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            lanes.submit(operation("later", "key", &[&slow])).await.is_some(),
            "a drained key no longer holds operations back"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_lane_holds_the_worker_until_it_has_room() {
        let (lanes, mut reports) = reporting_lanes(1);
        let slow = endpoint("slow", 1);
        let _running = slow.try_claim().expect("claims the cap");
        let slot = slow.acquire().await.expect("the only slot");

        // Fill the lane's tasks, which leaves its one place for a parked operation.
        for index in 0..ONE_SLOT_CONCURRENCY {
            let submit = lanes.submit(operation("running", &format!("running-{index}"), &[&slow]));
            assert!(tokio::time::timeout(WAIT, submit).await.expect("the lane has room").is_none());
        }
        assert!(lanes.submit(operation("parked", "parked", &[&slow])).await.is_none());

        let blocked = lanes.submit(operation("blocked", "blocked", &[&slow]));
        tokio::pin!(blocked);
        assert!(
            tokio::time::timeout(WAIT, &mut blocked).await.is_err(),
            "the lane is full, so the worker keeps the operation"
        );
        drop(slot);
        assert!(
            tokio::time::timeout(WAIT, blocked).await.expect("the lane drains").is_none(),
            "the operation is parked once there is room"
        );
        let mut finished = Vec::new();
        for _ in 0..ONE_SLOT_CONCURRENCY + 2 {
            finished.push(next(&mut reports).await);
        }
        assert!(finished.contains(&"parked") && finished.contains(&"blocked"));
    }

    /// Targets come and go; what they leave behind must not add up.
    #[tokio::test(start_paused = true)]
    async fn a_drained_lane_is_retired_and_frees_its_endpoints() {
        let (lanes, mut reports) = reporting_lanes(LANE_CAPACITY);
        for round in 0..3 {
            let (removed, kept) = (endpoint(&format!("removed-{round}"), 1), endpoint("kept", 1));
            let running = removed.try_claim().expect("claims the cap");
            assert!(lanes.submit(operation("first", "a", &[&removed])).await.is_none());
            assert!(lanes.submit(operation("second", "a", &[&removed])).await.is_none());
            assert!(lanes.submit(operation("both", "b", &[&kept, &removed])).await.is_none());
            for _ in 0..3 {
                next(&mut reports).await;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;

            assert_eq!(lanes.lock().lanes.len(), 0, "no operation is left");
            let endpoint = Arc::downgrade(&removed);
            drop((running, removed));
            assert!(endpoint.upgrade().is_none(), "the target's slots go with its last client");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_operation_that_waited_for_room_opens_a_retired_lane_again() {
        let (lanes, mut reports) = reporting_lanes(1);
        let slow = endpoint("slow", 1);
        let running = slow.try_claim().expect("claims the cap");
        let slot = slow.acquire().await.expect("the only slot");
        for index in 0..ONE_SLOT_CONCURRENCY {
            let submit = lanes.submit(operation("running", &format!("running-{index}"), &[&slow]));
            assert!(tokio::time::timeout(WAIT, submit).await.expect("the lane has room").is_none());
        }
        assert!(lanes.submit(operation("parked", "parked", &[&slow])).await.is_none());

        let given_up = lanes.submit(operation("given up", "given up", &[&slow]));
        assert!(tokio::time::timeout(WAIT, given_up).await.is_err(), "the lane is full");
        // This one gets room as the lane drains, but goes on only later.
        let late = lanes.submit(operation("late", "late", &[&slow]));
        tokio::pin!(late);
        assert!(tokio::time::timeout(WAIT, &mut late).await.is_err(), "the lane is full");
        drop(slot);
        for _ in 0..ONE_SLOT_CONCURRENCY + 1 {
            assert_ne!(next(&mut reports).await, "late");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(lanes.lock().lanes.len(), 0, "a waiting operation does not keep the lane");

        assert!(late.await.is_none(), "it opens the lane again");
        assert_eq!(next(&mut reports).await, "late");
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(lanes.lock().lanes.len(), 0);
        let endpoint = Arc::downgrade(&slow);
        drop((running, slow));
        assert!(endpoint.upgrade().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_lane_keeps_the_slots_of_its_tightest_endpoint_busy() {
        for (limits, raised, expected) in [
            (vec![1], vec![1], 33),
            (vec![100], vec![100], 132),
            (vec![100, 4], vec![100, 4], 36),
            (vec![4], vec![100], 132),
        ] {
            assert_eq!(peak_of_lane_to(&limits, &raised).await, expected, "{limits:?} raised to {raised:?}");
        }
    }

    /// The most operations that a lane to endpoints with `limits` ran at once
    /// while it drained a backlog, with the limits `raised` meanwhile.
    async fn peak_of_lane_to(limits: &[usize], raised: &[usize]) -> usize {
        const BACKLOG: usize = 400;
        let peak = Arc::new(AtomicUsize::new(0));
        let running = Arc::new(AtomicUsize::new(0));
        let (finished, mut reports) = mpsc::unbounded_channel();
        let lanes = UploadLanes::new({
            let (peak, running) = (Arc::clone(&peak), Arc::clone(&running));
            move |operation: Operation| {
                let (peak, running, finished) = (Arc::clone(&peak), Arc::clone(&running), finished.clone());
                Box::pin(async move {
                    peak.fetch_max(running.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    running.fetch_sub(1, Ordering::SeqCst);
                    let _ = finished.send(operation.name);
                })
            }
        });
        let endpoints: Vec<_> = limits.iter().map(|limit| endpoint(&limit.to_string(), *limit)).collect();
        let targets: Vec<_> = endpoints.iter().collect();
        // The workers' operations claim every share, and are done long before the backlog is.
        let claimed: Vec<_> = endpoints
            .iter()
            .flat_map(|slots| (0..slots.limit()).map(|_| slots.claim()))
            .collect();
        for index in 0..BACKLOG {
            assert!(
                lanes
                    .submit(operation("parked", &index.to_string(), &targets))
                    .await
                    .is_none()
            );
        }
        drop(claimed);
        for (slots, limit) in endpoints.iter().zip(raised) {
            slots.set_limit(*limit);
        }
        for _ in 0..BACKLOG {
            next(&mut reports).await;
        }
        peak.load(Ordering::SeqCst)
    }

    #[tokio::test(start_paused = true)]
    async fn a_panicking_operation_does_not_hold_up_its_key_or_lane() {
        let (lanes, mut reports) = reporting_lanes(LANE_CAPACITY);
        let slow = endpoint("slow", 1);
        let _running = slow.try_claim().expect("claims the cap");
        for index in 0..ONE_SLOT_CONCURRENCY {
            let object = format!("panics-{index}");
            assert!(lanes.submit(operation("panics", &object, &[&slow])).await.is_none());
            assert!(lanes.submit(operation("behind", &object, &[])).await.is_none());
        }
        assert!(lanes.submit(operation("next key", "next", &[&slow])).await.is_none());
        let mut finished = Vec::new();
        for _ in 0..ONE_SLOT_CONCURRENCY + 1 {
            finished.push(next(&mut reports).await);
        }
        assert_eq!(finished.iter().filter(|name| **name == "behind").count(), ONE_SLOT_CONCURRENCY);
        assert!(finished.contains(&"next key"));
    }
}
