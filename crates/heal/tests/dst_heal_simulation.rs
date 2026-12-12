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

//! Deterministic Simulation Testing (DST) verification suite for `rustfs-heal`.
//!
//! All tests run exclusively in virtual time via `SimClock` + `DstHealClock`
//! without real wall-clock sleeps or process-global static cross-talk.

#![cfg(feature = "dst")]

mod storage_api;

use std::collections::HashMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use rustfs_common::mrf_channel::{MRF_MAX_ATTEMPTS, MrfIntent, MrfKind, MrfScope};
use rustfs_dst_runtime::clock::{SimClock, SimInstant};
use rustfs_dst_runtime::rng::SimRng;
use rustfs_heal::heal::{
    manager::{HealConfig, HealManager},
    mrf_queue::{DstMrfConsumerConfig, run_dst_mrf_consumer},
    storage::{HealListItem, HealObjectInfo, HealStorageAPI, ReplacementResumeDisk},
    task::{HealOptions, HealPriority, HealRequest, HealTaskStatus, HealType},
};
use rustfs_heal::sys::{DstHealClock, HealClock as _, HealRuntime};
use rustfs_heal::{Error, Result};
use rustfs_heal_contracts::heal_channel::{HealAdmissionResult, HealOpts, HealRequestSource};
use rustfs_madmin::heal_commands::HealResultItem;
use storage_api::bug_fixes::{BucketInfo, DiskSetSelector, DiskStore};
use storage_api::integration::EcstoreStorageError;
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;

const BASE_EPOCH_MS: i64 = 1_700_000_000_000;
const NS_PER_SEC: u64 = 1_000_000_000;

/// Yield to the Tokio scheduler enough times for spawned tasks to reach their
/// next virtual-clock timer wait or completion state.
async fn settle_tasks() {
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
}

/// Advance virtual time in small deterministic steps, yielding between steps
/// so tasks that arm follow-up timers fire at their exact virtual instants.
async fn advance_virtual(clock: &SimClock, total: Duration, step: Duration) {
    let total_ns = u64::try_from(total.as_nanos()).expect("duration fits u64");
    let step_ns = u64::try_from(step.as_nanos()).expect("step fits u64").max(1);
    let mut advanced = 0_u64;
    while advanced < total_ns {
        let chunk = step_ns.min(total_ns - advanced);
        clock.advance(Duration::from_nanos(chunk));
        advanced += chunk;
        settle_tasks().await;
    }
}

fn node_runtime(clock: &SimClock, node_id: &str, seed: u64) -> HealRuntime {
    HealRuntime::dst(DstHealClock::new(clock.clone(), SimRng::from_seed(seed)).for_node(node_id))
}

#[derive(Clone)]
enum ObjectBehavior {
    Succeed,
    BlockUntilNotified(Arc<Notify>, Arc<Notify>),
    FailRecoverableThenSucceed { remaining_failures: Arc<AtomicUsize> },
    PendingForever(Arc<Notify>),
}

struct DstHealStorage {
    object_behaviors: Mutex<HashMap<String, ObjectBehavior>>,
    healed_objects: Mutex<Vec<(String, u64)>>,
    runtime: HealRuntime,
    dangling_grace_deadline: Mutex<Option<u64>>,
    replacement_resume_pause: Option<Notify>,
    replacement_resume_calls: Mutex<Vec<u64>>,
}

impl DstHealStorage {
    fn new(runtime: HealRuntime) -> Self {
        Self {
            object_behaviors: Mutex::new(HashMap::new()),
            healed_objects: Mutex::new(Vec::new()),
            runtime,
            dangling_grace_deadline: Mutex::new(None),
            replacement_resume_pause: None,
            replacement_resume_calls: Mutex::new(Vec::new()),
        }
    }

    fn set_object_behavior(&self, object: &str, behavior: ObjectBehavior) {
        self.object_behaviors
            .lock()
            .expect("behavior lock")
            .insert(object.to_owned(), behavior);
    }

    fn set_dangling_grace_deadline(&self, deadline_unix_secs: u64) {
        *self.dangling_grace_deadline.lock().expect("grace lock") = Some(deadline_unix_secs);
    }

    fn healed_objects(&self) -> Vec<(String, u64)> {
        self.healed_objects.lock().expect("healed lock").clone()
    }

    fn replacement_resume_calls(&self) -> Vec<u64> {
        self.replacement_resume_calls.lock().expect("replacement lock").clone()
    }
}

#[async_trait::async_trait]
impl HealStorageAPI for DstHealStorage {
    async fn get_object_meta(&self, _bucket: &str, _object: &str) -> Result<Option<HealObjectInfo>> {
        Ok(None)
    }

    async fn ec_decode_rebuild(&self, _bucket: &str, _object: &str) -> Result<Vec<u8>> {
        Ok(Vec::new())
    }

    async fn get_bucket_info(&self, _bucket: &str) -> Result<Option<BucketInfo>> {
        Ok(None)
    }

    async fn list_buckets_for_admin_heal(&self, _selector: Option<DiskSetSelector>) -> Result<Vec<BucketInfo>> {
        Ok(Vec::new())
    }

    async fn list_buckets(&self) -> Result<Vec<BucketInfo>> {
        Ok(Vec::new())
    }

    async fn object_exists(&self, _bucket: &str, _object: &str) -> Result<bool> {
        Ok(true)
    }

    async fn heal_object(
        &self,
        _bucket: &str,
        object: &str,
        _version_id: Option<&str>,
        _opts: &HealOpts,
    ) -> Result<(HealResultItem, Option<Error>)> {
        let behavior = self
            .object_behaviors
            .lock()
            .expect("behavior lock")
            .get(object)
            .cloned()
            .unwrap_or(ObjectBehavior::Succeed);

        match behavior {
            ObjectBehavior::Succeed => {
                self.healed_objects
                    .lock()
                    .expect("healed lock")
                    .push((object.to_owned(), self.runtime.now_unix_millis()));
                Ok((HealResultItem::default(), None))
            }
            ObjectBehavior::BlockUntilNotified(entered, release) => {
                entered.notify_one();
                release.notified().await;
                self.healed_objects
                    .lock()
                    .expect("healed lock")
                    .push((object.to_owned(), self.runtime.now_unix_millis()));
                Ok((HealResultItem::default(), None))
            }
            ObjectBehavior::FailRecoverableThenSucceed { remaining_failures } => {
                let prev = remaining_failures
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| if v > 0 { Some(v - 1) } else { Some(0) });
                if prev.unwrap_or(0) > 0 {
                    return Err(Error::Storage(EcstoreStorageError::SlowDown));
                }
                self.healed_objects
                    .lock()
                    .expect("healed lock")
                    .push((object.to_owned(), self.runtime.now_unix_millis()));
                Ok((HealResultItem::default(), None))
            }
            ObjectBehavior::PendingForever(entered) => {
                entered.notify_one();
                std::future::pending::<()>().await;
                unreachable!()
            }
        }
    }

    async fn heal_bucket(&self, _bucket: &str, _opts: &HealOpts) -> Result<HealResultItem> {
        Ok(HealResultItem::default())
    }

    async fn heal_format(&self, _dry_run: bool) -> Result<(HealResultItem, Option<Error>)> {
        Ok((HealResultItem::default(), None))
    }

    async fn heal_replacement_format(
        &self,
        _dry_run: bool,
        _pool_index: usize,
        _set_index: usize,
        _targets: &[String],
    ) -> Result<(HealResultItem, Option<Error>)> {
        Ok((HealResultItem::default(), None))
    }

    async fn list_objects_for_heal_page(
        &self,
        _bucket: &str,
        _prefix: &str,
        _continuation_token: Option<&str>,
        _include_lifecycle_object_info: bool,
    ) -> Result<(Vec<HealListItem>, Option<String>, bool)> {
        Ok((Vec::new(), None, false))
    }

    async fn get_disk_for_resume(&self, _set_disk_id: &str) -> Result<DiskStore> {
        Err(Error::other("resume disk not configured in DST mock"))
    }

    async fn get_replacement_resume_disk(
        &self,
        _set_disk_id: &str,
        _task_id: &str,
        _excluded_targets: &[String],
    ) -> Result<ReplacementResumeDisk> {
        let now_secs = self.runtime.now_unix_secs();
        self.replacement_resume_calls.lock().expect("calls lock").push(now_secs);
        if let Some(pause) = &self.replacement_resume_pause {
            pause.notified().await;
        }
        let deadline = *self.dangling_grace_deadline.lock().expect("grace lock");
        if let Some(retry_not_before) = deadline
            && now_secs < retry_not_before
        {
            return Err(Error::DanglingDeleteDeferred { retry_not_before });
        }
        Err(Error::other("replacement probe completed after grace window"))
    }
}

fn dst_heal_config(max_concurrent: usize, queue_size: usize) -> HealConfig {
    HealConfig {
        enable_auto_heal: false,
        heal_interval: Duration::from_secs(60),
        max_concurrent_heals: max_concurrent,
        queue_size,
        task_timeout: Duration::from_secs(300),
        low_priority_drop_when_full: false,
        event_driven_scheduler_enable: true,
        ..HealConfig::default()
    }
}

fn best_effort_mrf_intent(bucket: &str, object: &str, enqueued_at_ms: u64) -> MrfIntent {
    MrfIntent {
        bucket: Arc::from(bucket),
        object: Arc::from(object),
        version_id: None,
        kind: MrfKind::DecodeFailure,
        delete_marker_purge: None,
        scope: Some(MrfScope {
            pool_index: 0,
            set_index: 0,
        }),
        lease: None,
        enqueued_at_ms,
        attempts: 0,
    }
}

#[tokio::test]
async fn mrf_queue_admission_virtual_backoff_and_bounded_recovery_zero_wall_clock() {
    let wall_start = std::time::Instant::now();
    let sim_clock = SimClock::with_epoch_ms(BASE_EPOCH_MS);
    let runtime = node_runtime(&sim_clock, "node-1", 0xA11CE);
    let storage = Arc::new(DstHealStorage::new(runtime.clone()));

    let blocker_entered = Arc::new(Notify::new());
    let blocker_release = Arc::new(Notify::new());
    storage.set_object_behavior(
        "active-blocker",
        ObjectBehavior::BlockUntilNotified(blocker_entered.clone(), blocker_release.clone()),
    );

    // Queue capacity 1, concurrency 1 -> 1 active + 1 queued saturates admission.
    let manager = Arc::new(HealManager::new_for_dst(
        storage.clone(),
        Some(dst_heal_config(1, 1)),
        None,
        runtime.clone(),
    ));
    manager.start().await.expect("manager start");

    let active_req = HealRequest::new_with_runtime(
        HealType::Object {
            bucket: "b".to_owned(),
            object: "active-blocker".to_owned(),
            version_id: None,
        },
        HealOptions::default(),
        HealPriority::Urgent,
        &runtime,
    );
    assert_eq!(
        manager.submit_heal_request(active_req).await.expect("admit blocker"),
        HealAdmissionResult::Accepted
    );
    blocker_entered.notified().await;

    // Fill the single queue slot so the MRF consumer observes HealAdmissionResult::Full.
    let queued_req = HealRequest::new_with_runtime(
        HealType::Object {
            bucket: "b".to_owned(),
            object: "queued-filler".to_owned(),
            version_id: None,
        },
        HealOptions::default(),
        HealPriority::Urgent,
        &runtime,
    );
    assert_eq!(
        manager.submit_heal_request(queued_req).await.expect("admit filler"),
        HealAdmissionResult::Accepted
    );

    let (mrf_tx, mrf_rx) = mpsc::channel(16);
    let mrf_stop = CancellationToken::new();
    let mrf_handle = tokio::spawn(run_dst_mrf_consumer(
        manager.clone(),
        mrf_rx,
        DstMrfConsumerConfig {
            flush_interval: Duration::from_millis(500),
            admission_backoff: Duration::from_secs(5),
            ..DstMrfConsumerConfig::default()
        },
        mrf_stop.clone(),
    ));

    mrf_tx
        .send(best_effort_mrf_intent("b", "mrf-target", runtime.now_unix_millis()))
        .await
        .expect("send mrf intent");
    settle_tasks().await;

    // Release active blocker + filler BEFORE the 5s MRF backoff expires so we can
    // prove the consumer strictly honors the virtual 5s backoff window.
    blocker_release.notify_one();
    settle_tasks().await;
    assert!(
        storage.healed_objects().iter().any(|(obj, _)| obj == "queued-filler"),
        "filler should drain once blocker completes"
    );
    assert!(
        !storage.healed_objects().iter().any(|(obj, _)| obj == "mrf-target"),
        "mrf-target must not dispatch immediately while 5s virtual backoff is active"
    );

    // Advance 4s in virtual time (< 5s backoff): still held in backoff.
    advance_virtual(&sim_clock, Duration::from_secs(4), Duration::from_millis(500)).await;
    assert!(
        !storage.healed_objects().iter().any(|(obj, _)| obj == "mrf-target"),
        "mrf-target must still wait before 5s virtual backoff elapses"
    );

    // Advance past 5s virtual backoff: MRF consumer dispatches and heals mrf-target!
    advance_virtual(&sim_clock, Duration::from_secs(2), Duration::from_millis(500)).await;
    assert!(
        storage.healed_objects().iter().any(|(obj, _)| obj == "mrf-target"),
        "mrf-target must be admitted and healed after 5s virtual backoff elapses"
    );

    mrf_stop.cancel();
    let report = mrf_handle.await.expect("mrf consumer join");
    assert_eq!(report.intents_received, 1);
    assert_eq!(report.pending_depth, 0);
    assert!(!report.backoff_armed);

    manager.stop().await.expect("manager stop");
    assert!(
        wall_start.elapsed() < Duration::from_secs(5),
        "virtual-time MRF backoff and recovery must not burn wall-clock time (took {:?})",
        wall_start.elapsed()
    );
}

#[tokio::test]
async fn mrf_queue_drops_after_bounded_attempts_when_permanently_full() {
    let wall_start = std::time::Instant::now();
    let sim_clock = SimClock::with_epoch_ms(BASE_EPOCH_MS);
    let runtime = node_runtime(&sim_clock, "node-2", 0xB007);
    let storage = Arc::new(DstHealStorage::new(runtime.clone()));

    let entered = Arc::new(Notify::new());
    storage.set_object_behavior("stuck-active", ObjectBehavior::PendingForever(entered.clone()));

    let manager = Arc::new(HealManager::new_for_dst(
        storage.clone(),
        Some(dst_heal_config(1, 1)),
        None,
        runtime.clone(),
    ));
    manager.start().await.expect("manager start");

    let active_req = HealRequest::new_with_runtime(
        HealType::Object {
            bucket: "b".to_owned(),
            object: "stuck-active".to_owned(),
            version_id: None,
        },
        HealOptions::default(),
        HealPriority::Urgent,
        &runtime,
    );
    manager.submit_heal_request(active_req).await.expect("admit active");
    entered.notified().await;

    let filler = HealRequest::new_with_runtime(
        HealType::Object {
            bucket: "b".to_owned(),
            object: "stuck-filler".to_owned(),
            version_id: None,
        },
        HealOptions::default(),
        HealPriority::Urgent,
        &runtime,
    );
    manager.submit_heal_request(filler).await.expect("admit filler");

    let (mrf_tx, mrf_rx) = mpsc::channel(16);
    let mrf_stop = CancellationToken::new();
    let mrf_handle = tokio::spawn(run_dst_mrf_consumer(
        manager.clone(),
        mrf_rx,
        DstMrfConsumerConfig {
            flush_interval: Duration::from_secs(1),
            admission_backoff: Duration::from_secs(5),
            ..DstMrfConsumerConfig::default()
        },
        mrf_stop.clone(),
    ));

    mrf_tx
        .send(best_effort_mrf_intent("b", "doomed-mrf", runtime.now_unix_millis()))
        .await
        .expect("send mrf");
    settle_tasks().await;

    // Advance enough virtual time to exhaust all MRF_MAX_ATTEMPTS backoff cycles.
    let exhaust_secs = u64::from(MRF_MAX_ATTEMPTS) * 6 + 5;
    advance_virtual(&sim_clock, Duration::from_secs(exhaust_secs), Duration::from_secs(1)).await;

    mrf_stop.cancel();
    let report = mrf_handle.await.expect("mrf join");
    assert_eq!(report.intents_received, 1);
    assert_eq!(report.pending_depth, 0, "intent must be dropped once MRF_MAX_ATTEMPTS is exhausted");

    manager.stop().await.expect("manager stop");
    assert!(
        wall_start.elapsed() < Duration::from_secs(5),
        "exhausting MRF retry attempts in virtual time must finish immediately (took {:?})",
        wall_start.elapsed()
    );
}

#[tokio::test]
async fn heal_task_exponential_recoverable_retry_advances_in_virtual_time() {
    let wall_start = std::time::Instant::now();
    let sim_clock = SimClock::with_epoch_ms(BASE_EPOCH_MS);
    let runtime = node_runtime(&sim_clock, "node-3", 0xC0DE);
    let storage = Arc::new(DstHealStorage::new(runtime.clone()));

    let remaining_failures = Arc::new(AtomicUsize::new(2));
    storage.set_object_behavior(
        "flaky-obj",
        ObjectBehavior::FailRecoverableThenSucceed {
            remaining_failures: remaining_failures.clone(),
        },
    );

    let manager = Arc::new(HealManager::new_for_dst(
        storage.clone(),
        Some(dst_heal_config(2, 8)),
        None,
        runtime.clone(),
    ));
    manager.start().await.expect("manager start");

    let req = HealRequest::new_with_runtime(
        HealType::Object {
            bucket: "b".to_owned(),
            object: "flaky-obj".to_owned(),
            version_id: None,
        },
        HealOptions::default(),
        HealPriority::Normal,
        &runtime,
    );
    let receipt = manager.submit_heal_request_with_receipt(req).await.expect("admit flaky");
    assert_eq!(receipt.result, HealAdmissionResult::Accepted);
    settle_tasks().await;

    // Attempt 1 failed -> waiting on 2s exponential backoff.
    assert!(matches!(
        manager.get_task_status(&receipt.task_id).await.expect("status 1"),
        HealTaskStatus::Retrying { retry_attempt: 1, .. }
    ));

    // Advance 1s: still retrying attempt 1.
    advance_virtual(&sim_clock, Duration::from_secs(1), Duration::from_millis(500)).await;
    assert_eq!(remaining_failures.load(Ordering::SeqCst), 1);

    // Advance past 2s: attempt 2 runs, fails again -> 4s backoff armed.
    advance_virtual(&sim_clock, Duration::from_secs(1), Duration::from_millis(500)).await;
    assert!(matches!(
        manager.get_task_status(&receipt.task_id).await.expect("status 2"),
        HealTaskStatus::Retrying { retry_attempt: 2, .. }
    ));
    assert_eq!(remaining_failures.load(Ordering::SeqCst), 0);

    // Advance 4s: attempt 3 succeeds!
    advance_virtual(&sim_clock, Duration::from_secs(4), Duration::from_secs(1)).await;
    assert_eq!(
        manager.get_task_status(&receipt.task_id).await.expect("final status"),
        HealTaskStatus::Completed
    );
    assert_eq!(storage.healed_objects().len(), 1);
    assert_eq!(storage.healed_objects()[0].0, "flaky-obj");

    manager.stop().await.expect("manager stop");
    assert!(
        wall_start.elapsed() < Duration::from_secs(5),
        "6s of exponential retry backoff should take milliseconds in virtual time (took {:?})",
        wall_start.elapsed()
    );
}

#[derive(Debug, PartialEq, Eq)]
struct DeterministicRunTrace {
    task_ids: Vec<String>,
    jitter_draws_ns: Vec<u128>,
    healed_records: Vec<(String, u64)>,
}

async fn run_seeded_heal_scenario(seed: u64, node_id: &str) -> DeterministicRunTrace {
    let sim_clock = SimClock::with_epoch_ms(BASE_EPOCH_MS);
    let runtime = node_runtime(&sim_clock, node_id, seed);
    let storage = Arc::new(DstHealStorage::new(runtime.clone()));
    storage.set_object_behavior(
        "obj-retry",
        ObjectBehavior::FailRecoverableThenSucceed {
            remaining_failures: Arc::new(AtomicUsize::new(1)),
        },
    );

    let manager = Arc::new(HealManager::new_for_dst(
        storage.clone(),
        Some(dst_heal_config(1, 16)),
        None,
        runtime.clone(),
    ));
    manager.start().await.expect("manager start");

    let mut jitter_draws_ns = Vec::new();
    for attempt in 0_u32..6 {
        let base = Duration::from_millis(250_u64.saturating_mul(1_u64 << attempt)).min(Duration::from_secs(30));
        jitter_draws_ns.push(runtime.jitter_backoff(base).as_nanos());
    }

    let mut task_ids = Vec::new();
    for object in ["obj-a", "obj-retry", "obj-b"] {
        // Leave `id` empty so HealManager generates it deterministically via `self.runtime.gen_uuid_v4()`.
        let mut req = HealRequest::new_with_runtime(
            HealType::Object {
                bucket: "bucket-det".to_owned(),
                object: object.to_owned(),
                version_id: None,
            },
            HealOptions::default(),
            HealPriority::Normal,
            &runtime,
        );
        req.id.clear();
        let receipt = manager.submit_heal_request_with_receipt(req).await.expect("submit");
        assert_eq!(receipt.result, HealAdmissionResult::Accepted);
        task_ids.push(receipt.task_id);
        advance_virtual(&sim_clock, Duration::from_millis(200), Duration::from_millis(100)).await;
    }

    advance_virtual(&sim_clock, Duration::from_secs(5), Duration::from_millis(500)).await;
    for task_id in &task_ids {
        assert_eq!(manager.get_task_status(task_id).await.expect("task completed"), HealTaskStatus::Completed);
    }
    manager.stop().await.expect("stop");

    DeterministicRunTrace {
        task_ids,
        jitter_draws_ns,
        healed_records: storage.healed_objects(),
    }
}

#[tokio::test]
async fn deterministic_reproducibility_across_matching_seeds_and_node_isolation() {
    let run_a = run_seeded_heal_scenario(0x5EED_CAFE_1234_5678, "node-7").await;
    let run_b = run_seeded_heal_scenario(0x5EED_CAFE_1234_5678, "node-7").await;
    let run_diff_seed = run_seeded_heal_scenario(0x5EED_CAFE_1234_5679, "node-7").await;
    let run_diff_node = run_seeded_heal_scenario(0x5EED_CAFE_1234_5678, "node-8").await;

    assert_eq!(run_a, run_b, "matching seeds must produce bit-identical heal traces");
    assert_ne!(
        run_a.task_ids, run_diff_seed.task_ids,
        "distinct seeds must produce distinct generated task IDs"
    );
    assert_ne!(
        run_a.jitter_draws_ns, run_diff_seed.jitter_draws_ns,
        "distinct seeds must produce distinct jitter schedules"
    );
    assert_ne!(
        run_a.task_ids, run_diff_node.task_ids,
        "distinct simulated nodes must have independent forked RNG streams"
    );

    // Two concurrent managers sharing one SimClock with divergent wall-clock skews
    // must remain completely isolated.
    let shared_clock = SimClock::with_epoch_ms(BASE_EPOCH_MS);
    shared_clock.set_node_skew_ms("node-10", 60_000);
    shared_clock.set_node_skew_ms("node-20", -60_000);
    let rt1 = node_runtime(&shared_clock, "node-10", 99);
    let rt2 = node_runtime(&shared_clock, "node-20", 99);
    assert_eq!(
        rt1.now_unix_secs(),
        rt2.now_unix_secs() + 120,
        "per-node skews must not bleed across nodes sharing a SimClock"
    );
}

#[tokio::test]
async fn virtual_clock_ntp_jumps_preserve_monotonic_timeout_safety() {
    let wall_start = std::time::Instant::now();
    let sim_clock = SimClock::with_epoch_ms(BASE_EPOCH_MS);
    let node = "node-42";
    let runtime = node_runtime(&sim_clock, node, 0x71DE);
    let storage = Arc::new(DstHealStorage::new(runtime.clone()));

    let entered = Arc::new(Notify::new());
    storage.set_object_behavior("slow-timeout-obj", ObjectBehavior::PendingForever(entered.clone()));

    let manager = Arc::new(HealManager::new_for_dst(
        storage.clone(),
        Some(dst_heal_config(2, 8)),
        None,
        runtime.clone(),
    ));
    manager.start().await.expect("manager start");

    let req = HealRequest::new_with_runtime(
        HealType::Object {
            bucket: "b".to_owned(),
            object: "slow-timeout-obj".to_owned(),
            version_id: None,
        },
        HealOptions {
            timeout: Some(Duration::from_secs(30)),
            ..HealOptions::default()
        },
        HealPriority::High,
        &runtime,
    );
    let receipt = manager
        .submit_heal_request_with_receipt(req)
        .await
        .expect("admit timeout task");
    entered.notified().await;

    // Advance 10s monotonic, then inject +1 hour forward NTP jump and -1 hour backward jump.
    advance_virtual(&sim_clock, Duration::from_secs(10), Duration::from_secs(5)).await;
    sim_clock.set_node_skew_ms(node, 3_600_000);
    settle_tasks().await;
    assert_eq!(
        manager
            .get_task_status(&receipt.task_id)
            .await
            .expect("status after +1h jump"),
        HealTaskStatus::Running,
        "forward NTP wall-clock jump must NOT trigger premature monotonic timeout"
    );

    sim_clock.set_node_skew_ms(node, -3_600_000);
    settle_tasks().await;
    assert_eq!(
        manager
            .get_task_status(&receipt.task_id)
            .await
            .expect("status after -1h jump"),
        HealTaskStatus::Running,
        "backward NTP wall-clock jump must NOT abort running task"
    );

    // Advance another 19s monotonic (29s total < 30s timeout): still running.
    advance_virtual(&sim_clock, Duration::from_secs(19), Duration::from_secs(5)).await;
    assert_eq!(
        manager.get_task_status(&receipt.task_id).await.expect("status at 29s"),
        HealTaskStatus::Running
    );

    // Advance final 1s monotonic (30s total): monotonic timeout fires deterministically!
    advance_virtual(&sim_clock, Duration::from_secs(1), Duration::from_millis(500)).await;
    assert_eq!(
        manager.get_task_status(&receipt.task_id).await.expect("status at 30s"),
        HealTaskStatus::Timeout,
        "task must time out strictly at 30s monotonic virtual time despite ±1h NTP jumps"
    );

    manager.stop().await.expect("manager stop");
    assert!(
        wall_start.elapsed() < Duration::from_secs(5),
        "30s virtual timeout test must finish without wall-clock sleep (took {:?})",
        wall_start.elapsed()
    );
}

#[tokio::test]
async fn automatic_replacement_crosses_inherited_deadline_by_default_but_honors_explicit_controls() {
    let explicit_timeout = Duration::from_secs(7);
    for timeout in [None, Some(explicit_timeout)] {
        let clock = SimClock::with_epoch_ms(BASE_EPOCH_MS);
        let runtime = node_runtime(&clock, "replacement", 2026);
        let mut storage = DstHealStorage::new(runtime.clone());
        storage.replacement_resume_pause = Some(Notify::new());
        let storage = Arc::new(storage);
        let config = dst_heal_config(1, 8);
        let inherited_timeout = config.task_timeout;
        let manager = Arc::new(HealManager::new_for_dst(storage.clone(), Some(config), None, runtime.clone()));
        manager.start().await.expect("manager start");

        let mut request = HealRequest::new_with_runtime(
            HealType::ErasureSet {
                buckets: vec!["bucket-a".to_owned()],
                set_disk_id: "pool_0_set_0".to_owned(),
            },
            HealOptions {
                pool_index: Some(0),
                set_index: Some(0),
                timeout,
                ..HealOptions::default()
            },
            HealPriority::Normal,
            &runtime,
        );
        request.source = HealRequestSource::AutoHeal;
        request.heal_endpoints = vec!["http://dst-node0/disk0".to_owned()];
        let receipt = manager
            .submit_heal_request_with_receipt(request)
            .await
            .expect("admit automatic replacement");
        assert_eq!(receipt.result, HealAdmissionResult::Accepted);
        settle_tasks().await;
        assert_eq!(
            storage.replacement_resume_calls().len(),
            1,
            "replacement reached the paused survivor read"
        );

        let status = || manager.get_task_status(&receipt.task_id);
        let second = Duration::from_secs(1);
        let deadline = timeout.unwrap_or(inherited_timeout);
        advance_virtual(&clock, deadline.saturating_sub(second), deadline).await;
        assert_eq!(status().await.expect("status before deadline"), HealTaskStatus::Running);
        advance_virtual(&clock, second * 2, second).await;
        if timeout.is_some() {
            assert_eq!(status().await.expect("status after explicit deadline"), HealTaskStatus::Timeout);
        } else {
            assert_eq!(status().await.expect("status after old inherited deadline"), HealTaskStatus::Running);
            manager.cancel_task(&receipt.task_id).await.expect("cancel replacement");
            settle_tasks().await;
            assert_eq!(status().await.expect("status after cancellation"), HealTaskStatus::Cancelled);
        }
        assert_eq!(storage.replacement_resume_calls().len(), 1, "same attempt throughout");
        manager.stop().await.expect("manager stop");
    }
}

#[tokio::test]
async fn dangling_delete_grace_deadline_resists_ntp_wall_clock_rollback() {
    let wall_start = std::time::Instant::now();
    let sim_clock = SimClock::with_epoch_ms(BASE_EPOCH_MS);
    let node = "node-43";
    let runtime = node_runtime(&sim_clock, node, 0xD00D);
    let storage = Arc::new(DstHealStorage::new(runtime.clone()));

    let start_secs = runtime.now_unix_secs();
    let retry_not_before = start_secs + 60;
    storage.set_dangling_grace_deadline(retry_not_before);

    let manager = Arc::new(HealManager::new_for_dst(
        storage.clone(),
        Some(dst_heal_config(2, 8)),
        None,
        runtime.clone(),
    ));
    manager.start().await.expect("manager start");

    let mut req = HealRequest::new_with_runtime(
        HealType::ErasureSet {
            buckets: vec!["bucket-a".to_owned()],
            set_disk_id: "pool_0_set_0".to_owned(),
        },
        HealOptions {
            pool_index: Some(0),
            set_index: Some(0),
            ..HealOptions::default()
        },
        HealPriority::Normal,
        &runtime,
    );
    req.source = HealRequestSource::AutoHeal;
    req.heal_endpoints = vec!["http://dst-node0/disk0".to_owned()];

    let receipt = manager
        .submit_heal_request_with_receipt(req)
        .await
        .expect("admit auto replacement");
    assert_eq!(receipt.result, HealAdmissionResult::Accepted);
    settle_tasks().await;

    // Attempt 1 hit DanglingDeleteDeferred { retry_not_before = start + 60 }.
    assert_eq!(storage.replacement_resume_calls().len(), 1);
    assert!(matches!(
        manager.get_task_status(&receipt.task_id).await.expect("retrying"),
        HealTaskStatus::Retrying { .. }
    ));

    // Advance 40s monotonic, then roll wall-clock BACK by 30s, then advance 20s more monotonic:
    // monotonic elapsed = 60s, but wall-clock is only start + 30s (< retry_not_before)!
    advance_virtual(&sim_clock, Duration::from_secs(40), Duration::from_secs(10)).await;
    sim_clock.set_node_skew_ms(node, -30_000);
    advance_virtual(&sim_clock, Duration::from_secs(20), Duration::from_secs(5)).await;
    assert_eq!(
        storage.replacement_resume_calls().len(),
        1,
        "wall-clock rollback must prevent premature re-admission before retry_not_before"
    );

    // Advance 35s more so wall-clock reaches start + 65s >= retry_not_before.
    advance_virtual(&sim_clock, Duration::from_secs(35), Duration::from_secs(5)).await;
    let calls = storage.replacement_resume_calls();
    assert_eq!(calls.len(), 2, "task must re-admit once wall-clock passes retry_not_before");
    assert!(
        calls[1] >= retry_not_before,
        "retry executed at wall-clock {} before deadline {retry_not_before}",
        calls[1]
    );
    assert!(matches!(
        manager.get_task_status(&receipt.task_id).await.expect("terminal"),
        HealTaskStatus::Failed { .. }
    ));

    // Sanity-check monotonic delta matches expectations.
    assert_eq!(sim_clock.global_instant(), SimInstant(95 * NS_PER_SEC));

    manager.stop().await.expect("manager stop");
    assert!(
        wall_start.elapsed() < Duration::from_secs(5),
        "95s virtual grace-window test must complete without wall-clock sleeps (took {:?})",
        wall_start.elapsed()
    );
}
