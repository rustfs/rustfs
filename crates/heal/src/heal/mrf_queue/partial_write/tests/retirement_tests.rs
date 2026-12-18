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

use super::*;
use crate::heal::DiskStore;
use crate::heal::storage::{HealListItem, HealObjectInfo};
use crate::heal::storage_api::storage::{BucketInfo, DiskSetSelector};
use crate::{Error, Result};
use rustfs_common::mrf_channel::{MrfDeleteMarkerPurge, consume_verified_mrf_repair_events, take_mrf_verified_repair_events_for};
use rustfs_heal_contracts::heal_channel::HealOpts;
use rustfs_madmin::heal_commands::HealResultItem;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Debug)]
struct RetirementCall {
    bucket: String,
    incarnation: Uuid,
    object_refs: Vec<usize>,
}

// Controlled callback provider for producer cost/cache behavior. The real
// ECStore retirement-authority regression remains a separate required gate.
struct RetirementStorage {
    watched: Vec<Arc<str>>,
    calls: Mutex<Vec<RetirementCall>>,
    result: AtomicU8,
    delay: Duration,
    started: tokio::sync::Notify,
}

impl RetirementStorage {
    fn new(watched: Vec<Arc<str>>, delay: Duration) -> Self {
        Self {
            watched,
            calls: Mutex::new(Vec::new()),
            result: AtomicU8::new(0),
            delay,
            started: tokio::sync::Notify::new(),
        }
    }
    fn calls(&self) -> Vec<RetirementCall> {
        self.calls.lock().expect("retirement calls").clone()
    }
}

#[async_trait::async_trait]
impl HealStorageAPI for RetirementStorage {
    async fn mrf_bucket_incarnation_retired(&self, bucket: &str, expected: Uuid) -> Result<bool> {
        self.calls.lock().expect("retirement calls").push(RetirementCall {
            bucket: bucket.to_string(),
            incarnation: expected,
            object_refs: self.watched.iter().map(Arc::strong_count).collect(),
        });
        self.started.notify_one();
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        match self.result.load(Ordering::Relaxed) {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(Error::other("retirement storage unavailable")),
        }
    }
    async fn get_object_meta(&self, _: &str, _: &str) -> Result<Option<HealObjectInfo>> {
        panic!("retirement must not read objects")
    }
    async fn ec_decode_rebuild(&self, _: &str, _: &str) -> Result<Vec<u8>> {
        panic!("retirement must not rebuild objects")
    }
    async fn get_bucket_info(&self, _: &str) -> Result<Option<BucketInfo>> {
        panic!("retirement uses exact generation checks")
    }
    async fn list_buckets(&self) -> Result<Vec<BucketInfo>> {
        panic!("retirement must not list buckets")
    }
    async fn list_buckets_for_admin_heal(&self, _: Option<DiskSetSelector>) -> Result<Vec<BucketInfo>> {
        panic!("retirement must not start admin healing")
    }
    async fn list_objects_for_heal_page(
        &self,
        _: &str,
        _: &str,
        _: Option<&str>,
        _: bool,
    ) -> Result<(Vec<HealListItem>, Option<String>, bool)> {
        panic!("retirement must not enumerate objects")
    }
    async fn object_exists(&self, _: &str, _: &str) -> Result<bool> {
        panic!("retirement must not probe objects")
    }
    async fn heal_object(&self, _: &str, _: &str, _: Option<&str>, _: &HealOpts) -> Result<(HealResultItem, Option<Error>)> {
        panic!("retirement must not heal objects")
    }
    async fn heal_bucket(&self, _: &str, _: &HealOpts) -> Result<HealResultItem> {
        panic!("retirement must not heal buckets")
    }
    async fn heal_format(&self, _: bool) -> Result<(HealResultItem, Option<Error>)> {
        panic!("retirement must not heal formats")
    }
    async fn get_disk_for_resume(&self, _: &str) -> Result<DiskStore> {
        panic!("retirement must not open resume disks")
    }
}

fn admit(writes: &mut PartialWrites, bucket: &str, object: &str, source: Option<Uuid>, persisted: bool) -> PartialWriteKey {
    let item = MrfIntent {
        bucket: Arc::from(bucket),
        object: Arc::from(object),
        version_id: None,
        kind: MrfKind::PartialWrite,
        delete_marker_purge: None,
        scope: Some(MrfScope {
            pool_index: 0,
            set_index: 0,
        }),
        lease: None,
        enqueued_at_ms: 17,
        attempts: 0,
    };
    let key = PartialWriteKey::new(&item, source);
    writes
        .admit_with_source_incarnation(item, source, 256, usize::MAX)
        .expect("admit retirement fixture");
    writes.entries.get_mut(&key).expect("retained fixture").persisted = persisted;
    key
}

fn expected_event(entry: &Responsibility, source: Uuid) -> MrfVerifiedRepairEvent {
    let anchor = MrfDurableRepairAnchor::from_intent(&entry.intent, source).expect("exact eligible source");
    MrfVerifiedRepairEvent {
        kind: anchor.kind,
        bucket: anchor.bucket,
        object: anchor.object,
        version_id: anchor.version_id,
        scope: anchor.scope,
        delete_marker_purge: anchor.delete_marker_purge,
        lease: Some(anchor.lease),
        bucket_incarnation_id: anchor.bucket_incarnation_id,
        disposition: MrfVerifiedRepairDisposition::AuthoritativelyAbsent,
    }
}

pub(super) async fn check_retirement_once(writes: &mut PartialWrites, manager: &HealManager) {
    if let Some(generation) = writes.plan_maintenance(true, false).0 {
        if manager
            .mrf_bucket_incarnation_retired(&generation.0, generation.1)
            .await
            .unwrap_or(false)
        {
            writes.note_bucket_retired(&generation);
        }
        writes.plan_maintenance(false, false);
    }
}

#[tokio::test(start_paused = true)]
async fn retirement_avoids_prepared_object_handles_and_preserves_false_error_true_cache() {
    let bucket = format!("retirement-cost-{}", Uuid::new_v4());
    let source = Uuid::new_v4();
    let mut writes = PartialWrites::default();
    for index in 0..32 {
        admit(&mut writes, &bucket, &format!("object-{index}"), Some(source), true);
    }
    let mut purge = intent("purge-proof");
    purge.bucket = Arc::from(bucket.as_str());
    purge.kind = MrfKind::DeleteMarkerPurge;
    purge.version_id = Some([7; 16]);
    purge.scope = Some(MrfScope {
        pool_index: 7,
        set_index: 12,
    });
    purge.delete_marker_purge = MrfDeleteMarkerPurge::new(source, source, [9; 32], vec![7]);
    writes
        .admit_with_source_incarnation(purge, Some(source), 256, usize::MAX)
        .expect("admit exact marker purge");
    writes.mark_persisted();
    assert!(
        writes.entries.values().all(|entry| entry.anchor.is_none()),
        "undispatched obligations still require retirement checks"
    );
    let storage = Arc::new(RetirementStorage::new(
        writes.entries.values().map(|entry| entry.intent.object.clone()).collect(),
        Duration::ZERO,
    ));
    let baseline = storage.watched.iter().map(Arc::strong_count).collect::<Vec<_>>();
    let manager = HealManager::new_without_root_recovery_for_test(storage.clone(), None);
    let original = writes.checkpoint_records(super::super::super::intent_digest);
    let started = Instant::now();
    check_retirement_once(&mut writes, &manager).await;
    assert_eq!(storage.calls().len(), 1);
    assert_eq!(
        storage.calls()[0].object_refs,
        baseline,
        "the actual retirement storage callback must not see N eagerly owned anchor object handles"
    );
    assert!(take_mrf_verified_repair_events_for(&bucket).is_empty());
    assert_eq!(
        writes.retirement_checks[&(Arc::from(bucket.as_str()), source)],
        (started + MRF_RETIREMENT_PROOF_RECHECK_INTERVAL, false)
    );
    tokio::time::advance(Duration::from_millis(4999)).await;
    check_retirement_once(&mut writes, &manager).await;
    assert_eq!(storage.calls().len(), 1, "cached false does not query or refresh its timestamp");
    storage.result.store(2, Ordering::Relaxed);
    tokio::time::advance(Duration::from_millis(1)).await;
    let failed_at = Instant::now();
    check_retirement_once(&mut writes, &manager).await;
    assert_eq!(storage.calls().len(), 2, "the exact TTL boundary must recheck");
    assert_eq!(
        writes.retirement_checks[&(Arc::from(bucket.as_str()), source)],
        (failed_at + MRF_RETIREMENT_PROOF_RECHECK_INTERVAL, false),
        "I/O error is cached false"
    );
    tokio::time::advance(Duration::from_millis(4999)).await;
    check_retirement_once(&mut writes, &manager).await;
    assert_eq!(storage.calls().len(), 2);
    storage.result.store(1, Ordering::Relaxed);
    tokio::time::advance(Duration::from_millis(1)).await;
    check_retirement_once(&mut writes, &manager).await;
    assert_eq!(storage.calls().len(), 3);
    assert!(storage.calls().iter().all(|call| call.object_refs == baseline));
    let expected = writes
        .entries
        .values()
        .map(|entry| expected_event(entry, source))
        .collect::<Vec<_>>();
    assert_eq!(
        take_mrf_verified_repair_events_for(&bucket),
        expected,
        "proofs preserve exact fields and entry order"
    );
    tokio::time::advance(Duration::from_secs(100)).await;
    check_retirement_once(&mut writes, &manager).await;
    assert_eq!(storage.calls().len(), 3, "true is sticky while the eligible generation remains");
    assert_eq!(
        take_mrf_verified_repair_events_for(&bucket),
        expected,
        "cached true still republishes the original exact proofs"
    );
    assert_eq!(
        writes.checkpoint_records(super::super::super::intent_digest),
        original,
        "proof production does not alter responsibility state"
    );
}

#[tokio::test(start_paused = true)]
async fn retirement_selects_the_oldest_due_generation_and_groups_exact_proofs() {
    let bucket = format!("retirement-clock-{}", Uuid::new_v4());
    let sources = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
    let mut writes = PartialWrites::default();
    for (index, source) in sources[..2].iter().enumerate() {
        admit(&mut writes, &bucket, &format!("object-{index}-a"), Some(*source), true);
        admit(&mut writes, &bucket, &format!("object-{index}-b"), Some(*source), true);
    }
    let first = writes.plan_maintenance(true, false).0.expect("first due generation");
    assert!(
        writes.plan_maintenance(false, false).0.is_none(),
        "a busy worker reserves no other generation"
    );
    tokio::time::advance(Duration::from_millis(1)).await;
    admit(&mut writes, &bucket, "new-generation", Some(sources[2]), true);
    let second = writes.plan_maintenance(true, false).0.expect("next due generation");
    let third = writes.plan_maintenance(true, false).0.expect("newly seen generation");
    assert_ne!(first.1, second.1);
    assert_eq!(third.1, sources[2]);
    assert!(
        writes.plan_maintenance(true, false).0.is_none(),
        "every issued lookup observes its cooldown"
    );
    assert!(take_mrf_verified_repair_events_for(&bucket).is_empty());
    writes.note_bucket_retired(&first);
    writes.note_bucket_retired(&second);
    writes.plan_maintenance(false, false);
    let events = take_mrf_verified_repair_events_for(&bucket);
    assert_eq!(events.len(), 4);
    assert_eq!(events[0].bucket_incarnation_id, events[1].bucket_incarnation_id);
    assert_eq!(events[2].bucket_incarnation_id, events[3].bucket_incarnation_id);
    assert_ne!(events[0].bucket_incarnation_id, events[2].bucket_incarnation_id);
    for source in [first.1, second.1] {
        let actual = events
            .iter()
            .filter(|event| event.bucket_incarnation_id == source)
            .cloned()
            .collect::<Vec<_>>();
        let expected = writes
            .entries
            .values()
            .filter(|entry| entry.source_bucket_incarnation_id == Some(source))
            .map(|entry| {
                assert!(entry.anchor.is_some(), "an undispatched responsibility needs an exact anchor");
                expected_event(entry, source)
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, expected, "each generation keeps the exact current lease and entry order");
    }
    tokio::time::advance(MRF_RETIREMENT_PROOF_RECHECK_INTERVAL).await;
    assert_eq!(writes.plan_maintenance(true, false).0, Some(third));
}

#[tokio::test]
async fn retirement_cache_membership_uses_only_exact_eligible_persisted_sources() {
    let bucket = format!("retirement-membership-{}", Uuid::new_v4());
    let valid = Uuid::new_v4();
    let unpersisted = Uuid::new_v4();
    let unleased = Uuid::new_v4();
    let mismatched = Uuid::new_v4();
    let purge_source = Uuid::new_v4();
    let mut writes = PartialWrites::default();
    let valid_key = admit(&mut writes, &bucket, "valid", Some(valid), true);
    let unknown_key = admit(&mut writes, &bucket, "unknown", None, true);
    let unpersisted_key = admit(&mut writes, &bucket, "not-persisted", Some(unpersisted), false);
    let unleased_key = admit(&mut writes, &bucket, "no-lease", Some(unleased), true);
    writes.entries.get_mut(&unleased_key).expect("lease fixture").intent.lease = None;
    let mut purge = intent("mismatched-purge");
    purge.bucket = Arc::from(bucket.as_str());
    purge.kind = MrfKind::DeleteMarkerPurge;
    purge.version_id = Some([7; 16]);
    purge.delete_marker_purge = MrfDeleteMarkerPurge::new(purge_source, purge_source, [9; 32], vec![7]);
    writes
        .admit_with_source_incarnation(purge, Some(mismatched), 256, usize::MAX)
        .expect("retain a mismatched source without rewriting it");
    writes.mark_persisted();
    writes
        .entries
        .get_mut(&unpersisted_key)
        .expect("unpersisted fixture")
        .persisted = false;
    let original_unknown = writes.entries.get(&unknown_key).expect("old None").responsibility_id;
    let unknown_before = writes
        .checkpoint_records(super::super::super::intent_digest)
        .into_iter()
        .find(|record| record.responsibility_id == original_unknown)
        .expect("original None checkpoint");
    let now = Instant::now();
    for source in [valid, unpersisted, unleased, mismatched, purge_source] {
        writes
            .retirement_checks
            .insert((Arc::from(bucket.as_str()), source), (now, true));
    }
    let storage = Arc::new(RetirementStorage::new(Vec::new(), Duration::ZERO));
    let manager = HealManager::new_without_root_recovery_for_test(storage.clone(), None);
    check_retirement_once(&mut writes, &manager).await;
    assert_eq!(writes.retirement_checks.len(), 1);
    assert!(writes.retirement_checks.contains_key(&(Arc::from(bucket.as_str()), valid)));
    assert!(storage.calls().is_empty(), "the only eligible generation uses its sticky true cache");
    assert_eq!(
        take_mrf_verified_repair_events_for(&bucket),
        vec![expected_event(&writes.entries[&valid_key], valid)]
    );
    writes.entries.remove(&valid_key);
    check_retirement_once(&mut writes, &manager).await;
    assert!(
        writes.retirement_checks.is_empty(),
        "None and ineligible entries cannot keep an old cache generation alive"
    );
    writes
        .entries
        .get_mut(&unpersisted_key)
        .expect("activate persisted source")
        .persisted = true;
    check_retirement_once(&mut writes, &manager).await;
    assert_eq!(storage.calls().len(), 1, "a newly eligible source needs a real retirement lookup");
    assert_eq!(storage.calls()[0].bucket, bucket);
    assert_eq!(storage.calls()[0].incarnation, unpersisted);
    assert_eq!(
        writes
            .checkpoint_records(super::super::super::intent_digest)
            .into_iter()
            .find(|record| record.responsibility_id == original_unknown),
        Some(unknown_before)
    );
}

#[tokio::test(start_paused = true)]
async fn retirement_cancellation_cannot_publish_an_unfinished_retirement() {
    let bucket = format!("retirement-cancel-{}", Uuid::new_v4());
    let mut writes = PartialWrites::default();
    admit(&mut writes, &bucket, "object", Some(Uuid::new_v4()), true);
    let original = writes.checkpoint_records(super::super::super::intent_digest);
    let storage = Arc::new(RetirementStorage::new(Vec::new(), Duration::from_secs(3)));
    storage.result.store(1, Ordering::Relaxed);
    let manager = HealManager::new_without_root_recovery_for_test(storage.clone(), None);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), check_retirement_once(&mut writes, &manager))
            .await
            .is_err()
    );
    assert_eq!(storage.calls().len(), 1);
    assert!(writes.retirement_checks.values().all(|(_, retired)| !retired));
    assert!(take_mrf_verified_repair_events_for(&bucket).is_empty());
    assert_eq!(writes.checkpoint_records(super::super::super::intent_digest), original);
}

#[tokio::test(start_paused = true)]
async fn held_absence_probe_rotates_due_keys_and_rejects_a_superseded_lease() {
    let bucket = format!("held-probe-{}", Uuid::new_v4());
    let source = Uuid::new_v4();
    let mut writes = PartialWrites::default();
    let first = admit(&mut writes, &bucket, "first", Some(source), true);
    tokio::time::advance(Duration::from_secs(1)).await;
    let second = admit(&mut writes, &bucket, "second", Some(source), true);
    let uncommitted = admit(&mut writes, &bucket, "uncommitted", Some(source), false);
    for key in [&first, &second, &uncommitted] {
        let entry = writes.entries.get_mut(key).expect("retained entry");
        writes.index.transition(
            entry,
            ResponsibilityState::HeldUnverifiedLegacy {
                bucket_incarnation_id: source,
                since_ms: 0,
            },
        );
    }
    let now = Instant::now();
    let backlog = writes.held_absence_backlog(now);
    assert_eq!(backlog.due, 2, "both persisted held entries are due");
    assert_eq!(
        backlog.oldest_due.map(|due| now.saturating_duration_since(due)),
        Some(Duration::from_secs(1)),
        "the first held entry became due one second before the second"
    );
    assert!(writes.plan_maintenance(false, false).1.is_none());
    let old = writes.plan_maintenance(false, true).1.expect("oldest due hold");
    assert_eq!(old.object.as_ref(), "first");
    assert_eq!(
        writes.held_absence_backlog(Instant::now()).due,
        1,
        "the selected key is rechecked after the one-minute delay"
    );
    let next = writes.plan_maintenance(false, true).1.expect("second due hold");
    assert_eq!(next.object.as_ref(), "second");
    assert!(writes.plan_maintenance(false, true).1.is_none());
    assert_eq!(writes.held_absence_backlog(Instant::now()).due, 0);

    let mut replacement = writes.entries[&first].intent.clone();
    replacement.lease = None;
    writes
        .admit_with_source_incarnation(replacement, Some(source), 256, usize::MAX)
        .expect("admit new write");
    writes.mark_persisted();
    assert!(
        !writes.note_held_absence_proof(old),
        "an older incarnation lease cannot clear a new write"
    );
    assert!(writes.note_held_absence_proof(next.clone()));
    let events = take_mrf_verified_repair_events_for(&bucket);
    assert_eq!(events.len(), 1);
    assert!(next.is_proven_by(&events[0]));
    assert_eq!(writes.depth(), 3, "proof recording precedes durable discharge");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn stalled_retirement_lookup_does_not_delay_durable_admission() {
    use super::super::super::{MrfDurableSubmission, run_mrf_consumer_with_stop};
    use tokio::sync::{mpsc, oneshot};

    let _env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("mrf_retirement_ack")
        .build()
        .await;
    let storage = Arc::new(RetirementStorage::new(Vec::new(), Duration::from_secs(60)));
    let manager = Arc::new(HealManager::new_without_root_recovery_for_test(storage.clone(), None));
    let (_best_effort, hints) = mpsc::channel(1);
    let (durable, submissions) = mpsc::channel(2);
    let (_lifecycle, commands) = mpsc::channel(1);
    let stop = tokio_util::sync::CancellationToken::new();
    let worker = tokio::spawn(run_mrf_consumer_with_stop(manager, hints, submissions, commands, Some(stop.clone())));

    let source = Uuid::new_v4();
    let submit = |object| {
        let (response, receipt) = oneshot::channel();
        (
            MrfDurableSubmission {
                intent: intent(object),
                source_bucket_incarnation_id: Some(source),
                response,
            },
            receipt,
        )
    };

    let (first, first_receipt) = submit("first-ack");
    durable.send(first).await.expect("enqueue first durable write");
    tokio::time::timeout(Duration::from_secs(3), first_receipt)
        .await
        .expect("first checkpoint receipt deadline")
        .expect("consumer receipt")
        .expect("first checkpoint");
    tokio::time::timeout(Duration::from_secs(3), storage.started.notified())
        .await
        .expect("the background retirement lookup must actually start");

    let (second, second_receipt) = submit("second-ack");
    durable
        .send(second)
        .await
        .expect("enqueue another durable write during the stalled lookup");
    let second_result = tokio::time::timeout(Duration::from_secs(3), second_receipt).await;
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(3), worker)
        .await
        .expect("shutdown must cancel the outstanding read")
        .expect("consumer joins");
    second_result
        .expect("the pending retirement lookup cannot block the checkpoint")
        .expect("consumer receipt")
        .expect("second checkpoint");
    assert_eq!(storage.calls().len(), 1, "one retirement lookup can be in flight");
}

#[tokio::test(start_paused = true)]
async fn legacy_generation_unknown_retires_when_the_observed_generation_is_deleted() {
    let bucket = format!("retirement-legacy-{}", Uuid::new_v4());
    let observed = Uuid::new_v4();
    let mut writes = PartialWrites::default();
    let key = admit(&mut writes, &bucket, "legacy-object", None, true);
    let entry = writes.entries.get_mut(&key).expect("retained legacy fixture");
    let responsibility_id = entry.responsibility_id;
    writes.index.transition(
        entry,
        ResponsibilityState::LegacyGenerationUnknown {
            observed_bucket_incarnation_id: observed,
            detected_at_ms: 17,
        },
    );
    let storage = Arc::new(RetirementStorage::new(Vec::new(), Duration::ZERO));
    storage.result.store(1, Ordering::Relaxed);
    let manager = HealManager::new_without_root_recovery_for_test(storage.clone(), None);

    check_retirement_once(&mut writes, &manager).await;

    assert_eq!(storage.calls().len(), 1);
    assert_eq!(storage.calls()[0].bucket, bucket);
    assert_eq!(
        storage.calls()[0].incarnation,
        observed,
        "an entry without a bound source retires against the generation the identity probe observed"
    );
    let events = take_mrf_verified_repair_events_for(&bucket);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].bucket_incarnation_id, observed);
    let mut anchors: Vec<_> = writes.anchors().cloned().collect();
    assert_eq!(anchors.len(), 1, "the retiring entry gains an exact absence anchor");
    let anchor = anchors[0].clone();
    assert_eq!(consume_verified_mrf_repair_events(&mut anchors, &events), 1);
    let now = unix_now_ms();
    let proved = HashMap::from([(anchor, events[0].disposition)]);
    assert!(writes.discharge_proved(&proved, now));
    assert_eq!(writes.depth(), 0, "the deleted observed generation discharges the legacy responsibility");
    assert!(
        writes
            .management_history
            .diagnostics(responsibility_id, now)
            .terminal
            .is_none()
    );

    use crate::heal::mrf_queue::management::{HistoryRecords, ManagementHistory};
    let owner = Uuid::new_v4();
    let bytes = writes
        .management_history
        .candidate(now)
        .expect("retirement evidence staged")
        .encode(owner, 1)
        .expect("encode companion");
    let mut replay = ManagementHistory::default();
    replay.restore(HistoryRecords::decode(&bytes, owner, 1));
    let terminal = replay
        .diagnostics(responsibility_id, now)
        .terminal
        .expect("retirement evidence after replay");
    assert_eq!(terminal.state, "scope_retired");
}
