#![no_main]

//! Exercise the real background repair queue with arbitrary sequences of
//! cleanup submissions, cancelled fallback waits, and processor receives.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::io::ErrorKind;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use libfuzzer_sys::fuzz_target;
use rustfs_common::mrf_channel::{
    MrfDurableRepairAnchor, MrfIngressResult, MrfIntent, MrfKind, MrfScope, MrfVerifiedRepairDisposition, MrfVerifiedRepairEvent,
    consume_verified_mrf_repair_events, try_rearm_mrf_replay_intent,
};
use rustfs_heal_contracts::heal_channel::{
    BestEffortHealReceiver, HealChannelRequest, enqueue_best_effort_heal_request, init_heal_channels_with_best_effort,
    send_best_effort_heal_request,
};
use rustfs_heal_contracts::read_quorum::ReadQuorumWindow;
use tokio::runtime::{Builder, Runtime};
use tokio::time::Instant;
use uuid::Uuid;

fn check_durable_receipts(input: &[u8], disposition: MrfVerifiedRepairDisposition, version_id: Option<[u8; 16]>) {
    let incarnation = Uuid::from_u128(1);
    let mut intent = MrfIntent {
        bucket: "fuzz-bucket".into(),
        object: "unversioned-key".into(),
        version_id,
        kind: MrfKind::PartialWrite,
        scope: Some(MrfScope {
            pool_index: 0,
            set_index: 0,
        }),
        delete_marker_purge: None,
        lease: None,
        enqueued_at_ms: 0,
        attempts: 0,
    };
    assert_eq!(try_rearm_mrf_replay_intent(&mut intent), MrfIngressResult::Enqueued);
    let original = MrfDurableRepairAnchor::from_intent(&intent, incarnation).expect("exact original intent");
    intent.lease = None;
    assert_eq!(try_rearm_mrf_replay_intent(&mut intent), MrfIngressResult::Enqueued);
    let successor = MrfDurableRepairAnchor::from_intent(&intent, incarnation).expect("same key with a fresh lease");
    assert_ne!(original.lease, successor.lease);

    let exact = MrfVerifiedRepairEvent {
        kind: original.kind,
        bucket: original.bucket.clone(),
        object: original.object.clone(),
        version_id: original.version_id,
        scope: original.scope,
        delete_marker_purge: None,
        lease: Some(original.lease),
        bucket_incarnation_id: incarnation,
        disposition,
    };
    let mut pending = vec![original, successor.clone()];
    let mut original_pending = true;
    for byte in input.iter().take(64) {
        let variant = byte % 10;
        let mut receipt = exact.clone();
        match variant {
            0 => {}
            1 => receipt.lease = None,
            2 => receipt.bucket_incarnation_id = Uuid::from_u128(2),
            3 => receipt.scope = None,
            4 => {
                receipt.scope = Some(MrfScope {
                    pool_index: 1,
                    set_index: 0,
                })
            }
            5 => {
                receipt.scope = Some(MrfScope {
                    pool_index: 0,
                    set_index: 1,
                })
            }
            6 => receipt.version_id = Some([1; 16]),
            7 => receipt.object = "different-key".into(),
            8 => receipt.bucket = "different-bucket".into(),
            _ => receipt.kind = MrfKind::MetadataCorruption,
        }
        let should_discharge = variant == 0 && original_pending;
        assert_eq!(
            consume_verified_mrf_repair_events(&mut pending, &[receipt.clone(), receipt]),
            usize::from(should_discharge)
        );
        original_pending &= !should_discharge;
        assert_eq!(pending.len(), 1 + usize::from(original_pending));
        assert_eq!(pending.last(), Some(&successor), "the old proof must preserve the new lease");
    }
}

// #11068: compare the real replay selector with a healthy-first, one-standby-per-set oracle.
#[cfg(feature = "heal")]
fn check_partial_write_replay(input: &[u8]) {
    use std::collections::HashSet;
    use std::sync::Arc;

    let [budget, cooled, occupied, keys @ ..] = input else { return };
    let limit = usize::from(budget % 17);
    let known = occupied & 0x80 == 0;
    let mut cooling = HashSet::new();
    let mut owners = HashSet::new();
    let mut intents = Vec::new();
    let mut healthy = Vec::new();
    let mut waiting = Vec::new();
    let mut reserved = *occupied;
    for (index, byte) in keys.iter().take(32).enumerate() {
        let slot = byte & 3;
        let bit = 1_u8 << slot;
        let scope = MrfScope {
            pool_index: u32::from(slot / 2),
            set_index: u32::from(slot % 2),
        };
        let object: Arc<str> = format!("key-{index}").into();
        let intent = MrfIntent {
            bucket: "replay".into(),
            object: object.clone(),
            version_id: None,
            kind: MrfKind::PartialWrite,
            scope: Some(scope),
            delete_marker_purge: None,
            lease: None,
            enqueued_at_ms: 0,
            attempts: 0,
        };
        if occupied & bit != 0 {
            let mut owner = intent.clone();
            owner.object = format!("running-{slot}").into();
            assert_eq!(try_rearm_mrf_replay_intent(&mut owner), MrfIngressResult::Enqueued);
            owners.insert(MrfDurableRepairAnchor::from_intent(&owner, Uuid::from_u128(1)).expect("active repair"));
        }
        if cooled & bit == 0 {
            healthy.push(object);
        } else {
            cooling.insert((usize::from(slot / 2), usize::from(slot % 2)));
            if known && reserved & bit == 0 {
                waiting.push(object);
                reserved |= bit;
            }
        }
        intents.push(intent);
    }
    let depth = intents.len();
    let (selected, retained) =
        rustfs_heal::heal::mrf_queue::probe_partial_write_replay(intents, limit, &cooling, known.then_some(&owners))
            .expect("bounded valid intents");
    healthy.extend(waiting);
    healthy.truncate(limit);
    assert_eq!(selected, healthy);
    assert_eq!(retained, depth, "selection cannot discharge a responsibility");
}

fn check_read_quorum_window(input: &[u8]) {
    let mut now = Instant::now();
    let mut windows: [Option<ReadQuorumWindow>; 2] = [None, None];
    let mut first = [None; 2];
    let mut until = [None; 2];
    let mut cooled = [None; 2];
    for &[flags, step] in input.as_chunks::<2>().0.iter().take(256) {
        let slot = usize::from(flags & 1);
        let key = if flags & 2 == 0 { "a" } else { "b" };
        let bucket = if flags & 4 == 0 { "left" } else { "right" };
        // Exercise the short failure gaps and both sides of the 2 s deadline.
        let delta_ms = match flags >> 4 {
            8 => 6,
            9 => 17,
            10 => 1999,
            11 => 2000,
            12 => 2001,
            _ => u64::from(step) * 10,
        };
        now += Duration::from_millis(delta_ms);
        if flags & 8 == 0 {
            if let Some(window) = &mut windows[slot] {
                window.observe_failure(bucket, key, now);
            } else {
                windows[slot] = Some(ReadQuorumWindow::first_failure(bucket, key, now));
            }
            if until[slot].is_none_or(|deadline| deadline <= now) {
                first[slot] = Some((bucket, key));
                cooled[slot] = None;
                until[slot] = Some(now + Duration::from_secs(2));
            } else if cooled[slot].is_none() && first[slot] != Some((bucket, key)) {
                until[slot] = Some(now + Duration::from_secs(2));
                cooled[slot] = until[slot];
            }
        }
        for (window, expected) in windows.iter().zip(cooled) {
            let observed = window.as_ref().and_then(|window| window.cooling_until(now));
            assert_eq!(observed, expected.filter(|deadline| *deadline > now));
        }
    }
}

thread_local! {
    static HARNESS: RefCell<(Runtime, BestEffortHealReceiver)> = RefCell::new({
        let runtime = Builder::new_current_thread().enable_time().build().expect("build timer runtime");
        let (_, _, receiver) = init_heal_channels_with_best_effort().expect("initialize the process-local queue");
        (runtime, receiver)
    });
}

#[cfg(feature = "core")]
fn check_replacement_rearm(input: &[u8]) {
    use rustfs_heal::heal::resume::{ReplacementPhase, ReplacementTargetIdentity, ResumeState};

    let id = Uuid::from_u128(1).to_string();
    let mut state = ResumeState::new(id.clone(), "erasure_set".into(), "pool_0_set_0".into(), vec![]);
    state.replacement_generation = Some(id);
    state.replacement_phase = ReplacementPhase::Rebuilding;
    state.replacement_execution_protocol = 1;
    state.replacement_targets = vec!["target-a".into()];
    state.replacement_target_identities = vec![ReplacementTargetIdentity {
        endpoint: "target-a".into(),
        canonical_path: "/mount/a".into(),
        physical_device_ids: vec!["device-a".into()],
        filesystem_identity: "1:2:3".into(),
    }];
    state.max_retries = 3;
    state.retry_count = 3;
    state.error_message = Some("Heal task timeout".into());
    assert!(state.legacy_replacement_timeout_can_rearm_for_test());
    assert!(state.exhausted_rebuild_can_rearm_for_test());
    state.error_message = Some("replacement recovery retry budget exhausted".into());
    assert!(!state.legacy_replacement_timeout_can_rearm_for_test());
    assert!(state.exhausted_rebuild_can_rearm_for_test());
    state.error_message = Some("Heal task timeout".into());

    if let Some((&mutation, input)) = input.split_first() {
        let mut mounted = state.replacement_target_identities.clone();
        mounted[0].filesystem_identity = "9:2:3".into();
        assert!(state.timeout_remount_matches_for_test(&mounted));
        match mutation % 7 {
            0 => mounted[0].endpoint.push('b'),
            1 => mounted[0].canonical_path.push('b'),
            2 => mounted[0].physical_device_ids.clear(),
            3 => mounted.clear(),
            4 => mounted.push(mounted[0].clone()),
            5 => mounted[0].filesystem_identity = "9:2:4".into(),
            _ => {
                let raw = String::from_utf8_lossy(&input[..input.len().min(80)]);
                mounted[0].filesystem_identity = raw.into_owned();
                let valid = mounted[0]
                    .filesystem_identity
                    .strip_suffix(":2:3")
                    .is_some_and(|prefix| prefix.parse::<u64>().is_ok_and(|id| id != 0 && id.to_string() == prefix));
                assert_eq!(state.timeout_remount_matches_for_test(&mounted), valid);
                mounted[0].filesystem_identity.push(':');
            }
        }
        assert!(!state.timeout_remount_matches_for_test(&mounted));
        match mutation % 11 {
            0 => {
                let text = String::from_utf8_lossy(&input[..input.len().min(256)]);
                if text == "Heal task timeout" {
                    return;
                }
                state.error_message = Some(text.into_owned());
            }
            1 => state.replacement_phase = ReplacementPhase::Intent,
            2 => state.replacement_phase = ReplacementPhase::Abandoned,
            3 => state.completed = true,
            4 => state.replacement_generation = Some(Uuid::from_u128(2).to_string()),
            5 => state.replacement_execution_protocol = 0,
            6 => state.retry_count = 2,
            7 => state.max_retries = 0,
            8 => state.replacement_target_identities[0].endpoint = "other-target".into(),
            9 => {
                state.replacement_targets.push(state.replacement_targets[0].clone());
                state
                    .replacement_target_identities
                    .push(state.replacement_target_identities[0].clone());
            }
            _ => state.set_disk_id = "malformed-set".into(),
        }
        assert!(!state.legacy_replacement_timeout_can_rearm_for_test());
        // Only the error text can vary for an administrator's explicit retry.
        assert_eq!(state.exhausted_rebuild_can_rearm_for_test(), mutation % 11 == 0);
    }
}

fuzz_target!(|input: &[u8]| {
    #[cfg(feature = "heal")]
    check_partial_write_replay(input);
    #[cfg(feature = "core")]
    {
        check_replacement_rearm(input);
        rustfs_fuzz::fuzz_mrf_startup_replay_recovery(input);
        rustfs_fuzz::fuzz_startup_latch_recovery(input);
    }
    check_durable_receipts(input, MrfVerifiedRepairDisposition::AuthoritativelyAbsent, None);
    check_durable_receipts(
        input,
        MrfVerifiedRepairDisposition::VerifiedHealthy,
        input.first().filter(|byte| **byte & 1 != 0).map(|_| [2; 16]),
    );
    check_read_quorum_window(input);
    HARNESS.with_borrow_mut(|(runtime, receiver)| {
        runtime.block_on(async {
            let mut pending = VecDeque::new();
            let capacity = receiver.max_capacity();
            assert_eq!(capacity, 127, "budget includes one additional in-flight admission");
            for (seq, op) in input.iter().take(2048).enumerate() {
                if op % 4 == 0 {
                    if let Some((id, had_reply)) = pending.pop_front() {
                        let command = receiver.try_recv().expect("accepted repair remains queued");
                        assert_eq!(command.request.id, id);
                        assert_eq!(command.response_tx.is_some(), had_reply);
                        if let Some(reply) = command.response_tx {
                            assert!(reply.is_closed(), "abandoned wait must release its reply");
                        }
                    } else {
                        assert!(matches!(receiver.try_recv(), Err(tokio::sync::mpsc::error::TryRecvError::Empty)));
                    }
                    continue;
                }

                let id = seq.to_string();
                let request = HealChannelRequest {
                    id: id.clone(),
                    bucket: "fuzz-bucket".to_owned(),
                    object_prefix: Some(op.to_string()),
                    ..Default::default()
                };
                let has_room = pending.len() < capacity;
                let cancelled_wait = op % 4 == 1;
                if cancelled_wait {
                    let mut send = pin!(send_best_effort_heal_request(request));
                    let first_poll = poll_fn(|cx| Poll::Ready(send.as_mut().poll(cx))).await;
                    if has_room {
                        assert!(first_poll.is_pending());
                    } else {
                        assert!(matches!(first_poll, Poll::Ready(Err(err)) if err.kind() == ErrorKind::WouldBlock));
                    }
                } else {
                    let result = enqueue_best_effort_heal_request(request);
                    if has_room {
                        result.expect("queue has capacity");
                    } else {
                        assert_eq!(result.expect_err("queue is full").kind(), ErrorKind::WouldBlock);
                    }
                }
                if has_room {
                    pending.push_back((id, cancelled_wait));
                }
            }

            for (id, had_reply) in pending {
                let command = receiver.try_recv().expect("drain accepted repair");
                assert_eq!(command.request.id, id);
                assert_eq!(command.response_tx.is_some(), had_reply);
                if let Some(reply) = command.response_tx {
                    assert!(reply.is_closed());
                }
            }
            assert!(matches!(receiver.try_recv(), Err(tokio::sync::mpsc::error::TryRecvError::Empty)));
        });
    });
});
