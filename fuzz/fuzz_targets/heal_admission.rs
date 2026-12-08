#![no_main]

//! Exercise the real background repair queue with arbitrary sequences of
//! cleanup submissions, cancelled fallback waits, and processor receives.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::io::ErrorKind;
use std::pin::pin;
use std::task::Poll;

use libfuzzer_sys::fuzz_target;
use rustfs_common::mrf_channel::{
    MrfDurableRepairAnchor, MrfIngressResult, MrfIntent, MrfKind, MrfScope, MrfVerifiedRepairDisposition, MrfVerifiedRepairEvent,
    consume_verified_mrf_repair_events, try_rearm_mrf_replay_intent,
};
use rustfs_heal_contracts::heal_channel::{
    BestEffortHealReceiver, HealChannelRequest, enqueue_best_effort_heal_request, init_heal_channels_with_best_effort,
    send_best_effort_heal_request,
};
use tokio::runtime::{Builder, Runtime};
use uuid::Uuid;

fn check_absence_receipts(input: &[u8]) {
    let incarnation = Uuid::from_u128(1);
    let mut intent = MrfIntent {
        bucket: "fuzz-bucket".into(),
        object: "unversioned-key".into(),
        version_id: None,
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
        disposition: MrfVerifiedRepairDisposition::AuthoritativelyAbsent,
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

thread_local! {
    static HARNESS: RefCell<(Runtime, BestEffortHealReceiver)> = RefCell::new({
        let runtime = Builder::new_current_thread().enable_time().build().expect("build timer runtime");
        let (_, _, receiver) = init_heal_channels_with_best_effort().expect("initialize the process-local queue");
        (runtime, receiver)
    });
}

fuzz_target!(|input: &[u8]| {
    check_absence_receipts(input);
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
