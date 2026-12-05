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
use rustfs_heal_contracts::heal_channel::{
    BestEffortHealReceiver, HealChannelRequest, enqueue_best_effort_heal_request, init_heal_channels_with_best_effort,
    send_best_effort_heal_request,
};
use tokio::runtime::{Builder, Runtime};

thread_local! {
    static HARNESS: RefCell<(Runtime, BestEffortHealReceiver)> = RefCell::new({
        let runtime = Builder::new_current_thread().enable_time().build().expect("build timer runtime");
        let (_, _, receiver) = init_heal_channels_with_best_effort().expect("initialize the process-local queue");
        (runtime, receiver)
    });
}

fuzz_target!(|input: &[u8]| {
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
