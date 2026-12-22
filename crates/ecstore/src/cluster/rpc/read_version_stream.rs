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

use super::spawn_background_monitor;
use crate::cluster::rpc::client::{
    peer_authenticated_boot_epoch_for_addr, probe_authenticated_peer_boot_epoch_for_addr, read_stream_client,
};
use crate::disk::error::{DiskError, Result};
use rustfs_common::{GrpcConnectionSnapshot, GrpcConnectionState};
use rustfs_protos::{
    READ_STREAM_LIFETIME, READ_STREAM_VERSION, ReadStreamMode,
    proto_gen::node_service::{
        ReadVersionRequest, ReadVersionResponse, ReadVersionStreamRequest, ReadVersionStreamResponse,
        read_version_stream_response::Result as Outcome,
    },
};
use rustfs_tls_runtime::{TlsGeneration, load_global_outbound_tls_generation};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{
    sync::{Mutex, Semaphore, SemaphorePermit, mpsc, oneshot},
    time::Instant,
};
use tokio_stream::{Stream, StreamExt, wrappers::ReceiverStream};
use tonic::{Code, Status};
use uuid::Uuid;

// Only scoped around the selected foreground GET disk future. The same
// DiskAPI method also serves repair, delete and commit-time reads.
tokio::task_local! {
    pub(crate) static GET_MODE: ReadStreamMode;
}

// Reserve the maximum response size per outstanding item (8 MiB per peer,
// 64 MiB across peers). A dropped caller cannot free a dispatched slot.
const WINDOW: usize = 32;
// Absorb a short burst without turning the peer queue into a second RPC timeout.
const QUEUE_WAIT: Duration = Duration::from_millis(2);
const FORCED_QUEUE_WAIT: Duration = Duration::from_millis(100);
static GLOBAL: Semaphore = Semaphore::const_new(256);
// Limit queued callers without reserving any additional response slots.
static ADMISSION_WAITERS: Semaphore = Semaphore::const_new(256);
const IDLE: Duration = Duration::from_secs(60);
// The request body may close just before the server's final HTTP/2 trailers.
const TRAILER_GRACE: Duration = Duration::from_millis(100);

#[derive(Debug, Default)]
pub(super) struct PeerReads {
    session: Mutex<Option<Arc<Session>>>,
}

#[derive(Debug)]
struct Session {
    sender: Option<mpsc::Sender<Call>>,
    connection: GrpcConnectionState,
    snapshot: GrpcConnectionSnapshot,
    epoch: Option<Uuid>,
    tls: TlsGeneration,
    expires: Instant,
}

fn is_tls_retirement(status: &Status) -> bool {
    status.code() == Code::Aborted && status.message() == rustfs_protos::READ_STREAM_TLS_RETIRED
}

fn handshake_error(status: Status, epoch: Option<Uuid>) -> DiskError {
    if epoch.is_some() && is_tls_retirement(&status) {
        DiskError::DiskOngoingReq
    } else {
        status.into()
    }
}

fn check_handshake(frame: std::result::Result<Option<ReadVersionStreamResponse>, Status>, epoch: Option<Uuid>) -> Result<()> {
    let frame = frame.map_err(|status| handshake_error(status, epoch))?;
    if let (
        Some(_),
        Some(ReadVersionStreamResponse {
            request_id: 0,
            result: Some(outcome),
        }),
    ) = (epoch, frame)
    {
        match outcome {
            Outcome::ReadyVersion(READ_STREAM_VERSION) => return Ok(()),
            Outcome::Busy(true) => return Err(DiskError::DiskOngoingReq),
            _ => {}
        }
    }
    Err(Status::failed_precondition("invalid read stream handshake").into())
}

impl Session {
    fn current(&self, addr: &str) -> bool {
        Instant::now() < self.expires
            && !self.connection.transport_closed()
            && self.connection.snapshot() == Some(self.snapshot)
            && self.tls == load_global_outbound_tls_generation()
            && self.epoch == peer_authenticated_boot_epoch_for_addr(addr)
            && self.sender.as_ref().is_none_or(|sender| !sender.is_closed())
    }

    async fn connect(addr: &str, budget: Duration) -> Result<Self> {
        let tls = load_global_outbound_tls_generation();
        if peer_authenticated_boot_epoch_for_addr(addr).is_none() {
            probe_authenticated_peer_boot_epoch_for_addr(addr, budget).await;
        }
        let (mut client, connection) = read_stream_client(addr).await?;
        let epoch = peer_authenticated_boot_epoch_for_addr(addr);
        let started = Instant::now();
        let (wire, outbound) = mpsc::channel(WINDOW);
        let response = client.read_version_stream(ReceiverStream::new(outbound)).await;
        let snapshot = connection
            .snapshot()
            .ok_or_else(|| Status::unavailable("read stream not connected"))?;
        let sender = match response {
            Err(status) if status.code() == Code::Unimplemented => None,
            Err(status) => return Err(handshake_error(status, epoch)),
            Ok(response) => {
                let mut inbound = response.into_inner();
                check_handshake(inbound.message().await, epoch)?;
                let (tx, rx) = mpsc::channel(WINDOW);
                spawn_background_monitor(tracing::Span::none(), drive(rx, wire, inbound));
                Some(tx)
            }
        };
        let expires = started
            + if sender.is_some() {
                READ_STREAM_LIFETIME - Duration::from_secs(5)
            } else {
                IDLE
            };
        Ok(Self {
            sender,
            connection,
            snapshot,
            epoch,
            tls,
            expires,
        })
    }
}

struct Call {
    frame: ReadVersionStreamRequest,
    queued: Instant,
    deadline: Instant,
    pending: Pending,
}

struct Pending {
    tx: oneshot::Sender<std::result::Result<Outcome, Status>>,
    _permit: SemaphorePermit<'static>,
}

struct ActiveSession;
impl Drop for ActiveSession {
    fn drop(&mut self) {
        metrics::gauge!("rustfs_read_version_stream_active").decrement(1.0);
        event("closed");
    }
}

fn event(name: &'static str) {
    metrics::counter!("rustfs_read_version_stream_total", "event" => name).increment(1);
}

fn fallback(mode: ReadStreamMode, reason: &'static str, error: DiskError) -> Result<Option<ReadVersionResponse>> {
    if mode == ReadStreamMode::Auto {
        metrics::counter!("rustfs_read_version_stream_fallback_total", "reason" => reason).increment(1);
        Ok(None)
    } else {
        metrics::counter!("rustfs_read_version_stream_rejected_total", "reason" => reason).increment(1);
        Err(error)
    }
}

impl PeerReads {
    pub(super) async fn read(
        &self,
        addr: &str,
        mode: ReadStreamMode,
        request: ReadVersionRequest,
        deadline: Instant,
    ) -> Result<Option<ReadVersionResponse>> {
        if !addr.starts_with("https://") {
            return fallback(mode, "plaintext", DiskError::UnsupportedDisk);
        }
        let frame = ReadVersionStreamRequest {
            request_id: u64::MAX,
            request: Some(request),
            timeout_ms: u32::MAX,
        };
        if !frame.fits_stream() {
            return fallback(mode, "request_size", DiskError::UnsupportedDisk);
        }
        let queued = Instant::now();
        // Auto can take the unary path. Forced streaming needs enough time
        // for a full window to drain. Both waits share the same budget.
        let limit = if mode == ReadStreamMode::On {
            FORCED_QUEUE_WAIT
        } else {
            QUEUE_WAIT
        };
        let until = queued + limit.min(deadline.saturating_duration_since(queued) / 2);
        // Only one caller establishes the session. Neither the handshake nor
        // its waiters may hold response capacity needed by unrelated peers.
        let mut slot = if let Ok(slot) = self.session.try_lock() {
            slot
        } else {
            let Ok(_waiter) = ADMISSION_WAITERS.try_acquire() else {
                return fallback(mode, "connecting", DiskError::DiskOngoingReq);
            };
            match tokio::time::timeout_at(until, self.session.lock()).await {
                Ok(slot) => slot,
                Err(_) => return fallback(mode, "connecting", DiskError::DiskOngoingReq),
            }
        };
        if !slot.as_ref().is_some_and(|s| s.current(addr)) {
            let now = Instant::now();
            let budget = deadline.saturating_duration_since(now).min(Duration::from_secs(3));
            let session = match tokio::time::timeout_at(now + budget, Session::connect(addr, budget)).await {
                Err(_) => return Err(DiskError::Timeout),
                Ok(Err(DiskError::DiskOngoingReq)) => return fallback(mode, "session_busy", DiskError::DiskOngoingReq),
                Ok(result) => result?,
            };
            *slot = Some(Arc::new(session));
        }
        let session = slot.as_ref().cloned().ok_or(DiskError::UnsupportedDisk)?;
        drop(slot);
        let Some(sender) = session.sender.as_ref() else {
            return fallback(mode, "unsupported", DiskError::UnsupportedDisk);
        };
        metrics::histogram!("rustfs_read_version_stream_queue_depth").record((WINDOW - sender.capacity()) as f64);
        // Reserve the peer slot first. A full peer cannot pin GLOBAL, even
        // when the remote reader stops consuming the response stream.
        let reservation = match sender.try_reserve() {
            Ok(reservation) => reservation,
            Err(mpsc::error::TrySendError::Closed(_)) => return Err(Status::unavailable("read stream closed").into()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                let Ok(_waiter) = ADMISSION_WAITERS.try_acquire() else {
                    return fallback(mode, "queue", DiskError::DiskOngoingReq);
                };
                event("queue_wait");
                match tokio::time::timeout_at(until, sender.reserve()).await {
                    Ok(Ok(reservation)) if Instant::now() < until => {
                        event("queue_admitted");
                        reservation
                    }
                    Ok(Err(_)) => return Err(Status::unavailable("read stream closed").into()),
                    _ => return fallback(mode, "queue", DiskError::DiskOngoingReq),
                }
            }
        };
        let permit = if let Ok(permit) = GLOBAL.try_acquire() {
            permit
        } else {
            let Ok(_waiter) = ADMISSION_WAITERS.try_acquire() else {
                return fallback(mode, "node_busy", DiskError::DiskOngoingReq);
            };
            event("node_wait");
            match tokio::time::timeout_at(until, GLOBAL.acquire()).await {
                Ok(Ok(permit)) if Instant::now() < until => permit,
                _ => return fallback(mode, "node_busy", DiskError::DiskOngoingReq),
            }
        };
        if !session.current(addr) {
            return Err(Status::unavailable("read stream generation changed").into());
        }
        if Instant::now() >= deadline {
            return Err(DiskError::Timeout);
        }
        let (tx, rx) = oneshot::channel();
        reservation.send(Call {
            frame,
            queued,
            deadline,
            pending: Pending { tx, _permit: permit },
        });
        match tokio::time::timeout_at(deadline, rx)
            .await
            .map_err(|_| DiskError::Timeout)?
            .map_err(|_| Status::unavailable("read stream closed"))??
        {
            Outcome::Response(response) => Ok(Some(response)),
            Outcome::TooLarge(true) => fallback(mode, "response_size", DiskError::UnsupportedDisk),
            Outcome::Busy(true) => {
                event("busy");
                Err(DiskError::DiskOngoingReq)
            }
            Outcome::TimedOut(true) => Err(DiskError::Timeout),
            _ => Err(Status::data_loss("invalid read stream response").into()),
        }
    }
}

async fn drive(
    mut calls: mpsc::Receiver<Call>,
    wire: mpsc::Sender<ReadVersionStreamRequest>,
    mut inbound: impl Stream<Item = std::result::Result<ReadVersionStreamResponse, Status>> + Unpin,
) {
    metrics::gauge!("rustfs_read_version_stream_active").increment(1.0);
    let _active = ActiveSession;
    event("opened");
    let mut pending = HashMap::<u64, Pending>::with_capacity(WINDOW);
    let mut sequence = 0_u64;
    let mut accepting = true;
    let mut unsent = None;
    let error = loop {
        let timer = match &unsent {
            Some((_, deadline)) => tokio::time::sleep_until(*deadline),
            None => tokio::time::sleep(IDLE),
        };
        tokio::select! {
            biased;
            response = inbound.next() => {
                let frame = match response {
                    Some(Ok(frame)) => frame,
                    Some(Err(status)) => break status,
                    None => break Status::unavailable("read stream EOF"),
                };
                let Some(result @ (Outcome::Response(_) | Outcome::TooLarge(true) | Outcome::Busy(true) | Outcome::TimedOut(true))) = frame.result else {
                    event("protocol_error");
                    break Status::data_loss("invalid read stream outcome");
                };
                let Some(item) = pending.remove(&frame.request_id) else {
                    event("protocol_error");
                    break Status::data_loss("unmatched read stream response");
                };
                event("response");
                if item.tx.send(Ok(result)).is_err() {
                    event("late");
                }
            }
            call = calls.recv(), if accepting && pending.len() < WINDOW => {
                let Some(mut call) = call else {
                    accepting = false;
                    if pending.is_empty() { return; }
                    continue;
                };
                if call.pending.tx.is_closed() {
                    event("cancelled");
                    continue;
                }
                let remaining = call.deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    let _ = call.pending.tx.send(Ok(Outcome::Busy(true)));
                    continue;
                }
                let Some(id) = sequence.checked_add(1) else { break Status::unavailable("read IDs exhausted"); };
                sequence = id;
                call.frame.request_id = id;
                call.frame.timeout_ms = u32::try_from(remaining.min(READ_STREAM_LIFETIME).as_millis()).unwrap_or(u32::MAX).max(1);
                metrics::histogram!("rustfs_read_version_stream_queue_seconds").record(call.queued.elapsed().as_secs_f64());
                if wire.try_send(call.frame).is_err() {
                    // Keep the waiter alive but outside the response ID map:
                    // no response can legitimately name this unsent request.
                    calls.close();
                    accepting = false;
                    unsent = Some((call.pending, Instant::now() + TRAILER_GRACE));
                    continue;
                }
                event("request");
                pending.insert(id, call.pending);
                metrics::histogram!("rustfs_read_version_stream_inflight").record(pending.len() as f64);
            }
            () = timer => break Status::unavailable(if unsent.is_some() { "read stream sender closed" } else { "read stream idle" }),
        }
        if !accepting && pending.is_empty() && unsent.is_none() {
            return;
        }
    };
    calls.close();
    // A graceful generation drain is not a drive fault. No request with
    // an uncertain dispatch state may be replayed on the unary path.
    let completion = if is_tls_retirement(&error) {
        Ok(Outcome::Busy(true))
    } else {
        Err(error)
    };
    for item in pending.into_values().chain(unsent.map(|(item, _)| item)) {
        let _ = item.tx.send(completion.clone());
    }
    // Reservations obtained just before close can still enqueue a call.
    while let Some(call) = calls.recv().await {
        let _ = call.pending.tx.send(completion.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call() -> (Call, oneshot::Receiver<std::result::Result<Outcome, Status>>) {
        let (tx, rx) = oneshot::channel();
        let queued = Instant::now();
        (
            Call {
                frame: ReadVersionStreamRequest::default(),
                queued,
                deadline: queued + IDLE,
                pending: Pending {
                    tx,
                    _permit: GLOBAL.try_acquire().expect("test slot"),
                },
            },
            rx,
        )
    }

    fn response(id: u64) -> ReadVersionStreamResponse {
        ReadVersionStreamResponse {
            request_id: id,
            result: Some(Outcome::Response(ReadVersionResponse {
                success: true,
                file_info_bin: id.to_be_bytes().to_vec().into(),
                ..Default::default()
            })),
        }
    }

    #[tokio::test]
    async fn read_version_stream_reorders_and_discards_cancelled_reads() {
        tokio::time::timeout(Duration::from_secs(2), async {
            let (tx, rx) = mpsc::channel(WINDOW);
            let (wire, mut sent) = mpsc::channel(WINDOW);
            let (incoming, responses) = mpsc::channel(WINDOW);
            let (cancelled, waiter) = call();
            drop(waiter);
            tx.try_send(cancelled).expect("enqueue cancelled");
            let driver = tokio::spawn(drive(rx, wire, ReceiverStream::new(responses)));
            let mut waiters = Vec::new();
            for id in 1..=3 {
                let (read, waiter) = call();
                tx.send(read).await.expect("dispatch");
                let message = sent.recv().await.expect("frame");
                assert_eq!(message.request_id, id);
                assert!(message.timeout_ms > 0);
                waiters.push(waiter);
            }
            drop(waiters.remove(1));
            for id in [2, 3, 1] {
                incoming.send(Ok(response(id))).await.expect("response");
            }
            for (id, waiter) in [1, 3].into_iter().zip(waiters) {
                assert_eq!(Some(waiter.await.expect("completion").expect("response")), response(id).result);
            }
            drop(tx);
            driver.await.expect("clean drain");
        })
        .await
        .expect("reads finish independently");
    }

    #[tokio::test]
    async fn read_version_stream_retired_generation_is_not_a_drive_failure() {
        tokio::time::timeout(Duration::from_secs(2), async {
            let (tx, rx) = mpsc::channel(WINDOW);
            let (wire, mut sent) = mpsc::channel(WINDOW);
            let (incoming, replies) = mpsc::channel(WINDOW);
            let driver = tokio::spawn(drive(rx, wire, ReceiverStream::new(replies)));
            let (read, waiter) = call();
            tx.send(read).await.expect("dispatch");
            sent.recv().await.expect("sent");
            incoming
                .send(Err(Status::aborted(rustfs_protos::READ_STREAM_TLS_RETIRED)))
                .await
                .expect("retire");
            assert_eq!(waiter.await.expect("result").expect("controlled drain"), Outcome::Busy(true));
            driver.await.expect("driver");
            assert!(tx.is_closed());
        })
        .await
        .expect("bounded drain");
    }

    #[tokio::test]
    async fn read_version_stream_wire_close_preserves_retirement_under_load() {
        tokio::time::timeout(Duration::from_secs(2), async {
            let (reads, mut calls, _) = saturated_peer();
            // Start with the same empty session that a successful handshake publishes.
            while calls.try_recv().is_ok() {}
            let (wire, mut sent) = mpsc::channel(WINDOW);
            let (incoming, replies) = mpsc::channel(WINDOW);
            let mut driver = std::pin::pin!(drive(calls, wire, ReceiverStream::new(replies)));
            let read = || reads.read(PEER, ReadStreamMode::Auto, ReadVersionRequest::default(), Instant::now() + IDLE);
            let mut first = std::pin::pin!(read());
            let mut second = std::pin::pin!(read());
            assert!(futures::poll!(&mut first).is_pending());
            assert!(futures::poll!(&mut second).is_pending());
            assert!(futures::poll!(&mut driver).is_pending());
            assert_eq!(sent.try_recv().expect("first dispatched").request_id, 1);
            assert_eq!(sent.try_recv().expect("second dispatched").request_id, 2);
            drop(sent);
            let mut dequeued = std::pin::pin!(read());
            let mut queued = std::pin::pin!(read());
            assert!(futures::poll!(&mut dequeued).is_pending());
            assert!(futures::poll!(&mut queued).is_pending());
            assert!(futures::poll!(&mut driver).is_pending(), "wait for the retirement trailer");
            incoming.send(Ok(response(2))).await.expect("last valid response");
            incoming
                .send(Err(Status::aborted(rustfs_protos::READ_STREAM_TLS_RETIRED)))
                .await
                .expect("retire");
            driver.await;
            assert_eq!(
                second.await.expect("completed").expect("no fallback").file_info_bin.as_ref(),
                &2u64.to_be_bytes()
            );
            for result in [first.await, dequeued.await, queued.await] {
                assert!(matches!(result, Err(DiskError::DiskOngoingReq)), "{result:?}");
            }
        })
        .await
        .expect("bounded retirement");
    }

    #[tokio::test]
    async fn read_version_stream_ready_trailer_wins_over_closed_wire() {
        let (tx, rx) = mpsc::channel(WINDOW);
        let (wire, sent) = mpsc::channel(WINDOW);
        drop(sent);
        let (read, waiter) = call();
        tx.try_send(read).expect("queue");
        let trailer = Status::unauthenticated("expired");
        drive(rx, wire, tokio_stream::iter([Err(trailer)])).await;
        assert_eq!(
            waiter.await.expect("queued result").expect_err("auth rejection").code(),
            Code::Unauthenticated
        );
    }

    #[tokio::test(start_paused = true)]
    async fn read_version_stream_wire_close_without_trailer_has_a_fixed_deadline() {
        let (tx, rx) = mpsc::channel(WINDOW);
        let (wire, sent) = mpsc::channel(WINDOW);
        drop(sent);
        let (read, waiter) = call();
        tx.try_send(read).expect("queue");
        let start = Instant::now();
        tokio::time::timeout(TRAILER_GRACE * 2, drive(rx, wire, futures::stream::pending()))
            .await
            .expect("bounded trailer wait");
        assert!(start.elapsed() >= TRAILER_GRACE);
        assert_eq!(waiter.await.expect("retained waiter").expect_err("timeout").code(), Code::Unavailable);
    }

    #[tokio::test]
    async fn read_version_stream_duplicate_eof_and_auth_errors_fail_pending() {
        for code in [Code::DataLoss, Code::Unavailable, Code::Unauthenticated] {
            tokio::time::timeout(Duration::from_secs(2), async {
                let (tx, rx) = mpsc::channel(WINDOW);
                let (wire, mut sent) = mpsc::channel(WINDOW);
                let (incoming, responses) = mpsc::channel(WINDOW);
                let driver = tokio::spawn(drive(rx, wire, ReceiverStream::new(responses)));
                let (a, first) = call();
                let (b, second) = call();
                tx.send(a).await.expect("first");
                tx.send(b).await.expect("second");
                for id in 1..=2 {
                    assert_eq!(sent.recv().await.expect("sent").request_id, id);
                }
                incoming.send(Ok(response(1))).await.expect("complete once");
                assert!(first.await.expect("first response").is_ok());
                match code {
                    Code::DataLoss => incoming.send(Ok(response(1))).await.expect("duplicate"),
                    Code::Unauthenticated => incoming
                        .send(Err(Status::unauthenticated("expired")))
                        .await
                        .expect("auth error"),
                    _ => drop(incoming),
                }
                assert_eq!(second.await.expect("failed pending").expect_err("stream ended").code(), code);
                driver.await.expect("driver");
                assert!(tx.is_closed());
            })
            .await
            .expect("session completes");
        }
    }

    #[tokio::test]
    async fn read_version_stream_plaintext_and_oversize_never_open_sessions() {
        let reads = PeerReads::default();
        for (url, request) in [
            ("http://localhost", ReadVersionRequest::default()),
            (
                "https://localhost",
                ReadVersionRequest {
                    path: "x".repeat(rustfs_protos::READ_STREAM_REQUEST_LIMIT),
                    ..Default::default()
                },
            ),
        ] {
            assert!(
                reads
                    .read(url, ReadStreamMode::Auto, request.clone(), Instant::now() + IDLE)
                    .await
                    .expect("fallback")
                    .is_none()
            );
            assert!(matches!(
                reads.read(url, ReadStreamMode::On, request, Instant::now() + IDLE).await,
                Err(DiskError::UnsupportedDisk)
            ));
            assert!(reads.session.lock().await.is_none());
        }
    }

    const PEER: &str = "https://read-stream.invalid:9000";

    fn saturated_peer() -> (PeerReads, mpsc::Receiver<Call>, GrpcConnectionState) {
        let connection = GrpcConnectionState::new();
        let (sender, receiver) = mpsc::channel(WINDOW);
        for _ in 0..WINDOW {
            sender.try_send(call().0).expect("fill queue");
        }
        let session = Session {
            sender: Some(sender),
            snapshot: connection.record_connected(),
            connection: connection.clone(),
            epoch: None,
            tls: load_global_outbound_tls_generation(),
            expires: Instant::now() + IDLE,
        };
        let reads = PeerReads {
            session: Mutex::new(Some(Arc::new(session))),
        };
        (reads, receiver, connection)
    }

    #[tokio::test(start_paused = true)]
    async fn read_version_stream_contended_peer_has_a_bounded_lock_wait() {
        let reads = PeerReads::default();
        let _held = reads.session.lock().await;
        for mode in [ReadStreamMode::Auto, ReadStreamMode::On] {
            let start = Instant::now();
            let result = reads
                .read(PEER, mode, ReadVersionRequest::default(), start + READ_STREAM_LIFETIME)
                .await;
            assert!(Instant::now() - start <= FORCED_QUEUE_WAIT + Duration::from_millis(1));
            if mode == ReadStreamMode::On {
                assert!(matches!(result, Err(DiskError::DiskOngoingReq)));
            } else {
                assert!(result.expect("no dispatch").is_none());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn read_version_stream_absorbs_queue_burst_without_locking_session() {
        let (reads, mut receiver, _) = saturated_peer();
        let mut read =
            std::pin::pin!(reads.read(PEER, ReadStreamMode::Auto, ReadVersionRequest::default(), Instant::now() + IDLE));
        assert!(futures::poll!(&mut read).is_pending());
        assert!(reads.session.try_lock().is_ok());
        receiver.try_recv().expect("free a slot");
        assert!(futures::poll!(&mut read).is_pending());
        for _ in 1..WINDOW {
            receiver.try_recv().expect("original queued item");
        }
        let admitted = receiver.try_recv().expect("burst admitted");
        let expected = ReadVersionResponse {
            success: true,
            ..Default::default()
        };
        admitted
            .pending
            .tx
            .send(Ok(Outcome::Response(expected.clone())))
            .expect("active waiter");
        assert_eq!(read.await.expect("read"), Some(expected));
    }

    #[tokio::test(start_paused = true)]
    async fn read_version_stream_bounds_wait_and_preserves_fallback_policy() {
        let (reads, receiver, _) = saturated_peer();
        for mode in [ReadStreamMode::Auto, ReadStreamMode::On] {
            let start = Instant::now();
            let deadline = start + Duration::from_millis(20);
            let result = reads.read(PEER, mode, ReadVersionRequest::default(), deadline).await;
            let expected = if mode == ReadStreamMode::On {
                Duration::from_millis(10)
            } else {
                QUEUE_WAIT
            };
            assert!(Instant::now() >= start + expected && Instant::now() < deadline);
            if mode == ReadStreamMode::Auto {
                assert!(result.expect("unary allowed before dispatch").is_none());
            } else {
                assert!(matches!(result, Err(DiskError::DiskOngoingReq)));
            }
            assert_eq!(receiver.len(), WINDOW);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn read_version_stream_cancelled_or_stale_waiters_do_not_dispatch() {
        let (reads, mut receiver, connection) = saturated_peer();
        let read = || reads.read(PEER, ReadStreamMode::On, ReadVersionRequest::default(), Instant::now() + IDLE);
        {
            let mut cancelled = std::pin::pin!(read());
            assert!(futures::poll!(&mut cancelled).is_pending());
        }
        let mut waiting = std::pin::pin!(read());
        assert!(futures::poll!(&mut waiting).is_pending());
        connection.record_connected();
        receiver.try_recv().expect("free a slot");
        assert!(matches!(futures::poll!(&mut waiting), std::task::Poll::Ready(Err(DiskError::Io(_)))));
        assert_eq!(receiver.len(), WINDOW - 1);
        assert_eq!(receiver.capacity(), 1);
    }

    #[test]
    fn read_version_stream_retirement_before_ready_requires_exact_status_and_epoch() {
        let retired = || Status::aborted(rustfs_protos::READ_STREAM_TLS_RETIRED);
        let epoch = Some(Uuid::new_v4());
        let busy = check_handshake(Err(retired()), epoch).expect_err("retired before ready");
        assert!(matches!(busy, DiskError::DiskOngoingReq));
        assert!(
            fallback(ReadStreamMode::Auto, "session_busy", busy)
                .expect("safe fallback")
                .is_none()
        );
        assert!(matches!(check_handshake(Err(retired()), None), Err(DiskError::Io(_))));
        for status in [
            Status::aborted("other"),
            Status::unauthenticated(rustfs_protos::READ_STREAM_TLS_RETIRED),
        ] {
            assert!(matches!(check_handshake(Err(status), epoch), Err(DiskError::Io(_))));
        }
    }

    #[test]
    fn read_version_stream_capacity_is_only_retryable_before_dispatch() {
        let frame = |request_id| {
            Some(ReadVersionStreamResponse {
                request_id,
                result: Some(Outcome::Busy(true)),
            })
        };
        let epoch = Some(Uuid::new_v4());
        let busy = check_handshake(Ok(frame(0)), epoch).expect_err("capacity");
        assert!(matches!(busy, DiskError::DiskOngoingReq));
        assert!(
            fallback(ReadStreamMode::Auto, "session_busy", busy)
                .expect("fallback allowed")
                .is_none()
        );
        assert!(matches!(
            fallback(ReadStreamMode::On, "session_busy", DiskError::DiskOngoingReq),
            Err(DiskError::DiskOngoingReq)
        ));
        assert!(matches!(check_handshake(Ok(frame(1)), epoch), Err(DiskError::Io(_))));
        assert!(matches!(check_handshake(Ok(frame(0)), None), Err(DiskError::Io(_))));
    }

    #[test]
    fn read_version_stream_retires_closed_or_reconnected_channels() {
        let connection = GrpcConnectionState::new();
        let mut session = Session {
            sender: None,
            snapshot: connection.record_connected(),
            connection: connection.clone(),
            epoch: None,
            tls: load_global_outbound_tls_generation(),
            expires: Instant::now() + IDLE,
        };
        let addr = "https://read-stream.invalid:9000";
        assert!(session.current(addr));
        connection.record_closed(session.snapshot.generation);
        assert!(!session.current(addr));
        let next = connection.record_connected();
        assert!(!session.current(addr));
        session.snapshot = next;
        assert!(session.current(addr));
        session.expires = Instant::now();
        assert!(!session.current(addr));
    }
}
