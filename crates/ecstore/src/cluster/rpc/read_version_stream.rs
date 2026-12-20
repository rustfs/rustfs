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

use super::{
    client::{peer_authenticated_boot_epoch_for_addr, probe_authenticated_peer_boot_epoch_for_addr, read_stream_client},
    spawn_background_monitor,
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
use std::{collections::HashMap, time::Duration};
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
static GLOBAL: Semaphore = Semaphore::const_new(256);
const IDLE: Duration = Duration::from_secs(60);

#[derive(Debug, Default)]
pub(super) struct PeerReads {
    session: Mutex<Option<Session>>,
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
            Err(status) => return Err(status.into()),
            Ok(response) => {
                let mut inbound = response.into_inner();
                let ready = inbound.message().await?;
                if !matches!(
                    ready,
                    Some(ReadVersionStreamResponse {
                        request_id: 0,
                        result: Some(Outcome::ReadyVersion(READ_STREAM_VERSION))
                    })
                ) || epoch.is_none()
                {
                    return Err(Status::failed_precondition("invalid read stream handshake").into());
                }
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
        let Ok(permit) = GLOBAL.try_acquire() else {
            return fallback(mode, "node_busy", DiskError::DiskOngoingReq);
        };
        let queued = Instant::now();
        let mut slot = self.session.lock().await;
        if !slot.as_ref().is_some_and(|s| s.current(addr)) {
            let session = Session::connect(addr, deadline.saturating_duration_since(Instant::now())).await?;
            if !session.current(addr) {
                return Err(Status::unavailable("read stream generation changed").into());
            }
            *slot = Some(session);
        }
        let Some(sender) = slot.as_ref().and_then(|s| s.sender.as_ref()) else {
            return fallback(mode, "unsupported", DiskError::UnsupportedDisk);
        };
        metrics::histogram!("rustfs_read_version_stream_queue_depth").record((WINDOW - sender.capacity()) as f64);
        let (tx, rx) = oneshot::channel();
        let call = Call {
            frame,
            queued,
            deadline,
            pending: Pending { tx, _permit: permit },
        };
        if sender.try_send(call).is_err() {
            return fallback(mode, "queue", DiskError::DiskOngoingReq);
        }
        drop(slot);
        match rx.await.map_err(|_| Status::unavailable("read stream closed"))?? {
            Outcome::Response(response) => Ok(Some(response)),
            Outcome::TooLarge(true) => fallback(mode, "response_size", DiskError::UnsupportedDisk),
            Outcome::Busy(true) => Err(DiskError::DiskOngoingReq),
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
    let error = loop {
        tokio::select! {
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
                    break Status::unavailable("read stream sender closed");
                }
                event("request");
                pending.insert(id, call.pending);
                metrics::histogram!("rustfs_read_version_stream_inflight").record(pending.len() as f64);
            }
            () = tokio::time::sleep(IDLE) => break Status::unavailable("read stream idle"),
        }
        if !accepting && pending.is_empty() {
            return;
        }
    };
    calls.close();
    for item in pending.into_values() {
        let _ = item.tx.send(Err(error.clone()));
    }
    while let Ok(call) = calls.try_recv() {
        let _ = call.pending.tx.send(Err(error.clone()));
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
