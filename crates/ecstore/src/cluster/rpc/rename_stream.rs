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

//! One opt-in TLS session per peer. Opening is serialized under a bounded
//! async lock. The ticket queue and reply map are never locked together.
//! The reader drains replies independently of signing and ordered handoff.

use super::client::{
    peer_authenticated_boot_epoch_for_addr, probe_authenticated_peer_boot_epoch_for_addr, rename_stream_client,
    rpc_audience_for_addr_shared,
};
use super::http_auth::sign_rename_stream_frame;
use super::remote_disk::RenameBatchFailure;
use crate::disk::error::{DiskError, Result};
use futures::{
    FutureExt,
    future::{BoxFuture, WeakShared},
};
use parking_lot::Mutex;
use rustfs_common::{GrpcConnectionSnapshot, GrpcConnectionState};
use rustfs_protos::{
    RENAME_STREAM_LIFETIME, RENAME_STREAM_WINDOW,
    proto_gen::node_service::{
        RenameDataBatchRequest, RenameDataBatchResult, RenameStreamRequest, RenameStreamResponse,
        rename_stream_response::Result as Outcome,
    },
};
use rustfs_tls_runtime::{TlsGeneration, load_global_outbound_tls_generation};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{
    sync::{Semaphore, SemaphorePermit, mpsc, oneshot},
    time::Instant,
};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::Code;
use uuid::Uuid;

static GROUPS: Semaphore = Semaphore::const_new(256);

#[derive(Default, Debug)]
pub(super) struct PeerWrites {
    active: tokio::sync::Mutex<Option<Session>>,
}

#[derive(Debug)]
enum Session {
    Open(Arc<Channel>),
    Unsupported(Lease),
    Backoff {
        addr: Arc<str>,
        epoch: Option<Uuid>,
        tls: TlsGeneration,
        expires: Instant,
    },
}

#[derive(Debug)]
struct Lease {
    addr: Arc<str>,
    connection: GrpcConnectionState,
    snapshot: GrpcConnectionSnapshot,
    tls: TlsGeneration,
    epoch: Uuid,
    expires: Instant,
}

impl Lease {
    fn current(&self) -> bool {
        Instant::now() < self.expires
            && !self.connection.transport_closed()
            && self.connection.snapshot() == Some(self.snapshot)
            && self.tls == load_global_outbound_tls_generation()
            && Some(self.epoch) == peer_authenticated_boot_epoch_for_addr(&self.addr)
    }
}

#[derive(Debug)]
pub(super) enum Submission {
    Sent(Replies),
    Unsent(RenameDataBatchRequest),
}

#[derive(Debug)]
pub(super) struct Channel {
    wire: mpsc::Sender<QueuedFrame>,
    order: Mutex<SendOrder>,
    window: Arc<Semaphore>,
    audience: Arc<str>,
    session: Uuid,
    lease: Lease,
    state: Arc<Mutex<State>>,
}

// The producer owns the drain. A pending batch must never keep a cancelled
// producer (and its admission and namespace guards) alive.
#[derive(Clone, Debug, Default)]
pub(crate) struct FirstReply(Arc<OnceLock<WeakShared<BoxFuture<'static, ()>>>>);

impl FirstReply {
    pub(crate) async fn drive(self, consume: impl Future<Output = ()> + Send + 'static) {
        let consumer = consume.boxed().shared();
        if let Some(weak) = consumer.downgrade() {
            let _ = self.0.set(weak);
        }
        consumer.await;
    }

    fn assist(self) {
        if let Some(consumer) = self.0.get().and_then(WeakShared::upgrade) {
            // Shared serializes polls with the owner. A panic poisons only
            // this producer, which JoinSet already treats as a lost outcome.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| consumer.now_or_never()));
        }
    }
}

#[derive(Debug)]
pub(super) struct Replies {
    pub(super) first: FirstReply,
    pub(super) rx: mpsc::Receiver<std::result::Result<RenameDataBatchResult, RenameBatchFailure>>,
}

// Peer and process permits bound the number of tickets. A ticket holds
// neither the queue lock nor the reply map while computing its proof.
#[derive(Default, Debug)]
struct SendOrder {
    published: u64,
    queue: VecDeque<(u64, Option<oneshot::Sender<()>>)>,
}

struct Turn<'a> {
    order: &'a Mutex<SendOrder>,
    id: u64,
    ready: Option<oneshot::Receiver<()>>,
    sent: bool,
}

impl Turn<'_> {
    async fn wait(&mut self, deadline: Instant) -> Result<()> {
        if let Some(ready) = self.ready.take() {
            tokio::time::timeout_at(deadline, ready)
                .await
                .map_err(|_| DiskError::Timeout)?
                .map_err(|_| DiskError::DiskOngoingReq)?;
        }
        if Instant::now() >= deadline {
            return Err(DiskError::Timeout);
        }
        Ok(())
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut order = self.order.lock();
        let Some(index) = order.queue.iter().position(|(id, _)| *id == self.id) else { return };
        order.queue.remove(index);
        if index != 0 {
            return;
        }
        if self.sent {
            order.published = self.id;
        }
        // Cancelled reservations can leave gaps. Only strictly increasing
        // IDs are sent. Signal outside the lock, including on early return.
        let next = order.queue.front_mut().and_then(|(_, signal)| signal.take());
        drop(order);
        if let Some(signal) = next {
            let _ = signal.send(());
        }
    }
}

struct QueuedFrame {
    frame: RenameStreamRequest,
    queued_at: Option<std::time::Instant>,
}

impl QueuedFrame {
    fn into_request(self) -> RenameStreamRequest {
        // This is Tonic pulling the frame, not confirmation of a socket write.
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_STREAM_SEND_QUEUE,
            self.queued_at,
        );
        self.frame
    }
}

#[derive(Default, Debug)]
struct State {
    pending: HashMap<u64, Pending>,
    highest_reply: u64,
    closed: bool,
}

#[derive(Debug)]
struct Pending {
    remaining: u16,
    reply: mpsc::Sender<std::result::Result<RenameDataBatchResult, RenameBatchFailure>>,
    first: Option<FirstReply>,
    _group: SemaphorePermit<'static>,
    _window: tokio::sync::OwnedSemaphorePermit,
}

// Closing a sender with missing slots makes the existing batch reducer
// quarantine precisely the unresolved permits, including on task cancellation.
struct Reader(Arc<Mutex<State>>);

impl Drop for Reader {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.closed = true;
        state.pending.clear();
    }
}

impl Reader {
    fn retire(&self, last: u64) -> Result<()> {
        let unread = {
            let mut state = self.0.lock();
            // IDs can have gaps. A nonzero frontier must be either a pending
            // handoff or the highest ID for which a reply has already arrived.
            if state.closed || last < state.highest_reply || (last > state.highest_reply && !state.pending.contains_key(&last)) {
                return Err(DiskError::Unexpected);
            }
            state.closed = true;
            state
                .pending
                .extract_if(|id, _| *id > last)
                .map(|(_, group)| group)
                .collect::<Vec<_>>()
        };
        for mut group in unread {
            let status = tonic::Status::unavailable("rename stream retired before admission");
            let _ = group.reply.try_send(Err(RenameBatchFailure::Rejected(status.into())));
            let first = group.first.take();
            drop(group);
            if let Some(first) = first {
                first.assist();
            }
        }
        Ok(())
    }

    fn deliver(&self, frame: RenameStreamResponse) -> Result<()> {
        if let Some(Outcome::RetiredAfterRequestId(last)) = frame.result {
            return if frame.request_id == 0 {
                self.retire(last)
            } else {
                Err(DiskError::Unexpected)
            };
        }
        let mut state = self.0.lock();
        let group = state.pending.get_mut(&frame.request_id).ok_or(DiskError::Unexpected)?;
        let (reply, remaining) = match frame.result {
            Some(Outcome::Item(item)) => {
                let bit = 1u16.checked_shl(item.item_index).ok_or(DiskError::Unexpected)?;
                if group.remaining & bit == 0 {
                    return Err(DiskError::Unexpected);
                }
                (Ok(item), group.remaining & !bit)
            }
            // Once a slot has replied the batch cannot have been rejected as a whole.
            Some(Outcome::RejectedCode(code)) if group.first.is_some() => {
                let code = Code::from_i32(code);
                if !matches!(
                    code,
                    Code::InvalidArgument | Code::FailedPrecondition | Code::DeadlineExceeded | Code::Unavailable
                ) {
                    return Err(DiskError::Unexpected);
                }
                let status = tonic::Status::new(code, "rename batch rejected before publication");
                (Err(RenameBatchFailure::Rejected(status.into())), 0)
            }
            _ => return Err(DiskError::Unexpected),
        };
        // Each receiver has one place per requested slot. Cancellation of
        // one waiter must not discard work or stop replies to sibling groups.
        if matches!(group.reply.try_send(reply), Err(mpsc::error::TrySendError::Full(_))) {
            return Err(DiskError::Unexpected);
        }
        let first = group.first.take();
        group.remaining = remaining;
        let completed = if remaining == 0 {
            state.pending.remove(&frame.request_id)
        } else {
            None
        };
        state.highest_reply = state.highest_reply.max(frame.request_id);
        // Both credit release and processing can wake other tasks. In
        // particular, never poll an application future under the reply lock.
        drop(state);
        drop(completed);
        if let Some(first) = first {
            first.assist();
        }
        Ok(())
    }

    async fn drain(
        self,
        mut input: impl tokio_stream::Stream<Item = std::result::Result<RenameStreamResponse, tonic::Status>> + Unpin,
        end: Instant,
    ) {
        loop {
            let error = match tokio::time::timeout_at(end, input.next()).await {
                Ok(Some(Ok(frame))) => match self.deliver(frame) {
                    Ok(()) => continue,
                    Err(error) => error,
                },
                Ok(Some(Err(status))) => status.into(),
                Ok(None) => return,
                Err(_) => DiskError::Timeout,
            };
            // A terminal status has no request ID. Preserve the cause without
            // claiming that any of the missing slots did not publish.
            let pending = {
                let mut state = self.0.lock();
                state.closed = true;
                std::mem::take(&mut state.pending)
            };
            for group in pending.into_values() {
                let _ = group.reply.try_send(Err(RenameBatchFailure::Ambiguous(error.clone())));
            }
            return;
        }
    }
}

impl Channel {
    fn reserve_turn(&self) -> Result<Turn<'_>> {
        let mut order = self.order.lock();
        let previous = order.queue.back().map_or(order.published, |(id, _)| *id);
        let id = previous.checked_add(1).ok_or(DiskError::Unexpected)?;
        let (signal, ready) = if order.queue.is_empty() {
            (None, None)
        } else {
            let (tx, rx) = oneshot::channel();
            (Some(tx), Some(rx))
        };
        order.queue.push_back((id, signal));
        Ok(Turn {
            order: &self.order,
            id,
            ready,
            sent: false,
        })
    }

    pub(super) async fn submit(
        &self,
        batch: RenameDataBatchRequest,
        slots: u16,
        deadline: Instant,
        dispatch: impl FnOnce() -> Result<()>,
    ) -> Result<Submission> {
        // Wait inside the caller's original dispatch budget. Reserve the peer
        // window first so a slow node cannot monopolize the process budget.
        if Instant::now() >= deadline {
            return Err(DiskError::Timeout);
        }
        let credit_started = rustfs_io_metrics::put_stage_timer();
        let window = match Arc::clone(&self.window).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => tokio::time::timeout_at(deadline, Arc::clone(&self.window).acquire_owned())
                .await
                .map_err(|_| DiskError::Timeout)?
                .map_err(|_| DiskError::DiskOngoingReq)?,
        };
        let peer_acquired = rustfs_io_metrics::put_stage_timer();
        let permit = match GROUPS.try_acquire() {
            Ok(permit) => permit,
            Err(_) => tokio::time::timeout_at(deadline, GROUPS.acquire())
                .await
                .map_err(|_| DiskError::Timeout)?
                .map_err(|_| DiskError::DiskOngoingReq)?,
        };
        let credit_acquired = rustfs_io_metrics::put_stage_timer();
        let mut turn = self.reserve_turn()?;
        let id = turn.id;
        let remaining = deadline.saturating_duration_since(Instant::now()).min(RENAME_STREAM_LIFETIME);
        let timeout_ms = u32::try_from(remaining.as_millis()).map_err(DiskError::other)?;
        if timeout_ms == 0 {
            return Err(DiskError::Timeout);
        }
        let mut frame = RenameStreamRequest {
            request_id: id,
            batch: Some(batch),
            timeout_ms,
            ..Default::default()
        };
        let signing_started = rustfs_io_metrics::put_stage_timer();
        sign_rename_stream_frame(&mut frame, self.session, &self.audience, self.lease.epoch).map_err(DiskError::other)?;
        let signed = rustfs_io_metrics::put_stage_timer();
        if !frame.fits_stream_limit() || slots == 0 {
            return Err(DiskError::Unexpected);
        }
        turn.wait(deadline).await?;
        let order_acquired = rustfs_io_metrics::put_stage_timer();
        let wire = self.wire.try_reserve();
        let (reply, rx) = mpsc::channel(usize::try_from(slots.count_ones()).map_err(DiskError::other)?);
        let first = FirstReply::default();
        let mut state = self.state.lock();
        let Some(wire) = wire
            .ok()
            .filter(|_| !state.closed && !self.wire.is_closed() && self.lease.current())
        else {
            return Ok(Submission::Unsent(frame.batch.ok_or(DiskError::Unexpected)?));
        };
        // No yield or fallible operation between marking uncertainty and handoff.
        dispatch()?;
        turn.sent = true;
        state.pending.insert(
            id,
            Pending {
                remaining: slots,
                first: Some(first.clone()),
                reply,
                _group: permit,
                _window: window,
            },
        );
        wire.send(QueuedFrame {
            frame,
            queued_at: rustfs_io_metrics::put_stage_timer(),
        });
        drop(state);
        drop(turn);
        // Publish timing samples after releasing both locks. Sample only handed-off frames.
        if let (Some(start), Some(peer), Some(credit), Some(locked), Some(sign), Some(signed)) =
            (credit_started, peer_acquired, credit_acquired, order_acquired, signing_started, signed)
        {
            use rustfs_io_metrics as metrics;
            let released = std::time::Instant::now();
            for (stage, from, to) in [
                (metrics::PUT_STAGE_SET_DISK_RENAME_STREAM_CREDIT_WAIT, start, credit),
                (metrics::PUT_STAGE_SET_DISK_RENAME_STREAM_PEER_WAIT, start, peer),
                (metrics::PUT_STAGE_SET_DISK_RENAME_STREAM_PROCESS_WAIT, peer, credit),
                (metrics::PUT_STAGE_SET_DISK_RENAME_STREAM_ORDER_WAIT, signed, locked),
                (metrics::PUT_STAGE_SET_DISK_RENAME_STREAM_ORDER_HELD, locked, released),
                (metrics::PUT_STAGE_SET_DISK_RENAME_STREAM_SIGN, sign, signed),
            ] {
                metrics::record_put_object_stage_duration(stage, to.duration_since(from).as_secs_f64() * 1000.0);
            }
        }
        Ok(Submission::Sent(Replies { first, rx }))
    }
}

impl PeerWrites {
    pub(super) async fn channel(&self, addr: &str, deadline: Instant) -> Result<Option<Arc<Channel>>> {
        if let Ok(active) = self.active.try_lock()
            && let Some(session) = active.as_ref().filter(|s| s.current())
        {
            return Ok(session.channel());
        }
        let end = deadline.min(Instant::now() + Duration::from_secs(3));
        let Ok(mut active) = tokio::time::timeout_at(end, self.active.lock()).await else {
            return Ok(None);
        };
        // The previous opener may have populated the cache while we waited.
        if let Some(session) = active.as_ref().filter(|s| s.current()) {
            return Ok(session.channel());
        }
        if Instant::now() >= end {
            return Ok(None);
        }
        // Bind the open and its fallback to the same epoch, including one
        // learned by the first probe of a cold peer.
        let epoch = match peer_authenticated_boot_epoch_for_addr(addr) {
            Some(epoch) => Some(epoch),
            None => probe_authenticated_peer_boot_epoch_for_addr(addr, end.saturating_duration_since(Instant::now())).await,
        };
        let tls = load_global_outbound_tls_generation();
        let opened = match epoch {
            Some(epoch) if Instant::now() < end => tokio::time::timeout_at(end, Session::open(addr, epoch, tls))
                .await
                .unwrap_or(Ok(None))?,
            _ => None,
        };
        // Only pre-handoff fallback is cacheable. Authentication and protocol
        // errors above propagate to the caller without installing a backoff.
        *active = Some(opened.unwrap_or_else(|| Session::backoff(addr, epoch, tls)));
        Ok(active.as_ref().and_then(Session::channel))
    }
}

fn open_fallback(status: &tonic::Status) -> bool {
    match status.code() {
        Code::ResourceExhausted => status.message() == rustfs_protos::RENAME_STREAM_SESSION_LIMIT,
        Code::Unavailable => !super::remote_disk::is_boot_epoch_changed_status(status),
        Code::Internal | Code::Cancelled | Code::Unknown => {
            let mut source = std::error::Error::source(status);
            while let Some(err) = source {
                if let Some(h2) = err.downcast_ref::<h2::Error>() {
                    return h2.is_go_away() || matches!(h2.reason(), Some(h2::Reason::NO_ERROR | h2::Reason::CANCEL));
                }
                source = match err.downcast_ref::<std::io::Error>() {
                    Some(io) => io.get_ref().map(|inner| inner as &(dyn std::error::Error + 'static)),
                    None => err.source(),
                };
            }
            false
        }
        _ => false,
    }
}

impl Session {
    fn backoff(addr: &str, epoch: Option<Uuid>, tls: TlsGeneration) -> Self {
        Self::Backoff {
            addr: Arc::from(addr),
            tls,
            epoch,
            expires: Instant::now() + Duration::from_millis(rand::random_range(1000..=3000)),
        }
    }

    fn current(&self) -> bool {
        match self {
            Self::Open(c) => c.lease.current() && !c.wire.is_closed() && !c.state.lock().closed,
            Self::Unsupported(lease) => lease.current(),
            Self::Backoff {
                addr,
                epoch,
                tls,
                expires,
            } => {
                Instant::now() < *expires
                    && *tls == load_global_outbound_tls_generation()
                    && *epoch == peer_authenticated_boot_epoch_for_addr(addr)
            }
        }
    }

    fn channel(&self) -> Option<Arc<Channel>> {
        match self {
            Self::Open(c) => Some(Arc::clone(c)),
            Self::Unsupported(_) | Self::Backoff { .. } => None,
        }
    }

    async fn open(addr: &str, epoch: Uuid, tls: TlsGeneration) -> Result<Option<Self>> {
        let (mut client, connection) = match rename_stream_client(addr).await {
            Ok(client) => client,
            Err(DiskError::UnsupportedDisk | DiskError::RemoteClientUnavailable(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        let (wire, outbound) = mpsc::channel(RENAME_STREAM_WINDOW);
        let started = Instant::now();
        let mut request = tonic::Request::new(ReceiverStream::new(outbound).map(QueuedFrame::into_request));
        request.metadata_mut().insert(
            rustfs_protos::RENAME_STREAM_VERSION_HEADER,
            tonic::metadata::MetadataValue::from_static(rustfs_protos::RENAME_STREAM_VERSION),
        );
        let response = client.rename_data_stream(request).await;
        let snapshot = connection.snapshot();
        let ready = async {
            let mut input = response?.into_inner();
            let first = input.message().await?;
            Ok::<_, tonic::Status>((first, input))
        }
        .await;
        let ready = match ready {
            Ok((
                Some(RenameStreamResponse {
                    request_id: 0,
                    result: Some(Outcome::ReadySessionV3(bytes)),
                }),
                input,
            )) => Some((bytes, input)),
            Ok((
                Some(RenameStreamResponse {
                    request_id: 0,
                    result: Some(Outcome::ReadySessionV1(_) | Outcome::ReadySessionV2(_)),
                }),
                _,
            )) => None,
            Err(status) if status.code() == Code::Unimplemented => None,
            Err(status) if open_fallback(&status) => return Ok(None),
            Err(status) => return Err(status.into()),
            Ok((None, _)) => return Ok(None),
            _ => return Err(DiskError::Unexpected),
        };
        let Some(snapshot) = snapshot else {
            return Ok(None);
        };
        let lease = Lease {
            addr: Arc::from(addr),
            connection,
            snapshot,
            tls,
            epoch,
            expires: if ready.is_some() {
                started + RENAME_STREAM_LIFETIME - Duration::from_secs(5)
            } else {
                started + Duration::from_secs(30)
            },
        };
        let Some((bytes, input)) = ready else {
            return Ok(Some(Self::Unsupported(lease)));
        };
        let session = Uuid::from_slice(&bytes)
            .ok()
            .filter(|v| !v.is_nil())
            .ok_or(DiskError::Unexpected)?;
        if !lease.current() {
            return Ok(None);
        }
        let state = Arc::new(Mutex::new(State::default()));
        let reader = Reader(Arc::clone(&state));
        let audience = rpc_audience_for_addr_shared(addr).map_err(DiskError::other)?;
        // The last handoff retains its entire drive budget after admission closes.
        let drain_end = started + RENAME_STREAM_LIFETIME + crate::disk::disk_store::get_max_timeout_duration();
        // Background monitors are stopped before HTTP drains foreground writes.
        tokio::spawn(reader.drain(input, drain_end));
        Ok(Some(Self::Open(Arc::new(Channel {
            wire,
            order: Mutex::default(),
            window: Arc::new(Semaphore::new(RENAME_STREAM_WINDOW)),
            session,
            lease,
            audience,
            state,
        }))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::rpc::http_auth::{tonic_rpc_boot_epoch, verify_rename_stream_frame};
    use rustfs_protos::proto_gen::node_service::RenameDataBatchItem;

    impl Submission {
        fn sent(self) -> Replies {
            let Submission::Sent(replies) = self else { panic!("expected a stream handoff") };
            replies
        }
    }

    fn channel() -> (Channel, Reader, mpsc::Receiver<QueuedFrame>) {
        crate::runtime::sources::ensure_test_rpc_secret();
        let (wire, rx) = mpsc::channel(RENAME_STREAM_WINDOW);
        let state = Arc::new(Mutex::new(State::default()));
        let reader = Reader(Arc::clone(&state));
        let connection = GrpcConnectionState::new();
        let epoch = tonic_rpc_boot_epoch();
        let addr = format!("https://{}.test:9000", Uuid::new_v4());
        super::super::client::set_peer_authenticated_boot_epoch_for_addr_for_test(&addr, Some(epoch));
        (
            Channel {
                wire,
                order: Mutex::default(),
                window: Arc::new(Semaphore::new(RENAME_STREAM_WINDOW)),
                session: Uuid::new_v4(),
                lease: Lease {
                    addr: Arc::from(addr),
                    snapshot: connection.record_connected(),
                    connection,
                    epoch,
                    tls: load_global_outbound_tls_generation(),
                    expires: Instant::now() + RENAME_STREAM_LIFETIME - Duration::from_secs(5),
                },
                state,
                audience: Arc::from("node-b:9000"),
            },
            reader,
            rx,
        )
    }

    fn batch() -> RenameDataBatchRequest {
        RenameDataBatchRequest {
            src_volume: "tmp".into(),
            src_path: "tmp-key".into(),
            dst_volume: "bucket".into(),
            dst_path: "key".into(),
            items: [0, 3]
                .map(|item_index| RenameDataBatchItem {
                    item_index,
                    disk: format!("disk-{item_index}"),
                    file_info_msgpack: vec![1, 2, 3].into(),
                })
                .into(),
        }
    }

    fn item(request_id: u64, item_index: u32) -> RenameStreamResponse {
        RenameStreamResponse {
            request_id,
            result: Some(Outcome::Item(RenameDataBatchResult {
                item_index,
                success: true,
                ..Default::default()
            })),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rename_stream_expired_fast_path_never_hands_off_or_claims_credit() {
        let (c, _reader, mut wire) = channel();
        let slots = c.window.available_permits();
        let result = c.submit(batch(), 9, Instant::now(), || panic!("expired dispatch")).await;
        assert!(matches!(result, Err(DiskError::Timeout)));
        assert_eq!(c.window.available_permits(), slots);
        assert!(c.state.lock().pending.is_empty());
        assert!(wire.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn rename_stream_cancelled_window_waiter_does_not_consume_sequence() {
        let (mut c, reader, mut wire) = channel();
        c.window = Arc::new(Semaphore::new(1));
        let deadline = Instant::now() + Duration::from_secs(5);
        let _first = c.submit(batch(), 9, deadline, || Ok(())).await.expect("dispatched");
        {
            let waiting = c.submit(batch(), 9, deadline, || panic!("cancelled dispatch"));
            tokio::pin!(waiting);
            assert!(futures::poll!(&mut waiting).is_pending());
        }
        reader.deliver(item(1, 3)).expect("first reply");
        reader.deliver(item(1, 0)).expect("second reply");
        let _next = c.submit(batch(), 9, deadline, || Ok(())).await.expect("credit reusable");
        assert_eq!(wire.try_recv().expect("first").into_request().request_id, 1);
        assert_eq!(wire.try_recv().expect("next").into_request().request_id, 2);
        assert!(wire.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn rename_stream_full_window_obeys_dispatch_budget_and_releases_after_drain() {
        let (mut c, reader, mut wire) = channel();
        c.window = Arc::new(Semaphore::new(1));
        let deadline = Instant::now() + Duration::from_secs(5);
        let first = c.submit(batch(), 9, deadline, || Ok(())).await.expect("first admitted");
        assert_eq!(wire.try_recv().expect("first only").into_request().request_id, 1);
        drop(first);
        assert!(matches!(
            c.submit(batch(), 9, Instant::now() + Duration::from_millis(50), || panic!("not dispatched"))
                .await,
            Err(DiskError::Timeout)
        ));
        assert!(wire.try_recv().is_err());
        let next = c.submit(batch(), 9, deadline, || Ok(()));
        tokio::pin!(next);
        assert!(futures::poll!(&mut next).is_pending());
        reader.deliver(item(1, 3)).expect("first slot");
        assert!(futures::poll!(&mut next).is_pending());
        reader.deliver(item(1, 0)).expect("drain last slot");
        let _reply = next.await.expect("second admitted after drain");
        assert_eq!(wire.try_recv().expect("no replay").into_request().request_id, 2);
    }
    #[tokio::test(start_paused = true)]
    async fn rename_stream_reply_drains_while_senders_wait_for_wire_order() {
        let (c, reader, mut wire) = channel();
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut first = c.submit(batch(), 9, deadline, || Ok(())).await.expect("first").sent();
        let order = c.reserve_turn().expect("hold publication order");
        let next = c.submit(batch(), 9, deadline, || panic!("expired submission"));
        tokio::pin!(next);
        assert!(futures::poll!(&mut next).is_pending());
        reader.deliver(item(1, 0)).expect("no write-side interference");
        reader.deliver(item(1, 3)).expect("last reply");
        assert_eq!(first.rx.try_recv().expect("reply").expect("item").item_index, 0);
        assert!(matches!(next.await, Err(DiskError::Timeout)));
        assert_eq!(c.order.lock().published, 1);
        drop(order);
        assert_eq!(wire.try_recv().expect("one batch").into_request().request_id, 1);
        assert!(wire.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn rename_stream_cancelled_order_waiter_leaves_wire_free_and_returns_credit() {
        let (c, _reader, mut wire) = channel();
        let deadline = Instant::now() + Duration::from_secs(5);
        let order = c.reserve_turn().expect("hold publication order");
        {
            let waiting = c.submit(batch(), 9, deadline, || panic!("cancelled handoff"));
            tokio::pin!(waiting);
            assert!(futures::poll!(&mut waiting).is_pending());
            assert_eq!(c.wire.capacity(), RENAME_STREAM_WINDOW);
            assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW - 1);
        }
        assert_eq!(c.wire.capacity(), RENAME_STREAM_WINDOW);
        assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW);
        assert!(c.state.lock().pending.is_empty());
        drop(order);
        let _reply = c.submit(batch(), 9, deadline, || Ok(())).await.expect("next submission");
        assert_eq!(wire.try_recv().expect("one frame").into_request().request_id, 1);
    }

    #[tokio::test]
    async fn rename_stream_signing_scope_failure_precedes_handoff() {
        use crate::cluster::rpc::http_auth::with_rpc_background_request;
        let (mut c, _reader, mut wire) = channel();
        let deadline = Instant::now() + Duration::from_secs(5);
        let result = with_rpc_background_request(true, c.submit(batch(), 9, deadline, || panic!("background dispatch"))).await;
        assert!(result.is_err());
        c.lease.epoch = Uuid::nil();
        assert!(c.submit(batch(), 9, deadline, || panic!("nil epoch dispatch")).await.is_err());
        c.lease.epoch = tonic_rpc_boot_epoch();
        c.audience = Arc::from("");
        assert!(
            c.submit(batch(), 9, deadline, || panic!("empty audience dispatch"))
                .await
                .is_err()
        );
        assert_eq!(c.order.lock().published, 0);
        assert_eq!(c.wire.capacity(), RENAME_STREAM_WINDOW);
        assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW);
        assert!(c.state.lock().pending.is_empty());
        assert!(wire.try_recv().is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rename_stream_concurrent_producers_send_in_signed_order() {
        let (c, reader, mut wire) = channel();
        let c = Arc::new(c);
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..RENAME_STREAM_WINDOW * 2 {
            let c = Arc::clone(&c);
            tasks.spawn(async move {
                let mut replies = c.submit(batch(), 9, deadline, || Ok(())).await.expect("submission").sent();
                for slot in [3, 0] {
                    assert_eq!(replies.rx.recv().await.expect("result").expect("item").item_index, slot);
                }
            });
        }
        tokio::time::timeout_at(deadline, async {
            for sequence in 1..=RENAME_STREAM_WINDOW * 2 {
                let frame = wire.recv().await.expect("sent frame").into_request();
                assert_eq!(frame.request_id, u64::try_from(sequence).expect("sequence"));
                verify_rename_stream_frame(&frame, c.session, &c.audience, None).expect("authenticated in wire order");
                for slot in [3, 0] {
                    reader.deliver(item(frame.request_id, slot)).expect("deliver slot");
                }
            }
            while let Some(done) = tasks.join_next().await {
                done.expect("producer");
            }
        })
        .await
        .expect("bounded completion");
        assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW);
        assert!(c.state.lock().pending.is_empty());
    }

    #[tokio::test]
    async fn rename_stream_proof_binds_batch_deadline_session_and_sequence() {
        let (c, _reader, mut rx) = channel();
        let _replies = c
            .submit(batch(), 9, Instant::now() + Duration::from_secs(10), || Ok(()))
            .await
            .expect("dispatch");
        let frame = rx.try_recv().expect("signed frame").into_request();
        for change in 0..6 {
            let mut edited = frame.clone();
            match change {
                0 => edited.request_id += 1,
                1 => edited.timeout_ms += 1,
                2 => edited.batch.as_mut().expect("batch").dst_path.push('x'),
                3 => edited.batch.as_mut().expect("batch").items.swap(0, 1),
                4 => edited.signature.clear(),
                _ => edited.replay_signature.clear(),
            }
            assert!(verify_rename_stream_frame(&edited, c.session, &c.audience, None).is_err());
        }
        assert!(verify_rename_stream_frame(&frame, Uuid::new_v4(), &c.audience, None).is_err());
        assert!(verify_rename_stream_frame(&frame, c.session, "other:9000", None).is_err());
        verify_rename_stream_frame(&frame, c.session, &c.audience, None).expect("valid signed frame");
        assert!(verify_rename_stream_frame(&frame, c.session, &c.audience, None).is_err());
    }

    #[tokio::test]
    async fn rename_stream_interleaves_batches_and_drains_cancelled_slots() {
        let (c, reader, mut wire) = channel();
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut first = c.submit(batch(), 9, deadline, || Ok(())).await.expect("first").sent();
        let mut second = c.submit(batch(), 9, deadline, || Ok(())).await.expect("second").sent();
        assert_eq!(wire.try_recv().expect("first frame").into_request().request_id, 1);
        assert_eq!(wire.try_recv().expect("second frame").into_request().request_id, 2);
        reader.deliver(item(2, 3)).expect("reverse order");
        assert_eq!(second.rx.try_recv().expect("second reply").expect("item").item_index, 3);
        assert!(first.rx.try_recv().is_err());
        drop(first);
        reader.deliver(item(1, 0)).expect("late");
        reader.deliver(item(2, 0)).expect("second complete");
        assert_eq!(second.rx.try_recv().expect("second reply").expect("item").item_index, 0);
        assert!(second.rx.is_closed());
        assert_eq!(c.state.lock().pending.len(), 1);
        reader.deliver(item(1, 3)).expect("drained");
        assert!(c.state.lock().pending.is_empty());
    }

    #[tokio::test]
    async fn rename_stream_pre_dispatch_failure_never_sends_and_loss_never_replays() {
        let (c, reader, mut wire) = channel();
        let deadline = Instant::now() + Duration::from_secs(10);
        assert!(c.submit(batch(), 9, deadline, || Err(DiskError::Timeout)).await.is_err());
        assert!(wire.try_recv().is_err());
        let mut replies = c.submit(batch(), 9, deadline, || Ok(())).await.expect("sent").sent();
        assert_eq!(wire.try_recv().expect("one frame").into_request().request_id, 1);
        reader.deliver(item(1, 0)).expect("complete one");
        assert!(reader.deliver(item(1, 0)).is_err());
        assert!(reader.deliver(item(1, 16)).is_err());
        assert!(reader.deliver(item(2, 3)).is_err());
        drop(reader);
        assert_eq!(
            replies
                .rx
                .try_recv()
                .expect("keep confirmed result")
                .expect("item")
                .item_index,
            0
        );
        assert!(replies.rx.is_closed());
        assert!(
            matches!(c.submit(batch(), 9, deadline, || panic!("no dispatch")).await, Ok(Submission::Unsent(original)) if original == batch())
        );
        assert!(wire.try_recv().is_err());
    }
    #[tokio::test]
    async fn rename_stream_delivers_first_result_before_the_producer_runs_again() {
        let (c, reader, mut wire) = channel();
        let mut replies = c
            .submit(batch(), 9, Instant::now() + Duration::from_secs(3), || Ok(()))
            .await
            .expect("dispatch")
            .sent();
        let _frame = wire.try_recv().expect("published");
        let (tx, mut rx) = mpsc::channel(2);
        let state = Arc::clone(&c.state);
        let drive = replies.first.clone().drive(async move {
            while let Some(item) = replies.rx.recv().await {
                assert!(state.try_lock().is_some(), "consumer ran under the pending map lock");
                tx.try_send(item.expect("item").item_index)
                    .expect("exactly one outcome per slot");
            }
        });
        tokio::pin!(drive);
        assert!(futures::poll!(&mut drive).is_pending());
        reader.deliver(item(1, 3)).expect("first result");
        assert_eq!(rx.try_recv().expect("inline progress"), 3);
        assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW - 1);
        assert!(reader.deliver(item(1, 3)).is_err());
        reader.deliver(item(1, 0)).expect("sibling result");
        tokio::time::timeout(Duration::from_secs(1), drive)
            .await
            .expect("owner drains the tail");
        assert_eq!(rx.try_recv().expect("sibling"), 0);
        assert!(rx.try_recv().is_err());
        assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW);
    }

    #[tokio::test]
    async fn rename_stream_cancelled_producer_drops_consumer_but_drains_wire_credits() {
        let (c, reader, mut wire) = channel();
        let mut replies = c
            .submit(batch(), 9, Instant::now() + Duration::from_secs(3), || Ok(()))
            .await
            .expect("dispatch")
            .sent();
        wire.try_recv().expect("sent");
        let (tx, mut done) = oneshot::channel();
        {
            let owner = replies.first.clone().drive(async move {
                let _ = tx.send(replies.rx.recv().await);
            });
            tokio::pin!(owner);
            assert!(futures::poll!(&mut owner).is_pending());
        }
        assert!(matches!(done.try_recv(), Err(oneshot::error::TryRecvError::Closed)));
        reader.deliver(item(1, 0)).expect("abandoned first");
        assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW - 1);
        reader.deliver(item(1, 3)).expect("abandoned tail");
        assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW);
    }

    #[tokio::test]
    async fn rename_stream_consumer_panic_cannot_stop_sibling_batches() {
        let (c, reader, mut wire) = channel();
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut first = c.submit(batch(), 9, deadline, || Ok(())).await.expect("first").sent();
        let mut sibling = c.submit(batch(), 9, deadline, || Ok(())).await.expect("sibling").sent();
        for _ in 0..2 {
            wire.try_recv().expect("sent");
        }
        let owner = first.first.clone().drive(async move {
            first.rx.recv().await.expect("first item").expect("item");
            panic!("poison consumer");
        });
        tokio::pin!(owner);
        assert!(futures::poll!(&mut owner).is_pending());
        reader.deliver(item(1, 0)).expect("reader survives panic");
        assert!(std::panic::AssertUnwindSafe(owner).catch_unwind().await.is_err());
        reader.deliver(item(2, 3)).expect("sibling still delivered");
        assert_eq!(sibling.rx.try_recv().expect("sibling slot").expect("item").item_index, 3);
        reader.deliver(item(1, 3)).expect("drain poisoned group");
        reader.deliver(item(2, 0)).expect("sibling tail");
        assert!(c.state.lock().pending.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn rename_stream_cancelled_middle_turn_does_not_overtake_or_strand_a_successor() {
        let (c, reader, mut wire) = channel();
        let front = c.reserve_turn().expect("simulated signing");
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut middle = Box::pin(c.submit(batch(), 9, deadline, || panic!("cancelled frame")));
        assert!(futures::poll!(&mut middle).is_pending());
        let last = c.submit(batch(), 9, deadline, || Ok(()));
        tokio::pin!(last);
        assert!(futures::poll!(&mut last).is_pending());
        drop(middle);
        assert!(futures::poll!(&mut last).is_pending());
        assert!(wire.try_recv().is_err());
        drop(front);
        let _rx = last.await.expect("next live sender");
        let frame = wire.try_recv().expect("one send").into_request();
        assert_eq!(frame.request_id, 3);
        verify_rename_stream_frame(&frame, c.session, &c.audience, None).expect("sequence bound");
        assert!(c.order.lock().queue.is_empty());
        for slot in [0, 3] {
            reader.deliver(item(3, slot)).expect("completion");
        }
        assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW);
    }

    #[tokio::test(start_paused = true)]
    async fn rename_stream_rechecks_session_after_wait_before_handoff() {
        for cause in ["rollover", "closed", "redial", "epoch", "tls"] {
            let (mut c, _reader, mut wire) = channel();
            if cause == "tls" {
                c.lease.tls = TlsGeneration(c.lease.tls.0.wrapping_add(1));
            }
            let turn = c.reserve_turn().expect("hold order");
            let deadline = Instant::now() + RENAME_STREAM_LIFETIME;
            let next = c.submit(batch(), 9, deadline, || panic!("stale {cause} dispatch"));
            tokio::pin!(next);
            assert!(futures::poll!(&mut next).is_pending());
            match cause {
                "rollover" => tokio::time::advance(c.lease.expires - Instant::now()).await,
                "closed" => c.lease.connection.record_closed(c.lease.snapshot.generation),
                "redial" => {
                    c.lease.connection.record_connected();
                }
                "epoch" => {
                    super::super::client::set_peer_authenticated_boot_epoch_for_addr_for_test(&c.lease.addr, Some(Uuid::new_v4()))
                }
                _ => {}
            }
            drop(turn);
            assert!(matches!(next.await, Ok(Submission::Unsent(original)) if original == batch()), "{cause}");
            assert!(wire.try_recv().is_err());
            assert_eq!(c.order.lock().published, 0);
            assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW);
            assert!(c.state.lock().pending.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rename_stream_backoff_expires_and_tracks_boot_and_tls_generations() {
        use super::super::client::set_peer_authenticated_boot_epoch_for_addr_for_test as set_epoch;
        let addr = format!("https://{}.test:9000", Uuid::new_v4());
        let tls = load_global_outbound_tls_generation();
        let missing = Session::backoff(&addr, None, tls);
        assert!(missing.current());
        let epoch = Some(Uuid::new_v4());
        set_epoch(&addr, epoch);
        assert!(!missing.current());
        let limited = Session::backoff(&addr, epoch, tls);
        assert!(limited.channel().is_none());
        assert!(!Session::backoff(&addr, epoch, TlsGeneration(tls.0.wrapping_add(1))).current());
        tokio::time::advance(Duration::from_millis(999)).await;
        assert!(limited.current());
        tokio::time::advance(Duration::from_millis(2001)).await;
        assert!(!limited.current());
        let refreshed = Session::backoff(&addr, epoch, tls);
        set_epoch(&addr, Some(Uuid::new_v4()));
        assert!(!refreshed.current());
        set_epoch(&addr, None);
    }

    #[tokio::test]
    async fn rename_stream_session_limit_shares_one_open_across_writers() {
        use super::super::client::set_peer_authenticated_boot_epoch_for_addr_for_test as set_epoch;
        use rustfs_protos::proto_gen::node_service::rename_stream_service_server::{
            RenameStreamService, RenameStreamServiceServer,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Busy(Arc<AtomicUsize>);

        #[tonic::async_trait]
        impl RenameStreamService for Busy {
            type RenameDataStreamStream = tokio_stream::Empty<std::result::Result<RenameStreamResponse, tonic::Status>>;

            async fn rename_data_stream(
                &self,
                _: tonic::Request<tonic::Streaming<RenameStreamRequest>>,
            ) -> std::result::Result<tonic::Response<Self::RenameDataStreamStream>, tonic::Status> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Err(tonic::Status::resource_exhausted(rustfs_protos::RENAME_STREAM_SESSION_LIMIT))
            }
        }

        crate::runtime::sources::ensure_test_rpc_secret();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind peer");
        let addr = format!("http://{}", listener.local_addr().expect("peer address"));
        let calls = Arc::new(AtomicUsize::new(0));
        let service = RenameStreamServiceServer::new(Busy(calls.clone()));
        let incoming = futures::stream::unfold(listener, |listener| async {
            Some((listener.accept().await.map(|(socket, _)| socket), listener))
        });
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(incoming),
        );
        set_epoch(&addr, Some(tonic_rpc_boot_epoch()));
        let writes = PeerWrites::default();
        let deadline = Instant::now() + Duration::from_secs(5);
        for result in futures::future::join_all((0..16).map(|_| writes.channel(&addr, deadline))).await {
            assert!(result.expect("batch fallback").is_none());
        }
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        set_epoch(&addr, None);
        rustfs_protos::evict_failed_connection(&addr).await;
        server.abort();
        let _ = server.await;
    }

    #[test]
    fn rename_stream_open_fallback_distinguishes_transport_and_admission_from_auth() {
        use tonic::Status;
        assert!(open_fallback(&Status::resource_exhausted(rustfs_protos::RENAME_STREAM_SESSION_LIMIT)));
        assert!(open_fallback(&Status::unavailable("connection closed")));
        assert!(open_fallback(&Status::from_error(Box::new(h2::Error::from(h2::Reason::NO_ERROR)))));
        for status in [
            Status::resource_exhausted("replay admission"),
            Status::unavailable("RPC boot epoch changed"),
            Status::unauthenticated("auth"),
            Status::permission_denied("proof"),
            Status::invalid_argument("frame"),
            Status::from_error(Box::new(h2::Error::from(h2::Reason::PROTOCOL_ERROR))),
        ] {
            assert!(!open_fallback(&status), "fail closed on {status:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rename_stream_rollover_drains_receipts_until_drive_deadline() {
        let (c, reader, mut wire) = channel();
        let (tx, input) = mpsc::channel(2);
        let start = Instant::now();
        let drive = Duration::from_secs(30);
        let task = tokio::spawn(reader.drain(ReceiverStream::new(input), start + RENAME_STREAM_LIFETIME + drive));
        tokio::time::advance(Duration::from_secs(294)).await;
        let mut sent = c
            .submit(batch(), 9, Instant::now() + drive, || Ok(()))
            .await
            .expect("last handoff")
            .sent();
        let frame = wire.try_recv().expect("sent").into_request();
        assert_eq!(frame.timeout_ms, 30_000);
        tokio::time::advance(Duration::from_secs(8)).await;
        assert!(!c.lease.current());
        tx.try_send(Ok(item(frame.request_id, 3))).expect("reader retained");
        tx.try_send(Ok(item(frame.request_id, 0))).expect("reader retained");
        for slot in [3, 0] {
            assert_eq!(sent.rx.recv().await.expect("receipt").expect("item").item_index, slot);
        }
        assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW);
        drop(tx);
        task.await.expect("reader");
    }

    fn retired(last: u64) -> RenameStreamResponse {
        RenameStreamResponse {
            request_id: 0,
            result: Some(Outcome::RetiredAfterRequestId(last)),
        }
    }

    #[tokio::test]
    async fn rename_stream_retirement_rejects_unread_before_draining_accepted_receipts() {
        let (c, reader, _wire) = channel();
        let end = Instant::now() + Duration::from_secs(5);
        let mut first = c.submit(batch(), 9, end, || Ok(())).await.expect("accepted").sent();
        let mut waiting = c.submit(batch(), 9, end, || Ok(())).await.expect("waiting").sent();
        let mut unread = c.submit(batch(), 9, end, || Ok(())).await.expect("unread").sent();
        let (tx, frames) = mpsc::channel(4);
        let task = tokio::spawn(reader.drain(ReceiverStream::new(frames), end));
        tx.send(Ok(retired(2))).await.expect("retire");
        assert!(matches!(unread.rx.recv().await, Some(Err(RenameBatchFailure::Rejected(_)))));
        assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW - 2);
        assert!(matches!(
            c.submit(batch(), 9, end, || panic!("retired handoff")).await,
            Ok(Submission::Unsent(_))
        ));
        tx.send(Ok(RenameStreamResponse {
            request_id: 2,
            result: Some(Outcome::RejectedCode(Code::Unavailable.into())),
        }))
        .await
        .expect("queued rejection");
        tx.send(Ok(item(1, 3))).await.expect("accepted receipt");
        drop(tx);
        task.await.expect("drain");
        assert!(matches!(waiting.rx.recv().await, Some(Err(RenameBatchFailure::Rejected(_)))));
        assert_eq!(first.rx.recv().await.expect("receipt").expect("item").item_index, 3);
        assert!(first.rx.recv().await.is_none(), "missing accepted slot stays uncertain");
        assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW);
    }

    #[tokio::test]
    async fn rename_stream_retirement_requires_a_consistent_boundary() {
        let (c, reader, _wire) = channel();
        let end = Instant::now() + Duration::from_secs(5);
        let mut pending = c.submit(batch(), 9, end, || Ok(())).await.expect("batch").sent();
        let mut invalid = retired(0);
        invalid.request_id = 1;
        assert!(reader.deliver(invalid).is_err());
        assert!(reader.deliver(retired(2)).is_err());
        reader.deliver(item(1, 0)).expect("first slot");
        assert!(reader.deliver(retired(0)).is_err());
        reader.deliver(retired(1)).expect("valid boundary");
        assert!(reader.deliver(retired(1)).is_err());
        reader.deliver(item(1, 3)).expect("last slot");
        assert!(pending.rx.recv().await.expect("slot").is_ok());
        assert!(pending.rx.recv().await.expect("slot").is_ok());
        assert!(pending.rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn rename_stream_eof_without_retirement_never_proves_rejection() {
        let (c, reader, _wire) = channel();
        let end = Instant::now() + Duration::from_secs(5);
        let mut pending = c.submit(batch(), 9, end, || Ok(())).await.expect("batch").sent();
        reader.drain(tokio_stream::empty(), end).await;
        assert!(pending.rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn rename_stream_correlated_rejection_preserves_sibling_and_terminal_status() {
        let (c, reader, _wire) = channel();
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut first = c.submit(batch(), 9, deadline, || Ok(())).await.expect("first").sent();
        let mut second = c.submit(batch(), 9, deadline, || Ok(())).await.expect("second").sent();
        let rejection = |request_id, code: Code| RenameStreamResponse {
            request_id,
            result: Some(Outcome::RejectedCode(code.into())),
        };
        assert!(reader.deliver(rejection(2, Code::Ok)).is_err());
        reader.deliver(item(1, 3)).expect("sibling slot");
        assert!(reader.deliver(rejection(1, Code::FailedPrecondition)).is_err());
        reader
            .deliver(rejection(2, Code::FailedPrecondition))
            .expect("batch rejection");
        assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW - 1);
        let Err(RenameBatchFailure::Rejected(DiskError::Io(error))) = second.rx.recv().await.expect("rejection") else {
            panic!("expected a typed rejection")
        };
        let status = super::super::client::embedded_tonic_status(&error).expect("RPC status");
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert!(second.rx.recv().await.is_none());
        reader
            .drain(tokio_stream::iter([Err(tonic::Status::cancelled("connection lost"))]), deadline)
            .await;
        assert_eq!(first.rx.recv().await.expect("sibling").expect("item").item_index, 3);
        assert!(
            matches!(first.rx.recv().await, Some(Err(RenameBatchFailure::Ambiguous(DiskError::Io(err)))) if DiskError::io_error_is_rpc_cancelled(&err))
        );
        assert!(first.rx.recv().await.is_none());
        assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW);
    }

    #[tokio::test(start_paused = true)]
    async fn rename_stream_reader_loss_during_signing_rejects_queued_handoff() {
        let (c, reader, mut wire) = channel();
        let front = c.reserve_turn().expect("other signing request");
        let next = c.submit(batch(), 9, Instant::now() + Duration::from_secs(3), || panic!("closed session dispatch"));
        tokio::pin!(next);
        assert!(futures::poll!(&mut next).is_pending());
        drop(reader);
        drop(front);
        assert!(matches!(next.await, Ok(Submission::Unsent(original)) if original == batch()));
        assert!(wire.try_recv().is_err());
        assert!(c.order.lock().queue.is_empty());
        assert_eq!(c.window.available_permits(), RENAME_STREAM_WINDOW);
    }
}
