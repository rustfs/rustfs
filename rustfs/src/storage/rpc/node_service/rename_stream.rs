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

//! A frame authorizes one ordinary batch. The disk task retains its permit
//! through publication even if the peer disconnects midway through its replies.

use super::{NodeService, ResponseStream};
use futures::{FutureExt, Stream, StreamExt, TryStreamExt, stream};
use rustfs_protos::{
    RENAME_STREAM_LIFETIME, RENAME_STREAM_WINDOW,
    proto_gen::node_service::{
        RenameDataBatchRequest, RenameDataBatchResult, RenameStreamRequest, RenameStreamResponse,
        rename_stream_response::Result as Outcome,
        rename_stream_service_server::{RenameStreamService, RenameStreamServiceServer},
    },
};
use std::{
    net::IpAddr,
    sync::Arc,
    task::{Poll, ready},
    time::Duration,
};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

static SESSIONS: Semaphore = Semaphore::const_new(64);
static GROUPS: Semaphore = Semaphore::const_new(256);

// Poll disk replies before pulling another signed batch. Tonic buffers a run
// of ready frames until its encoder fills or the source returns Pending.
// Yield after a burst so the first results can leave before more disk work.
fn scheduled_replies<S, F>(
    batches: impl Stream<Item = Result<(u64, F), Status>>,
    retire: impl Future<Output = ()>,
) -> impl Stream<Item = Result<RenameStreamResponse, Status>>
where
    S: Stream<Item = Result<RenameStreamResponse, Status>> + Unpin,
    F: Future<Output = S>,
{
    let mut input = Box::pin(batches);
    let mut replies = stream::SelectAll::new();
    let mut retire = Box::pin(retire);
    let mut admitting = Box::pin(None::<F>);
    let mut last_admitted = 0;
    let mut eof = false;
    let mut terminal = None;
    let mut flush = false;
    stream::poll_fn(move |cx| {
        // Poll retirement even when the window is full or disk replies are
        // continuously ready. No new input is polled after sending this fence.
        if !eof && retire.poll_unpin(cx).is_ready() {
            eof = true;
            return Poll::Ready(Some(Ok(RenameStreamResponse {
                request_id: 0,
                result: Some(Outcome::RetiredAfterRequestId(last_admitted)),
            })));
        }
        if eof && admitting.is_some() {
            // Dispatch has never returned Ready, so this verified frame is
            // still waiting for a permit and cannot have published.
            admitting.as_mut().set(None);
            return Poll::Ready(Some(Ok(RenameStreamResponse {
                request_id: last_admitted,
                result: Some(Outcome::RejectedCode(tonic::Code::Unavailable.into())),
            })));
        }
        if let Poll::Ready(Some(item)) = replies.poll_next_unpin(cx) {
            flush = true;
            return Poll::Ready(Some(item));
        }
        if eof && !replies.is_empty() || replies.len() == RENAME_STREAM_WINDOW {
            return Poll::Pending;
        }
        if !std::mem::take(&mut flush) {
            if eof {
                return Poll::Ready(terminal.take().map(Err));
            }
            if admitting.is_none() {
                match ready!(input.as_mut().poll_next(cx)) {
                    Some(Ok((id, dispatch))) => {
                        last_admitted = id;
                        admitting.as_mut().set(Some(dispatch));
                    }
                    end => {
                        terminal = end.and_then(Result::err);
                        eof = true;
                        return if replies.is_empty() {
                            Poll::Ready(terminal.take().map(Err))
                        } else {
                            Poll::Pending
                        };
                    }
                }
            }
            if let Some(dispatch) = admitting.as_mut().as_pin_mut() {
                replies.push(ready!(dispatch.poll(cx)));
                admitting.as_mut().set(None);
            }
        }
        // At most one new batch per poll. Newly inserted streams have not
        // registered their wakers yet, and a flush skipped polling input.
        cx.waker().wake_by_ref();
        Poll::Pending
    })
}

#[derive(Clone)]
pub(crate) struct RenameStreamPeer {
    pub(crate) audience: String,
    pub(crate) peer_ip: Option<IpAddr>,
}

pub(crate) struct Service {
    node: Arc<NodeService>,
    shutdown: CancellationToken,
    rotation: CancellationToken,
}

impl NodeService {
    pub(crate) fn into_rename_stream_service(
        self,
        shutdown: CancellationToken,
        rotation: CancellationToken,
    ) -> RenameStreamServiceServer<Service> {
        RenameStreamServiceServer::new(Service {
            node: Arc::new(self),
            shutdown,
            rotation,
        })
        .with_rename_limits()
    }
}

fn validate(frame: &RenameStreamRequest, previous: u64) -> Result<(), Status> {
    if frame.request_id <= previous
        || frame.timeout_ms == 0
        || !frame.fits_stream_limit()
        || !frame.batch.as_ref().is_some_and(|b| (1..=16).contains(&b.items.len()))
    {
        return Err(Status::invalid_argument("invalid rename stream frame"));
    }
    Ok(())
}

// Only a verified batch that has not started disk work can return a rejection.
// Never turn a terminal transport error into evidence about an individual write.
fn batch_replies(
    id: u64,
    result: Result<Response<ResponseStream<RenameDataBatchResult>>, Status>,
) -> ResponseStream<RenameStreamResponse> {
    match result {
        Ok(response) => Box::pin(response.into_inner().map_ok(move |item| RenameStreamResponse {
            request_id: id,
            result: Some(Outcome::Item(item)),
        })),
        Err(status) => Box::pin(stream::iter([Ok(RenameStreamResponse {
            request_id: id,
            result: Some(Outcome::RejectedCode(i32::from(status.code()))),
        })])),
    }
}

async fn dispatch(
    node: Arc<NodeService>,
    batch: RenameDataBatchRequest,
    deadline: tokio::time::Instant,
    groups: &'static Semaphore,
) -> Result<Response<ResponseStream<RenameDataBatchResult>>, Status> {
    let permit = tokio::time::timeout_at(deadline, groups.acquire())
        .await
        .map_err(|_| Status::deadline_exceeded("expired rename batch"))?
        .map_err(|_| Status::unavailable("rename admission closed"))?;
    if tokio::time::Instant::now() >= deadline {
        return Err(Status::deadline_exceeded("expired rename batch"));
    }
    node.dispatch_verified_rename_batch(batch, Some(permit))
}

fn session_replies<F>(
    input: impl Stream<Item = Result<(u64, F), Status>>,
    shutdown: CancellationToken,
    rotation: CancellationToken,
    expires: tokio::time::Instant,
) -> impl Stream<Item = Result<RenameStreamResponse, Status>>
where
    F: Future<Output = Result<Response<ResponseStream<RenameDataBatchResult>>, Status>>,
{
    let retire = async move {
        tokio::select! {
            () = shutdown.cancelled() => {},
            () = rotation.cancelled() => {},
            () = tokio::time::sleep_until(expires) => {},
        }
    };
    let batches = input.map_ok(|(id, dispatch)| (id, dispatch.map(move |result| batch_replies(id, result))));
    scheduled_replies(batches, retire)
}

#[tonic::async_trait]
impl RenameStreamService for Service {
    type RenameDataStreamStream = ResponseStream<RenameStreamResponse>;
    async fn rename_data_stream(
        &self,
        mut request: Request<Streaming<RenameStreamRequest>>,
    ) -> Result<Response<Self::RenameDataStreamStream>, Status> {
        let peer = request
            .extensions_mut()
            .remove::<RenameStreamPeer>()
            .ok_or_else(|| Status::unauthenticated("missing verified rename stream peer"))?;
        if request
            .metadata()
            .get(rustfs_protos::RENAME_STREAM_VERSION_HEADER)
            .is_none_or(|v| v != rustfs_protos::RENAME_STREAM_VERSION)
        {
            return Err(Status::unimplemented("rename stream requires v3"));
        }
        if self.rotation.is_cancelled() || self.shutdown.is_cancelled() {
            return Err(Status::unavailable("rename stream retiring"));
        }
        let session = SESSIONS
            .try_acquire()
            .map_err(|_| Status::resource_exhausted(rustfs_protos::RENAME_STREAM_SESSION_LIMIT))?;
        let session_id = Uuid::new_v4();
        let node = self.node.clone();
        let rotation = self.rotation.clone();
        let shutdown = self.shutdown.clone();
        let started = tokio::time::Instant::now();
        let mut previous = 0;
        let batches = request.into_inner().map(move |item| {
            let frame = item?;
            validate(&frame, previous)?;
            let id = frame.request_id;
            let budget = Duration::from_millis(u64::from(frame.timeout_ms)).min(RENAME_STREAM_LIFETIME);
            let deadline = tokio::time::Instant::now() + budget;
            crate::storage::storage_api::ecstore_rpc::verify_rename_stream_frame(
                &frame,
                session_id,
                &peer.audience,
                peer.peer_ip,
            )
            .map_err(|_| Status::permission_denied("invalid rename frame proof"))?;
            previous = id;
            let batch = frame.batch.ok_or_else(|| Status::invalid_argument("missing rename batch"))?;
            Ok((id, dispatch(Arc::clone(&node), batch, deadline, &GROUPS)))
        });
        let ready = stream::once(async move {
            Ok(RenameStreamResponse {
                request_id: 0,
                result: Some(Outcome::ReadySessionV3(session_id.as_bytes().to_vec().into())),
            })
        });
        let replies = session_replies(batches, shutdown, rotation, started + RENAME_STREAM_LIFETIME);
        // Keep the session charged through the last accepted receipt.
        let output = ready.chain(replies).inspect(move |_| {
            let _ = &session;
        });
        Ok(Response::new(Box::pin(output)))
    }
}

#[cfg(test)]
mod tests {
    use super::validate;
    use futures::{StreamExt, stream};
    use rustfs_protos::{
        RENAME_STREAM_LIMIT, RENAME_STREAM_WINDOW,
        proto_gen::node_service::{
            RenameDataBatchItem, RenameDataBatchRequest, RenameStreamRequest, RenameStreamResponse,
            rename_stream_response::Result as Outcome,
        },
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio_stream::wrappers::ReceiverStream;

    fn scheduled_replies<S>(
        batches: impl futures::Stream<Item = Result<S, tonic::Status>>,
    ) -> impl futures::Stream<Item = Result<RenameStreamResponse, tonic::Status>>
    where
        S: futures::Stream<Item = Result<RenameStreamResponse, tonic::Status>> + Unpin,
    {
        super::scheduled_replies(
            batches.map(|batch| batch.map(|replies| (1, std::future::ready(replies)))),
            std::future::pending(),
        )
    }

    fn reply(id: u64) -> RenameStreamResponse {
        RenameStreamResponse {
            request_id: id,
            result: Some(Outcome::Item(Default::default())),
        }
    }

    #[tokio::test]
    async fn rename_stream_flushes_ready_reply_before_dispatching_another_batch() {
        let dispatched = AtomicUsize::new(0);
        let batches = stream::iter(1..=3).map(|id| {
            dispatched.fetch_add(1, Ordering::Relaxed);
            Ok(stream::iter([Ok(reply(id))]))
        });
        let mut replies = scheduled_replies(batches);
        for id in 1..=3 {
            let result = replies.next().await.expect("response").expect("success");
            assert_eq!(result.request_id, id);
            assert_eq!(dispatched.load(Ordering::Relaxed), usize::try_from(id).expect("small ID"));
            // Tonic may poll for more frames synchronously. Give it a flush
            // boundary without running the next batch's authentication.
            assert!(futures::poll!(replies.next()).is_pending());
            assert_eq!(dispatched.load(Ordering::Relaxed), usize::try_from(id).expect("small ID"));
        }
        assert!(replies.next().await.is_none());
    }

    #[tokio::test]
    async fn rename_stream_fatal_input_drains_accepted_replies_before_status() {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let batches = stream::iter([Ok(ReceiverStream::new(rx)), Err(tonic::Status::permission_denied("proof"))]);
        let mut replies = scheduled_replies(batches);
        assert!(futures::poll!(replies.next()).is_pending());
        assert!(futures::poll!(replies.next()).is_pending(), "must retain the first batch");
        tx.try_send(Ok(reply(1))).expect("accepted work still has a receiver");
        drop(tx);
        assert_eq!(replies.next().await.expect("receipt").expect("success").request_id, 1);
        assert!(futures::poll!(replies.next()).is_pending(), "flush before terminal status");
        assert_eq!(
            replies.next().await.expect("status").expect_err("invalid proof").code(),
            tonic::Code::PermissionDenied
        );
        assert!(replies.next().await.is_none());
    }

    #[tokio::test]
    async fn rename_stream_slow_first_batch_does_not_block_later_completion_or_eof_drain() {
        let (first, rx1) = tokio::sync::mpsc::channel(1);
        let (second, rx2) = tokio::sync::mpsc::channel(1);
        let batches = stream::iter([rx1, rx2]).map(|rx| Ok(ReceiverStream::new(rx)));
        let mut replies = scheduled_replies(batches);
        second.try_send(Ok(reply(2))).expect("second ready");
        drop(second);
        assert_eq!(replies.next().await.expect("response").expect("success").request_id, 2);
        assert!(futures::poll!(replies.next()).is_pending());
        assert!(futures::poll!(replies.next()).is_pending());
        first.try_send(Ok(reply(1))).expect("first after input EOF");
        drop(first);
        assert_eq!(replies.next().await.expect("response").expect("success").request_id, 1);
        assert!(replies.next().await.is_none());
    }

    #[tokio::test]
    async fn rename_stream_bounds_inflight_batches_and_wakes_on_credit_return() {
        let mut senders = Vec::new();
        let mut batches = Vec::new();
        for _ in 0..=RENAME_STREAM_WINDOW {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            senders.push(tx);
            batches.push(Ok(ReceiverStream::new(rx)));
        }
        let admitted = AtomicUsize::new(0);
        let mut replies = scheduled_replies(stream::iter(batches).inspect(|_| {
            admitted.fetch_add(1, Ordering::Relaxed);
        }));
        for _ in 0..=RENAME_STREAM_WINDOW {
            assert!(futures::poll!(replies.next()).is_pending());
        }
        assert_eq!(admitted.load(Ordering::Relaxed), RENAME_STREAM_WINDOW);
        senders.last().expect("waiting batch").try_send(Ok(reply(99))).expect("ready");
        drop(senders.remove(0));
        let last = tokio::time::timeout(std::time::Duration::from_secs(2), replies.next())
            .await
            .expect("window must reopen")
            .expect("reply")
            .expect("success");
        assert_eq!(last.request_id, 99);
        assert_eq!(admitted.load(Ordering::Relaxed), RENAME_STREAM_WINDOW + 1);
    }

    #[tokio::test(start_paused = true)]
    async fn rename_stream_retirement_preempts_a_full_window_and_ready_receipts() {
        let rotation = tokio_util::sync::CancellationToken::new();
        let mut senders = Vec::new();
        let mut batches = Vec::new();
        for id in 1..=RENAME_STREAM_WINDOW {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            senders.push(tx);
            let id = u64::try_from(id).expect("small ID") * 2;
            batches.push(Ok((id, std::future::ready(ReceiverStream::new(rx)))));
        }
        let mut output = super::scheduled_replies(stream::iter(batches), rotation.clone().cancelled_owned());
        for _ in 0..RENAME_STREAM_WINDOW {
            assert!(futures::poll!(output.next()).is_pending());
        }
        senders[0].try_send(Ok(reply(2))).expect("ready disk receipt");
        rotation.cancel();
        let marker = output.next().await.expect("marker").expect("success");
        assert_eq!(marker.request_id, 0);
        assert_eq!(
            marker.result,
            Some(Outcome::RetiredAfterRequestId(u64::try_from(RENAME_STREAM_WINDOW).expect("window") * 2))
        );
        drop(senders);
        assert_eq!(output.next().await.expect("receipt").expect("success").request_id, 2);
        assert!(output.next().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn rename_stream_retirement_stops_admission_and_drains_accepted_work() {
        for cause in ["lifetime", "rotation", "shutdown"] {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let shutdown = tokio_util::sync::CancellationToken::new();
            let rotation = tokio_util::sync::CancellationToken::new();
            let end = tokio::time::Instant::now() + rustfs_protos::RENAME_STREAM_LIFETIME;
            let mut accepted = Some(rx);
            let input = stream::iter(1..=3).map(move |id| {
                assert!(id < 3, "no admission after retirement");
                let rx = accepted.take();
                Ok((id, async move {
                    let Some(rx) = rx else { return std::future::pending().await };
                    let replies: super::ResponseStream<_> = Box::pin(ReceiverStream::new(rx));
                    Ok(tonic::Response::new(replies))
                }))
            });
            let mut output = std::pin::pin!(super::session_replies(input, shutdown.clone(), rotation.clone(), end));
            assert!(futures::poll!(output.next()).is_pending(), "first batch dispatched");
            assert!(futures::poll!(output.next()).is_pending(), "second batch queued");
            match cause {
                "rotation" => rotation.cancel(),
                "shutdown" => shutdown.cancel(),
                _ => tokio::time::advance(rustfs_protos::RENAME_STREAM_LIFETIME).await,
            }
            let marker = output.next().await.expect("retirement").expect("response");
            assert_eq!(marker.request_id, 0, "announce retirement before draining");
            assert_eq!(marker.result, Some(Outcome::RetiredAfterRequestId(2)));
            let rejected = output.next().await.expect("rejection").expect("response");
            assert_eq!(rejected.request_id, 2);
            assert_eq!(rejected.result, Some(Outcome::RejectedCode(tonic::Code::Unavailable.into())));
            assert!(futures::poll!(output.next()).is_pending(), "{cause} must drain");
            tx.try_send(Ok(Default::default())).expect("late receipt");
            drop(tx);
            assert_eq!(output.next().await.expect("receipt").expect("success").request_id, 1);
            assert!(output.next().await.is_none(), "no admission after {cause}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rename_stream_queued_expiry_and_precondition_do_not_close_sibling() {
        use super::{batch_replies, dispatch};
        use tonic::{Code, Status};
        static BUSY: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);
        let end = tokio::time::Instant::now() + std::time::Duration::from_millis(75);
        let node = std::sync::Arc::new(super::super::make_server());
        let expired = dispatch(node, RenameDataBatchRequest::default(), end, &BUSY).await;
        assert_eq!(tokio::time::Instant::now(), end);
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let sibling = batch_replies(1, Ok(tonic::Response::new(Box::pin(ReceiverStream::new(rx)))));
        let batches = stream::iter([
            Ok(sibling),
            Ok(batch_replies(2, expired)),
            Ok(batch_replies(3, Err(Status::failed_precondition("incarnation required")))),
        ]);
        let mut replies = scheduled_replies(batches);
        for (id, code) in [(2, Code::DeadlineExceeded), (3, Code::FailedPrecondition)] {
            let rejection = replies.next().await.expect("response").expect("per-batch result");
            assert_eq!(rejection.request_id, id);
            assert_eq!(rejection.result, Some(Outcome::RejectedCode(i32::from(code))));
        }
        tx.try_send(Ok(Default::default())).expect("first batch still draining");
        drop(tx);
        assert_eq!(replies.next().await.expect("receipt").expect("success").request_id, 1);
        assert!(replies.next().await.is_none());
    }

    proptest::proptest! {
        #[test]
        fn rename_stream_frame_limits(id:u64,previous:u64,count in 0usize..20, timeout_ms in 0u32..200){
            let frame=RenameStreamRequest{request_id:id,timeout_ms,
                batch:Some(RenameDataBatchRequest{items:vec![RenameDataBatchItem::default();count],..Default::default()}),
                ..Default::default()};
            let valid=id>previous && timeout_ms>0 && (1..=16).contains(&count);
            proptest::prop_assert_eq!(validate(&frame,previous).is_ok(),valid);
        }
    }

    #[test]
    fn rename_stream_rejects_missing_and_oversized_batches() {
        let mut frame = RenameStreamRequest {
            request_id: 1,
            timeout_ms: 100,
            ..Default::default()
        };
        assert!(validate(&frame, 0).is_err());
        frame.batch = Some(RenameDataBatchRequest {
            items: vec![RenameDataBatchItem::default()],
            ..Default::default()
        });
        assert!(validate(&frame, 0).is_ok());
        frame.nonce = "a".repeat(RENAME_STREAM_LIMIT);
        assert!(validate(&frame, 0).is_err());
    }
}
