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
use futures::{Stream, StreamExt, TryStreamExt, stream};
use rustfs_protos::{
    RENAME_STREAM_LIFETIME, RENAME_STREAM_LIMIT, RENAME_STREAM_WINDOW,
    proto_gen::node_service::{
        RenameStreamRequest, RenameStreamResponse,
        rename_stream_response::Result as Outcome,
        rename_stream_service_server::{RenameStreamService, RenameStreamServiceServer},
    },
};
use std::{
    net::IpAddr,
    sync::Arc,
    task::{Poll, ready},
    time::{SystemTime, UNIX_EPOCH},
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
fn scheduled_replies<S>(
    batches: impl Stream<Item = Result<S, Status>>,
) -> impl Stream<Item = Result<RenameStreamResponse, Status>>
where
    S: Stream<Item = Result<RenameStreamResponse, Status>> + Unpin,
{
    let mut input = Box::pin(batches);
    let mut replies = stream::SelectAll::new();
    let mut eof = false;
    let mut flush = false;
    stream::poll_fn(move |cx| {
        if let Poll::Ready(Some(item)) = replies.poll_next_unpin(cx) {
            flush = true;
            return Poll::Ready(Some(item));
        }
        if eof {
            return if replies.is_empty() {
                Poll::Ready(None)
            } else {
                Poll::Pending
            };
        }
        if replies.len() == RENAME_STREAM_WINDOW {
            return Poll::Pending;
        }
        if !std::mem::take(&mut flush) {
            match ready!(input.as_mut().poll_next(cx)) {
                Some(Ok(batch)) => replies.push(batch),
                Some(Err(status)) => return Poll::Ready(Some(Err(status))),
                None => {
                    eof = true;
                    return if replies.is_empty() {
                        Poll::Ready(None)
                    } else {
                        Poll::Pending
                    };
                }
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
        let limit = RENAME_STREAM_LIMIT.min(rustfs_protos::internode_rpc_max_message_size());
        RenameStreamServiceServer::new(Service {
            node: Arc::new(self),
            shutdown,
            rotation,
        })
        .max_decoding_message_size(limit)
        .max_encoding_message_size(limit)
    }
}

fn validate(frame: &RenameStreamRequest, previous: u64, now_ms: u128) -> Result<(), Status> {
    if frame.request_id <= previous
        || !frame.fits_stream_limit()
        || !frame.batch.as_ref().is_some_and(|b| (1..=16).contains(&b.items.len()))
    {
        return Err(Status::invalid_argument("invalid rename stream frame"));
    }
    if u128::from(frame.expires_at_ms) <= now_ms {
        return Err(Status::deadline_exceeded("expired rename batch"));
    }
    Ok(())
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
        let session = SESSIONS
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("rename session limit"))?;
        let session_id = Uuid::new_v4();
        let node = self.node.clone();
        let rotation = self.rotation.clone();
        let shutdown = self.shutdown.clone();
        let started = tokio::time::Instant::now();
        let mut previous = 0;
        let batches = request
            .into_inner()
            .and_then(|frame| async move {
                let permit = GROUPS
                    .acquire()
                    .await
                    .map_err(|_| Status::unavailable("rename admission closed"))?;
                Ok((frame, permit))
            })
            .map(move |item| {
                let (frame, permit) = item?;
                let now_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| Status::unavailable("server clock unavailable"))?
                    .as_millis();
                validate(&frame, previous, now_ms)?;
                let id = frame.request_id;
                crate::storage::storage_api::ecstore_rpc::verify_rename_stream_frame(
                    &frame,
                    session_id,
                    &peer.audience,
                    peer.peer_ip,
                )
                .map_err(|_| Status::permission_denied("invalid rename frame proof"))?;
                previous = id;
                let batch = frame.batch.ok_or_else(|| Status::invalid_argument("missing rename batch"))?;
                let replies = node.dispatch_verified_rename_batch(batch, Some(permit))?.into_inner();
                Ok::<_, Status>(replies.map_ok(move |result| RenameStreamResponse {
                    request_id: id,
                    result: Some(Outcome::Item(result)),
                }))
            });
        let ready = stream::once(async move {
            Ok(RenameStreamResponse {
                request_id: 0,
                result: Some(Outcome::ReadySessionV1(session_id.as_bytes().to_vec().into())),
            })
        });
        let replies = ready.chain(scheduled_replies(batches)).take_until(async move {
            let _session = session;
            tokio::select! {
                ()=shutdown.cancelled()=>{},
                ()=rotation.cancelled()=>{},
                ()=tokio::time::sleep_until(started+RENAME_STREAM_LIFETIME)=>{},
            }
        });
        Ok(Response::new(Box::pin(replies)))
    }
}

#[cfg(test)]
mod tests {
    use super::{scheduled_replies, validate};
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

    proptest::proptest! {
        #[test]
        fn rename_stream_frame_limits(id:u64,previous:u64,count in 0usize..20, expires in 0u64..200){
            let frame=RenameStreamRequest{request_id:id,expires_at_ms:expires,
                batch:Some(RenameDataBatchRequest{items:vec![RenameDataBatchItem::default();count],..Default::default()}),
                ..Default::default()};
            let valid=id>previous && expires>100 && (1..=16).contains(&count);
            proptest::prop_assert_eq!(validate(&frame,previous,100).is_ok(),valid);
        }
    }

    #[test]
    fn rename_stream_rejects_missing_and_oversized_batches() {
        let mut frame = RenameStreamRequest {
            request_id: 1,
            expires_at_ms: 100,
            ..Default::default()
        };
        assert!(validate(&frame, 0, 99).is_err());
        frame.batch = Some(RenameDataBatchRequest {
            items: vec![RenameDataBatchItem::default()],
            ..Default::default()
        });
        assert!(validate(&frame, 0, 99).is_ok());
        frame.nonce = "a".repeat(RENAME_STREAM_LIMIT);
        assert!(validate(&frame, 0, 99).is_err());
    }
}
