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

use super::{NodeService, ResponseStream};
use futures::{StreamExt, TryStreamExt, stream};
use prost::Message;
use rustfs_protos::{
    READ_STREAM_LIFETIME, READ_STREAM_REQUEST_LIMIT, READ_STREAM_RESPONSE_LIMIT, READ_STREAM_VERSION,
    proto_gen::node_service::{
        ReadVersionStreamRequest, ReadVersionStreamResponse,
        read_version_service_server::{ReadVersionService, ReadVersionServiceServer},
        read_version_stream_response::Result as Outcome,
    },
};
use std::{sync::Arc, time::Duration};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming};

const PARALLEL_READS: usize = 32;
static SESSIONS: Semaphore = Semaphore::const_new(64);
static DISK_READS: Semaphore = Semaphore::const_new(256);

pub(crate) struct Service {
    node: Arc<NodeService>,
    shutdown: CancellationToken,
    rotation: CancellationToken,
}

impl NodeService {
    pub(crate) fn into_read_version_service(
        self,
        shutdown: CancellationToken,
        rotation: CancellationToken,
    ) -> ReadVersionServiceServer<Service> {
        let limit = rustfs_protos::internode_rpc_max_message_size();
        ReadVersionServiceServer::new(Service {
            node: Arc::new(self),
            shutdown,
            rotation,
        })
        .max_decoding_message_size(READ_STREAM_REQUEST_LIMIT.min(limit))
        .max_encoding_message_size(READ_STREAM_RESPONSE_LIMIT.min(limit))
    }
}

fn validate_frame(frame: &ReadVersionStreamRequest, previous: &mut u64) -> Result<(), Status> {
    let request = frame
        .request
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("missing read"))?;
    if frame.request_id <= *previous
        || frame.timeout_ms == 0
        || request.disk.is_empty()
        || request.volume.is_empty()
        || request.path.is_empty()
        || request.opts_bin.is_empty()
        || !request.opts.is_empty()
    {
        return Err(Status::invalid_argument("invalid read stream frame"));
    }
    *previous = frame.request_id;
    Ok(())
}

fn reply(request_id: u64, result: Outcome) -> ReadVersionStreamResponse {
    ReadVersionStreamResponse {
        request_id,
        result: Some(result),
    }
}

async fn read(node: Arc<NodeService>, frame: ReadVersionStreamRequest) -> Result<ReadVersionStreamResponse, Status> {
    let id = frame.request_id;
    let Some(request) = frame.request else {
        return Err(Status::invalid_argument("missing read"));
    };
    let Ok(_permit) = DISK_READS.try_acquire() else {
        return Ok(reply(id, Outcome::Busy(true)));
    };
    let budget = Duration::from_millis(u64::from(frame.timeout_ms)).min(READ_STREAM_LIFETIME);
    let result = tokio::time::timeout(budget, node.handle_read_version(Request::new(request))).await;
    let response = match result {
        Err(_) => return Ok(reply(id, Outcome::TimedOut(true))),
        Ok(Err(e)) if e.code() == tonic::Code::ResourceExhausted => return Ok(reply(id, Outcome::Busy(true))),
        Ok(result) => reply(id, Outcome::Response(result?.into_inner())),
    };
    if response.encoded_len() > READ_STREAM_RESPONSE_LIMIT.min(rustfs_protos::internode_rpc_max_message_size()) {
        return Ok(reply(id, Outcome::TooLarge(true)));
    }
    Ok(response)
}

#[tonic::async_trait]
impl ReadVersionService for Service {
    type ReadVersionStreamStream = ResponseStream<ReadVersionStreamResponse>;

    async fn read_version_stream(
        &self,
        request: Request<Streaming<ReadVersionStreamRequest>>,
    ) -> Result<Response<Self::ReadVersionStreamStream>, Status> {
        if !request.metadata().contains_key("x-rustfs-rpc-signature-v3") {
            return Err(Status::unauthenticated("read stream requires replay scope"));
        }
        if self.shutdown.is_cancelled() {
            return Err(Status::unavailable("server draining"));
        }
        // Reserve ID zero for pre-dispatch outcomes. A generic gRPC
        // ResourceExhausted may also be an authentication rejection.
        // A call racing GOAWAY has not dispatched any disk work.
        let Some(session) = SESSIONS.try_acquire().ok().filter(|_| !self.rotation.is_cancelled()) else {
            return Ok(Response::new(Box::pin(stream::once(async { Ok(reply(0, Outcome::Busy(true))) }))));
        };
        let shutdown = self.shutdown.clone();
        let rotation = self.rotation.clone();
        let generation = rustfs_tls_runtime::load_global_outbound_tls_generation();
        let node = self.node.clone();
        let mut previous = 0;
        let reads = request
            .into_inner()
            .map(move |item| {
                let frame = item?;
                validate_frame(&frame, &mut previous)?;
                let node = node.clone();
                Ok::<_, Status>(async move {
                    if generation != rustfs_tls_runtime::load_global_outbound_tls_generation() {
                        return Err(Status::unavailable("TLS generation changed"));
                    }
                    read(node, frame).await
                })
            })
            .try_buffer_unordered(PARALLEL_READS);
        let ready = stream::once(async { Ok(reply(0, Outcome::ReadyVersion(READ_STREAM_VERSION))) });
        let retired = rotation.clone();
        let output = ready
            .chain(reads)
            .take_until(async move {
                let _session = session;
                tokio::select! {
                    () = shutdown.cancelled() => {},
                    () = rotation.cancelled() => {},
                    () = tokio::time::sleep(READ_STREAM_LIFETIME) => {},
                }
            })
            .chain(
                stream::once(async move {
                    retired
                        .is_cancelled()
                        .then(|| Err(Status::aborted(rustfs_protos::READ_STREAM_TLS_RETIRED)))
                })
                .filter_map(futures::future::ready),
            );
        Ok(Response::new(Box::pin(output)))
    }
}

#[cfg(test)]
mod tests {
    use super::{ReadVersionStreamRequest, validate_frame};
    use rustfs_protos::proto_gen::node_service::ReadVersionRequest;

    #[test]
    fn read_version_stream_rejected_frame_never_rewinds_sequence() {
        let mut previous = 0;
        for id in [10, 5, 6] {
            let frame = ReadVersionStreamRequest {
                request_id: id,
                timeout_ms: 1,
                request: Some(ReadVersionRequest {
                    disk: "d".into(),
                    volume: "v".into(),
                    path: "k".into(),
                    opts_bin: vec![1].into(),
                    ..Default::default()
                }),
            };
            assert_eq!(validate_frame(&frame, &mut previous).is_ok(), id == 10);
            assert_eq!(previous, 10);
        }
    }

    proptest::proptest! {
        #[test]
        fn read_version_stream_frame_admission(id: u64, previous: u64, timeout_ms: u32, with_request: bool, data: Vec<u8>) {
            let frame = ReadVersionStreamRequest {
                request_id: id, timeout_ms,
                request: with_request.then(|| ReadVersionRequest {
                    disk: "d".into(), volume: "b".into(), path: "k".into(),
                    opts_bin: data.clone().into(), ..Default::default()
                }),
            };
            let mut cursor = previous;
            let valid = id > previous && timeout_ms > 0 && with_request && !data.is_empty();
            proptest::prop_assert_eq!(validate_frame(&frame,&mut cursor).is_ok(), valid);
            proptest::prop_assert_eq!(cursor, if valid { id } else { previous });
        }
    }
}
