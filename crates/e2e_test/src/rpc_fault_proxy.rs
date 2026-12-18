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

//! Method-selective faults without changing the server or gRPC body/trailers.

use crate::storage_api::multipart_source_rpc::{
    MULTIPART_SOURCE_PROTOCOL_VERSION, MultipartSourceOperation, MultipartSourceRequest as NativeSourceRequest,
};
use bytes::Bytes;
use http_body_util::{BodyExt as _, Full, Limited, combinators::BoxBody};
use hyper::{Request, body::Incoming, service::service_fn};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::{TokioExecutor, TokioIo},
    server::conn::auto,
};
use prost::Message as _;
use rustfs_protos::proto_gen::node_service::{
    BatchGenerallyLockRequest, DeleteRequest, GenerallyLockRequest, PreparePartTransactionResponse, ReadVersionRequest,
    RecoverMultipartSourceRequest, RenameDataResponse, ScannerScopedDirtyUsageAckRequest, SettlePartTransactionRequest,
    SettlePartTransactionResponse, WriteAllRequest,
};
use std::{
    collections::HashSet,
    io,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{Notify, watch},
    task::{JoinHandle, JoinSet},
};

type ProxyBody = BoxBody<Bytes, io::Error>;
type ProxyClient = Client<HttpConnector, ProxyBody>;

mod catalog;
pub(crate) use catalog::{CatalogRenameScope, CatalogRpcEvidence, CatalogRpcGate};
#[cfg(test)]
mod catalog_tests;

mod scoped_ack;
pub(crate) use scoped_ack::{ScopedAckFault, ScopedAckQueue, ScopedAckScope};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Disposition {
    Hold,
    Forward,
    Discard,
}

#[derive(Clone, Copy)]
enum MutationReply {
    None,
    Rename,
    PreparePart,
    SettlePart,
}

impl MutationReply {
    fn outcome(self, bytes: &[u8]) -> io::Result<Option<(bool, bool)>> {
        let result = match self {
            Self::None => return Ok(None),
            Self::Rename => {
                let reply = RenameDataResponse::decode(unary_payload(bytes)?).map_err(io::Error::other)?;
                (reply.success, reply.error.is_some())
            }
            Self::PreparePart => {
                let reply = PreparePartTransactionResponse::decode(unary_payload(bytes)?).map_err(io::Error::other)?;
                (reply.success, reply.error.is_some())
            }
            Self::SettlePart => {
                let reply = SettlePartTransactionResponse::decode(unary_payload(bytes)?).map_err(io::Error::other)?;
                (reply.success, reply.error.is_some())
            }
        };
        Ok(Some(result))
    }
}

struct PauseState {
    methods: Vec<&'static str>,
    scope: Option<Vec<u8>>,
    inspection_path: Option<Vec<u8>>,
    unsupported_inspection_routes: Mutex<HashSet<String>>,
    limit: usize,
    retain_after_disconnect: bool,
    refused_mutations: AtomicUsize,
    successful_mutation_replies: AtomicUsize,
    settle_commits: AtomicUsize,
    settle_rollbacks: AtomicUsize,
    responses: AtomicUsize,
    matched: AtomicUsize,
    abort_marker_writes: AtomicUsize,
    blocked: AtomicUsize,
    forwarded: AtomicUsize,
    forwarded_routes: Mutex<HashSet<String>>,
    record_lock_owners: bool,
    lock_owner: Option<String>,
    forwarded_lock_owners: Mutex<HashSet<String>>,
    reached: Notify,
    release: watch::Sender<Disposition>,
}

type PauseSlot = Arc<Mutex<Option<Arc<PauseState>>>>;
type LateRequests = Arc<Mutex<Option<Vec<tokio::task::AbortHandle>>>>;

pub(crate) struct RpcPause {
    state: Arc<PauseState>,
    slot: PauseSlot,
}

impl RpcPause {
    pub(crate) fn hits(&self) -> usize {
        self.state.blocked.load(Ordering::SeqCst)
    }

    /// Selected RPCs with successful HTTP/gRPC response headers, excluding
    /// discarded packets. This does not prove a successful gRPC trailer or ACK apply.
    pub(crate) fn forwarded(&self) -> usize {
        self.state.forwarded.load(Ordering::SeqCst)
    }

    pub(crate) fn forwarded_routes(&self) -> usize {
        self.state.forwarded_routes.lock().expect("RPC route observations").len()
    }

    pub(crate) fn forwarded_lock_owners(&self) -> usize {
        self.state
            .forwarded_lock_owners
            .lock()
            .expect("RPC lock owner observations")
            .len()
    }

    pub(crate) fn has_forwarded_lock_owner(&self, owner: &str) -> bool {
        self.state
            .forwarded_lock_owners
            .lock()
            .expect("RPC lock owner observations")
            .contains(owner)
    }

    pub(crate) fn responses(&self) -> usize {
        self.state.responses.load(Ordering::SeqCst)
    }

    pub(crate) fn refused_mutations(&self) -> usize {
        self.state.refused_mutations.load(Ordering::SeqCst)
    }

    pub(crate) fn successful_mutation_replies(&self) -> usize {
        self.state.successful_mutation_replies.load(Ordering::SeqCst)
    }

    pub(crate) fn retained_settle_actions(&self) -> (usize, usize) {
        (
            self.state.settle_commits.load(Ordering::SeqCst),
            self.state.settle_rollbacks.load(Ordering::SeqCst),
        )
    }

    pub(crate) fn unsupported_source_inspection_routes(&self) -> HashSet<String> {
        self.state
            .unsupported_inspection_routes
            .lock()
            .expect("inspection response routes")
            .clone()
    }

    pub(crate) async fn wait_for_hits(&self, count: usize) -> io::Result<()> {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let notified = self.state.reached.notified();
                if self.hits() >= count {
                    return;
                }
                notified.await;
            }
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "the selected RPC fault was not reached"))
    }

    pub(crate) fn release(&self) {
        self.settle(Disposition::Forward);
    }

    /// Retire packets that outlived the caller's operation budget. A later
    /// healthy request must not replay an expired lock grant or mutation.
    pub(crate) fn discard_pending(&self) {
        self.settle(Disposition::Discard);
    }

    fn settle(&self, disposition: Disposition) {
        self.state.release.send_if_modified(|current| {
            if *current == Disposition::Hold {
                *current = disposition;
                true
            } else {
                false
            }
        });
    }
}

impl Drop for RpcPause {
    fn drop(&mut self) {
        if self.state.retain_after_disconnect {
            self.discard_pending();
        } else {
            self.release();
        }
        let mut slot = self.slot.lock().expect("RPC pause slot");
        if slot.as_ref().is_some_and(|current| Arc::ptr_eq(current, &self.state)) {
            *slot = None;
        }
    }
}

#[derive(Default)]
struct LockObservation<'a> {
    record_owners: bool,
    owner: Option<&'a str>,
}

pub(crate) struct RpcFaultProxy {
    address: SocketAddr,
    slot: PauseSlot,
    lock_slot: PauseSlot,
    scoped_ack: scoped_ack::QueueSlot,
    catalog: Arc<catalog::CatalogRules>,
    task: JoinHandle<()>,
    late_requests: LateRequests,
}

impl RpcFaultProxy {
    pub(crate) async fn start_on(address: SocketAddr, target: SocketAddr) -> io::Result<Self> {
        let listener = TcpListener::bind(address).await?;
        let address = listener.local_addr()?;
        let slot: PauseSlot = Arc::new(Mutex::new(None));
        let active = slot.clone();
        let lock_slot: PauseSlot = Arc::new(Mutex::new(None));
        let active_lock = lock_slot.clone();
        let scoped_ack = scoped_ack::empty_slot();
        let active_ack = scoped_ack.clone();
        let catalog = Arc::new(catalog::CatalogRules::default());
        let active_catalog = catalog.clone();
        let late_requests: LateRequests = Arc::new(Mutex::new(Some(Vec::new())));
        let late = late_requests.clone();
        let task = tokio::spawn(async move {
            let h1: ProxyClient = Client::builder(TokioExecutor::new()).build_http();
            let h2: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(true).build_http();
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((socket, _)) = accepted else { break };
                        let h1 = h1.clone();
                        let h2 = h2.clone();
                        let active = active.clone();
                        let active_lock = active_lock.clone();
                        let active_ack = active_ack.clone();
                        let active_catalog = active_catalog.clone();
                        let late = late.clone();
                        connections.spawn(async move {
                            let service = service_fn(move |request: Request<Incoming>| {
                                let client = if request.version() == http::Version::HTTP_2 { h2.clone() } else { h1.clone() };
                                let lock_method = request.uri().path().strip_prefix("/node_service.NodeService/")
                                    .is_some_and(|method| matches!(method, "Lock" | "LockBatch"));
                                let owner_pause = if lock_method {
                                    let slot = active_lock.lock().expect("RPC owner lock slot");
                                    slot.clone()
                                } else {
                                    None
                                };
                                let pause = owner_pause.or_else(|| active.lock().expect("RPC pause slot").clone());
                                let ack = active_ack.lock().expect("scoped ACK queue slot").clone();
                                let retain = pause.as_ref().is_some_and(|pause| {
                                    pause.retain_after_disconnect
                                        && request.uri().path().strip_prefix("/node_service.NodeService/")
                                            .is_some_and(|method| pause.methods.contains(&method))
                                });
                                let late = late.clone();
                                let catalog = active_catalog.clone();
                                async move {
                                    if !retain {
                                        return forward_request(request, client, target, pause, ack, catalog, late.clone()).await;
                                    }
                                    // This opt-in fault owns the packet after client cancellation.
                                    // Proxy teardown still aborts every retained request.
                                    let task = tokio::spawn(forward_request(request, client, target, pause, ack, catalog, late.clone()));
                                    {
                                        let mut requests = late.lock().expect("late RPC ownership");
                                        if let Some(requests) = requests.as_mut() {
                                            requests.retain(|request| !request.is_finished());
                                            requests.push(task.abort_handle());
                                        } else {
                                            task.abort();
                                        }
                                    }
                                    task.await.map_err(io::Error::other)?
                                }
                            });
                            let _ = auto::Builder::new(TokioExecutor::new())
                                .serve_connection(TokioIo::new(socket), service).await;
                        });
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        });
        Ok(Self {
            address,
            slot,
            lock_slot,
            scoped_ack,
            catalog,
            task,
            late_requests,
        })
    }

    pub(crate) fn local_addr(&self) -> SocketAddr {
        self.address
    }

    /// Retain only genuine scoped ACKs for one receiver/session and bucket set.
    pub(crate) fn scoped_ack_queue(&self, scope: ScopedAckScope, capacity: usize) -> io::Result<ScopedAckQueue> {
        ScopedAckQueue::arm(self.scoped_ack.clone(), scope, capacity)
    }

    /// Pause at most limit requests to the named unary methods; other streams
    /// on the same HTTP/2 connection continue forwarding.
    pub(crate) fn pause(&self, methods: &[&'static str], limit: usize, scope: Option<&str>) -> io::Result<RpcPause> {
        self.pause_with_lifetime(methods, limit, scope, false, LockObservation::default(), None)
    }

    /// Distinguish contenders by owner rather than counting lock retries.
    pub(crate) fn pause_upload_locks(&self, scope: &str) -> io::Result<RpcPause> {
        self.pause_with_lifetime(
            &["Lock", "LockBatch"],
            usize::MAX,
            Some(scope),
            false,
            LockObservation {
                record_owners: true,
                owner: None,
            },
            None,
        )
    }

    /// Hold one coordinator's locks while observing other scoped lock owners.
    pub(crate) fn pause_upload_lock_owner(&self, scope: &str, owner: &str) -> io::Result<RpcPause> {
        self.pause_with_lifetime(
            &["Lock", "LockBatch"],
            usize::MAX,
            Some(scope),
            false,
            LockObservation {
                record_owners: true,
                owner: Some(owner),
            },
            None,
        )
    }

    /// Retain bounded control packets until explicit delivery after caller retirement.
    pub(crate) fn pause_late(&self, methods: &[&'static str], limit: usize, scope: &str) -> io::Result<RpcPause> {
        if limit > 64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "late RPC limit exceeds control-packet budget",
            ));
        }
        self.pause_with_lifetime(methods, limit, Some(scope), true, LockObservation::default(), None)
    }

    /// Observe exact native Inspect rejections without consuming mutation hits
    /// or holding preparation. The signed request and response remain opaque.
    pub(crate) fn observe_source_inspections(
        &self,
        mutation_methods: &[&'static str],
        mutation_scope: &str,
        path: &str,
    ) -> io::Result<RpcPause> {
        let mut methods = mutation_methods.to_vec();
        if !methods.contains(&"RecoverMultipartSource") {
            methods.push("RecoverMultipartSource");
        }
        let observer =
            self.pause_with_lifetime(&methods, usize::MAX, Some(mutation_scope), false, LockObservation::default(), Some(path))?;
        observer.release();
        Ok(observer)
    }

    fn pause_with_lifetime(
        &self,
        methods: &[&'static str],
        limit: usize,
        scope: Option<&str>,
        retain_after_disconnect: bool,
        lock_observation: LockObservation<'_>,
        inspection_path: Option<&str>,
    ) -> io::Result<RpcPause> {
        let LockObservation {
            record_owners: record_lock_owners,
            owner: lock_owner,
        } = lock_observation;
        // Always take the general slot before the owner slot. A typed lock
        // gate may coexist with storage faults, never another lock rule.
        let mut general_slot = self.slot.lock().expect("RPC pause slot");
        let mut owner_slot = self.lock_slot.lock().expect("RPC owner lock slot");
        if (lock_owner.is_some()
            && general_slot
                .as_ref()
                .is_some_and(|pause| pause.methods.iter().any(|method| matches!(*method, "Lock" | "LockBatch"))))
            || (lock_owner.is_none()
                && owner_slot.is_some()
                && methods.iter().any(|method| matches!(*method, "Lock" | "LockBatch")))
        {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "RPC lock gates must not overlap"));
        }
        let (slot, slot_arc) = if lock_owner.is_some() {
            (&mut *owner_slot, self.lock_slot.clone())
        } else {
            (&mut *general_slot, self.slot.clone())
        };

        if slot.is_some()
            || methods.is_empty()
            || limit == 0
            || scope.is_some_and(str::is_empty)
            || inspection_path.is_some_and(str::is_empty)
            || lock_owner.is_some_and(str::is_empty)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "RPC pause needs an empty slot, methods and a positive limit",
            ));
        }
        let (release, _) = watch::channel(Disposition::Hold);
        let state = Arc::new(PauseState {
            methods: methods.to_vec(),
            scope: scope.map(|scope| scope.as_bytes().to_vec()),
            inspection_path: inspection_path.map(|path| path.as_bytes().to_vec()),
            unsupported_inspection_routes: Mutex::new(HashSet::new()),
            limit,
            retain_after_disconnect,
            refused_mutations: AtomicUsize::new(0),
            successful_mutation_replies: AtomicUsize::new(0),
            settle_commits: AtomicUsize::new(0),
            settle_rollbacks: AtomicUsize::new(0),
            responses: AtomicUsize::new(0),
            matched: AtomicUsize::new(0),
            abort_marker_writes: AtomicUsize::new(0),
            blocked: AtomicUsize::new(0),
            forwarded: AtomicUsize::new(0),
            forwarded_routes: Mutex::new(HashSet::new()),
            record_lock_owners,
            lock_owner: lock_owner.map(str::to_owned),
            forwarded_lock_owners: Mutex::new(HashSet::new()),
            reached: Notify::new(),
            release,
        });
        *slot = Some(state.clone());
        Ok(RpcPause { state, slot: slot_arc })
    }
}

fn unary_payload(body: &[u8]) -> io::Result<&[u8]> {
    if body.len() < 5 || body[0] != 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "scoped RPC needs an uncompressed unary frame"));
    }
    let mut encoded_length = [0; 4];
    encoded_length.copy_from_slice(&body[1..5]);
    if u32::try_from(body.len() - 5).ok() != Some(u32::from_be_bytes(encoded_length)) {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "scoped RPC frame length mismatch"));
    }
    Ok(&body[5..])
}

fn abort_marker_matches(body: &[u8], scope: Option<&[u8]>) -> io::Result<bool> {
    let request = WriteAllRequest::decode(unary_payload(body)?).map_err(io::Error::other)?;
    Ok(request.volume == ".rustfs.sys"
        && request
            .path
            .strip_prefix("multipart-aborted/")
            .is_some_and(|path| !path.is_empty() && scope.is_none_or(|scope| path.as_bytes() == scope)))
}

fn scope_matches(method: &str, body: &[u8], scope: &[u8]) -> io::Result<bool> {
    if method == "WriteAll" {
        return abort_marker_matches(body, Some(scope));
    }
    if method == "ScannerScopedDirtyUsageAck" {
        return scoped_ack_matches(body, Some(scope));
    }
    if method == "RecoverMultipartSource" {
        let request = RecoverMultipartSourceRequest::decode(unary_payload(body)?).map_err(io::Error::other)?;
        if request.protocol_version != u32::from(MULTIPART_SOURCE_PROTOCOL_VERSION) || request.path.as_bytes() != scope {
            return Ok(false);
        }
        let operation = rustfs_protos::decode_multipart_source_recovery_payload(&request.operation)?;
        let request = NativeSourceRequest {
            protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
            path: request.path,
            operation,
        };
        let MultipartSourceOperation::DeleteAborted { expected, certificate } = &request.operation else {
            return Ok(false);
        };
        if expected.lineage != certificate.round.lineage {
            return Ok(false);
        }
        request.validate().map_err(io::Error::other)?;
        // Authentication remains opaque; only storage can authorize deletion.
        // The proxy must not pause preparation or another upload's cleanup.
        return Ok(true);
    }
    if method != "Delete" {
        return Ok(body.windows(scope.len()).any(|window| window == scope));
    }
    let request = DeleteRequest::decode(unary_payload(body)?).map_err(io::Error::other)?;
    let options: serde_json::Value = serde_json::from_str(&request.options).map_err(io::Error::other)?;
    Ok(request.volume == ".rustfs.sys/multipart"
        && request.path.trim_end_matches('/').as_bytes() == scope
        && options.get("recursive").and_then(serde_json::Value::as_bool) == Some(true))
}

fn source_inspection_route(body: &[u8], path: &[u8]) -> io::Result<Option<String>> {
    let request = RecoverMultipartSourceRequest::decode(unary_payload(body)?).map_err(io::Error::other)?;
    if request.protocol_version != u32::from(MULTIPART_SOURCE_PROTOCOL_VERSION) || request.path.as_bytes() != path {
        return Ok(None);
    }
    let operation = rustfs_protos::decode_multipart_source_recovery_payload(&request.operation)?;
    if !matches!(operation, MultipartSourceOperation::Inspect { .. }) {
        return Ok(None);
    }
    NativeSourceRequest {
        protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
        path: request.path,
        operation,
    }
    .validate()
    .map_err(io::Error::other)?;
    Ok((!request.disk.is_empty()).then_some(request.disk))
}

fn scoped_lock_owners(method: &str, body: &[u8], scope: &[u8]) -> io::Result<Vec<String>> {
    let payload = unary_payload(body)?;
    let args = match method {
        "Lock" => vec![GenerallyLockRequest::decode(payload).map_err(io::Error::other)?.args],
        "LockBatch" => BatchGenerallyLockRequest::decode(payload).map_err(io::Error::other)?.args,
        _ => {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "lock observer requires a lock method"));
        }
    };
    args.into_iter()
        .filter(|args| args.as_bytes().windows(scope.len()).any(|window| window == scope))
        .map(|args| {
            let request: serde_json::Value = serde_json::from_str(&args).map_err(io::Error::other)?;
            request["owner"]
                .as_str()
                .filter(|owner| !owner.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "scoped lock needs an owner"))
        })
        .collect()
}

fn scoped_ack_matches(body: &[u8], scope: Option<&[u8]>) -> io::Result<bool> {
    let request = ScannerScopedDirtyUsageAckRequest::decode(unary_payload(body)?).map_err(io::Error::other)?;
    Ok(!request.probe_only && scope.is_none_or(|scope| request.entries.iter().any(|entry| entry.bucket.as_bytes() == scope)))
}

async fn forward_request(
    request: Request<Incoming>,
    client: ProxyClient,
    target: SocketAddr,
    pause: Option<Arc<PauseState>>,
    ack: Option<Arc<scoped_ack::QueueState>>,
    catalog: Arc<catalog::CatalogRules>,
    late: LateRequests,
) -> io::Result<hyper::Response<ProxyBody>> {
    let request = request.map(|body| body.map_err(io::Error::other).boxed());
    let request = match catalog::intercept(request, client.clone(), target, catalog, late).await? {
        catalog::Interception::Pass(request) => request,
        catalog::Interception::Handled(response) => return Ok(response),
    };
    let request = if let Some(ack) = ack
        && request.uri().path() == "/node_service.ScannerControlService/ScannerScopedDirtyUsageAck"
    {
        match scoped_ack::intercept(request, client.clone(), target, ack).await? {
            scoped_ack::Interception::Pass(request) => request,
            scoped_ack::Interception::Handled(response) => return Ok(response),
        }
    } else {
        request
    };
    let (parts, body) = request.into_parts();
    let mut body = body;
    let mut observed = None;
    let mut inspection = None;
    if let Some(pause) = pause {
        let method = parts
            .uri
            .path()
            .strip_prefix("/node_service.NodeService/")
            .or_else(|| parts.uri.path().strip_prefix("/node_service.ScannerControlService/"));
        if let Some(method) = method.filter(|name| pause.methods.contains(name)) {
            let mut route = None;
            let mut lock_owners = Vec::new();
            let mut settle_action = None;
            let matches = if let Some(scope) = pause.scope.as_deref() {
                // Inspect bounded control routing while preserving the exact
                // signed bytes and trailers forwarded to the backend.
                let collected = Limited::new(body, 1024 * 1024).collect().await.map_err(io::Error::other)?;
                let trailers = collected.trailers().cloned();
                let bytes = collected.to_bytes();
                if method == "RecoverMultipartSource"
                    && let Some(path) = pause.inspection_path.as_deref()
                    && let Some(disk) = source_inspection_route(&bytes, path)?
                {
                    inspection = Some((pause.clone(), disk));
                }
                let mut matches = scope_matches(method, &bytes, scope)?;
                if matches && method == "SettlePartTransaction" {
                    settle_action = Some(
                        SettlePartTransactionRequest::decode(unary_payload(&bytes)?)
                            .map_err(io::Error::other)?
                            .rollback,
                    );
                }
                if matches && (pause.record_lock_owners || pause.lock_owner.is_some()) {
                    lock_owners = scoped_lock_owners(method, &bytes, scope)?;
                    if let Some(owner) = &pause.lock_owner {
                        matches = lock_owners.iter().any(|candidate| candidate == owner);
                        if !matches && pause.record_lock_owners {
                            observed = Some((pause.clone(), None, std::mem::take(&mut lock_owners), MutationReply::None));
                        }
                    }
                }

                if matches && method == "ReadVersion" {
                    let disk = ReadVersionRequest::decode(unary_payload(&bytes)?)
                        .map_err(io::Error::other)?
                        .disk;
                    if !disk.is_empty() {
                        route = Some(disk);
                    }
                }
                body = Full::new(bytes)
                    .map_err(|never| match never {})
                    .with_trailers(async move { trailers.map(Ok::<_, io::Error>) })
                    .boxed();
                matches
            } else if matches!(method, "ScannerScopedDirtyUsageAck" | "WriteAll") {
                let collected = Limited::new(body, 1024 * 1024).collect().await.map_err(io::Error::other)?;
                let trailers = collected.trailers().cloned();
                let bytes = collected.to_bytes();
                let matches = if method == "WriteAll" {
                    abort_marker_matches(&bytes, None)?
                } else {
                    scoped_ack_matches(&bytes, None)?
                };
                body = Full::new(bytes)
                    .map_err(|never| match never {})
                    .with_trailers(async move { trailers.map(Ok::<_, io::Error>) })
                    .boxed();
                matches
            } else {
                true
            };
            // A native delete and the fallback marker each need a write quorum.
            // Gating the last vote in one round must not exhaust the other round's limit.
            let counter = if method == "WriteAll" {
                &pause.abort_marker_writes
            } else {
                &pause.matched
            };
            if matches && counter.fetch_add(1, Ordering::SeqCst) < pause.limit {
                if let Some(rollback) = settle_action {
                    let counter = if rollback {
                        &pause.settle_rollbacks
                    } else {
                        &pause.settle_commits
                    };
                    counter.fetch_add(1, Ordering::SeqCst);
                }
                let mut released = pause.release.subscribe();
                pause.blocked.fetch_add(1, Ordering::SeqCst);
                pause.reached.notify_one();
                let disposition = loop {
                    let disposition = *released.borrow_and_update();
                    if disposition != Disposition::Hold {
                        break disposition;
                    }
                    if released.changed().await.is_err() {
                        break Disposition::Discard;
                    }
                };
                if disposition == Disposition::Discard {
                    return Err(io::Error::new(io::ErrorKind::ConnectionAborted, "injected RPC packet loss"));
                }
                observed = Some((
                    pause,
                    route,
                    lock_owners,
                    match method {
                        "RenameData" | "RenameMultipartData" | "RenameDataAtIncarnation" | "RenameDataWithQuotaFence" => {
                            MutationReply::Rename
                        }
                        "PreparePartTransaction" => MutationReply::PreparePart,
                        "SettlePartTransaction" => MutationReply::SettlePart,
                        _ => MutationReply::None,
                    },
                ));
            }
        }
    }
    let response = forward_to_backend(Request::from_parts(parts, body), client, target).await?;
    if let Some((pause, disk)) = inspection
        && response.status().is_success()
        && response.headers().get("grpc-status").is_some_and(|status| status == "12")
    {
        pause
            .unsupported_inspection_routes
            .lock()
            .expect("inspection response routes")
            .insert(disk);
    }
    if let Some((pause, route, lock_owners, mutation_reply)) = observed {
        pause.responses.fetch_add(1, Ordering::SeqCst);
        if response.status().is_success() && response.headers().get("grpc-status").is_none_or(|status| status == "0") {
            pause.forwarded.fetch_add(1, Ordering::SeqCst);
            if let Some(route) = route {
                pause.forwarded_routes.lock().expect("RPC route observations").insert(route);
            }
            pause
                .forwarded_lock_owners
                .lock()
                .expect("RPC lock owner observations")
                .extend(lock_owners);
        }
        if pause.retain_after_disconnect {
            let (parts, body) = response.into_parts();
            let collected = Limited::new(body, 1024 * 1024).collect().await.map_err(io::Error::other)?;
            let trailers = collected.trailers().cloned();
            let bytes = collected.to_bytes();
            let status = parts
                .headers
                .get("grpc-status")
                .or_else(|| trailers.as_ref()?.get("grpc-status"));
            if parts.status.is_success()
                && status.is_some_and(|status| status == "0")
                && let Some((success, has_error)) = mutation_reply.outcome(&bytes)?
            {
                if !success && has_error {
                    pause.refused_mutations.fetch_add(1, Ordering::SeqCst);
                } else if success && !has_error {
                    pause.successful_mutation_replies.fetch_add(1, Ordering::SeqCst);
                }
            }
            let body = Full::new(bytes)
                .map_err(|never| match never {})
                .with_trailers(async move { trailers.map(Ok::<_, io::Error>) })
                .boxed();
            return Ok(hyper::Response::from_parts(parts, body));
        }
    }
    Ok(response.map(|body| body.map_err(io::Error::other).boxed()))
}

async fn forward_to_backend(
    request: Request<ProxyBody>,
    client: ProxyClient,
    target: SocketAddr,
) -> io::Result<hyper::Response<Incoming>> {
    let (mut parts, body) = request.into_parts();
    if !parts.headers.contains_key(http::header::HOST)
        && let Some(authority) = parts.uri.authority()
    {
        parts.headers.insert(
            http::header::HOST,
            http::HeaderValue::from_str(authority.as_str()).map_err(io::Error::other)?,
        );
    }
    parts.uri = http::Uri::builder()
        .scheme("http")
        .authority(target.to_string())
        .path_and_query(parts.uri.path_and_query().map_or("/", |value| value.as_str()))
        .build()
        .map_err(io::Error::other)?;
    client
        .request(Request::from_parts(parts, body))
        .await
        .map_err(io::Error::other)
}

impl Drop for RpcFaultProxy {
    fn drop(&mut self) {
        if let Some(requests) = self.late_requests.lock().expect("late RPC ownership").take() {
            for request in requests {
                request.abort();
            }
        }
        self.task.abort();
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::{Full, StreamBody};
    use hyper::{Response, body::Frame};
    use std::convert::Infallible;

    struct Backend {
        received: Arc<AtomicUsize>,
        auth_headers: Arc<Mutex<Vec<(String, String)>>>,
        address: SocketAddr,
        task: JoinHandle<()>,
    }

    impl Drop for Backend {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    async fn backend() -> io::Result<Backend> {
        backend_with_status(None).await
    }

    async fn backend_with_status(status: Option<&'static str>) -> io::Result<Backend> {
        backend_with_reply(status, None).await
    }

    async fn backend_with_reply(status: Option<&'static str>, reply: Option<Bytes>) -> io::Result<Backend> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let received = Arc::new(AtomicUsize::new(0));
        let received_task = received.clone();
        let auth_headers = Arc::new(Mutex::new(Vec::new()));
        let backend_auth = auth_headers.clone();
        let task = tokio::spawn(async move {
            let mut children = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((socket, _)) = accepted else { break };
                        let received = received_task.clone();
                        let backend_auth = backend_auth.clone();
                        let reply = reply.clone();
                        children.spawn(async move {
                            let service = service_fn(move |request: Request<Incoming>| {
                                let received = received.clone();
                                let backend_auth = backend_auth.clone();
                                let reply = reply.clone();
                                async move {
                                received.fetch_add(1, Ordering::SeqCst);
                                let authority = request.headers().get(http::header::HOST).cloned().or_else(|| {
                                    request.uri().authority().map(|authority| {
                                        http::HeaderValue::from_str(authority.as_str()).expect("valid HTTP authority")
                                    })
                                });
                                if let (Some(nonce), Some(signature)) = (request.headers().get("x-rustfs-rpc-nonce"), request.headers().get("x-rustfs-rpc-signature-v2")) {
                                    backend_auth.lock().expect("backend auth header observations").push((
                                        nonce.to_str().expect("test nonce").to_string(), signature.to_str().expect("test signature").to_string()));
                                }
                                let body = request.into_body().collect().await?.to_bytes();
                                let body = reply.unwrap_or(body);
                                let mut trailers = http::HeaderMap::new();
                                trailers.insert("grpc-status", http::HeaderValue::from_static(status.unwrap_or("0")));
                                trailers.insert("x-proof", http::HeaderValue::from_static("unchanged-proof"));
                                let stream = futures::stream::iter([
                                    Ok::<_, Infallible>(Frame::data(body)),
                                    Ok(Frame::trailers(trailers)),
                                ]);
                                let mut response = Response::new(StreamBody::new(stream));
                                if let Some(status) = status { response.headers_mut().insert("grpc-status", http::HeaderValue::from_static(status)); }
                                response.headers_mut().insert(http::header::TRAILER, http::HeaderValue::from_static("grpc-status, x-proof"));
                                if let Some(authority) = authority { response.headers_mut().insert("x-original-authority", authority); }
                                Ok::<_, hyper::Error>(response)
                            }});
                            let _ = auto::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(socket), service).await;
                        });
                    }
                    _ = children.join_next(), if !children.is_empty() => {}
                }
            }
        });
        Ok(Backend {
            received,
            auth_headers,
            address,
            task,
        })
    }

    async fn call(client: &ProxyClient, address: SocketAddr, method: &str) -> io::Result<hyper::Response<Incoming>> {
        call_body(client, address, method, Bytes::from_static(b"opaque signed protobuf")).await
    }

    async fn call_body(
        client: &ProxyClient,
        address: SocketAddr,
        method: &str,
        bytes: Bytes,
    ) -> io::Result<hyper::Response<Incoming>> {
        let body: ProxyBody = Full::new(bytes).map_err(|never| match never {}).boxed();
        let service = if method == "ScannerScopedDirtyUsageAck" {
            "ScannerControlService"
        } else {
            "NodeService"
        };
        let request = Request::builder()
            .method("POST")
            .uri(format!("http://{address}/node_service.{service}/{method}"))
            .header(http::header::TE, "trailers")
            .body(body)
            .map_err(io::Error::other)?;
        client.request(request).await.map_err(io::Error::other)
    }

    fn unary_frame(message: &impl prost::Message) -> Bytes {
        let payload = message.encode_to_vec();
        let mut frame = vec![0];
        frame.extend_from_slice(&u32::try_from(payload.len()).expect("small test packet").to_be_bytes());
        frame.extend_from_slice(&payload);
        frame.into()
    }

    const ACK_OWNER: &str = "11111111-1111-1111-1111-111111111111";
    const ACK_INSTANCE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    fn ack_scope() -> ScopedAckScope {
        ScopedAckScope {
            nonce: uuid::Uuid::new_v4().to_string(),
            owner_id: ACK_OWNER.to_string(),
            instance_id: ACK_INSTANCE.to_string(),
            buckets: std::collections::BTreeSet::from(["cold-bucket".to_string()]),
        }
    }

    fn ack_request(bucket: &str, generation: u64) -> ScannerScopedDirtyUsageAckRequest {
        ScannerScopedDirtyUsageAckRequest {
            challenge: vec![7; 16].into(),
            protocol_version: 1,
            owner_id: ACK_OWNER.to_string(),
            instance_id: ACK_INSTANCE.to_string(),
            scope: 1,
            probe_only: false,
            entries: vec![rustfs_protos::proto_gen::node_service::ScannerScopedDirtyUsageEntry {
                bucket: bucket.to_string(),
                bucket_incarnation: vec![4; 16].into(),
                generation,
            }],
        }
    }

    fn ack_frame(request: &ScannerScopedDirtyUsageAckRequest) -> Bytes {
        let payload = request.encode_to_vec();
        let mut frame = vec![0];
        frame.extend_from_slice(&u32::try_from(payload.len()).expect("bounded test frame").to_be_bytes());
        frame.extend_from_slice(&payload);
        Bytes::from(frame)
    }

    fn ack_hash(bytes: &[u8]) -> String {
        use sha2::Digest as _;
        hex_simd::encode_to_string(&sha2::Sha256::digest(bytes)[..], hex_simd::AsciiCase::Lower)
    }

    // Transport-only fixtures: the distributed tests supply production signatures.
    async fn call_ack_frame(
        client: &ProxyClient,
        address: SocketAddr,
        frame: Bytes,
        nonce: &str,
    ) -> io::Result<hyper::Response<Incoming>> {
        let request = Request::builder()
            .method("POST")
            .uri(format!("http://{address}/node_service.ScannerControlService/ScannerScopedDirtyUsageAck"))
            .header(http::header::TE, "trailers")
            .header("x-rustfs-rpc-nonce", nonce)
            .header("x-rustfs-rpc-signature-v2", format!("opaque-signature-{nonce}"))
            .body(Full::new(frame).map_err(|never| match never {}).boxed())
            .map_err(io::Error::other)?;
        client.request(request).await.map_err(io::Error::other)
    }

    #[tokio::test]
    async fn scoped_ack_queue_loss_preserves_backend_boundary() {
        tokio::time::timeout(Duration::from_secs(10), async {
            for fault in [ScopedAckFault::RequestLoss, ScopedAckFault::ResponseLoss] {
                let backend = backend().await.expect("backend");
                let proxy = RpcFaultProxy::start_on("127.0.0.1:0".parse().expect("loopback"), backend.address)
                    .await
                    .expect("proxy");
                let queue = proxy.scoped_ack_queue(ack_scope(), 1).expect("ACK queue");
                let client: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(true).build_http();
                let frame = ack_frame(&ack_request("cold-bucket", 7));
                let address = proxy.local_addr();
                let body = frame.clone();
                let caller = tokio::spawn(async move { call_ack_frame(&client, address, body, "loss").await });
                queue.wait_for_packets(1).await.expect("captured ACK");
                assert_eq!(backend.received.load(Ordering::SeqCst), 0, "retention must precede backend dispatch");
                queue.settle(0, fault).expect("settle actual retained packet");
                assert!(
                    caller.await.expect("caller task").is_err(),
                    "the caller must observe the injected transport failure"
                );
                let receipt = queue.wait_for_completion(0).await.expect("complete fault receipt");
                let response_loss = fault == ScopedAckFault::ResponseLoss;
                assert_eq!(receipt["forwarded"], response_loss);
                assert_eq!(receipt["backend_complete"], response_loss);
                assert_eq!(backend.received.load(Ordering::SeqCst), usize::from(response_loss));
                if response_loss {
                    assert_eq!(receipt["outcome"], "response_lost");
                    assert_eq!(receipt["response"]["grpc_status"], "0", "status exists only in real backend trailers");
                    assert_eq!(receipt["response"]["bytes"], frame.len());
                    assert_eq!(receipt["response"]["sha256"], ack_hash(&frame));
                    assert!(
                        receipt["response"]["trailers_sha256"]
                            .as_str()
                            .is_some_and(|value| value.len() == 64)
                    );
                } else {
                    assert_eq!(receipt["outcome"], "request_lost");
                }
            }
        })
        .await
        .expect("bounded ACK loss checks");
    }

    #[tokio::test]
    async fn scoped_ack_queue_keeps_cancelled_packets_and_releases_out_of_order() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let backend = backend().await.expect("backend");
            let proxy = RpcFaultProxy::start_on("127.0.0.1:0".parse().expect("loopback"), backend.address)
                .await
                .expect("proxy");
            let queue = proxy.scoped_ack_queue(ack_scope(), 2).expect("two-packet ACK queue");
            let client: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(true).build_http();
            let first = ack_frame(&ack_request("cold-bucket", 7));
            let second = ack_frame(&ack_request("cold-bucket", 9));
            let address = proxy.local_addr();
            let old_client = client.clone();
            let old_body = first.clone();
            let old_caller = tokio::spawn(async move { call_ack_frame(&old_client, address, old_body, "first").await });
            queue.wait_for_packets(1).await.expect("first retained packet");
            old_caller.abort();
            assert!(old_caller.await.expect_err("cancel original caller").is_cancelled());
            let new_body = second.clone();
            let new_caller = tokio::spawn(async move { call_ack_frame(&client, address, new_body, "second").await });
            queue.wait_for_packets(2).await.expect("second retained packet");
            assert_eq!(backend.received.load(Ordering::SeqCst), 0);
            queue.settle(1, ScopedAckFault::Forward).expect("release newer packet first");
            let response = new_caller
                .await
                .expect("new caller task")
                .expect("new response")
                .into_body()
                .collect()
                .await
                .expect("complete body");
            assert_eq!(response.trailers().expect("response trailers")["x-proof"], "unchanged-proof");
            assert_eq!(response.to_bytes(), second);
            queue.wait_for_completion(1).await.expect("new packet complete");
            queue
                .settle(0, ScopedAckFault::Forward)
                .expect("release old packet after its caller disappeared");
            let old = queue.wait_for_completion(0).await.expect("detached old packet complete");
            assert_eq!(old["backend_complete"], true);
            assert_eq!(old["request_sha256"], ack_hash(&first));
            assert_eq!(old["response"]["sha256"], ack_hash(&first));
            assert_eq!(backend.received.load(Ordering::SeqCst), 2);
            assert_eq!(
                *backend.auth_headers.lock().expect("backend header observations"),
                vec![
                    ("second".to_string(), "opaque-signature-second".to_string()),
                    ("first".to_string(), "opaque-signature-first".to_string())
                ]
            );
            assert!(
                queue.settle(0, ScopedAckFault::Forward).is_err(),
                "one original packet may only be forwarded once"
            );
        })
        .await
        .expect("bounded detached retention check");
    }

    #[tokio::test]
    async fn scoped_ack_queue_bounds_capacity_and_excludes_other_scopes() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let backend = backend().await.expect("backend");
            let proxy = RpcFaultProxy::start_on("127.0.0.1:0".parse().expect("loopback"), backend.address)
                .await
                .expect("proxy");
            assert!(proxy.scoped_ack_queue(ack_scope(), 0).is_err());
            assert!(proxy.scoped_ack_queue(ack_scope(), 5).is_err());
            let mut invalid = ack_scope();
            invalid.nonce.clear();
            assert!(proxy.scoped_ack_queue(invalid, 1).is_err());
            let mut scope = ack_scope();
            scope.buckets.insert("cold-bucket-z".to_string());
            let queue = proxy.scoped_ack_queue(scope, 1).expect("bounded ACK queue");
            let client: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(true).build_http();
            let mut probe = ack_request("cold-bucket", 7);
            probe.probe_only = true;
            let mut other_peer = ack_request("cold-bucket", 7);
            other_peer.owner_id = uuid::Uuid::new_v4().to_string();
            let mut other_instance = ack_request("cold-bucket", 7);
            other_instance.instance_id = "b".repeat(32);
            let mut invalid_challenge = ack_request("cold-bucket", 7);
            invalid_challenge.challenge = vec![7; 15].into();
            let mut noncanonical_entries = ack_request("cold-bucket-z", 7);
            noncanonical_entries.entries.extend(ack_request("cold-bucket", 7).entries);
            let unselected = [
                probe,
                other_peer,
                other_instance,
                ack_request("cold-bucket-other", 7),
                ack_request("cold-bucket", u64::MAX),
                invalid_challenge,
                noncanonical_entries,
            ];
            let unselected_count = unselected.len();
            for (index, request) in unselected.into_iter().enumerate() {
                let body = ack_frame(&request);
                let response = call_ack_frame(&client, proxy.local_addr(), body.clone(), "unselected")
                    .await
                    .expect("unselected ACK progresses");
                assert_eq!(response.into_body().collect().await.expect("unselected body").to_bytes(), body);
                assert!(queue.receipts().is_empty(), "unselected or protocol-invalid ACK must not consume a slot");
                assert_eq!(backend.received.load(Ordering::SeqCst), index + 1);
            }
            assert!(queue.receipts().is_empty());
            let address = proxy.local_addr();
            let held_client = client.clone();
            let valid_frame = ack_frame(&ack_request("cold-bucket", 7));
            let held_body = valid_frame.clone();
            let held = tokio::spawn(async move { call_ack_frame(&held_client, address, held_body, "held").await });
            queue.wait_for_packets(1).await.expect("one matching packet");
            assert!(!held.is_finished(), "the subsequent valid ACK must be retained");
            assert_eq!(queue.receipts()[0]["request_sha256"], ack_hash(&valid_frame));
            assert_eq!(backend.received.load(Ordering::SeqCst), unselected_count);
            let extra = call_ack_frame(&client, address, ack_frame(&ack_request("cold-bucket", 8)), "beyond-capacity")
                .await
                .expect("capacity overflow passes without retention");
            extra.into_body().collect().await.expect("overflow response");
            assert_eq!(queue.receipts().len(), 1);
            assert_eq!(backend.received.load(Ordering::SeqCst), unselected_count + 1);
            drop(queue);
            assert!(
                held.await.expect("held caller").is_err(),
                "dropping the session must cancel its retained packet"
            );
            assert_eq!(
                backend.received.load(Ordering::SeqCst),
                unselected_count + 1,
                "session drop must never forward the held packet"
            );
        })
        .await
        .expect("bounded scope and lifecycle checks");
    }

    #[tokio::test]
    async fn scoped_ack_queue_expiry_never_forwards_retained_packet() {
        let (backend, _proxy, queue, caller) = tokio::time::timeout(Duration::from_secs(10), async {
            let backend = backend().await.expect("backend");
            let proxy = RpcFaultProxy::start_on("127.0.0.1:0".parse().expect("loopback"), backend.address)
                .await
                .expect("proxy");
            let queue = proxy.scoped_ack_queue(ack_scope(), 1).expect("ACK queue");
            let client: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(true).build_http();
            let address = proxy.local_addr();
            let caller = tokio::spawn(async move {
                call_ack_frame(&client, address, ack_frame(&ack_request("cold-bucket", 7)), "expires").await
            });
            queue.wait_for_packets(1).await.expect("retained packet");
            (backend, proxy, queue, caller)
        })
        .await
        .expect("bounded queue setup");
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(120)).await;
        tokio::time::resume();
        assert!(
            tokio::time::timeout(Duration::from_secs(10), caller)
                .await
                .expect("expiry completes caller")
                .expect("caller task")
                .is_err()
        );
        let receipt = queue.receipts().into_iter().next().expect("expired receipt");
        assert_eq!(receipt["completed"], true);
        assert_eq!(receipt["forwarded"], false);
        assert_eq!(receipt["backend_complete"], false);
        assert_eq!(backend.received.load(Ordering::SeqCst), 0);
        assert_eq!(
            queue
                .settle(0, ScopedAckFault::Forward)
                .expect_err("expired packet cannot be released")
                .kind(),
            io::ErrorKind::TimedOut
        );
    }

    #[tokio::test]
    async fn scanner_ack_fault_matches_exact_bucket_and_excludes_probes() {
        use rustfs_protos::proto_gen::node_service::ScannerScopedDirtyUsageEntry;

        tokio::time::timeout(Duration::from_secs(10), async {
            let backend = backend().await.expect("backend listener");
            let proxy = RpcFaultProxy::start_on("127.0.0.1:0".parse().expect("loopback"), backend.address)
                .await
                .expect("proxy listener");
            let client: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(true).build_http();
            let pause = proxy
                .pause(&["ScannerScopedDirtyUsageAck"], 1, Some("cold-bucket"))
                .expect("scoped ACK fault");
            let frame = |bucket: &str, probe_only: bool| {
                let payload = ScannerScopedDirtyUsageAckRequest {
                    challenge: vec![3; 16].into(),
                    protocol_version: 1,
                    owner_id: "11111111-1111-1111-1111-111111111111".to_string(),
                    instance_id: "a".repeat(32),
                    scope: 1,
                    probe_only,
                    entries: vec![ScannerScopedDirtyUsageEntry {
                        bucket: bucket.to_string(),
                        bucket_incarnation: vec![4; 16].into(),
                        generation: 17,
                    }],
                }
                .encode_to_vec();
                let mut frame = vec![0];
                frame.extend_from_slice(&u32::try_from(payload.len()).expect("small ACK frame").to_be_bytes());
                frame.extend_from_slice(&payload);
                Bytes::from(frame)
            };
            for bytes in [frame("cold-bucket", true), frame("cold-bucket-other", false)] {
                let response = call_body(&client, proxy.local_addr(), "ScannerScopedDirtyUsageAck", bytes.clone())
                    .await
                    .expect("probe and other bucket must progress");
                assert_eq!(response.into_body().collect().await.expect("unselected response").to_bytes(), bytes);
            }
            assert_eq!(pause.hits(), 0);
            let signed_bytes = frame("cold-bucket", false);
            let task_bytes = signed_bytes.clone();
            let address = proxy.local_addr();
            let blocked =
                tokio::spawn(async move { call_body(&client, address, "ScannerScopedDirtyUsageAck", task_bytes).await });
            pause
                .wait_for_hits(1)
                .await
                .expect("real ScannerControlService method must reach the fault");
            assert!(!blocked.is_finished());
            assert_eq!(backend.received.load(Ordering::SeqCst), 2, "held ACK must not apply at the backend");
            pause.release();
            let collected = blocked
                .await
                .expect("ACK task")
                .expect("released ACK")
                .into_body()
                .collect()
                .await
                .expect("ACK body and trailers");
            assert_eq!(collected.trailers().expect("ACK trailers")["x-proof"], "unchanged-proof");
            assert_eq!(collected.to_bytes(), signed_bytes, "proxy must preserve the complete signed ACK frame");
        })
        .await
        .expect("scanner ACK fault deadline");
    }

    fn native_abort_request(path: &str) -> RecoverMultipartSourceRequest {
        use crate::storage_api::multipart_source_rpc::{
            MultipartAbortCertificate, MultipartAbortProof, MultipartAbortProofKind, MultipartAbortRound, MultipartSourcePhase,
            MultipartSourceSnapshot, SourceGeneration, SourceGeometry, SourceLineage,
        };
        use uuid::Uuid;

        let lineage = SourceLineage {
            bucket: "bucket".to_owned(),
            object: "object".to_owned(),
            path: path.to_owned(),
            original_data_dir: Uuid::new_v4(),
            original_version_id: None,
            created_unix_nanos: 1,
            original_identity: [1; 32],
            geometry: SourceGeometry {
                data_blocks: 2,
                parity_blocks: 2,
                block_size: 1024,
                distribution: vec![1, 2, 3, 4],
            },
        };
        let generation = SourceGeneration {
            epoch: 1,
            nonce: Uuid::new_v4(),
        };
        let disk_ids = (0..4).map(|_| Uuid::new_v4()).collect::<Vec<_>>();
        let expected = MultipartSourceSnapshot {
            disk_id: disk_ids[0],
            physical_slot: 0,
            lineage: lineage.clone(),
            generation,
            revision: 1,
            phase: MultipartSourcePhase::Aborting,
            state_sha256: [2; 32],
            head_sha256: None,
            inventory_sha256: [3; 32],
            capability_sha256: None,
            publication: None,
        };
        let round = MultipartAbortRound {
            lineage,
            generation,
            round: Uuid::new_v4(),
        };
        // The legacy native deletion packet requires a proof for each disk.
        let proofs = disk_ids
            .iter()
            .enumerate()
            .map(|(slot, disk_id)| {
                let mut snapshot = expected.clone();
                snapshot.disk_id = *disk_id;
                snapshot.physical_slot = slot;
                // Valid N-proof structure with opaque dummy authentication;
                // this fixture grants no native or cluster authority.
                serde_json::from_value::<MultipartAbortProof>(serde_json::json!({
                    "kind": MultipartAbortProofKind::Prepared,
                    "challenge": round.round,
                    "round": round,
                    "snapshot": snapshot,
                    "certificate_sha256": null,
                    "publication": null,
                    "authentication": { "class": "cluster_hmac", "mac": vec![7_u8; 32] },
                }))
                .expect("structural abort proof")
            })
            .collect();
        let certificate = MultipartAbortCertificate { round, disk_ids, proofs };
        RecoverMultipartSourceRequest {
            disk: "opaque-source-disk".to_owned(),
            path: path.to_owned(),
            protocol_version: u32::from(MULTIPART_SOURCE_PROTOCOL_VERSION),
            operation: rmp_serde::to_vec_named(&MultipartSourceOperation::DeleteAborted { expected, certificate })
                .expect("typed native deletion")
                .into(),
        }
    }

    #[test]
    fn native_abort_scope_matches_only_delete_aborted_at_the_exact_upload_root() {
        use crate::storage_api::multipart_source_rpc::PublicationIdentity;
        use uuid::Uuid;

        let root = b"hash/upload";
        let request = native_abort_request("hash/upload");
        assert!(scope_matches("RecoverMultipartSource", &unary_frame(&request), root).expect("native deletion"));
        let mut marker = WriteAllRequest {
            volume: ".rustfs.sys".to_owned(),
            path: "multipart-aborted/hash/upload".to_owned(),
            ..Default::default()
        };
        assert!(scope_matches("WriteAll", &unary_frame(&marker), root).expect("abort marker"));
        assert!(!scope_matches("WriteAll", &unary_frame(&marker), b"hash/other").expect("other marker"));
        marker.volume = "bucket".to_owned();
        assert!(!abort_marker_matches(&unary_frame(&marker), None).expect("ordinary data"));
        for path in [
            "hash/upload/",
            "hash/upload/part.1",
            "hash/upload/.abort-authority",
            "hash/upload-other",
            "other/hash/upload",
        ] {
            assert!(
                !scope_matches("RecoverMultipartSource", &unary_frame(&native_abort_request(path)), root).expect("other scope")
            );
        }
        let MultipartSourceOperation::DeleteAborted { expected, certificate } =
            rustfs_protos::decode_multipart_source_recovery_payload(&request.operation).expect("native operation")
        else {
            panic!("native deletion fixture");
        };
        let publication = PublicationIdentity {
            lineage: expected.lineage.clone(),
            source_generation: expected.generation,
            attempt: Uuid::new_v4(),
            version_id: None,
            final_data_dir: Uuid::new_v4(),
            modified_unix_nanos: 2,
            completion_identity: [4; 32],
        };
        for operation in [
            MultipartSourceOperation::Inspect {
                lineage: Some(expected.lineage.clone()),
            },
            MultipartSourceOperation::PrepareAbort {
                expected: expected.clone(),
                round: certificate.round.clone(),
            },
            MultipartSourceOperation::CommitAbort {
                expected: expected.clone(),
                certificate: certificate.clone(),
            },
            MultipartSourceOperation::ConfirmCleanupTarget {
                expected: expected.clone(),
                publication: publication.clone(),
                challenge: Uuid::new_v4(),
            },
            MultipartSourceOperation::ConfirmTerminal {
                expected: Some(expected.clone()),
                publication,
                challenge: Uuid::new_v4(),
            },
        ] {
            let mut other = request.clone();
            other.operation = rmp_serde::to_vec_named(&operation).expect("other typed operation").into();
            assert!(!scope_matches("RecoverMultipartSource", &unary_frame(&other), root).expect("non-deleting operation"));
        }
        let mut other_certificate = certificate;
        other_certificate.round.lineage.path.push_str("/child");
        let mut other = request;
        other.operation = rmp_serde::to_vec_named(&MultipartSourceOperation::DeleteAborted {
            expected,
            certificate: other_certificate,
        })
        .expect("different certificate scope")
        .into();
        assert!(!scope_matches("RecoverMultipartSource", &unary_frame(&other), root).expect("certificate mismatch"));
    }

    #[test]
    fn native_abort_scope_rejects_unknown_protocol_and_malformed_operation_packets() {
        let root = b"hash/upload";
        let request = native_abort_request("hash/upload");
        let mut unsupported = request.clone();
        unsupported.protocol_version += 1;
        assert!(!scope_matches("RecoverMultipartSource", &unary_frame(&unsupported), root).expect("unsupported protocol"));
        let mut operation: MultipartSourceOperation =
            rustfs_protos::decode_multipart_source_recovery_payload(&request.operation).expect("typed operation fields");
        let mut unknown_scope = serde_json::to_value(&operation).expect("named operation fields");
        unknown_scope["volume"] = ".rustfs.sys/tmp".into();
        let MultipartSourceOperation::DeleteAborted { certificate, .. } = &mut operation else {
            panic!("native deletion fixture");
        };
        certificate.proofs.pop();
        for operation in [
            Vec::new(),
            vec![0xc1],
            rmp_serde::to_vec_named(&unknown_scope).expect("unknown scope field"),
            rmp_serde::to_vec_named(&operation).expect("below-quorum certificate"),
            {
                let mut trailing = request.operation.to_vec();
                trailing.push(0xc0);
                trailing
            },
        ] {
            let mut malformed = request.clone();
            malformed.operation = operation.into();
            assert!(scope_matches("RecoverMultipartSource", &unary_frame(&malformed), root).is_err());
        }
        let mut compressed = unary_frame(&request).to_vec();
        compressed[0] = 1;
        assert!(scope_matches("RecoverMultipartSource", &compressed, root).is_err());
        assert!(scope_matches("RecoverMultipartSource", &[0, 0, 0, 0, 1], root).is_err());
    }

    #[test]
    fn source_inspection_observer_requires_exact_read_only_native_packet() {
        let path = b"hash/upload";
        let mut request = native_abort_request("hash/upload");
        assert!(
            source_inspection_route(&unary_frame(&request), path)
                .expect("valid mutation remains separate")
                .is_none()
        );
        request.operation = rmp_serde::to_vec_named(&MultipartSourceOperation::Inspect { lineage: None })
            .unwrap()
            .into();
        let body = unary_frame(&request);
        assert_eq!(source_inspection_route(&body, path).unwrap(), Some(request.disk.clone()));
        assert!(
            !scope_matches("RecoverMultipartSource", &body, path).unwrap(),
            "Inspect still cannot consume a DeleteAborted fault"
        );
        assert!(source_inspection_route(&body, b"hash/other").unwrap().is_none());
        request.protocol_version += 1;
        assert!(source_inspection_route(&unary_frame(&request), path).unwrap().is_none());
        request.protocol_version -= 1;
        request.operation = [request.operation.as_ref(), &[0]].concat().into();
        assert!(
            source_inspection_route(&unary_frame(&request), path).is_err(),
            "trailing operation bytes cannot prove a read-only route"
        );
    }

    #[tokio::test]
    async fn source_inspection_observer_proves_backend_rejection_without_consuming_mutation_hits() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let backend = backend_with_status(Some("12")).await.expect("old unsupported endpoint");
            let proxy = RpcFaultProxy::start_on("127.0.0.1:0".parse().unwrap(), backend.address)
                .await
                .unwrap();
            let client: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(true).build_http();
            let observer = proxy
                .observe_source_inspections(&["RenameMultipartData"], "hash/upload", "hash/upload")
                .unwrap();
            let mut request = native_abort_request("hash/upload");
            request.operation = rmp_serde::to_vec_named(&MultipartSourceOperation::Inspect { lineage: None })
                .unwrap()
                .into();
            for slot in 0..4 {
                request.disk = format!("physical-disk-{slot}");
                let bytes = unary_frame(&request);
                let response = call_body(&client, proxy.local_addr(), "RecoverMultipartSource", bytes.clone())
                    .await
                    .unwrap();
                assert_eq!(response.headers()["grpc-status"], "12");
                let body = response.into_body().collect().await.unwrap();
                assert_eq!(body.trailers().unwrap()["x-proof"], "unchanged-proof");
                assert_eq!(body.to_bytes(), bytes, "inspection must not re-encode the opaque request");
            }
            let expected: HashSet<_> = (0..4).map(|slot| format!("physical-disk-{slot}")).collect();
            assert_eq!(observer.unsupported_source_inspection_routes(), expected);
            assert_eq!(observer.hits(), 0, "read-only rejections never count as publication mutations");
            request.path = "hash/other".to_owned();
            request.disk = "foreign-physical-route".to_owned();
            let response = call_body(&client, proxy.local_addr(), "RecoverMultipartSource", unary_frame(&request))
                .await
                .unwrap();
            response.into_body().collect().await.unwrap();
            assert_eq!(
                observer.unsupported_source_inspection_routes(),
                expected,
                "other upload responses add no route"
            );
            request.path = "hash/upload".to_owned();
            request.disk = "physical-disk-0".to_owned();
            call_body(&client, proxy.local_addr(), "RecoverMultipartSource", unary_frame(&request))
                .await
                .unwrap()
                .into_body()
                .collect()
                .await
                .unwrap();
            assert_eq!(
                observer.unsupported_source_inspection_routes(),
                expected,
                "duplicate responses add no physical route"
            );
            request.disk = "nonconfigured-physical-route".to_owned();
            call_body(&client, proxy.local_addr(), "RecoverMultipartSource", unary_frame(&request))
                .await
                .unwrap()
                .into_body()
                .collect()
                .await
                .unwrap();
            assert_ne!(
                observer.unsupported_source_inspection_routes(),
                expected,
                "same-path foreign route evidence must fail the exact configured participant oracle"
            );
            assert!(
                observer
                    .unsupported_source_inspection_routes()
                    .contains("nonconfigured-physical-route")
            );
            call_body(&client, proxy.local_addr(), "RenameMultipartData", Bytes::from_static(b"hash/upload"))
                .await
                .unwrap()
                .into_body()
                .collect()
                .await
                .unwrap();
            assert_eq!(observer.hits(), 1, "a publication method remains independently observable");
            assert_eq!(backend.received.load(Ordering::SeqCst), 8);
        })
        .await
        .expect("read-only observation deadline");
    }

    #[tokio::test]
    async fn native_abort_scoped_pause_preserves_opaque_payload_and_grpc_trailers() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let backend = backend().await.expect("backend listener");
            let proxy = RpcFaultProxy::start_on("127.0.0.1:0".parse().expect("loopback address"), backend.address)
                .await
                .expect("proxy listener");
            let client: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(true).build_http();
            let pause = proxy
                .pause(&["Delete", "RecoverMultipartSource"], 1, Some("hash/upload"))
                .expect("exact abort deletion barrier");
            let request = native_abort_request("hash/upload");
            let preparation = RecoverMultipartSourceRequest {
                operation: rmp_serde::to_vec_named(&MultipartSourceOperation::Inspect { lineage: None })
                    .expect("inspection operation")
                    .into(),
                ..request.clone()
            };
            let preparation = unary_frame(&preparation);
            let forwarded = call_body(&client, proxy.local_addr(), "RecoverMultipartSource", preparation.clone())
                .await
                .expect("preparation must reach storage before the deletion barrier")
                .into_body()
                .collect()
                .await
                .expect("preparation response");
            assert_eq!(forwarded.to_bytes(), preparation);
            assert_eq!(pause.hits(), 0, "preparation must not consume the deletion fault");

            let original = unary_frame(&request);
            let sent = original.clone();
            let task_client = client.clone();
            let address = proxy.local_addr();
            let blocked = tokio::spawn(async move { call_body(&task_client, address, "RecoverMultipartSource", sent).await });
            pause
                .wait_for_hits(1)
                .await
                .expect("native deletion reached its exact barrier");
            assert!(!blocked.is_finished());
            let child = unary_frame(&DeleteRequest {
                volume: ".rustfs.sys/multipart".to_owned(),
                path: "hash/upload/part.1".to_owned(),
                options: r#"{"recursive":true}"#.to_owned(),
                ..Default::default()
            });
            let forwarded = call_body(&client, address, "Delete", child.clone())
                .await
                .expect("child cleanup must progress")
                .into_body()
                .collect()
                .await
                .expect("child response");
            assert_eq!(forwarded.to_bytes(), child);
            assert_eq!(pause.hits(), 1);
            pause.release();
            let forwarded = blocked
                .await
                .expect("request task")
                .expect("released deletion")
                .into_body()
                .collect()
                .await
                .expect("native deletion body and trailers");
            assert_eq!(forwarded.trailers().expect("gRPC trailers")["grpc-status"], "0");
            assert_eq!(forwarded.trailers().expect("opaque proof trailer")["x-proof"], "unchanged-proof");
            assert_eq!(forwarded.to_bytes(), original, "routing inspection must never re-encode signed bytes");
            assert_eq!(backend.received.load(Ordering::SeqCst), 3);
        })
        .await
        .expect("native abort scope deadline");
    }

    #[tokio::test]
    async fn preserves_protocol_authority_payload_and_grpc_trailers() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let backend = backend().await.expect("backend listener");
            let proxy = RpcFaultProxy::start_on("127.0.0.1:0".parse().expect("loopback address"), backend.address)
                .await
                .expect("proxy");
            for h2 in [false, true] {
                let client: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(h2).build_http();
                let response = call(&client, proxy.local_addr(), "ReadVersion")
                    .await
                    .expect("transparent request");
                assert_eq!(response.version(), if h2 { http::Version::HTTP_2 } else { http::Version::HTTP_11 });
                assert_eq!(response.headers()["x-original-authority"], proxy.local_addr().to_string());
                let collected = response.into_body().collect().await.expect("complete body and trailers");
                let trailers = collected.trailers().expect("gRPC trailers must survive both proxy hops");
                assert_eq!(trailers["grpc-status"], "0");
                assert_eq!(trailers["x-proof"], "unchanged-proof");
                assert_eq!(collected.to_bytes(), Bytes::from_static(b"opaque signed protobuf"));
            }
        })
        .await
        .expect("transparent proxy deadline");
    }

    #[tokio::test]
    async fn isolates_rpc_methods_limits_injection_and_releases_on_drop() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let backend = backend().await.expect("backend listener");
            let proxy = RpcFaultProxy::start_on("127.0.0.1:0".parse().expect("loopback address"), backend.address)
                .await
                .expect("proxy");
            let client: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(true).build_http();
            let pause = proxy.pause(&["WriteMetadata"], 1, None).expect("arm one metadata request");
            let task_client = client.clone();
            let address = proxy.local_addr();
            let blocked = tokio::spawn(async move { call(&task_client, address, "WriteMetadata").await });
            pause.wait_for_hits(1).await.expect("metadata barrier reached");
            for method in ["Lock", "WriteMetadata"] {
                let response = call(&client, address, method)
                    .await
                    .expect("unselected or over-limit request must progress");
                assert_eq!(
                    response.into_body().collect().await.expect("forwarded body").to_bytes(),
                    Bytes::from_static(b"opaque signed protobuf")
                );
            }
            assert_eq!(pause.hits(), 1);
            assert!(!blocked.is_finished(), "the selected request must still be held");
            drop(pause);
            assert_eq!(
                blocked
                    .await
                    .expect("blocked request task")
                    .expect("released request")
                    .into_body()
                    .collect()
                    .await
                    .expect("released body")
                    .to_bytes(),
                Bytes::from_static(b"opaque signed protobuf")
            );
        })
        .await
        .expect("selective fault deadline");
    }
    #[tokio::test]
    async fn released_observer_requires_a_selected_backend_response() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let backend = backend().await.expect("backend listener");
            let proxy = RpcFaultProxy::start_on("127.0.0.1:0".parse().expect("loopback"), backend.address)
                .await
                .expect("proxy listener");
            let client: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(true).build_http();
            let observer = proxy
                .pause(&["Lock"], usize::MAX, Some("recovery-bucket"))
                .expect("RPC observer");
            let unrelated = call_body(&client, proxy.local_addr(), "Lock", Bytes::from_static(b"other-bucket"))
                .await
                .expect("unrelated request");
            unrelated.into_body().collect().await.expect("unrelated body");
            assert_eq!(observer.forwarded(), 0, "unrelated traffic cannot prove recovery");
            let task_client = client.clone();
            let address = proxy.local_addr();
            let request =
                tokio::spawn(
                    async move { call_body(&task_client, address, "Lock", Bytes::from_static(b"recovery-bucket")).await },
                );
            observer.wait_for_hits(1).await.expect("selected request arrived");
            assert_eq!(observer.forwarded(), 0, "an intercepted request has not reached its backend");
            observer.release();
            let body = request
                .await
                .expect("request task")
                .expect("forwarded request")
                .into_body()
                .collect()
                .await
                .expect("forwarded body");
            assert_eq!(body.trailers().expect("preserved trailers")["x-proof"], "unchanged-proof");
            assert_eq!(body.to_bytes(), Bytes::from_static(b"recovery-bucket"));
            assert_eq!(observer.forwarded(), 1);
            let another = call_body(&client, address, "Lock", Bytes::from_static(b"recovery-bucket"))
                .await
                .expect("observer forwards without pausing");
            another.into_body().collect().await.expect("second body");
            assert_eq!(observer.forwarded(), 2);
            drop(observer);
            let routes = proxy
                .pause(&["ReadVersion"], usize::MAX, Some("recovery-route"))
                .expect("disk-route observer");
            routes.release();
            for (disk, expected) in [("drive-a", 1), ("drive-a", 1), ("drive-b", 2)] {
                let request = ReadVersionRequest {
                    disk: disk.to_owned(),
                    path: "recovery-route".to_owned(),
                    ..Default::default()
                }
                .encode_to_vec();
                let mut frame = vec![0];
                frame.extend_from_slice(&u32::try_from(request.len()).expect("small frame").to_be_bytes());
                frame.extend_from_slice(&request);
                call_body(&client, address, "ReadVersion", Bytes::from(frame))
                    .await
                    .expect("routed read")
                    .into_body()
                    .collect()
                    .await
                    .expect("routed response");
                assert_eq!(routes.forwarded_routes(), expected, "repeated traffic from one disk is only one voter");
            }
        })
        .await
        .expect("passive observer deadline");
        assert_upload_lock_owner_observations().await;
    }

    async fn assert_upload_lock_owner_observations() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let backend = backend().await.expect("lock observation backend");
            let proxy = RpcFaultProxy::start_on("127.0.0.1:0".parse().expect("loopback"), backend.address)
                .await
                .expect("lock observation proxy");
            let client: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(true).build_http();
            let observer = proxy.pause_upload_locks("target-upload").expect("typed lock observer");
            observer.release();
            let args = |owner: &str, resource: &str| serde_json::json!({"owner": owner, "resource": resource}).to_string();
            let lock_frame = |method: &str, requests: Vec<String>| {
                let payload = if method == "Lock" {
                    GenerallyLockRequest {
                        args: requests[0].clone(),
                    }
                    .encode_to_vec()
                } else {
                    BatchGenerallyLockRequest { args: requests }.encode_to_vec()
                };
                let mut frame = vec![0];
                frame.extend_from_slice(&u32::try_from(payload.len()).expect("small lock frame").to_be_bytes());
                frame.extend_from_slice(&payload);
                Bytes::from(frame)
            };
            for (method, requests, expected) in [
                ("Lock", vec![args("a", "target-upload")], 1),
                ("Lock", vec![args("a", "target-upload")], 1),
                ("Lock", vec![args("b", "other-upload")], 1),
                ("LockBatch", vec![args("a", "target-upload"), args("b", "target-upload")], 2),
                ("LockBatch", vec![args("c", "other-upload"), args("b", "target-upload")], 2),
                ("Lock", vec![args("c", "target-upload")], 3),
            ] {
                let frame = lock_frame(method, requests);
                let body = call_body(&client, proxy.local_addr(), method, frame.clone())
                    .await
                    .expect("observed lock reaches backend")
                    .into_body()
                    .collect()
                    .await
                    .expect("observed lock response");
                assert_eq!(body.trailers().expect("preserved lock trailers")["x-proof"], "unchanged-proof");
                assert_eq!(body.to_bytes(), frame, "signed packet bytes must remain unchanged");
                assert_eq!(
                    observer.forwarded_lock_owners(),
                    expected,
                    "retries and other resources are not new contenders"
                );
            }
            assert!(observer.has_forwarded_lock_owner("b"));
            assert!(!observer.has_forwarded_lock_owner("unseen"));
            drop(observer);

            let storage = proxy
                .pause(&["PreparePartTransaction"], usize::MAX, Some("target-upload"))
                .expect("independent storage gate");
            let owner = proxy
                .pause_upload_lock_owner("target-upload", "held")
                .expect("scoped owner gate");
            assert!(proxy.pause_upload_lock_owner("target-upload", "another").is_err());
            let held_frame = lock_frame("Lock", vec![args("held", "target-upload")]);
            let address = proxy.local_addr();
            let held_client = client.clone();
            let packet = held_frame.clone();
            let held = tokio::spawn(async move { call_body(&held_client, address, "Lock", packet).await });
            owner.wait_for_hits(1).await.expect("selected coordinator reaches owner gate");
            let part_client = client.clone();
            let part = tokio::spawn(async move {
                call_body(&part_client, address, "PreparePartTransaction", Bytes::from_static(b"target-upload-part")).await
            });
            storage.wait_for_hits(1).await.expect("part reaches its separate gate");
            for (request_owner, resource) in [("allowed", "target-upload"), ("held", "other-upload")] {
                let packet = lock_frame("LockBatch", vec![args(request_owner, resource)]);
                let returned = call_body(&client, address, "LockBatch", packet.clone())
                    .await
                    .expect("other owner or upload must remain live")
                    .into_body()
                    .collect()
                    .await
                    .expect("bypass body");
                assert_eq!(returned.to_bytes(), packet);
            }
            assert_eq!(owner.hits(), 1, "unrelated owners and uploads cannot count as the held contender");
            assert!(owner.has_forwarded_lock_owner("allowed"));
            assert!(!owner.has_forwarded_lock_owner("held"), "an unrelated upload is not forwarded admission");
            storage.release();
            assert_eq!(
                part.await
                    .expect("part task")
                    .expect("released part")
                    .into_body()
                    .collect()
                    .await
                    .expect("part body")
                    .to_bytes(),
                Bytes::from_static(b"target-upload-part")
            );
            assert!(!held.is_finished(), "releasing part transactions must not release the losing lock owner");
            owner.release();
            let returned = held
                .await
                .expect("held owner task")
                .expect("released owner")
                .into_body()
                .collect()
                .await
                .expect("held packet response");
            assert_eq!(returned.trailers().expect("owner trailers")["x-proof"], "unchanged-proof");
            assert_eq!(returned.to_bytes(), held_frame);
            drop(storage);
            assert!(
                proxy.pause(&["Lock"], 1, Some("target-upload")).is_err(),
                "lock rules cannot shadow one another"
            );
            drop(owner);
            let general = proxy
                .pause(&["LockBatch"], 1, Some("target-upload"))
                .expect("general lock gate");
            assert!(proxy.pause_upload_lock_owner("target-upload", "held").is_err());
            drop(general);
            assert!(proxy.pause_upload_lock_owner("target-upload", "").is_err());

            let lost = proxy
                .pause_upload_lock_owner("target-upload", "held")
                .expect("discardable owner gate");
            let lost_client = client.clone();
            let packet = lock_frame("LockBatch", vec![args("held", "target-upload")]);
            let before = backend.received.load(Ordering::SeqCst);
            let lost_call = tokio::spawn(async move { call_body(&lost_client, address, "LockBatch", packet).await });
            lost.wait_for_hits(1).await.expect("batched owner reaches loss gate");
            lost.discard_pending();
            drop(lost);
            assert!(lost_call.await.expect("discarded owner task").is_err());
            assert_eq!(backend.received.load(Ordering::SeqCst), before, "discard must not replay a lock grant");
        })
        .await
        .expect("lock owner observation deadline");
    }

    #[tokio::test]
    async fn scoped_fault_discards_expired_packets_without_replaying_them() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let backend = backend().await.expect("backend listener");
            let proxy = RpcFaultProxy::start_on("127.0.0.1:0".parse().expect("loopback"), backend.address)
                .await
                .expect("proxy listener");
            let client: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(true).build_http();
            assert!(proxy.pause(&["Lock"], 1, Some("")).is_err(), "empty scope must not match every body");
            let pause = proxy
                .pause(&["Lock"], usize::MAX, Some("specific-bucket"))
                .expect("bucket-scoped lock fault");
            let unrelated = call_body(&client, proxy.local_addr(), "Lock", Bytes::from_static(b"other-bucket"))
                .await
                .expect("unrelated bucket must progress");
            let unrelated = unrelated.into_body().collect().await.expect("unrelated response");
            assert_eq!(unrelated.trailers().expect("unchanged trailers")["x-proof"], "unchanged-proof");
            assert_eq!(unrelated.to_bytes(), Bytes::from_static(b"other-bucket"));
            assert_eq!(pause.hits(), 0);
            let task_client = client.clone();
            let address = proxy.local_addr();
            let blocked =
                tokio::spawn(
                    async move { call_body(&task_client, address, "Lock", Bytes::from_static(b"specific-bucket")).await },
                );
            pause.wait_for_hits(1).await.expect("selected bucket reached");
            assert!(!blocked.is_finished());
            pause.discard_pending();
            drop(pause); // Drop must not replace Discard with Forward.
            assert!(blocked.await.expect("request task").is_err());
            assert_eq!(backend.received.load(Ordering::SeqCst), 1, "discard must never execute at the peer");
            let recovered = call(&client, address, "Lock").await.expect("future requests recover");
            recovered.into_body().collect().await.expect("recovered response");
            assert_eq!(backend.received.load(Ordering::SeqCst), 2);
        })
        .await
        .expect("scoped discard deadline");
        assert_late_packet_ownership().await;
        assert_late_part_reply_refusal().await;
    }

    async fn assert_late_part_reply_refusal() {
        use rustfs_protos::proto_gen::node_service::{Error, PreparePartTransactionRequest};
        tokio::time::timeout(Duration::from_secs(10), async {
            // method, success, error, gRPC status, rollback, expected successes/refusals
            for (method, success, has_error, status, rollback, expected) in [
                ("PreparePartTransaction", false, true, None, false, (0, 1)),
                ("PreparePartTransaction", true, false, None, false, (1, 0)),
                ("PreparePartTransaction", false, false, None, false, (0, 0)),
                ("SettlePartTransaction", true, false, None, false, (1, 0)),
                ("SettlePartTransaction", false, true, None, true, (0, 1)),
                ("SettlePartTransaction", true, true, None, false, (0, 0)),
                ("SettlePartTransaction", false, true, Some("16"), false, (0, 0)),
                ("PreparePartTransaction", false, true, Some("16"), false, (0, 0)),
                ("RenameMultipartData", false, true, None, false, (0, 1)),
            ] {
                let error = has_error.then(|| Error {
                    code: 1,
                    error_info: "retired source".to_owned(),
                });
                let reply = match method {
                    "PreparePartTransaction" => unary_frame(&PreparePartTransactionResponse { success, error }),
                    "SettlePartTransaction" => unary_frame(&SettlePartTransactionResponse { success, error }),
                    _ => unary_frame(&RenameDataResponse {
                        success,
                        error,
                        ..Default::default()
                    }),
                };
                // An unknown field must survive typed inspection byte-for-byte.
                let mut framed = reply.to_vec();
                framed.extend_from_slice(&[0xfa, 0x03, 0x03, b'x', b'y', b'z']);
                let payload_len = u32::try_from(framed.len() - 5).expect("small reply");
                framed[1..5].copy_from_slice(&payload_len.to_be_bytes());
                let reply = Bytes::from(framed);
                let backend = backend_with_reply(status, Some(reply.clone()))
                    .await
                    .expect("typed reply backend");
                let proxy = RpcFaultProxy::start_on("127.0.0.1:0".parse().expect("loopback"), backend.address)
                    .await
                    .expect("proxy");
                let pause = proxy.pause_late(&[method], 1, "late-upload").expect("part gate");
                let request = match method {
                    "PreparePartTransaction" => unary_frame(&PreparePartTransactionRequest {
                        disk: "disk".to_owned(),
                        dst_path: "late-upload/part.1".to_owned(),
                        ..Default::default()
                    }),
                    "SettlePartTransaction" => unary_frame(&SettlePartTransactionRequest {
                        disk: "disk".to_owned(),
                        path: "late-upload/part.1".to_owned(),
                        rollback,
                        ..Default::default()
                    }),
                    _ => Bytes::from_static(b"late-upload"),
                };
                let address = proxy.local_addr();
                let caller = tokio::spawn(async move {
                    let client: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(true).build_http();
                    let response = call_body(&client, address, method, request).await.expect("retained reply");
                    response.into_body().collect().await.expect("typed response frames")
                });
                pause.wait_for_hits(1).await.expect("actual retained request");
                pause.release();
                let response = caller.await.expect("caller task");
                let trailers = response.trailers().expect("reply trailers");
                assert_eq!(trailers["x-proof"], "unchanged-proof");
                assert_eq!(trailers["grpc-status"], status.unwrap_or("0"));
                assert_eq!(response.to_bytes(), reply);
                assert_eq!(pause.responses(), 1);
                assert_eq!(
                    (pause.successful_mutation_replies(), pause.refused_mutations()),
                    expected,
                    "typed {method} outcome"
                );
                let actions = if method == "SettlePartTransaction" {
                    if rollback { (0, 1) } else { (1, 0) }
                } else {
                    (0, 0)
                };
                assert_eq!(pause.retained_settle_actions(), actions);
            }
        })
        .await
        .expect("part reply deadline");
    }
    async fn assert_late_packet_ownership() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let backend = backend().await.expect("backend listener");
            {
                let proxy = RpcFaultProxy::start_on("127.0.0.1:0".parse().expect("loopback"), backend.address)
                    .await
                    .expect("live late-mode proxy");
                let pause = proxy
                    .pause_late(&["WriteMetadata"], 1, "late-upload")
                    .expect("retain live packet");
                let address = proxy.local_addr();
                let caller = tokio::spawn(async move {
                    let client: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(true).build_http();
                    call_body(&client, address, "WriteMetadata", Bytes::from_static(b"signed late-upload control")).await
                });
                pause.wait_for_hits(1).await.expect("live caller reaches pause");
                pause.release();
                let response = caller.await.expect("live caller task").expect("live response");
                let collected = response.into_body().collect().await.expect("retained response body");
                let trailers = collected.trailers().expect("retained response trailers");
                assert_eq!(trailers["grpc-status"], "0");
                assert_eq!(trailers["x-proof"], "unchanged-proof");
                assert_eq!(collected.to_bytes(), Bytes::from_static(b"signed late-upload control"));
            }
            for disposition in ["deliver", "drop_proxy", "drop_pause"] {
                let proxy = RpcFaultProxy::start_on("127.0.0.1:0".parse().expect("loopback"), backend.address)
                    .await
                    .expect("late proxy");
                let pause = proxy.pause_late(&["WriteMetadata"], 1, "late-upload").expect("retain packet");
                let address = proxy.local_addr();
                let caller = tokio::spawn(async move {
                    let client: ProxyClient = Client::builder(TokioExecutor::new()).http2_only(true).build_http();
                    call_body(&client, address, "WriteMetadata", Bytes::from_static(b"signed late-upload control")).await
                });
                pause.wait_for_hits(1).await.expect("packet retained before cancellation");
                caller.abort();
                assert!(caller.await.expect_err("caller cancelled").is_cancelled());
                let before = backend.received.load(Ordering::SeqCst);
                assert_eq!(pause.responses(), 0);
                let handles = proxy
                    .late_requests
                    .lock()
                    .expect("retained tasks")
                    .as_ref()
                    .expect("open registry")
                    .clone();
                assert_eq!(handles.len(), 1, "the intercepted packet must have supervised ownership");
                match disposition {
                    "deliver" => {
                        pause.release();
                        while handles.iter().any(|task| !task.is_finished()) {
                            tokio::task::yield_now().await;
                        }
                        assert_eq!(pause.responses(), 1);
                        assert_eq!(backend.received.load(Ordering::SeqCst), before + 1);
                    }
                    "drop_proxy" => {
                        drop(proxy);
                        while handles.iter().any(|task| !task.is_finished()) {
                            tokio::task::yield_now().await;
                        }
                        pause.release();
                        assert_eq!(backend.received.load(Ordering::SeqCst), before, "teardown must cancel retained packets");
                        assert_eq!(pause.responses(), 0);
                    }
                    "drop_pause" => {
                        drop(pause);
                        while handles.iter().any(|task| !task.is_finished()) {
                            tokio::task::yield_now().await;
                        }
                        assert_eq!(backend.received.load(Ordering::SeqCst), before, "late delivery must be explicit");
                    }
                    _ => unreachable!(),
                }
            }
        })
        .await
        .expect("late proxy ownership deadline");
    }

    #[test]
    fn delete_scope_matches_only_the_upload_root() {
        let frame = |volume: &str, path: &str| {
            let message = DeleteRequest {
                volume: volume.to_owned(),
                path: path.to_owned(),
                options: r#"{"recursive":true}"#.to_owned(),
                ..Default::default()
            };
            let payload = message.encode_to_vec();
            let length = u32::try_from(payload.len()).expect("small control packet");
            let mut bytes = vec![0];
            bytes.extend_from_slice(&length.to_be_bytes());
            bytes.extend_from_slice(&payload);
            bytes
        };
        let root = b"hash/upload";
        assert!(scope_matches("Delete", &frame(".rustfs.sys/multipart", "hash/upload"), root).expect("root frame"));
        assert!(scope_matches("Delete", &frame(".rustfs.sys/multipart", "hash/upload/"), root).expect("directory frame"));
        for path in ["hash/upload/part.1", "hash/upload/.abort-authority", "hash/upload-other"] {
            assert!(!scope_matches("Delete", &frame(".rustfs.sys/multipart", path), root).expect("other path"));
        }
        assert!(!scope_matches("Delete", &frame(".rustfs.sys/tmp", "hash/upload"), root).expect("other volume"));
        let non_recursive = DeleteRequest {
            volume: ".rustfs.sys/multipart".to_owned(),
            path: "hash/upload".to_owned(),
            options: r#"{"recursive":false}"#.to_owned(),
            ..Default::default()
        }
        .encode_to_vec();
        let mut non_recursive_frame = vec![0];
        non_recursive_frame.extend_from_slice(&u32::try_from(non_recursive.len()).expect("small frame").to_be_bytes());
        non_recursive_frame.extend_from_slice(&non_recursive);
        assert!(!scope_matches("Delete", &non_recursive_frame, root).expect("non-recursive frame"));
        assert!(
            scope_matches("Delete", &[0, 0, 0, 0, 1], root).is_err(),
            "truncation must not become a match"
        );
    }
}
// event-drill: isolated harness-only change
