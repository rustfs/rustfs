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

//! Internode shard reads whose bytes move over NIXL/UCX.
//!
//! The reading node keeps a pool of receive buffers registered with its NIXL
//! agent. For every chunk of a remote shard stream it sends a signed request
//! over the existing internode HTTP control plane naming the shard range, its
//! agent, one registered buffer and a digest of its agent metadata; the serving
//! node reads the range into its own registered staging memory and writes it
//! into that buffer with a NIXL WRITE, then answers with the byte count. The
//! buffer reaches the decoder as a zero-copy `Bytes`. Several chunk requests
//! run per stream so request latency overlaps the transfers.
//!
//! UCX addresses ports by LID or GID, so this works on InfiniBand rails that
//! have no IP addresses. Shard reads and writes require NIXL. Directory walks
//! and scanner requests use the control transport.
//!
//! Buffer safety: the serving node may still write into a buffer whose request
//! was abandoned (a dropped reader, chunks past the end of the file). Such
//! buffers are held for [`ABANDONED_BUFFER_HOLD`] before they return to the
//! pool, which covers the serving node's transfer timeout.

use super::internode_data_transport::{
    InternodeDataTransport, InternodeDataTransportCapabilities, NsScannerCapabilityRequest, NsScannerStreamRequest,
    ReadStreamRequest, TcpHttpInternodeDataTransport, WalkDirStreamRequest, WriteStreamRequest, build_read_file_stream_url,
    json_headers,
};
use crate::cluster::rpc::build_auth_headers;
use crate::disk::error::Result;
use crate::disk::{FileReader, FileWriter};
use crate::storage_api_contracts::internode::NsScannerCapabilityResponse;
use async_trait::async_trait;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::{FuturesOrdered, Stream};
use http::{HeaderValue, Method};
use rustfs_config::{DEFAULT_RUSTFS_NIXL_INTERNODE_DEPTH, ENV_RUSTFS_NIXL_INTERNODE_DEPTH};
use rustfs_rio::{ChunkReader, ChunkReaderBox};
use std::io;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, ReadBuf};
use tokio_util::sync::CancellationToken;
use tracing::debug;
use uuid::Uuid;

/// Internode route of a NIXL chunk read.
pub const READ_FILE_NIXL_PATH: &str = "/rustfs/rpc/read_file_nixl";
/// Internode route of a NIXL shard write: the disk's node pulls the named buffers.
pub const WRITE_FILE_NIXL_PATH: &str = "/rustfs/rpc/write_file_nixl";
/// Comma-separated buffers a NIXL shard write pulls, in file order (signed).
pub const NIXL_BUFFERS_QUERY: &str = "nixl_buffers";
/// Starting file offset of a NIXL shard write segment (signed).
pub const NIXL_OFFSET_QUERY: &str = "nixl_offset";
/// One-time nonce of a NIXL shard write (signed; recorded to refuse replays).
pub const NIXL_NONCE_QUERY: &str = "nixl_nonce";
/// Limit the signed descriptor list and the number of chunks per segment.
const WRITE_SEGMENT_BUFFERS: usize = 4;
/// The route the URL builder emits, replaced by [`READ_FILE_NIXL_PATH`].
const READ_FILE_STREAM_PATH: &str = "/rustfs/rpc/read_file_stream";
/// Query parameters of a NIXL chunk read (signed with the URL).
pub const NIXL_AGENT_QUERY: &str = "nixl_agent";
pub const NIXL_BUFFER_QUERY: &str = "nixl_buffer";
pub const NIXL_METADATA_SHA256_QUERY: &str = "nixl_md";
/// The reader's agent metadata, base64; must hash to the signed digest.
pub const NIXL_METADATA_HEADER: &str = "x-rustfs-nixl-metadata";
/// Bytes the serving node wrote into the buffer; fewer than asked means end of file.
pub const NIXL_BYTES_HEADER: &str = "x-rustfs-nixl-bytes";

/// How long a buffer whose request was abandoned stays out of the pool.
pub const ABANDONED_BUFFER_HOLD: Duration = Duration::from_secs(120);
/// Request timeout when the caller sets no stall timeout.
const DEFAULT_CHUNK_TIMEOUT: Duration = Duration::from_secs(60);
/// Maximum chunk size requested per read RPC when the receive pool is running
/// with low spare headroom (`NixlRecvPool::low_headroom`), bounding transient
/// copy-out memory while healthy pools stream full zero-copy `chunk_bytes`.
const TIGHT_POOL_READ_CHUNK_BYTES: usize = 1024 * 1024;
const LOG_COMPONENT_INTERNODE: &str = "internode";
const LOG_SUBSYSTEM_NIXL: &str = "nixl";

/// Receive buffers registered with this node's NIXL agent.
pub trait NixlRecvPool: Send + Sync + 'static {
    /// This node's agent name.
    fn agent_name(&self) -> &str;
    /// This node's agent metadata, base64.
    fn metadata_base64(&self) -> &str;
    /// Lowercase hex SHA-256 of the raw agent metadata.
    fn metadata_sha256_hex(&self) -> &str;
    /// Size of one receive buffer; one chunk request moves at most this much.
    fn chunk_bytes(&self) -> usize;
    /// One free buffer, waiting for one when the pool is busy.
    fn reserve(&self) -> BoxFuture<'static, io::Result<Box<dyn NixlRecvBuffer>>>;
    /// One free buffer immediately if available without blocking.
    fn try_reserve(&self) -> Option<Box<dyn NixlRecvBuffer>> {
        None
    }
    /// Whether the pool has too few free buffers left to pin full-sized
    /// zero-copy chunks inside idle `NixlChunkReader` state across EC barriers.
    fn low_headroom(&self) -> bool {
        false
    }
}

/// One registered buffer, back in the pool when dropped. Reads land in it;
/// writes stage shard bytes in it for the disk's node to pull.
pub trait NixlRecvBuffer: Send + Sync + 'static {
    /// `<dram|vram>:<device>:<address>:<length>` as the serving node parses it.
    fn descriptor(&self) -> String;
    /// The same for the first `len` bytes.
    fn descriptor_for(&self, len: usize) -> String;
    /// Retain the first `at` bytes and give a writer the disjoint suffix.
    /// Both ranges must keep the underlying registration and permit alive.
    fn split_off(&mut self, _at: usize) -> Option<Box<dyn NixlRecvBuffer>> {
        None
    }
    /// The whole buffer, writable.
    fn spare_mut(&mut self) -> &mut [u8];
    /// Whether this buffer was reserved while the pool still had enough free
    /// headroom to pin the full chunk zero-copy across parallel shard opens.
    fn has_zero_copy_headroom(&self) -> bool {
        true
    }
    /// The first `len` bytes as an owned, zero-copy `Bytes`.
    fn into_bytes(self: Box<Self>, len: usize) -> io::Result<Bytes>;
}

static RECV_POOL: OnceLock<Arc<WritePool>> = OnceLock::new();

/// Installs this node's receive pool; only the first installation wins.
pub fn install_nixl_recv_pool(pool: Arc<dyn NixlRecvPool>) -> bool {
    RECV_POOL.set(WritePool::new(pool)).is_ok()
}

fn recv_pool() -> Option<Arc<dyn NixlRecvPool>> {
    RECV_POOL.get().map(|pool| Arc::clone(&pool.registered))
}

/// Internode transport for NIXL shard data and TCP/HTTP control requests.
#[derive(Debug)]
pub struct NixlInternodeDataTransport {
    tcp: TcpHttpInternodeDataTransport,
    depth: usize,
}

impl NixlInternodeDataTransport {
    pub fn from_env() -> Self {
        Self {
            tcp: TcpHttpInternodeDataTransport,
            depth: rustfs_utils::get_env_usize(ENV_RUSTFS_NIXL_INTERNODE_DEPTH, DEFAULT_RUSTFS_NIXL_INTERNODE_DEPTH).clamp(1, 64),
        }
    }

    async fn open_nixl(&self, request: ReadStreamRequest) -> Result<NixlChunkReader> {
        if request.length == 0 {
            return Err(io::Error::new(io::ErrorKind::Unsupported, "NIXL shard reads require a bounded range").into());
        }
        let pool = recv_pool().ok_or_else(|| io::Error::other("NIXL receive pool unavailable"))?;
        self.open_nixl_with_pool(pool, request).await
    }

    async fn open_nixl_with_pool(&self, pool: Arc<dyn NixlRecvPool>, request: ReadStreamRequest) -> Result<NixlChunkReader> {
        // Fetch only the initial chunk during `open_read` so prefetched `inflight`
        // chunks do not hold pool buffers while sibling EC shards are still opening.
        let mut reader = NixlChunkReader::new(pool, request, 1);
        if let Some(first) = futures::future::poll_fn(|cx| reader.state_mut().poll_chunk(cx, usize::MAX)).await? {
            let state = reader.state_mut();
            state.current = first;
            state.depth = self.depth;
        }
        Ok(reader)
    }
}

#[async_trait]
impl InternodeDataTransport for NixlInternodeDataTransport {
    fn requires_bounded_reads(&self) -> bool {
        true
    }

    async fn open_read(&self, request: ReadStreamRequest) -> Result<FileReader> {
        Ok(Box::new(self.open_nixl(request).await?))
    }

    async fn open_read_chunks(&self, request: ReadStreamRequest) -> Result<Option<ChunkReaderBox>> {
        Ok(Some(Box::new(self.open_nixl(request).await?)))
    }

    async fn open_write(&self, request: WriteStreamRequest) -> Result<FileWriter> {
        let pool = RECV_POOL
            .get()
            .ok_or_else(|| io::Error::other("NIXL receive pool unavailable"))?;
        Ok(Box::new(NixlFileWriter::new(Arc::clone(pool), request)))
    }

    async fn open_walk_dir(&self, request: WalkDirStreamRequest) -> Result<FileReader> {
        self.tcp.open_walk_dir(request).await
    }

    async fn open_ns_scanner(&self, request: NsScannerStreamRequest) -> Result<FileReader> {
        self.tcp.open_ns_scanner(request).await
    }

    async fn probe_ns_scanner(&self, request: NsScannerCapabilityRequest) -> Result<Uuid> {
        self.tcp.probe_ns_scanner(request).await
    }

    async fn probe_ns_scanner_capability(&self, request: NsScannerCapabilityRequest) -> Result<NsScannerCapabilityResponse> {
        self.tcp.probe_ns_scanner_capability(request).await
    }

    fn name(&self) -> &'static str {
        "nixl"
    }

    fn capabilities(&self) -> InternodeDataTransportCapabilities {
        InternodeDataTransportCapabilities {
            fallback_supported: false,
            ..InternodeDataTransportCapabilities::tcp_http()
        }
    }
}

/// A receive buffer lent to one chunk request. Unless the request completed,
/// dropping it holds the buffer out of the pool for [`ABANDONED_BUFFER_HOLD`]
/// because the serving node may still be writing into it.
struct LentBuffer {
    buffer: Option<Box<dyn NixlRecvBuffer>>,
}

impl LentBuffer {
    fn complete(mut self, len: usize) -> io::Result<Bytes> {
        let buffer = self.buffer.take().expect("buffer present until completion");
        buffer.into_bytes(len)
    }

    /// The peer is done with the buffer: back to the pool now.
    fn release(mut self) {
        drop(self.buffer.take());
    }
}

impl Drop for LentBuffer {
    fn drop(&mut self) {
        if let Some(buffer) = self.buffer.take() {
            match tokio::runtime::Handle::try_current() {
                Ok(handle) => {
                    handle.spawn(async move {
                        tokio::time::sleep(ABANDONED_BUFFER_HOLD).await;
                        drop(buffer);
                    });
                }
                // No runtime to wait on: never hand the memory back.
                Err(_) => std::mem::forget(buffer),
            }
        }
    }
}

/// Fetches one chunk: the requested length and the bytes that landed.
async fn fetch_chunk(
    pool: Arc<dyn NixlRecvPool>,
    pre_reserved: Option<Box<dyn NixlRecvBuffer>>,
    request: ReadStreamRequest,
    timeout: Duration,
    cancel: CancellationToken,
) -> io::Result<(usize, Bytes)> {
    let raw_buffer = match pre_reserved {
        Some(buf) => {
            if cancel.is_cancelled() {
                return Err(io::Error::new(io::ErrorKind::Interrupted, "nixl read cancelled"));
            }
            buf
        }
        None => tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return Err(io::Error::new(io::ErrorKind::Interrupted, "nixl read cancelled"));
            }
            res = pool.reserve() => res?,
        },
    };
    let descriptor = raw_buffer.descriptor();
    let mut url = build_read_file_stream_url(&request).replacen(READ_FILE_STREAM_PATH, READ_FILE_NIXL_PATH, 1);
    url.push_str(&format!(
        "&{NIXL_AGENT_QUERY}={}&{NIXL_BUFFER_QUERY}={}&{NIXL_METADATA_SHA256_QUERY}={}",
        urlencoding::encode(pool.agent_name()),
        urlencoding::encode(&descriptor),
        pool.metadata_sha256_hex()
    ));
    let mut headers = json_headers();
    headers.insert(
        NIXL_METADATA_HEADER,
        HeaderValue::from_str(pool.metadata_base64())
            .map_err(|_| io::Error::other("nixl agent metadata is not a header value"))?,
    );
    build_auth_headers(&url, &Method::GET, &mut headers)?;
    if cancel.is_cancelled() {
        drop(raw_buffer);
        return Err(io::Error::new(io::ErrorKind::Interrupted, "nixl read cancelled"));
    }
    let buffer = LentBuffer {
        buffer: Some(raw_buffer),
    };
    let (status, response_headers, body) = rustfs_rio::internode_http_request(&url, Method::GET, headers, Some(timeout)).await?;
    if cancel.is_cancelled() {
        if is_confirmed_peer_completion(request.length, status, &response_headers, &body) {
            buffer.release();
        }
        return Err(io::Error::new(io::ErrorKind::Interrupted, "nixl read cancelled"));
    }
    finish_read_chunk(buffer, request.length, status, &response_headers, &body)
}

fn is_confirmed_peer_completion(
    requested: usize,
    status: http::StatusCode,
    response_headers: &http::HeaderMap,
    body: &[u8],
) -> bool {
    if status.is_success() {
        return response_headers
            .get(NIXL_BYTES_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<usize>().ok())
            .is_some_and(|landed| landed <= requested);
    }
    if status == http::StatusCode::NOT_FOUND {
        return match response_headers.get(rustfs_rio::INTERNODE_DISK_ERROR_HEADER) {
            Some(marker) => marker == rustfs_rio::INTERNODE_FILE_NOT_FOUND,
            None => body == b"file not found",
        };
    }
    false
}

fn finish_read_chunk(
    buffer: LentBuffer,
    requested: usize,
    status: http::StatusCode,
    response_headers: &http::HeaderMap,
    body: &[u8],
) -> io::Result<(usize, Bytes)> {
    if !status.is_success() {
        debug!(
            component = LOG_COMPONENT_INTERNODE,
            subsystem = LOG_SUBSYSTEM_NIXL,
            result = "failed",
            status = status.as_u16(),
            "nixl internode read refused by peer"
        );
        if status == http::StatusCode::NOT_FOUND {
            // A missing route also returns 404. Only the disk marker or the legacy file response identifies a missing shard.
            // RUSTFS_COMPAT_TODO(9526): Older peers report a missing file in the body. Remove after all supported peers send the disk error header.
            let missing = match response_headers.get(rustfs_rio::INTERNODE_DISK_ERROR_HEADER) {
                Some(marker) => marker == rustfs_rio::INTERNODE_FILE_NOT_FOUND,
                None => body == b"file not found",
            };
            if missing {
                buffer.release();
                return Err(crate::disk::error::DiskError::FileNotFound.into());
            }
        }
        return Err(io::Error::other("nixl internode read refused by peer"));
    }
    let landed = response_headers
        .get(NIXL_BYTES_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<usize>().ok())
        .ok_or_else(|| io::Error::other("nixl internode read reply lacks the byte count"))?;
    if landed > requested {
        return Err(io::Error::other("nixl internode read reports more bytes than requested"));
    }
    Ok((requested, buffer.complete(landed)?))
}

struct SpawnedChunk {
    handle: tokio::task::JoinHandle<io::Result<(usize, Bytes)>>,
    cancel: CancellationToken,
}

impl Drop for SpawnedChunk {
    fn drop(&mut self) {
        // Cooperatively cancel without aborting an already-dispatched HTTP+NIXL
        // read so a healthy peer's imminent 200/FileNotFound reply releases the
        // buffer immediately instead of triggering a 120s `ABANDONED_BUFFER_HOLD`
        // quarantine whenever `ParallelReader` cancels a latency-hedged stream.
        self.cancel.cancel();
    }
}

impl std::future::Future for SpawnedChunk {
    type Output = io::Result<(usize, Bytes)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match Pin::new(&mut self.handle).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(result)) => Poll::Ready(result),
            Poll::Ready(Err(join_err)) => Poll::Ready(Err(io::Error::other(join_err))),
        }
    }
}

struct ReaderState {
    pool: Arc<dyn NixlRecvPool>,
    base: ReadStreamRequest,
    next: usize,
    end: usize,
    chunk: usize,
    depth: usize,
    timeout: Duration,
    inflight: FuturesOrdered<SpawnedChunk>,
    current: Bytes,
    done: bool,
}

impl ReaderState {
    fn refill(&mut self) {
        while !self.done && self.inflight.len() < self.depth && self.next < self.end {
            // Always try `try_reserve()` synchronously first so concurrent EC
            // shard opens decrement outbound permits before deciding headroom.
            // Only the leading chunk (`inflight.is_empty()`) falls back to
            // blocking `pool.reserve()` inside `fetch_chunk`; deeper prefetch
            // slots break without queueing ahead of another shard's stripe.
            let pre_reserved = self.pool.try_reserve();
            if pre_reserved.is_none() && !self.inflight.is_empty() {
                break;
            }
            let tight = match &pre_reserved {
                Some(buf) => !buf.has_zero_copy_headroom(),
                None => self.pool.low_headroom(),
            };
            let step = if tight {
                self.chunk.min(TIGHT_POOL_READ_CHUNK_BYTES)
            } else {
                self.chunk
            };
            let len = step.min(self.end - self.next);
            let mut request = self.base.clone();
            request.offset = self.next;
            request.length = len;
            self.next += len;
            let pool = Arc::clone(&self.pool);
            let timeout = self.timeout;
            let cancel = CancellationToken::new();
            let task_cancel = cancel.clone();
            self.inflight.push_back(SpawnedChunk {
                handle: tokio::spawn(fetch_chunk(pool, pre_reserved, request, timeout, task_cancel)),
                cancel,
            });
        }
    }

    fn poll_chunk(&mut self, cx: &mut Context<'_>, max: usize) -> Poll<io::Result<Option<Bytes>>> {
        loop {
            if !self.current.is_empty() {
                let take = self.current.len().min(max.max(1));
                return Poll::Ready(Ok(Some(self.current.split_to(take))));
            }
            if self.done {
                return Poll::Ready(Ok(None));
            }
            self.refill();
            match Pin::new(&mut self.inflight).poll_next(cx) {
                Poll::Ready(Some(Ok((asked, bytes)))) => {
                    if bytes.len() < asked {
                        // End of file: later chunks hold nothing; their buffers
                        // are held back as they are dropped.
                        self.done = true;
                        self.inflight = FuturesOrdered::new();
                    }
                    if bytes.is_empty() {
                        self.done = true;
                        return Poll::Ready(Ok(None));
                    }
                    self.current = bytes;
                }
                Poll::Ready(Some(Err(error))) => {
                    self.done = true;
                    self.inflight = FuturesOrdered::new();
                    return Poll::Ready(Err(error));
                }
                Poll::Ready(None) => {
                    self.done = true;
                    return Poll::Ready(Ok(None));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

/// A remote shard stream read over NIXL in pipelined chunks.
pub struct NixlChunkReader {
    // The mutex only makes the reader `Sync`; every access goes through `&mut self`.
    state: std::sync::Mutex<ReaderState>,
}

impl NixlChunkReader {
    fn new(pool: Arc<dyn NixlRecvPool>, request: ReadStreamRequest, depth: usize) -> Self {
        let chunk = pool.chunk_bytes().max(1);
        let timeout = request.stall_timeout.unwrap_or(DEFAULT_CHUNK_TIMEOUT);
        Self {
            state: std::sync::Mutex::new(ReaderState {
                next: request.offset,
                end: request.offset.saturating_add(request.length),
                pool,
                base: request,
                chunk,
                depth,
                timeout,
                inflight: FuturesOrdered::new(),
                current: Bytes::new(),
                done: false,
            }),
        }
    }

    fn state_mut(&mut self) -> &mut ReaderState {
        self.state.get_mut().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl ChunkReader for NixlChunkReader {
    fn poll_read_chunk(self: Pin<&mut Self>, cx: &mut Context<'_>, max: usize) -> Poll<io::Result<Option<Bytes>>> {
        self.get_mut().state_mut().poll_chunk(cx, max)
    }
}

impl AsyncRead for NixlChunkReader {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        match self.get_mut().state_mut().poll_chunk(cx, buf.remaining()) {
            Poll::Ready(Ok(Some(bytes))) => {
                buf.put_slice(&bytes);
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Ok(None)) => Poll::Ready(Ok(())),
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Writers park partial segments here between stripes. A blocked reservation
/// can dispatch a sibling's segment without waiting for the next EC stripe.
struct WritePool {
    registered: Arc<dyn NixlRecvPool>,
    pending: parking_lot::Mutex<PendingWrites>,
}

#[derive(Default)]
struct PendingWrites {
    slots: slab::Slab<Parked>,
    waiters: usize,
}

type Transfer = tokio_util::task::AbortOnDropHandle<io::Result<bool>>;
type Chunk = Box<dyn NixlRecvBuffer>;
type Chunks = smallvec::SmallVec<(Chunk, usize), WRITE_SEGMENT_BUFFERS>;

enum Parked {
    Buffered(Segment),
    Sending(Transfer),
}

struct Segment {
    request: Arc<WriteStreamRequest>,
    start: u64,
    chunks: Chunks,
}

impl Segment {
    fn file_size(&self) -> Option<usize> {
        if self.request.append || self.start != 0 {
            return None;
        }
        usize::try_from(self.request.size).ok().filter(|size| *size > 0)
    }

    fn dispatch(self, pool: &Arc<dyn NixlRecvPool>) -> Transfer {
        Transfer::new(tokio::spawn(send_segment(Arc::clone(pool), self, false)))
    }
}

impl WritePool {
    fn new(registered: Arc<dyn NixlRecvPool>) -> Arc<Self> {
        Arc::new(Self {
            registered,
            pending: parking_lot::Mutex::new(PendingWrites::default()),
        })
    }

    fn park(&self, segment: Segment) -> usize {
        let mut pending = self.pending.lock();
        // Covers a waiter arriving while a writer has its segment checked out.
        let slot = if pending.waiters == 0 {
            Parked::Buffered(segment)
        } else {
            Parked::Sending(segment.dispatch(&self.registered))
        };
        pending.slots.insert(slot)
    }

    fn take(&self, key: usize) -> Parked {
        self.pending.lock().slots.remove(key)
    }

    /// Reserve the whole declared file before sharing a chunk. Neither writer
    /// can ever grow into the other's range, even across stripe boundaries.
    fn share_chunk(&self, segment: &Segment) -> Option<Chunk> {
        let needed = segment.file_size()?;
        if needed >= self.registered.chunk_bytes() {
            return None;
        }
        let mut pending = self.pending.lock();
        if pending.waiters > 0 {
            return None;
        }
        for (_, slot) in pending.slots.iter_mut().rev() {
            let Parked::Buffered(other) = slot else { continue };
            let Some(prefix) = other.file_size() else { continue };
            let [(buffer, used)] = other.chunks.as_mut_slice() else { continue };
            if *used <= prefix
                && buffer.spare_mut().len().saturating_sub(prefix) >= needed
                && let Some(tail) = buffer.split_off(prefix)
            {
                return Some(tail);
            }
        }
        None
    }

    fn wait_for_chunk(self: &Arc<Self>) -> WaitingWriter {
        let mut pending = self.pending.lock();
        pending.waiters += 1;
        if pending.waiters > 1 {
            return WaitingWriter(Arc::clone(self));
        }
        // A permit may be shared by several windows. Drain every parked
        // window so that a waiter can acquire a complete physical chunk.
        for (_, slot) in &mut pending.slots {
            if let Parked::Buffered(segment) = slot {
                let to_send = Segment {
                    request: Arc::clone(&segment.request),
                    start: segment.start,
                    chunks: std::mem::take(&mut segment.chunks),
                };
                *slot = Parked::Sending(to_send.dispatch(&self.registered));
            }
        }
        WaitingWriter(Arc::clone(self))
    }
}

struct WaitingWriter(Arc<WritePool>);

impl Drop for WaitingWriter {
    fn drop(&mut self) {
        self.0.pending.lock().waiters -= 1;
    }
}

/// Returns whether the acknowledged segment closes this file, including
/// when a sibling initiated the transfer before shutdown.
async fn send_segment(pool: Arc<dyn NixlRecvPool>, segment: Segment, shutdown: bool) -> io::Result<bool> {
    let Segment { request, start, chunks } = segment;
    let mut descriptor = String::new();
    let mut total = 0usize;
    for (buffer, len) in &chunks {
        if !descriptor.is_empty() {
            descriptor.push(',');
        }
        descriptor.push_str(&buffer.descriptor_for(*len));
        total += len;
    }
    let end = start
        .checked_add(total as u64)
        .ok_or_else(|| io::Error::other("nixl internode write offset overflow"))?;
    let expected = if request.append {
        None
    } else {
        u64::try_from(request.size).ok()
    };
    if expected.is_some_and(|size| end > size) {
        return Err(io::Error::other("nixl internode write length does not match declared size"));
    }
    let last = shutdown || expected == Some(end);
    let append = request.append || start > 0;
    let offset = (!request.append).then_some(start);
    let mut url = format!(
        "{}{WRITE_FILE_NIXL_PATH}?disk={}&volume={}&path={}&append={append}&size={}&last={last}&{NIXL_NONCE_QUERY}={}&{NIXL_AGENT_QUERY}={}&{NIXL_BUFFERS_QUERY}={}&{NIXL_METADATA_SHA256_QUERY}={}",
        request.endpoint,
        urlencoding::encode(&request.disk),
        urlencoding::encode(&request.volume),
        urlencoding::encode(&request.path),
        request.size,
        Uuid::new_v4(),
        urlencoding::encode(pool.agent_name()),
        urlencoding::encode(&descriptor),
        pool.metadata_sha256_hex()
    );
    if let Some(offset) = offset {
        url.push_str(&format!("&{NIXL_OFFSET_QUERY}={offset}"));
    }
    let mut headers = json_headers();
    headers.insert(
        NIXL_METADATA_HEADER,
        HeaderValue::from_str(pool.metadata_base64())
            .map_err(|_| io::Error::other("nixl agent metadata is not a header value"))?,
    );
    build_auth_headers(&url, &Method::PUT, &mut headers)?;
    // Only published descriptors require the abandoned-transfer hold.
    let lent = chunks
        .into_iter()
        .map(|(buffer, _)| LentBuffer { buffer: Some(buffer) })
        .collect::<smallvec::SmallVec<_, WRITE_SEGMENT_BUFFERS>>();
    let request_started = rustfs_io_metrics::put_stage_timer();
    let (status, response_headers, body) =
        rustfs_rio::internode_http_request(&url, Method::PUT, headers, Some(DEFAULT_CHUNK_TIMEOUT)).await?;
    rustfs_io_metrics::record_put_object_stage_duration_from("nixl_write_segment_request", request_started);
    if !status.is_success() {
        debug!(
            component = LOG_COMPONENT_INTERNODE,
            subsystem = LOG_SUBSYSTEM_NIXL,
            result = "failed",
            status = status.as_u16(),
            body_len = body.len(),
            "nixl internode write refused by peer"
        );
        return Err(io::Error::other("nixl internode write refused by peer"));
    }
    let written = response_headers
        .get(NIXL_BYTES_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<usize>().ok());
    if written != Some(total) {
        debug!(
            component = LOG_COMPONENT_INTERNODE,
            subsystem = LOG_SUBSYSTEM_NIXL,
            result = "failed",
            written = ?written,
            total,
            "nixl internode write stored a different byte count"
        );
        return Err(io::Error::other("nixl internode write stored a different byte count"));
    }
    for buffer in lent {
        buffer.release();
    }
    Ok(last)
}

enum WritePhase {
    Open,
    Parked(usize),
    Reserving {
        reservation: BoxFuture<'static, io::Result<Chunk>>,
        _waiting: WaitingWriter,
    },
    Sending(BoxFuture<'static, io::Result<bool>>),
    Closed,
    Failed,
}

struct WriterState {
    pool: Arc<WritePool>,
    base: Arc<WriteStreamRequest>,
    accepted: u64,
    phase: WritePhase,
}

impl Drop for WriterState {
    fn drop(&mut self) {
        if let WritePhase::Parked(key) = self.phase {
            drop(self.pool.take(key));
        }
    }
}

impl WriterState {
    fn poll_segment(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<Segment>>> {
        loop {
            match &mut self.phase {
                WritePhase::Open => {
                    return Poll::Ready(Ok(Some(Segment {
                        request: Arc::clone(&self.base),
                        start: self.accepted,
                        chunks: Chunks::new(),
                    })));
                }
                WritePhase::Closed => return Poll::Ready(Ok(None)),
                WritePhase::Failed => return Poll::Ready(Err(io::Error::other("nixl internode writer failed"))),
                WritePhase::Parked(key) => match self.pool.take(*key) {
                    Parked::Buffered(segment) => {
                        self.phase = WritePhase::Open;
                        return Poll::Ready(Ok(Some(segment)));
                    }
                    Parked::Sending(task) => {
                        self.phase = WritePhase::Sending(Box::pin(async move { task.await.map_err(io::Error::other)? }));
                    }
                },
                WritePhase::Sending(transfer) => {
                    let result = futures::ready!(transfer.as_mut().poll(cx));
                    self.phase = WritePhase::Failed;
                    self.phase = if result? { WritePhase::Closed } else { WritePhase::Open };
                }
                WritePhase::Reserving { reservation, .. } => {
                    let result = futures::ready!(reservation.as_mut().poll(cx));
                    self.phase = WritePhase::Failed;
                    let buffer = result?;
                    self.phase = WritePhase::Open;
                    return Poll::Ready(Ok(Some(Segment {
                        request: Arc::clone(&self.base),
                        start: self.accepted,
                        chunks: smallvec::SmallVec::from([(buffer, 0)]),
                    })));
                }
            }
        }
    }

    fn start_segment(&mut self, segment: Segment, shutdown: bool) {
        self.phase = WritePhase::Sending(Box::pin(send_segment(Arc::clone(&self.pool.registered), segment, shutdown)));
    }

    fn poll_drain(&mut self, cx: &mut Context<'_>, shutdown: bool) -> Poll<io::Result<()>> {
        if matches!(self.phase, WritePhase::Reserving { .. }) {
            // A cancelled write consumed no input while waiting for a chunk.
            self.phase = WritePhase::Open;
        }
        let Some(segment) = futures::ready!(self.poll_segment(cx))? else {
            return Poll::Ready(Ok(()));
        };
        let expected = if self.base.append {
            None
        } else {
            u64::try_from(self.base.size).ok()
        };
        if let Some(expected) = expected
            && (self.accepted > expected || (shutdown && self.accepted != expected))
        {
            debug!(
                component = LOG_COMPONENT_INTERNODE,
                subsystem = LOG_SUBSYSTEM_NIXL,
                result = "failed",
                total_bytes = self.accepted,
                expected,
                "nixl internode write length does not match declared size"
            );
            self.phase = WritePhase::Failed;
            return Poll::Ready(Err(io::Error::other("nixl internode write length does not match declared size")));
        }
        if segment.chunks.is_empty() && (!shutdown || self.accepted > 0) {
            if shutdown {
                self.phase = WritePhase::Closed;
            }
            return Poll::Ready(Ok(()));
        }
        self.start_segment(segment, shutdown);
        self.poll_segment(cx).map_ok(|_| ())
    }

    fn poll_write(&mut self, cx: &mut Context<'_>, data: &[io::IoSlice<'_>]) -> Poll<io::Result<usize>> {
        if data.iter().all(|slice| slice.is_empty()) {
            return Poll::Ready(Ok(0));
        }
        loop {
            let Some(mut segment) = futures::ready!(self.poll_segment(cx))? else {
                return Poll::Ready(Err(io::Error::other("nixl internode writer is shut down")));
            };
            if segment.chunks.is_empty()
                && let Some(buffer) = self.pool.share_chunk(&segment)
            {
                segment.chunks.push((buffer, 0));
            }
            if segment
                .chunks
                .last()
                .is_none_or(|(_, len)| *len == self.pool.registered.chunk_bytes())
            {
                if segment.chunks.len() == WRITE_SEGMENT_BUFFERS {
                    self.start_segment(segment, false);
                    continue;
                }
                let mut reservation = self.pool.registered.reserve();
                match reservation.as_mut().poll(cx) {
                    Poll::Ready(Ok(buffer)) => segment.chunks.push((buffer, 0)),
                    Poll::Ready(Err(error)) => {
                        self.phase = WritePhase::Failed;
                        return Poll::Ready(Err(error));
                    }
                    Poll::Pending if !segment.chunks.is_empty() => {
                        drop(reservation);
                        self.start_segment(segment, false);
                        continue;
                    }
                    Poll::Pending => {
                        self.phase = WritePhase::Reserving {
                            reservation,
                            _waiting: self.pool.wait_for_chunk(),
                        };
                        return Poll::Pending;
                    }
                }
            }
            let Some((buffer, len)) = segment.chunks.last_mut() else {
                self.phase = WritePhase::Failed;
                return Poll::Ready(Err(io::Error::other("missing NIXL write buffer")));
            };
            let bytes = buffer.spare_mut();
            if bytes.len() > self.pool.registered.chunk_bytes() || *len >= bytes.len() {
                self.phase = WritePhase::Failed;
                return Poll::Ready(Err(io::Error::other("invalid NIXL write buffer capacity")));
            }
            let before = *len;
            for slice in data {
                let n = slice.len().min(bytes.len() - *len);
                bytes[*len..*len + n].copy_from_slice(&slice[..n]);
                *len += n;
                if *len == bytes.len() {
                    break;
                }
            }
            let written = *len - before;
            let Some(end) = self.accepted.checked_add(written as u64) else {
                self.phase = WritePhase::Failed;
                return Poll::Ready(Err(io::Error::other("nixl internode write offset overflow")));
            };
            self.accepted = end;
            self.phase = WritePhase::Parked(self.pool.park(segment));
            return Poll::Ready(Ok(written));
        }
    }
}

/// A shard writer stages directly into registered chunks. The pool can
/// dispatch its segment while EC waits for other writers in the stripe.
pub struct NixlFileWriter {
    // The mutex only makes the writer `Sync`; every access goes through `&mut self`.
    state: std::sync::Mutex<WriterState>,
}

impl NixlFileWriter {
    fn new(pool: Arc<WritePool>, request: WriteStreamRequest) -> Self {
        Self {
            state: std::sync::Mutex::new(WriterState {
                pool,
                base: Arc::new(request),
                accepted: 0,
                phase: WritePhase::Open,
            }),
        }
    }

    fn state_mut(&mut self) -> &mut WriterState {
        self.state.get_mut().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl tokio::io::AsyncWrite for NixlFileWriter {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        self.get_mut().state_mut().poll_write(cx, &[io::IoSlice::new(data)])
    }

    fn poll_write_vectored(self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[io::IoSlice<'_>]) -> Poll<io::Result<usize>> {
        self.get_mut().state_mut().poll_write(cx, data)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().state_mut().poll_drain(cx, false)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().state_mut().poll_drain(cx, true)
    }
}

#[cfg(test)]
pub(crate) mod read_test_support;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn strict_nixl_rejects_unbounded_reads() {
        let request = ReadStreamRequest {
            endpoint: String::new(),
            disk: String::new(),
            volume: String::new(),
            path: String::new(),
            offset: 0,
            length: 0,
            stall_timeout: None,
        };
        let transport = NixlInternodeDataTransport::from_env();
        let error = transport
            .open_read_chunks_fresh(request)
            .await
            .err()
            .expect("unbounded shard read must fail");
        assert!(error.to_string().contains("NIXL shard reads require a bounded range"));
        assert!(!transport.capabilities().fallback_supported);
    }

    struct CountingBuffer {
        released: Arc<AtomicUsize>,
    }

    impl NixlRecvBuffer for CountingBuffer {
        fn descriptor(&self) -> String {
            "dram:0:0x1000:16".to_owned()
        }

        fn descriptor_for(&self, len: usize) -> String {
            format!("dram:0:0x1000:{len}")
        }

        fn spare_mut(&mut self) -> &mut [u8] {
            &mut []
        }

        fn into_bytes(self: Box<Self>, len: usize) -> io::Result<Bytes> {
            Ok(Bytes::from(vec![7u8; len]))
        }
    }

    impl Drop for CountingBuffer {
        fn drop(&mut self) {
            self.released.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A buffer backed by a plain vector, for the writer's staging logic.
    struct VecBuffer(Vec<u8>);

    impl NixlRecvBuffer for VecBuffer {
        fn descriptor(&self) -> String {
            self.descriptor_for(self.0.len())
        }

        fn descriptor_for(&self, len: usize) -> String {
            format!("dram:0:0x2000:{len}")
        }

        fn spare_mut(&mut self) -> &mut [u8] {
            &mut self.0
        }

        fn into_bytes(self: Box<Self>, len: usize) -> io::Result<Bytes> {
            Ok(Bytes::copy_from_slice(&self.0[..len]))
        }
    }

    pub(super) struct VecPool;

    impl NixlRecvPool for VecPool {
        fn agent_name(&self) -> &str {
            "test-agent"
        }

        fn metadata_base64(&self) -> &str {
            ""
        }

        fn metadata_sha256_hex(&self) -> &str {
            ""
        }

        fn chunk_bytes(&self) -> usize {
            8
        }

        fn reserve(&self) -> BoxFuture<'static, io::Result<Box<dyn NixlRecvBuffer>>> {
            Box::pin(async { Ok(Box::new(VecBuffer(vec![0; 8])) as Box<dyn NixlRecvBuffer>) })
        }
    }

    fn write_request(endpoint: String, size: i64) -> WriteStreamRequest {
        WriteStreamRequest {
            endpoint,
            disk: "disk".to_owned(),
            volume: "volume".to_owned(),
            path: "path".to_owned(),
            append: false,
            size,
        }
    }

    #[tokio::test]
    async fn vectored_stripes_fill_registered_chunks_in_order() {
        use tokio::io::AsyncWriteExt;

        let pool = LimitedPool::new(4, 8);
        let shared = WritePool::new(pool.clone());
        let request = write_request("http://127.0.0.1:1".to_owned(), 20);
        let mut writer = NixlFileWriter::new(shared.clone(), request);
        assert!(tokio::io::AsyncWrite::is_write_vectored(&writer));
        let data: Vec<u8> = (0u8..20).collect();
        for stripe in data.chunks(4) {
            let slices = [io::IoSlice::new(&stripe[..1]), io::IoSlice::new(&stripe[1..])];
            assert_eq!(writer.write_vectored(&slices).await.expect("stage stripe"), 4);
        }
        assert_eq!(pool.permits.available_permits(), 1);
        {
            let mut pending = shared.pending.lock();
            let Parked::Buffered(segment) = &mut pending.slots[0] else {
                panic!("expected a single buffered segment");
            };
            assert_eq!(segment.chunks.len(), 3);
            for ((buffer, len), expected) in segment.chunks.iter_mut().zip(data.chunks(8)) {
                assert_eq!(&buffer.spare_mut()[..*len], expected);
            }
        }
        drop(writer);
        assert_eq!(pool.permits.available_permits(), 4, "unpublished chunks return immediately");
    }

    struct LimitedBuffer {
        bytes: bytes::BytesMut,
        _permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    }

    impl NixlRecvBuffer for LimitedBuffer {
        fn descriptor(&self) -> String {
            self.descriptor_for(self.bytes.len())
        }

        fn descriptor_for(&self, len: usize) -> String {
            format!("dram:0:{:#x}:{len}", self.bytes.as_ptr() as usize)
        }

        fn split_off(&mut self, at: usize) -> Option<Box<dyn NixlRecvBuffer>> {
            Some(Box::new(Self {
                bytes: self.bytes.split_off(at),
                _permit: Arc::clone(&self._permit),
            }))
        }

        fn spare_mut(&mut self) -> &mut [u8] {
            &mut self.bytes
        }

        fn into_bytes(self: Box<Self>, len: usize) -> io::Result<Bytes> {
            Ok(self.bytes.freeze().slice(..len))
        }
    }

    struct LimitedPool {
        permits: Arc<tokio::sync::Semaphore>,
        chunk_bytes: usize,
    }

    impl LimitedPool {
        fn new(chunks: usize, chunk_bytes: usize) -> Arc<Self> {
            Arc::new(Self {
                permits: Arc::new(tokio::sync::Semaphore::new(chunks)),
                chunk_bytes,
            })
        }
    }

    impl NixlRecvPool for LimitedPool {
        fn agent_name(&self) -> &str {
            "test-agent"
        }

        fn metadata_base64(&self) -> &str {
            ""
        }

        fn metadata_sha256_hex(&self) -> &str {
            ""
        }

        fn chunk_bytes(&self) -> usize {
            self.chunk_bytes
        }

        fn reserve(&self) -> BoxFuture<'static, io::Result<Box<dyn NixlRecvBuffer>>> {
            let permits = Arc::clone(&self.permits);
            let chunk_bytes = self.chunk_bytes;
            Box::pin(async move {
                let permit = permits.acquire_owned().await.map_err(io::Error::other)?;
                Ok(Box::new(LimitedBuffer {
                    bytes: bytes::BytesMut::zeroed(chunk_bytes),
                    _permit: Arc::new(permit),
                }) as Box<dyn NixlRecvBuffer>)
            })
        }
    }

    #[tokio::test]
    async fn writers_share_disjoint_ranges_and_release_the_chunk_together() {
        use tokio::io::AsyncWriteExt;

        let pool = LimitedPool::new(1, 8);
        let shared = WritePool::new(pool.clone());
        let request = write_request("http://127.0.0.1:1".to_owned(), 4);
        let mut first = NixlFileWriter::new(shared.clone(), request.clone());
        let mut second = NixlFileWriter::new(shared.clone(), request);
        first.write_all(b"ab").await.expect("first prefix");
        second.write_all(b"1234").await.expect("second file");
        first.write_all(b"cd").await.expect("first suffix");
        {
            let mut pending = shared.pending.lock();
            let mut ranges = pending.slots.iter_mut().map(|(_, slot)| {
                let Parked::Buffered(segment) = slot else {
                    panic!("both files fit in one chunk");
                };
                let (buffer, len) = &mut segment.chunks[0];
                let bytes = buffer.spare_mut();
                (bytes.as_ptr() as usize, &bytes[..*len])
            });
            let (start, left) = ranges.next().expect("left range");
            let (next, right) = ranges.next().expect("right range");
            assert_eq!(left, b"abcd");
            assert_eq!(right, b"1234");
            assert_eq!(next, start + left.len());
        }
        drop(second);
        assert_eq!(pool.permits.available_permits(), 0);
        drop(first);
        assert_eq!(pool.permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn cancelling_a_shared_window_holds_the_chunk_after_its_sibling_succeeds() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::time::{Instant, timeout};

        let response = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\nx-rustfs-nixl-bytes: 4\r\n\r\n";
        let (endpoint, peer) = read_test_support::read_peer(response.to_vec()).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind silent peer");
        let address = listener.local_addr().expect("silent peer address");
        let pool = LimitedPool::new(1, 8);
        let shared = WritePool::new(pool.clone());
        let mut acknowledged = NixlFileWriter::new(shared.clone(), write_request(endpoint.grid_host(), 4));
        let mut cancelled = NixlFileWriter::new(shared.clone(), write_request(format!("http://{address}"), 4));
        let mut waiter = NixlFileWriter::new(shared, write_request(endpoint.grid_host(), 8));
        let mut write = std::pin::pin!(waiter.write(b"12345678"));
        let socket = timeout(Duration::from_secs(5), async {
            acknowledged.write_all(b"abcd").await.expect("stage first window");
            cancelled.write_all(b"efgh").await.expect("stage second window");
            // Waiting for a whole chunk dispatches both windows through the pool.
            assert!(futures::poll!(&mut write).is_pending());
            let (mut socket, _) = listener.accept().await.expect("accept second window");
            let mut lines = BufReader::new(&mut socket).lines();
            let request = lines.next_line().await.expect("read request").expect("request line");
            assert!(request.contains(NIXL_BUFFERS_QUERY));
            acknowledged.shutdown().await.expect("first window acknowledged");
            peer.await.expect("first peer received the request");
            socket
        })
        .await
        .expect("both windows must reach their peers");
        assert!(futures::poll!(&mut write).is_pending(), "the second window still owns the chunk");

        // Keep the peer connected without replying. Only dropping the writer cancels the request.
        tokio::time::pause();
        let cancelled_at = Instant::now();
        drop(cancelled);
        let deadline = ABANDONED_BUFFER_HOLD + Duration::from_secs(1);
        let written = timeout(deadline, write)
            .await
            .expect("waiting writer did not recover the chunk after the hold")
            .expect("reuse the whole chunk");
        let elapsed = cancelled_at.elapsed();
        assert!((ABANDONED_BUFFER_HOLD..deadline).contains(&elapsed), "waiter resumed after {elapsed:?}");
        assert_eq!(written, 8);
        assert_eq!(pool.permits.available_permits(), 0);
        drop(waiter);
        assert_eq!(pool.permits.available_permits(), 1);
        drop(socket);
    }

    #[tokio::test]
    async fn cancelling_a_transfer_waiting_for_capacity_does_not_leak_a_permit() {
        use futures::FutureExt;
        use tokio::io::AsyncWriteExt;

        let pool = LimitedPool::new(1, 8);
        let held = pool.reserve().await.expect("occupy the pool");
        let request = write_request("http://127.0.0.1:1".to_owned(), 8);
        let shared = WritePool::new(pool.clone());
        let mut writer = NixlFileWriter::new(shared.clone(), request);
        assert!(writer.write(b"12345678").now_or_never().is_none());
        assert_eq!(shared.pending.lock().waiters, 1);
        drop(writer);
        assert_eq!(shared.pending.lock().waiters, 0);
        drop(held);
        assert_eq!(pool.permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn empty_shard_is_created_even_when_no_chunk_is_available() {
        use tokio::io::AsyncWriteExt;

        let response = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\nx-rustfs-nixl-bytes: 0\r\n\r\n";
        let (endpoint, peer) = read_test_support::read_peer(response.to_vec()).await;
        let mut writer = NixlFileWriter::new(WritePool::new(LimitedPool::new(0, 8)), write_request(endpoint.grid_host(), 0));
        tokio::time::timeout(Duration::from_secs(5), writer.shutdown())
            .await
            .expect("empty write stalled")
            .expect("create shard");
        writer.shutdown().await.expect("shutdown is idempotent");
        let url = peer.await.expect("empty shard request");
        assert!(
            url.query_pairs()
                .any(|(key, value)| key == NIXL_BUFFERS_QUERY && value.is_empty())
        );
        assert!(url.query_pairs().any(|(key, value)| key == "last" && value == "true"));
    }

    #[tokio::test]
    async fn flushed_append_uses_no_absolute_offset_or_extra_empty_segment() {
        use tokio::io::AsyncWriteExt;

        let response = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\nx-rustfs-nixl-bytes: 4\r\n\r\n";
        let (endpoint, peer) = read_test_support::read_peer(response.to_vec()).await;
        let pool = LimitedPool::new(1, 8);
        let mut request = write_request(endpoint.grid_host(), 0);
        request.append = true;
        let mut writer = NixlFileWriter::new(WritePool::new(pool.clone()), request);
        writer.write_all(b"data").await.expect("stage append");
        writer.flush().await.expect("flush append");
        let url = peer.await.expect("peer received append");
        assert!(url.query_pairs().any(|(key, value)| key == "append" && value == "true"));
        assert!(!url.query_pairs().any(|(key, _)| key == NIXL_OFFSET_QUERY));
        assert_eq!(pool.permits.available_permits(), 1);
        writer.shutdown().await.expect("finish flushed append");
    }

    #[tokio::test]
    async fn incorrect_acknowledgement_fails_the_writer_and_quarantines_the_chunk() {
        use tokio::io::AsyncWriteExt;

        let response = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\nx-rustfs-nixl-bytes: 3\r\n\r\n";
        let (endpoint, peer) = read_test_support::read_peer(response.to_vec()).await;
        let pool = LimitedPool::new(1, 4);
        let shared = WritePool::new(pool.clone());
        let mut writer = NixlFileWriter::new(shared.clone(), write_request(endpoint.grid_host(), 4));
        writer.write_all(b"abcd").await.expect("stage bytes");
        // A sibling dispatches the first writer's bytes and is then cancelled.
        let mut sibling = NixlFileWriter::new(shared, write_request(endpoint.grid_host(), 1));
        assert!(futures::FutureExt::now_or_never(sibling.write(b"x")).is_none());
        drop(sibling);
        let error = writer.shutdown().await.expect_err("short acknowledgement");
        assert!(error.to_string().contains("different byte count"));
        peer.await.expect("peer received the request");
        assert!(matches!(writer.state_mut().phase, WritePhase::Failed));
        assert!(writer.shutdown().await.is_err());
        assert!(writer.write_all(b"more").await.is_err());
        assert_eq!(pool.permits.available_permits(), 0);
    }

    /// Check per-shard ordering and acknowledge only the advertised lengths.
    async fn serve_shards(listener: tokio::net::TcpListener, count: usize, size: usize, max_segment: usize) -> usize {
        use std::collections::HashMap;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut offsets = HashMap::new();
        let mut completed = 0;
        let mut requests = 0;
        while completed < count {
            let (mut socket, _) = listener.accept().await.expect("segment connection");
            let mut request = Vec::new();
            while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                let mut bytes = [0; 1024];
                let n = socket.read(&mut bytes).await.expect("segment request");
                assert!(n > 0 && request.len() < 16384, "bounded request headers");
                request.extend_from_slice(&bytes[..n]);
            }
            let request = std::str::from_utf8(&request).expect("request text");
            let target = request.split_whitespace().nth(1).expect("request target");
            let url = url::Url::parse(&format!("http://localhost{target}")).expect("segment URL");
            let query = url.query_pairs().collect::<HashMap<_, _>>();
            let key = (query["path"].to_string(), query["disk"].to_string());
            let received = offsets.entry(key).or_insert(0);
            assert_eq!(query[NIXL_OFFSET_QUERY], received.to_string());
            assert_eq!(query["append"], (*received > 0).to_string());
            let bytes: usize = query[NIXL_BUFFERS_QUERY]
                .split(',')
                .map(|descriptor| {
                    descriptor
                        .rsplit(':')
                        .next()
                        .expect("buffer length")
                        .parse::<usize>()
                        .expect("numeric length")
                })
                .sum();
            assert!((1..=max_segment).contains(&bytes));
            *received += bytes;
            assert!(*received <= size);
            assert_eq!(query["last"], (*received == size).to_string());
            completed += usize::from(*received == size);
            requests += 1;
            let response =
                format!("HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\nx-rustfs-nixl-bytes: {bytes}\r\n\r\n");
            socket.write_all(response.as_bytes()).await.expect("segment acknowledgement");
        }
        assert_eq!(offsets.len(), count);
        requests
    }

    #[tokio::test]
    async fn concurrent_multipart_stripes_make_progress_with_three_registered_chunks() {
        let requests = write_multipart_stripes(3, 1024 * 1024).await;
        assert!(requests > 24, "the test must exhaust the pool");
        assert!(requests <= 24 * 5, "checksums must travel with their payloads");
    }

    #[tokio::test]
    async fn three_standard_chunks_coalesce_five_stripes_into_one_request_per_shard() {
        assert_eq!(write_multipart_stripes(3, 16 * 1024 * 1024).await, 24);
    }

    async fn write_multipart_stripes(chunks: usize, chunk_bytes: usize) -> usize {
        use crate::erasure::coding::encode::{MultiWriter, ShardWritePolicy};
        use crate::erasure::coding::{BitrotWriterWrapper, CustomWriter, calc_shard_size};
        use rustfs_utils::HashAlgorithm;

        crate::runtime::sources::ensure_test_rpc_secret();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("segment listener");
        let address = listener.local_addr().expect("segment address");
        let pool = LimitedPool::new(chunks, chunk_bytes);
        let shared = WritePool::new(pool.clone());
        let shard_size = calc_shard_size(1024 * 1024, 12);
        let frame_size = shard_size + HashAlgorithm::HighwayHash256S.size();
        let shard_file_size = 5 * frame_size;
        let mut parts = Vec::new();
        for part in 0..2 {
            let mut writers = Vec::new();
            for disk in 0..16 {
                let inner = if disk < 4 {
                    CustomWriter::new_tokio_writer(tokio::io::sink())
                } else {
                    let request = WriteStreamRequest {
                        endpoint: format!("http://{address}"),
                        disk: disk.to_string(),
                        volume: "volume".to_owned(),
                        path: format!("part.{part}"),
                        append: false,
                        size: i64::try_from(shard_file_size).expect("shard file size fits"),
                    };
                    CustomWriter::new_tokio_writer(NixlFileWriter::new(shared.clone(), request))
                };
                writers.push(Some(BitrotWriterWrapper::new(inner, shard_size, HashAlgorithm::HighwayHash256S)));
            }
            parts.push(writers);
        }
        let data = Bytes::from(vec![7; shard_size]);
        let client = async {
            let mut encoders = parts
                .iter_mut()
                .map(|writers| MultiWriter::new(writers, ShardWritePolicy::multipart(12)))
                .collect::<Vec<_>>();
            for _ in 0..5 {
                futures::future::try_join_all(encoders.iter_mut().map(|encoder| encoder.write(vec![data.clone(); 16])))
                    .await
                    .expect("each multipart stripe must finish before the next stripe starts");
            }
            futures::future::try_join_all(encoders.iter_mut().map(MultiWriter::shutdown))
                .await
                .expect("both parts must reach quorum");
        };
        let server = serve_shards(listener, 24, shard_file_size, shard_file_size);
        let ((), requests) = tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(client, server) })
            .await
            .expect("multipart writers stalled waiting for registered chunks");
        assert!(parts.iter().flatten().all(Option::is_some), "all disks must finish");
        assert_eq!(pool.permits.available_permits(), chunks);
        assert!(shared.pending.lock().slots.is_empty());
        requests
    }

    #[tokio::test]
    async fn the_writer_batches_up_to_four_chunks_without_waiting_for_another_permit() {
        use tokio::io::AsyncWriteExt;

        crate::runtime::sources::ensure_test_rpc_secret();
        for chunks in 1..=5 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("segment listener");
            let address = listener.local_addr().expect("segment address");
            let pool = LimitedPool::new(chunks, 8);
            let request = write_request(format!("http://{address}"), 40);
            let mut writer = NixlFileWriter::new(WritePool::new(pool.clone()), request);
            let client = async {
                writer.write_all(&[7; 40]).await.expect("write shard");
                writer.shutdown().await.expect("finish shard");
            };
            let batch = chunks.min(4) * 8;
            let server = serve_shards(listener, 1, 40, batch);
            let ((), requests) = tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(client, server) })
                .await
                .expect("a writer must dispatch before exhausting its pool");
            assert_eq!(requests, 40_usize.div_ceil(batch));
            assert_eq!(pool.permits.available_permits(), chunks, "acknowledged buffers return to the pool");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn only_confirmed_missing_shards_release_the_buffer_on_refusal() {
        for (marker, body, confirmed) in [
            (Some("file-not-found"), &b""[..], true),
            (None, &b"file not found"[..], true),
            (Some("other"), &b"file not found"[..], false),
            (None, &b"no such route"[..], false),
        ] {
            let released = Arc::new(AtomicUsize::new(0));
            let buffer = LentBuffer {
                buffer: Some(Box::new(CountingBuffer {
                    released: released.clone(),
                })),
            };
            let mut headers = http::HeaderMap::new();
            if let Some(marker) = marker {
                headers.insert(rustfs_rio::INTERNODE_DISK_ERROR_HEADER, HeaderValue::from_static(marker));
            }
            let error = finish_read_chunk(buffer, 8, http::StatusCode::NOT_FOUND, &headers, body).expect_err("refused read");
            assert_eq!(
                matches!(
                    error
                        .get_ref()
                        .and_then(|err| err.downcast_ref::<crate::disk::error::DiskError>()),
                    Some(crate::disk::error::DiskError::FileNotFound)
                ),
                confirmed
            );
            assert_eq!(released.load(Ordering::SeqCst), usize::from(confirmed));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn abandoned_buffers_return_only_after_the_hold() {
        let released = Arc::new(AtomicUsize::new(0));
        let lent = LentBuffer {
            buffer: Some(Box::new(CountingBuffer {
                released: Arc::clone(&released),
            })),
        };
        drop(lent);
        tokio::task::yield_now().await;
        assert_eq!(released.load(Ordering::SeqCst), 0, "an abandoned buffer must not return at once");
        tokio::time::sleep(ABANDONED_BUFFER_HOLD + Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(released.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn completed_buffers_return_with_their_bytes() {
        let released = Arc::new(AtomicUsize::new(0));
        let lent = LentBuffer {
            buffer: Some(Box::new(CountingBuffer {
                released: Arc::clone(&released),
            })),
        };
        let bytes = lent.complete(5).expect("bytes");
        assert_eq!(bytes.len(), 5);
        assert_eq!(released.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn shutdown_rejects_short_or_long_declared_shard_writes() {
        use tokio::io::AsyncWriteExt;
        for (declared, written) in [(20, 12usize), (12, 20usize), (0, 4usize)] {
            let request = write_request("http://127.0.0.1:1".to_owned(), declared);
            let mut writer = NixlFileWriter::new(WritePool::new(LimitedPool::new(1, 32)), request);
            writer.write_all(&vec![3u8; written]).await.expect("stage bytes");
            let error = writer.shutdown().await.expect_err("mismatched declared size must fail");
            assert!(error.to_string().contains("does not match declared size"));
        }
    }

    struct ReadLimitedBuffer {
        bytes: [u8; 8],
        _permit: tokio::sync::OwnedSemaphorePermit,
    }

    impl NixlRecvBuffer for ReadLimitedBuffer {
        fn descriptor(&self) -> String {
            self.descriptor_for(self.bytes.len())
        }

        fn descriptor_for(&self, len: usize) -> String {
            format!("dram:0:0x3000:{len}")
        }

        fn spare_mut(&mut self) -> &mut [u8] {
            &mut self.bytes
        }

        fn into_bytes(self: Box<Self>, len: usize) -> io::Result<Bytes> {
            Ok(Bytes::copy_from_slice(&self.bytes[..len]))
        }
    }

    struct ReadLimitedPool(Arc<tokio::sync::Semaphore>);

    impl NixlRecvPool for ReadLimitedPool {
        fn agent_name(&self) -> &str {
            "test-agent"
        }

        fn metadata_base64(&self) -> &str {
            ""
        }

        fn metadata_sha256_hex(&self) -> &str {
            ""
        }

        fn chunk_bytes(&self) -> usize {
            8
        }

        fn reserve(&self) -> BoxFuture<'static, io::Result<Box<dyn NixlRecvBuffer>>> {
            let permits = Arc::clone(&self.0);
            Box::pin(async move {
                let permit = permits.acquire_owned().await.map_err(io::Error::other)?;
                Ok(Box::new(ReadLimitedBuffer {
                    bytes: [0u8; 8],
                    _permit: permit,
                }) as Box<dyn NixlRecvBuffer>)
            })
        }

        fn try_reserve(&self) -> Option<Box<dyn NixlRecvBuffer>> {
            let permit = Arc::clone(&self.0).try_acquire_owned().ok()?;
            Some(Box::new(ReadLimitedBuffer {
                bytes: [0u8; 8],
                _permit: permit,
            }))
        }

        fn low_headroom(&self) -> bool {
            self.0.available_permits() <= 4
        }
    }

    #[tokio::test]
    async fn concurrent_ec_shard_readers_complete_without_deadlock_on_tight_pool() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        crate::runtime::sources::ensure_test_rpc_secret();
        const SHARDS: usize = 12;
        const SHARD_LEN: usize = 20; // 3 chunks of 8 bytes (8 + 8 + 4) per shard

        for chunks in [1usize, 3] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("ec read listener");
            let address = listener.local_addr().expect("ec read address");
            let server = tokio::spawn(async move {
                let mut served = 0usize;
                while served < SHARDS * SHARD_LEN {
                    let (mut socket, _) = listener.accept().await.expect("read connection");
                    let mut request = Vec::new();
                    while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                        let mut bytes = [0; 1024];
                        let n = socket.read(&mut bytes).await.expect("read req");
                        assert!(n > 0 && request.len() < 16384);
                        request.extend_from_slice(&bytes[..n]);
                    }
                    let text = std::str::from_utf8(&request).expect("utf8");
                    let target = text.split_whitespace().nth(1).expect("target");
                    let url = url::Url::parse(&format!("http://{address}{target}")).expect("url");
                    let len: usize = url
                        .query_pairs()
                        .find(|(k, _)| k == "length")
                        .expect("length")
                        .1
                        .parse()
                        .expect("numeric len");
                    served += len;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\nx-rustfs-nixl-bytes: {len}\r\n\r\n"
                    );
                    socket.write_all(resp.as_bytes()).await.expect("read ack");
                }
                served
            });

            let pool = Arc::new(ReadLimitedPool(Arc::new(tokio::sync::Semaphore::new(chunks))));
            let transport = NixlInternodeDataTransport {
                tcp: TcpHttpInternodeDataTransport,
                depth: 4,
            };

            tokio::time::timeout(Duration::from_secs(5), async {
                let mut readers = futures::future::try_join_all((0..SHARDS).map(|idx| {
                    transport.open_nixl_with_pool(
                        pool.clone(),
                        ReadStreamRequest {
                            endpoint: format!("http://{address}"),
                            disk: "disk".to_owned(),
                            volume: "volume".to_owned(),
                            path: format!("shard-{idx}"),
                            offset: 0,
                            length: SHARD_LEN,
                            stall_timeout: Some(Duration::from_secs(3)),
                        },
                    )
                }))
                .await
                .expect("parallel open_nixl across 12 shards");

                let bodies = futures::future::try_join_all(readers.iter_mut().map(|r| async move {
                    let mut out = Vec::new();
                    r.read_to_end(&mut out).await?;
                    Ok::<usize, io::Error>(out.len())
                }))
                .await
                .expect("parallel shard reads");
                assert_eq!(bodies, vec![SHARD_LEN; SHARDS]);
            })
            .await
            .expect("parallel 12-shard EC readers with depth=4 must not deadlock on tight pool");

            assert_eq!(server.await.expect("read server"), SHARDS * SHARD_LEN);
            assert_eq!(pool.0.available_permits(), chunks);
        }
    }

    #[tokio::test]
    async fn dropping_hedged_readers_with_inflight_chunks_reclaims_pool_without_120s_quarantine() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        crate::runtime::sources::ensure_test_rpc_secret();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("hedge read listener");
        let address = listener.local_addr().expect("hedge read address");
        let server = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                        let mut bytes = [0; 1024];
                        let Ok(n) = socket.read(&mut bytes).await else { return };
                        if n == 0 || request.len() >= 16384 {
                            return;
                        }
                        request.extend_from_slice(&bytes[..n]);
                    }
                    let Ok(text) = std::str::from_utf8(&request) else { return };
                    let Some(target) = text.split_whitespace().nth(1) else { return };
                    let Ok(url) = url::Url::parse(&format!("http://{address}{target}")) else { return };
                    let len: usize = url
                        .query_pairs()
                        .find(|(k, _)| k == "length")
                        .and_then(|(_, v)| v.parse().ok())
                        .unwrap_or(0);
                    // Simulate a 15ms peer read+DMA so `reader` is dropped while Chunk 1 is on the wire.
                    tokio::time::sleep(Duration::from_millis(15)).await;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\nx-rustfs-nixl-bytes: {len}\r\n\r\n"
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                });
            }
        });

        let pool = Arc::new(ReadLimitedPool(Arc::new(tokio::sync::Semaphore::new(4))));
        let transport = NixlInternodeDataTransport {
            tcp: TcpHttpInternodeDataTransport,
            depth: 4,
        };

        // Drop 20 multi-chunk readers mid-flight (5x the 4-chunk pool capacity!):
        // without cooperative completion drain, all 4 permits would be locked in
        // `ABANDONED_BUFFER_HOLD` (120s) after the first 4 drops.
        for idx in 0..20 {
            let mut reader = transport
                .open_nixl_with_pool(
                    pool.clone(),
                    ReadStreamRequest {
                        endpoint: format!("http://{address}"),
                        disk: "disk".to_owned(),
                        volume: "volume".to_owned(),
                        path: format!("hedged-{idx}"),
                        offset: 0,
                        length: 24, // 3 x 8-byte chunks
                        stall_timeout: Some(Duration::from_secs(2)),
                    },
                )
                .await
                .expect("open hedged reader");
            // Consume Chunk 0 (8 bytes) and start polling Chunk 1 so `inflight` is on the wire, then drop!
            let mut first = [0u8; 8];
            reader.read_exact(&mut first).await.expect("chunk 0");
            let mut second = [0u8; 8];
            let _ = tokio::time::timeout(Duration::from_millis(2), reader.read_exact(&mut second)).await;
            drop(reader);
        }

        // Within well under 1 second (vs 120s `ABANDONED_BUFFER_HOLD`), all 4 permits must be back!
        tokio::time::timeout(Duration::from_secs(1), async {
            while pool.0.available_permits() != 4 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("dropped hedged readers must release all pool permits upon peer HTTP completion");

        server.abort();
    }

    struct HeadroomCapBuffer {
        zero_copy: bool,
        _permit: Option<tokio::sync::OwnedSemaphorePermit>,
    }

    impl NixlRecvBuffer for HeadroomCapBuffer {
        fn descriptor(&self) -> String {
            self.descriptor_for(16 * 1024 * 1024)
        }

        fn descriptor_for(&self, len: usize) -> String {
            format!("dram:0:0x4000:{len}")
        }

        fn spare_mut(&mut self) -> &mut [u8] {
            &mut []
        }

        fn has_zero_copy_headroom(&self) -> bool {
            self.zero_copy
        }

        fn into_bytes(mut self: Box<Self>, len: usize) -> io::Result<Bytes> {
            if !self.zero_copy {
                assert!(
                    len <= TIGHT_POOL_READ_CHUNK_BYTES,
                    "tight-headroom copy-out must never exceed 1 MiB, got {len}"
                );
                // Drop permit immediately to model copy-out pool return across EC barriers.
                let _ = self._permit.take();
                return Ok(Bytes::from(vec![0u8; len]));
            }
            // Model `Bytes::from_owner`: keep `_permit` pinned inside the returned `Bytes`!
            struct PinnedOwner {
                bytes: Box<[u8]>,
                _permit: Option<tokio::sync::OwnedSemaphorePermit>,
            }
            impl AsRef<[u8]> for PinnedOwner {
                fn as_ref(&self) -> &[u8] {
                    &self.bytes
                }
            }
            Ok(Bytes::from_owner(PinnedOwner {
                bytes: vec![0u8; len].into_boxed_slice(),
                _permit: self._permit.take(),
            }))
        }
    }

    struct HeadroomCapPool(Arc<tokio::sync::Semaphore>);

    impl NixlRecvPool for HeadroomCapPool {
        fn agent_name(&self) -> &str {
            "test-agent"
        }

        fn metadata_base64(&self) -> &str {
            ""
        }

        fn metadata_sha256_hex(&self) -> &str {
            ""
        }

        fn chunk_bytes(&self) -> usize {
            16 * 1024 * 1024
        }

        fn reserve(&self) -> BoxFuture<'static, io::Result<Box<dyn NixlRecvBuffer>>> {
            let permits = Arc::clone(&self.0);
            Box::pin(async move {
                let permit = Arc::clone(&permits).acquire_owned().await.map_err(io::Error::other)?;
                let zero_copy = permits.available_permits() > 4;
                Ok(Box::new(HeadroomCapBuffer {
                    zero_copy,
                    _permit: Some(permit),
                }) as Box<dyn NixlRecvBuffer>)
            })
        }

        fn try_reserve(&self) -> Option<Box<dyn NixlRecvBuffer>> {
            let permit = Arc::clone(&self.0).try_acquire_owned().ok()?;
            let zero_copy = self.0.available_permits() > 4;
            Some(Box::new(HeadroomCapBuffer {
                zero_copy,
                _permit: Some(permit),
            }))
        }

        fn low_headroom(&self) -> bool {
            self.0.available_permits() <= 4
        }
    }

    #[tokio::test]
    async fn concurrent_ec_opens_enforce_1mib_headroom_cap_without_toctou() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        crate::runtime::sources::ensure_test_rpc_secret();
        const SHARDS: usize = 12;
        const FULL_CHUNK: usize = 16 * 1024 * 1024;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("headroom listener");
        let address = listener.local_addr().expect("headroom address");
        let observed_lengths = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let server_lengths = Arc::clone(&observed_lengths);
        let server = tokio::spawn(async move {
            for _ in 0..SHARDS {
                let (mut socket, _) = listener.accept().await.expect("accept");
                let lengths = Arc::clone(&server_lengths);
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                        let mut bytes = [0; 1024];
                        let n = socket.read(&mut bytes).await.expect("read req");
                        assert!(n > 0 && request.len() < 16384);
                        request.extend_from_slice(&bytes[..n]);
                    }
                    let text = std::str::from_utf8(&request).expect("utf8");
                    let target = text.split_whitespace().nth(1).expect("target");
                    let url = url::Url::parse(&format!("http://{address}{target}")).expect("url");
                    let len: usize = url
                        .query_pairs()
                        .find(|(k, _)| k == "length")
                        .expect("length")
                        .1
                        .parse()
                        .expect("numeric len");
                    lengths.lock().push(len);
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\nx-rustfs-nixl-bytes: {len}\r\n\r\n"
                    );
                    socket.write_all(resp.as_bytes()).await.expect("ack");
                });
            }
        });

        // 6 permits with headroom=4: only the very first synchronous `try_reserve()`
        // sees 5 (> 4) remaining permits; the other 11 concurrent shard opens must
        // all step down to `TIGHT_POOL_READ_CHUNK_BYTES` (1 MiB) without TOCTOU.
        let pool = Arc::new(HeadroomCapPool(Arc::new(tokio::sync::Semaphore::new(6))));
        let transport = NixlInternodeDataTransport {
            tcp: TcpHttpInternodeDataTransport,
            depth: 4,
        };
        let readers = tokio::time::timeout(
            Duration::from_secs(5),
            futures::future::try_join_all((0..SHARDS).map(|idx| {
                transport.open_nixl_with_pool(
                    pool.clone(),
                    ReadStreamRequest {
                        endpoint: format!("http://{address}"),
                        disk: "disk".to_owned(),
                        volume: "volume".to_owned(),
                        path: format!("shard-{idx}"),
                        offset: 0,
                        length: FULL_CHUNK,
                        stall_timeout: Some(Duration::from_secs(3)),
                    },
                )
            })),
        )
        .await
        .expect("12-shard open wave must not deadlock")
        .expect("open_nixl_with_pool");

        server.await.expect("server join");
        let lengths = observed_lengths.lock().clone();
        assert_eq!(lengths.len(), SHARDS);
        let full_count = lengths.iter().filter(|&&l| l == FULL_CHUNK).count();
        let capped_count = lengths.iter().filter(|&&l| l == TIGHT_POOL_READ_CHUNK_BYTES).count();
        assert_eq!(full_count, 1, "only 1 shard had > 4 spare permits: {lengths:?}");
        assert_eq!(capped_count, SHARDS - 1, "remaining 11 shards must cap to 1 MiB: {lengths:?}");
        // Only the 1 zero-copy reader keeps its permit pinned across the open barrier; 5 remain free.
        assert_eq!(pool.0.available_permits(), 5);
        drop(readers);
        assert_eq!(pool.0.available_permits(), 6);
    }
}
