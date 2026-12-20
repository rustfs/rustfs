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
/// Cap private staging per remote shard even when registered chunks are large.
const MAX_WRITE_SEGMENT_BYTES: usize = 1024 * 1024;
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
}

/// One registered buffer, back in the pool when dropped. Reads land in it;
/// writes stage shard bytes in it for the disk's node to pull.
pub trait NixlRecvBuffer: Send + Sync + 'static {
    /// `<dram|vram>:<device>:<address>:<length>` as the serving node parses it.
    fn descriptor(&self) -> String;
    /// The same for the first `len` bytes.
    fn descriptor_for(&self, len: usize) -> String;
    /// The whole buffer, writable.
    fn spare_mut(&mut self) -> &mut [u8];
    /// The first `len` bytes as an owned, zero-copy `Bytes`.
    fn into_bytes(self: Box<Self>, len: usize) -> io::Result<Bytes>;
}

static RECV_POOL: OnceLock<Arc<dyn NixlRecvPool>> = OnceLock::new();

/// Installs this node's receive pool; only the first installation wins.
pub fn install_nixl_recv_pool(pool: Arc<dyn NixlRecvPool>) -> bool {
    RECV_POOL.set(pool).is_ok()
}

fn recv_pool() -> Option<Arc<dyn NixlRecvPool>> {
    RECV_POOL.get().cloned()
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
        let mut reader = NixlChunkReader::new(pool, request, self.depth);
        if let Some(first) = futures::future::poll_fn(|cx| reader.state_mut().poll_chunk(cx, usize::MAX)).await? {
            reader.state_mut().current = first;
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
        let pool = recv_pool().ok_or_else(|| io::Error::other("NIXL receive pool unavailable"))?;
        Ok(Box::new(NixlFileWriter::new(pool, request)))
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
async fn fetch_chunk(pool: Arc<dyn NixlRecvPool>, request: ReadStreamRequest, timeout: Duration) -> io::Result<(usize, Bytes)> {
    let buffer = LentBuffer {
        buffer: Some(pool.reserve().await?),
    };
    let descriptor = buffer.buffer.as_ref().map(|buffer| buffer.descriptor()).unwrap_or_default();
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
    let (status, response_headers, body) = rustfs_rio::internode_http_request(&url, Method::GET, headers, Some(timeout)).await?;
    finish_read_chunk(buffer, request.length, status, &response_headers, &body)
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

type ChunkFuture = BoxFuture<'static, io::Result<(usize, Bytes)>>;

struct ReaderState {
    pool: Arc<dyn NixlRecvPool>,
    base: ReadStreamRequest,
    next: usize,
    end: usize,
    chunk: usize,
    depth: usize,
    timeout: Duration,
    inflight: FuturesOrdered<ChunkFuture>,
    current: Bytes,
    done: bool,
}

impl ReaderState {
    fn refill(&mut self) {
        while !self.done && self.inflight.len() < self.depth && self.next < self.end {
            let len = self.chunk.min(self.end - self.next);
            let mut request = self.base.clone();
            request.offset = self.next;
            request.length = len;
            self.next += len;
            self.inflight
                .push_back(Box::pin(fetch_chunk(Arc::clone(&self.pool), request, self.timeout)));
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

/// Borrow at most one registered chunk, and only while driving its transfer.
/// The peer can still read the chunk after an interrupted HTTP request.
async fn send_segment(
    pool: Arc<dyn NixlRecvPool>,
    request: WriteStreamRequest,
    mut staged: Vec<u8>,
    start: u64,
    last: bool,
) -> io::Result<Vec<u8>> {
    let total = staged.len();
    let (buffer, descriptor) = if staged.is_empty() {
        (None, String::new())
    } else {
        let mut buffer = pool.reserve().await?;
        let dest = buffer
            .spare_mut()
            .get_mut(..total)
            .ok_or_else(|| io::Error::other("NIXL write exceeds registered chunk capacity"))?;
        dest.copy_from_slice(&staged);
        let descriptor = buffer.descriptor_for(total);
        (Some(buffer), descriptor)
    };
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
    let lent = LentBuffer { buffer };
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
    lent.release();
    staged.clear();
    Ok(staged)
}

enum WritePhase {
    Open,
    Sending {
        transfer: BoxFuture<'static, io::Result<Vec<u8>>>,
        end: u64,
        last: bool,
    },
    Closed,
    Failed,
}

struct WriterState {
    pool: Arc<dyn NixlRecvPool>,
    base: WriteStreamRequest,
    limit: usize,
    staged: Vec<u8>,
    bytes_sent: u64,
    phase: WritePhase,
}

impl WriterState {
    fn poll_sending(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.phase {
            WritePhase::Open | WritePhase::Closed => Poll::Ready(Ok(())),
            WritePhase::Failed => Poll::Ready(Err(io::Error::other("nixl internode writer failed"))),
            WritePhase::Sending { transfer, end, last } => match futures::ready!(transfer.as_mut().poll(cx)) {
                Ok(staged) => {
                    self.bytes_sent = *end;
                    if *last {
                        self.phase = WritePhase::Closed;
                    } else {
                        self.staged = staged;
                        self.phase = WritePhase::Open;
                    }
                    Poll::Ready(Ok(()))
                }
                Err(error) => {
                    self.phase = WritePhase::Failed;
                    Poll::Ready(Err(error))
                }
            },
        }
    }

    fn poll_drain(&mut self, cx: &mut Context<'_>, shutdown: bool) -> Poll<io::Result<()>> {
        futures::ready!(self.poll_sending(cx))?;
        if matches!(self.phase, WritePhase::Closed) || (self.staged.is_empty() && !shutdown) {
            return Poll::Ready(Ok(()));
        }

        let Some(end) = self.bytes_sent.checked_add(self.staged.len() as u64) else {
            self.phase = WritePhase::Failed;
            return Poll::Ready(Err(io::Error::other("nixl internode write offset overflow")));
        };
        let expected = if self.base.append {
            None
        } else {
            u64::try_from(self.base.size).ok()
        };
        if let Some(expected) = expected
            && (end > expected || (shutdown && end != expected))
        {
            debug!(
                component = LOG_COMPONENT_INTERNODE,
                subsystem = LOG_SUBSYSTEM_NIXL,
                result = "failed",
                total_bytes = end,
                expected,
                "nixl internode write length does not match declared size"
            );
            self.phase = WritePhase::Failed;
            return Poll::Ready(Err(io::Error::other("nixl internode write length does not match declared size")));
        }
        if self.staged.is_empty() && self.bytes_sent > 0 {
            // A prior flush already finished the peer's file writer.
            self.phase = WritePhase::Closed;
            return Poll::Ready(Ok(()));
        }
        let last = shutdown || expected == Some(end);
        self.phase = WritePhase::Sending {
            transfer: Box::pin(send_segment(
                Arc::clone(&self.pool),
                self.base.clone(),
                std::mem::take(&mut self.staged),
                self.bytes_sent,
                last,
            )),
            end,
            last,
        };
        self.poll_sending(cx)
    }

    fn poll_write(&mut self, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        // EC waits for sibling writers after each stripe. A completed write may
        // keep private bytes, but must leave no registered chunk or pending send.
        futures::ready!(self.poll_sending(cx))?;
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if self.staged.len() == self.limit {
            futures::ready!(self.poll_drain(cx, false))?;
        }
        if matches!(self.phase, WritePhase::Closed) {
            return Poll::Ready(Err(io::Error::other("nixl internode writer is shut down")));
        }
        let n = data.len().min(self.limit - self.staged.len());
        if self.staged.capacity() == 0 {
            let size = usize::try_from(self.base.size).unwrap_or(self.limit);
            self.staged.reserve_exact(size.clamp(n, self.limit));
        }
        self.staged.extend_from_slice(&data[..n]);
        Poll::Ready(Ok(n))
    }
}

/// A remote shard writer with bounded, private staging between EC stripes.
/// Each segment reuses its allocation after the peer acknowledges the write.
pub struct NixlFileWriter {
    // The mutex only makes the writer `Sync`; every access goes through `&mut self`.
    state: std::sync::Mutex<WriterState>,
}

impl NixlFileWriter {
    fn new(pool: Arc<dyn NixlRecvPool>, request: WriteStreamRequest) -> Self {
        let limit = pool.chunk_bytes().clamp(1, MAX_WRITE_SEGMENT_BYTES);
        Self {
            state: std::sync::Mutex::new(WriterState {
                pool,
                base: request,
                limit,
                staged: Vec::new(),
                bytes_sent: 0,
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
        self.get_mut().state_mut().poll_write(cx, data)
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
    async fn full_and_partial_stripes_remain_private_until_transfer() {
        use tokio::io::AsyncWriteExt;

        let pool = LimitedPool::new(1, 20);
        let request = write_request("http://127.0.0.1:1".to_owned(), 20);
        let mut writer = NixlFileWriter::new(pool.clone(), request);
        let data: Vec<u8> = (0u8..20).collect();
        for stripe in data.chunks(4) {
            writer.write_all(stripe).await.expect("stage a stripe");
            assert_eq!(pool.permits.available_permits(), 1);
        }
        assert_eq!(writer.state_mut().staged, data);
        drop(writer);
        assert_eq!(pool.permits.available_permits(), 1, "unsent bytes need no quarantine");
    }

    struct LimitedBuffer {
        bytes: VecBuffer,
        _permit: tokio::sync::OwnedSemaphorePermit,
    }

    impl NixlRecvBuffer for LimitedBuffer {
        fn descriptor(&self) -> String {
            self.bytes.descriptor()
        }

        fn descriptor_for(&self, len: usize) -> String {
            self.bytes.descriptor_for(len)
        }

        fn spare_mut(&mut self) -> &mut [u8] {
            self.bytes.spare_mut()
        }

        fn into_bytes(self: Box<Self>, len: usize) -> io::Result<Bytes> {
            Ok(Bytes::copy_from_slice(&self.bytes.0[..len]))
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
                    bytes: VecBuffer(vec![0; chunk_bytes]),
                    _permit: permit,
                }) as Box<dyn NixlRecvBuffer>)
            })
        }
    }

    #[tokio::test]
    async fn cancelling_a_transfer_waiting_for_capacity_does_not_leak_a_permit() {
        use futures::FutureExt;
        use tokio::io::AsyncWriteExt;

        let pool = LimitedPool::new(1, 8);
        let held = pool.reserve().await.expect("occupy the pool");
        let request = write_request("http://127.0.0.1:1".to_owned(), 8);
        let mut writer = NixlFileWriter::new(pool.clone(), request);
        assert!(matches!(writer.write(b"12345678").now_or_never(), Some(Ok(8))));
        assert!(writer.shutdown().now_or_never().is_none());
        drop(writer);
        drop(held);
        assert_eq!(pool.permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn empty_shard_is_created_even_when_no_chunk_is_available() {
        use tokio::io::AsyncWriteExt;

        let response = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\nx-rustfs-nixl-bytes: 0\r\n\r\n";
        let (endpoint, peer) = read_test_support::read_peer(response.to_vec()).await;
        let mut writer = NixlFileWriter::new(LimitedPool::new(0, 8), write_request(endpoint.grid_host(), 0));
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
        let mut writer = NixlFileWriter::new(pool.clone(), request);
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
        let pool = LimitedPool::new(1, 8);
        let mut writer = NixlFileWriter::new(pool.clone(), write_request(endpoint.grid_host(), 4));
        writer.write_all(b"abcd").await.expect("stage bytes");
        let error = writer.shutdown().await.expect_err("short acknowledgement");
        assert!(error.to_string().contains("different byte count"));
        peer.await.expect("peer received the request");
        assert_eq!(writer.state_mut().bytes_sent, 0);
        assert!(writer.shutdown().await.is_err());
        assert!(writer.write_all(b"more").await.is_err());
        assert_eq!(pool.permits.available_permits(), 0);
    }

    #[tokio::test]
    async fn concurrent_multipart_stripes_make_progress_with_three_registered_chunks() {
        use crate::erasure::coding::encode::{MultiWriter, ShardWritePolicy};
        use crate::erasure::coding::{BitrotWriterWrapper, CustomWriter, calc_shard_size};
        use rustfs_utils::HashAlgorithm;

        let pool = LimitedPool::new(3, 1024 * 1024);
        let shard_size = calc_shard_size(1024 * 1024, 12);
        let frame_size = shard_size + HashAlgorithm::HighwayHash256S.size();
        let shard_file_size = 5 * frame_size;
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\nx-rustfs-nixl-bytes: {shard_file_size}\r\n\r\n"
        );
        let mut peers = Vec::new();
        let mut parts = Vec::new();
        for part in 0..2 {
            let mut writers = Vec::new();
            for disk in 0..16 {
                let inner = if disk < 4 {
                    CustomWriter::new_tokio_writer(tokio::io::sink())
                } else {
                    let (endpoint, peer) = read_test_support::read_peer(response.as_bytes().to_vec()).await;
                    peers.push(peer);
                    let request = WriteStreamRequest {
                        endpoint: endpoint.grid_host(),
                        disk: disk.to_string(),
                        volume: "volume".to_owned(),
                        path: format!("part.{part}"),
                        append: false,
                        size: i64::try_from(shard_file_size).expect("shard file size fits"),
                    };
                    CustomWriter::new_tokio_writer(NixlFileWriter::new(pool.clone(), request))
                };
                writers.push(Some(BitrotWriterWrapper::new(inner, shard_size, HashAlgorithm::HighwayHash256S)));
            }
            parts.push(writers);
        }

        let data = Bytes::from(vec![7; shard_size]);
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut encoders = parts
                .iter_mut()
                .map(|writers| MultiWriter::new(writers, ShardWritePolicy::multipart(12)))
                .collect::<Vec<_>>();
            for _ in 0..5 {
                futures::future::try_join_all(encoders.iter_mut().map(|encoder| encoder.write(vec![data.clone(); 16])))
                    .await
                    .expect("each multipart stripe must finish before the next stripe starts");
                assert_eq!(pool.permits.available_permits(), 3, "idle writers must not pin registered memory");
            }
            futures::future::try_join_all(encoders.iter_mut().map(MultiWriter::shutdown))
                .await
                .expect("both parts must reach quorum");
            for peer in peers {
                let url = peer.await.expect("peer acknowledged its shard");
                assert!(url.query_pairs().any(|(key, value)| key == "last" && value == "true"));
            }
        })
        .await
        .expect("multipart writers stalled waiting for registered chunks");
        assert!(parts.iter().flatten().all(Option::is_some), "all disks must finish");
        assert_eq!(pool.permits.available_permits(), 3);
    }

    #[tokio::test]
    async fn the_writer_sends_staged_bytes_when_the_pool_is_full() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        crate::runtime::sources::ensure_test_rpc_secret();
        for chunks in 1..=3 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("segment listener");
            let address = listener.local_addr().expect("segment address");
            let server = tokio::spawn(async move {
                let mut received = 0;
                while received < 40 {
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
                    let url = url::Url::parse(&format!("http://{address}{target}")).expect("segment URL");
                    let offset = url
                        .query_pairs()
                        .find(|(name, _)| name == NIXL_OFFSET_QUERY)
                        .expect("signed segment offset")
                        .1
                        .parse::<usize>()
                        .expect("numeric offset");
                    assert_eq!(offset, received, "each segment carries its starting file offset");
                    let descriptors = url
                        .query_pairs()
                        .find(|(name, _)| name == NIXL_BUFFERS_QUERY)
                        .expect("buffers")
                        .1;
                    let bytes: usize = descriptors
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
                    assert_eq!(bytes, 8, "a segment occupies one registered chunk");
                    let append = if received == 0 { "false" } else { "true" };
                    assert!(url.query_pairs().any(|(key, value)| key == "append" && value == append));
                    received += bytes;
                    let last = if received == 40 { "true" } else { "false" };
                    assert!(url.query_pairs().any(|(key, value)| key == "last" && value == last));
                    let response = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\nx-rustfs-nixl-bytes: {bytes}\r\n\r\n"
                    );
                    socket.write_all(response.as_bytes()).await.expect("segment acknowledgement");
                }
                received
            });
            let pool = LimitedPool::new(chunks, 8);
            let request = write_request(format!("http://{address}"), 40);
            let mut writer = NixlFileWriter::new(pool.clone(), request);
            let result = tokio::time::timeout(Duration::from_secs(5), async {
                writer.write_all(&[7; 40]).await?;
                writer.shutdown().await
            })
            .await;
            if result.is_err() {
                server.abort();
            }
            result
                .expect("a writer must dispatch before exhausting its pool")
                .expect("shard write");
            assert_eq!(server.await.expect("segment server"), 40);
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
            let mut writer = NixlFileWriter::new(LimitedPool::new(1, 32), request);
            writer.write_all(&vec![3u8; written]).await.expect("stage bytes");
            let error = writer.shutdown().await.expect_err("mismatched declared size must fail");
            assert!(error.to_string().contains("does not match declared size"));
        }
    }
}
