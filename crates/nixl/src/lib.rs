//! Server side of RustFS S3-over-RDMA on NIXL with the UCX backend.
//!
//! A GET carrying the NIXL headers is served by the ordinary read path, and
//! the bytes are moved into the client's registered buffer with NIXL WRITE
//! transfers instead of an HTTP body; a PUT carrying them is read out of the
//! client's buffer with READ transfers. UCX addresses every device by its
//! GID, LID and queue-pair numbers exchanged in the agent metadata, so the
//! GPU-side InfiniBand rails work without IPoIB or a subnet administrator
//! and the CPU-side RoCE ports work without rdma_cm.
//!
//! The client sends three headers with the request:
//!
//! * [`NIXL_AGENT_HEADER`]: its agent name;
//! * [`NIXL_METADATA_HEADER`]: its agent metadata, base64 (may be omitted on
//!   later requests while this server still caches that agent);
//! * [`NIXL_BUFFER_HEADER`]: `<dram|vram>:<device>:<address>:<length>`, the
//!   registered buffer the object (or range) lands in from offset 0.
//!
//! The reply carries [`RDMA_REPLY_HEADER`] and
//! [`RDMA_BYTES_TRANSFERRED_HEADER`] exactly like the cuObject transport, so a
//! client treats both the same.
//!
//! Everything here needs the `sys` feature (the NIXL bindings) and Linux, where
//! NIXL/UCX exists; without both this crate is empty.
#![cfg(all(feature = "sys", target_os = "linux"))]

use bytes::Bytes;
use nixl_sys::{Agent, AgentConfig, Backend, MemType, OptArgs, Params, ThreadSync, XferDescList, XferOp, XferStatus};

#[cfg(feature = "client-http")]
mod client;
#[cfg(feature = "client-http")]
pub use client::{ClientWindowHttp, ClientWindowResponse, ClientWindowTransfer, RegisteredClientWindow};

pub mod devices;
mod mem;
mod remotes;

pub use remotes::PeerRole;

use mem::HostBuffer;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

/// The client's NIXL agent name.
pub const NIXL_AGENT_HEADER: &str = "x-rustfs-nixl-agent";
/// The client's NIXL agent metadata, base64.
pub const NIXL_METADATA_HEADER: &str = "x-rustfs-nixl-metadata";
/// The client's registered buffer: `<dram|vram>:<device>:<address>:<length>`.
pub const NIXL_BUFFER_HEADER: &str = "x-rustfs-nixl-buffer";
/// Reply status of the transfer; the same header the cuObject transport uses.
pub const RDMA_REPLY_HEADER: &str = "x-amz-rdma-reply";
/// Bytes moved into (or out of) the client's buffer.
pub const RDMA_BYTES_TRANSFERRED_HEADER: &str = "x-amz-rdma-bytes-transferred";
/// Reply status when the server cannot serve the transfer.
pub const RDMA_REPLY_NOT_IMPLEMENTED: u16 = 501;
/// Largest single staging chunk; one transfer moves at most this much per descriptor.
pub const MAX_RDMA_OP_BYTES: usize = 1024 * 1024 * 1024;
/// Ranges a scatter-gather write may carry; NIXL takes one descriptor per range.
pub const MAX_SG_RANGES: usize = 64;
/// The NIXL release this crate is pinned to (`nixl-sys` tag).
pub const NIXL_LIBRARY_VERSION: &str = "1.5.2";

#[derive(Debug, Error)]
pub enum NixlError {
    #[cfg(feature = "client-http")]
    #[error("registered window control exchange failed: {0}")]
    Control(#[source] reqwest::Error),
    #[error("nixl {op} failed: {source}")]
    Nixl {
        op: &'static str,
        #[source]
        source: nixl_sys::NixlError,
    },
    #[error("nixl {op} failed: {source}")]
    Os {
        op: &'static str,
        #[source]
        source: std::io::Error,
    },
    #[error("nixl rdma token is malformed: {0}")]
    Token(String),
    #[error("nixl rdma token buffer ({buffer} bytes) is smaller than the response ({needed} bytes)")]
    TokenTooSmall { buffer: u64, needed: u64 },
    #[error("nixl transfer did not complete within {0:?}")]
    TransferTimeout(Duration),
    #[error("nixl transfer moved {moved} of {expected} bytes")]
    ShortTransfer { moved: u64, expected: u64 },
    #[error("nixl staging pool exhausted")]
    PoolExhausted,
    #[error("nixl read source failed: {0}")]
    Source(#[source] std::io::Error),
}

fn nixl_err(op: &'static str) -> impl FnOnce(nixl_sys::NixlError) -> NixlError {
    move |source| NixlError::Nixl { op, source }
}

/// Where the client's buffer lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientMemory {
    Dram,
    Vram,
}

impl ClientMemory {
    fn mem_type(self) -> MemType {
        match self {
            Self::Dram => MemType::Dram,
            Self::Vram => MemType::Vram,
        }
    }
}

/// The client's transfer target, parsed from the request headers.
#[derive(Debug, Clone)]
pub struct RdmaToken {
    raw: String,
    role: PeerRole,
    expected_metadata_sha256: Option<[u8; 32]>,
    /// The client's agent name.
    pub agent: String,
    /// The client's agent metadata when the request carried it.
    pub metadata: Option<Vec<u8>>,
    pub memory: ClientMemory,
    pub device: u64,
    pub remote_addr: u64,
    pub buffer_len: u64,
}

fn parse_number(field: &str, what: &str) -> Result<u64, NixlError> {
    let field = field.trim();
    let parsed = match field.strip_prefix("0x").or_else(|| field.strip_prefix("0X")) {
        Some(hex) => u64::from_str_radix(hex, 16),
        None => field.parse::<u64>(),
    };
    parsed.map_err(|_| NixlError::Token(format!("{what} is not a number")))
}

impl RdmaToken {
    /// Builds a token from the three request headers.
    pub fn from_headers(agent: &str, metadata_base64: Option<&str>, buffer: &str) -> Result<Self, NixlError> {
        let agent = agent.trim();
        if agent.is_empty() || agent.len() > 128 || !agent.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(NixlError::Token("agent name is empty, too long or not printable ASCII".to_owned()));
        }
        let metadata = match metadata_base64.map(str::trim).filter(|value| !value.is_empty()) {
            Some(encoded) => Some(
                base64_simd::STANDARD
                    .decode_to_vec(encoded)
                    .map_err(|_| NixlError::Token("agent metadata is not base64".to_owned()))?,
            ),
            None => None,
        };
        let mut fields = buffer.trim().split(':');
        let memory = match fields.next().map(|value| value.trim().to_ascii_lowercase()).as_deref() {
            Some("dram") | Some("host") => ClientMemory::Dram,
            Some("vram") | Some("gpu") => ClientMemory::Vram,
            _ => return Err(NixlError::Token("buffer memory type must be dram or vram".to_owned())),
        };
        let device = parse_number(
            fields
                .next()
                .ok_or_else(|| NixlError::Token("missing buffer device".to_owned()))?,
            "buffer device",
        )?;
        let remote_addr = parse_number(
            fields
                .next()
                .ok_or_else(|| NixlError::Token("missing buffer address".to_owned()))?,
            "buffer address",
        )?;
        let buffer_len = parse_number(
            fields
                .next()
                .ok_or_else(|| NixlError::Token("missing buffer length".to_owned()))?,
            "buffer length",
        )?;
        if fields.next().is_some() {
            return Err(NixlError::Token("unexpected trailing buffer fields".to_owned()));
        }
        if buffer_len == 0 {
            return Err(NixlError::Token("zero-length buffer".to_owned()));
        }
        if remote_addr.checked_add(buffer_len).is_none() {
            return Err(NixlError::Token("buffer address overflow".to_owned()));
        }
        Ok(Self {
            raw: format!("{agent}:{}", buffer.trim()),
            role: PeerRole::S3Client,
            expected_metadata_sha256: None,
            agent: agent.to_owned(),
            metadata,
            memory,
            device,
            remote_addr,
            buffer_len,
        })
    }

    /// Builds an internode peer token bound to a caller-verified SHA-256 metadata digest.
    ///
    /// # Errors
    ///
    /// Returns [`NixlError::Token`] when `metadata_base64` is empty, invalid
    /// base64, or when the agent or buffer descriptor is malformed.
    pub fn for_internode(
        agent: &str,
        metadata_base64: &str,
        verified_metadata_sha256: [u8; 32],
        buffer: &str,
    ) -> Result<Self, NixlError> {
        let mut token = Self::from_headers(agent, Some(metadata_base64), buffer)?;
        if token.metadata.is_none() {
            return Err(NixlError::Token(format!("agent {agent:?} needs {NIXL_METADATA_HEADER}")));
        }
        token.role = PeerRole::Internode;
        token.expected_metadata_sha256 = Some(verified_metadata_sha256);
        Ok(token)
    }

    /// Trust domain of this token (`S3Client` or `Internode`).
    pub fn role(&self) -> PeerRole {
        self.role
    }

    /// Agent name and buffer, for logs.
    pub fn as_str(&self) -> &str {
        &self.raw
    }
}

#[derive(Debug, Clone)]
pub struct NixlConfig {
    /// This server's agent name; must be unique in the cluster.
    pub agent_name: String,
    /// UCX device names (`mlx5_9`, ...; NIXL appends the port); empty lets UCX use every device it finds.
    pub ucx_devices: Vec<String>,
    /// UCX progress workers.
    pub num_workers: u32,
    /// Size of one staging buffer; one transfer descriptor moves at most this much.
    pub chunk_bytes: usize,
    /// Total registered staging memory.
    pub pool_bytes: usize,
    /// Transfers in flight per server at most.
    pub max_inflight: usize,
    /// Pause between completion polls once spinning stops.
    pub poll_interval: Duration,
    /// A transfer that has not completed after this long fails the request.
    pub transfer_timeout: Duration,
    /// Run NIXL's progress thread (see `NixlServer::create_agent`).
    pub progress_thread: bool,
}

impl Default for NixlConfig {
    fn default() -> Self {
        Self {
            agent_name: "rustfs".to_owned(),
            ucx_devices: Vec::new(),
            num_workers: 1,
            chunk_bytes: 64 * 1024 * 1024,
            pool_bytes: 1024 * 1024 * 1024,
            max_inflight: 256,
            poll_interval: Duration::from_micros(50),
            transfer_timeout: Duration::from_secs(60),
            progress_thread: true,
        }
    }
}

/// Registered memory the erasure decode path can emit from in place
/// (the shard arena); scatter-gather writes name ranges of it.
pub struct RegisteredArena {
    buffer: HostBuffer,
    _registration: nixl_sys::RegistrationHandle,
    server: Arc<NixlServer>,
    len: usize,
    id: u64,
}

impl RegisteredArena {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn server(&self) -> &Arc<NixlServer> {
        &self.server
    }

    pub fn as_mut_ptr(&self) -> *mut u8 {
        self.buffer.as_mut_ptr()
    }
}

impl std::fmt::Debug for RegisteredArena {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegisteredArena")
            .field("id", &self.id)
            .field("len", &self.len)
            .finish()
    }
}

/// Ranges of one arena, written to consecutive client offsets in one transfer.
pub struct ArenaRanges {
    pub arena: Arc<RegisteredArena>,
    pub ranges: Vec<(usize, usize)>,
}

impl ArenaRanges {
    pub fn total_len(&self) -> usize {
        self.ranges.iter().fold(0usize, |total, (_, len)| total.saturating_add(*len))
    }

    pub fn checked_total_len(&self) -> Option<usize> {
        self.ranges.iter().try_fold(0usize, |total, (_, len)| total.checked_add(*len))
    }
}

pub struct ArenaRange {
    pub arena: Arc<RegisteredArena>,
    pub local_offset: usize,
    pub len: usize,
}

// Fields drop in declaration order. Unregister before destroying the native
// agent and its backend, and keep the mapping alive throughout both steps.
struct StagingRegistration<B> {
    registration: nixl_sys::RegistrationHandle,
    backend: Backend,
    agent: Agent,
    buffer: B,
}

struct Staging {
    buffer: HostBuffer,
    _registration: nixl_sys::RegistrationHandle,
    free: parking_lot::Mutex<VecDeque<usize>>,
    permits: Semaphore,
    chunk_bytes: usize,
}

/// Disjoint windows share one physical pool permit and any attached budget
/// guard. Allocate the reference count only when the first window is split off.
struct ChunkWindow {
    offset: usize,
    capacity: usize,
    shared: Option<Arc<()>>,
    guard: Option<Arc<dyn Send + Sync>>,
}

impl ChunkWindow {
    fn new(offset: usize, capacity: usize) -> Self {
        Self {
            offset,
            capacity,
            shared: None,
            guard: None,
        }
    }

    fn with_guard(&mut self, guard: Arc<dyn Send + Sync>) {
        self.guard = Some(guard);
    }

    fn split_off(&mut self, at: usize) -> Option<Self> {
        if at == 0 || at >= self.capacity {
            return None;
        }
        let tail = Self {
            offset: self.offset + at,
            capacity: self.capacity - at,
            shared: Some(Arc::clone(self.shared.get_or_insert_with(|| Arc::new(())))),
            guard: self.guard.as_ref().map(Arc::clone),
        };
        self.capacity = at;
        Some(tail)
    }

    fn release(&mut self) -> bool {
        // Drop this window's reference to any external budget permit, and let
        // exactly one concurrent drop win for the physical chunk.
        self.guard.take();
        self.shared.take().is_none_or(|shared| Arc::into_inner(shared).is_some())
    }
}

/// An exclusively owned window of registered staging memory.
pub struct StagingChunk {
    server: Arc<NixlServer>,
    index: usize,
    window: ChunkWindow,
    len: usize,
}

impl StagingChunk {
    fn new(server: &Arc<NixlServer>, index: usize) -> Self {
        let capacity = server.staging.chunk_bytes;
        Self {
            server: Arc::clone(server),
            index,
            window: ChunkWindow::new(index * capacity, capacity),
            len: 0,
        }
    }

    /// Attaches an external budget permit whose lifetime must match this
    /// physical staging slot across all split windows and timed-out DMAs.
    pub fn with_guard(mut self, guard: Arc<dyn Send + Sync>) -> Self {
        self.window.with_guard(guard);
        self
    }

    /// Give a second writer the unused suffix while retaining the staged
    /// prefix. Each descriptor and mutable slice stays within its own window.
    pub fn split_off(&mut self, at: usize) -> Option<Self> {
        if at < self.len {
            return None;
        }
        Some(Self {
            server: Arc::clone(&self.server),
            index: self.index,
            window: self.window.split_off(at)?,
            len: 0,
        })
    }

    pub fn capacity(&self) -> usize {
        self.window.capacity
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn append(&mut self, data: &[u8]) -> Result<(), NixlError> {
        if data.len() > self.capacity() - self.len {
            return Err(NixlError::Token("staging append exceeds chunk".to_owned()));
        }
        let offset = self.window.offset + self.len;
        self.server.staging.buffer.write(offset, data)?;
        self.len += data.len();
        Ok(())
    }

    pub fn clear(&mut self) {
        self.len = 0;
    }

    pub fn is_full(&self) -> bool {
        self.len >= self.capacity()
    }

    pub fn staged(&self) -> Result<&[u8], NixlError> {
        let offset = self.window.offset;
        self.server.staging.buffer.slice(offset, self.len)
    }

    pub fn spare_mut(&mut self) -> Result<&mut [u8], NixlError> {
        let offset = self.window.offset + self.len;
        let len = self.capacity() - self.len;
        self.server.staging.buffer.slice_mut(offset, len)
    }

    pub fn advance(&mut self, n: usize) -> Result<(), NixlError> {
        if n > self.capacity() - self.len {
            return Err(NixlError::Token("staging advance exceeds chunk".to_owned()));
        }
        self.len += n;
        Ok(())
    }

    fn local_addr(&self) -> usize {
        self.server.staging.buffer.addr() + self.window.offset
    }

    /// Address of the chunk in registered memory, for a peer's transfer descriptor.
    pub fn addr(&self) -> usize {
        self.local_addr()
    }
}

impl AsRef<[u8]> for StagingChunk {
    /// The staged bytes; empty if the chunk's range were ever out of the pool
    /// (it cannot be: the index comes from the pool).
    fn as_ref(&self) -> &[u8] {
        self.staged().unwrap_or(&[])
    }
}

impl Drop for StagingChunk {
    fn drop(&mut self) {
        if !self.window.release() {
            return;
        }
        self.server.staging.free.lock().push_back(self.index);
        self.server.staging.permits.add_permits(1);
    }
}

/// Copies `data` into the chunk.
pub fn fill_chunk(chunk: &mut StagingChunk, data: &Bytes) -> Result<(), NixlError> {
    chunk.append(data)
}

/// The NIXL release the server is built against, as (major, minor).
pub fn library_version() -> (u32, u32) {
    let mut parts = NIXL_LIBRARY_VERSION.split('.').map(|part| part.parse::<u32>().unwrap_or(0));
    (parts.next().unwrap_or(0), parts.next().unwrap_or(0))
}

/// Timeout of the NIXL progress thread's poll() between passes, in microseconds.
const PROGRESS_THREAD_POLL_US: u64 = 1_000;

/// One NIXL agent with the UCX backend, a registered staging pool and the
/// remote agents it has loaded.
pub struct NixlServer {
    engine: Arc<Engine>,
    staging: Staging,
    /// Transfers queued for the completion thread; bounded by `inflight`.
    jobs: std::sync::mpsc::Sender<Job>,
    inflight: Arc<Semaphore>,
    name: String,
    devices: Vec<String>,
}

/// The agent and everything the completion thread touches.
///
/// All posting and polling happens on that one thread: the binding takes a
/// process-wide lock on every agent call, and with hundreds of request tasks
/// each spinning on the status of their own transfer the lock became a convoy
/// that throttled the whole node. One thread posts the queued transfers,
/// polls the in-flight ones in a tight loop (which also progresses UCX) and
/// wakes the waiting task through a oneshot channel.
struct Engine {
    agent: Agent,
    backend: Backend,
    poll_interval: Duration,
    transfer_timeout: Duration,
}

type BuildLists = Box<dyn FnOnce() -> Result<(XferDescList<'static>, XferDescList<'static>), NixlError> + Send>;

/// The memory a transfer reads or writes, owned by the completion thread
/// while the library may still touch it and handed back on completion.
type KeepAlive = Box<dyn std::any::Any + Send>;

/// One transfer for the completion thread.
struct Job {
    op: XferOp,
    token: RdmaToken,
    build: BuildLists,
    completion: TransferCompletion,
}

/// A posted transfer the completion thread is polling.
struct Pending {
    request: nixl_sys::XferRequest,
    _remote: remotes::RemoteLease,
    /// The remote agent, forgotten if the transfer fails.
    agent: String,
    completion: TransferCompletion,
    deadline: std::time::Instant,
}

/// A timeout completes the caller's reply while the native request still owns
/// its buffers and its slot in the server's transfer limit.
struct TransferCompletion {
    keep: KeepAlive,
    done: Option<oneshot::Sender<Result<KeepAlive, NixlError>>>,
    _inflight: OwnedSemaphorePermit,
}

impl TransferCompletion {
    async fn acquire(
        keep: impl std::any::Any + Send,
        limit: &Arc<Semaphore>,
        timeout: Duration,
    ) -> Result<(Self, oneshot::Receiver<Result<KeepAlive, NixlError>>), NixlError> {
        let permit = match limit.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => tokio::time::timeout(timeout, limit.clone().acquire_owned())
                .await
                .map_err(|_| NixlError::TransferTimeout(timeout))?
                .map_err(|_| NixlError::Token("server closed".to_owned()))?,
        };
        let (done, receiver) = oneshot::channel();
        Ok((
            Self {
                keep: Box::new(keep),
                done: Some(done),
                _inflight: permit,
            },
            receiver,
        ))
    }

    fn succeed(self) {
        if let Some(done) = self.done {
            let _ = done.send(Ok(self.keep));
        }
    }

    fn fail(&mut self, error: NixlError) {
        if let Some(done) = self.done.take() {
            let _ = done.send(Err(error));
        }
    }
}

impl std::fmt::Debug for NixlServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NixlServer")
            .field("name", &self.name)
            .field("devices", &self.devices)
            .field("chunk_bytes", &self.staging.chunk_bytes)
            .finish()
    }
}

impl NixlServer {
    fn register_staging<B: nixl_sys::MemoryRegion + nixl_sys::NixlDescriptor>(
        config: &NixlConfig,
        allocate: impl FnOnce(usize) -> Result<B, NixlError>,
    ) -> Result<StagingRegistration<B>, NixlError> {
        if config.chunk_bytes == 0 || config.chunk_bytes > MAX_RDMA_OP_BYTES || config.pool_bytes < config.chunk_bytes {
            return Err(NixlError::Token("invalid staging configuration".to_owned()));
        }
        // Request tasks post and poll transfers from every runtime thread. The
        // binding serializes its calls with a lock of its own, but the agent is
        // configured for concurrent use as well (reader-writer locking, UCX
        // workers in multi-thread mode) so correctness does not rest on that
        // detail; a UCX without thread support gets the strict mode instead.
        let agent = match Self::create_agent(config, ThreadSync::Rw) {
            Ok(agent) => agent,
            Err(err) => {
                tracing::warn!(error = %err, "NIXL agent with rw synchronization failed; using strict");
                Self::create_agent(config, ThreadSync::Strict)?
            }
        };
        let mut params = Params::from(std::iter::empty::<(&str, &str)>()).map_err(nixl_err("params"))?;
        if !config.ucx_devices.is_empty() {
            params
                .set("device_list", &config.ucx_devices.join(","))
                .map_err(nixl_err("device_list"))?;
        }
        let backend = agent.create_backend("UCX", &params).map_err(nixl_err("ucx backend"))?;
        let chunks = config.pool_bytes / config.chunk_bytes;
        let buffer = allocate(chunks * config.chunk_bytes)?;
        let mut opt_args = OptArgs::new().map_err(nixl_err("opt args"))?;
        opt_args.add_backend(&backend).map_err(nixl_err("opt args backend"))?;
        let registration = agent
            .register_memory(&buffer, Some(&opt_args))
            .map_err(nixl_err("register staging"))?;
        Ok(StagingRegistration {
            registration,
            backend,
            agent,
            buffer,
        })
    }

    /// Creates the agent, the UCX backend and the staging pool.
    pub fn new(config: &NixlConfig) -> Result<Arc<Self>, NixlError> {
        let registration = Self::register_staging(config, HostBuffer::new)?;
        let chunks = registration.buffer.len() / config.chunk_bytes;
        let engine = Arc::new(Engine {
            agent: registration.agent,
            backend: registration.backend,
            poll_interval: config.poll_interval,
            transfer_timeout: config.transfer_timeout,
        });
        let (jobs, queue) = std::sync::mpsc::channel();
        let worker = Arc::clone(&engine);
        std::thread::Builder::new()
            .name("nixl-xfer".to_owned())
            .spawn(move || worker.run(queue))
            .map_err(|source| NixlError::Os {
                op: "spawn transfer thread",
                source,
            })?;
        Ok(Arc::new(Self {
            engine,
            staging: Staging {
                buffer: registration.buffer,
                _registration: registration.registration,
                free: parking_lot::Mutex::new((0..chunks).collect()),
                permits: Semaphore::new(chunks),
                chunk_bytes: config.chunk_bytes,
            },
            jobs,
            inflight: Arc::new(Semaphore::new(config.max_inflight.max(1))),
            name: config.agent_name.clone(),
            devices: config.ucx_devices.clone(),
        }))
    }

    fn create_agent(config: &NixlConfig, thread_sync: ThreadSync) -> Result<Agent, NixlError> {
        // NIXL's progress thread keeps the UCX worker answering peers while this
        // node has no transfer of its own in flight: a node that is the target
        // of RDMA writes (internode reads into its buffers) must still complete
        // connection handshakes and keepalives, or its peers declare it dead.
        // The thread sleeps in poll() on the worker's event descriptor between
        // passes; the delay is that poll's timeout (rounded up to whole
        // milliseconds). Zero, the binding's default, makes it spin on the
        // worker and starve every other caller of the worker lock.
        let agent_config = AgentConfig {
            num_workers: config.num_workers.max(1),
            thread_sync,
            enable_prog_thread: config.progress_thread,
            pthr_delay_us: PROGRESS_THREAD_POLL_US,
            ..AgentConfig::default()
        };
        Agent::new_configured(&config.agent_name, &agent_config).map_err(nixl_err("agent"))
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// This agent's metadata, for a client that wants to address the server.
    pub fn local_metadata(&self) -> Result<Vec<u8>, NixlError> {
        self.engine.agent.get_local_md().map_err(nixl_err("local metadata"))
    }

    pub fn chunk_bytes(&self) -> usize {
        self.staging.chunk_bytes
    }

    pub async fn reserve(self: &Arc<Self>, timeout: Duration) -> Result<StagingChunk, NixlError> {
        let permit = tokio::time::timeout(timeout, self.staging.permits.acquire())
            .await
            .map_err(|_| NixlError::PoolExhausted)?
            .map_err(|_| NixlError::PoolExhausted)?;
        permit.forget();
        let index = self.staging.free.lock().pop_front().ok_or(NixlError::PoolExhausted)?;
        Ok(StagingChunk::new(self, index))
    }

    pub fn try_reserve(self: &Arc<Self>) -> Option<StagingChunk> {
        let permit = self.staging.permits.try_acquire().ok()?;
        permit.forget();
        let index = self.staging.free.lock().pop_front()?;
        Some(StagingChunk::new(self, index))
    }

    pub fn available_chunks(&self) -> usize {
        self.staging.permits.available_permits()
    }

    /// Registers `len` bytes of host memory the decode path can emit from.
    pub fn register_arena(self: &Arc<Self>, len: usize) -> Result<Arc<RegisteredArena>, NixlError> {
        let buffer = HostBuffer::new(len)?;
        let mut opt_args = OptArgs::new().map_err(nixl_err("opt args"))?;
        opt_args
            .add_backend(&self.engine.backend)
            .map_err(nixl_err("opt args backend"))?;
        let registration = self
            .engine
            .agent
            .register_memory(&buffer, Some(&opt_args))
            .map_err(nixl_err("register arena"))?;
        static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Ok(Arc::new(RegisteredArena {
            buffer,
            _registration: registration,
            server: Arc::clone(self),
            len,
            id: NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        }))
    }

    fn client_window(token: &RdmaToken, remote_offset: u64, len: u64) -> Result<u64, NixlError> {
        let end = remote_offset
            .checked_add(len)
            .ok_or_else(|| NixlError::Token("remote offset overflow".to_owned()))?;
        if end > token.buffer_len {
            return Err(NixlError::TokenTooSmall {
                buffer: token.buffer_len,
                needed: end,
            });
        }
        token
            .remote_addr
            .checked_add(remote_offset)
            .ok_or_else(|| NixlError::Token("remote address overflow".to_owned()))
    }

    /// Runs one transfer to completion on the completion thread and hands
    /// `keep` back. `build` produces the local and remote descriptor lists
    /// (pairing up by index) there, so no NIXL object crosses an await and
    /// the future stays `Send` for the spawned pipelines. `keep` owns every
    /// buffer the transfer touches: it returns with the result, and a
    /// transfer that times out keeps it on the thread until the library
    /// completes the transfer, so the memory is never reused under a write
    /// that is still running.
    async fn transfer<B, K>(&self, op: XferOp, token: &RdmaToken, keep: K, build: B) -> Result<K, NixlError>
    where
        B: FnOnce() -> Result<(XferDescList<'static>, XferDescList<'static>), NixlError> + Send + 'static,
        K: std::any::Any + Send + 'static,
    {
        let (completion, receiver) = TransferCompletion::acquire(keep, &self.inflight, self.engine.transfer_timeout).await?;
        self.jobs
            .send(Job {
                op,
                token: token.clone(),
                build: Box::new(build),
                completion,
            })
            .map_err(|_| NixlError::Token("transfer thread stopped".to_owned()))?;
        let keep = receiver
            .await
            .map_err(|_| NixlError::Token("transfer thread stopped".to_owned()))??;
        keep.downcast::<K>()
            .map(|boxed| *boxed)
            .map_err(|_| NixlError::Token("transfer returned another keep-alive".to_owned()))
    }

    fn remote_list_for(memory: ClientMemory, device: u64, addr: u64, len: usize) -> Result<XferDescList<'static>, NixlError> {
        let mut list = XferDescList::new(memory.mem_type()).map_err(nixl_err("remote descriptors"))?;
        let addr = usize::try_from(addr).map_err(|_| NixlError::Token("remote address exceeds the platform".to_owned()))?;
        list.add_desc(addr, len, device);
        Ok(list)
    }

    fn local_list(addr: usize, len: usize) -> Result<XferDescList<'static>, NixlError> {
        let mut list = XferDescList::new(MemType::Dram).map_err(nixl_err("local descriptors"))?;
        list.add_desc(addr, len, 0);
        Ok(list)
    }

    /// Writes the chunk's staged bytes at `offset` of the client's buffer and
    /// hands the chunk back.
    pub async fn write_to_client_owned(
        self: &Arc<Self>,
        _key: &str,
        token: &RdmaToken,
        offset: u64,
        chunk: StagingChunk,
    ) -> Result<(u64, StagingChunk), NixlError> {
        let len = chunk.len();
        if len == 0 {
            return Ok((0, chunk));
        }
        let remote_addr = Self::client_window(token, offset, len as u64)?;
        let (local_addr, memory, device) = (chunk.local_addr(), token.memory, token.device);
        let chunk = self
            .transfer(XferOp::Write, token, chunk, move || {
                Ok((
                    Self::local_list(local_addr, len)?,
                    Self::remote_list_for(memory, device, remote_addr, len)?,
                ))
            })
            .await?;
        Ok((len as u64, chunk))
    }

    /// Writes one arena range at `remote_offset`; `keep` stays alive for the transfer.
    pub async fn write_to_client_from_arena_owned<T: std::any::Any + Send + 'static>(
        self: &Arc<Self>,
        _key: &str,
        token: &RdmaToken,
        remote_offset: u64,
        source: ArenaRange,
        keep: T,
    ) -> Result<(u64, T), NixlError> {
        if !Arc::ptr_eq(&source.arena.server, self) {
            return Err(NixlError::Token("arena is registered with another server".to_owned()));
        }
        if source.len == 0 {
            return Ok((0, keep));
        }
        if source
            .local_offset
            .checked_add(source.len)
            .is_none_or(|end| end > source.arena.len)
        {
            return Err(NixlError::Token("arena range outside the arena".to_owned()));
        }
        let remote_addr = Self::client_window(token, remote_offset, source.len as u64)?;
        let (local_addr, len, memory, device) =
            (source.arena.buffer.addr() + source.local_offset, source.len, token.memory, token.device);
        let keep = self
            .transfer(XferOp::Write, token, (source, keep), move || {
                Ok((
                    Self::local_list(local_addr, len)?,
                    Self::remote_list_for(memory, device, remote_addr, len)?,
                ))
            })
            .await?
            .1;
        Ok((len as u64, keep))
    }

    /// Writes several arena ranges to consecutive client offsets starting at
    /// `remote_offset` in one transfer; `keep` stays alive for the transfer.
    pub async fn write_to_client_sg_owned<T: std::any::Any + Send + 'static>(
        self: &Arc<Self>,
        _key: &str,
        token: &RdmaToken,
        remote_offset: u64,
        source: ArenaRanges,
        keep: T,
    ) -> Result<(u64, T), NixlError> {
        if !Arc::ptr_eq(&source.arena.server, self) {
            return Err(NixlError::Token("arena is registered with another server".to_owned()));
        }
        if source.ranges.len() > MAX_SG_RANGES {
            return Err(NixlError::Token("too many scatter-gather ranges".to_owned()));
        }
        let total = source
            .checked_total_len()
            .ok_or_else(|| NixlError::Token("scatter-gather length overflow".to_owned()))?;
        if total == 0 {
            return Ok((0, keep));
        }
        let remote_base = Self::client_window(token, remote_offset, total as u64)?;
        let remote_base =
            usize::try_from(remote_base).map_err(|_| NixlError::Token("remote address exceeds the platform".to_owned()))?;
        remote_base
            .checked_add(total)
            .ok_or_else(|| NixlError::Token("remote address exceeds the platform".to_owned()))?;
        let arena_base = source.arena.buffer.addr();
        for (local_offset, len) in &source.ranges {
            if local_offset.checked_add(*len).is_none_or(|end| end > source.arena.len) {
                return Err(NixlError::Token("arena range outside the arena".to_owned()));
            }
        }
        let (ranges, memory, device) = (source.ranges.clone(), token.memory, token.device);
        let keep = self
            .transfer(XferOp::Write, token, (source, keep), move || {
                let mut local = XferDescList::new(MemType::Dram).map_err(nixl_err("local descriptors"))?;
                let mut remote = XferDescList::new(memory.mem_type()).map_err(nixl_err("remote descriptors"))?;
                let mut cursor = 0usize;
                for (local_offset, len) in &ranges {
                    local.add_desc(arena_base + local_offset, *len, 0);
                    remote.add_desc(remote_base + cursor, *len, device);
                    cursor += len;
                }
                Ok((local, remote))
            })
            .await?
            .1;
        Ok((total as u64, keep))
    }

    /// Reads up to the chunk's capacity from `offset` of the client's buffer
    /// into the chunk (RDMA PUT) and hands the chunk back filled.
    pub async fn read_from_client_owned(
        self: &Arc<Self>,
        _key: &str,
        token: &RdmaToken,
        offset: u64,
        len: usize,
        mut chunk: StagingChunk,
    ) -> Result<StagingChunk, NixlError> {
        if len == 0 {
            chunk.clear();
            return Ok(chunk);
        }
        if len > chunk.capacity() {
            return Err(NixlError::Token("read exceeds the staging chunk".to_owned()));
        }
        let remote_addr = Self::client_window(token, offset, len as u64)?;
        chunk.clear();
        let (local_addr, memory, device) = (chunk.local_addr(), token.memory, token.device);
        let mut chunk = self
            .transfer(XferOp::Read, token, chunk, move || {
                Ok((
                    Self::local_list(local_addr, len)?,
                    Self::remote_list_for(memory, device, remote_addr, len)?,
                ))
            })
            .await?;
        chunk.advance(len)?;
        Ok(chunk)
    }
}

impl Engine {
    /// Posts one transfer; `None` when it completed before returning.
    fn post(&self, op: XferOp, token: &RdmaToken, build: BuildLists) -> Result<Option<nixl_sys::XferRequest>, NixlError> {
        let (local, remote) = build()?;
        let mut opt_args = OptArgs::new().map_err(nixl_err("opt args"))?;
        opt_args.add_backend(&self.backend).map_err(nixl_err("opt args backend"))?;
        let request = self
            .agent
            .create_xfer_req(op, &local, &remote, &token.agent, Some(&opt_args))
            .map_err(nixl_err("create transfer"))?;
        // The binding answers `true` while the transfer is still in progress
        // and `false` when it completed before returning.
        let in_progress = self
            .agent
            .post_xfer_req(&request, Some(&opt_args))
            .map_err(nixl_err("post transfer"))?;
        Ok(in_progress.then_some(request))
    }

    fn admit(&self, mut job: Job, pending: &mut Vec<Pending>, remotes: &mut remotes::RemoteCache) {
        let lease = match remotes.acquire(
            &self.agent,
            job.token.role,
            &job.token.agent,
            job.token.metadata.as_deref(),
            job.token.expected_metadata_sha256,
        ) {
            Ok(lease) => lease,
            Err(error) => {
                job.completion.fail(error);
                return;
            }
        };
        match self.post(job.op, &job.token, job.build) {
            Ok(Some(request)) => pending.push(Pending {
                request,
                _remote: lease,
                agent: job.token.agent,
                completion: job.completion,
                deadline: std::time::Instant::now() + self.transfer_timeout,
            }),
            Ok(None) => {
                job.completion.succeed();
            }
            Err(err) => {
                remotes.mark_stale(&job.token.agent);
                job.completion.fail(err);
            }
        }
    }

    /// The completion thread: posts queued transfers and polls the in-flight
    /// ones until the server is dropped.
    fn run(self: Arc<Self>, queue: std::sync::mpsc::Receiver<Job>) {
        let mut pending: Vec<Pending> = Vec::new();
        // Transfers past their deadline: the task was told, the request stays
        // alive until the library completes it so its buffers are never
        // reused under a transfer that is still running.
        let mut expired: Vec<Pending> = Vec::new();
        let mut remotes = remotes::RemoteCache::new(256);
        let mut next_sweep = std::time::Instant::now() + remotes::SWEEP_INTERVAL;
        let mut idle_polls = 0u32;
        loop {
            if pending.is_empty() && expired.is_empty() {
                use std::sync::mpsc::RecvTimeoutError;
                let received = if remotes.is_empty() {
                    queue.recv().map_err(|_| RecvTimeoutError::Disconnected)
                } else {
                    queue.recv_timeout(next_sweep.saturating_duration_since(std::time::Instant::now()))
                };
                match received {
                    Ok(job) => self.admit(job, &mut pending, &mut remotes),
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => return,
                }
            }
            loop {
                match queue.try_recv() {
                    Ok(job) => self.admit(job, &mut pending, &mut remotes),
                    Err(std::sync::mpsc::TryRecvError::Empty) => break,
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        if pending.is_empty() && expired.is_empty() {
                            return;
                        }
                        break;
                    }
                }
            }
            let now = std::time::Instant::now();
            let mut progressed = false;
            let mut index = 0;
            while index < pending.len() {
                match self.agent.get_xfer_status(&pending[index].request) {
                    Ok(XferStatus::Success) => {
                        progressed = true;
                        let transfer = pending.swap_remove(index);
                        transfer.completion.succeed();
                    }
                    Ok(XferStatus::InProgress) if now >= pending[index].deadline => {
                        // The task gets the error; the request and the buffers it
                        // references stay here until the library completes it.
                        let mut transfer = pending.swap_remove(index);
                        transfer.completion.fail(NixlError::TransferTimeout(self.transfer_timeout));
                        tracing::warn!(
                            agent = %"nixl",
                            timeout_ms = self.transfer_timeout.as_millis() as u64,
                            "nixl transfer timed out; its request is kept until the library completes it"
                        );
                        expired.push(transfer);
                    }
                    Ok(XferStatus::InProgress) => index += 1,
                    Err(err) => {
                        progressed = true;
                        let mut transfer = pending.swap_remove(index);
                        remotes.mark_stale(&transfer.agent);
                        transfer.completion.fail(nixl_err("transfer status")(err));
                    }
                }
            }
            expired.retain(|transfer| match self.agent.get_xfer_status(&transfer.request) {
                Ok(XferStatus::InProgress) => true,
                Ok(XferStatus::Success) => false,
                Err(_) => {
                    remotes.mark_stale(&transfer.agent);
                    false
                }
            });
            if now >= next_sweep {
                remotes.sweep(&self.agent, now);
                next_sweep = now + remotes::SWEEP_INTERVAL;
            }
            if progressed {
                idle_polls = 0;
            } else {
                idle_polls = idle_polls.saturating_add(1);
                if idle_polls > 64 {
                    std::thread::sleep(self.poll_interval);
                } else {
                    std::thread::yield_now();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_windows_are_disjoint_and_return_one_permit() {
        let mut first = ChunkWindow::new(128, 64);
        assert!(first.split_off(0).is_none());
        assert!(first.split_off(64).is_none());
        assert!(first.split_off(65).is_none());
        let mut second = first.split_off(17).expect("second window");
        let mut third = second.split_off(23).expect("third window");
        assert_eq!((first.offset, first.capacity), (128, 17));
        assert_eq!((second.offset, second.capacity), (145, 23));
        assert_eq!((third.offset, third.capacity), (168, 24));
        assert!(!second.release());
        assert!(!first.release());
        assert!(third.release());
        assert!(ChunkWindow::new(0, 64).release());
    }

    #[test]
    fn split_windows_hold_physical_slot_and_budget_guard_until_last_window_releases() {
        let physical_slots = Semaphore::new(0);
        let outbound_budget = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&outbound_budget).try_acquire_owned().expect("outbound permit");
        assert_eq!(outbound_budget.available_permits(), 0);

        let mut first = ChunkWindow::new(0, 64);
        first.with_guard(Arc::new(permit));
        let mut second = first.split_off(16).expect("second window");
        let mut third = second.split_off(24).expect("third window");

        // Releasing the first two windows must return neither the physical slot
        // nor the attached outbound budget permit.
        if second.release() {
            physical_slots.add_permits(1);
        }
        assert_eq!(physical_slots.available_permits(), 0);
        assert_eq!(outbound_budget.available_permits(), 0);

        if first.release() {
            physical_slots.add_permits(1);
        }
        assert_eq!(physical_slots.available_permits(), 0);
        assert_eq!(outbound_budget.available_permits(), 0);

        // Releasing the final window returns both the physical slot and the
        // outbound budget permit exactly once.
        if third.release() {
            physical_slots.add_permits(1);
        }
        assert_eq!(physical_slots.available_permits(), 1);
        assert_eq!(outbound_budget.available_permits(), 1);
    }

    #[test]
    fn token_parses_memory_device_address_and_length() {
        let token = RdmaToken::from_headers("loader-7", None, "vram:4:0x7f0000000000:1073741824").expect("token");
        assert_eq!(token.agent, "loader-7");
        assert_eq!(token.memory, ClientMemory::Vram);
        assert_eq!(token.device, 4);
        assert_eq!(token.remote_addr, 0x7f00_0000_0000);
        assert_eq!(token.buffer_len, 1 << 30);
        assert!(token.metadata.is_none());
        let host = RdmaToken::from_headers("a", Some("AQID"), "dram:0:4096:0x100").expect("token");
        assert_eq!(host.memory, ClientMemory::Dram);
        assert_eq!(host.metadata.as_deref(), Some(&[1u8, 2, 3][..]));
    }

    #[test]
    fn token_rejects_malformed_headers() {
        assert!(RdmaToken::from_headers("", None, "vram:0:1:1").is_err());
        assert!(RdmaToken::from_headers("a", None, "disk:0:1:1").is_err());
        assert!(RdmaToken::from_headers("a", None, "vram:0:1:0").is_err());
        assert!(RdmaToken::from_headers("a", None, "vram:0:0xffffffffffffffff:2").is_err());
        assert!(RdmaToken::from_headers("a", Some("not base64!"), "vram:0:1:1").is_err());
        assert!(RdmaToken::from_headers("a", None, "vram:0:1").is_err());
        assert!(RdmaToken::from_headers("a", None, "vram:0:1:1:extra").is_err());
        assert!(RdmaToken::from_headers("a", None, "dram:0:4096:256:").is_err());
    }

    #[test]
    fn native_completion_releases_the_transfer_slot_after_timeout_or_cancellation() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("runtime")
            .block_on(async {
                let limit = Arc::new(Semaphore::new(1));
                let timeout = Duration::ZERO;
                let buffers = Arc::new(());
                let (mut native, reply) = TransferCompletion::acquire(Arc::clone(&buffers), &limit, timeout)
                    .await
                    .expect("first transfer");
                native.fail(NixlError::TransferTimeout(timeout));
                assert!(matches!(reply.await.expect("caller notified"), Err(NixlError::TransferTimeout(_))));
                assert_eq!(Arc::strong_count(&buffers), 2);
                assert!(matches!(
                    TransferCompletion::acquire((), &limit, timeout).await,
                    Err(NixlError::TransferTimeout(_))
                ));

                drop(native);
                assert_eq!(Arc::strong_count(&buffers), 1);
                let (native, reply) = TransferCompletion::acquire((), &limit, timeout).await.expect("slot released");
                drop(reply);
                assert_eq!(limit.available_permits(), 0);
                native.succeed();
                assert_eq!(limit.available_permits(), 1);
            });
    }

    #[test]
    fn attached_budget_guard_stays_held_across_timeout_until_native_completion() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("runtime")
            .block_on(async {
                let limit = Arc::new(Semaphore::new(1));
                let budget = Arc::new(Semaphore::new(1));
                let guard: Arc<dyn Send + Sync> = Arc::new(Arc::clone(&budget).try_acquire_owned().expect("budget permit"));
                assert_eq!(budget.available_permits(), 0);

                let (mut native, reply) = TransferCompletion::acquire(guard, &limit, Duration::ZERO)
                    .await
                    .expect("acquire transfer");
                native.fail(NixlError::TransferTimeout(Duration::ZERO));
                assert!(matches!(reply.await.expect("caller notified"), Err(NixlError::TransferTimeout(_))));
                // Both the transfer slot and the external budget permit remain held
                // while `Engine` retains `native` until native DMA completion.
                assert_eq!(limit.available_permits(), 0);
                assert_eq!(budget.available_permits(), 0);

                drop(native);
                assert_eq!(limit.available_permits(), 1);
                assert_eq!(budget.available_permits(), 1);
            });
    }

    #[test]
    fn client_window_checks_the_buffer_bounds() {
        let token = RdmaToken::from_headers("a", None, "dram:0:1000:100").expect("token");
        assert_eq!(token.role(), PeerRole::S3Client);
        assert_eq!(NixlServer::client_window(&token, 40, 60).expect("fits"), 1040);
        assert!(matches!(
            NixlServer::client_window(&token, 50, 60),
            Err(NixlError::TokenTooSmall {
                buffer: 100,
                needed: 110
            })
        ));
    }

    #[test]
    fn internode_token_requires_metadata_and_binds_signed_digest() {
        let raw_md = b"rustfs-peer-1:ib0";
        let encoded_md = base64_simd::STANDARD.encode_to_string(raw_md);
        let digest = [0x5a; 32];

        let token =
            RdmaToken::for_internode("rustfs-peer-1", &encoded_md, digest, "dram:0:0x1000:4096").expect("valid internode token");
        assert_eq!(token.role(), PeerRole::Internode);
        assert_eq!(token.expected_metadata_sha256, Some(digest));
        assert_eq!(token.metadata.as_deref(), Some(&raw_md[..]));

        assert!(RdmaToken::for_internode("rustfs-peer-1", "", digest, "dram:0:0x1000:4096").is_err());
        assert!(RdmaToken::for_internode("rustfs-peer-1", "   ", digest, "dram:0:0x1000:4096").is_err());
    }
}
