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

//! S3-over-RDMA GET through NVIDIA cuObject (`--features cuobject`).
//!
//! A GET carrying `x-amz-rdma-token` is served by the ordinary read path up to
//! the final byte stream; those bytes are staged in registered host memory and
//! RDMA-written into the client's buffer instead of streamed over HTTP. One
//! cuObject server exists per configured RDMA address; requests round-robin
//! over them. Everything before the body (authentication, range resolution,
//! decryption, decompression, erasure decode, bitrot verification) is shared
//! with the HTTP path, so the data is identical; only the last hop differs.

use crate::app::storage_api::object_usecase::io::DynReader;
use crate::app::storage_api::object_usecase::runtime::get_global_endpoints_opt;
#[cfg(not(feature = "nixl"))]
use crate::app::storage_api::object_usecase::runtime::global_rustfs_port;
use bytes::Bytes;
use http::HeaderMap;
use rustfs_config::{
    DEFAULT_ERASURE_SHARD_BYTES, DEFAULT_RUSTFS_CUOBJECT_GET_FANOUT, DEFAULT_RUSTFS_CUOBJECT_GET_FANOUT_BUDGET,
    DEFAULT_RUSTFS_CUOBJECT_GET_FANOUT_MIN_BYTES, DEFAULT_RUSTFS_CUOBJECT_INFLIGHT_WRITES,
    DEFAULT_RUSTFS_CUOBJECT_PUT_READ_AHEAD, DEFAULT_RUSTFS_CUOBJECT_SHARD_ARENA_BYTES, ENV_ERASURE_SHARD_BYTES,
    ENV_RUSTFS_CUOBJECT_GET_FANOUT, ENV_RUSTFS_CUOBJECT_GET_FANOUT_BUDGET, ENV_RUSTFS_CUOBJECT_GET_FANOUT_MIN_BYTES,
    ENV_RUSTFS_CUOBJECT_INFLIGHT_WRITES, ENV_RUSTFS_CUOBJECT_PUT_READ_AHEAD, ENV_RUSTFS_CUOBJECT_SHARD_ARENA_BYTES,
};
/// The transport this build moves bytes with: NIXL/UCX when the `nixl`
/// feature is on, otherwise NVIDIA cuObject. Both crates expose the same
/// surface, so the pipeline below is written once against these names.
#[cfg(feature = "nixl")]
pub(crate) mod transport {
    pub(crate) use rustfs_nixl::{
        ArenaRanges, MAX_RDMA_OP_BYTES, MAX_SG_RANGES, NIXL_AGENT_HEADER, NIXL_BUFFER_HEADER, NIXL_METADATA_HEADER,
        NixlError as Error, NixlServer as Server, RDMA_BYTES_TRANSFERRED_HEADER, RDMA_REPLY_HEADER, RdmaToken, RegisteredArena,
        StagingChunk, library_version,
    };
}
#[cfg(not(feature = "nixl"))]
pub(crate) mod transport {
    pub(crate) use rustfs_cuobject::{
        ArenaRanges, CuObjectError as Error, CuObjectServer as Server, MAX_RDMA_OP_BYTES, MAX_SG_RANGES,
        RDMA_BYTES_TRANSFERRED_HEADER, RDMA_REPLY_HEADER, RDMA_TOKEN_HEADER, RdmaToken, RegisteredArena, StagingChunk,
        library_version,
    };
}
use crate::app::storage_api::object_usecase::rdma::{RegisteredSlabArena, ShardBuf, ShardEmitter, install_shard_arena};
use rustfs_gateway_stream::Body;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result};
use rustfs_utils::{get_env_bool, get_env_opt_str, get_env_u64, get_env_usize};
use std::collections::VecDeque;
use std::io;
#[cfg(not(feature = "nixl"))]
use std::net::IpAddr;
use std::ops::Range;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWrite};
use tokio::task::JoinHandle;
use tracing::{info, warn};
use transport::{Error as CuObjectError, RegisteredArena, Server as CuObjectServer, StagingChunk};
pub(crate) use transport::{RDMA_BYTES_TRANSFERRED_HEADER, RDMA_REPLY_HEADER, RdmaToken};

const LOG_COMPONENT_OBJECT: &str = "object";
const LOG_SUBSYSTEM_CUOBJECT: &str = "cuobject";
const EVENT_CUOBJECT_SERVICE_STATE: &str = "cuobject_service_state";
const EVENT_CUOBJECT_GET_REJECTED: &str = "cuobject_get_rejected";
const STAGING_RESERVE_TIMEOUT: Duration = Duration::from_secs(30);

static SERVICE: OnceLock<Arc<CuObjectService>> = OnceLock::new();

pub(crate) struct CuObjectService {
    servers: Vec<Arc<CuObjectServer>>,
    /// Caps total staging chunks held across concurrent S3-over-RDMA requests
    /// when `RUSTFS_INTERNODE_DATA_TRANSPORT=nixl` shares the same pool, so
    /// outbound and inbound internode NIXL shard transfers always retain chunks.
    s3_chunk_permits: Option<Arc<tokio::sync::Semaphore>>,
    inflight_writes: usize,
    /// Staging chunks read ahead from the client per RDMA PUT body.
    put_read_ahead: usize,
    /// Segments one GET is split into on the server; 1 keeps the body sequential.
    get_fanout: usize,
    /// Smallest segment worth its own producer, in bytes.
    get_fanout_min_bytes: u64,
    /// Segment producers the node may run across all its cuObject GETs.
    get_fanout_budget: usize,
    /// Permits for the extra producers (beyond each GET's first) within that budget.
    get_fanout_permits: Arc<tokio::sync::Semaphore>,
    /// cuObject GETs currently open on this node, for the fair share.
    active_gets: Arc<AtomicUsize>,
    /// Registered memory the erasure decoder reads shards into, so GETs can
    /// RDMA-write data shards straight from the shard buffers (zero-copy emit).
    shard_arena: Option<Arc<RegisteredArena>>,
    next: AtomicUsize,
}

impl CuObjectService {
    fn pick_pool(&self) -> S3ChunkPool {
        let index = self.next.fetch_add(1, Ordering::Relaxed) % self.servers.len();
        S3ChunkPool {
            server: Arc::clone(&self.servers[index]),
            permits: self.s3_chunk_permits.clone(),
        }
    }
}

/// External S3-over-RDMA staging pool view over a [`CuObjectServer`], optionally
/// bounded by a node-wide semaphore so S3 requests cannot starve internode NIXL.
/// Any acquired budget permit is attached directly to [`StagingChunk`] so its
/// lifetime matches the physical DMA slot even across timeouts or cancellation.
#[derive(Clone)]
struct S3ChunkPool {
    server: Arc<CuObjectServer>,
    permits: Option<Arc<tokio::sync::Semaphore>>,
}

impl S3ChunkPool {
    fn server(&self) -> &Arc<CuObjectServer> {
        &self.server
    }

    fn chunk_bytes(&self) -> usize {
        self.server.chunk_bytes()
    }

    fn available_chunks(&self) -> usize {
        let server_avail = self.server.available_chunks();
        match &self.permits {
            Some(permits) => server_avail.min(permits.available_permits()),
            None => server_avail,
        }
    }

    fn try_reserve(&self) -> Option<StagingChunk> {
        let permit = match &self.permits {
            Some(permits) => Some(Arc::clone(permits).try_acquire_owned().ok()?),
            None => None,
        };
        let chunk = self.server.try_reserve()?;
        Some(match permit {
            Some(permit) => chunk.with_guard(Arc::new(permit)),
            None => chunk,
        })
    }

    async fn reserve(&self, timeout: Duration) -> Result<StagingChunk, CuObjectError> {
        if timeout.is_zero() {
            return self.try_reserve().ok_or(CuObjectError::PoolExhausted);
        }
        let started = Instant::now();
        let permit = match &self.permits {
            Some(permits) => Some(
                tokio::time::timeout(timeout, Arc::clone(permits).acquire_owned())
                    .await
                    .map_err(|_| CuObjectError::PoolExhausted)?
                    .map_err(|_| CuObjectError::PoolExhausted)?,
            ),
            None => None,
        };
        let remaining = timeout.saturating_sub(started.elapsed());
        let chunk = self.server.reserve(remaining).await?;
        Ok(match permit {
            Some(permit) => chunk.with_guard(Arc::new(permit)),
            None => chunk,
        })
    }

    async fn write_to_client_owned(
        &self,
        object: &str,
        token: &RdmaToken,
        remote_offset: u64,
        chunk: StagingChunk,
    ) -> Result<(u64, StagingChunk), CuObjectError> {
        self.server.write_to_client_owned(object, token, remote_offset, chunk).await
    }

    async fn read_from_client_owned(
        &self,
        object: &str,
        token: &RdmaToken,
        remote_offset: u64,
        len: usize,
        chunk: StagingChunk,
    ) -> Result<StagingChunk, CuObjectError> {
        self.server
            .read_from_client_owned(object, token, remote_offset, len, chunk)
            .await
    }
}

/// Partitions a node's staging pool (`pool_bytes / chunk_bytes`) across the
/// three concurrent layers that can share one [`CuObjectServer`]:
/// 1. External S3-over-RDMA (`s3_budget`, holds chunks across EC shard I/O),
/// 2. Outbound internode NIXL (`internode_outbound_budget`, waits on peer responder),
/// 3. Inbound internode NIXL responder (`total - s3_budget - internode_outbound_budget >= 1`).
fn partition_staging_pool_budgets(
    chunk_bytes: usize,
    pool_bytes: usize,
    s3_enabled: bool,
    internode_enabled: bool,
) -> io::Result<(Option<usize>, usize)> {
    if !internode_enabled {
        return Ok((None, 0));
    }
    let total_chunks = pool_bytes / chunk_bytes.max(1);
    let min_chunks = if s3_enabled { 3 } else { 2 };
    if total_chunks < min_chunks {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "staging pool holds {total_chunks} chunk(s), but internode NIXL{} requires at least {min_chunks} chunks to preserve responder headroom",
                if s3_enabled { " with S3-over-RDMA" } else { "" }
            ),
        ));
    }
    let responder_reserve = (total_chunks / 8).clamp(1, 4);
    if !s3_enabled {
        return Ok((None, total_chunks - responder_reserve));
    }
    let remaining = total_chunks - responder_reserve;
    let internode_outbound = (remaining / 3).max(1);
    let s3_budget = remaining - internode_outbound;
    Ok((Some(s3_budget), internode_outbound))
}

fn local_endpoint_hosts() -> Vec<String> {
    get_global_endpoints_opt()
        .map(|pools| {
            pools
                .as_ref()
                .iter()
                .flat_map(|pool| pool.endpoints.as_ref().iter())
                .filter(|endpoint| endpoint.is_local)
                .filter_map(|endpoint| endpoint.url.host_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(not(feature = "nixl"))]
fn is_active_mlx5_hca(infiniband_root: &std::path::Path, hca: &str) -> bool {
    let hca_dir = infiniband_root.join(hca);
    let is_mlx5 = hca.starts_with("mlx5_")
        || std::fs::read_link(hca_dir.join("device").join("driver"))
            .ok()
            .and_then(|target| target.file_name().map(|name| name == "mlx5_core"))
            .unwrap_or(false);
    if !is_mlx5 {
        return false;
    }
    let Ok(ports) = std::fs::read_dir(hca_dir.join("ports")) else {
        return false;
    };
    ports.flatten().any(|port| {
        std::fs::read_to_string(port.path().join("state"))
            .map(|state| state.contains("ACTIVE"))
            .unwrap_or(false)
    })
}

#[cfg(not(feature = "nixl"))]
fn interface_backed_by_cuobject_rdma(
    iface: &str,
    active_hcas: &std::collections::BTreeSet<String>,
    direct_netdevs: &std::collections::BTreeSet<String>,
    net_root: &std::path::Path,
) -> bool {
    if active_hcas.is_empty() {
        return false;
    }
    let mut queue = VecDeque::from([(iface.to_owned(), 0usize)]);
    let mut visited = std::collections::BTreeSet::new();
    while let Some((cur, depth)) = queue.pop_front() {
        if !visited.insert(cur.clone()) {
            continue;
        }
        if direct_netdevs.contains(&cur) {
            return true;
        }
        let cur_dir = net_root.join(&cur);
        if let Ok(entries) = std::fs::read_dir(cur_dir.join("device").join("infiniband"))
            && entries
                .flatten()
                .filter_map(|e| e.file_name().into_string().ok())
                .any(|hca| active_hcas.contains(&hca))
        {
            return true;
        }
        if depth >= 4 {
            continue;
        }
        if let Ok(entries) = std::fs::read_dir(&cur_dir) {
            for entry in entries.flatten() {
                if let Ok(name) = entry.file_name().into_string()
                    && let Some(lower) = name.strip_prefix("lower_")
                    && !lower.is_empty()
                {
                    queue.push_back((lower.to_owned(), depth + 1));
                }
            }
        }
        if let Ok(parent) = std::fs::read_to_string(cur_dir.join("parent")) {
            let parent = parent.trim();
            if !parent.is_empty() {
                queue.push_back((parent.to_owned(), depth + 1));
            }
        }
    }
    false
}

/// Filters auto-discovered local endpoint addresses to interfaces backed by an
/// active `mlx5` InfiniBand/RoCE device (required by `CUOBJ_PROTO_RDMA_DC_V1`),
/// so non-RDMA or non-DC cluster nodes skip `cuObject` and serve plain HTTP.
#[cfg(not(feature = "nixl"))]
fn filter_cuobject_rdma_addrs(
    candidates: &std::collections::BTreeSet<IpAddr>,
    iface_ips: &[(String, IpAddr)],
    infiniband_root: &std::path::Path,
    net_root: &std::path::Path,
) -> Vec<IpAddr> {
    if candidates.is_empty() {
        return Vec::new();
    }
    let mut active_hcas = std::collections::BTreeSet::new();
    let mut direct_netdevs = std::collections::BTreeSet::new();
    if let Ok(entries) = std::fs::read_dir(infiniband_root) {
        for entry in entries.flatten() {
            let Ok(hca) = entry.file_name().into_string() else {
                continue;
            };
            if !is_active_mlx5_hca(infiniband_root, &hca) {
                continue;
            }
            if let Ok(nets) = std::fs::read_dir(entry.path().join("device").join("net")) {
                for net in nets.flatten() {
                    if let Ok(ifname) = net.file_name().into_string() {
                        direct_netdevs.insert(ifname);
                    }
                }
            }
            active_hcas.insert(hca);
        }
    }
    if active_hcas.is_empty() {
        return Vec::new();
    }
    candidates
        .iter()
        .copied()
        .filter(|ip| {
            iface_ips
                .iter()
                .filter(|(_, addr)| addr == ip)
                .any(|(iface, _)| interface_backed_by_cuobject_rdma(iface, &active_hcas, &direct_netdevs, net_root))
        })
        .collect()
}

#[cfg(not(feature = "nixl"))]
async fn resolve_addrs() -> io::Result<Vec<IpAddr>> {
    use rustfs_config::ENV_RUSTFS_CUOBJECT_ADDRS;
    use std::collections::BTreeSet;

    let mut ips = BTreeSet::new();
    match get_env_opt_str(ENV_RUSTFS_CUOBJECT_ADDRS) {
        Some(raw) => {
            for entry in raw.split(',').map(str::trim).filter(|entry| !entry.is_empty()) {
                let ip: IpAddr = entry.parse().map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("{ENV_RUSTFS_CUOBJECT_ADDRS} entry {entry:?} is not an IP address"),
                    )
                })?;
                ips.insert(ip);
            }
            Ok(ips.into_iter().collect())
        }
        None => {
            for host in local_endpoint_hosts() {
                let host = host.trim_matches(|c| c == '[' || c == ']').to_owned();
                if let Ok(ip) = host.parse::<IpAddr>() {
                    if !ip.is_unspecified() && !ip.is_loopback() {
                        ips.insert(ip);
                    }
                    continue;
                }
                for addr in tokio::net::lookup_host((host.as_str(), global_rustfs_port())).await? {
                    if !addr.ip().is_loopback() {
                        ips.insert(addr.ip());
                    }
                }
            }
            if ips.is_empty() {
                return Ok(Vec::new());
            }
            let iface_ips = rustfs_utils::must_get_local_interface_ips()?;
            Ok(filter_cuobject_rdma_addrs(
                &ips,
                &iface_ips,
                std::path::Path::new("/sys/class/infiniband"),
                std::path::Path::new("/sys/class/net"),
            ))
        }
    }
}

/// Whether the S3-over-RDMA object surface of this build is switched on.
#[cfg(not(feature = "nixl"))]
fn s3_transport_enabled() -> bool {
    get_env_bool(rustfs_config::ENV_RUSTFS_CUOBJECT_ENABLE, rustfs_config::DEFAULT_RUSTFS_CUOBJECT_ENABLE)
}

#[cfg(feature = "nixl")]
fn s3_transport_enabled() -> bool {
    get_env_bool(rustfs_config::ENV_RUSTFS_NIXL_ENABLE, rustfs_config::DEFAULT_RUSTFS_NIXL_ENABLE)
}

#[cfg(not(feature = "nixl"))]
fn internode_nixl_enabled() -> bool {
    false
}

#[cfg(feature = "nixl")]
fn internode_nixl_enabled() -> bool {
    get_env_opt_str(rustfs_config::ENV_RUSTFS_INTERNODE_DATA_TRANSPORT)
        .is_some_and(|raw| raw.trim().eq_ignore_ascii_case(rustfs_config::INTERNODE_DATA_TRANSPORT_NIXL))
}

/// The transport servers of this node plus (control port, chunk bytes, pool
/// bytes) for the startup log; an empty list means the node has nowhere to
/// serve RDMA from and keeps serving over HTTP only.
#[cfg(not(feature = "nixl"))]
async fn build_servers() -> io::Result<(Vec<Arc<CuObjectServer>>, u16, usize, usize)> {
    use rustfs_config::{
        DEFAULT_RUSTFS_CUOBJECT_ASYNC_TRANSFERS, DEFAULT_RUSTFS_CUOBJECT_CHUNK_BYTES, DEFAULT_RUSTFS_CUOBJECT_NUM_DCIS,
        DEFAULT_RUSTFS_CUOBJECT_POOL_BYTES, DEFAULT_RUSTFS_CUOBJECT_PORT, ENV_RUSTFS_CUOBJECT_ASYNC_TRANSFERS,
        ENV_RUSTFS_CUOBJECT_CHUNK_BYTES, ENV_RUSTFS_CUOBJECT_NUM_DCIS, ENV_RUSTFS_CUOBJECT_POOL_BYTES, ENV_RUSTFS_CUOBJECT_PORT,
    };
    use rustfs_cuobject::CuObjectConfig;
    use rustfs_utils::get_env_u16;

    let config = CuObjectConfig {
        port: get_env_u16(ENV_RUSTFS_CUOBJECT_PORT, DEFAULT_RUSTFS_CUOBJECT_PORT),
        num_dcis: i32::try_from(get_env_usize(ENV_RUSTFS_CUOBJECT_NUM_DCIS, DEFAULT_RUSTFS_CUOBJECT_NUM_DCIS as usize))
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, format!("{ENV_RUSTFS_CUOBJECT_NUM_DCIS} is too large")))?,
        chunk_bytes: get_env_usize(ENV_RUSTFS_CUOBJECT_CHUNK_BYTES, DEFAULT_RUSTFS_CUOBJECT_CHUNK_BYTES),
        pool_bytes: get_env_usize(ENV_RUSTFS_CUOBJECT_POOL_BYTES, DEFAULT_RUSTFS_CUOBJECT_POOL_BYTES),
        async_transfers: get_env_bool(ENV_RUSTFS_CUOBJECT_ASYNC_TRANSFERS, DEFAULT_RUSTFS_CUOBJECT_ASYNC_TRANSFERS),
        ..CuObjectConfig::default()
    };
    if config.chunk_bytes == 0 || config.chunk_bytes > transport::MAX_RDMA_OP_BYTES || config.pool_bytes < config.chunk_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{ENV_RUSTFS_CUOBJECT_CHUNK_BYTES}/{ENV_RUSTFS_CUOBJECT_POOL_BYTES} are inconsistent"),
        ));
    }
    let addrs = resolve_addrs().await?;
    let mut servers = Vec::with_capacity(addrs.len());
    for addr in addrs {
        let config = config.clone();
        let server = tokio::task::spawn_blocking(move || CuObjectServer::new(addr, &config))
            .await
            .map_err(io::Error::other)?
            .map_err(|error| io::Error::other(format!("cuobject server on {addr}: {error}")))?;
        servers.push(server);
    }
    Ok((servers, config.port, config.chunk_bytes, config.pool_bytes))
}

/// One NIXL agent per node with the UCX backend; no address is needed, the
/// agent metadata carries every device.
#[cfg(feature = "nixl")]
async fn build_servers() -> io::Result<(Vec<Arc<CuObjectServer>>, u16, usize, usize)> {
    use rustfs_config::{
        DEFAULT_RUSTFS_NIXL_CHUNK_BYTES, DEFAULT_RUSTFS_NIXL_DEVICE_CHECK, DEFAULT_RUSTFS_NIXL_DEVICE_FLAP_WINDOW_MS,
        DEFAULT_RUSTFS_NIXL_DEVICE_MAX_LINK_DROPS, DEFAULT_RUSTFS_NIXL_MAX_INFLIGHT, DEFAULT_RUSTFS_NIXL_NUM_WORKERS,
        DEFAULT_RUSTFS_NIXL_POOL_BYTES, DEFAULT_RUSTFS_NIXL_TRANSFER_TIMEOUT_SECS, ENV_RUSTFS_NIXL_AGENT_NAME,
        ENV_RUSTFS_NIXL_CHUNK_BYTES, ENV_RUSTFS_NIXL_DEVICE_CHECK, ENV_RUSTFS_NIXL_DEVICE_FLAP_WINDOW_MS,
        ENV_RUSTFS_NIXL_DEVICE_MAX_LINK_DROPS, ENV_RUSTFS_NIXL_MAX_INFLIGHT, ENV_RUSTFS_NIXL_NUM_WORKERS,
        ENV_RUSTFS_NIXL_POOL_BYTES, ENV_RUSTFS_NIXL_TRANSFER_TIMEOUT_SECS, ENV_RUSTFS_NIXL_UCX_DEVICES,
    };
    use rustfs_nixl::NixlConfig;

    let agent_name = get_env_opt_str(ENV_RUSTFS_NIXL_AGENT_NAME).unwrap_or_else(|| {
        let host = local_endpoint_hosts().into_iter().next().unwrap_or_else(|| "node".to_owned());
        format!("rustfs-{}", host.trim_matches(|c| c == '[' || c == ']'))
    });
    let ucx_devices: Vec<String> = get_env_opt_str(ENV_RUSTFS_NIXL_UCX_DEVICES)
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|device| !device.is_empty())
        .map(str::to_owned)
        .collect();
    let ucx_devices = if get_env_bool(ENV_RUSTFS_NIXL_DEVICE_CHECK, DEFAULT_RUSTFS_NIXL_DEVICE_CHECK) {
        checked_nixl_devices(
            ucx_devices,
            get_env_u64(ENV_RUSTFS_NIXL_DEVICE_MAX_LINK_DROPS, DEFAULT_RUSTFS_NIXL_DEVICE_MAX_LINK_DROPS),
            Duration::from_millis(get_env_u64(
                ENV_RUSTFS_NIXL_DEVICE_FLAP_WINDOW_MS,
                DEFAULT_RUSTFS_NIXL_DEVICE_FLAP_WINDOW_MS,
            )),
        )
        .await?
    } else {
        ucx_devices
    };
    let config = NixlConfig {
        agent_name,
        ucx_devices,
        num_workers: u32::try_from(get_env_usize(ENV_RUSTFS_NIXL_NUM_WORKERS, DEFAULT_RUSTFS_NIXL_NUM_WORKERS as usize))
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, format!("{ENV_RUSTFS_NIXL_NUM_WORKERS} is too large")))?,
        chunk_bytes: get_env_usize(ENV_RUSTFS_NIXL_CHUNK_BYTES, DEFAULT_RUSTFS_NIXL_CHUNK_BYTES),
        pool_bytes: get_env_usize(ENV_RUSTFS_NIXL_POOL_BYTES, DEFAULT_RUSTFS_NIXL_POOL_BYTES),
        max_inflight: get_env_usize(ENV_RUSTFS_NIXL_MAX_INFLIGHT, DEFAULT_RUSTFS_NIXL_MAX_INFLIGHT),
        transfer_timeout: Duration::from_secs(
            get_env_u64(ENV_RUSTFS_NIXL_TRANSFER_TIMEOUT_SECS, DEFAULT_RUSTFS_NIXL_TRANSFER_TIMEOUT_SECS).max(1),
        ),
        ..NixlConfig::default()
    };
    if config.chunk_bytes == 0 || config.chunk_bytes > transport::MAX_RDMA_OP_BYTES || config.pool_bytes < config.chunk_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{ENV_RUSTFS_NIXL_CHUNK_BYTES}/{ENV_RUSTFS_NIXL_POOL_BYTES} are inconsistent"),
        ));
    }
    let (chunk_bytes, pool_bytes) = (config.chunk_bytes, config.pool_bytes);
    let server = tokio::task::spawn_blocking(move || CuObjectServer::new(&config))
        .await
        .map_err(io::Error::other)?
        .map_err(|error| io::Error::other(format!("nixl agent: {error}")))?;
    Ok((vec![server], 0, chunk_bytes, pool_bytes))
}

#[cfg(feature = "nixl")]
pub(crate) fn s3_rdma_service_running() -> bool {
    SERVICE.get().is_some()
}

#[cfg(feature = "nixl")]
pub(crate) fn s3_rdma_chunk_permits() -> Option<Arc<tokio::sync::Semaphore>> {
    SERVICE.get().and_then(|service| service.s3_chunk_permits.clone())
}

/// Starts the RDMA transport servers of this node when the S3 transport
/// (`RUSTFS_CUOBJECT_ENABLE` or `RUSTFS_NIXL_ENABLE`) or internode NIXL
/// (`RUSTFS_INTERNODE_DATA_TRANSPORT=nixl`) is enabled.
///
/// Invalid settings and server construction failures fail startup; a node
/// without RDMA addresses logs and serves GETs over HTTP only.
pub(crate) async fn init_cuobject_service() -> io::Result<()> {
    let s3_enabled = s3_transport_enabled();
    let internode_enabled = internode_nixl_enabled();
    if !s3_enabled && !internode_enabled {
        return Ok(());
    }
    let inflight_writes = get_env_usize(ENV_RUSTFS_CUOBJECT_INFLIGHT_WRITES, DEFAULT_RUSTFS_CUOBJECT_INFLIGHT_WRITES).max(1);
    let put_read_ahead = get_env_usize(ENV_RUSTFS_CUOBJECT_PUT_READ_AHEAD, DEFAULT_RUSTFS_CUOBJECT_PUT_READ_AHEAD).max(1);
    let get_fanout = get_env_usize(ENV_RUSTFS_CUOBJECT_GET_FANOUT, DEFAULT_RUSTFS_CUOBJECT_GET_FANOUT).max(1);
    let get_fanout_min_bytes =
        get_env_u64(ENV_RUSTFS_CUOBJECT_GET_FANOUT_MIN_BYTES, DEFAULT_RUSTFS_CUOBJECT_GET_FANOUT_MIN_BYTES);
    let get_fanout_budget = get_env_usize(ENV_RUSTFS_CUOBJECT_GET_FANOUT_BUDGET, DEFAULT_RUSTFS_CUOBJECT_GET_FANOUT_BUDGET)
        .min(tokio::sync::Semaphore::MAX_PERMITS);
    let (servers, port, chunk_bytes, pool_bytes) = build_servers().await?;
    if servers.is_empty() {
        info!(
            event = EVENT_CUOBJECT_SERVICE_STATE,
            component = LOG_COMPONENT_OBJECT,
            subsystem = LOG_SUBSYSTEM_CUOBJECT,
            state = "skipped",
            reason = "no_rdma_address",
            "rdma transport service not started: no local endpoint host or RUSTFS_CUOBJECT_ADDRS"
        );
        return Ok(());
    }
    let (s3_chunk_budget, internode_outbound_budget) =
        partition_staging_pool_budgets(chunk_bytes, pool_bytes, s3_enabled, internode_enabled)?;
    let shard_arena = if s3_enabled {
        install_cuobject_shard_arena(&servers).await?
    } else {
        None
    };
    #[cfg(feature = "nixl")]
    if internode_enabled {
        install_nixl_recv_pool(&servers, internode_outbound_budget)?;
    }
    #[cfg(not(feature = "nixl"))]
    let _ = internode_outbound_budget;
    let (major, minor) = transport::library_version();
    info!(
        event = EVENT_CUOBJECT_SERVICE_STATE,
        component = LOG_COMPONENT_OBJECT,
        subsystem = LOG_SUBSYSTEM_CUOBJECT,
        state = "started",
        s3_enabled,
        internode_enabled,
        server_count = servers.len(),
        port,
        chunk_bytes,
        pool_bytes,
        s3_chunk_budget = ?s3_chunk_budget,
        internode_outbound_budget,
        inflight_writes,
        put_read_ahead,
        get_fanout,
        get_fanout_min_bytes,
        get_fanout_budget,
        shard_arena_bytes = shard_arena.as_ref().map_or(0, |arena| arena.len()),
        library = format_args!("{major}.{minor}"),
        "s3-over-rdma transport service started"
    );
    #[cfg(feature = "nixl")]
    if let Some(server) = servers.first() {
        crate::storage::rpc::nixl_read::install_nixl_server(Arc::clone(server));
    }
    if s3_enabled {
        let _ = SERVICE.set(Arc::new(CuObjectService {
            servers,
            s3_chunk_permits: s3_chunk_budget.map(|budget| Arc::new(tokio::sync::Semaphore::new(budget))),
            inflight_writes,
            put_read_ahead,
            get_fanout,
            get_fanout_min_bytes,
            get_fanout_budget,
            get_fanout_permits: Arc::new(tokio::sync::Semaphore::new(get_fanout_budget)),
            active_gets: Arc::new(AtomicUsize::new(0)),
            shard_arena,
            next: AtomicUsize::new(0),
        }));
    }
    Ok(())
}

/// Registers the shard arena (`RUSTFS_CUOBJECT_SHARD_ARENA_BYTES`) with the
/// first server and installs it as the process-wide shard buffer source.
async fn install_cuobject_shard_arena(servers: &[Arc<CuObjectServer>]) -> io::Result<Option<Arc<RegisteredArena>>> {
    let bytes = get_env_usize(ENV_RUSTFS_CUOBJECT_SHARD_ARENA_BYTES, DEFAULT_RUSTFS_CUOBJECT_SHARD_ARENA_BYTES);
    let Some(server) = servers.first() else {
        return Ok(None);
    };
    if bytes == 0 {
        return Ok(None);
    }
    let block_len = match get_env_usize(ENV_ERASURE_SHARD_BYTES, DEFAULT_ERASURE_SHARD_BYTES) {
        0 => 4 * 1024 * 1024,
        shard => shard,
    };
    if bytes < block_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{ENV_RUSTFS_CUOBJECT_SHARD_ARENA_BYTES} is smaller than one shard block ({block_len} bytes)"),
        ));
    }
    let server = Arc::clone(server);
    // Registration pins the memory; keep it off the runtime threads.
    let arena = tokio::task::spawn_blocking(move || server.register_arena(bytes))
        .await
        .map_err(io::Error::other)?
        .map_err(|error| io::Error::other(format!("cuobject shard arena: {error}")))?;
    let slab = build_slab_arena(&arena, block_len);
    if !install_shard_arena(slab) {
        warn!(
            event = EVENT_CUOBJECT_SERVICE_STATE,
            component = LOG_COMPONENT_OBJECT,
            subsystem = LOG_SUBSYSTEM_CUOBJECT,
            state = "arena_already_installed",
            "cuobject shard arena not installed: another shard arena is active"
        );
        return Ok(None);
    }
    Ok(Some(arena))
}

/// Leaves out the RDMA devices that are down, slower than their peers, or flap
/// (a long drop history, or a drop during a short watch); `RUSTFS_NIXL_DEVICE_CHECK`. An empty list
/// means every device on the node. Fails when no device passes.
#[cfg(feature = "nixl")]
async fn checked_nixl_devices(candidates: Vec<String>, max_link_drops: u64, flap_window: Duration) -> io::Result<Vec<String>> {
    let check =
        tokio::task::spawn_blocking(move || rustfs_nixl::devices::check_system_devices(&candidates, max_link_drops, flap_window))
            .await
            .map_err(io::Error::other)?;
    let kept = check.kept.join(",");
    let excluded = check
        .excluded
        .iter()
        .map(|(device, reason)| format!("{device} ({reason})"))
        .collect::<Vec<_>>()
        .join(", ");
    if check.kept.is_empty() {
        tracing::error!(
            event = EVENT_CUOBJECT_SERVICE_STATE,
            component = LOG_COMPONENT_OBJECT,
            subsystem = LOG_SUBSYSTEM_CUOBJECT,
            state = "device_check",
            result = "failed",
            excluded = %excluded,
            "no healthy rdma device for the nixl agent"
        );
        return Err(io::Error::other(format!("no healthy RDMA device for NIXL; left out: {excluded}")));
    }
    if check.excluded.is_empty() {
        info!(
            event = EVENT_CUOBJECT_SERVICE_STATE,
            component = LOG_COMPONENT_OBJECT,
            subsystem = LOG_SUBSYSTEM_CUOBJECT,
            state = "device_check",
            result = "ok",
            kept = %kept,
            "nixl rdma devices checked"
        );
    } else {
        warn!(
            event = EVENT_CUOBJECT_SERVICE_STATE,
            component = LOG_COMPONENT_OBJECT,
            subsystem = LOG_SUBSYSTEM_CUOBJECT,
            state = "device_check",
            result = "degraded",
            kept = %kept,
            excluded = %excluded,
            "nixl rdma devices left out"
        );
    }
    Ok(check.kept)
}

/// Spare outbound permits kept free before pinning full-sized zero-copy chunks
/// inside idle `NixlChunkReader` state across parallel EC shard open barriers.
#[cfg(feature = "nixl")]
const NIXL_RECV_ZERO_COPY_HEADROOM: usize = 4;

/// Receive buffers for internode NIXL reads/writes: staging chunks of this node's
/// agent, bounded so outbound initiators always leave responder headroom for
/// inbound `read_file_nixl` / `write_file_nixl` handlers on tight pools.
#[cfg(feature = "nixl")]
struct NixlRecvPoolAdapter {
    server: Arc<CuObjectServer>,
    outbound_permits: Arc<tokio::sync::Semaphore>,
    metadata_base64: String,
    metadata_sha256_hex: String,
}

#[cfg(feature = "nixl")]
struct NixlRecvChunk {
    chunk: StagingChunk,
    zero_copy: bool,
}

#[cfg(feature = "nixl")]
impl crate::app::storage_api::object_usecase::rdma::NixlRecvBuffer for NixlRecvChunk {
    fn descriptor(&self) -> String {
        self.descriptor_for(self.chunk.capacity())
    }

    fn descriptor_for(&self, len: usize) -> String {
        format!("dram:0:{:#x}:{}", self.chunk.addr(), len.min(self.chunk.capacity()))
    }

    fn split_off(&mut self, at: usize) -> Option<Box<dyn crate::app::storage_api::object_usecase::rdma::NixlRecvBuffer>> {
        Some(Box::new(Self {
            chunk: self.chunk.split_off(at)?,
            zero_copy: self.zero_copy,
        }))
    }

    fn spare_mut(&mut self) -> &mut [u8] {
        // A reserved chunk starts empty, so its spare area is the whole chunk.
        self.chunk.spare_mut().unwrap_or(&mut [])
    }

    fn has_zero_copy_headroom(&self) -> bool {
        self.zero_copy
    }

    fn into_bytes(mut self: Box<Self>, len: usize) -> io::Result<bytes::Bytes> {
        self.chunk.clear();
        self.chunk.advance(len).map_err(io::Error::other)?;
        if self.zero_copy {
            // Healthy pool headroom captured at reservation time: hand the
            // registered chunk straight to the decoder with zero heap copy.
            return Ok(bytes::Bytes::from_owner(self.chunk));
        }
        // Tight pool fallback (`!has_zero_copy_headroom()` already capped the
        // chunk RPC to <= 1 MiB): copy out so the 16 MiB registered chunk and
        // its attached outbound permit return immediately across EC barriers.
        let staged = self.chunk.staged().map_err(io::Error::other)?;
        Ok(bytes::Bytes::copy_from_slice(staged))
    }
}

#[cfg(feature = "nixl")]
impl NixlRecvPoolAdapter {
    fn has_headroom(server: &CuObjectServer, permits: &tokio::sync::Semaphore) -> bool {
        permits.available_permits() > NIXL_RECV_ZERO_COPY_HEADROOM && server.available_chunks() > NIXL_RECV_ZERO_COPY_HEADROOM
    }
}

#[cfg(feature = "nixl")]
impl crate::app::storage_api::object_usecase::rdma::NixlRecvPool for NixlRecvPoolAdapter {
    fn agent_name(&self) -> &str {
        self.server.name()
    }

    fn metadata_base64(&self) -> &str {
        &self.metadata_base64
    }

    fn metadata_sha256_hex(&self) -> &str {
        &self.metadata_sha256_hex
    }

    fn chunk_bytes(&self) -> usize {
        self.server.chunk_bytes()
    }

    fn reserve(
        &self,
    ) -> futures::future::BoxFuture<'static, io::Result<Box<dyn crate::app::storage_api::object_usecase::rdma::NixlRecvBuffer>>>
    {
        let server = Arc::clone(&self.server);
        let permits = Arc::clone(&self.outbound_permits);
        Box::pin(async move {
            let started = Instant::now();
            let permit = tokio::time::timeout(STAGING_RESERVE_TIMEOUT, Arc::clone(&permits).acquire_owned())
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "nixl outbound staging budget timed out"))?
                .map_err(io::Error::other)?;
            let remaining = STAGING_RESERVE_TIMEOUT.saturating_sub(started.elapsed());
            let chunk = server
                .reserve(remaining)
                .await
                .map_err(io::Error::other)?
                .with_guard(Arc::new(permit));
            let zero_copy = Self::has_headroom(&server, &permits);
            Ok(Box::new(NixlRecvChunk { chunk, zero_copy })
                as Box<dyn crate::app::storage_api::object_usecase::rdma::NixlRecvBuffer>)
        })
    }

    fn try_reserve(&self) -> Option<Box<dyn crate::app::storage_api::object_usecase::rdma::NixlRecvBuffer>> {
        let permit = Arc::clone(&self.outbound_permits).try_acquire_owned().ok()?;
        let chunk = self.server.try_reserve()?.with_guard(Arc::new(permit));
        let zero_copy = Self::has_headroom(&self.server, &self.outbound_permits);
        Some(Box::new(NixlRecvChunk { chunk, zero_copy }))
    }

    fn low_headroom(&self) -> bool {
        !Self::has_headroom(&self.server, &self.outbound_permits)
    }
}

/// Lets internode reads/writes use this node's agent and staging pool
/// (`RUSTFS_INTERNODE_DATA_TRANSPORT=nixl`).
#[cfg(feature = "nixl")]
fn install_nixl_recv_pool(servers: &[Arc<CuObjectServer>], outbound_budget: usize) -> io::Result<()> {
    let Some(server) = servers.first() else {
        return Ok(());
    };
    let metadata = server
        .local_metadata()
        .map_err(|error| io::Error::other(format!("nixl agent metadata: {error}")))?;
    let adapter = NixlRecvPoolAdapter {
        server: Arc::clone(server),
        outbound_permits: Arc::new(tokio::sync::Semaphore::new(outbound_budget.max(1))),
        metadata_base64: base64_simd::STANDARD.encode_to_string(&metadata),
        metadata_sha256_hex: crate::storage::rpc::nixl_read::sha256_hex(&metadata),
    };
    crate::app::storage_api::object_usecase::rdma::install_nixl_recv_pool(Arc::new(adapter));
    Ok(())
}

/// Wraps the registered memory as a block arena. The arena owns a clone of
/// the registration, so the memory outlives every block handed out.
#[allow(unsafe_code)]
fn build_slab_arena(arena: &Arc<RegisteredArena>, block_len: usize) -> Arc<RegisteredSlabArena> {
    // SAFETY: `as_mut_ptr` addresses `len` bytes of host memory owned by the
    // registration, which the slab keeps alive through the boxed clone; the
    // slab hands out disjoint blocks of it.
    unsafe { RegisteredSlabArena::new(arena.as_mut_ptr(), arena.len(), block_len, arena.id(), Box::new(Arc::clone(arena))) }
}

/// The cuObject token: one opaque header from the client library.
#[cfg(not(feature = "nixl"))]
fn parse_rdma_token(headers: &HeaderMap) -> Option<Result<RdmaToken, CuObjectError>> {
    let raw = headers.get(transport::RDMA_TOKEN_HEADER)?.to_str().ok()?;
    Some(RdmaToken::parse(raw))
}

/// The NIXL token: agent name, optional agent metadata and the client buffer.
#[cfg(feature = "nixl")]
fn parse_rdma_token(headers: &HeaderMap) -> Option<Result<RdmaToken, CuObjectError>> {
    let agent = headers.get(transport::NIXL_AGENT_HEADER)?.to_str().ok()?;
    let buffer = headers.get(transport::NIXL_BUFFER_HEADER)?.to_str().ok()?;
    let metadata = headers
        .get(transport::NIXL_METADATA_HEADER)
        .and_then(|value| value.to_str().ok());
    Some(RdmaToken::from_headers(agent, metadata, buffer))
}

/// The parsed RDMA token of a GET that must be served over RDMA.
///
/// Returns `None` when the header is absent, the service is not running, or
/// the token is malformed; in the last two cases the response carries no
/// `x-amz-rdma-reply`, which the client reads as "declined".
pub(crate) fn rdma_token_for_request(headers: &HeaderMap) -> Option<RdmaToken> {
    SERVICE.get()?;
    match parse_rdma_token(headers)? {
        Ok(token) => Some(token),
        Err(error) => {
            warn!(
                event = EVENT_CUOBJECT_GET_REJECTED,
                component = LOG_COMPONENT_OBJECT,
                subsystem = LOG_SUBSYSTEM_CUOBJECT,
                result = "declined",
                reason = "token_malformed",
                error = %error,
                "cuobject get declined"
            );
            None
        }
    }
}

fn transfer_error(context: &str, error: CuObjectError) -> S3Error {
    if matches!(error, CuObjectError::TokenTooSmall { .. }) {
        return S3Error::with_message(S3ErrorCode::InvalidRange, error.to_string());
    }
    S3Error::with_message(S3ErrorCode::InternalError, format!("rdma get {context}: {error}"))
}

/// Pipelines RDMA writes behind the decode stream: up to `inflight` staging
/// chunks are filled and written concurrently, writes complete in issue order,
/// and the first failure aborts the GET.
struct WritePipeline {
    pool: S3ChunkPool,
    object: String,
    token: RdmaToken,
    free: Vec<StagingChunk>,
    writes: VecDeque<JoinHandle<Result<(u64, StagingChunk), CuObjectError>>>,
    issued: u64,
    moved: u64,
}

impl WritePipeline {
    async fn new(pool: S3ChunkPool, object: String, token: RdmaToken, inflight: usize) -> S3Result<Self> {
        // The first chunk must be reserved; extra chunks are best effort so a
        // busy pool degrades to a shallower pipeline instead of failing the GET.
        let mut free = vec![
            pool.reserve(STAGING_RESERVE_TIMEOUT)
                .await
                .map_err(|error| transfer_error("staging", error))?,
        ];
        while free.len() < inflight {
            match pool.reserve(Duration::ZERO).await {
                Ok(chunk) => free.push(chunk),
                Err(_) => break,
            }
        }
        Ok(Self {
            pool,
            object,
            token,
            free,
            writes: VecDeque::new(),
            issued: 0,
            moved: 0,
        })
    }

    /// Returns an empty chunk, waiting for the oldest write when none is free.
    async fn take(&mut self) -> S3Result<StagingChunk> {
        if self.free.is_empty() {
            self.reap_oldest().await?;
        }
        Ok(self.free.pop().expect("a chunk is free after reaping"))
    }

    /// Starts the RDMA write of `chunk` at the next client offset.
    fn submit(&mut self, chunk: StagingChunk) {
        if chunk.is_empty() {
            self.free.push(chunk);
            return;
        }
        let len = chunk.len() as u64;
        let offset = self.issued;
        self.issued += len;
        let pool = self.pool.clone();
        let object = self.object.clone();
        let token = self.token.clone();
        // The blocking write owns the chunk until the DMA completes, so neither a
        // cancelled task nor an aborted pipeline can return the slot early.
        self.writes.push_back(tokio::spawn(
            async move { pool.write_to_client_owned(&object, &token, offset, chunk).await },
        ));
    }

    async fn reap_oldest(&mut self) -> S3Result<()> {
        let Some(handle) = self.writes.pop_front() else {
            return Ok(());
        };
        let (written, mut chunk) = handle
            .await
            .map_err(|error| S3Error::with_message(S3ErrorCode::InternalError, format!("rdma get write task: {error}")))?
            .map_err(|error| transfer_error("write", error))?;
        self.moved += written;
        chunk.clear();
        self.free.push(chunk);
        Ok(())
    }

    /// Waits for every outstanding write; returns the bytes moved.
    /// On failure, drains all remaining writes before returning the first error
    /// so no DMA remains in flight when an HTTP error response reaches the client.
    async fn finish(mut self) -> S3Result<u64> {
        let mut first_error: Option<S3Error> = None;
        while !self.writes.is_empty() {
            match self.reap_oldest().await {
                Ok(()) => {
                    if first_error.is_some() {
                        self.free.clear();
                    }
                }
                Err(error) => {
                    self.free.clear();
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(self.moved)
    }

    /// Waits for the outstanding writes on error. Their DMAs cannot be
    /// cancelled, and each chunk is released only when its write returns, so
    /// draining here is what keeps a staging slot from being reused while the
    /// NIC still reads it; results are ignored because the GET already failed.
    async fn abort(&mut self) {
        self.free.clear();
        for handle in self.writes.drain(..) {
            let _ = handle.await;
        }
    }
}

/// Streams the response into staging chunks, submitting each full chunk to the
/// write pipeline so decoding keeps running while earlier chunks are written.
async fn fill_pipeline(
    pipeline: &mut WritePipeline,
    stream: DynReader,
    buffered_body: Option<Bytes>,
    expected: u64,
) -> S3Result<()> {
    let mut chunk = pipeline.take().await?;
    match buffered_body {
        Some(bytes) => {
            let mut rest = &bytes[..];
            while !rest.is_empty() {
                let take = rest.len().min(chunk.capacity() - chunk.len());
                chunk
                    .append(&rest[..take])
                    .map_err(|error| transfer_error("staging", error))?;
                rest = &rest[take..];
                if chunk.is_full() {
                    pipeline.submit(chunk);
                    chunk = pipeline.take().await?;
                }
            }
        }
        None => {
            let mut stream = stream;
            // Stop at the committed response length: readers may be unbounded.
            let mut remaining = expected;
            while remaining > 0 {
                let spare = chunk.spare_mut().map_err(|error| transfer_error("staging", error))?;
                let want = spare.len().min(usize::try_from(remaining).unwrap_or(usize::MAX));
                let read = stream
                    .read(&mut spare[..want])
                    .await
                    .map_err(|error| transfer_error("read", CuObjectError::Source(error)))?;
                if read == 0 {
                    break;
                }
                chunk.advance(read).map_err(|error| transfer_error("staging", error))?;
                remaining -= read as u64;
                if chunk.is_full() {
                    pipeline.submit(chunk);
                    chunk = pipeline.take().await?;
                }
            }
        }
    }
    pipeline.submit(chunk);
    Ok(())
}

/// Moves the response bytes into the client's buffer; returns the payload byte count.
pub(crate) async fn serve_get_over_rdma(
    stream: DynReader,
    buffered_body: Option<Bytes>,
    response_content_length: i64,
    bucket: &str,
    key: &str,
    token: &RdmaToken,
) -> S3Result<u64> {
    let service = SERVICE
        .get()
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::NotImplemented, "rdma get is not enabled"))?;
    let expected = u64::try_from(response_content_length).unwrap_or(0);
    if expected > token.buffer_len {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidRange,
            format!(
                "rdma token buffer ({} bytes) is smaller than the response ({expected} bytes)",
                token.buffer_len
            ),
        ));
    }
    if expected == 0 {
        rustfs_io_metrics::record_get_object_stage_duration(super::GET_OBJECT_STAGE_PATH_S3_HANDLER, "rdma_transfer", 0.0);
        return Ok(0);
    }
    let pool = service.pick_pool();
    let started = Instant::now();
    let object = format!("{bucket}/{key}");
    let mut pipeline = WritePipeline::new(pool, object, token.clone(), service.inflight_writes).await?;
    let moved = match fill_pipeline(&mut pipeline, stream, buffered_body, expected).await {
        Ok(()) => pipeline.finish().await?,
        Err(error) => {
            pipeline.abort().await;
            return Err(error);
        }
    };
    if moved != expected {
        return Err(S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("rdma get moved {moved} of {expected} bytes"),
        ));
    }
    rustfs_io_metrics::record_get_object_stage_duration(
        super::GET_OBJECT_STAGE_PATH_S3_HANDLER,
        "rdma_transfer",
        started.elapsed().as_secs_f64(),
    );
    Ok(moved)
}

type StagedRead = JoinHandle<Result<StagingChunk, CuObjectError>>;

struct PutReads {
    pool: S3ChunkPool,
    object: String,
    token: RdmaToken,
    next_offset: u64,
    read_ahead: usize,
    pending: VecDeque<StagedRead>,
}

impl PutReads {
    fn enqueue(&mut self, chunk: StagingChunk) {
        let offset = self.next_offset;
        let len = (self.token.buffer_len - offset).min(self.pool.chunk_bytes() as u64) as usize;
        self.next_offset += len as u64;
        let pool = self.pool.clone();
        let object = self.object.clone();
        let token = self.token.clone();
        self.pending.push_back(tokio::spawn(async move {
            pool.read_from_client_owned(&object, &token, offset, len, chunk).await
        }));
    }

    // Reserve in offset order. Later reads can use available slots but never
    // hold staging memory ahead of an earlier range that still needs a slot.
    fn prefetch(&mut self) {
        while self.pending.len() < self.read_ahead && self.next_offset < self.token.buffer_len {
            let Some(chunk) = self.pool.try_reserve() else { break };
            self.enqueue(chunk);
        }
    }

    async fn next(&mut self) -> io::Result<Option<StagingChunk>> {
        if self.pending.is_empty() && self.next_offset < self.token.buffer_len {
            let chunk = self.pool.reserve(STAGING_RESERVE_TIMEOUT).await.map_err(io::Error::other)?;
            self.enqueue(chunk);
        }
        self.prefetch();
        let Some(read) = self.pending.pop_front() else { return Ok(None) };
        let wait_started = rustfs_io_metrics::put_stage_timer();
        let chunk = read
            .await
            .map_err(|error| io::Error::other(format!("rdma put read task: {error}")))?
            .map_err(|error| io::Error::other(format!("rdma put read: {error}")))?;
        rustfs_io_metrics::record_put_object_stage_duration_from("rdma_put_body_wait", wait_started);
        Ok(Some(chunk))
    }
}

/// Builds the streaming body for a PUT whose bytes live in the client's RDMA
/// buffer (`x-amz-rdma-token`, empty HTTP body). The object length is the
/// token's buffer length. Returns the body and that length.
///
/// Each completed frame owns its staging chunk until the consumer releases it.
pub(crate) fn rdma_put_body(bucket: &str, key: &str, token: &RdmaToken) -> S3Result<(Body, u64)> {
    let service = SERVICE
        .get()
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::NotImplemented, "rdma put is not enabled"))?;
    let pool = service.pick_pool();
    let read_ahead = service.put_read_ahead;
    let total = token.buffer_len;
    let length = usize::try_from(total).map_err(|_| S3Error::with_message(S3ErrorCode::EntityTooLarge, "rdma put too large"))?;
    let reads = PutReads {
        pool,
        object: format!("{bucket}/{key}"),
        token: token.clone(),
        next_offset: 0,
        read_ahead,
        pending: VecDeque::new(),
    };
    let stream = futures::stream::try_unfold(reads, move |mut reads| async move {
        let Some(chunk) = reads.next().await? else { return Ok(None) };
        Ok::<_, io::Error>(Some((Bytes::from_owner(chunk), reads)))
    });
    Ok((super::native_body::from_io_stream_with_length(stream, Some(length)), total))
}

/// State shared by the segment writers of one RDMA GET: the server, the
/// client token, the GET's staging chunks (free list), and the segments that
/// were opened, so the handler can finish or abort all of them.
struct SinkShared {
    pool: S3ChunkPool,
    object: String,
    token: RdmaToken,
    inflight_writes: usize,
    free: std::sync::Mutex<Vec<StagingChunk>>,
    /// Segments waiting for a chunk; woken as chunks return or the sink aborts.
    waiters: std::sync::Mutex<Vec<std::task::Waker>>,
    segments: std::sync::Mutex<Vec<Arc<std::sync::Mutex<SegmentState>>>>,
    /// Set once the GET aborts or any segment RDMA write fails; prevents any
    /// further one-sided RDMA submissions into client memory.
    aborted: AtomicBool,
    terminal_error: std::sync::Mutex<Option<String>>,
    terminal_s3_error: std::sync::Mutex<Option<S3Error>>,
    /// The shard arena registered with this sink's server, if any: data shards
    /// read into it are RDMA-written in place instead of through staging.
    arena: Option<Arc<RegisteredArena>>,
}

/// Wakes any parked sibling segments when a spawned DMA write task exits.
struct WakeOnDrop(Arc<SinkShared>);

impl Drop for WakeOnDrop {
    fn drop(&mut self) {
        self.0.wake_waiters();
    }
}

impl SinkShared {
    fn lock_free(&self) -> std::sync::MutexGuard<'_, Vec<StagingChunk>> {
        self.free.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn lock_segments(&self) -> std::sync::MutexGuard<'_, Vec<Arc<std::sync::Mutex<SegmentState>>>> {
        self.segments.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Acquire)
    }

    fn fail(&self, message: impl Into<String>) {
        let mut slot = self.terminal_error.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if slot.is_none() {
            *slot = Some(message.into());
        }
        drop(slot);
        let drained = {
            let mut free = self.lock_free();
            self.aborted.store(true, Ordering::Release);
            std::mem::take(&mut *free)
        };
        drop(drained);
        self.wake_waiters();
    }

    fn fail_write(&self, error: CuObjectError) -> CuObjectError {
        let message = format!("rdma get write: {error}");
        let s3_err = if matches!(error, CuObjectError::TokenTooSmall { .. }) {
            S3Error::with_message(S3ErrorCode::InvalidRange, error.to_string())
        } else {
            S3Error::with_message(S3ErrorCode::InternalError, format!("rdma write failed: {error}"))
        };
        let mut s3_slot = self.terminal_s3_error.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if s3_slot.is_none() {
            *s3_slot = Some(s3_err);
        }
        drop(s3_slot);
        self.fail(message);
        error
    }

    fn take_terminal_s3_error(&self) -> Option<S3Error> {
        self.terminal_s3_error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
    }

    fn check_healthy(&self) -> io::Result<()> {
        if !self.is_aborted() {
            return Ok(());
        }
        let msg = self
            .terminal_error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
            .unwrap_or_else(|| "rdma get sink aborted".to_owned());
        Err(io::Error::other(msg))
    }

    /// Opens a segment whose first byte lands at `remote_offset` in the client buffer.
    fn open_segment(self: &Arc<Self>, remote_offset: u64) -> StagingSink {
        let state = Arc::new(std::sync::Mutex::new(SegmentState {
            current: None,
            writes: VecDeque::new(),
            issued: remote_offset,
            moved: 0,
            pending: Vec::new(),
            pending_ranges: Vec::new(),
        }));
        self.lock_segments().push(Arc::clone(&state));
        StagingSink {
            shared: Arc::clone(self),
            state,
        }
    }

    /// Opens a segment as the writer handed to the storage layer: the staging
    /// stream, plus the zero-copy shard emitter when the arena is available.
    fn open_segment_writer(
        self: &Arc<Self>,
        remote_offset: u64,
    ) -> crate::app::storage_api::object_usecase::StorageGetObjectSinkWriter {
        let sink = self.open_segment(remote_offset);
        match &self.arena {
            Some(arena) => {
                let emitter = StagingShardEmitter {
                    shared: Arc::clone(self),
                    state: Arc::clone(&sink.state),
                    arena: Arc::clone(arena),
                };
                crate::app::storage_api::object_usecase::StorageGetObjectSinkWriter::with_emitter(
                    Box::new(sink),
                    Box::new(emitter),
                )
            }
            None => crate::app::storage_api::object_usecase::StorageGetObjectSinkWriter::new(Box::new(sink)),
        }
    }

    /// Reserves up to `count` more chunks from the pool without waiting.
    fn top_up(&self, count: usize) {
        if count == 0 || self.is_aborted() {
            return;
        }
        let mut reserved = Vec::with_capacity(count);
        for _ in 0..count {
            if self.is_aborted() {
                return;
            }
            match self.pool.try_reserve() {
                Some(chunk) => reserved.push(chunk),
                None => break,
            }
        }
        if reserved.is_empty() {
            return;
        }
        let mut free = self.lock_free();
        if self.is_aborted() {
            drop(free);
            drop(reserved);
            return;
        }
        free.extend(reserved);
    }

    /// Returns a chunk to `free` while checking `aborted` under the free-list
    /// lock so a late return after `fail()` drops straight back to the pool.
    fn return_chunk(&self, mut chunk: StagingChunk) {
        let mut free = self.lock_free();
        if self.is_aborted() {
            drop(free);
            drop(chunk);
            return;
        }
        chunk.clear();
        free.push(chunk);
    }

    /// Returns a chunk to the GET's free list (or drops it immediately back to
    /// the global pool once aborted) and wakes waiting segments.
    fn release(&self, chunk: StagingChunk) {
        self.return_chunk(chunk);
        self.wake_waiters();
    }

    fn wake_waiters(&self) {
        let waiters = std::mem::take(&mut *self.waiters.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
        for waker in waiters {
            waker.wake();
        }
    }

    fn park(&self, cx: &Context<'_>) {
        let mut waiters = self.waiters.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if !waiters.iter().any(|waker| waker.will_wake(cx.waker())) {
            waiters.push(cx.waker().clone());
        }
    }
}

/// An in-flight RDMA write of a segment returning the confirmed byte count.
type SegmentWrite = JoinHandle<Result<u64, CuObjectError>>;

/// One segment of the body: the erasure decoder writes decoded bytes straight
/// into cuObject staging chunks (no duplex pipe, no consumer copy), full chunks
/// are RDMA-written on their own tasks at the segment's running offset.
struct SegmentState {
    current: Option<StagingChunk>,
    /// In-flight RDMA writes in submission order; staged writes return their
    /// chunk directly to `SinkShared` on task completion so sibling segments
    /// never wait for this segment's `JoinHandle` to be polled.
    writes: VecDeque<SegmentWrite>,
    /// Client-buffer offset of the next byte this segment stages.
    issued: u64,
    /// Bytes confirmed written by reaped writes.
    moved: u64,
    /// Data shards taken by the emitter and not yet submitted: one
    /// scatter-gather RDMA write carries a whole stripe's worth.
    pending: Vec<ShardBuf>,
    /// `(arena offset, len)` of each pending shard's bytes, in stream order.
    pending_ranges: Vec<(usize, usize)>,
}

impl SegmentState {
    /// Submits the pending shards as one scatter-gather write.
    fn submit_pending(&mut self, shared: &Arc<SinkShared>) {
        if self.pending.is_empty() {
            return;
        }
        if shared.is_aborted() {
            self.pending.clear();
            self.pending_ranges.clear();
            return;
        }
        let Some(arena) = shared.arena.as_ref() else {
            self.pending.clear();
            self.pending_ranges.clear();
            return;
        };
        let shards = std::mem::take(&mut self.pending);
        let ranges = std::mem::take(&mut self.pending_ranges);
        let len: usize = ranges.iter().map(|(_, len)| *len).sum();
        let remote_offset = self.issued;
        self.issued += len as u64;
        let server = Arc::clone(shared.pool.server());
        let object = shared.object.clone();
        let token = shared.token.clone();
        let source = transport::ArenaRanges {
            arena: Arc::clone(arena),
            ranges,
        };
        let shared_for_task = Arc::clone(shared);
        self.writes.push_back(tokio::spawn(async move {
            let _wake = WakeOnDrop(Arc::clone(&shared_for_task));
            let started = std::time::Instant::now();
            let result = match server
                .write_to_client_sg_owned(&object, &token, remote_offset, source, shards)
                .await
            {
                Ok((moved, _shards)) => Ok(moved),
                Err(error) => Err(shared_for_task.fail_write(error)),
            };
            record_emit_write_latency(len, started.elapsed(), "write_zero_copy");
            result
        }));
    }

    fn submit_current(&mut self, shared: &Arc<SinkShared>) {
        let Some(chunk) = self.current.take() else {
            return;
        };
        if chunk.is_empty() || shared.is_aborted() {
            shared.release(chunk);
            return;
        }
        let len = chunk.len() as u64;
        let offset = self.issued;
        self.issued += len;
        let pool = shared.pool.clone();
        let object = shared.object.clone();
        let token = shared.token.clone();
        let shared_for_task = Arc::clone(shared);
        self.writes.push_back(tokio::spawn(async move {
            let _wake = WakeOnDrop(Arc::clone(&shared_for_task));
            let started = std::time::Instant::now();
            let result = match pool.write_to_client_owned(&object, &token, offset, chunk).await {
                Ok((moved, chunk)) => {
                    shared_for_task.return_chunk(chunk);
                    Ok(moved)
                }
                Err(error) => Err(shared_for_task.fail_write(error)),
            };
            record_emit_write_latency(len as usize, started.elapsed(), "write_staging");
            result
        }));
    }

    /// Polls the oldest write and records its confirmed byte count.
    fn poll_reap_oldest(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let Some(handle) = self.writes.front_mut() else {
            return Poll::Ready(Ok(()));
        };
        match Pin::new(handle).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(joined) => {
                self.writes.pop_front();
                let written = joined
                    .map_err(|error| io::Error::other(format!("rdma get write task: {error}")))?
                    .map_err(|error| io::Error::other(format!("rdma get write: {error}")))?;
                self.moved += written;
                Poll::Ready(Ok(()))
            }
        }
    }

    fn drain_ready_writes(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        while !self.writes.is_empty() {
            match self.poll_reap_oldest(cx) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(error)) => return Err(error),
                Poll::Pending => break,
            }
        }
        Ok(())
    }

    fn poll_backpressure(&mut self, shared: &SinkShared, max_inflight: usize, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.drain_ready_writes(cx)?;
        shared.check_healthy()?;
        if self.writes.len() < max_inflight.max(1) {
            return Poll::Ready(Ok(()));
        }
        shared.park(cx);
        shared.check_healthy()?;
        self.drain_ready_writes(cx)?;
        if self.writes.len() < max_inflight.max(1) {
            return Poll::Ready(Ok(()));
        }
        Poll::Pending
    }
}

/// The writer half handed to the storage layer through the GET options (one
/// per segment; the sequential sink is the segment at offset 0).
/// Stage path and buckets for one zero-copy RDMA write (submit to completion),
/// recorded through the GET stage summary so the distribution under load is
/// visible next to the decode-loop stages.
const EMIT_STAGE_PATH: &str = "cuobject_emit";

fn record_emit_write_latency(bytes: usize, elapsed: std::time::Duration, path: &'static str) {
    let secs = elapsed.as_secs_f64();
    // One stage per emit path, so the summary shows how many writes went out
    // straight from the shard arena and how many through the staging copy.
    rustfs_io_metrics::record_get_object_stage_duration(EMIT_STAGE_PATH, path, secs);
    let bucket = match elapsed.as_millis() {
        0..=1 => "write_le_1ms",
        2..=5 => "write_le_5ms",
        6..=20 => "write_le_20ms",
        21..=50 => "write_le_50ms",
        _ => "write_gt_50ms",
    };
    rustfs_io_metrics::record_get_object_stage_duration(EMIT_STAGE_PATH, "write_total", secs);
    rustfs_io_metrics::record_get_object_stage_duration(EMIT_STAGE_PATH, bucket, secs);
    // Bytes per write as a stage whose "duration" is the byte count, so the
    // summary shows the average write size next to its latency.
    rustfs_io_metrics::record_get_object_stage_duration(EMIT_STAGE_PATH, "write_bytes", bytes as f64);
}

pub(crate) struct StagingSink {
    shared: Arc<SinkShared>,
    state: Arc<std::sync::Mutex<SegmentState>>,
}

/// The handler's half: finishes or aborts the transfer after the producer ends.
pub(crate) struct StagingSinkHandle {
    sink: crate::app::storage_api::object_usecase::StorageGetObjectSink,
    shared: Arc<SinkShared>,
    /// Node-wide fan-out permits held for the GET's lifetime (one per extra segment).
    _fanout_permits: Option<tokio::sync::OwnedSemaphorePermit>,
    /// Counts this GET as active for the fair share until the handle is dropped.
    _active: ActiveGetGuard,
    /// Set once `finish` or `abort` has drained all segments cleanly.
    completed: bool,
}

/// Decrements the node's active cuObject GET count on drop.
struct ActiveGetGuard(Arc<AtomicUsize>);

impl Drop for ActiveGetGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

fn lock_segment(state: &std::sync::Mutex<SegmentState>) -> std::sync::MutexGuard<'_, SegmentState> {
    state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl AsyncWrite for StagingSink {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        if let Err(error) = self.shared.check_healthy() {
            return Poll::Ready(Err(error));
        }
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let shared = Arc::clone(&self.shared);
        let mut state = lock_segment(&self.state);
        if let Err(error) = shared.check_healthy() {
            return Poll::Ready(Err(error));
        }
        // Shards taken before these bytes go out first so the order is kept.
        state.submit_pending(&shared);
        if state.current.is_none() {
            if let Err(error) = state.drain_ready_writes(cx) {
                return Poll::Ready(Err(error));
            }
            if let Err(error) = shared.check_healthy() {
                return Poll::Ready(Err(error));
            }
            let max_inflight = shared.inflight_writes.max(1);
            let mut chunk = if state.writes.len() < max_inflight {
                shared.lock_free().pop().or_else(|| shared.pool.try_reserve())
            } else {
                None
            };
            if chunk.is_none() {
                shared.park(cx);
                // Re-check terminal health, own in-flight writes (registering
                // `cx.waker()` on `writes.front_mut()`), and free pool chunks
                // after parking so no completion or failure can lose our wakeup.
                if let Err(error) = shared.check_healthy() {
                    return Poll::Ready(Err(error));
                }
                if let Err(error) = state.drain_ready_writes(cx) {
                    return Poll::Ready(Err(error));
                }
                if state.writes.len() < max_inflight {
                    chunk = shared.lock_free().pop().or_else(|| shared.pool.try_reserve());
                }
                if chunk.is_none() {
                    return Poll::Pending;
                }
            }
            state.current = chunk;
        }
        let chunk = state.current.as_mut().expect("a current chunk was just installed");
        let spare = chunk.spare_mut().map_err(io::Error::other)?;
        let n = spare.len().min(buf.len());
        spare[..n].copy_from_slice(&buf[..n]);
        chunk.advance(n).map_err(io::Error::other)?;
        if chunk.is_full() {
            state.submit_current(&shared);
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Err(error) = self.shared.check_healthy() {
            return Poll::Ready(Err(error));
        }
        let shared = Arc::clone(&self.shared);
        let mut state = lock_segment(&self.state);
        if let Err(error) = shared.check_healthy() {
            return Poll::Ready(Err(error));
        }
        state.submit_pending(&shared);
        state.submit_current(&shared);
        Poll::Ready(Ok(()))
    }
}

impl Drop for StagingSink {
    fn drop(&mut self) {
        // Never submit one-sided RDMA writes from `Drop`: successful producers
        // flush explicitly through `poll_shutdown`, whereas an errored or
        // cancelled producer drops its writer and must only return unsubmitted
        // local buffers without touching client memory.
        let mut state = lock_segment(&self.state);
        state.pending.clear();
        state.pending_ranges.clear();
        if let Some(chunk) = state.current.take() {
            self.shared.release(chunk);
        }
    }
}

/// Batched zero-copy writes in flight per segment before the emitter applies
/// backpressure (one write per stripe, or per `MAX_SG_RANGES` shards).
const MAX_INFLIGHT_SHARD_WRITES: usize = 4;

/// The zero-copy half of a segment writer: takes data shards that live in the
/// registered shard arena and RDMA-writes them in place, in stream order with
/// the bytes staged through the segment's [`StagingSink`].
struct StagingShardEmitter {
    shared: Arc<SinkShared>,
    state: Arc<std::sync::Mutex<SegmentState>>,
    arena: Arc<RegisteredArena>,
}

impl ShardEmitter for StagingShardEmitter {
    fn poll_emit_shard(
        &mut self,
        cx: &mut Context<'_>,
        shard: &mut Option<ShardBuf>,
        range: Range<usize>,
    ) -> Poll<io::Result<bool>> {
        if let Err(error) = self.shared.check_healthy() {
            return Poll::Ready(Err(error));
        }
        let Some(block) = shard.as_ref().and_then(ShardBuf::arena_block) else {
            return Poll::Ready(Ok(false));
        };
        if block.registration_id() != self.arena.id() || range.end > block.len() || range.start > range.end {
            return Poll::Ready(Ok(false));
        }
        let len = range.end - range.start;
        if len == 0 {
            shard.take();
            return Poll::Ready(Ok(true));
        }
        let local_offset = block.offset() + range.start;
        let shared = Arc::clone(&self.shared);
        let mut state = lock_segment(&self.state);
        if let Err(error) = shared.check_healthy() {
            return Poll::Ready(Err(error));
        }
        if state.pending.len() >= transport::MAX_SG_RANGES {
            // The batch is full: submit it (with backpressure) before taking more.
            match state.poll_backpressure(&shared, MAX_INFLIGHT_SHARD_WRITES, cx) {
                Poll::Ready(Ok(())) => state.submit_pending(&shared),
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => return Poll::Pending,
            }
        }
        // Bytes staged so far go out first so the stream order is kept.
        state.submit_current(&shared);
        let taken = shard.take().expect("shard checked above");
        state.pending.push(taken);
        state.pending_ranges.push((local_offset, len));
        Poll::Ready(Ok(true))
    }

    fn poll_flush_shards(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Err(error) = self.shared.check_healthy() {
            return Poll::Ready(Err(error));
        }
        let shared = Arc::clone(&self.shared);
        let mut state = lock_segment(&self.state);
        if let Err(error) = shared.check_healthy() {
            return Poll::Ready(Err(error));
        }
        if state.pending.is_empty() {
            return Poll::Ready(Ok(()));
        }
        match state.poll_backpressure(&shared, MAX_INFLIGHT_SHARD_WRITES, cx) {
            Poll::Ready(Ok(())) => {
                state.submit_pending(&shared);
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl StagingSinkHandle {
    /// Reserves the staging chunks and builds the sink for one GET. With the
    /// fan-out enabled the sink also offers segment writers; each opened
    /// segment tops the GET's chunk list up (without waiting) so it can keep
    /// its own writes in flight.
    pub(crate) async fn new(bucket: &str, key: &str, token: &RdmaToken) -> S3Result<Self> {
        let service = SERVICE
            .get()
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::NotImplemented, "rdma get is not enabled"))?;
        let pool = service.pick_pool();
        let server_for_arena = Arc::clone(pool.server());
        let mut free = vec![
            pool.reserve(STAGING_RESERVE_TIMEOUT)
                .await
                .map_err(|error| transfer_error("staging", error))?,
        ];
        while free.len() < service.inflight_writes {
            match pool.reserve(Duration::ZERO).await {
                Ok(chunk) => free.push(chunk),
                Err(_) => break,
            }
        }
        let shared = Arc::new(SinkShared {
            pool,
            object: format!("{bucket}/{key}"),
            token: token.clone(),
            inflight_writes: service.inflight_writes,
            free: std::sync::Mutex::new(free),
            waiters: std::sync::Mutex::new(Vec::new()),
            segments: std::sync::Mutex::new(Vec::new()),
            aborted: AtomicBool::new(false),
            terminal_error: std::sync::Mutex::new(None),
            terminal_s3_error: std::sync::Mutex::new(None),
            arena: service
                .shard_arena
                .as_ref()
                .filter(|arena| Arc::ptr_eq(arena.server(), &server_for_arena))
                .cloned(),
        });
        // The fan-out is bounded by what the pool can give this GET right now
        // (one segment's worth of chunks each), so under load GETs degrade to
        // fewer segments instead of all of them waiting on the same chunks.
        // Fair share of the node's producer budget among the GETs open right
        // now (this one included): 16 producers give one stream 8 segments,
        // four streams 4 each, eight streams 2, sixteen or more 1. Running
        // GETs keep their segments; the permits cap the total so a burst can
        // never exceed the budget, and nothing waits for a permit.
        let active = ActiveGetGuard(Arc::clone(&service.active_gets));
        let streams = active.0.fetch_add(1, Ordering::Relaxed) + 1;
        let fair_share = (service.get_fanout_budget / streams).clamp(1, service.get_fanout);
        let affordable_segments = 1 + shared.pool.available_chunks() / shared.inflight_writes.max(1);
        let mut max_segments = fair_share.min(affordable_segments);
        let mut fanout_permits = None;
        if max_segments >= 2 {
            let wanted = u32::try_from(max_segments - 1).unwrap_or(u32::MAX);
            let available = u32::try_from(service.get_fanout_permits.available_permits()).unwrap_or(u32::MAX);
            let extra = wanted.min(available);
            fanout_permits = (extra > 0)
                .then(|| Arc::clone(&service.get_fanout_permits).try_acquire_many_owned(extra).ok())
                .flatten();
            max_segments = 1 + fanout_permits.as_ref().map_or(0, |permits| permits.num_permits());
        }
        let writer = shared.open_segment_writer(0);
        let sink = if max_segments >= 2 {
            let factory_shared = Arc::clone(&shared);
            let factory: Arc<
                dyn Fn(u64, u64) -> crate::app::storage_api::object_usecase::StorageGetObjectSinkWriter + Send + Sync,
            > = Arc::new(move |offset, _len| {
                factory_shared.top_up(factory_shared.inflight_writes);
                factory_shared.open_segment_writer(offset)
            });
            crate::app::storage_api::object_usecase::StorageGetObjectSink::with_segments(
                writer,
                crate::app::storage_api::object_usecase::StorageGetObjectSinkSegments {
                    factory,
                    max_segments,
                    min_segment_bytes: service.get_fanout_min_bytes,
                },
            )
        } else {
            crate::app::storage_api::object_usecase::StorageGetObjectSink::new(writer)
        };
        Ok(Self {
            sink,
            shared,
            _fanout_permits: fanout_permits,
            _active: active,
            completed: false,
        })
    }

    /// The option value to hand to the storage layer.
    pub(crate) fn sink(&self) -> crate::app::storage_api::object_usecase::StorageGetObjectSink {
        self.sink.clone()
    }

    /// Whether the storage layer streamed the body through the sink.
    pub(crate) fn was_used(&self) -> bool {
        self.sink.is_taken()
    }

    fn segments(&self) -> Vec<Arc<std::sync::Mutex<SegmentState>>> {
        self.shared.lock_segments().clone()
    }

    /// After the producer finished: writes every segment's last partial chunk
    /// and waits for every write; returns the bytes moved into the client buffer.
    pub(crate) async fn finish(mut self) -> S3Result<u64> {
        let segments = self.segments();
        let mut moved = 0;
        for state in &segments {
            moved += lock_segment(state).moved;
        }
        let mut first_error: Option<S3Error> = None;
        for state in &segments {
            loop {
                let handle = lock_segment(state).writes.pop_front();
                let Some(handle) = handle else { break };
                match handle.await {
                    Ok(Ok(written)) => moved += written,
                    Ok(Err(error)) => {
                        let error = self.shared.fail_write(error);
                        if first_error.is_none() {
                            first_error = Some(transfer_error("write", error));
                        }
                    }
                    Err(error) => {
                        self.shared.fail(format!("rdma get write task: {error}"));
                        if first_error.is_none() {
                            first_error =
                                Some(S3Error::with_message(S3ErrorCode::InternalError, format!("rdma get write task: {error}")));
                        }
                    }
                }
            }
        }
        let drained = std::mem::take(&mut *self.shared.lock_free());
        drop(drained);
        self.completed = true;
        if let Some(error) = first_error.or_else(|| self.shared.take_terminal_s3_error()) {
            return Err(error);
        }
        self.shared
            .check_healthy()
            .map_err(|error| S3Error::with_message(S3ErrorCode::InternalError, error.to_string()))?;
        Ok(moved)
    }

    /// After a failed GET: blocks any further RDMA submissions, discards
    /// unsubmitted local buffers, and waits for all already-spawned writes so
    /// no DMA remains in flight when an error response reaches the client.
    pub(crate) async fn abort(mut self) {
        self.shared.fail("rdma get aborted");
        loop {
            let segments = self.segments();
            let mut pending_handles = Vec::new();
            for state in &segments {
                let mut state = lock_segment(state);
                state.pending.clear();
                state.pending_ranges.clear();
                if let Some(chunk) = state.current.take() {
                    self.shared.release(chunk);
                }
                pending_handles.extend(state.writes.drain(..));
            }
            if pending_handles.is_empty() {
                break;
            }
            for handle in pending_handles {
                let _ = handle.await;
            }
        }
        self.completed = true;
    }
}

impl Drop for StagingSinkHandle {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        self.shared.fail("rdma get handle dropped");
        let segments = self.segments();
        for state in &segments {
            let chunk = {
                let mut state = lock_segment(state);
                state.pending.clear();
                state.pending_ranges.clear();
                state.writes.clear();
                state.current.take()
            };
            drop(chunk);
        }
    }
}

/// Completes a GET whose body went through the sink: drains the reader (which
/// only yields the producer's completion), then flushes the sink and reports
/// the bytes moved. A producer error aborts the sink first.
pub(crate) async fn finish_get_through_sink(
    mut stream: DynReader,
    response_content_length: i64,
    handle: StagingSinkHandle,
) -> S3Result<u64> {
    let started = Instant::now();
    let mut scratch = [0u8; 4096];
    loop {
        match stream.read(&mut scratch).await {
            Ok(0) => break,
            Ok(_) => {
                // The pipe's write end was dropped unused, so nothing arrives here.
            }
            Err(error) => {
                let s3_err = handle.shared.take_terminal_s3_error();
                handle.abort().await;
                return Err(s3_err.unwrap_or_else(|| transfer_error("read", CuObjectError::Source(error))));
            }
        }
    }
    let moved = handle.finish().await?;
    let expected = u64::try_from(response_content_length).unwrap_or(0);
    if moved != expected {
        return Err(S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("rdma get moved {moved} of {expected} bytes"),
        ));
    }
    rustfs_io_metrics::record_get_object_stage_duration(
        super::GET_OBJECT_STAGE_PATH_S3_HANDLER,
        "rdma_transfer",
        started.elapsed().as_secs_f64(),
    );
    Ok(moved)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_too_small_maps_to_invalid_range() {
        let error = transfer_error(
            "write",
            CuObjectError::TokenTooSmall {
                buffer: 1024,
                needed: 2048,
            },
        );
        assert_eq!(error.code(), &S3ErrorCode::InvalidRange);

        let other = transfer_error("write", CuObjectError::PoolExhausted);
        assert_eq!(other.code(), &S3ErrorCode::InternalError);
    }

    #[cfg(not(feature = "nixl"))]
    #[test]
    fn auto_discovered_cuobject_addrs_keep_only_active_mlx5_interfaces() {
        use std::collections::BTreeSet;
        use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

        static SEQ: AtomicU64 = AtomicU64::new(0);
        let base = std::env::temp_dir().join(format!(
            "rustfs-cuobject-sysfs-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, AtomicOrdering::Relaxed)
        ));
        let ib_root = base.join("infiniband");
        let net_root = base.join("net");
        std::fs::create_dir_all(&ib_root).unwrap();
        std::fs::create_dir_all(&net_root).unwrap();

        // Plain Ethernet eth0 (no RDMA) + Aliyun erdma_0 on eth1 (non-mlx5)
        std::fs::create_dir_all(net_root.join("eth0")).unwrap();
        std::fs::create_dir_all(ib_root.join("erdma_0/ports/1")).unwrap();
        std::fs::write(ib_root.join("erdma_0/ports/1/state"), "4: ACTIVE\n").unwrap();
        std::fs::create_dir_all(ib_root.join("erdma_0/device/net/eth1")).unwrap();
        std::fs::create_dir_all(net_root.join("eth1")).unwrap();

        // Active mlx5_0 on enp134s0f0, plus VLAN bond0.100 -> bond0 -> enp134s0f0, plus IPoIB ib0.8001 -> ib0
        std::fs::create_dir_all(ib_root.join("mlx5_0/ports/1")).unwrap();
        std::fs::write(ib_root.join("mlx5_0/ports/1/state"), "4: ACTIVE\n").unwrap();
        std::fs::create_dir_all(ib_root.join("mlx5_0/device/net/enp134s0f0")).unwrap();
        std::fs::create_dir_all(ib_root.join("mlx5_0/device/net/ib0")).unwrap();
        std::fs::create_dir_all(net_root.join("enp134s0f0")).unwrap();
        std::fs::create_dir_all(net_root.join("bond0/lower_enp134s0f0")).unwrap();
        std::fs::create_dir_all(net_root.join("bond0.100/lower_bond0")).unwrap();
        std::fs::create_dir_all(net_root.join("ib0")).unwrap();
        std::fs::create_dir_all(net_root.join("ib0.8001")).unwrap();
        std::fs::write(net_root.join("ib0.8001/parent"), "ib0\n").unwrap();

        // Down mlx5_1 on enp99s0
        std::fs::create_dir_all(ib_root.join("mlx5_1/ports/1")).unwrap();
        std::fs::write(ib_root.join("mlx5_1/ports/1/state"), "1: DOWN\n").unwrap();
        std::fs::create_dir_all(ib_root.join("mlx5_1/device/net/enp99s0")).unwrap();
        std::fs::create_dir_all(net_root.join("enp99s0")).unwrap();

        let ip_eth0: IpAddr = "10.0.0.10".parse().unwrap();
        let ip_erdma: IpAddr = "10.0.0.11".parse().unwrap();
        let ip_roce: IpAddr = "10.0.1.10".parse().unwrap();
        let ip_vlan: IpAddr = "10.0.2.10".parse().unwrap();
        let ip_ipoib: IpAddr = "10.0.3.10".parse().unwrap();
        let ip_down: IpAddr = "10.0.4.10".parse().unwrap();

        let candidates = BTreeSet::from([ip_eth0, ip_erdma, ip_roce, ip_vlan, ip_ipoib, ip_down]);
        let iface_ips = vec![
            ("eth0".to_owned(), ip_eth0),
            ("eth1".to_owned(), ip_erdma),
            ("enp134s0f0".to_owned(), ip_roce),
            ("bond0.100".to_owned(), ip_vlan),
            ("ib0.8001".to_owned(), ip_ipoib),
            ("enp99s0".to_owned(), ip_down),
        ];

        let kept = filter_cuobject_rdma_addrs(&candidates, &iface_ips, &ib_root, &net_root);
        assert_eq!(kept, vec![ip_roce, ip_vlan, ip_ipoib]);

        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(feature = "nixl")]
    #[test]
    fn internode_nixl_switch_recognizes_trimmed_nixl_backend() {
        temp_env::with_var(rustfs_config::ENV_RUSTFS_INTERNODE_DATA_TRANSPORT, Some(" nixl "), || {
            assert!(internode_nixl_enabled());
        });
        temp_env::with_var(rustfs_config::ENV_RUSTFS_INTERNODE_DATA_TRANSPORT, Some("tcp-http"), || {
            assert!(!internode_nixl_enabled());
        });
        temp_env::with_var_unset(rustfs_config::ENV_RUSTFS_INTERNODE_DATA_TRANSPORT, || {
            assert!(!internode_nixl_enabled());
        });
    }

    #[test]
    fn staging_pool_budget_partition_preserves_three_layer_headroom() {
        let mb16 = 16 * 1024 * 1024;
        assert_eq!(partition_staging_pool_budgets(mb16, 64 * mb16, true, false).unwrap(), (None, 0));
        assert!(partition_staging_pool_budgets(mb16, mb16, false, true).is_err());
        assert!(partition_staging_pool_budgets(mb16, 2 * mb16, true, true).is_err());
        assert_eq!(partition_staging_pool_budgets(mb16, 2 * mb16, false, true).unwrap(), (None, 1));
        assert_eq!(partition_staging_pool_budgets(mb16, 3 * mb16, false, true).unwrap(), (None, 2));
        assert_eq!(partition_staging_pool_budgets(mb16, 64 * mb16, false, true).unwrap(), (None, 60));

        for total in [3usize, 4, 8, 16, 32, 64] {
            let (s3, outbound) = partition_staging_pool_budgets(mb16, total * mb16, true, true).unwrap();
            let s3 = s3.expect("s3 budget must be capped when internode nixl shares the pool");
            assert!(s3 >= 1, "total={total}");
            assert!(outbound >= 1, "total={total}");
            let responder = total - s3 - outbound;
            assert!(responder >= 1, "total={total} s3={s3} outbound={outbound}");
        }
    }

    #[cfg(feature = "nixl")]
    #[tokio::test]
    async fn dropping_staging_sink_handle_aborts_writers_and_reclaims_all_pool_chunks() {
        use tokio::io::AsyncWriteExt;

        let cfg = rustfs_nixl::NixlConfig {
            agent_name: format!("sink-drop-test-{}", std::process::id()),
            chunk_bytes: 4096,
            pool_bytes: 3 * 4096,
            ..rustfs_nixl::NixlConfig::default()
        };
        let server = match CuObjectServer::new(&cfg) {
            Ok(server) => server,
            Err(error) if std::env::var_os("RUSTFS_REQUIRE_NATIVE_NIXL_TESTS").is_none() => {
                eprintln!("skipping native NIXL sink-drop test without runtime plugin: {error}");
                return;
            }
            Err(error) => panic!("native NIXL server required: {error}"),
        };
        let permits = Arc::new(tokio::sync::Semaphore::new(2));
        let pool = S3ChunkPool {
            server: Arc::clone(&server),
            permits: Some(Arc::clone(&permits)),
        };
        let initial = pool.try_reserve().expect("reserve initial chunk");
        let token = RdmaToken::from_headers("peer-client", None, "dram:0:0x100000:16384").expect("token");
        let shared = Arc::new(SinkShared {
            pool: pool.clone(),
            object: "bucket/key".to_owned(),
            token,
            inflight_writes: 2,
            free: std::sync::Mutex::new(vec![initial]),
            waiters: std::sync::Mutex::new(Vec::new()),
            segments: std::sync::Mutex::new(Vec::new()),
            aborted: AtomicBool::new(false),
            terminal_error: std::sync::Mutex::new(None),
            terminal_s3_error: std::sync::Mutex::new(None),
            arena: None,
        });
        let active_gets = Arc::new(AtomicUsize::new(1));
        let writer = shared.open_segment_writer(0);
        let handle = StagingSinkHandle {
            sink: crate::app::storage_api::object_usecase::StorageGetObjectSink::new(writer),
            shared: Arc::clone(&shared),
            _fanout_permits: None,
            _active: ActiveGetGuard(Arc::clone(&active_gets)),
            completed: false,
        };

        let mut taken = handle.sink().take().expect("take writer");
        taken
            .write_all(&[0x5a; 1024])
            .await
            .expect("stage partial chunk before client disconnect");
        let late_chunk = pool.try_reserve().expect("reserve second chunk");
        assert_eq!(permits.available_permits(), 0);
        assert_eq!(server.available_chunks(), 1);

        // Simulate client disconnect / timeout dropping the GET future while the
        // detached producer still owns `taken`.
        drop(handle);

        assert!(shared.is_aborted(), "dropping handle must abort shared sink state");
        assert_eq!(active_gets.load(Ordering::Relaxed), 0);
        assert_eq!(permits.available_permits(), 1, "staged partial chunk must be reclaimed on handle drop");
        assert_eq!(server.available_chunks(), 2);

        assert!(
            taken.write_all(b"blocked").await.is_err(),
            "post-drop write on detached producer must fail before submitting RDMA writes"
        );
        assert!(
            taken.shutdown().await.is_err(),
            "post-drop shutdown on detached producer must fail before submitting RDMA writes"
        );

        // Late chunk return and concurrent `top_up` after `drop(handle)` must not
        // strand chunks in `shared.free`.
        shared.return_chunk(late_chunk);
        shared.top_up(2);
        assert!(shared.lock_free().is_empty(), "aborted free list must stay empty");
        assert_eq!(permits.available_permits(), 2);
        assert_eq!(server.available_chunks(), 3);
    }
}
