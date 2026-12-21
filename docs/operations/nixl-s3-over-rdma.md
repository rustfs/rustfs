# S3-over-RDMA on NIXL/UCX

RustFS can serve S3 GETs and PUTs over RDMA with NIXL (NVIDIA Inference Xfer
Library) and its UCX backend instead of the cuObject library described in
[cuobject-s3-over-rdma.md](cuobject-s3-over-rdma.md). The request stays an
ordinary signed S3 call; the client adds its NIXL agent name, agent metadata
and registered buffer in headers, the server moves the bytes with NIXL WRITE
(GET) or READ (PUT) transfers, and the reply carries the same
`x-amz-rdma-reply` and `x-amz-rdma-bytes-transferred` headers as the cuObject
transport. UCX addresses every device by the GID, LID and queue-pair numbers
in the agent metadata, so the GPU-side InfiniBand rails work without IPoIB or
a subnet administrator and the CPU-side RoCE ports work without rdma_cm.

The server-side pipeline (segment fan-out, staging chunks, shard arena,
per-write stages) is the one the cuObject transport uses; only the transfer
layer differs. The two transports are compile-time alternatives: a build with
the `nixl` feature uses NIXL for every RDMA request, even when `cuobject` is
also enabled.

## Build

- Enable the Linux `nixl` Cargo feature on the `rustfs` crate (`cargo build --release -p rustfs --features nixl`). Neither `nixl` nor `cuobject` is enabled in default builds; if both features are passed together, `nixl` takes precedence.
- `rustfs-nixl` compiles against the workspace `nixl-sys` binding (NIXL `1.5.2` C++ API). Set `NIXL_PREFIX` to an installation prefix containing `include/` and `lib/` (`libnixl.so`, `libnixl_build.so`, `libnixl_common.so`, `libserdes.so`, `libstream.so`, and `lib/plugins/libplugin_UCX.so`, or the multiarch `lib/<triplet>/` layout on Debian/Ubuntu). `bindgen` requires `g++` (C++20) and `libclang` at build time.
- Set `NIXL_NO_STUBS_FALLBACK=1` for production builds so missing NIXL headers or libraries fail compilation instead of falling back to `nixl-sys`'s `dlopen` stub.
- At run time, include the NIXL library directory on `LD_LIBRARY_PATH`, point `NIXL_PLUGIN_DIR` at the `plugins` directory containing `libplugin_UCX.so`, and raise the locked-memory limit (`ulimit -l unlimited` or systemd `LimitMEMLOCK=infinity`) so UCX can pin `RUSTFS_NIXL_POOL_BYTES` and `RUSTFS_CUOBJECT_SHARD_ARENA_BYTES`.

```bash
NIXL_PREFIX=/opt/nvidia/nvda_nixl NIXL_NO_STUBS_FALLBACK=1 \
  cargo build --release -p rustfs --features nixl
```

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `RUSTFS_NIXL_ENABLE` | `false` | Serve requests that carry the NIXL headers over NIXL. |
| `RUSTFS_NIXL_AGENT_NAME` | `rustfs-<first local endpoint host>` | This node's agent name; must be unique in the cluster. |
| `RUSTFS_NIXL_UCX_DEVICES` | all devices | Comma-separated UCX device names (`mlx5_9,mlx5_10`; NIXL adds the port); pin the agent to the rails that reach the clients. With `UCX_MAX_RMA_RAILS=2` in the server's environment, UCX stripes every write across two of these ports and the client must have registered its buffer on both of them, or the native transfer fails (`InternalError`). |
| `RUSTFS_NIXL_NUM_WORKERS` | `1` | UCX progress workers of the agent. |
| `RUSTFS_NIXL_CHUNK_BYTES` | `16 MiB` | Staging chunk, one transfer descriptor at most. |
| `RUSTFS_NIXL_POOL_BYTES` | `1 GiB` | Registered staging memory. |
| `RUSTFS_NIXL_MAX_INFLIGHT` | `256` | Maximum queued and active native transfers per node. A timeout or caller cancellation holds the slot until the native operation finishes. |
| `RUSTFS_NIXL_TRANSFER_TIMEOUT_SECS` | `60` | Maximum wait for a free transfer slot and, separately, for a posted transfer to complete. |
| `RUSTFS_NIXL_DEVICE_CHECK` | `true` | Check the devices at startup and leave out unhealthy ones (see below). |
| `RUSTFS_NIXL_DEVICE_MAX_LINK_DROPS` | `16` | Leave out a device whose link dropped this many times more since boot than the quietest device of its link layer; `0` skips this test. |
| `RUSTFS_NIXL_DEVICE_FLAP_WINDOW_MS` | `3000` | How long the startup check watches the link counters; `0` skips the watch. |
| `RUSTFS_INTERNODE_DATA_TRANSPORT` | `tcp-http` | `nixl` moves internode shard reads and writes over NIXL (requires the node's NIXL agent; see below). |
| `RUSTFS_NIXL_INTERNODE_DEPTH` | `4` | Internode chunk requests in flight per remote shard stream. |

### Shared pipeline settings

These variables govern the S3-over-RDMA object pipeline for both `nixl` and `cuobject`:

| Variable | Default | Meaning |
|---|---|---|
| `RUSTFS_CUOBJECT_INFLIGHT_WRITES` | `3` | Staging chunks kept in flight per GET so decoding overlaps RDMA writes. |
| `RUSTFS_CUOBJECT_PUT_READ_AHEAD` | `4` | Staging chunks read from the client's buffer ahead of the PUT or UploadPart consumer; each holds one chunk of the pool. |
| `RUSTFS_CUOBJECT_GET_FANOUT` | `8` | Concurrent erasure-block-aligned segments one plain GET can split into on the server (`1` disables fan-out). Compressed and encrypted objects bypass the segmented sink and stream sequentially over RDMA. |
| `RUSTFS_CUOBJECT_GET_FANOUT_MIN_BYTES` | `192 MiB` | Smallest segment size (in bytes, rounded up to whole erasure blocks) eligible for its own segment producer. |
| `RUSTFS_CUOBJECT_GET_FANOUT_BUDGET` | `16` | Total extra segment producers shared fairly across concurrent RDMA GETs on the node (`budget / active_gets`, clamped to `1..=fanout`). |
| `RUSTFS_CUOBJECT_SHARD_ARENA_BYTES` | `0` | Registered host memory (in bytes, `0` disables; otherwise at least `RUSTFS_ERASURE_SHARD_BYTES`, default `4 MiB`) that the erasure decoder reads shards into so plain data shards are RDMA-written in place without a staging copy. |

### Large-object PUT tuning

Several settings outside the NIXL variables decide PUT throughput on large hosts:

- `RUSTFS_RUNTIME_WORKER_THREADS`: the runtime defaults to at most 16 worker threads, sized for small-object PUTs. A large PUT runs its part's MD5 and erasure encoding inline on those workers in bursts of 20-70 ms, so with 16 workers a task woken by a finished NIXL transfer waits behind them while most cores stay idle. On the 256-core staging servers 128 workers doubled 16-stream PUT throughput (12.5 to 26 GB/s).
- `MIMALLOC_ALLOW_THP=0`: with transparent huge pages in `madvise` mode, the allocator's huge-page requests for the per-stripe buffers send the kernel into direct compaction, which took about a third of the CPU during PUTs.
- `MIMALLOC_PURGE_DELAY=-1`: the allocator keeps freed memory for reuse instead of returning it to the kernel. Every PUT allocates and frees tens of megabytes of stripe and staging buffers, and returning them made the kernel fault in and zero fresh pages, shoot down TLBs and compact memory under its zone lock. Keeping them raised a 4-client PUT of 57 MB objects from about 14 to about 18 GB/s on two servers. The process's resident memory then stays at its peak.
- `RUSTFS_OBJECT_DATA_CACHE_FILL_ON_PUT=false` for write-heavy buckets such as an LLM KV cache: fill-on-put copies every PUT body that fits the cache entry limit into the object data cache, which cost about 30-40 ms per 57 MB object. Without it, an RDMA PutObject body also stays in the staging chunks it was read into (no copy).
- Set `RUSTFS_OBJECT_ETAG_MD5_OFFLOAD_MIN_BYTES` to `8388608` to offload ETag MD5 for bodies of at least 8 MiB. The default `0` keeps hashing inline. Hashing overlaps erasure encoding and releases the blocking thread while waiting for more input. Size the threshold for the expected concurrency because hashing and disk I/O still share the pool. ETags stay the same and a Content-MD5 mismatch still fails the PUT before commit.
- `RUSTFS_OBJECT_DIRECT_IO_WRITE_ENABLE=true`: shard files are written with O_DIRECT instead of through the page cache, which otherwise costs a copy into freshly allocated, zeroed cache pages, zone-lock contention and compaction on every write. With four PUT clients on two servers (57 MB objects) it more than doubled the aggregate (7 to 16-21 GB/s) while reads of the just-written objects, now served by the drives, stayed within about 10%. The NIXL internode shard writes finish every file with a writer shutdown, which the direct writer needs to write its trailing sub-alignment bytes.
- A per-bucket XXH3 ETag for buckets whose clients never treat the ETag as an MD5, such as an LLM KV cache: objects written to the bucket without Content-MD5 get an XXH3-128 ETag in the same 32-hex-digit form, an order of magnitude cheaper to compute. It halved the single-stream PUT of 57 MB objects (105 to 55 ms) but did not raise the saturated aggregate. Other buckets keep MD5 ETags, so ordinary S3 clients (rclone checksums, SDKs that verify an upload against the returned ETag) are unaffected. See "Per-bucket ETag algorithm" below.

`RUSTFS_OBS_PUT_STAGE_METRICS_ENABLED=true` together with `RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_ENABLED=true` writes the PUT and erasure stage timings (body wait, encode, internode segment writes, part commit phases) into the local stage summary file without a metrics exporter.

### Per-bucket ETag algorithm

A bucket's ETag algorithm is stored as a RustFS extension entry (`etag.json`) in its bucket metadata and set through the admin API with `ConfigUpdateAdminAction`:

```bash
# Use XXH3-128 ETags for objects written to the bucket without Content-MD5
curl -X PUT "http://<host>/rustfs/admin/v3/bucket-etag/<bucket>" -d '{"algorithm":"xxh3"}'   # md5 | xxh3

# Read it back ("algorithm": null means no setting: MD5 ETags)
curl "http://<host>/rustfs/admin/v3/bucket-etag/<bucket>"

# Clear it (MD5 ETags again)
curl -X DELETE "http://<host>/rustfs/admin/v3/bucket-etag/<bucket>"
```

- It applies to PutObject and UploadPart; CopyObject, tier restore and internal writes keep MD5.
- A request that carries Content-MD5 always gets an MD5 ETag and the exact check. Some SDKs add Content-MD5 to every PutObject and UploadPart on their own (boto3 before 1.36, for example), so their objects keep MD5 ETags, and the MD5 cost, even in an XXH3 bucket; the writer that should benefit must not send it.
- A multipart upload keeps the algorithm the bucket had when the upload was created, so all its parts hash alike; the multipart ETag is formed from the part ETags as usual.
- The setting propagates like the per-bucket durability override: immediately on the node that applied it, to peers through the bucket-metadata reload notification, and at the latest with the 15-minute metadata refresh. Objects already written keep their ETags.

## Wire contract

Request headers (GET, PUT, UploadPart):

| Header | Value |
|---|---|
| `x-rustfs-nixl-agent` | The client's agent name (printable ASCII, up to 128 bytes). |
| `x-rustfs-nixl-metadata` | The client's agent metadata (`get_local_md`), base64. Send on each request for reliable reuse across nodes and cache eviction. The server can accept an omitted value while the registration is cached. In-flight requests pin the registration, including timed-out transfers until native completion. The five-minute idle period starts when the last native request finishes. The server checks once a minute and may reclaim idle registrations sooner under cache pressure. |
| `x-rustfs-nixl-buffer` | `<dram|vram>:<device>:<address>:<length>` (case-insensitive; `host` and `gpu` are accepted aliases): the registered buffer the object (or requested range) lands in from offset 0, or is read from for a PUT or UploadPart. Address and positive length are decimal or `0x` hex. |

Reply headers on a completed RDMA transfer: `x-amz-rdma-reply` (`200` for a full object or upload, `206` for a ranged GET) and `x-amz-rdma-bytes-transferred` (omitted on a 0-byte GET). The HTTP response body is empty (`Content-Length: 0`) and is sent only after the last native transfer completed, so the client may read or reuse its buffer as soon as the response arrives. The server never needs the client to load the server's metadata.

Zero-length and fallback rules:
- Zero-length buffer descriptors (`length = 0`) are rejected as malformed. To issue an RDMA GET of a 0-byte object, advertise at least a 1-byte registered window; the response carries `x-amz-rdma-reply` with `Content-Length: 0` and omits `x-amz-rdma-bytes-transferred`. Upload 0-byte objects with a normal HTTP PUT without RDMA headers.
- When the service is disabled or a request carries malformed RDMA headers, `x-amz-rdma-reply` is omitted: a GET falls back to streaming the normal HTTP body, while an empty-body `PutObject` or `UploadPart` is processed as an ordinary 0-byte HTTP write. Clients that probe unknown endpoints or must avoid overwriting an existing key with 0 bytes on a declined request should stage writes through multipart `UploadPart` and call `CompleteMultipartUpload` only after verifying `x-amz-rdma-reply: 200` and `x-amz-rdma-bytes-transferred` on every part (the strategy used by `rc --data-transport auto|rdma`).
- A GET whose resolved object or range length exceeds the advertised buffer length fails with `InvalidRange` (HTTP 416); native transfer failures surface as `InternalError` (HTTP 500).

## Device health check

UCX keeps using a device whose link is down or flapping, and a transfer
striped over that lane fails; NIXL then drops the whole peer. Before the
agent is created the server reads `/sys/class/infiniband/<dev>/ports/1` for
every device in `RUSTFS_NIXL_UCX_DEVICES` (every RDMA device on the node
when the list is empty) and leaves out a device that

1. is missing, or whose port is not `ACTIVE` with physical state `LinkUp`;
2. runs below the best rate of the candidates of its link layer;
3. lost its link more than `RUSTFS_NIXL_DEVICE_MAX_LINK_DROPS` times more
   often since boot than the quietest device of its link layer (a rail
   that flaps every few minutes rarely drops inside a short watch, and
   comparing with the quietest peer ignores events that hit every rail,
   such as a switch reboot);
4. loses its link during the watch window.

One log line (`event=cuobject_service_state state=device_check`) lists the
kept devices and every excluded one with its reason, as a warning when any
is excluded. If no device passes, startup fails. The check runs once; a
device that fails later stays in use until the next restart. Clients choose
their own devices.

## Internode reads and writes over NIXL

With `RUSTFS_INTERNODE_DATA_TRANSPORT=nixl` the shard reads and writes between
servers also move over NIXL, so a cluster can run its whole data plane on the
GPU-side InfiniBand rails, which have no IP addresses. The control request
stays on the internode HTTP connection; only the data moves over the rails.

- For each chunk of a remote shard stream the reading node sends a signed
  `GET /rustfs/rpc/read_file_nixl` with the usual disk, volume, path, offset
  and length, plus its agent name (`nixl_agent`), one buffer registered with
  its agent (`nixl_buffer`, same format as `x-rustfs-nixl-buffer`) and the
  SHA-256 of its agent metadata (`nixl_md`). The metadata itself travels in
  `x-rustfs-nixl-metadata` and must hash to the signed digest, so a replayed
  request cannot point the transfer at another endpoint.
- The serving node reads the range with `pread` into one of its registered
  staging chunks, writes it into the named buffer with a NIXL WRITE and
  answers `200` with `x-rustfs-nixl-bytes` (fewer than asked means end of
  file). The buffer reaches the decoder as a zero-copy `Bytes`.
- `RUSTFS_NIXL_INTERNODE_DEPTH` (default `4`) chunk requests run per stream;
  a chunk is one staging chunk (`RUSTFS_NIXL_CHUNK_BYTES`).
- Remote shard writers copy checksums and data directly into registered memory. Small shards of known size can share a chunk. Each writer owns a disjoint range large enough for its entire shard. A writer can batch up to four chunks per segment. When a writer cannot reserve space, the pool starts sending buffered segments so the current erasure stripe can finish. Sustained pressure can increase the number of requests per shard.
- Each segment uses a signed `PUT /rustfs/rpc/write_file_nixl` with descriptors in `nixl_buffers`, the agent, the metadata digest and a one-time `nixl_nonce`. The disk's node rejects nonce replays, pulls the data with a NIXL READ and writes it through the same disk writer as the TCP path. It creates the file on the first segment, appends later segments and checks the declared length on the last segment. The sender checks the acknowledged byte count before sending more data for that shard. The pool recycles a chunk after all its ranges have been released. An uncertain transfer keeps its range out of the pool for two minutes.
- Shard reads and writes require NIXL on both peers. After a non-inline EC:0 upload, the owning peer reads its staged shard locally and returns the verification result over the control channel. Directory walks, scanner requests and format metadata use the control transport, including during first startup.
- A receive buffer whose request was abandoned (a dropped reader, chunks past
  the end of the file) stays out of the pool for two minutes, longer than
  the serving node's transfer timeout, because the peer may still write it.
- Every node's agent runs NIXL's progress thread. A node that is the target
  of RDMA writes must keep answering UCX connection handshakes and
  keepalives even with no transfer of its own in flight; without it peers
  declare the node dead and NIXL drops the agent ("remote agent ... was
  disconnected after transfer request creation"). After any failed
  transfer the server forgets the peer and reloads its metadata on the next
  request.

Rails: name every rail of the node in `RUSTFS_NIXL_UCX_DEVICES`, minus any
that is down, and set `UCX_MAX_RMA_RAILS=8` so host-memory transfers stripe
across them; GPU clients register only their GPU's rail.

## Implementation notes

- `Agent::post_xfer_req` in the `nixl-sys` binding returns `true` while the
  transfer is still in progress and `false` when it completed before
  returning. The server polls `get_xfer_status` only in the first case. The
  opposite reading treats every transfer as complete at post time, refills
  the staging chunk before the NIC has read it, and the client receives the
  next chunk's bytes at the earlier offset; the reply also arrives before the
  data. Repeated rounds of the same object hide that, so a verification run
  uses one round into a zeroed buffer.
- A client that never polls its agent needs NIXL's progress thread (the
  binding's `Agent::new` enables it; `new_configured` only with
  `enable_prog_thread`), because the server's endpoint finishes its UCX
  connection handshake only when the client's worker progresses. Without it
  every transfer to that client stays in progress until the timeout.
- The binding serializes every agent call with a lock of its own; the agent
  is nevertheless created with reader-writer synchronization so correctness
  does not rest on that detail.
- Transfers are posted and polled by one completion thread (`nixl-xfer`);
  request tasks wait on a oneshot. The binding takes a process-wide lock on
  every agent call, and hundreds of tasks each spinning on their own
  transfer's status made that lock a convoy.
- Keep the page cache for served shards (`RUSTFS_OBJECT_FILE_CACHE_RECLAIM_READ_ENABLE=false`)
  and size the staging pool for the load (`RUSTFS_NIXL_POOL_BYTES`, 8 GiB
  for 16 concurrent streams).
- The chunk-reuse contract can be checked without RustFS: a writer fills a
  remote buffer from a small pool of chunks, refilling each as soon as NIXL
  reports its transfer complete, and the target verifies every word against
  its offset.

## Validation and observability

- Check a transport change with a client that fetches an object into a zero-filled GPU (`vram`) or host (`dram`) buffer through this contract and compares it byte-for-byte with a plain HTTP GET of the same object. Verify with a single round: repeated rounds into the same buffer can mask a transfer that completed early. For GPU buffers, GPUDirect RDMA works over kernel `dma-buf` with the open NVIDIA kernel modules (or `nvidia_peermem` on proprietary drivers) without requiring GPUs on the RustFS storage nodes.
- From the companion `rustfs/cli` repository (`./scripts/build-rdma.sh --release`), validate end-to-end uploads, downloads, and `auto` fallback with `rc --data-transport rdma --rdma-backend nixl cp <src> <alias>/<bucket>/<key>` (or set `UCX_TLS=tcp,self` with `RUSTFS_NIXL_DEVICE_CHECK=false` for software loopback checks without RDMA hardware).
- Structured log events report lifecycle and refusals under `cuobject_service_state` (`started`, `skipped`, `device_check`), `cuobject_get_rejected` (`token_malformed`), and `nixl_internode_read` (`refused`). Stage summaries record `s3_handler/rdma_transfer`, `cuobject_emit/write_zero_copy`, `cuobject_emit/write_staging`, `cuobject_emit/write_bytes`, `rdma_put_body_wait`, and `nixl_write_file_*`.
