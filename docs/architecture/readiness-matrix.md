# Readiness Matrix

**Use this when:** changing what a request surface does before storage or IAM is ready, changing probe semantics, or adding a runtime dependency that readiness must wait for.
**Source of truth:** `rustfs/src/server/readiness.rs` (probe paths, `Retry-After`), `crates/common/src/readiness.rs` (`StorageReady`, `IamReady`, `FullReady`), `crates/config/src/constants/health.rs` (`RUSTFS_HEALTH_*` gates). This matrix is a behavior-preservation baseline, not a new readiness policy.

## Request Behavior Matrix

| Surface | Path examples | Before `FullReady` | After `FullReady` | Dependency notes |
|---|---|---|---|---|
| Data listener probe | `/health`, `/health/live`, `/health/ready`, `/minio/health/*` | Bypasses the HTTP readiness gate and returns probe-specific liveness or readiness state. | Same path-specific probe behavior. | Probe handlers compute health independently of the outer request gate. |
| Management listener probe | `/health`, `/health/ready` | Liveness checks the listener. Readiness checks its installed application context, IAM and signing credentials. | Both return 503 during listener drain. | Independent of storage quorum and static assets. |
| Admin and console | `/admin/*`, `/console/*`, `/rustfs/admin/*`, `/minio/admin/*` | Bypasses the outer readiness gate; route auth, handler setup, and handler-specific dependencies still apply. | Same handler behavior without outer gate rejection. | Do not use admin bypasses as proof that storage, IAM, or lock quorum is ready. |
| Internode RPC and gRPC | `/rustfs/rpc/*`, `/minio/rpc/*`, tonic routes | Bypasses the HTTP readiness gate so control-plane peers can communicate during startup. | Same RPC routing behavior. | RPC signature, auth, transport, and handler failures remain authoritative. |
| Table catalog | `/iceberg/*`, `/v1/*`, table-catalog routes | Bypasses the outer readiness gate when the route is registered. | Same registered route behavior. | Catalog handlers keep their own dependency checks. |
| S3 data plane | Bucket/object S3 API routes | Receives `503 Service Unavailable` from the readiness gate with `Retry-After: 5`. | Routed to S3 handlers. | This is the main data-plane behavior protected by `FullReady`. |
| Optional sidecars | FTP, FTPS, SFTP, WebDAV | Governed by protocol-specific startup and shutdown handling. | Governed by protocol-specific runtime handling. | These are not HTTP readiness-gate surfaces. |

The outer gate uses the same HTTP/2 and `application/grpc` predicate as the hybrid router. This includes NodeService, HealControlService, ScannerControlService, and TierMutationControlService while startup is pending. Their registered handlers still enforce RPC signatures, replay protection, storage owners, and operation-specific dependencies. Ordinary HTTP/1 and non-gRPC HTTP/2 requests retain the S3 readiness gate. Reaching the RPC router does not authorize an operation or prove that a storage owner is ready.

Tier Commit replay can use the listener's own storage instance after its local storage initialization completes and before the application context is installed. The authenticated Commit waits within the existing peer RPC budget for that storage owner and uses the same durable intent and configuration proof checks. Prepare and Abort still require the installed application context.

## Runtime Dependency Matrix

| Dependency | Ready signal | Blocks `FullReady` | Notes |
|---|---|---|---|
| StorageReady | Storage/global config readiness publication plus runtime storage checks. | Yes. | Startup can mark the stage before later runtime readiness rechecks storage. Initial pool metadata reads must complete before object-store publication; see [pool metadata recovery](../operations/pool-metadata-recovery.md). |
| IamReady | Inline IAM bootstrap or deferred IAM recovery publication. | Yes. | Deferred recovery can publish IAM readiness after HTTP has already started. |
| Lock quorum | Per-set shared-lock quorum readiness. | Yes. | Startup uses the same read boundary as node readiness. Mutations retain their exclusive-lock requirements. Do not replace the distributed lock quorum check with node count or endpoint count. |
| Peer health | `peer_health_ready` runtime status. | Only when `RUSTFS_HEALTH_PEER_READY_CHECK_ENABLE` is enabled. | The gate is disabled by default; unknown peer health degrades readiness only when enabled. |
| Peer re-admission | A strict majority of the peers in each erasure set this node serves count all of its drives in that set as online (`PeerDriveAdmission` internode RPC). | Startup transition only, while `RUSTFS_STARTUP_PEER_READMISSION_ENABLE` is enabled (default on). | Bounded and fail-open: publishes `FullReady` with a WARN log when `RUSTFS_STARTUP_READINESS_MAX_WAIT_SECS` elapses, immediately when older peers cannot answer and the majority is out of reach, or after 15 s of unreachable peers keeping it out of reach. Not part of steady-state `/health/ready`. Distinct from peer health, which is this node's view of its peers. |
| KMS compatibility | KMS health compatibility readiness. | Only when `RUSTFS_HEALTH_COMPAT_KMS_READY_CHECK_ENABLE` is enabled (default off; `crates/config/src/constants/health.rs`). | When enabled, `/health/ready` additionally requires the KMS service to be running if a global KMS manager exists. KMS startup fatality and health reporting remain separate from pure docs work. |

Effective `FullReady` is:

```text
storage_ready && iam_ready && lock_quorum_ready && peer_health_ready
```

`peer_health_ready` is true by default unless
`RUSTFS_HEALTH_PEER_READY_CHECK_ENABLE` is enabled. When that flag is enabled,
an unknown or unsupported peer-health snapshot degrades readiness with
`peer_health_unavailable`.

In a distributed deployment, startup publishes `FullReady` only after that local condition holds and the peer re-admission gate has finished. The gate answers how the peers see this node, so a rolling update does not stop the next node while survivors still count this one as unavailable (rustfs/rustfs#8669). It asks over the authenticated internode channel rather than scraping peers' `/health/ready`, so it works before the peers' own HTTP admission opens. The peer answers from the same cached inputs as its `/health/ready` (lock-client reachability and the in-memory drive state), without disk I/O. While the gate waits, `/health/ready` returns 503 with `startup_finalization_pending` and the gated S3 surfaces report `startup_finalization`.

## Management listener migration

Enabling Admin v5 requires an explicit `RUSTFS_ADMIN_LEGACY_ON_S3` setting and a restart. With the setting absent, existing listener selection stays in effect and v5 is disabled. Embedded S3 startup continues to bind only its requested socket.

| Setting | Data listener (`RUSTFS_ADDRESS`) | Management listener (`RUSTFS_CONSOLE_ADDRESS`) |
|---|---|---|
| `false` | Data protocols and their existing probes | Admin, management probes and the optional Console |
| `true` | Also accepts legacy Admin clients during migration | Same as `false` |

Both modes reserve the two addresses before serving. An unspecified management address defaults to `127.0.0.1:9001` in these modes. An explicit address is preserved. Check firewall rules, published container ports and proxy routes before enabling the listener. Use a restricted management network and TLS. `RUSTFS_CONSOLE_ENABLE=false` disables the static site while keeping the management API and its probes available.

Use fixed, nonzero ports on both listeners. Configure `RUSTFS_CONSOLE_API_PREFIX` on the management side only. A proxy that forwards this prefix must preserve the signed host and port. Sign the path after removing the prefix once. The embedded Console uses the management origin for Admin V5. Point its [browser S3 and STS endpoints](../../crates/config/README.md#browser-endpoints-for-the-embedded-console) at the data service and allow the Console origin there, unless a proxy already routes those requests on the same origin. For an external Console, list its exact origins in `RUSTFS_CONSOLE_CORS_ALLOWED_ORIGINS`, for example `https://console.example.org,https://ops.example.org:9443`. The management API ignores wildcards and S3 CORS settings.

Configure each client with the actual management origin. Sign each request for that origin using SigV4 headers, the deployment region and service `s3`. Negotiate each read and write separately using the operation IDs in the [Admin v5 contract](../../rustfs/src/admin/openapi.v5.json). Discovery advertises no methods when the server cannot verify support across the deployment. The server authorizes each request independently, including writes to resources that the caller can read.

Upgrade the server and its management clients during one outage. Stop workers that issue writes, record pending request and job IDs, and check that every node and site advertises the methods the workers need before resuming them. Use the management endpoint for commands and the S3 endpoint for objects. A matching Console build must read the browser endpoint settings. Restore the matching clients and server together if the upgrade needs to be rolled back.

A management readiness probe cannot confirm an IAM write. If a conditional edit loses its response, retry with the original request ID, caller, payload and precondition. Once RustFS has recorded the new revision, that retry can finish publishing it to the other nodes without repeating the edit. A failure before the revision was confirmed can leave the outcome unknown, even after a password changed on disk. In that case a retry can keep returning 503. Check the identity and reconcile its state before issuing a new change. Do not resubmit the write through an older route.

To roll back individual operations, set `RUSTFS_ADMIN_V5_DISABLED_METHODS=GetBucketQuota,GetBucketQuotaStats` or use `--admin-v5-disabled-methods=GetBucketQuota,GetBucketQuotaStats` and restart the management listener. Discovery omits those operations and their views. Clients using stale discovery results receive HTTP 405 with an Allow header if another method remains on the same path, or HTTP 404 if the path has no remaining method. Unknown names and disabling `GetApiCapabilities` cause startup to fail. Keep legacy clients on the management origin during rollback. Switching protocols does not require reopening the data listener to Admin.

## Probe Semantics

On the management listener, `GET /health` reports only listener status and `GET /health/ready` reports only the readiness boolean. A missing application context or unavailable authentication returns 503 on the readiness path. Both probes support bodyless `HEAD` and use `Cache-Control: no-store`. The existing `/health`, `/health/live` and `/health/ready` aliases under the configured Console prefix keep their original data health responses.

When `RUSTFS_HEALTH_ENDPOINT_ENABLE=false`, replace anonymous probes on both listeners, including the Console and `/minio/health/` aliases. Keep the setting disabled and let the process supervisor check liveness. Monitor each listener separately with a dedicated, least-privileged identity. On the data listener, sign a `GET` for a known private object and compare its contents. On the management listener, sign `GET /rustfs/admin/v5/apiCapabilities` and verify the JSON resource name `apiCapabilities`. Require HTTP 200, verify TLS when configured, bypass caches, and reject redirects and HTML. A successful read establishes neither write quorum nor the availability of the other listener.

The data listener retains the following probe semantics.

- Liveness reports process availability and must not depend on storage, IAM,
  lock quorum, or peer health.
- Node readiness (`/health/ready`, `/minio/health/ready`) reports whether this process can serve reads: storage read quorum, IAM, and shared-lock quorum. It is the Kubernetes Service membership signal. Losing write quorum, the pool-metadata writer, or exclusive-lock quorum does not remove a node that can still read. The public health handler still returns 503 until startup publishes `FullReady`, so a process that has never opened S3 admission does not join the Service. Runtime storage diagnostics do not change that startup gate.
- Immutable pool metadata admission proofs share the local authority gate as readers. Publication, recovery, identity changes and operations requiring serialization retain exclusive ownership and their existing distributed namespace fences. A multi-phase operation releases its reader before acquiring the writer and revalidates under exclusive ownership; it never upgrades a held reader. The gate is fair, so a writer queued behind a reader that is waiting on namespace I/O also delays later admissions until that reader finishes. Every writer publishes the authority it leaves before releasing exclusive ownership. Health inspection reads that published authority without acquiring the gate, so neither a held nor a queued writer delays it. A writer's changes become visible when it releases the gate; a latch recorded by a transaction outcome after its writer released is shared with the published authority and visible immediately. Mutating paths still check authority under the gate.
- A blocked pool metadata writer degrades cluster-write readiness with `pool_meta_write_blocked`. It does not withdraw `/health/ready`, and the node probe omits that reason from `degradedReasons`. Metadata authority inspection reads the state published by the last local writer and does not wait for the save gate, so a held or queued metadata writer does not degrade either probe; a block that writer installs appears when it releases the gate.
- The authenticated cluster snapshot extends its existing node-local metadata gate inspection with safe reason, failure phase, and original block time. It changes no admission or recovery decision. Runtime readiness and gate status are separate observations.
- Cluster write readiness (`/minio/health/cluster`) requires storage write quorum, the pool-metadata write gate, and exclusive-lock quorum. Use it when a caller must know that new writes can commit. It is not the Service membership probe.
- Cluster health probes collect fresh local and remote disk observations concurrently and may finish once every configured set has sufficient quorum evidence and the other required dependencies are ready. Pending peers contribute no votes. The health collector validates each response against that peer's configured endpoints and unique disk slots. It builds configured thresholds once per round and counts each accepted slot or lock member incrementally. It preserves the existing disk-state compatibility predicate. Administrative storage inventory continues to collect complete results independently. A peer's own inventory still waits for that peer's local disk probes, so slow disks spread across multiple peers can exhaust the observation budget.
- `RUSTFS_HEALTH_CLUSTER_TIMEOUT_MS` bounds the full cluster probe, including cache and singleflight waiting, with a default of 2000 ms. Read and write probes retain separate caches and flights. `RUSTFS_HEALTH_READINESS_CACHE_TTL_MS=0` disables completed-cache reuse. Callers whose lifetimes overlap one flight share its published generation, while a later independent request starts a fresh round. Each caller retains its own deadline. An observation deadline reports `cluster_health_timeout`; it indicates insufficient timely evidence and does not establish physical disk failure. A caller expiring while waiting cannot replace the leader's cached result.
- Cluster health requests local inventory with the existing RPC `metrics=false` flag. This omits disk-operation metric snapshots and serialization while retaining fresh disk-info, identity, capacity and runtime observations. Administrative inventory requests keep metrics enabled. An older peer that ignores the flag safely returns its complete inventory. Local aggregation moves owned disk records across set and pool layers.
- `rustfs_cluster_health_ready{probe=~"read|write"}` records the last returned result separately for each cluster probe, including cached results. `rustfs_cluster_health_duration_seconds{probe=~"read|write",phase=~"wait|collect"}` measures cache/flight waiting and any collection entered by that request. The existing `rustfs_runtime_readiness_ready` remains the last recorded runtime observation across callers. Its degraded counter records fresh cluster reports and caller deadline failures once, while cached reports add no degradation count. The degraded counter describes observations across runtime callers.
- Cluster read readiness uses the storage read-quorum path and cluster-health timeout behavior. Its lock dependency still uses the per-set majority/write-lock health check. Actual shared namespace locks require `n - n/2`, so the cluster read probe is conservative: a four-client set can still admit reads with two clients while that probe returns 503. Node `/health/ready` uses the shared-lock threshold instead, because that is what object reads acquire.
- `HEAD` health probes keep header/status semantics and do not require response
  bodies.

### Storage Detail Contract

The existing `details.storage.ready` boolean and `connected` / `disconnected` status values are retained. `readinessScope` states the condition they summarize:

| Probe | `readinessScope` | `source` |
| --- | --- | --- |
| `/health/ready`, `/minio/health/ready` | `read_quorum` | `local_runtime` |
| `/minio/health/cluster` | `write_quorum_and_pool_metadata` | `storage_inventory` |
| `/minio/health/cluster/read` | `read_quorum` | `storage_inventory` |

Node readiness additionally reports `details.storage.readQuorum`, `details.storage.writeQuorum`, and `details.poolMetadata.ready`. `details.storage.ready` follows read quorum. `details.lock.ready` on this probe follows shared-lock quorum; on `/minio/health/cluster` it follows exclusive-lock quorum. The metadata component's status is `writable` or `unavailable`. A blocked metadata writer is visible there and on the cluster-write probe; it does not by itself make `/health/ready` return 503.

`details.storage.unavailableDrives` lists inventoried handles excluded from the node's quorum snapshot. Each entry has zero-based `poolIndex`, `setIndex`, and `diskIndex`, its `runtimeState`, and `hostOnline` from the lock reachability observation (always true for local drives). A `suspect` drive with `hostOnline: true` is reachable but not counted; an `online` drive with `hostOnline: false` is excluded because its host did not answer. Internal addresses and filesystem paths are omitted. This list does not enumerate missing inventory slots, and an empty list does not override a failed inventory or quorum check. It is omitted with the other details in minimal responses; HEAD responses have no body. Admin storage info still reports each owner's disk view, which can differ from these node-local handle states.

`details.storage.missingDrives` separately lists configured slots with no handle, including a short inventory, using only zero-based `poolIndex`, `setIndex`, and `diskIndex`. It carries no host-health claim. Both lists must be empty to establish a complete node-local drive inventory; quorum readiness can still be true with a missing slot when enough other drives are online. The extra diagnostics do not change probe status, quorum, or minimal/HEAD response semantics.

Node storage quorum uses configured drives per set, all configured pools/sets, and their Standard storage-class data/parity layout. Missing, duplicate, unreachable, or unhealthy disk observations cannot supply extra quorum votes. The read quorum is the data-drive count; the write quorum is that count plus one when data and parity counts are equal. These are observations of available storage slots, not guarantees that a particular object's metadata, shards, or required locks are available.

For a healthy IAM and metadata writer in a four-node, one-drive-per-node EC 2+2 set, after startup has published `FullReady`:

| Surviving nodes | Storage read quorum | Storage write quorum | Shared locks | Exclusive locks | Node `/health/ready` | `/minio/health/cluster` |
| --- | --- | --- | --- | --- | --- | --- |
| 4 or 3 | true | true | true | true | 200 | 200 |
| 2 | true | false | true | false | 200 | 503 |
| 1 | false | false | false | false | 503 | 503 |
| All restored | true | true | true | true | 200 | 200 |

With two of four nodes up, GET, HEAD, and List of a bucket that this process has not yet cached still succeed. PUT and other mutations fail because write quorum and exclusive locks are gone.

The node path reads local disk-handle health and reuses the same reachable-host observation as its lock dependency, including the existing `RUSTFS_HEALTH_READINESS_CACHE_TTL_MS` cache. Only `Online` drives count; a reachable host with a `Returning` drive does not yet prove data I/O has recovered. It does not call cluster `storage_info`, local `disk_info`, or add disk-info RPCs. The entire storage inventory snapshot has a separate 100 ms wait budget; expiry reports `storage_readiness_check_timeout` and fails closed. Pool metadata inspection reads the authority published by the last local writer and does not wait for the save gate. These observations are not an atomic cluster snapshot and do not bypass the existing lock-probe timing or cache policy.

The new fields are additive. Their absence in an older response is not evidence of storage quorum. Minimal responses still contain only the existing top-level fields, liveness remains dependency-independent, and HEAD responses remain bodyless.

## Preservation Rules

- Do not move peer-health checks into the S3 data hot path.
- Do not make peer health affect readiness unless
  `RUSTFS_HEALTH_PEER_READY_CHECK_ENABLE` is enabled.
- Keep the peer re-admission gate on the startup `FullReady` transition only. It must stay bounded and fail open, and it must not run in steady-state probes or on the S3 request path.
- Do not use this matrix to change the early HTTP listener plus readiness-gate
  split.
- Do not simplify distributed lock quorum, IAM deferred recovery, or KMS fatal
  boundaries in a documentation or guardrail PR.
