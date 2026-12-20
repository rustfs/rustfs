# Internode bidirectional RPC streaming

**Use this when:** changing remote GET metadata transport, stream authentication, cancellation, or the boundary between a disk read and EC quorum.

## Decision and scope

A small object can travel entirely in per-drive FileInfo records. The PUT encoder can embed the shards before rename, and a GET can reconstruct a verified body from read-version observations. Storage class, layout, version history and request shape govern admission. S3 content length alone cannot select the transport. External shard reads and writes continue through InternodeDataTransport.

The experimental ReadVersionStream multiplexes independent remote reads without waiting for a batch. Unary already reuses HTTP/2 connections. The hypothesis is that amortizing gRPC stream setup and scheduling will outweigh queueing, correlation and shared flow control. Existing BatchReadVersion remains an independent alternative. See the [measurement protocol](../operations/internode-grpc-benchmark-runbook.md#bidirectional-get-experiment).

## Routing and rollback

The default RUSTFS_GET_READ_VERSION_STREAM=off preserves existing reads. Only a service-ready foreground GetObjectReader lookup of user data can opt in at the metadata fanout. Local drives, background work, internal buckets, delete probes, repair and commit reads retain their paths. Explicit GET coalescing takes precedence in auto mode. Forcing both transports is a configuration error. Restart with the switch off to roll back without changing data or cluster geometry.

In auto mode use existing unary on an ineligible transport, unsupported peer or bounded local admission miss before dispatch. In on mode surface unsupported transport for eligible reads. Authentication, malformed messages and uncertain transport failures must never silently trigger a downgrade. A peer may explicitly decline an oversized result for a fresh unary read in auto mode. All attempts share the original drive deadline and the retry policy in RemoteDisk::execute_read_with_retry. The stream has no independent replay loop.

## Ownership and protocol

The caller keeps the disk identity, object version, options, deadline and completion receiver. A peer session on an authenticated TLS channel assigns monotonically increasing nonzero IDs on dispatch. Each logical request carries the existing ReadVersion payload and a bounded service time. The server completes concurrent reads in any order. Each response identifies exactly one outstanding request and carries the existing result or an explicit transport outcome. A stream owns its ID namespace and pending map. Never reuse IDs after cancellation or route a previous generation's response into a replacement session.

The dedicated ReadVersionService has separate codec limits from NodeService. Register it only on enabled TLS listeners. The first server frame acknowledges version 1 with ID zero. Clients wait for this acknowledgment before releasing any disk request to Tonic. Unknown outcomes, repeated IDs and unsolicited responses terminate the session. A clean EOF still fails unresolved reads. The generated protocol lives in `crates/protos/src/node.proto`.

Node admission and per-peer queue waits share at most half the remaining drive deadline. Auto mode caps this interval at `QUEUE_WAIT` and can fall back before dispatch. Forced mode allows up to `FORCED_QUEUE_WAIT` for a window to drain. A separate waiter limit bounds requests awaiting node admission without increasing the number of active response slots. The session lock is released before waiting. Cancellation drops the reservation and the unsent request. Check the session generation again before dispatch. A closed channel returns a transport error to the existing retry policy. The process-wide limit remains a hard bound, including queued and waiting requests.

A busy response or local admission refusal leaves a failed drive observation for quorum. That observation alone cannot trigger metadata repair or promote an incomplete result to a full cache entry. An independent missing or corrupt observation still requests repair. Make this decision on the observed slots before cancelled tails are mapped to legacy timeout placeholders. Reader setup also counts unavailable sources against quorum and reconstruction capacity. Only a failed open with a non-busy error triggers repair at that stage. Actual decode errors remain independent evidence.

The signed call binds the service, method and audience. Require verified TLS for message integrity and a replay-scoped v3 signature for the opening RPC. Reuse the signed Ping bootstrap when the peer epoch is unknown. A missing or invalid proof cannot authorize disk access. Recheck the connection generation, boot epoch and TLS generation before reusing a session. Bound session lifetime and retire sessions on rotation, shutdown or connection loss. Never inherit a background admission or trace identity from one object for unrelated reads. New peers must reject disabled or unsupported sessions before accepting logical work.

The first implementation uses a single stream per peer, a bounded queue and a separate window of outstanding requests. Reserve for a worst-case response per slot, with a process-wide ceiling. These budgets constrain wire payloads. Disk reads, serialization scratch space and decoded FileInfo allocations also contribute to resident memory. Measure them separately. The server pulls at most one window of concurrent futures and returns completed items without ordering them by submission.

Bound request and response sizes, queue depth, outstanding work and shared memory independently of HTTP/2 windows. Maintain node-wide admission across peers. Keep servicing responses when the input queue is saturated. A cancelled waiter can be skipped before submission. After submission retain its bounded slot until completion or session retirement and discard its late result. No single cancellation may abort sibling requests. Fail unresolved reads on EOF, invalid correlation or loss of progress. Stop admitting work during shutdown and retire the stream within the existing drain budget.

## Storage invariants

Both transports use the same disk read, response validation and typed disk errors. Only the existing metadata accumulator decides quorum, absence, latest version and early stop. Preserve bitrot checks, inline reconstruction, namespace locks and repair decisions. A local queue limit or cancellation provides no evidence of a failed disk or an absent object. No erasure parameters, storage formats or durability barriers change.

A future rename transport requires a separate protocol review. Preserve per-operation body authentication, protected variants, dispatch fences, partial results, disk admission and the distinction between NotDispatched and MayHavePublished. Losing a response after publication never authorizes automatic write replay. Large-file streaming requires separate evidence on copying, integrity and throughput before changing the HTTP path.
