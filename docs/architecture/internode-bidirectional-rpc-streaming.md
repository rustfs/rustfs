# Internode bidirectional RPC streaming

**Use this when:** choosing a transport for remote GET metadata, rename publication or external shards, or reviewing stream admission, authentication and failure semantics.

[中文版](internode-bidirectional-rpc-streaming-zh.md)

## Architecture decisions

| Phase | Boundary | Implementation status | Decision |
|---|---|---|---|
| P0 | One read-version observation per remote disk | Opt-in bidirectional RPC in [ReadVersionService](../../crates/protos/src/node.proto) | Measure small GET and PUT separately. Keep unary and coalescing available. Deployment qualification is independent of code availability. |
| P1 | One ordinary rename operation with independent disk results | [RenameDataBatch and RenameDataStream](../../crates/protos/src/node.proto) share the disk dispatcher | Keep bidirectional publication opt-in. Compare it with batching using per-slot safety and end-to-end write latency. |
| P2 | External shard byte ranges and file writes | [InternodeDataTransport](../../crates/ecstore/src/cluster/rpc/internode_data_transport.rs) has a TCP HTTP implementation. The [node handlers](../../rustfs/src/storage/rpc/node_service.rs) reject ReadAt and WriteStream as unimplemented. | Retain the HTTP default. Require measurements of external bytes before selecting any additional backend. |

See the [Chinese field guide](../operations/internode-rpc-validation-zh.md) for source checks, reproducible comparisons, failure injection and rollback. Phase names here describe operations. The earlier tuning presets in the [benchmark runbook](../operations/internode-grpc-benchmark-runbook.md) have a different scope.

```mermaid
flowchart TD
    G[GET requiring metadata] --> Q[SetDisks metadata fanout]
    Q --> L[Local disk]
    Q --> R[Remote disk]
    R --> U[Unary ReadVersion]
    R --> B[Coalesced BatchReadVersion]
    R --> S[P0 ReadVersionStream]
    L --> V[Version selection and read quorum]
    U --> V
    B --> V
    S --> V
    V --> I[Verify and reconstruct inline body]
    V --> E[External shard readers]
    E --> T[InternodeDataTransport for remote bytes]
    P[PUT erasure encoding] --> F[Inline shards in FileInfo]
    P --> W[External shard writers]
    W --> T
    F --> C[Commit under existing fences]
    W --> C
    C --> D[Local rename or remote rename RPC]
    D --> A[Per-slot results and write quorum]
```

## P0 read transport and baseline

A small object can travel entirely in per-drive FileInfo records. The PUT encoder can embed the shards before rename, and a GET can reconstruct a verified body from read-version observations. Storage class, layout, version history and request shape govern admission. S3 content length alone cannot select the transport. External shard reads and writes continue through InternodeDataTransport.

The experimental ReadVersionStream multiplexes independent remote reads without waiting for a batch. Unary already reuses HTTP/2 connections. The hypothesis is that amortizing gRPC stream setup and scheduling will outweigh queueing, correlation and shared flow control. Existing BatchReadVersion remains an independent alternative. See the [measurement protocol](../operations/internode-grpc-benchmark-runbook.md#bidirectional-get-experiment).

## Routing and rollback

The default RUSTFS_GET_READ_VERSION_STREAM=off preserves existing reads. Only a service-ready foreground GetObjectReader lookup of user data can opt in at the metadata fanout. Local drives, background work, internal buckets, delete probes, repair and commit reads retain their paths. Explicit GET coalescing takes precedence in auto mode. Forcing both transports is a configuration error. Restart with the switch off to roll back without changing data or cluster geometry.

In auto mode use existing unary on an ineligible transport, unsupported peer or bounded local admission miss before dispatch. In on mode surface unsupported transport for eligible reads. Authentication, malformed messages and uncertain transport failures must never silently trigger a downgrade. A peer may explicitly decline an oversized result for a fresh unary read in auto mode. All attempts share the original drive deadline and the retry policy in RemoteDisk::execute_read_with_retry. The stream has no independent replay loop.

## Ownership and protocol

The caller keeps the disk identity, object version, options, deadline and completion receiver. A peer session on an authenticated TLS channel assigns monotonically increasing nonzero IDs on dispatch. Each logical request carries the existing ReadVersion payload and a bounded service time. The server completes concurrent reads in any order. Each response identifies exactly one outstanding request and carries the existing result or an explicit transport outcome. A stream owns its ID namespace and pending map. Never reuse IDs after cancellation or route a previous generation's response into a replacement session.

The dedicated ReadVersionService has separate codec limits from NodeService. Register it only on enabled TLS listeners. The first server frame uses ID zero to acknowledge version 1 or decline admission with Busy. Only a verified pre-dispatch capacity refusal permits auto mode to retry a busy read through unary. A generic resource exhaustion status can also represent an authentication failure and must propagate. Clients wait for this acknowledgment before releasing any disk request to Tonic. Unknown outcomes, repeated IDs and unsolicited responses terminate the session. A clean EOF still fails unresolved reads. The generated protocol lives in `crates/protos/src/node.proto`.

Session lock, node admission and per-peer queue waits share at most half the remaining drive deadline. Auto mode caps this interval at `QUEUE_WAIT` and can fall back before dispatch. Forced mode allows up to `FORCED_QUEUE_WAIT` for a window to drain. A separate waiter limit bounds requests awaiting node admission without increasing the number of active response slots. One opener holds the session lock during establishment, bounded by the drive deadline and a three-second ceiling even with the drive timer disabled. Release it before waiting for queue capacity. Reserve a peer queue slot before a node-wide response permit. Cancellation drops the reservation and the unsent request. Check the session generation again before dispatch. A closed channel returns a transport error to the existing retry policy. The process-wide response limit includes queued and dispatched requests. Waiting callers have a separate bound.

A busy response or local admission refusal leaves a failed drive observation for quorum. That observation alone cannot trigger metadata repair or promote an incomplete result to a full cache entry. A drive that successfully returns valid metadata excluded by the selected quorum can hold a stale replica and still needs repair. Missing and corrupt observations remain independent repair evidence. Make this decision on the observed slots before cancelled tails are mapped to legacy timeout placeholders. Reader setup also counts unavailable sources against quorum and reconstruction capacity. Only a failed open with a non-busy error triggers repair at that stage. Actual decode errors remain independent evidence.

The signed call binds the service, method and audience. Require verified TLS for message integrity and a replay-scoped v3 signature for the opening RPC. Reuse the signed Ping bootstrap when the peer epoch is unknown. A missing or invalid proof cannot authorize disk access. Recheck the connection generation, boot epoch and TLS generation before reusing a session. A trailers-only UNIMPLEMENTED from an unregistered read service supplies no evidence about the peer replay cache. The server captures the TLS acceptor and retirement token together. On listeners with streaming enabled, replacing the TLS acceptor sends HTTP/2 GOAWAY to connections on the old generation. Accepted unary requests drain while the control pool redials for new RPCs. A stream racing retirement before dispatch returns Busy on ID zero. A verified retirement before Ready is a pre-dispatch refusal and permits auto fallback. After Ready, prioritize inbound replies. If the sender closes first, stop admission and keep the unsent waiter outside the response ID map. Drain valid replies until a terminal status or the fixed `TRAILER_GRACE` deadline. The exact TLS retirement status completes unresolved reads as busy without reporting a drive failure or replaying dispatched work. Other failures preserve their status. Keep the lifetime, shutdown and connection loss limits independent. Never inherit a background admission or trace identity from one object for unrelated reads. New peers must reject disabled or unsupported sessions before accepting logical work.

The first implementation uses a single stream per peer, a bounded queue and a separate window of outstanding requests. Reserve for a worst-case response per slot, with a process-wide ceiling. These budgets constrain wire payloads. Disk reads, serialization scratch space and decoded FileInfo allocations also contribute to resident memory. Measure them separately. The server pulls at most one window of concurrent futures and returns completed items without ordering them by submission.

Bound request and response sizes, queue depth, outstanding work and shared memory independently of HTTP/2 windows. Maintain node-wide admission across peers. Keep servicing responses when the input queue is saturated. A cancelled waiter can be skipped before submission. After submission retain its bounded slot until completion or session retirement and discard its late result. No single cancellation may abort sibling requests. Fail unresolved reads on EOF, invalid correlation or loss of progress. Stop admitting work during shutdown and retire the stream within the existing drain budget.

## Storage invariants

Both transports use the same disk read, response validation and typed disk errors. Only the existing metadata accumulator decides quorum, absence, latest version and early stop. Preserve bitrot checks, inline reconstruction, namespace locks and repair decisions. A local queue limit or cancellation provides no evidence of a failed disk or an absent object. No erasure parameters, storage formats or durability barriers change.

## P1 experimental rename protocol

The existing [rename planner and outcome reducer](../../crates/ecstore/src/set_disk/core/io_primitives.rs) group eligible slots for one source and destination by peer. The [remote client](../../crates/ecstore/src/cluster/rpc/remote_disk.rs) starts one call per group. Its result stream can report individual completions early. The optional [peer session](../../crates/ecstore/src/cluster/rpc/rename_stream.rs) carries independent batches over the same authenticated connection. Enable `RUSTFS_EXPERIMENTAL_RENAME_DATA_STREAM=true` on participating TLS nodes while retaining `RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH=true`. The new option defaults to false. Ineligible transports, background work and oversized groups use their existing paths. An unregistered method can fall back before sending the first mutation.

The [receiver](../../rustfs/src/storage/rpc/node_service/rename_stream.rs) requires `x-rustfs-rename-stream-version: 3` and returns a fresh session UUID in the ID-zero `ready_session_v3` frame. Older clients receive `UNIMPLEMENTED` and newer clients treat v1 and v2 ready frames as unsupported. Both can use the authenticated batch RPC before handing off any mutation. The same fallback covers a peer without a boot epoch, a full session pool, and transport retirement before handoff. A transient fallback suppresses further opens for that peer for a randomized 1–3 seconds. A change in the authenticated boot epoch or outbound TLS generation invalidates this delay. Authentication and validation failures do not authorize fallback.

Each batch has a strictly increasing ID. Its signed `timeout_ms` bounds admission on the receiver's monotonic clock, including the wait for a disk group permit. The sender keeps its original drive and post-quorum deadlines and checks the session again after waiting for credits and publication order. A verified pre-dispatch rejection returns the gRPC code for that batch only. Once a slot has replied, a whole-batch rejection is invalid. An uncorrelated terminal status leaves missing slots uncertain.

At rollover, TLS rotation or graceful shutdown, the receiver stops admission and first sends `retired_after_request_id` on ID zero, even when the window is full. The value is the last verified request ID, or zero before the first request. The sender stops using this stream and rejects only batches above the boundary as unpublished. A verified batch still waiting for a disk permit gets a separate rejection. Dispatched batches continue to drain. EOF alone never proves rejection, and missing receipts at or below the boundary remain uncertain. The sender stops new handoffs before rollover and allows a drive timeout beyond the stream lifetime for outstanding receipts. A cancelled waiter leaves its window charged until the group drains or the session ends. Restart with the new option off to stop new sessions. Reconcile outstanding writes before retiring their owners.

RenameDataStream caps requests at the smaller of 128 KiB and `RUSTFS_INTERNODE_RPC_MAX_MESSAGE_SIZE`. Replies use the configured internode limit (100 MiB by default) because a small overwrite may return the entire previous transitioned object metadata. The ready handshake does not negotiate limits. Keep the feature disabled until all peers support the larger reply budget and use matching limits. Budget memory for concurrent large receipts. A reply exceeding either endpoint’s limit can still terminate a session after publication. Do not replay a write with an uncertain outcome.

The experimental session uses an existing isolated bulk connection if its effective stream and connection receive windows match the control connection. Disabled isolation or a different window keeps it on the control connection. It still opens one authenticated session per peer. The peer and process credits bound concurrent signing. A sender reserves an ID before signing and waits for its turn under the original deadline. Cancellation can leave gaps in the IDs. Only the head of the live queue may transfer a frame, and it must first pass the original dispatch check.

On the first valid slot the reader releases the pending-map lock and tries one poll of the producer's shared result consumer. The producer owns its lifetime and remains responsible for deadlines and the tail. A late reply cannot retain a cancelled consumer. Both pollers use the same slot validation, admission accounting and outcome reducer. Ambiguous results still go through the existing quarantine and recovery paths.

Keep `ordinary_rename_batch_eligible` as the client admission boundary and enforce equivalent restrictions at the receiver. Multipart, incarnation-sensitive publication, delete markers, scanner leases, quota fences and native pool metadata CAS retain their dedicated paths. A peer cannot promote an ordinary batch into a protected mutation. Preserve namespace ownership, original dispatch deadlines, disk admission and the [durability barriers](durability-barriers.md).

A session must authenticate both peers and negotiate support before it carries mutations. Each request must independently bind the negotiated session, operation identity, expiry and the canonical batch body including source, destination, slot indices, disk references and FileInfo. Bind responses to the same operation and slot. Apply existing proof and replay checks per logical mutation. A stream ID alone grants no authority to retry. The [current receiver](../../rustfs/src/storage/rpc/node_service/disk.rs) is the reference for input validation and disk completion.

| Evidence at loss of a session | Coordinator action |
|---|---|
| Proven unsupported before the first mutation, or provably never enqueued for transport | Follow the existing pre-dispatch decision and remaining budget. A local deadline failure is still a failure. |
| Explicit rejection before publication | Preserve the typed rejection. Never turn a fence, authorization or validation failure into a weaker RPC. |
| Slot has a verified terminal result | Deliver the actual result once. Preserve earlier results if a later slot fails. |
| Publication is possible and a result is absent or ambiguous | Preserve `MayHavePublished` for that slot. Use existing indeterminate rollback and recovery handling. Never replay on a new session or infer success from EOF. |

Set the uncertainty boundary before handing bytes to a transport that can deliver them independently. A send, queue admission or peer receipt cannot satisfy write quorum. Only the existing coordinator can decide publication from distinct validated slot results. On cancellation or rollout stop new admissions, retain owners for accepted work and reconcile outstanding slots before retiring state. A protocol that cannot express these outcomes must stay disabled.

## P2 external shard decision

Only compare paths proven to move external shard bytes. A fast inline GET, an inline PUT commit and a unary WriteAll convey different information. Keep the existing reader, chunk reader and writer contracts, including offsets, length checks, bitrot verification, bounded buffers, authentication of completion, progress deadlines and file finalization. A future streaming prototype must distinguish data, verified EOF, abort and final completion. A byte count or transport EOF cannot establish writer durability.

Evaluate a read-only range prototype independently from writes. Reject cross-request data, overlaps, gaps, oversized frames, invalid terminal proofs and truncation. Once a caller consumes bytes, any continuation must obey the existing range and version guarantees. Once a write may have reached disk, never transparently restart it. Leave the existing backend in place when throughput, tail latency, memory or failure isolation do not justify another transport. No phase changes stripe width, storage-class parity, disk formats or the [expansion rules](erasure-coding.md).
