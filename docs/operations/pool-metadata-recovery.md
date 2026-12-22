# Pool metadata upgrade and recovery

**Use this when:** upgrading a cluster to `pool.bin` V3, a node cannot rejoin after a metadata-drive replacement, or startup reports `pool.bin` as incompatible, corrupt, or recovery required.
**Source of truth:** `crates/ecstore/src/core/pools.rs` (`pool.bin` / `pool.bin.identity` reader and writer, the `RUSTFS_POOL_META_V3_WRITE` and `RUSTFS_POOL_META_V3_FLEET_CONFIRMED` gates).

`pool.bin` is cluster state. Do not delete or copy it independently on a live node. Version 3 adds a deployment identity, epoch, durable generation, and a recoverable prepare/commit record on every pool.

## Compatibility matrix

| Reader or writer | V1 | V2 | V3 |
| --- | --- | --- | --- |
| Legacy V1 binary | read/write | reject | reject |
| V2-capable binary | read/write while mixed | read/write after the V2 fleet gate | reject |
| V3-capable binary | read/migrate | read/migrate | read/write; never downgrade |

Leave `RUSTFS_POOL_META_V3_WRITE` and `RUSTFS_POOL_META_V3_FLEET_CONFIRMED` disabled while any running process lacks V3 support. Both must be `true` before an existing cluster migrates. A fresh deployment can initialize directly at V3. Once a committed V3 generation is observed, rollback to a V1/V2-only binary is not supported. Repairing a missing identity on an existing V1/V2 snapshot does not cross the V3 gate; the identity is committed as initialized while `pool.bin` stays on its observed legacy version.

| Startup verdict | Cause | Handling |
| --- | --- | --- |
| **incompatible** | Unsupported version or field layout (unknown fields are not ignored) | Never overwritten |
| **corrupt** | Truncated or invalid payload | Repaired only from a verified committed replica |
| **recovery required** | Conflicting identities, epochs, or transactions at the same generation | Needs an operator-selected source |

## Partial writes

A V3 update first conditionally writes a pending generation containing the last committed snapshot, then conditionally replaces it with the committed record. During initial bootstrap, `pool.bin.identity` remains `initialized=false` and carries a unique fresh-bootstrap nonce until that committed V3 record is verified. Restarting from an initial prepare record finishes generation 1; it never rewrites the record as V1 or V2. On restart:

- prepare-only replicas expose their previous committed snapshot;
- one committed replica makes that transaction authoritative;
- remaining pending or older replicas are repairable by the next fenced save;
- two different committed transactions at one generation stop startup.

Do not hand-edit a pending record or select a replica only because it is in pool zero. Preserve all copies when escalating recovery.

## Committed promotion and peer convergence

`promote_queued_decommission_with_reload` requires the peer reload barrier on every worker attempt, including an unchanged retry. After the barrier returns, `confirm_decommission_peer_convergence` rechecks authoritative identity and replicas, the write gate, namespace fence, durable and local generation, and cancellation before allowing data movement.

When promotion is committed and those checks remain valid, a failed peer reload pauses that active generation for the existing watchdog. The worker releases its exact owner and preserves queued successors; it creates no new progress checkpoint and cannot adopt, copy or clean up objects until a later barrier succeeds. Persisted failed or canceled states and known metadata uncertainty remain authoritative. The notification layer aggregates peer errors, so the returned error preserves that aggregate rather than proving the original remote error type; inspect the failing peer to diagnose the cause.

## Interrupted native metadata publication

A process kill can leave a pool with two PREPARE heads and two COMMIT heads for the same V3 transaction. Repeating the ordinary read cannot repair that split: the latest-head selection still requires its original quorum. Startup reconciliation holds the same distributed `pool.bin` writer fence as runtime recovery.

Conditional native recovery is limited to modern, single-part inline metadata. An ordinary readable COMMIT in another pool authorizes completing that transaction. Recovery requires one matching cluster identity and epoch on every disk and complete readable current and rollback evidence. Every current shard must match the selected transaction; older backup generations remain subject to full integrity validation. Reconstruction verifies bitrot and erasure integrity; two reconstructable shards do not establish commit authority. Missing, conflicting, unsupported, or unexplained higher-generation evidence remains an operator recovery case.

If no ordinary COMMIT selects the interrupted transaction, an ordinary readable V3 PREPARE can authorize restoring its embedded previous V3 COMMIT. Recovery does not promote the prepared state. It repairs unreadable pools first, retaining an ordinary PREPARE until every unreadable pool has been restored. The restored ordinary COMMIT then carries that authority if rewriting the last PREPARE is interrupted. A retained COMMIT backup from the interrupted transaction or competing ordinary PREPARE records prevents rollback. Retained PREPARE backups from an abandoned transaction do not prevent a later transaction from reusing that generation only when both have the same exact predecessor; those backups never grant commit authority.

Recovery checks each disk ID, current SHA and complete backup inventory inside the native metadata and publication leases. Identity shards are validated on every member of their own hashed erasure set before Apply and after normal CAS/readback, under the same global writer fence. Co-located identity bytes are additionally pinned and bound into that disk's inventory SHA; co-location is not required. It publishes the proven COMMIT or acknowledged predecessor with a fresh physical file identity, retains rollback evidence, then performs normal conditional V3 writes and ordinary quorum readback. Partial repair or fence loss keeps writes blocked. A verified identity or transaction conflict retains `RecoveryRequired` in the original write state even if partial repair made the head readable; a later ordinary quorum cannot clear that known conflict. Transport failures, unsupported recovery layouts and missing evidence do not acquire a permanent validation latch merely because recovery could not verify them.

Raw local mutators reject protected source and destination paths before I/O, including accepted volume/path aliases that resolve into the `pool.bin` namespace. The shared `protected_path_kind` helper in `crates/ecstore/src/disk/local/pool_meta_native.rs` follows the native path resolver. Conditional metadata writes and Undo require the canonical object key so aliases cannot create another mutation-lease domain.

Normal `pool.bin` CAS also compares the exact per-disk predecessor under the native mutation lease. Each physical PREPARE and COMMIT uses a separate rollback directory. Undo must match both its own new head and its exact parent backup; late writes, undo and cleanup cannot replace a later acknowledged head. Ordinary object writes retain their existing behavior.

On Unix, guarded inline writes create the predecessor backup directly in that write's owned UUID directory. A fully synchronized head can seed one in-memory durability receipt per disk, holding two read-only descriptors for the head and root. A later write consumes it once and may omit only the backup inode data sync when the current root, inode, complete raw SHA and length, and file identity match, and the backup is proven to be a hardlink to that inode. New head data sync and every backup, head and ancestor directory sync remain required. Published head inodes and their hardlinked backup contents must remain immutable: supported changes stage a new inode and rename it into place. The receipt depends on this invariant; a matching hash alone cannot prove durability after arbitrary in-place rewrites. This receipt carries no commit, identity, quorum or namespace authority.

Restart, a new disk handle, raw-SHA parents, copy fallback, non-inline writes, failed or cancelled publication, Undo and native Apply retain the cold path. They cannot reuse an earlier durability proof. Cleaning an unrelated old backup does not invalidate an unchanged live head receipt.

The native CAS, undo and recovery RPC methods require all participating storage nodes to support them. They never fall back to legacy mutators on `Unimplemented`. Pause pool metadata mutations during a mixed-version rollout and finish upgrading the storage nodes before resuming decommission or rebalance. V3 payloads remain unchanged; downgrading the entire fleet to binaries without native CAS requires a stopped cluster and offline reconciliation.

## Runtime write recovery

A runtime metadata or identity read failure before any write is dispatched rejects that operation but does not permanently block subsequent retries. Errors retain their typed cause; pool metadata unavailability reaches S3 as `503 ServiceUnavailable`, without exposing internal error details. Cancellation during preflight or a rejected first conditional write is also retryable. After any identity, prepare, or commit write may have started, cancellation, an uncertain write result, or abandoned runtime publication blocks further metadata-dependent mutations.

An existing deployment with committed, initialized identity and unchanged topology can publish its startup metadata under a shared `pool.bin` namespace fence when no writer-side repair or completion is required. Pending bootstrap, identity completion, topology changes, and recovery retain the exclusive writer fence. Observing an initialized identity clears bootstrap provenance, so later initialization attempts use the same read-admission path. Startup releases the shared fence before acquiring the writer and reloads the identity and replicas under exclusive ownership; observations made by the reader never authorize later writes. This avoids requiring write-lock quorum merely to start a readable survivor.

During startup, an unreadable identity or `pool.bin` replica returns typed `ReadUnavailable` before a partial metadata view is installed or the object store is published. Initialization retries from the complete identity and metadata read at the existing five-second retry interval, within the existing startup attempt budget. A later readable result must still pass the original identity, generation, topology, conditional-write and readback checks. Read-only unavailability does not create a permanent startup block; an existing validation or uncertain-write block is never cleared by a clean retry.

When native recovery reports `no_ordinary_v3_authority`, no ordinary V3 COMMIT or eligible PREPARE proves a generation to restore. `missing_pool_metadata_slot` and `missing_pool_identity_slot` identify absent members of the corresponding erasure sets. `missing_pool_metadata_head` identifies an inspected member without a current metadata shard. `pool_identity_unavailable` means an ordinary identity read could not establish a valid replica. Transport errors retain their original storage error. Investigate the failing stage and preserve the surviving drives before attempting another replacement.

The node checks for interrupted pool metadata transactions every five seconds. Failed recovery attempts back off to at most sixty seconds; each attempt has a thirty-second budget and stops on shutdown. Healthy nodes do not read metadata for this worker. Recovery:

1. Cancels old decommission workers and waits for their supervisors to drain them. It does not cancel a separate rebalance operation; an attached rebalance worker prevents recovery until quiescent.
2. Holds the local start/movement gates and distributed `pool.bin` write fence, validates the initialized deployment identity and unchanged pool topology, and selects the authoritative durable transaction.
3. Repairs pending, missing, or lagging copies using conditional writes, then rereads and verifies convergence. A prepare-only first V3 migration commits the predecessor as V3, preserving the observed format floor.
4. Invalidates old movement snapshots, installs the verified durable state, rechecks the fence, and only then clears the block. Speculative in-memory progress is never used as the recovery source. The existing decommission supervisor resumes eligible work afterward.

An unreadable replica, lost fence, or conditional-write conflict leaves the original block in place. Recovery never initializes an all-missing metadata set. Corruption, incompatible layouts, conflicting identities/epochs/transactions, and topology changes require operator reconciliation; restore readability and consistency using the procedures below. Blocks originating in startup validation or storage-format heal are not cleared by the pool transaction worker: restart only after repairing the underlying condition. There is no force-clear switch. If an attached rebalance worker cannot quiesce, collect its status and restart the affected node after verifying the durable metadata; do not manually detach its worker token.

### Diagnostics

- The first block emits `decommission_state` with `state=pool_metadata_blocked`, `reason`, `phase`, and `blocked_since`. A change in recovery failure classification emits `state=pool_metadata_recovery_pending`; successful recovery emits `state=pool_metadata_recovered` with the original timestamp.
- `rustfs_pool_metadata_blocks_total{reason}` and `rustfs_pool_metadata_recoveries_total` count block and recovery transitions. The original cause and phase remain attached to local typed errors; storage/RPC error numbers and on-disk formats are unchanged.
- Cluster-write readiness reports `pool_meta_write_blocked`; node readiness reports the writer only through `details.poolMetadata`. Readiness reads the authority published by the last local metadata writer instead of waiting for the save gate, so an active or queued metadata transaction does not degrade readiness by itself. A block installed by a writer appears when that writer releases the gate. Cluster probes retain their existing cache and overall timeout behavior. Liveness and cluster-read quorum checks are unchanged. The authenticated node-local status and safe error fields are described in [S3 write failure diagnostics](s3-write-failure-diagnostics.md).

Pool metadata CAS explicitly selects `TailDrainedWithOwnerRepair`: it waits for the complete rename result and returns repair responsibility to its existing deployment and transaction owner when write quorum commits but a replica fails or signatures diverge. Cache invalidation and the committed cleanup handoff precede that error. Ordinary system metadata retains quorum-success semantics under `Quorum` and `TailDrained`; draining a tail does not require every disk to succeed. A repair-required completion does not enter rollback cleanup or wait for another temporary-data deletion. The committed bytes are not rolled back. Generic MRF and heal-channel requests cannot supply the deployment and transaction authority needed to repair system metadata; pool CAS retains the uncertain outcome and its existing recovery fence. Ordinary object repair keeps its bucket-incarnation fencing.

An owning identity writer handles `SystemMetadataRepairRequired` before leaving its transaction: it can retry the exact identity up to three times, waiting one, two, then four seconds for disks to reconnect. Each attempt rereads the committed identity, requires byte-for-byte agreement with its intended payload and a usable ETag, and issues a conditional owner-observed write under the original startup or runtime authority. Quorum readback alone does not complete repair. This lets a transient disk failure during pool expansion converge before startup publishes the new topology. Changed or unreadable identity, a rejected repair CAS, lost authority, cancellation, and exhausted repair attempts retain the transaction-unknown gate. Other write errors and `pool.bin` transactions keep their existing recovery behavior.

If a block persists, inspect the first block and subsequent recovery phase, restore disk/peer readability, and verify every metadata and identity copy before restarting. Do not delete metadata to make readiness green.

## Disk replacement and metadata erasure

1. Keep a quorum of nodes online and verify the cluster is ready.
2. Stop the lagging node before replacing or erasing its metadata drive.
3. Restore storage formats and the `pool.bin.identity` marker from the same deployment before rejoining it.
4. Start the node and wait for it to load the verified committed generation and repair its replicas before touching another node.

An initialized identity with every `pool.bin` missing requires metadata recovery. Existing storage formats with neither identity nor `pool.bin` also require recovery unless the pool retains a complete durable format-bootstrap intent. Runtime reload, rebalance activation, and rebalance worker admission preserve this authority check.

Fresh formation first requires every configured disk to explicitly respond that it is unformatted and the legacy-format adoption check to complete. The pool's elected creator durably selects its plan in the first-slot `.rustfs.sys/format.json.bootstrap` anchor before publishing intents to the other slots. Each intent contains the deployment UUID, complete erasure topology and assigned disk UUID. Every configured intent must be durably acknowledged before any format is published. After an interruption with all drives still explicitly unformatted, the creator can complete missing replicas of the validated anchor plan using the original UUIDs. Once any format exists, a complete consistent intent set is required before restoring explicitly unformatted slots and recovering creator authority. A missing anchor with partial replicas, corrupt or conflicting evidence, and unreachable configured drives withhold authority. A pending `pool.bin.identity` alone continues to require verified creator authority.

The elected metadata writer commits `pool.bin`, durably retires one bootstrap intent per pool to `format.json.bootstrap.done`, and then publishes initialized identity on every configured pool. Every node waits for that complete initialized-identity set before proceeding with startup. Since replay requires every intent, one durably consumed slot per pool is sufficient. A crash during retirement leaves committed metadata available for the next startup to finish identity publication. Established startup validates initialized identity through metadata reads, and creators probe the local first-slot intent before opening any replay-read fanout. The `.done` files are internal tombstones and should remain with the deployment.

An established cluster already has a committed metadata predecessor. During expansion or identity repair, the elected writer first retires bootstrap authority, repairs initialized identity on every physical participant, and then saves the updated topology. This preserves the native metadata writer's identity admission requirement. Followers wait for a committed snapshot matching the configured topology and initialized identity on every pool. The startup phase is derived from the observed metadata and identity state. An already complete identity skips retirement for both writers and followers.

Bootstrap format and intent publication uses the authenticated `WriteFormatControl` RPC, restricted to the two format control paths. Each operation performs its staged write, file sync, atomic rename and directory sync in one dedicated per-disk fsync-lane closure with a pinned parent. Unsupported peers return an error before control publication. These critical control writes always execute their durability barriers, including deployments using legacy full-off durability, because resumable creator authority requires persistent file and namespace state.

Format publication and retirement share a namespace owner keyed by physical-root identity, including reopened handles. The native task retains that owner through file and directory sync and cache invalidation after caller cancellation. Admission runs under the same owner: pending plans accept equivalent retries, terminal `.done` records reject bootstrap re-creation, and existing format or intent identities must agree with the incoming deployment, layout and exact drive slot. This prevents an older cancelled or delayed publication from replacing a newer accepted plan. The pinned parent used for evidence reads also supplies the publication directory handle.

Replacement-drive healing retains the existing staged `WriteAll` plus durable `RenameFile` sequence so configured peers can be upgraded independently. Bootstrap publication uses the new atomic operation directly and fails closed on unsupported peers.

Use the same protocol-capable version on all nodes for fresh formation. Finish initialization and intent retirement before rolling back to an older binary, which does not enforce the consumption barrier. Existing deployments retain their current format and identity encodings. Historical interrupted deployments created by older versions, including the format-plus-UUID-temporary-file state in issue #9270, require operator-confirmed recovery because their files contain no durable creator intent. Preserve the drives and follow the metadata-recovery procedure above when any existing data or topology history needs to be retained.

## Named versions on multiple pools

A PUT that supplies a non-null version ID and a multipart completion with a named version must agree on one erasure set. Before dispatching a rename, the writer checks the configured disks and reserves the version on each of them. It records the decision under `.rustfs.sys/version-placement/v1/`. The target verifies its own disk identity before publication. A second set cannot take ownership after a timeout. A retry on the original set can confirm the same decision even after a restart.

Keep these records with the disk metadata. A record can outlive an interrupted request, an object deletion or a bucket deletion. Never erase a record to make a retry succeed. This implementation has no garbage collection or automatic ownership transfer. Moving a claimed version to a new set can be refused. Every protected version needs one small file on each configured disk, plus directory and filesystem overhead.

The first deployment requires a maintenance window. Stop all old writers, replication and movement workers and drain outstanding requests. Retain the original disks, format files, pool history, pending uploads and verified backups. Account for removed pools and historical disks before admitting writes. The runtime check sees the currently configured membership only. A live capability probe cannot prove that a retired machine has stopped. Do not mix old writers with this layout or start an older binary on claimed data.

If any historical disk is missing, keep the affected deployment quiescent until the inventory is complete. If two pools contain different payloads for a single version, preserve both sets of shards and metadata, record each disk identity and verify both recovered byte streams independently. There is no automatic winner. Do not run a destructive repair or retire either pool to resolve the conflict.

An inaccessible disk, an unsupported peer or a change in peer identity can block the protected operation. Restore the full original membership and retry on the same target. Preserve staged multipart uploads while resolving an error. Creation requires Unix hard links and durable file and directory sync. Hosts without those guarantees refuse new claims. A rollback requires preserving all decisions and independently verifying a consistent offline export before reopening writes on the old format.
