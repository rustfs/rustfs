# Durability Barriers — Delete Recovery, Multipart Fencing, and Shard Integrity

**Use this when:** you change delete, multipart completion, or shard-integrity code in `crates/ecstore`, reorder or remove an `fdatasync`/`fsync` barrier, or need to explain why RustFS keeps a barrier another S3 implementation does not.
**Source of truth:** the cited symbols are where the code enforces each rule. This document states the invariant each barrier protects. [delete-transaction-recovery.md](../operations/delete-transaction-recovery.md) owns the delete recovery runbook and its operator procedure; [erasure-coding.md](erasure-coding.md) owns the erasure algorithm and the on-disk compatibility contract; [multipart-rpc-delay.md](../testing/multipart-rpc-delay.md) owns the multipart publication test harness. Do not duplicate those documents here.

Status: normative for barrier ordering. A change that removes, merges, or reorders a barrier named here must state which invariant still holds and add or update a fault-injection test. A passing process-stop test (SIGKILL) is not a power-loss proof on every filesystem and device; see [What these barriers do not establish](#what-these-barriers-do-not-establish).

DELETE, multipart completion, and writes with external shard proofs use separate sync barriers to publish recovery evidence in order. These syncs can affect throughput on devices with write caches. The three sections below describe the evidence each protocol must preserve. See rustfs/backlog#9104 for the performance discussion.

## Barrier families at a glance

| Failure the barrier defends against | Barrier family | Invariant | Enforced in |
|---|---|---|---|
| Power loss or lost write quorum during DELETE | Two-phase recoverable delete | No drive removes the rollback backup or the payload before a durable cross-drive commit receipt exists; recovery can roll back or finish from persisted evidence | `crates/ecstore/src/disk/local/delete_recovery.rs`: `try_fused_recoverable_delete_version`, `try_publish_prepared_delete_local`, `try_finish_and_finalize_prepared_delete_local` |
| Late RPC after multipart completion, abort, or bucket recreation | Multipart source fencing | Every state transition is durable before the next state is observable, so a late or replayed RPC can only observe an already-decided state | `crates/ecstore/src/disk/local/multipart_source_state.rs`: `prepare_and_install_head_on_thread`, `finish_on_thread`, `STATE`, `RETIREMENT_ANCHOR` |
| Silent whole-shard misdirection, stale-generation replay, or bitrot | External Merkle shard integrity | For protected objects, readers authenticate stripe proofs against the generation UUID and root in `xl.meta` before trusting the payload | `crates/ecstore/src/io_support/shard_integrity.rs`; the `part.N.integrity.<generation>` proof index |

## 1. Two-phase recoverable delete

A one-phase delete rewrites or unlinks `xl.meta` and then removes the payload. If the process dies or the drive loses write quorum between those steps, a returning drive cannot tell whether the delete was committed, and a partially removed version has no rollback source. RustFS therefore persists the decision in three ordered phases per drive; the recovery pass that consumes the evidence is documented in [delete-transaction-recovery.md](../operations/delete-transaction-recovery.md).

1. **Prepare.** `try_fused_recoverable_delete_version` hardlinks `xl.meta` to the transaction's rollback backup (`STORAGE_FORMAT_FILE_BACKUP`, or `DELETE_MARKER_ROLLBACK_FILE` for a delete-marker removal), writes and `fdatasync`s `delete-prepared` (`PREPARED`) and, when surviving versions remain, `delete-target` (`TARGET`), `fsync`s the staging directory, and renames it into the object's transaction directory. It then updates or unlinks `xl.meta` and `fsync`s the object directory.
2. **Commit receipt.** After the coordinator confirms write quorum, `try_publish_prepared_delete_local` writes and `fdatasync`s `DELETE_QUORUM_COMMITTED_FILE` inside the transaction directory and `fsync`s that directory. The receipt is the durable evidence that the set decided to delete; without it, recovery preserves the backup and reports the transaction as blocked rather than guessing.
3. **Finalize.** `try_finish_and_finalize_prepared_delete_local` removes physical data, unlinks the backup and the prepared/target records, `fsync`s the transaction directory, then unlinks the receipt and removes the now-empty transaction directory.

The ordering rule is the invariant: the receipt is durable before any payload or backup is removed, and the receipt is removed only after the removals it authorizes are themselves durable. Removing or merging a barrier changes what an interrupted delete can prove; the recovery path may then restore data that was deleted, or discard a rollback the user expected to keep.

## 2. Multipart source fencing

`UploadPart`, `CompleteMultipartUpload`, and `AbortMultipartUpload` arrive over internode RPCs that can be delayed behind a partition. A completion that publishes the destination before the source state is durable lets a late `UploadPart` or abort mutate the upload after the object is visible; a bucket recreated under the same name makes the race worse. RustFS fences each transition with a per-upload state record:

- **Part transactions.** `prepare_part_transaction` stages `.part.N.txn/new.meta` and `fdatasync`s it; the part publication and `rename_part` publish `part.N`/`part.N.meta` with directory `fsync`; `settle_part_transaction` `fsync`s the settled transaction directory. A part is never visible with uncommitted staging metadata beside it.
- **Completion and abort.** `prepare_and_install_head_on_thread` writes and syncs the immutable source backup under `.mpu-completions/<owner>/original.xl.meta` and the target predecessor backup, then persists `.mpu-source-state` (`STATE`) in phase `Prepared`. The source state and its `.mpu-source-retirement` anchor (`RETIREMENT_ANCHOR`) let orphan reclamation prove lineage ownership. The prepared proxy head is installed over the upload's `xl.meta`, moved atomically to the object, then the source state advances to phase `ConsumedUnsealed` before the upload directory moves to `.trash`. `finish_on_thread` completes the same state machine.

The invariant is that no late RPC can observe a state that has not been durably decided: the source state, the retirement anchor, and the destination head are published in an order that makes an interrupted completion either roll back to the exact prior target version or complete idempotently on retry.

## 3. External Merkle shard integrity

An external part in a protected object has a proof sidecar `part.N.integrity.<generation>`. When reading a stripe, RustFS authenticates its proof against the generation and root selected from the metadata quorum, then verifies the shard payload before decoding. The sidecar format and legacy behavior are described in [erasure-coding.md](erasure-coding.md).

Writers publish the payload and its proof on the same write quorum. A reader can use another authenticated replica of a missing or invalid proof. If it cannot authenticate the stripe, it rejects the data. Protected inline objects store a corresponding proof in `xl.meta`. Legacy objects continue to use their existing checksum path.

## What these barriers do not establish

- **Strict mode is part of the contract.** The ordering above assumes the strict durability mode. Mode `none` intentionally offers weaker sync guarantees and is not a power-loss substitute; do not cite behavior observed in that mode as evidence for the strict ordering.
- **Process-stop tests are not power-loss proofs.** The Docker and SIGKILL suites exercise restart behavior; they do not establish that every device and filesystem preserves the same order across a hardware power cut.
- **Throughput deltas are the barrier cost.** A workload that performs more barriers can be slower than one that performs fewer; that difference is the price of the guarantees above, not by itself a defect. Any proposal to remove a barrier must name the invariant it no longer needs and cover the failure with a deterministic test.
- **The benchmark snapshot is not duplicated here.** Numbers live in the performance PRs and their receipts; this document is normative for ordering, not for performance claims.

## Related documents

- [delete-transaction-recovery.md](../operations/delete-transaction-recovery.md) — operator procedure, recovery decisions, blocked evidence, upgrade rules.
- [erasure-coding.md](erasure-coding.md) — erasure geometry, decode, quorum, and the on-disk compatibility contract.
- [multipart-rpc-delay.md](../testing/multipart-rpc-delay.md) — deterministic delayed-RPC multipart publication tests.
- [drive-timeout-tuning.md](../operations/drive-timeout-tuning.md) — the liveness budgets that surround these barriers; they bound drive responsiveness, not durability.
