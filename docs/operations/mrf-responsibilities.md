# Retained MRF responsibilities

**Use this when:** inspecting cluster MRF responsibilities, resolving an unverified legacy responsibility, or recovering an unreadable checkpoint.

**Source of truth:** `crates/heal/src/heal/mrf_queue.rs` (`read_replay_source`, `MrfRuntime::flush`), `crates/heal/src/heal/mrf_queue/partial_write.rs` (`probe_unknown_generation`, `list_unverified_legacy`), and `rustfs/src/admin/handlers/heal.rs` (`MrfLegacyResponsibilitiesHandler`).

## Cluster inspection and disposition

Use `rc admin heal mrf` with `admin:Heal` and an alias configured for V5 management. The [management contract](../architecture/mrf-management-contract.md) describes ownership and retention.

| Command | Observation or action |
|---|---|
| `rc admin heal mrf status local` | One bounded page of node summaries |
| `rc admin heal mrf list local` | One page of retained responsibilities |
| `rc admin heal mrf get` | One responsibility selected by node and ID, including active work |
| `rc admin heal mrf refresh`, `recheck` or `accept-risk` | An explicit action on the owning node |

Follow `nextCursor` from the same endpoint until absent and preserve `topologyFingerprint`, node outcomes, and observation timestamps. Cursors cannot be reused across summary and responsibility endpoints or across a topology change. `pageComplete` describes only the current page; it does not certify the entire cluster. A summary uses the consumer's last sample, so retain `sampledAtMs` when comparing observations. Summary and list requests have a five-second deadline; a summary page contacts at most four nodes concurrently and a list page visits at most four nodes.

Treat `unsupported`, `unavailable`, `timed_out`, `budget_exceeded`, `invalid_peer_response`, and node errors as gaps in observation. They must not be converted to zero responsibilities. A `busy` node has exhausted query admission; back off rather than issuing parallel page scans. A `budget_exceeded` node has not started and remains in the continuation. After a topology-change error, restart observation and correlate retained IDs without mixing old and new page completeness.

Select the topology-derived node and exact responsibility ID. Use `refresh` for identity observations and `recheck` for a new verification bound to the expected bucket incarnation. Risk acceptance requires an explicit reason, reference and acknowledgment that data remains unverified. Keep the action request ID and original receipt.

Read the returned per-node outcome before treating an action as acknowledged. Successful action replies retain the durable responsibility and explicitly report `dataVerified: false`. A timeout is ambiguous: observe the same ID on the same node before retrying, and retain the original risk-acceptance request ID. Disappearance from a parked list can mean the entry became `active`; disappearance from a single-ID lookup is not a verification receipt.

## Task diagnostics and guarded actions

Use `rc admin heal mrf active` for active entries and `rc admin heal mrf diagnostics` for the original target. After a lost response, read `rc admin heal mrf receipt` or use `rc admin heal mrf reconcile` with the saved Console or CLI receipt.

Use the observed revision for each action. If the revision changes, inspect the same ID and incarnation again. Reconcile uncertain actions under the original request ID. Never reissue a disposition against a replacement responsibility.

The owner publishes accepted requests and exact retirement or repair evidence with the matching committed checkpoint. An optional checksummed companion preserves this information across restart without changing the existing lifecycle data format. Old readers can process the recovery data. A subsequent older writer does not maintain the new history. Missing history may also indicate expiry or eviction. Retention is up to 24 hours and 512 records each for actions and responsibility terminals, per owner. Short-term admission observations are process-local and retained for up to 10 minutes. The execution state describes the task. The terminal outcome describes the proof that released the responsibility. Independent content verification is still available through the integrity job API.

The owner retries an unreadable history companion against the same checkpoint before publishing its successor. Pre-commit failures leave the confirmed checkpoint authoritative. If a guarded action loses its commit outcome after manifest publication has started, the owner retains the files and refuses to overwrite the uncertain checkpoint. Restore storage access as needed and restart to obtain a new observation before deciding on further action.

## Held legacy object deleted after the repair

A `held_unverified_legacy` responsibility leaves automatic Deep heal dispatch. The owner can release a held unversioned partial-write responsibility after a read-only probe establishes absence on every member in its original pool/set and finds no pending delete transactions. This requires the recorded bucket incarnation and the same responsibility lease. A live object, incomplete evidence, unavailable disks, or a changed identity leaves the responsibility pending.

The owner starts at most one probe per second with one in flight. An individual key is eligible again after one minute. The owner schedules probes independently of foreground DELETE. Monitor `rustfs_heal_mrf_held_absence_probe_total` for proof, retention, timeout, and unavailable outcomes. `rustfs_heal_mrf_unverified_legacy_due` and `rustfs_heal_mrf_unverified_legacy_oldest_due_seconds` show the probe backlog after each scheduling tick: a due count that stays above zero with a growing oldest-due age means the one-per-second probe is behind, while zero due with a growing oldest-held age means the probe is retaining records for a storage or delete-history reason. An operator can still target a matching responsibility with `recheck`.

The owner also checks exact bucket retirement records in a separate background slot. One lookup may run at a time with a five-second deadline, and a generation becomes eligible again five seconds after a lookup starts. While the lookup waits, the consumer can accept and commit new durable responsibilities. Monitor `rustfs_heal_mrf_bucket_retirement_probe_total` for the lookup outcomes.

Active durable replay shares one live incarnation lookup per bucket within a dispatch pass. After one second the pass stops starting lookups for new buckets. A lookup in progress uses the storage timeout, and unexamined work stays due for a later pass. Storage checks the expected incarnation again when executing the repair.

## Blocked delete generation

The status `blocked_delete_generation_conflict` means repeated inspection found a live object generation that the committed delete cannot remove. The responsibility lists the bucket, object, and `deleteTransactionId`. RustFS retains the receipts, the live generation, and the partial-write responsibility. Automatic dispatch pauses on the owning node. After resolving the generation conflict, use `recheck` with the responsibility ID and bucket incarnation. On restart, the owner reads the retained receipts again before deciding whether to resume or block.

The status `blocked_delete_legacy_ambiguous` means delete recovery found ambiguous legacy residue (such as a separate unjournaled `xl.meta.bkp` coexisting with a finished delete transaction) whose outcome cannot be proven automatically. RustFS preserves the ambiguous backup, all transaction receipts, and the partial-write responsibility, pauses automatic MRF dispatch on the owning node, and exposes the exact bucket, object, version, pool/set scope, and bucket incarnation through the responsibility listing. Risk acceptance is rejected for this state. Preserve the backup and receipts, recover data from an authoritative backup or snapshot if needed, resolve the residue according to [delete-transaction-recovery.md](delete-transaction-recovery.md), and then use `recheck` with the responsibility ID and bucket incarnation. On restart, the owner re-inspects the retained on-disk evidence before deciding whether to resume or block.

## Relating MRF to integrity audit

Use [bounded integrity audit](shard-integrity-audit.md) when independent expected SHA256 evidence exists for supported object versions. Preserve the audit job ID and per-item result alongside the node/responsibility ID and bucket incarnation. A stored checksum supports consistency with that metadata; it does not establish external historical provenance. An audit does not remove MRF responsibility or authorize risk acceptance automatically.

If no eligible expected digest exists, report the content as unverified and retain the responsibility. Protected migration and protected new writes are separate operator decisions with separate compatibility gates. A successful protected copy does not rewrite the historical source, transfer its responsibility, or enable protection for the fleet.

## Unknown bucket identity

Run `rc admin heal mrf list local`. Pass the returned cursor to the next page using `--cursor` until exhausted. Compare responsibility IDs and original pool and set scopes. Bucket and object names alone cannot prove identity.

`legacy_generation_unobserved` means the original source identity is unknown and no current identity has been observed. Both incarnation fields remain null. A missing bucket is not evidence that this responsibility can be acknowledged or removed.

These entries stay outside object-heal dispatch. After an initial 60-second delay, the consumer rotates through a bounded probe queue, attempts at most one identity lookup per dispatch round, and limits each lookup to one second. Failed or unresolved attempts use the existing bounded backoff, with a five-second minimum and a 60-second ceiling. The queue examination budget is `RUSTFS_HEAL_MRF_REPLAY_BATCH`.

The listing exposes `lastIdentityProbeResult` (`unresolved`, `unavailable`, or `known`), `lastIdentityProbeAtMs`, and `nextIdentityProbeAtMs` when available. The result and last-probe timestamp are process-local observations. For lifecycle V1, restart resets the probe delay; these timestamps do not establish when a responsibility was first retained.

A lifecycle V2 checkpoint can contain `source_and_current_generation_unknown`. It retains the first-held timestamp, next-probe timestamp, and attempt count. Both incarnation fields remain null, and the listing exposes the first-held timestamp as `heldSinceMs`. Restart restores the remaining delay within five to 60 seconds, including after clock changes or an expired deadline. Identity probes retain their schedule after unsuccessful lookups. Risk acceptance and targeted recheck require a known current incarnation; a guessed identity cannot bypass refresh.

When a same-name bucket becomes visible, its identity is recorded as the observed current incarnation in `legacy_generation_unknown`. The source stays null. This transition does not enqueue object repair or create a repair proof. Targeted recheck remains rejected because the original generation cannot be established.

An explicit refresh distinguishes a successful lookup with no identity from a lookup failure. The former returns an unresolved-identity error; permission, quorum, transport, and invalid-identity failures return service unavailable without exposing internal storage details. Neither case is reported as a proven incarnation change.

## Durable capacity and restart planning

A rising `rustfs_heal_mrf_durable_capacity_rejected_total{reason="lifecycle_bytes"}` means the owner could not reserve space for another lifecycle record. The resident queue and both checkpoint files have independent limits. In 1.1.0 the lifecycle reservation alone could stop admission at about 55,923 entries with the default limits. The count also depends on object key lengths and any recorded operator evidence.

`RUSTFS_HEAL_MRF_JOURNAL_MAX_BYTES` defaults to 8 MiB. A 32 MiB journal allows a lifecycle companion of up to 128 MiB per owner. Larger checkpoints may take longer to flush and replay. Measure `rustfs_heal_mrf_flush_seconds`, `rustfs_heal_mrf_flush_component_bytes`, and free space during a staged increase. Keep the limit consistent across owners. Before rolling back or reducing it, verify that each returning reader can accommodate the files already written by that owner. A reader configured with a smaller limit can reject a larger checkpoint. Keep all checkpoint files intact.

Increasing capacity buys time for investigation. An object that is present and readable can still lack shard integrity evidence. Review the retained responsibility and any available repair proof before an operator disposition. An explicit acceptance records that decision and preserves the unverified status.

A rejected durable admission can fall back to best-effort processing. Monitor `rustfs_heal_mrf_dropped_total` and `rustfs_heal_mrf_queue_depth` alongside the rejection counter. These aggregate measurements cannot certify completion for a particular rejected write. Before restarting an affected owner, verify the affected objects against independent integrity evidence and confirm the owner's checkpoint is readable. If the affected set or integrity evidence is unavailable, treat the recovery outcome as unknown.

## Unreadable checkpoint

A committed lifecycle companion with an unknown state, unsupported version, invalid contents, mismatched owner/sequence, conflicting replicas, or no readable replica must not be treated as an absent legacy companion. A genuinely absent companion remains compatible with older snapshots.

If replay cannot read the committed owner, the consumer retains the original payloads, manifests, lifecycle companions, and compatibility mirrors. It rejects durable admission, responsibility listing/lookup/actions, snapshot publication, and cleanup. It also stops object dispatch. A cluster summary can expose `checkpointReadable: false`; it does not turn retained or unavailable counts into a healthy page. The read failure is sticky for that process: restore a compatible reader or repair the storage fault, then restart and inspect the retained files again.

Do not delete a companion, journal, or commit manifest to clear this condition. An empty API response would be misleading; the API returns service unavailable while the owner is unreadable.

## Format and rollout boundary

The writer is disabled by default. With `RUSTFS_MRF_LIFECYCLE_V2_ENABLE=false`, owners that have not read a V2 checkpoint continue to emit lifecycle format version 1. A source-less `Active` record still means a parked legacy responsibility, and observing a current incarnation uses the existing `LegacyGenerationUnknown` state.

The reader accepts lifecycle formats 1 and 2. Replaying a V2 owner preserves that format in successor checkpoints, even after the current bucket becomes visible; it never writes the new state inside a V1 envelope. A valid V2 unknown-generation state cannot contain a source incarnation. Unknown fields, missing retry fields, unsupported versions, and mismatched envelope/payload versions remain unreadable.

Peers can query a dedicated MRF lifecycle reader capability through the authenticated heal-control RPC. Its response binds the maximum readable lifecycle format, topology member and process epoch to the requested topology and fresh challenge. Old peers that cannot answer this probe return an error; the general heal-control and cross-pool capabilities are not substitutes.

Set `RUSTFS_MRF_LIFECYCLE_V2_ENABLE=true` only after deploying compatible readers to every member and qualifying the rollback binary. For each new unresolved-generation state, the writer requires a fresh authenticated observation of every configured remote member and its own decoder. Missing, unreachable, duplicate, unknown, or older members prevent promotion. Each observation has a five-second deadline. One observation establishes the publication permit; a second, shared by all replicas, rechecks the fleet before the first manifest commit. The permit has a fixed 30-second deadline that later probe refreshes cannot extend. Every manifest commit checks the current permit locally. Local disk workers retain the publication permit through native I/O, including after an async timeout or cancellation, and recheck it before the publishing rename.

The capability probe does not persist a cluster version floor. The minimum rollback reader must support lifecycle format 2 and preserve unknown-generation records on restart and subsequent flush. The initial qualified rollback candidate is [d8fe88ad4cb57c74f5061fccf6ffc1b4932368aa](https://github.com/rustfs/rustfs/commit/d8fe88ad4cb57c74f5061fccf6ffc1b4932368aa), which includes the V2 reader and the dedicated capability response. Pin and verify the deployed binary or image digest; this commit is not a released-version guarantee. Disabling the writer prevents new promotions but does not downgrade an existing V2 owner. Keep a compatible reader on every member and never convert the retained state to `Active` or remove its companion to force a rollback.

## Append-only admission log

`RUSTFS_MRF_ADMISSION_LOG_ENABLE` is disabled by default. When enabled and the active journal set is entirely local disks, a durable admission batch is acknowledged only after its records are appended and `fdatasync`ed to an admission segment on **every** active journal disk, bound to the last committed checkpoint `(owner, sequence)`. Completion of a batch on only some replicas returns a persistence failure and falls back to the existing full checkpoint path instead of acknowledging a partial segment. Admission acknowledgements no longer serialize the retained snapshot and lifecycle companion ahead of the waiting `PUT` responses. Full checkpoints remain the compaction boundary: the periodic tick and other foreground-triggered flushes are deferred while durable admissions are active, then checkpoint after one quiet flush interval; an exhausted segment budget falls back to the existing full checkpoint path before acknowledging.

Segments live under `buckets/.heal/mrf/admissions` in the metadata bucket as `admission-{owner}-{baseSequence}-{segmentSequence}.bin`. Each file carries a CRC-protected header and CRC-framed batches; each batch carries a CRC-protected header over its frame length plus a frame CRC, and inside it each intent frame carries per-record CRCs, the assigned responsibility ID, and the source bucket incarnation. Replay validates every complete batch, discards only an incomplete trailing batch on the last segment, treats an empty, header-only, or short-header segment as an interrupted creation that cannot hide complete data from another replica, and fails closed on invalid or corrupt complete data, a missing middle segment, conflicting replica prefixes, a segment bound to a newer checkpoint, or when no complete replica can list or read a segment. An unavailable replica (for example an offline or faulty disk) is tolerated only when at least one other replica completes the listing (including proving the segment directory is absent) or read; an unexpected error still fails closed. Each new segment path also fsyncs the directory chain created for it before acknowledgement, and a retry after a failed directory sync repeats that barrier; deleting or crashing a disk invalidates a cached directory-sync barrier so a recreated path syncs again. An append waits for every active local journal disk to complete instead of dropping slow replicas after a majority; a timed-out drive append is treated as ambiguous and does not issue an immediate segment delete while its blocking worker may still run; a failed or partial append on the active local append set poisons the admission log until a full checkpoint commits. When the journal set is not entirely local or the append primitive is unavailable, the batch takes the existing full-checkpoint fallback without poisoning the log or issuing cleanup deletes. An owner never reuses a torn segment. Replay reads the newest committed checkpoint plus contiguous segments for that exact owner and base sequence, keeps the latest admission per responsibility key, and validates unique responsibility identities before adoption. A successful checkpoint publication covers all earlier admissions and removes only segment files whose base sequence is older than the committed checkpoint; segments for the current baseline are retained until a newer checkpoint covers them. Idle checkpoint cleanup runs only after covered segment cleanup succeeds; replay source cleanup keeps retrying while any old segments remain instead of marking already-deleted segments active.

If the journal disk set includes a remote replica or the append primitive is unavailable, the consumer keeps the existing full-checkpoint acknowledgement path. With the flag disabled, startup replay reads only committed checkpoints and journals and does not depend on admission segment replicas. Enabling the flag requires every node and the qualified rollback binary to understand admission segments before a mixed-version downgrade. An older binary ignores the segment directory and replays only the previous committed checkpoint; if it later publishes a successor checkpoint, the new binary treats segments based on the older checkpoint as covered, so acknowledged admissions from the segment-only window are lost. Do not enable the flag during a rolling downgrade or before the rollback binary is qualified.

## Interrupted writer publication

The consumer keeps the original visible responsibility until a matching payload, lifecycle companion, and manifest have committed. It preserves the responsibility ID, intent digest, scope, and unknown source identity. The first successful unresolved lookup in the current process establishes the first-held timestamp; denied writer admission does not reset it. V1 data cannot establish observations made before a previous restart. A compatibility-mirror failure after that commit leaves the owner in V2 and retries the mirror; it cannot undo the committed state.

An uncertain publication freezes that owner's checkpoint body. Listing remains available, while new durable admissions and lifecycle actions return a persistence error. The consumer retries the same proposal within the existing five-to-60-second backoff. An exact owner/sequence/body readback can confirm a lost successful result without requesting new writer authority. Conflicting or unreadable evidence remains retained. Restore reader connectivity or the storage fault and let this retry path proceed; do not delete journals, companions, or manifests.
