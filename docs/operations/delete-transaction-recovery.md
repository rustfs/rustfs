# Delete transaction recovery

An interrupted object deletion can leave metadata backups, reserved shards, or
an unpublished target. Normal S3 listings cannot discover all of these files.
Recovery therefore inspects raw transaction records on every configured drive
in the owning erasure set under the bucket incarnation fence and exact-key
write lock. It does not modify GET or PUT behavior.

## Decisions and replay

New deletions assemble the backup, versioned prepared journal, and exact target
in the private system temporary area, then atomically publish the complete
transaction directory before modifying metadata. Interrupted preparation cannot
leave an undiscoverable target-only record or temporary file in the object key. After the metadata write quorum, the coordinator publishes durable
commit receipts to a write quorum before returning success. A failed or lost
publication response is indeterminate: recovery must inspect the persisted
records instead of immediately restoring the backup.

| Evidence | Action |
| --- | --- |
| New prepared transaction, no decision, intact original shards and matching generation | Restore and sync the original metadata before removing preparation evidence. |
| Structured commit receipt | Publish the certified target to matching returning participants and finish deletion. |
| Missing, unavailable, or unsupported participant | Preserve records and retry when every configured participant can be inspected. |
| Newer generation or partially overlapping version history | Preserve records and report blocked recovery. |
| Historical backup or disk-local marker without a structured set decision | Preserve records during automatic recovery. |

Missing local metadata does not authorize user-bucket residue cleanup, even
when the current object exists on a metadata quorum. Legacy local cleanup is
restricted to internal system-bucket maintenance. User-bucket legacy residue
uses only the guarded set-wide removal described below. Dry-run and execution
share the same source-generation check; an already-absent explicit non-null
version can converge without touching unrelated live versions.

Rollback preserves native multipart metadata and integrity sidecars. Protected
parts require their declared proof generation; recovery verifies both the proof
records and actual shard payloads before restoring metadata or removing
recovery evidence. Missing or corrupt required proofs leave the transaction
blocked with its backup intact.

A disk-local `delete-data.<T>` marker does not prove an erasure-set decision.
Returning drives cannot restore stale data after a certified deletion. Commit
receipts remain until every participant and related transaction for the key
has converged. For consecutive certified version deletions, an older decision
can finish its own data cleanup after later deletion removes current metadata.
A prepared copy needs a matching same-transaction decision before promotion;
absence alone cannot certify it. Cross-transaction null-version supersession also requires causal
predecessor evidence; timestamps alone cannot authorize it. Cleanup respects active snapshots and removes only validated
transaction files, with directory removal performed nonrecursively.

A live object upgraded from 1.0.1 can still carry an old
`reserve-delete-data.<T_old>` inside its data directory. A later certified
deletion may reclaim that regular-file reservation together with the payload
only in the directory owned by the current transaction. The old reservation
never authorizes deletion by itself. Foreign commit markers, malformed marker
names, symlinks, unknown files, live versions, and UUID-prefix child objects
remain protected. Snapshot release uses the same checked cleanup path.
The fast path does not synchronize the rename of its own
`reserve-delete-data.<T>` to `recovery-delete-data.<T>`, so after a crash a
committed transaction can keep its reservation name. Recovery and cleanup
accept either name only for the transaction that the durable receipt
certifies.

Ordinary heal applies the same boundary to orphan data directories. A UUID
directory name alone is not evidence that a directory contains disposable
shards: it can be a child object's key. Reclamation requires a complete drive
inventory, readable parent metadata that does not reference the directory, no
pending transaction records, and a leaf containing only recognized payload
files. The final mutation rechecks these conditions under the metadata lease,
including after snapshot deferral. It unlinks only the classified files and
removes the empty directory nonrecursively; strict mode synchronizes both the
leaf and its parent. Missing metadata or an unsupported inspection RPC leaves
the directory intact for later recovery.
The evidence check traverses empty pages until completion and owns its iterator
state for the request, so large multipart directories do not block cleanup and
completed or canceled probes do not consume shared discovery cursors.

## Entry points

Every startup, including a clean restart, starts incremental raw discovery of
local transaction records once the instance's bucket metadata system has been
published. Bootstrap is not classified as a failed disk scope and cannot
consume the initial discovery obligation. During normal operation, deletion registers a
bounded, coalesced exact-key retry hint before preparing metadata. Synchronous
completion clears only its own hint generation; an uncertain publication or
unfinished cleanup remains eligible for automatic replay without another
DELETE or administrator request. The on-disk journal and receipt remain the
only durable decision authority; the in-memory hints contain no commit decision.
Returning drives and queue overflow request discovery again, and a low-frequency
bounded reconciliation scan covers records written through remote participants.
Discovery advances by pages and retries failed sources separately, rather than
rescanning every healthy bucket on each maintenance tick.

Settlement uses a rolling window of at most four distinct keys, admitting at
most sixteen attempts per maintenance tick. A slow shard verification or
exact-key lock does not hold up other keys or later admission windows. A newer
hint for an active key remains queued until that key's attempt completes.
Cancellation retries admitted generations without clearing newer hints. Queue
overflow remains covered by durable discovery, including after a restart.
These limits bound background work, not the canonical rollback deadline or
its durability checks.

A key that repeatedly fails for the same transient reason waits 4–8 seconds on its first retry, then uses jittered exponential backoff capped at five minutes. A corrupt record is rechecked after 7.5–15 minutes. Rediscovery preserves the delay for retained hints, while a newer foreground delete generation becomes eligible immediately once any active attempt completes. When inventory observes a returning local drive, keys waiting for quorum in that pool/set become eligible at the next admission. A delayed key does not hold an execution slot. The delays are in memory; they do not change persisted decisions or postpone startup discovery. For exact-key diagnosis, the `heal_delete_recovery_blocked` debug event records the bucket, key, and counts for ambiguous legacy evidence and other safety blocks.

A warning with `event=delete_recovery_status` and `state=hint_recovery_corrupt` identifies the pool, set, bucket, and object when a retry first enters the corrupt state. Repeated attempts in that state suppress the per-key warning. Restrict access to these logs because object names may be sensitive. A zero corrupt count in a later settlement interval does not establish that the key has recovered.

When the retired shard directory also contains `xl.meta.bkp`, preserve the entire directory. For a committed single null-version deletion to absence, recovery can retire its own marker while leaving the shards and backup together for set-wide verification. A matching directory name alone cannot prove that a backup is obsolete. Do not move the backup or retry DELETE as a cleanup procedure.

Query `GET /rustfs/admin/v5/scanner?view=DETAIL` on each node’s admin listener for `delete_recovery_status`. The field is absent on older versions and until the local store registers its recovery worker. `pending_keys` counts distinct keys queued or in progress, including the `in_flight` subset. A new hint for an active key counts once. The `missing_quorum_waiters`, `blocked`, `corrupt`, and `failed` counts describe queued retries by reason. `rescan_pending` indicates an outstanding discovery request. An empty queue alone cannot establish that all on-disk records have been discovered or settled.

When diagnosing high disk reads after a restart, separate raw discovery from settlement of already discovered keys. Sample the `delete_recovery` subsystem's discovery and settlement retry events alongside per-drive operations and foreground latency over the same time interval. These events report changes in retry state; their count is not a count of disk reads. A full sweep that completes without deferred sources and with at least one completed scan unit emits an info-level `delete_recovery_status` event with `state=discovery_complete`, `deferred_sources=0`, `pending_keys`, and `completed_scans` at startup and at the hourly anti-entropy sweep. A sweep with deferred sources or no completed scan emits no completion event, so a clean completion is distinguishable from a scheduler that never ran, stalled, or had no sources. The ECStore recovery worker runs independently of the scanner and HealManager switches. Stopping an admin heal or accepting a legacy MRF responsibility does not settle a delete transaction. Leave the on-disk records in place: they are the evidence recovery needs to finish or roll back that deletion.

Corrupt record contents remain discoverable by their physical key; exact-key
inspection rejects them without hiding later records. Unsafe paths, symlinks,
and structural filesystem errors still stop that discovery scope.

Unclean-shutdown erasure-set healing also performs transaction recovery before
ordinary object listing. Administrator bucket, set, prefix, and object heal use the
same recovery core. Existing heal selection, lifecycle admission, namespace
locking, and movement guards still apply. Prefix recovery settles only matching
keys, including transactions hidden from listings. Dry-run inspects and reports without
settling transactions.

LIST does not remove historical residue on updated nodes. During a rolling
upgrade, older nodes can still remove it while serving LIST. A bucket with
hidden residue can still fail DeleteBucket; recover known keys with an
unconditional exact-key DELETE, or inspect and remove eligible residue through
administrator heal.

An unconditional DELETE of a missing exact key, or an administrator heal with
`remove` enabled, can authorize historical residue removal only when the
bucket is authoritatively never-versioned and has no Object Lock. Every
configured drive must be inspected, the current object must be absent, and all
residue must match the guarded legacy layout. Versioned/suspended buckets,
retained versions, conditions, unknown entries, symlinks, and prefix children
are not covered by that authorization. The same fresh intent can certify the
absence of an unprotected new prepared null-version transaction when every
configured drive has no current metadata. This is a new authorized decision;
it does not infer an old commit from missing causal evidence. Mixed or
unrecognized historical layouts remain blocked.

A certified absent-target transaction can coexist with an unrelated old backup
in a different data directory. Automatic recovery finishes the certified
transaction's own cleanup, preserves the ambiguous backup, and retains receipts
until the whole key settles. A fresh unconditional DELETE can discard eligible
legacy residue alongside those receipts under the same checks above. A foreign
transaction marker alone never authorizes removing the backup.

An isolated `xl.meta.bkp` is not enough to distinguish a committed delete from
an interrupted rollback. Automatic recovery does not guess which outcome was
intended. Preserve a copy of the original volume and use an authoritative
application backup or snapshot for recovery when no transaction decision can be
established. `remove` means explicitly discarding eligible residue; it cannot
restore ambiguous data or bypass versioning and Object Lock protections.

A missing specific-version DELETE first recovers hidden transactions and then
reads the current version again. It must not acknowledge an unresolved hidden
version as an idempotent no-op.

## Inspecting blocked deletes

Use an account with the Heal admin permission. With a CLI that provides `rc admin heal delete-residue`, list the bucket, inspect a candidate by its exact key and reported pool/set, and save the inspection before considering an action. Send signed Admin API requests to the dedicated admin listener under `/rustfs/admin/v5/`.

For example, list the first page on a node-specific alias, resume with its cursor, and inspect the exact key on the pool and set returned in the page.

```sh
rc admin heal delete-residue list NODE --bucket BUCKET --limit 32
rc admin heal delete-residue list NODE --bucket BUCKET --cursor CURSOR
rc admin heal delete-residue inspect NODE --bucket BUCKET --object 'prefix/key' --pool 0 --set 0
```

| Operation | Request | Result |
| --- | --- | --- |
| List physical candidates | `GET deleteResidues?view=DETAIL&bucket=BUCKET&limit=32` | One page from a configured drive. The default limit is 32, with a range of 1 to 64. Read `source`, `sourceStatus`, `candidates`, and `nextCursor`. |
| Continue listing | `GET deleteResidues?view=DETAIL&bucket=BUCKET&limit=32&cursor=TOKEN` | Send the single-use token back to the same node. Continue even after an empty page if it carries a token. Tokens expire after five minutes of inactivity. Restart the listing after expiry, a bucket recreation, or a drive identity change. |
| Inspect one key | `GET deleteResidueInspection?bucket=BUCKET&object=KEY&pool=0&set=0` | The bucket incarnation, configured participants, per-transaction evidence and reason. Use the returned resource `name` and the fingerprint only when a fresh discard is eligible. URL-encode query values. |
| Discard eligible legacy evidence | `POST {name}:discard?view=DETAIL` with JSON `{"requestId":"<UUID v4>","expectedFingerprint":"<inspection fingerprint>"}` | Rechecks and conditionally discards eligible evidence in the selected set. The evidence describes the pre-discard inspection. Check the returned number of reclaimed transaction groups. |

On a legacy bucket without a persisted incarnation, either the first list or a direct inspection can initialize that identity under the bucket lifecycle lock. Neither operation changes object data or delete evidence. You can inspect a key without listing first, including during decommissioning or rebalancing. Discard requires a previously persisted identity and defers while the pool is moving or suspended.

Candidates may repeat across drives and pages. The list reports a traversal of a changing bucket, including records that can be recovered normally. A terminal page with `complete=false` or nonzero `incompleteSources` means some sources were unreadable. An unavailable participant, a work limit or a protected bucket cannot produce an executable preview. Read the evidence for each key before deciding whether to preserve it. A key can have surviving data elsewhere in a multi-pool deployment.

Preserve the original volumes or a snapshot first. Discard is suitable only when the application owner confirms that the exact key was intended to be deleted. The bucket must have authoritative never-versioned state and no Object Lock, every participant in the selected set must be inspected, and every copy must pass the existing absence and layout checks. Bring all participants up to the release containing the guarded discard before executing it. Retain the evidence and use an authoritative backup if the data is needed or the intended decision cannot be established.

When one drive holds multiple legacy backups for a key, the drive must validate all of them together before inspection can issue a fingerprint. Overlapping data directories or a peer that cannot perform that check prevent cleanup. The reported `reclaimed` count refers to transaction groups across the selected set, regardless of the number of physical copies.

A PUT, bucket recreation, drive replacement or recovery attempt can invalidate an inspection. Discard rechecks the evidence under lock. A stale fingerprint on an existing resource returns HTTP 412. A named transaction that has disappeared returns HTTP 404. An identical retry with the same request ID can replay the original receipt. Discard is not atomic across drives. After a lost response or drive failure, inspect again and review the remaining evidence before issuing another action. Discard does not acknowledge a historical commit or remove an application object through S3.

## Historical heal backups

Classify a retained backup from its original evidence before requesting any
mutation. A readable current object, matching ETag or modification time does
not prove that the transaction which created the backup completed.

| Class | Evidence and handling |
| --- | --- |
| A: proven completed publication | The successful heal operation still owns its bucket, object and commit fences and has the exact backup returned by that publication. Its storage owner may unlink that backup. A historical pathname cannot reconstruct this authority after restart. |
| B: identified unfinished transaction | A validated prepared journal or commit receipt identifies the delete/rollback owner. Use the existing transaction recovery path; do not treat its backup as a separate heal-cleanup candidate. |
| C: unknown or conflicting history | Keep the backup and report its scope and inspection evidence. This includes a live write/heal backup without a durable success receipt, even when its metadata matches the current object. |

For a known backup directory UUID, the existing
`DiskAPI::inspect_delete_transaction(bucket, key, uuid)` reads the local or
remote participant's evidence without settling it. Record the bucket
incarnation, pool/set, UUID, metadata digests and inspection fingerprint. A
result with no journal and a present `backup_digest` remains class C. In
particular, delete state `Absent` can mean a matching live write backup rather
than an absent file; it grants no cleanup permission. Delete discovery and
administrator heal dry-run deliberately exclude those live backups, so their
counts are not a complete inventory of historical heal files.

Keep the original bytes through classification and repeated inspection. A
changed fingerprint or scope requires a new inspection, not a retry of an old
cleanup decision. Bucket recreation and active rebalance/decommission must
reject or defer the original recovery admission. Ordinary object versions and
tier free versions retain their own owners; local backup classification never
authorizes deleting a remote tier object. There is no automatic historical-A
cleaner for backups lacking the original publication authority.

## Upgrade and failure handling

Upgrade all participating nodes before relying on the new protocol. Recovery
uses one authenticated additive RPC; unsupported peers cannot silently accept
new flags through the legacy delete endpoint. An online older participant
causes the modern operation to fail before decision publication. Modern nodes
also reject legacy forward transactional user-bucket deletes. A cluster still
controlled by an older majority retains the older behavior. Do not downgrade
while recovery records remain; old binaries cannot interpret the new protocol.
An upgraded initiator reports an unsupported participant as retryable S3
`ServiceUnavailable` (503), including when the delete aggregates pool results.

Keep unavailable drives and transaction directories intact. Bring the full
set online, run a scoped heal in dry-run mode, inspect its recovery result,
and then run the same scoped heal without dry-run. Use `remove` for ambiguous
historical residue only after verifying that the exact objects are intended
to be deleted and the bucket meets the restrictions above. Do not recursively
remove transaction directories by hand to make a bucket appear empty.

Recovery reports discovered, committed, rolled-back, reclaimed historical,
blocked, pending, and failed outcomes. Pending and failed counts can represent
an incomplete set or a failed discovery/inspection scope rather than a known
number of transactions. Bucket and prefix results
include a structured `deleteRecovery` status: `pending` means unavailable
participants or unfinished work, `blocked` means insufficient safe evidence,
and `failed` means corrupt transaction data. A local corruption or pending
transaction does not prevent other buckets or ordinary object healing from
running. The pass still reports incomplete recovery and does not publish a
completed recovery checkpoint. Cancellation, lifecycle/incarnation changes,
movement fences, invalid paths, and other set-level errors retain their
termination semantics. Exact-object recovery still returns a retryable quorum
error for unavailable participants; blocked evidence requires operator
investigation. A successful
S3 delete response does not imply immediate physical cleanup while snapshots
or returning participants still retain necessary proof.

If ordinary set healing overlaps unresolved transactions, its resume state
durably records that coverage needs refreshing. Pending retries preserve the
completed object-scan progress. Once recovery resolves, the set is scanned
again before reporting completion, including when a background rollback already
restored and finalized formerly hidden objects. This additional scan is required
on that recovery transition; it is not a periodic full-set heal.

The upgrade CI retains its pinned rc.5 source and independently tests stable
1.0.1. The legacy-reservation case uses metadata and shards written by the
official 1.0.1 binary and injects an empty reservation while it is stopped;
this is a deterministic interruption fixture, not a hardware power-loss test.
Mixed-version stages verify that modern DELETE fails safely while older
participants are online. They do not promise continuous DELETE availability or
arbitrary downgrade while new recovery records exist.

## Delete log (group commit)

With `RUSTFS_DELETE_LOG_ENABLE=true` on Linux 5.8 or newer in `strict` or `file-sync` mode, each drive keeps an append-only log in `.rustfs.sys/delete-log/`. The fused fast path keeps the existing transaction directory, metadata changes, receipt, and cleanup. Versioned deletes sync surviving target metadata before publishing it.

- An `INTENT` records the prepared journal, exact original `xl.meta`, target metadata, and data directory. It becomes durable before the first change to the key.
- A `COMMIT` becomes durable before the drive reports its receipt and before the client sees success.
- The leader syncs each batch’s records before publishing its checksummed extent in an alternating header slot. Acknowledgment follows the extent sync. Replay ignores bytes beyond the recorded extent and refuses damage inside it. A write or sync error stops the log.

Startup replay materializes the existing recovery format before the drive serves requests. `INTENT` restores a prepared journal. `COMMIT` restores the committed target and leave outstanding cleanup to legacy recovery. Replay preserves matching legacy receipts and independent nested keys.

Admission reserves space for COMMIT and HANDOVER in the active segment. A new INTENT can rotate into a fully prepared spare only if that spare also fits all outstanding reservations. If the log lacks room, the delete uses the existing barriers. Admitted transactions append their completion records without allocating a filesystem segment. Rotation wakes the maintenance worker to prepare the next spare outside the append lock. Segment retirement keeps its periodic schedule. If the spare's directory sync fails, the next attempt uses the same successor number and rotation keeps waiting for a durable spare.

A later mutation of a key whose delete still depends on the log persists the legacy state and appends `HANDOVER`. Volume deletion drains the bucket’s pending log records under the volume mutation guard. A failed handover returns an error for the affected disk operation and keeps its log evidence for replay. The checkpointer and bucket handover serialize filesystem-wide syncs so writeback failures remain visible before retirement. The checkpointer syncs each segment removal before deleting its successor.

`RUSTFS_DELETE_LOG_SEGMENT_MIB` supports 1–64 MiB and defaults to 64 MiB. When the log is enabled and `RUSTFS_DELETE_LOG_GROUP_WAIT_MICROS` is unset, parallel preparation of independent batch intents and parallel receipt publication allow up to 250 microseconds for other records to join the sync. Other operations start a new sync without an intentional delay. An explicit value overrides the wait for all operations, up to 10,000 microseconds. Set it to 0 to disable collection delays. A full group can close early. Each waiter still requires a durable extent covering its record.

Replay runs regardless of the feature setting. Drain the log by restarting with the writer disabled before downgrading to a binary without delete-log support. The drive refuses unrecognized segment versions. Format 3 initializes both extent slots before publishing a segment. Drain experimental format 1 or 2 logs with the binary that wrote them before upgrading.

Heal recovery inspection serializes with key metadata writers while it checks the on-disk state against the durable WAL. This check includes every pending delete on the key. Dry-run and other inspections leave WAL records and directory listing generations alone. A repair or settlement still hands them off before changing metadata. During a rolling upgrade, an older peer with the WAL writer enabled may still write a HANDOVER while inspecting. Upgrade the participating peers before relying on a read-only dry-run with the WAL writer enabled.

Scanner lifecycle expiry uses the same delete path. A queued current-version expiry rechecks the observed generation under the object namespace write lock before it can delete data or create a delete marker. Current-version expiry is refused when namespace locking is disabled.

## Batch preparation and settlement deadlines

`RUSTFS_DELETE_RECOVERY_TIMEOUT_SECS` controls the remote recoverable batch preparation and settlement RPC deadlines, including full shard verification during rollback. Batch preparation returns the per-object results together after the drive finishes staging the groups in the request. Key and bucket lifecycle ownership stay attached to late local filesystem operations after cancellation or timeout.

The default is 900 seconds. Valid values are 30 through 86400 seconds. Invalid values fail explicitly. A stalled peer can hold the batch and its object locks until the preparation deadline because the coordinator waits for each drive’s reply. Ordinary reads, single-object preparation, and guarded batch preparation retain their existing deadlines. A timeout can conceal a completed mutation, so use the recovery records to inspect and settle the outcome.

The records and restores follow the configured durability policy. Strict mode
syncs the required metadata and directory changes. Process SIGKILL testing
checks restart behavior; it does not establish power-loss behavior on every
filesystem or storage device. Mode `none` intentionally offers weaker sync
guarantees. Do not treat a throughput comparison as a durability substitute.

## Reproduce the Docker regression suite

Build the candidate with the test-only barriers enabled:

```sh
cargo build --locked --release -p rustfs --bin rustfs --no-default-features --features e2e-test-hooks
python3 scripts/test/delete_recovery_docker.py --help
```

Pass a native Linux binary with `--binary`, a Linux image containing Python and
curl with `--image`, and a unique Docker namespace. The optional
`--baseline-binary` enables the mixed-version case. The harness uses synthetic
S3 objects, localhost ports, labeled isolated volumes, and a non-root server.
The admin cases create V5 `healJobs` and read the returned job name with `pageSize` on the admin listener. A detailed recursive dry run can include `deleteRecoveryDryRunDiscovered`, the decimal count for the requested bucket or prefix. Missing or truncated evidence cannot establish a zero count.
It stops only its own containers and keeps JSON results and logs in the chosen
artifact directory. Production builds must not enable `e2e-test-hooks`. The `release-batch-crash`
case accepts a normal release binary: it observes persisted preparation before
SIGKILL in one round and persisted commit receipts in another, verifies automatic
mixed inline/external recovery without a new DELETE
or administrator request, and checks that a second clean restart is stable.
This case does not pin an individual instruction or transaction phase.

Physical settlement permits directory-only remnants that ordinary non-force
bucket removal safely prunes. It rejects retained payloads, backup or transaction
records, unknown files, and symbolic links. Final cleanup deletes only surviving
objects before requiring ordinary bucket removal. An interrupted proof GC can
also leave an empty transaction directory beside another drive's receipt.
Recovery retires only that exact empty leaf before republishing a replay
witness; a nonempty directory, including an empty nested prefix, remains
protected. No recursive removal grants transaction authority.

Run the preactivation/prepare/apply/decision process-stop cases, interrupted restore,
returning and untouched peers, both generation orderings, version/retention
and prefix protection, administrator dry-run/removal, response-loss,
permission/corruption, and mixed-version cases. Preserve the source identity
of both binaries with the results. A passing process-stop matrix does not
cover hardware power cuts, Windows runtime behavior, or DELETE throughput.


## Performance acceptance

Linux forward batch preparation admits at most eight independent keys per
local disk request. Duplicate keys, ancestor/descendant keys, noncanonical
paths, legacy operations, and rollback keep their ordered execution. Other
platforms retain serial preparation. The existing per-key metadata lease,
transaction publication, namespace ownership, and strict synchronization
barriers still apply to every admitted operation.

Use `scripts/test/delete_recovery_perf.py` for resource-matched release
comparisons. Supply separate binaries and build receipts; each receipt binds
`binary_sha256`, `source_head`, and the build fields `profile`, `opt_level`,
`target`, `rustc`, `features`, `default_features`, `lto`, and `codegen_units`.
Receipts must describe matching release builds at optimization level 3 without
`e2e-test-hooks`. Preserve any source patch and the build command with them.
For example:

```sh
python3 scripts/test/delete_recovery_perf.py \
  --baseline-binary ./baseline/rustfs --baseline-receipt ./baseline/build.json \
  --candidate-binary ./candidate/rustfs --candidate-receipt ./candidate/build.json \
  --image rust:1.100.1-trixie --artifact-dir ./delete-performance-results \
  --cpuset-cpus 2-5 --memory 4g
```

Both binaries use `GET /rustfs/admin/v5/storage?view=DETAIL` on their dedicated admin listeners by default. Use `--baseline-legacy-admin` only for a historical baseline requiring V3 storage info on its S3 listener. The candidate always uses V5. Failed requests never trigger a protocol change.

The runner uses an A1/B1/B2/A2 sequence with at least three repetitions per
cohort. It checks original bytes and ETags, physical inline/external layouts,
empty listings, physical cleanup, and bucket removal. Each sample also cleanly
restarts its isolated server and waits for the bounded raw discovery page on
every local disk. Startup observations retain whether discovery exceeded
thirty seconds, including for historical baselines whose bootstrap race enters
the thirty-second retry interval; the observation deadline is ninety seconds.
A candidate exceeding the thirty-second budget fails acceptance even when the
longer observation eventually completes.
This separates server readiness and local discovery service time from the
timed DELETE. DELETE begins no earlier than thirty-five seconds after restart
in either variant, keeping process age and early maintenance phases comparable.
Normal scanner/heal loops are disabled for this
controlled attribution; automatic transaction recovery remains enabled.

Cohorts share the same image, CPU set, memory limit, strict durability policy,
and workload. A baseline or candidate drift above ten percent makes the result
inconclusive and withholds improvement percentages. The artifact retains raw
samples and per-operation cumulative disk service times. These concurrent
service times are not an additive wall-clock decomposition. Four logical
volumes on one Docker host filesystem do not represent four independent
physical devices or establish hardware power-loss durability.
