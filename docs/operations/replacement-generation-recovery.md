# Replacement generation recovery

Automatic replacement intents use schema 7 and completion proofs use schema 2.
The peer replacement recovery status RPC is at protocol version 2. A persisted
`rebuilding` phase is reported as running only while the same generation has a
live local executor.

## Mount changes and restart

Each replacement executor takes exclusive locks on all descriptor-pinned target
roots in endpoint order. The permanent `.rustfs-replacement.lock` inode must not
be removed while a service or worker can access the disk. Cancellation waits for
issued storage operations; a dropped waiter does not release their execution
leases.

When a mount identity changes, startup and the disk scanner use the same recovery
decision. The predecessor records one successor UUID and the exact marker values
that may be transferred. A successor starts with an empty cursor and scans the
union of the previous bucket plan and currently listed buckets. It cannot enter
`rebuilding` before every marker has transferred. Interrupted transfers resume
with the recorded UUID and retain markers already transferred.

Unknown marker owners, an unavailable anchor, stale revisions, changed slots,
and exhausted retry budgets stop recovery. Inspect the durable error and retain
the source metadata. Do not delete `healing.bin` to bypass ownership checks.
Completion proof must bind the new target identities and lineage before its
markers can be cleared. Handoff authorities, migration receipts, original legacy
records, and completion proofs are retained for diagnosis; automatic retention
does not collect a referenced authority.

## Retry budget

Targeted automatic replacement does not inherit the ordinary heal task execution deadline (`RUSTFS_HEAL_TASK_TIMEOUT_SECS`). Long rebuilds can continue under the same generation and retain their checkpoint. Cancellation still takes effect at safe boundaries and storage failures still use the rebuild-attempt budget.

On upgrade, an exhausted rebuild whose recorded failure is exactly `Heal task timeout` can receive one retry. Under the target locks, recovery checks the durable generation, every target marker, readiness, the checkpoint and the absence of a completion proof. With unchanged mounts, it rewinds the checkpoint before publishing the retry.

A container restart can change the Linux mount ID. If only that ID changed and every endpoint, canonical path, physical device list, device number and root inode still matches, recovery reserves a fresh successor and the retry in the same durable update. The successor takes over the markers and scans from the beginning. It never resumes the predecessor's cursor. An unavailable target, a different root, a missing or conflicting marker, or a full 32-link lineage prevents this admission.

If the successor exhausts its rebuild budget, another remount cannot grant a new retry. A readiness deferral on an exhausted pass requires the original target identities. Recovery checks readiness and available lineage space before it validates the old checkpoint or lists buckets for a remounted timeout.

Keep the fixed version on the recovering node through verification and marker cleanup. Check `GET /rustfs/admin/v4/heal/replacement-recovery` for the successor's `completed` record with a `verifiedAt` timestamp on the expected slots. The predecessor can report `transferred` before the scan finishes. Leave `healing.bin` and `.rustfs-replacement.lock` in place.

`max_retries` counts rebuild attempts only. A rebuild attempt starts after the
target is formatted and the generation is `rebuilding`; a failure in that phase
consumes one attempt, and a pass that ends with failed or skipped versions
consumes one attempt when the target is ready. Nothing else consumes it:

- a format fence rejection or any other failure before `format.json` exists;
- a target that is unmounted, restarting, or otherwise not ready;
- a dangling-delete grace wait;
- a mount change and the handoff it causes, including the handoff preparation
  and marker transfer; a successor inherits its predecessor's attempt count
  unchanged;
- a generation or ownership conflict found while resolving the durable record.

Each of those keeps the durable error message for status reporting. Only the
handoff lineage bound (32 links) limits repeated interruptions.

### Retry an exhausted rebuild

After correcting the cause, use a signed `GET /rustfs/admin/v4/heal/replacement-recovery`. Check that `cluster.definitive` is true and identify the `unrecoverable` record for the replaced drive in `cluster.records`. Confirm the reason is retry exhaustion. Send a signed `POST /rustfs/admin/v3/heal/?retryReplacement=true` to the upgraded node mounting all of the listed `targetSlots`. Both calls require `admin:Heal`. Copy only the record's exact `setDiskId` and `generation` into the JSON body, as in the following example. Do not combine this selector with ordinary heal options.

```json
{"setDiskId":"pool_0_set_0","generation":"00000000-0000-4000-8000-000000000001"}
```

All drives in the set must be available and formatted. A retry requires a single surviving intent with no duplicate, unmigrated copy or completion proof. Leave recovery records in place if the check fails.

HTTP 202 means the retry was persisted. The next discovery pass can schedule one full rescan under the same generation, with its checkpoint rewound and ownership markers retained. Poll the GET endpoint for completion. A repeated request while the retry is pending, an ineligible generation or a target ownership mismatch returns HTTP 409. If the response is lost or the service reports an error, check status before requesting another retry. A new failure can exhaust that pass again. Automatic discovery and ordinary heal requests do not grant additional retries for this case.

## Retired generations and blocked entries

A generation that is `abandoned` with a committed handoff, or that was retired
by an approved legacy migration, has transferred its responsibility. It no
longer owns its set: a fresh generation for other target slots can be admitted
while the retired record is retained for diagnosis. Once its successor is
`verified`, `cleanup_pending`, or has published a completion proof, the retired
record is a retention candidate; GC never collects a predecessor whose
successor has not reached that point, and never collects an uncommitted one.
An `abandoned` record without a handoff keeps reserving its target slots until
every slot's `healing.bin` names another generation of the same set.

Recovery status reports a retired generation as `transferred` with the
successor's task ID in `successorTaskId`; an `abandoned` generation without a
committed transfer stays `unrecoverable`. A successor that has since been
collected does not make its predecessor look like unfinished work, because the
predecessor still names the generation its responsibility moved to.

During a rolling upgrade, a node answers a caller below protocol version 2 with
`unrecoverable` in place of `transferred` and without `successorTaskId`, which
an older decoder rejects. That answer has lost the transfer, so it is marked
`definitive: false` and the older coordinator does not certify the generation
as unrecoverable. An upgraded coordinator cannot tell whether a version 1
peer's `unrecoverable` record is a transferred generation, so while only such
peers report one, the cluster status keeps the record but sets
`definitive: false` with reason `peer_replacement_recovery_status_legacy`. A
`transferred` record from an upgraded peer with the same task, generation, set,
target slots and verification resolves every such copy, whatever order peers
answer in. A real peer conflict takes precedence over the legacy reason and is
still reported as `peer_replacement_recovery_status_conflict`; topology,
availability and non-definitive reasons keep their earlier precedence. An older
coordinator still classifies its own local records with its own rules, so query
replacement status through an upgraded node until the rollout completes.

Discovery blocks one generation at a time, never a whole set. A record whose
durable copies diverge at the same revision, that cannot be loaded, that binds
to a different set than the disk it was found on, or that cannot be resolved is
recorded as blocked with its reason and the time it was first observed. Every
discovery pass re-reads the record; a block clears as soon as the record merges
and resolves cleanly, and is refreshed otherwise. Sibling generations of the
same set and all other sets keep recovering. Fresh admission for a set is
deferred only while a blocked generation of that set still reserves its
targets. The heal manager exposes the current blocked entries, with reasons,
to the admin status surface.

## Blocked checkpoints

`<task>_ahm_checkpoint.blocked` isolates a checkpoint snapshot that the reader
could not verify. The marker is a small JSON record with the reason, the time
it was written, and the earliest time of the next revalidation; older binaries
wrote the literal `blocked` and treat any content as blocked. The current
reader revalidates a blocked snapshot at most once per hour, at the moment a
resume selector or executor consults the marker. If the snapshot verifies with
the current reader (for example, a field order the previous reader could not
digest), the marker is removed and `unblocked_by_revalidation` is logged.
Tampered or genuinely corrupt snapshots stay blocked and the marker's next
revalidation time is advanced. A marker whose snapshot has been removed is
cleared on the next revalidation. Downgrading to an older binary keeps every
marker in place and never clears one.

## Root heal records

Administrator root heal records are inventoried one record at a time. A record
with two durable owners, an unreadable quarantine marker, or a quarantine
marker whose source changed is reported as conflicting with its reason; the
remaining accepted responsibilities are still replayed. A conflicting task ID
is refused for new admission, and its status query reports `failed` with the
same reason until an operator repairs the record.

The authenticated `GET /rustfs/admin/v4/heal/replacement-recovery` response
includes `localDiagnostics` with `scope: "local_disks"`, `rootBlocked`, and
`checkpointBlocked`. Root entries identify conflicting or quarantined task IDs
and their reasons. Checkpoint entries include the task ID, available disk UUID,
reason, and any recorded block/revalidation times. Legacy or unreadable marker
contents have an explicit unknown reason; invalid task filenames are reported
without opening their paths. An inventory failure sets `definitive: false` and
an explicit reason. These lists describe only the receiving node and do not
change the cluster's replacement proof. Querying them never admits root work,
writes quarantine markers, or revalidates, resets or removes checkpoints.

Each checkpoint entry's `validation` summarizes a bounded read of the original
snapshot and, when applicable, its legacy digest sidecar. It reports the schema,
validation stage, signature presence and validity, task identity match, and
whether the existing reader would rewind legacy progress. Unchecked values are
`null`, including when evidence is unreadable, exceeds the read limit, or the
inspection budget is exhausted. Malformed data, digest mismatch, future schema,
and identity conflict have distinct stages. The response never includes the
checkpoint payload, object keys, bucket inventory, or signature bytes.

`readerAccepted: true` only means the snapshot passes the reader's checks.
An isolated snapshot remains `candidate_execution_unauthorized`, with
`ownerFence: "unknown"` and `executionAuthorized: false`. This endpoint cannot
verify the current executor's owner, topology, or commit fence. Recovery still
requires a separate matching task/scope/owner/topology CAS and proof that the old
executor has stopped. Do not remove markers or restart an old executor based on
this diagnostic. The read leaves checkpoint, sidecar, and marker bytes unchanged;
it neither upgrades the persisted schema nor establishes old-binary execution
compatibility. Real old-binary and rolling-upgrade validation remain separate
acceptance requirements.

## Ambiguous legacy delete residue

Delete recovery that finds a legacy residue it cannot classify no longer
reports request-rate pressure. The heal returns a dedicated storage error that
is not a recoverable scheduler error; the object remains readable and the residue is
retained for operator inspection.

Repeated occurrences of that typed error share a node-local log gate across
storage, task and scheduler layers, keyed by bucket, object, version and
pool/set scope. The first occurrence is logged as an error; repeats during the
next 15 minutes are debug events, including when a producer creates a new task
ID. Every attempt still fails and keeps its outcome counters and durable
responsibility. Existing disposition backoff and retry pacing are unchanged.
The gate keeps at most 4096 identities and resets on process restart. At
capacity it preserves existing suppression windows and demotes further new
identities, with one aggregate capacity warning per 15 minutes; those failures
remain visible in task status and counters.

## Recover selected historical delete markers

Use `POST /rustfs/admin/v3/heal/{bucket}/{object}?historicalMarkerRecovery=true` with the heal administrative permission. The bucket and object in the JSON body must match the URI exactly. The JSON body identifies the exact `bucket`, `object`, `pool`, `set`, bucket `incarnation`, and one to sixteen distinct `transactionIds`. These UUIDs identify delete transactions, independently of S3 version IDs.

Set `dryRun` to `true` for preflight. The response reports each selected UUID as ready, finished, or blocked with a reason. It includes a `fingerprint` only when every selected UUID has sufficient evidence. Apply the same selection with `dryRun: false` and that value in `expectedFingerprint`. Changed evidence requires a new dry run. When the historical marker approval file is configured, each selected transaction that needs a write also requires its exact incarnation and UUID entry.

Recovery checks every disk and reads sibling journals to account for purge evidence. An unselected sibling in the prepared or quorum-committed state on any disk blocks recovery until ordinary delete recovery settles it. Only selected transactions can be finished. The merge preserves the current version and every other generation, and retains commit receipts until ordinary recovery can safely reclaim them. A disk or transport failure during apply can leave partial progress. Run another dry-run to check the current evidence and resume the same selection.

## Schema 5/6 maintenance migration

A legacy binary does not take the new execution lock. Ordinary startup therefore
refuses automatic takeover of schema 5/6 replacement intents. Plan a maintenance
window and stop **all old RustFS processes and every other writer that can access
the target disks or survivor anchor**. Stop restart supervisors as well. Verify
that condition operationally before creating an approval; the preparation script
does not prove remote process termination.

1. Preserve a filesystem snapshot or backup of the survivor metadata and target
   `healing.bin` files. Identify every orphan generation for the affected set and
   exact target slots. Do not combine generations from different sets or targets.
2. Generate a fresh successor UUID. Run the preparation command without
   `--write` to inspect its proposed JSON. Use the endpoint strings from the
   intents, including their configured URL/path spelling.
3. With writers still stopped, repeat the same command with
   `--write --stopped-all-writers`. The script publishes a digest-bound approval
   under the survivor's `.rustfs.sys/buckets/ahm-replacement/` directory and
   leaves all original intents and markers untouched.
4. Start the new binary with the existing storage configuration. Startup acquires
   target leases, verifies the approved bytes and marker owners, archives each
   source verbatim, publishes the reserved successor, and retires the source
   intents. It consumes the approval into a permanent receipt. No historical
   predecessor edge is inferred between formerly unrelated orphan generations.
5. Observe the successor through recovery status and verify physical shards and
   metadata on every target. Successful GETs alone do not demonstrate repaired
   redundancy. Preserve evidence for historical versions, explicit null
   versions, delete markers, and writes acknowledged during the outage.

Example (replace every placeholder with the recorded values):

```bash
python3 scripts/prepare_replacement_migration.py \
  --anchor /mnt/survivor \
  --source SOURCE_A_UUID --source SOURCE_B_UUID \
  --target 'CONFIGURED_ENDPOINT=/mnt/replacement' \
  --successor FRESH_SUCCESSOR_UUID
```

The runtime accepts only isolated schema 5/6 intent files. Flat legacy records,
different target scopes, unsupported schemas, altered source digests, and an
unlisted marker owner require investigation before an approval can be consumed.
A failed import is replayed on the next startup using the same approval and
successor UUID. If buckets change after successor publication but before import
completion, the unstarted successor extends its bucket plan while holding the target leases.
A successor that has already started retains its recorded scan plan.

Keep the new binary for an unfinished schema 7 recovery. An older binary rejects
that schema and cannot safely continue its ownership protocol. Finish and verify
recovery before any downgrade; never edit the schema number to force acceptance.
The same holds for a drive replacement pass in flight: this release runs the
identity-bound bucket pass as replacement execution protocol 2 (recording the
pass order in `replacement_bucket_pass_order`), and a previous release refuses
such an intent with `replacement recovery conflict: replacement execution
protocol or predecessor is invalid`. Finish drive replacements before a
downgrade.

## Acceptance after a VM restart

Use an isolated fault-test deployment. Interrupt recovery during a page, restart
the VM so mount identity changes, and confirm that the recorded handoff completes
without another orphan generation. Repeat with a genuinely new disk and with a
second restart during marker transfer. Check target-local historical data, null
versions, delete markers, checksums, and erasure-set redundancy. Record the final
proof and marker removal for the successor. Production VM power-loss and physical
redundancy validation remain deployment acceptance requirements.
