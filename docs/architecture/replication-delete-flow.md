# Delete propagation under bucket and site replication

**Use this when:** changing how a delete is decided, journaled, sent to a replication target, accepted as a replica, retried, or healed, or diagnosing a delete that did not reach every site.

**Source of truth:** [delete handler](../../rustfs/src/app/object/delete.rs), [delete decision](../../crates/ecstore/src/bucket/replication/replication_object_config.rs), [delete retry journal](../../crates/ecstore/src/bucket/replication/replication_delete_retry.rs), [replication pool and replay loop](../../crates/ecstore/src/bucket/replication/replication_pool.rs), [delete worker](../../crates/ecstore/src/bucket/replication/replication_resyncer.rs), [delete work item](../../crates/replication/src/delete.rs), and [site replication rule builder](../../crates/site-replication/src/hooks.rs).

[中文版](replication-delete-flow.zh-CN.md)

## Site replication is bucket replication

Site replication has no data channel of its own. For every bucket it derives one bucket replication rule per peer site (`build_site_replication_rule`, `build_site_replication_config`). The rule id starts with `SITE_REPLICATION_RULE_ID_PREFIX` followed by the peer's deployment id, and the target ARN carries the same deployment id. Delete marker replication, delete replication, existing object replication, and replica modifications are all enabled.

The topology is a full mesh: every site has a rule for every other site. The site that accepts a client delete delivers it to each peer itself. A peer that receives the delete does not forward it along site replication rules.

Everything below therefore applies to an operator-written bucket replication rule as well. The differences are called out where they exist.

## Two delete shapes

| | Delete without a version id | Delete with a version id |
|---|---|---|
| Effect on the source | creates a delete marker | removes that version |
| Per-target state on the source | replication status (`targets`) | purge status (`purge_targets`) |
| Request sent to the target | no `versionId` query; the source version travels in internal headers | carries the `versionId` query |
| Effect on the target | a delete marker with the source's version id | that version is removed |
| Source after completion | the marker stays, status becomes `COMPLETED` | the version is physically removed only after every target completed |

Until every target has completed a version delete, the source keeps that version in `xl.meta` in a purge-pending state that clients cannot see.

### Folder keys

A folder key, whose name ends in `/`, has only the null version. A delete without a version id removes it like a version delete, and a write replaces it. It can therefore be written again while its deletion is still on its way, and the version id does not tell the two folders apart. Every request carries the modification time of the version it is about, and the receiving store compares it with the one in place under the write lock of the key (`stored_null_version_age`):

- A purge leaves a newer folder alone (`purges_replaced_null_version`) and is answered as done. The writeback of the site's own purge does the same, for the null version of any key.
- A newer folder from another site replaces one whose purge is pending here (`replica_of_purged_version`). An older one changes nothing (`replica_of_replaced_folder`), and the sender is told that it was delivered.
- A local write gets a later time than the null version it replaces, even if that one comes from a site whose clock runs ahead. A folder extracted from an archive does not take the time of the archive.

A target that does not compare the times, such as MinIO, would still lose the new folder to a late purge. The worker therefore sends no purge to a target that gets the newer folder from this site (`targets_of_newer_null_version`), because that one replaces the deleted one there. If a target fails while a new folder takes the place of the deleted one here, nothing on the source records the failure any more, so the purge goes to `mrf.bin` for that target (`replaced_version_purge_entry`).

A folder counts as delivered only once it was sent. The HEAD before an upload gives the time in whole seconds, so a folder that is made again within the same second looks like the deleted one (`target_may_hold_the_deleted_folder`).

The null version of any other versioned key dates from before versioning and is not written again. A newer one on the receiving site is an independent copy, and a purge removes it. A key that is not versioned, because of an excluded prefix or because versioning is suspended, is written to its null version every time, so a purge leaves a newer one alone there, like a newer folder.

## Main path

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Site A (accepts the delete)
    participant J as Delete retry journal on A
    participant B as Site B
    participant S as Site C
    C->>A: DELETE object
    A->>A: authorize, snapshot bucket configuration
    A->>A: decide per target and commit locally as PENDING, under the object lock
    A->>J: admit a durable record
    A-->>C: 204
    J->>A: wake the replay loop
    par one request per peer
        A->>B: DELETE with replica headers
        B->>B: commit with the same version id as REPLICA, no forwarding
        B-->>A: 204
    and
        A->>S: DELETE with replica headers
        S->>S: commit with the same version id as REPLICA, no forwarding
        S-->>A: 204
    end
    A->>A: write back COMPLETED
    A->>J: remove the record
```

### 1. Authorize and snapshot the bucket configuration

`execute_delete_object_owned` treats a request carrying `x-amz-bucket-replication-status: REPLICA` as a replica delete and requires `s3:ReplicateDelete` for it. It loads versioning and replication configuration once (`load_delete_config_snapshot`) and uses that snapshot for both the decision and the commit, so a configuration change in between cannot split them.

### 2. Decide and commit locally

The decision is made in the storage layer while the object lock is held (`check_replicate_delete_with_config`, applied with `set_delete_replication_state`). It evaluates the rules against the object and yields, for each target, whether the delete replicates. Nothing replicates when the request is itself a replication request, the bucket is unversioned, or the bucket has no replication configuration.

The per-target state is written with the delete at write quorum as `PENDING`. Only the per-target statuses are persisted. The decision string is not written to `xl.meta`, so nothing downstream may assume it can be read back later.

### 3. Admit the delete to the retry journal

A live client delete is first admitted to the delete retry journal (`admit`). The record lives under `RETRY_PREFIX` in the system bucket. Its path includes the bucket incarnation, the version, and a timestamp. It stores a fingerprint of each pending target so a later replay can tell that the target behind an ARN was replaced.

After the record is persisted the replay loop is woken and the client is answered. Replication is asynchronous: when the client receives its response the peers have not applied the delete yet.

`admit` declines, and the delete goes to the in-memory worker queue instead, when any of these hold:

- the delete removes a replicated delete marker by its version (`journaled_version` explains why a replay could not rebuild it);
- it is a forced prefix delete, or the delete carries no marker modification time or bucket incarnation;
- a pending target cannot be bound to a stored target that is still configured;
- the rule replicates marker creation but not marker purge;
- the target allocates its own version id for a delete marker.

If the journal itself is unavailable, a live delete falls back to the in-memory worker. The source metadata is already committed as `PENDING`, so the scanner can still find it.

Batch deletes (`DeleteObjects`) take the same path per key through `schedule_replication_deletes`, with bounded admission concurrency.

### 4. The replay loop delivers the delete

`replay_mrf_journal` runs one pass at a time for the whole cluster, guarded by a recovery leader lock. A pass replays the legacy `mrf.bin` entries and pages through the delete retry journal with bounded concurrency (`REPLAY_PAGE_SIZE`, `REPLAY_CONCURRENCY`).

For each record, `replay_one` takes, in this order: the replication lock, the bucket incarnation fence, the bucket metadata transaction guard, and the object read lock. It then reads the source version history to confirm that the delete is still current and rebuilds the delete from the source rather than from the record alone.

The object read lock covers only that read, and it is free while a target is contacted. The receiving site needs the write lock of the same key, so two sites that deleted different versions of one key would otherwise each wait for the lock the other one holds, and clients of both would get `503`. The other three stay held until the results are in. Without the object lock three things can happen meanwhile:

- The state of the version is written again, for example by a second request to delete it. `delete_state_changed` compares it before the writeback, and a changed one is left for the next pass.
- Another site removes a delete marker here while it is on its way to a target. The record stays, and the next replay finds the marker gone and removes it from the targets of the record (`take_back_marker`). A target keeps the marker if the bucket does not replicate the removal. If no older version is left here either, removing the marker alone could show a version on the target that is deleted here. Only site peers lose the marker then, and only after the forced deletes of the key that this site owes them. A site peer is asked at its current address, as its ARN names the site. If this node has no client for the current definition of a target, the record stays until it does. If it is not known whether another target keeps the version ids, and the target gives no clear answer (`keeps_source_version_ids`), the record stays until it does or its rule is removed.
- Another site purges the same version here, see [the receiving site](#5-the-receiving-site-commits-the-replica).

One kind of delete takes the object lock again, reads the history once more and keeps the lock while it is sent (`purge_matches_content`): a version purge for a target of which nothing says under which id it keeps the version. The source did not record an id, and the target neither is known to keep the ids of the source nor proves it by holding this or an older version under its id. The replica is then found by its content, and a version with the same content must not appear meanwhile. The lock lasts for the whole delivery. In a bucket that replicates to such a target as well as to other sites, two sites can therefore still wait for each other until the lock wait times out.

`replicate_delete_attempt_inner` sends one request per target concurrently. Before sending:

- a target the heartbeat marked offline is recorded as `FAILED` without a network call (`target_is_offline`);
- a target whose recorded status is already `COMPLETED` is skipped;
- for a delete marker, the worker first issues a version-addressed `HEAD` on the target. A marker with that version already there counts as completed, a regular object there fails closed, and an ambiguous answer is `FAILED`. A target that assigns its own version ids is asked for the id it assigned when the marker was sent there before (`assigned_marker_version`); without a recorded id there is nothing to ask for.

`build_remove_object_headers` sets the headers that make the request a replica delete: the replication request flag, the `REPLICA` status, the source version id, the source modification time, and whether a delete marker is being created. `resolve_delete_api_version_id` drops the `versionId` query for marker creation.

### 5. The receiving site commits the replica

`del_opts_with_versioning` takes the source version id and modification time from the internal headers. The receiver writes the delete marker with the same version id and records its own status as `REPLICA`.

Redelivery is idempotent (`redelivers_replica_delete_marker_create`): sending the same marker creation again does not remove and recreate it.

The receiver does not forward along site replication rules. `replica_delete_fanout_state_from_config` skips every rule that names a current site peer, because the originating site already delivers to all peers and forwarding would echo the delete back. An operator-written rule with replica modifications enabled still forwards, which is what makes a chained A → B → C layout work.

A version that was deleted here as well and is still owed to a target is not removed for the other site (`replica_purge_of_purged_version`). The request is answered as done, and the version leaves once this site's own deliveries are confirmed. Otherwise two sites that delete one version while a third is away would each remove the other's only record of what the third is owed.

A replicated version delete is still subject to object lock on the receiver. Governance retention is bypassed only when the replication credential holds `s3:BypassGovernanceRetention` (`delete_may_bypass_governance`); see [replication target permissions](../operations/replication-target-permissions.md).

### 6. Write back and retire

The worker merges the per-target results and writes them back to the source with a delete that only updates replication state.

- Every target completed: the status becomes `COMPLETED`, `ObjectReplicationComplete` is emitted, and the journal record is removed. For a version delete this is the step that physically removes the source version.
- Any target failed: the status becomes `FAILED`, `ObjectReplicationFailed` is emitted, and the journal record is kept.
- A version purge from the journal removed the version from one target, and another one held none: a copy may still be on its way there. That target stays `PENDING`, no event is emitted, and the next pass asks it again (`confirm_purge_again`). The in-memory worker has no record to come back to, so it waits a second and asks again itself.

An attempt on a delete marker may cover only some of its targets, so it starts from the per-target statuses the source holds (`current_marker_state`), read under the replication lock before any target is contacted. A target already `COMPLETED` there is not sent the marker again, except by a resync, and the results are merged into the same statuses. A journal replay reads them under its fence. The copy a work item carries is not enough: a scanner snapshot may be outdated, and an entry from `mrf.bin` carries none. The targets are chosen under the lock too: one that is not owed is sent nothing and is left out of the result, whether its rule went before or during the wait. While the configuration cannot be read, a target the marker records is served, and one it does not record is sent nothing and keeps the delete for a later attempt. If no target is left, the attempt only drops the statuses of given-up targets. If the marker was removed or replaced while the attempt waited for the lock, it is neither sent nor written back; for a removed marker, copies already on the targets are purged. If the lock is lost before the writeback, or while storage waits to commit it (the writeback carries the lock to the commit, `delete_state_options`), the result is not written and the delete is kept for a later attempt.

## Failure handling

```mermaid
flowchart TD
    D[Delete committed on the source as PENDING] --> Q{Admitted to the retry journal?}
    Q -- yes --> R[Replay pass]
    Q -- no --> W[In-memory worker]
    R --> T{Every pending target completed?}
    W --> T
    T -- yes --> OK[COMPLETED, record removed]
    T -- "no: offline, refused, object lock" --> K[FAILED written back]
    K -- journaled --> R
    K -- not journaled --> H
    R -- "target no longer configured" --> X[Record retires]
    X --> H[Scanner heal re-decides each cycle]
    W -- "source not readable" --> M[Fast retries, then mrf.bin]
    M --> W
    H --> W
```

### Target unreachable or refusing

The target heartbeat (`heartbeat` in the bucket target system) probes on the interval set by `RUSTFS_REPL_HEALTH_CHECK_INTERVAL_MS` and more often while any target is offline. A target coming back online wakes the replay loop.

A record that was not retired is replayed again. The loop is woken by new records after `MRF_WAKE_REPLAY_DEBOUNCE`, backs off up to `MRF_RETAINED_RETRY_MAX_INTERVAL` while records remain, and falls back to `MRF_REPLAY_INTERVAL` when idle.

While a record exists, the scanner sees the `FAILED` status but does not queue a second attempt for the targets the record holds: `queue_replica_delete_task` asks the journal for them (`held_targets`) and wakes the replay loop. A version delete is left to the journal as a whole. A delete marker heal keeps the targets of its decision that the record does not hold and that have not completed (`heal_targets_outside_journal`), and is skipped when none is left. That is how a target added after the delete receives the marker while the journal is still retrying an earlier target. A version delete refused by object lock has its own backoff so it is not resent every scanner cycle.

### Source temporarily unavailable

This applies to deletes on the in-memory worker queue. When the replication lock cannot be taken or the source state cannot be read, the worker does not touch the target (`process_replication_operation_with_retry`).

- A delete marker gets a few fast in-memory retries (`SOURCE_DEFERRED_FAST_RETRY_MAX`, `spawn_fast_delete_retry`) and is then written to `mrf.bin`.
- A version delete is written to `mrf.bin` at once, so a crash cannot lose it.
- A full worker queue also falls back to `mrf.bin`. The same replay loop re-queues those entries.

A journaled delete in the same situation simply keeps its record for the next pass.

### Target removed or replaced

One rule decides whether the source still owes a target anything (`owed_target_arns`). A target is owed while an enabled rule replicates to it, or while a disabled rule names it and the target is still defined. A disabled rule is a pause: deletes already admitted for its target are still delivered, and re-enabling the rule resumes the rest. Any other target has been given up by the operator, whether or not its definition was kept.

| The target's rule | The target | Owed | Stored status of an object version or a delete marker | Pending version delete |
|---|---|---|---|---|
| enabled | defined | yes | kept | delivered |
| disabled | defined | yes | kept | delivered |
| disabled | deleted | no | dropped | abandoned |
| removed | defined or deleted | no | dropped | abandoned |

The rule covers the per-target status of an object version as well as of a delete, and it is applied in three places:

- The status writeback of a replication attempt drops the stored status of a target that is no longer owed, and records no result for it.
- A journal replay skips a recorded target that is no longer owed and retires the record when none is left. This holds for the delete retry journal and for object entries in `mrf.bin` (`mrf_entry_for_owed_targets`), and for delete-marker entries there, including one that still has to remove a marker from a target. Without it a target that is unreachable but still defined would have its failure written back on every replay. An object entry may also carry a result that a synchronous target of the same write could not store yet. That result follows its own target, whatever happens to the targets the entry replays to.
- The delete worker abandons a version delete pending on such a target.

Dropping a target does not start a new replication generation. A result that another attempt, an in-memory retry or a journal entry decided before the drop is still recorded for the targets that are owed (`ObjectInfo::is_replication_generation`), and it does not put a dropped target back unless that target is owed again by then. The statuses are merged target by target when the result is stored (`merge_replication_target_statuses`), and no target decides over another. A target that is known not to be owed neither gets a result nor keeps its status, unless no other status is left. The status of a target that the result leaves out is otherwise kept, so a rule that was restored in between, or a configuration that cannot be read, keeps it. One rule decides, target by target, whether a result is superseded (`replication_result_superseded`): it is when the version records, for that target, a status that is neither the one it recorded when the attempt started nor the result's (a result without a status for the target expects it unchanged), or, for a stamp the result writes (the resync stamp, the target's version id or an expired-retention rejection), a value that is neither the expected one nor the result's. A status that is gone is not newer; the target was given up. A superseded result writes none of its stamps for the target, whether or not it has a status for it and whether or not the target is still owed, since a stale rejection or resync stamp would hold back work once its rule is restored. The version keeps its status; where it records none because only a stamp was newer, the status is decided like any other, since a stamp alone settles nothing. Otherwise every stamp is written, whatever becomes of the status. The commit and the filter of a carried result apply this rule, and a journaled writeback is replayed through the same commit. A change of the version itself supersedes the whole result.

Every result of an attempt ends up on the version, or is superseded there, or belongs to a target that is known not to be owed. A result for which none of this holds, because the configuration could not be read, stays in the `mrf.bin` entry that repeats the work (`AttemptResults`). That includes a completed one: without its status and the version id the target assigned, a restored rule would find the target unreplicated. A synchronous attempt and a manual resync have no entry behind them. When such an attempt cannot tell what the version records, for example because its writeback failed or the source could not be read after a rejection, it journals its work: the state it was queued with is no evidence of what the version records.

A stored status therefore disappears with the first writeback after the configuration change, not at the moment of the change. It is never dropped while the configuration or the target definitions cannot be read, and never when that would leave the version with no status at all. Until it is dropped, a `FAILED` left by the given-up target keeps the version's status at `FAILED` and the scanner requeues the version on every cycle. A version that no current rule replicates gets no attempt and keeps the status.

When a rule names a given-up target again, the dropped statuses are not restored, except by work for the version that was still queued or journaled when the rule came back. Such a version has no status for that target, like a version written while the rule was absent: existing-object replication treats it as an existing object, and a rule without existing-object replication needs a resync.

During replay, a target that is no longer owed is handled by shape. For a delete marker the target is skipped, and the record retires when no target is left. If the rule comes back while the record still waits for another target, the marker no longer has a status for the restored one. The heal leaves every target of the record to the journal, so the replay treats it as pending and delivers the marker. For a version delete the target is settled as abandoned so the source version can be released.

When the ARN is the same but the fingerprint changed, the stored definition tells whether it is still the recorded target (`recorded_target_as_defined`). A site peer that moved to another address is, because its ARN names the deployment and the bucket: the replay sends to the new address. So is an endpoint that only spells the default port of its scheme differently. Any other endpoint is not: the record is kept and a warning is logged, as the replay never sends a delete to an endpoint the record was not admitted for. That holds for a target that has confirmed a version delete as well: once its ARN points at another endpoint, it is not asked again (`unchanged_targets`) and stays `COMPLETED`. If the definition is still the recorded target but this node has a client for an earlier address, nothing is sent through that client and the record waits for the next replay.

After a record retires, a source version still marked `PENDING` or `FAILED` belongs to the scanner.

### Scanner heal

`heal_replication` in the scanner calls `queue_replication_heal_internal` for every version whose replication is unfinished. For a delete, the heal decision is computed from the current state, not read back (`heal_delete_decision`):

- A delete marker goes to the targets the current configuration replicates this delete to.
- A version delete goes to the purge targets still recorded as `PENDING` or `FAILED`, and to no other target.

The recorded purge targets are the complete list of targets a version delete was admitted for. A target configured later never held that version. Sending the purge there is not harmless: a target that assigns its own version ids looks an unknown version up by content and could remove an unrelated version with the same content, and an unreachable target would pin the hidden version on the source. Only a version delete with no recorded purge target falls back to the current configuration.

The work item carries that decision in `heal_target_arns` (`heal_deleted_object_replication_info`), and the worker drives exactly those targets. This is what lets a delete marker whose recorded state names only a removed target reach the target that replaced it. A version delete owed to a removed target is named too, and the worker settles it as abandoned, the same way the journal replay does.

`admitted_target_arns` resolves the targets of a delete work item in a fixed order. Each producer owns one source:

1. a single named target (resync);
2. the heal decision (scanner heal);
3. the targets captured by a forced prefix delete;
4. the keys of the persisted per-target status maps (every other producer).

A producer that needs a target outside the persisted status keys must name it explicitly. Falling through to the fourth source silently limits the worker to targets that already have a recorded status.

### Resync

A resync walks every version for one target and re-drives it for that target, including delete markers and pending version deletes (`resync_existing_delete_replication_info`). It names its own target and does not depend on the recorded state. It is the operator's last resort when a delete did not converge.

## Known limits

- The client is answered before replication. A delete acknowledged on one site is not yet visible on the others.
- When a source delete marker is removed shortly after it was created, a detached task (`watch_and_purge_source_delete_marker`) removes the marker already delivered to the targets. Its intent is not durable across a process exit.
- A site knows only the forced deletes that it accepted itself. If another site force-deletes a key while a marker for it is under way, and cannot reach the target yet, the marker can be taken back there before the versions below it are removed.
- A new folder ends the pending purge of the old one of that name. A target that the new one does not reach, because no rule of the bucket sends it there, keeps the old folder if its purge had failed before the new one was written.
- Folders are told apart by their time. One that was copied to a target independently of replication, at a later time, survives the deletion on the source. If the clock of the site that wrote a folder runs ahead, and another site has already removed that folder and writes it again before its own clock reaches that time, a repeated purge removes the new one.
- A receiving site of an older release, and a MinIO target that another site writes to, removes whatever folder it holds.
- Replay is a single pass at a time for the whole cluster. The catch-up rate of a large delete backlog is bounded by it.
- A delete marker whose only recorded target is gone, in a bucket where no rule replicates that delete any more, keeps its `FAILED` status. A delete marker written back with no replication status is removed from the source, so the stale status is kept instead.
- The replay of a prefix force delete from `mrf.bin` drives the targets recorded in the entry without consulting the owed-target rule.
- A site that has applied a version delete keeps no trace of it, so a peer that has not heard of the delete can still send the version there. The site that accepted the delete refuses such a replica as long as the purge is pending. Once the last target confirms, it sends the purge again to the targets that confirmed in an earlier attempt or held no such version (`purges_to_confirm_again`). In between the version is visible on those targets.
- Only a record of the delete retry journal says which endpoint a target was. The in-memory worker and an entry of `mrf.bin` know a target by its ARN. If that ARN is pointed at another endpoint while such a delete is unfinished, the requests go to the new endpoint, the repeated purge among them.
- The removal of a delete marker by its version leaves no trace on the site that accepted it either, so that site does not refuse the marker. The entry in `mrf.bin` for the targets that did not confirm the removal has the shape of a marker creation. If a site that was away returns and delivers the marker to the accepting site before the entry is replayed, the replay finds the marker here and on the target, takes the entry for a finished creation and retires it. The marker is then back on every site and has to be removed again.
- A target that assigns its own version ids rejects the id of the source. If the source recorded no assigned id for a delete marker, for example because the target was added later, the removal of that marker ends there with a warning (`gives_up_marker_without_known_version`). A marker that the target does hold stays there.
- Scanner heal uses the current configuration. A `PENDING` or `FAILED` delete marker therefore also reaches a target that was added after the delete. A delete marker that is already `COMPLETED` on its recorded targets is not healed, so reaching a later target takes a resync.
