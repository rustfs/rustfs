# Tier / ILM Transition Debugging Guide

**Use this when:** a tiered (transitioned) object returns `NoSuchVersion` or fails to restore, a transition run looks stuck, or you need to inspect `xl.meta` and trace the versionId sent to the remote tier.

**Source of truth:** `crates/ecstore/src/bucket/lifecycle/bucket_lifecycle_ops.rs` (transition/expiry actions, fenced free-version cleanup, and durable-job recovery), `crates/ecstore/src/bucket/lifecycle/manual_transition_job.rs` (job/task/result records), `rustfs/src/admin/handlers/ilm_transition.rs` (manual run/status/cancel and transition-transaction reconcile routes), `crates/utils/src/http/metadata_compat.rs` (dual-key helpers), `crates/filemeta/src/filemeta/version.rs` (`SUFFIX_TRANSITIONED_VERSION_ID` read pattern), `crates/filemeta/examples/dump_fileinfo.rs`.

## Code map

| Concern | Location |
|---------|----------|
| ILM actions (`transition_object`, `expire_transitioned_object`, `get_transitioned_object_reader`, `gen_transition_objname`) | `crates/ecstore/src/bucket/lifecycle/bucket_lifecycle_ops.rs` |
| Erasure-set transition/restore entry points | `crates/ecstore/src/set_disk/` and `crates/ecstore/src/store/` |
| `WarmBackend` trait (put/get/remove/in_use) | `crates/ecstore/src/services/tier/warm_backend.rs` |
| Per-provider tier backends (S3, MinIO, GCS, Azure, ...) | `crates/ecstore/src/services/tier/warm_backend_*.rs` |
| Remote-tier sweep (`delete_object_from_remote_tier`) | `crates/ecstore/src/bucket/lifecycle/tier_sweeper.rs` |
| Persisted free-version scan and re-enqueue after local-first expiry | `crates/ecstore/src/bucket/lifecycle/tier_free_version_recovery.rs` |
| Fenced free-version remote delete, local-marker cleanup, and rescan | `crates/ecstore/src/bucket/lifecycle/bucket_lifecycle_ops.rs` (`cleanup_free_version_exact`) |
| Durable manual transition job/task/result records | `crates/ecstore/src/bucket/lifecycle/manual_transition_job.rs` |
| Dormant tier validation probe intent format and read-only core inspection | `crates/ecstore/src/services/tier/tier_probe_intent.rs` |
| Manual run/status/cancel and transition-transaction reconcile admin routes | `rustfs/src/admin/handlers/ilm_transition.rs` |
| `ObjectInfo` / `TransitionedObject` types | `crates/ecstore/src/object_api/types.rs` |
| `FileMeta` / `FileInfo` / version metadata | `crates/filemeta/src/` |
| Dual-key internal metadata helpers (`insert_bytes` / `get_bytes`) | `crates/utils/src/http/metadata_compat.rs` |

## Lifecycle rule limits and evaluation

For native Azure configuration, protocol compatibility and the supported Stack Hub baseline, see [Azure Blob remote tiers](azure-blob-tiering.md).

Each lifecycle rule supports at most one `Transition` and one `NoncurrentVersionTransition`. A version can make one initial transition; chaining additional tiers after it reaches `complete` is not supported. Splitting stages across overlapping rules does not enable a transition chain. `PutBucketLifecycleConfiguration` rejects multiple entries in either transition array with `InvalidArgument`, including in disabled rules. Existing stored multi-entry arrays are not executed; replace each with a single intended destination. Independent expiration actions in the rule remain eligible.

`Expiration.Days` and `Expiration.Date` are mutually exclusive. A request containing both is rejected instead of silently selecting the date. When expiration and transition are both eligible, expiration takes precedence; a failed earlier transition does not keep an expired object indefinitely. Deadlines select the earliest action within the same action class.

Noncurrent expiration and transition have independent `NewerNoncurrentVersions` limits. A transition with a positive limit waits for a complete version-group evaluation to establish that enough newer noncurrent versions remain. Single-object evaluation, including the current manual transition and immediate-enqueue paths, conservatively defers these counted transitions to the lifecycle scanner. An unmet expiration retention limit does not suppress a separately eligible transition.

An expired restored local copy can be cleaned up under Object Lock because the retained logical version and remote data remain intact. Cleanup requires a completed transition and still waits for pending or failed replication. The storage layer revalidates the source identity and restore metadata before removing the local copy; restore headers alone do not authorize cleanup.

## Free-version recovery controls

S3, MinIO, and RustFS tiers can use private IP endpoints. After upgrading from a build that rejected those endpoints, keep the existing tier configuration and verify reads before checking whether pending cleanup records drain. A missing durable backend identity or an unknown remote version remains a separate cleanup blocker: beta.7 transitioned objects can lack these fields, and expiry on 1.0.1 only copies fields already present. Endpoint recovery does not backfill them. The legacy transitioned-object reconcile endpoint does not accept free-version records; retain the original metadata and backend/version evidence for a dedicated recovery procedure.

Forced tier removal skips constructing the remote driver and probing the remote bucket, but still requires idle operations and a complete persisted-reference proof. Live transitioned objects, free versions, delete journals, and transition transactions continue to block removal. Do not delete those records to make a tier removable.

The dedicated free-version recovery loop is enabled by default and is independent of the data scanner and heal switches. Setting `RUSTFS_SCANNER_ENABLED=false` does not stop this repair loop. Set `RUSTFS_TIER_FREE_VERSION_RECOVERY_ENABLED=false` before process startup to disable only the dedicated persisted-marker walk. That setting does not disable lifecycle workers or prevent another scanner path from discovering a free version, and it can leave remote cleanup markers pending for longer, so use it as a break-glass pressure control rather than a cleanup mechanism.

Before each recovery page, the leader checks its current tier configuration. If no remote tiers are configured, it skips bucket listing and object walks, clears its in-memory continuation markers, and uses the normal idle backoff to check again. The worker stays running when configuration has not yet loaded or becomes empty. Once a tier is visible in the leader's configuration, discovery resumes from the beginning at the next check; the idle interval is capped at ten minutes. A configuration change after a page starts does not cancel that page. This pause retains persisted free-version markers and does not change explicit recovery calls, other ILM recovery workers, or the fences on already queued cleanup tasks.

Enabled nodes compete for the independent `tier-free-version-recovery/leader.lock` namespace lock in the internal metadata bucket. The leader holds the renewable lock across pages, cooldowns, retries, and idle waits; followers only attempt ownership with a one-second acquisition budget and a random 15–30 second delay between attempts. This uses the existing pool 0 locker majority, so recovery pauses when that lock domain cannot form quorum even if another pool remains available. Recovery resumes when ownership can be acquired again. It does not depend on the main scanner's leader lock or enable switch.

Loss of the leader lease or process shutdown cancels discovery and waits for active walks to stop before the coordinator exits that leadership term. A successor starts a new sweep from the beginning because continuation markers remain process-local; frequent leadership changes can therefore delay discovery near the end of a large namespace. Already queued cleanup tasks retain their existing exact-version and object-lock checks and may finish after leadership changes. During a rolling upgrade, older nodes still perform independent walks until they are upgraded or recovery is disabled on them.

Recovery discoveries enter the leader's local lifecycle worker queues. Queue pressure preserves the failed object's retry position; spare workers on other nodes do not automatically take those tasks. Recovery notifications are also process-local: a failed enqueue or cleanup on a follower is rediscovered through the leader's periodic sweeps rather than immediately waking it. The ten-minute idle cap bounds the idle gap, not the total time to discover a marker, which also includes page cooldowns and traversal time. Persisted free-version markers remain the retry source of truth.

Normal transitioned deletes pass a post-commit receipt directly to the lifecycle queue. The namespace walk is the crash, queue-pressure, mixed-version, and historical-record fallback. It cannot safely skip a bucket merely because that bucket has no current lifecycle rule or the referenced tier was removed: an older `xl.meta` free-version can still be the only owner of a required remote DELETE.

One background recovery page completes at most 10,000 logical objects across at most 100 buckets and enqueues at most 1,000 recoverable free versions. The scanner can decode one additional object to detect truncation; a continuation marker preserves the first unscanned bucket or the last completely scanned object. Every truncated page and follow-up sweep waits at least 60 seconds after the previous page completes; failed pages back off from 60 seconds to 10 minutes, and complete idle sweeps exponentially back off to 10 minutes with jitter. Individual walks have no fixed total timeout, but inherit the drive walk stall timeout so a large healthy bucket can make progress without recreating the old timeout/restart loop.

If recovery cannot decode an individual object's versions or reconcile its copies across pools, it counts that object against the page budget and continues with the next key. The `free_version_recovery_unreadable_metadata` warning reports the number of unreadable objects on a completed page and one affected bucket and key. Preserve the object's `xl.meta` copies for inspection. A later sweep revisits the key, and tier removal still requires a complete reference check. A walk-level error, such as a read quorum failure, still fails the page and triggers a retry from its previous cursor.

The structured `lifecycle_worker_state` recovery event reports `duration_ms`, `scanned_entries`, `buckets_scanned`, queue counts, truncation, and continuation markers. Coordinator states include `free_version_recovery_leader_acquired`, `free_version_recovery_leader_lost`, and `free_version_recovery_leader_acquire_failed`; normal follower contention is quiet. `rustfs_internal_stage_duration_ms{stage="lifecycle_free_version_recovery"}` records successful page duration; `stage="lifecycle_free_version_recovery_failed"` records failures. When comparing cluster load, include lock acquisition/refresh RPCs and the leader's cleanup backlog as well as namespace traversal work.

## Tier-delete journal recovery scheduling

Tier-delete journal recovery remains enabled independently of the free-version discovery switch. Journal, transition-transaction, and recovery-disposition maintenance loops each hold an independent renewable namespace lease across scans and idle waits, at every cluster size. This keeps a single periodic owner per loop after hot expansion without depending on a drive-count threshold. Followers retry ownership with a one-second acquisition budget and a random 15–30 second delay; loss of the lease cancels the loop and waits for its cooperative cleanup before relinquishing the guard. The existing per-record mutation fences remain authoritative for work already admitted.

A complete, successful journal scan that finds both the dispatch-manifest and journal queues empty backs off with jitter, from 60 seconds to at most five minutes. Notifications on the owner wake its loop immediately and reset the idle delay. An Aborted-dispatch request on a follower instead submits an exact-name cleanup to the existing four-worker budget. If all four slots are occupied, at most one page of eight distinct pending names is retained locally; releasing a slot admits the next name without waiting for the owner's idle scan. Repeated names coalesce, shutdown discards pending local retries, and overflow remains durable for the owner's periodic scan. Other durable work is also discovered by that bounded periodic scan. Periodic recovery competes for ownership immediately at startup; manual job recovery remains a separate one-time operation with its wide-cluster startup stagger.

Recovery passes that observe retained entries, failed pages, continuation markers, or exhausted budgets keep the original 60-second retry cadence. Foreground dispatch still queues committed work directly; the idle wait before the next scan of unnotified new durable work can grow from 60 seconds to five minutes. In-flight recovery, listing and processing time are additional; this cap bounds idle delay rather than end-to-end cleanup latency. This scheduling does not change dispatch ownership, exact-version validation, or remote-delete authorization. An empty-queue backoff therefore reduces background listing traffic while preserving durable crash recovery; it is independent of diagnosing multipart session errors.

## Diagnosing a blocked tier deletion

Deleting every visible object in a versioned bucket does not prove that a tier is unused. Historical versions, lifecycle references, hidden free versions, and persisted deletion/transition records can still own remote data. Tier deletion remains synchronous and checks these references again under its existing mutation protocol. The legacy `XMinioAdminTierBackendInUse` response remains unchanged, including when `force=true` cannot bypass a durable owner.

The V5 tier deletion check requires `admin:ListTier` and returns a read-only, bounded observation. It never probes the remote backend or schedules cleanup. `reasons[].kind` is one of:

| Reason | Next action |
|--------|-------------|
| `LIFECYCLE_REFERENCE` | Remove or change lifecycle rules referencing the tier, including rules for noncurrent versions. |
| `LIVE_TRANSITIONED_VERSION` | Inspect and delete the intended historical versions and delete markers, observing retention requirements. |
| `CLEANUP_PENDING` | Retain the tier configuration while the existing free-version or deletion-journal recovery completes. |
| `TRANSITION_PENDING` | Inspect the retained transition transaction and its existing recovery procedure. |
| `PROOF_INCOMPLETE` | Restore local metadata/topology readability or retry the bounded check. This is not evidence that the tier is unused. |

The check stops after the first observed blocker and reports `scanStatus: "stopped_after_blocker"`, `proofComplete: false`. Other reasons may also exist. A complete scan is advisory: concurrent writes and remote backend state can still prevent the subsequent DELETE. Responses include `remote.state: "not_checked"` and contain no object inventory or credential material.

The V5 tier cleanup retry action requires `admin:SetTier` and performs a bounded pass through the existing free-version recovery reader and expiry queue. It runs on the receiving node, so it does not depend on reaching the background recovery leader. Concurrent retry passes for the same backend identity share a distributed lock. HTTP 202 reports queue acceptance or `status: "busy"`; neither result means the tier was deleted. Lock contention or unavailable lock quorum can both produce `busy`.

The pass has a 10-second work deadline, followed by at most five seconds to stop its active walk, and scans at most 100 buckets / 10,000 objects with up to 1,000 matching free versions enqueued. `enqueued` and `failed` count queue outcomes for the requested tier. `unreadableObjects` counts unreadable keys encountered anywhere in this pass, including keys whose tier could not be determined. `scanTruncated` indicates that the pass reached a scan or queue-candidate limit. Zero enqueues do not prove that there is no remaining cleanup. A full queue, cancellation, or remote cleanup failure leaves the durable owner available to existing recovery. Background recovery keeps its own cursor and continues independently; repeated manual passes start at the namespace beginning. Persisted deletion journals and transition transactions retain their existing recovery cadence and procedures.

After cleanup, rerun the check and explicitly retry tier deletion. A retry request never creates a persistent task to delete the tier configuration automatically.

## Monitoring or cancelling an active tier mutation

A non-force tier removal can spend more than 15 minutes checking current objects, historical versions and persisted work for references to the tier. Each unit of completed scan work renews the 15-minute idle deadline. A scan that makes no progress for the full interval stops and reports HTTP 504 with `TierProofStalled`. The original tier remains configured after a successful abort. A backend, disk or authorization error keeps its existing error semantics.

Use the management alias that submitted the request. Substitute the exact tier name and retain the mutation UUID.

| Operation | Command | Permission |
| --- | --- | --- |
| Read the active mutation | `rc ilm tier status "$TIER" local` | `admin:ListTier` |
| Read a specific mutation | `rc ilm tier status "$TIER" local --mutation-id "$MUTATION_ID"` | `admin:ListTier` |
| Request cancellation | `rc ilm tier cancel "$TIER" local --mutation-id "$MUTATION_ID"` | `admin:SetTier` |

Record the UUID from the initial mutation. Use the same ID for status and cancellation so that a replacement operation cannot be selected by mistake. Check the returned state and progress before retrying.

Cancellation is a request. Poll the same mutation until it reaches a terminal state and verify the tier configuration. A timeout or a transport failure alone cannot establish the outcome.

In a rolling upgrade, crossing the original Prepared deadline requires the active coordinator and all participating peers to support mutation ownership. A missing capability or a changed peer generation keeps the original expiration check. Restarting a coordinator relinquishes its ownership and lets recovery resolve the durable decision.

## Metadata key conventions

Internal metadata is stored under both `x-rustfs-internal-<suffix>` and `x-minio-internal-<suffix>` for MinIO interoperability. `get_bytes` prefers the RustFS key and falls back to the MinIO key.

| Suffix | Meaning |
|--------|---------|
| `transition-status` | `"complete"` when tiered |
| `transitioned-object` | tier key path (stored without the tier prefix; `get_dest` adds it) |
| `transitioned-versionID` | Provider version identifier: current exact UTF-8 text, legacy RustFS raw UUID bytes, MinIO's empty unversioned value, or absent for some historical unversioned records. Interpret it only with `transitioned-version-state` or a live compatibility probe. |
| `transition-tier` | tier name |
| `tier-free-versionID` | delete-marker version for free-version sweep |

Legacy raw UUID values must reject empty, malformed, and nil UUIDs (regression covered in `crates/filemeta/src/filemeta/version.rs` tests):

```rust
get_bytes(&self.meta_sys, SUFFIX_TRANSITIONED_VERSION_ID)
    .and_then(|v| Uuid::from_slice(v.as_slice()).ok())
    .filter(|u| !u.is_nil())
// None for: absent key, wrong-length bytes, nil UUID
```

`transition_version_id == None` means only that no usable legacy UUID projection exists; it does not prove the remote bucket's versioning model. Only an explicit `KnownDisabled` state authorizes ordinary GET/DELETE to omit `versionId`. A missing state with an absent or empty version key remains `Unknown` and requires the bounded compatibility probe or the approved reconcile workflow; it never directly authorizes cleanup. A nil UUID (`00000000-...`) sent as `?versionId=` causes `NoSuchVersion`. Do not use `Uuid::from_slice(..).unwrap_or_default()` here: it converts an empty metadata value into `Uuid::nil()`, which is exactly that failure.

Opaque remote version IDs, such as those returned by Backblaze B2, are treated as exact remote identifiers only after the operator-attested live fleet capability gate is active. The gate requires both `RUSTFS_TIER_REMOTE_VERSION_STATE_WRITE=true` and `RUSTFS_TIER_REMOTE_VERSION_STATE_FLEET_CONFIRMED=true`, plus a current fleet proof. Recovery and operator cleanup retain an ambiguous candidate while that proof is absent or stale; they never issue a guessed opaque-version delete. Existing persisted exact opaque IDs remain routable, but new persistence and recovery cleanup fail closed until the gate is current.

## Inspect xl.meta directly

```bash
cargo build -p rustfs-filemeta --example dump_fileinfo
./target/debug/examples/dump_fileinfo /srv/rustfs/data/disk0/{bucket}/{object}/xl.meta
# Shows: transition_status, transition_tier, transitioned_obj, transition_ver_id
```

| Output | Meaning |
|---|---|
| `transition_ver_id: <none>` | No usable legacy UUID projection exists. Inspect `transitioned-version-state` and the raw compatibility keys; do not infer unversioned semantics. |
| `transition_ver_id: <uuid>` | A legacy UUID representation decoded successfully. It is not destructive authority unless the persisted state or reconcile proof establishes the exact remote model. |

There is one `xl.meta` per erasure shard disk (`{disk}/{bucket}/{object}/xl.meta`); all shards of a healthy object should be identical. `dump_versions` (same crate) lists every version in a file.

## Trace the versionId at runtime

```bash
RUST_LOG=rustfs_ecstore::bucket::lifecycle=debug rustfs ...
```

| Log line | Level | Meaning |
|---|---|---|
| `fetching transitioned object from tier` | DEBUG | Emitted before the tier request. |
| `tier GET failed` | ERROR | Includes `tier_version_id`. |

If the version keys are empty while `transitioned-version-state` is absent, the record has the historical MinIO unversioned shape but still remains `Unknown`; only the compatibility probe or reconcile protocol may prove `KnownDisabled`. If state is explicitly `KnownDisabled`, no `versionId` is sent.

## Manual transition run

Point the scripts at the management listener and export `RUSTFS_ACCESS_KEY` and `RUSTFS_SECRET_KEY` for direct SigV4 requests. Use `--admin-token` only with a proxy that signs requests to RustFS. The mixed rollout runner also needs `S3_ENDPOINT` and SigV4 credentials for bucket and object operations.

Manual transition run is an operator trigger for the existing lifecycle transition evaluator. It does not force objects that are not due under the bucket lifecycle rule, and it does not bypass versioning, replication, delete-marker, directory-marker, tier, or in-flight transition checks.

```text
POST /rustfs/admin/v5/transitionJobs?requestId=<new-uuid>
Content-Type: application/json

{"bucket":"mybucket","prefix":"logs/","tier":"COLD","mode":"ASYNC","dryRun":true,"maxObjects":10000,"maxDurationSeconds":30}
```

Send the signed JSON request to the management listener. The V5 job is durable. Pass `mode: "ASYNC"` and a bucket, then narrow its scope with an optional prefix and tier. Omit the tier when no tier filter is required. Start with `dryRun: true` to check eligibility. For an approved live run use `dryRun: false` and a new request ID.

| Parameter | Contract |
|---|---|
| `maxObjects` | Defaults to 10000. Valid range is 1 to 100000. |
| `maxDurationSeconds` | Optional budget of 1 to 3600 seconds, checked between object versions and pages. A listing already in flight can finish later. |

The generated mixed rollout and nightly runners reserve a request ID for each row. Keep the evidence directory and resolve an uncertain result before a new submission. A long observation window still has a single-job scan limit of 3600 seconds. For mixed rollout, set `S3_ENDPOINT` separately for seeding and checking objects. Use the management address for `--endpoint`.

A successful admission returns `name` in the form `transitionJobs/<job-id>`. Inspect the detailed report and queue snapshot before judging completion. A partial scan can reflect a budget limit or queue pressure. Use the ordinary job resource to obtain the latest ETag before requesting cancellation.

```text
GET  /rustfs/admin/v5/transitionJobs/<job-id>?view=DETAIL
GET  /rustfs/admin/v5/transitionJobs/<job-id>
POST /rustfs/admin/v5/transitionJobs/<job-id>:cancel
{"etag":"<exact etag from the job resource>","requestId":"<new-uuid>"}
```

Cancellation persists `cancel_requested` and stops new work for the active scanner. Startup recovery reconciles tasks and results first only when `scan_completed = true`. An expired job with an incomplete scan and a cancellation request can reach `cancelled` with stale counters. Otherwise recovery takes over the lease conditionally and resumes listing from its checkpoint. Before a mixed rollout, check the `manual_transition_jobs` capability on all required nodes. The mixed-version harness reads the legacy status route only on a designated older image.

The persisted states, ownership and recovery rules are specified in [../architecture/ilm-tiering-persistence-contracts.md](../architecture/ilm-tiering-persistence-contracts.md). Terminal job/task/result history currently has no automatic retention bound, so status data remains available until a future protocol-level collector is defined.

Recommended operator flow (external `rc` CLI):

```bash
rc admin ilm transition run local/mybucket --prefix logs/ --tier cold --dry-run --max-objects 1000 --max-duration-seconds 30
rc admin ilm transition run local/mybucket --prefix logs/ --tier cold --max-objects 1000 --max-duration-seconds 30
```

## Troubleshooting remote validation

A successful probe PUT only proves write access. Validation also reads the probe, deletes it, checks that it is gone and, for a normal Add, checks the destination prefix for existing data. If the admin response reports incomplete cleanup, find the `tier_probe_cleanup` event on the source and check its `stage`, `status` and `error_kind` against the destination and proxy logs. A failed final GET can leave the cleanup outcome unknown even when DELETE succeeded.

- For HTTP 403, check the credentials, object read and delete permissions, version-specific permissions and any retention rules at the destination. A missing key response can also depend on bucket listing permission.
- For HTTP 409 during Add or Edit, the v3 API can report a validation timeout as a backend already in use. Check request duration, the target prefix and its version history before retrying. A timeout can occur even after successful cleanup.
- For HTTP 412 or a changed probe identity, retain the object and compare its current value and versions with the original operation. Never delete by name pattern.
- For timeouts or HTTP 5xx, check each hop for delayed responses and interrupted connections. Validation has a 30-second deadline. For RustFS targets, cleanup can continue for up to 30 additional seconds. Completing cleanup does not turn a timed-out validation into a successful one.

For a RustFS destination, cleanup and its confirmation use the version returned by PUT, including a suspended bucket's `null` version. A changed current version can fail validation while cleanup still removes the original probe. A DELETE response indicating a delete marker fails cleanup. Check the specified version even if a read of the current object reports a missing key.

A transient probe DELETE failure can trigger one more attempt after a fresh read. The retry requires the original immutable version or the original ETag in `If-Match` for a mutable value. A missing object after a lost DELETE response does not establish delete permission. This retry applies only to RustFS validation probes. Existing objects in the prefix still block a normal Add.

If a RustFS PUT response is lost, cleanup checks the probe payload against a per-request random value. For a discovered version, it also needs permission to list versions to exclude a same-content copy. If the PUT omitted a version and repeated reads fail, cleanup may query the bucket versioning state to distinguish a suspended bucket from an unversioned one. Missing evidence leaves the probe in place and validation fails.

## Validation probe crash recovery status

Tier Add, Edit, and Verify currently validate a destination with a unique `rustfs-tier-probe-<uuid>` object and perform bounded compensation while the process remains alive. The `rustfs-tier-probe-intent-v1` decoder, canonical durable namespace, conditional storage primitives, state machine, and crate-level inspection type are present only as a dormant foundation. No validation path writes this record, no startup or periodic recovery scans it, and no admin HTTP route exposes it. V1 requires the owner to remain exactly equal to the immutable creator; takeover would require a new schema with explicit proof. Both durable writing and destructive recovery remain disabled until the fleet capability, operation-generation revalidation, provider timeout, retention, and operator contracts are approved.

Do not search the internal metadata bucket for these records as evidence that validation is crash recoverable: a current server does not create them. If a process is killed after the remote probe PUT but before cleanup, inspect the destination provider manually and retain ambiguous candidates. Never delete an empty or guessed version, and do not hand-create a probe intent to authorize cleanup.

Inspect the aggregate counters before widening scope. Full object-key lists are intentionally not returned. If `RUSTFS_RPC_SECRET` or other credentials were pasted into an issue, chat, log, or ticket while debugging tiering, rotate them on every node, restart the cluster with the new value, and redact the exposed copy before sharing more diagnostics.

## Reconcile an unknown transition upload

Historical transition transactions in `upload_outcome_unknown` state can use an explicit two-stage operator workflow when the tier probe is ambiguous and the provider supports exact version deletion. The endpoint refuses transactions that are still inside their ownership window or are in any other state.

Current fleets can produce two valid v1 state profiles. The legacy profile begins at `upload_started@1` and normally reaches `upload_outcome_unknown@2`, `uploaded`, `local_commit_started`, and `committed`. The compact profile is admitted only while every current member proves `transition_transaction_compaction_v1`; it begins at `upload_outcome_unknown@1` and moves directly to `local_commit_started@2` with a known remote version. Treat `upload_outcome_unknown@1` as a pre-PUT fence, not proof that PUT ran. Treat `local_commit_started@2` as an exact commit fence: if the matching `xl.meta` tuple is complete, recovery removes only the record; otherwise it retains the owner evidence. Do not rewrite either state by hand. An unavailable or older peer automatically makes new transitions use the legacy profile.

1. Inspect the exact V5 transition transaction with a management client. Retain its `etag` and opaque `observationReceipt`. Keep independent provider evidence with the incident record.

2. Use the V5 reconciliation action with that revision and receipt in validation mode (`validateOnly=true`). Stop on a changed revision, an expired observation, a different destination or an ambiguous provider result.

3. Proceed only when the validated action matches the exact transaction and the approved recovery. Use the same scope with `validateOnly=false`, retain the operation name, and inspect it with `rc admin operation local "$OPERATION"`. Re-read the transaction before another attempt.

Never guess a remote version or delete a provider prefix. An ambiguous, unsupported or unavailable provider result requires investigation. Keep the recovery record until the server can establish the outcome.

## Inspect and disposition retained recovery records

Use V5 recovery records for retained controls. Removing internal metadata by hand bypasses revision checks, all-pool validation and the audit trail.

List by protocol and optional filter. Pass `nextPageToken` unchanged on the next page with the same selection. Inspect the returned record name and preserve its revision before requesting any action.

List and redacted inspect require `admin:ListTier`. The server reconstructs the canonical source identity, strongly reads every authoritative copy, and reports one logical record with its schema, classification (`retrying`, `retained_ambiguous`, `corrupt`, `operator_required`, `abandoned`, or `terminal`), stable reason code, copy/content digests, retry deadline/counters, fleet readiness, scan completeness, and decommission coverage. It does not return raw legacy bytes, object/version names, endpoints, credentials, or provider error text in the default JSON. Incomplete pool coverage, divergent copies, a missing ETag, corruption, or a truncated page without a continuation marker is fail-closed and cannot produce an actionable receipt.

Use the opaque `observationReceipt` from the current record where required. If it expires, the actor changes or the underlying evidence changes, inspect again. Keep the receipt private.

For a strictly decoded v1/v2 tier-delete journal, the approved evidence-preserving flow is:

1. Inspect the exact record and independently decide whether retaining the local cleanup obligation is still useful.
2. With `admin:SetTier`, create an immutable server-side export from the current observation receipt. The export contains the exact raw journal bytes and copy manifest, is installed create-only at the canonical digest-derived export ID, strongly read back, and downloaded through a no-store attachment response:

   Keep the operation name and confirm the export succeeded. Preserve the immutable export ID and SHA-256 digest alongside the matching record.

3. Only after preserving that export, submit a fresh exact disposition with `admin:SetTier`:

   For the V5 abandon-remote-cleanup action, validate the scoped observation receipt, export ID, export digest and reason first. Execution also requires explicit confirmation and acknowledgment that remote cleanup is being abandoned. Stop if any of the evidence has changed.

The last action removes only the exact local v1/v2 journal generations by per-copy `If-Match` after a durable `Prepared` disposition receipt and fresh all-member capability proof. The receipt advances `Prepared -> Applying -> Completed` and records a monotonic per-copy `confirmed_absent` set. If the server deletes copy A and crashes before recording progress, recovery may confirm A absent under the unchanged source/control, topology, process-epoch, migration, and decommission proofs, persist that progress, and continue with still-exact copy B. A replacement ETag is always a conflict; recovery never widens the immutable copy manifest.

The action never creates a tier client, probes a backend, or issues remote PUT/GET/DELETE. Its meaning is deliberately narrow: the operator accepts that remote storage may leak and abandons RustFS cleanup after preserving evidence. A changed copy, active decommission, missing member, topology/process restart, incomplete read, or uncertain replacement proof retains the evidence. Success requires every bound copy be durably confirmed absent, a fresh all-member/decommission proof, and the disposition receipt durably `Completed`; response loss resumes only the same canonical operation ID.

Canonical replay of an identical export/disposition consumes no new quota. New operations require a complete artifact inventory and are refused before source mutation when the projected retained total, including the fully encoded candidate, would exceed 10,000 exports, 10,000 disposition receipts, 1 GiB of encoded export data, or 256 MiB of encoded control/disposition data. The quota decision, create-only installation, and exact readback share one cluster-scoped admission WRITE lock. That lock is always acquired before control/source/disposition and physical metadata locks and is released before disposition `Applying` or any source deletion; callers never acquire it while holding those inner guards. A crash before installation consumes no capacity, and lost installation response is resolved by canonical readback under the same serialized order, so concurrent nodes cannot oversubscribe a stale snapshot. Admission is also limited to ten new creations per actor per minute, 100 cluster-wide per minute, 32 concurrent exports, and eight concurrent dispositions. Capacity pressure never evicts recovery evidence or blocks ordinary object I/O; the collector examines at most 100 terminal artifacts per minute.

Malformed/unsupported records and journal v3-v6 cannot use abandon. Known-version and v6 manifest ownership must converge through their normal exact recovery protocol. Operators may inspect, export, and request a bounded retry, but cannot bypass source/free-version proof, manifest membership, topology, or version semantics.

Automatic retry state survives restart. Retryable transport/quorum failures use a 60-second exponential base capped at one hour and a deterministic 80-to-100-percent multiplier, so jitter never increases the capped delay. After 32 consecutive failures or seven days from the first persisted failure, automatic work stops at `operator_required`. Unsupported or ambiguous evidence goes directly to `retained_ambiguous`/`operator_required`; age alone never deletes it. Resolved controls, immutable exports, and completed disposition receipts have minimum 30-day, 90-day, and 365-day retention respectively, and are collected only after exact source absence, decommission, successor, and audit checks.

### Retry a retained transition transaction

Inspect the specific V5 transition recovery record. A retry requires its current `revision` and `sourceGenerationSha256`. Stop if either is absent or the source has changed.

First validate the retry with the observed values as `expectedControlRevision` and `expectedSourceGenerationSha256`. Resolve any reported storage, tier or capability problem and obtain a fresh observation before retrying.

For an approved execution, supply the newly validated revision and digest and explicitly confirm the retry. Retain the operation name and check its result before starting another attempt.

Execution performs one ETag-CAS update of the exact ownerless `retained_ambiguous` or `operator_required` control to `retrying`. It preserves the lifetime attempt count and failure history, clears only the consecutive-failure backoff, and does not mutate the transaction source or issue a tier PUT, GET, probe, or DELETE. The normal recovery worker then acquires a fresh bounded owner lease and repeats every source and remote proof before any side effect.

A historical v1 `UploadStarted` record can return to `retained_ambiguous` because its bytes do not prove whether PUT reached the provider. `LocalCommitStarted` becomes terminal only when the local object still matches the recorded version ID, data directory, modification time, size, ETag, and exact transitioned remote tuple; otherwise it returns to `operator_required`. Retrying is therefore a bounded re-evaluation after an underlying repair, not an override of missing evidence.

The full schema, lease, mixed-version, retry, privacy, and metric requirements are in [../architecture/ilm-tiering-persistence-contracts.md](../architecture/ilm-tiering-persistence-contracts.md#bounded-recovery-control-and-operator-disposition).

## Reconcile legacy transition-version metadata

V5 transition state inspection selects exactly one local object version. The server audits the metadata and checks the destination version model. Reconciliation must use the corresponding observation and a fresh precondition.

Do not use the transaction reconcile route above for this purpose: that route owns an upload transaction candidate and may delete it, while legacy metadata inspection never mutates the remote tier or local metadata.

Use the bucket, exact object key and local version ID as one selector. Use the literal `null` for a locally unversioned object. Never substitute the remote version ID.

Inspection requires `admin:ListTier`. Record the returned state, `etag` and scoped `planId`. A readiness-only result does not authorize a repair.

Reconciliation requires `admin:SetTier`. Validate with the same plan and revision first. Execute only after confirming the intended source and destination. Stop on a stale plan or changed revision. The table below describes the version identity that must be preserved.

| Proven remote model | State | Version value |
|---|---|---|
| Versioning disabled | `KnownDisabled` | Empty/absent; later requests omit `versionId` |
| Versioning suspended null object | `SuspendedNull` | Literal `null` |
| One exact version | `Exact` | Exact nonempty, non-`null` opaque identifier |

The response outcome is `migrated`, `retained-ambiguous`, `corrupt`, or `backend-unavailable`. `migrated` means strong all-pool readback proved the same state and destination identity on every authoritative copy; it can be idempotent with `changed=false`. Ambiguous/missing/multiple probe results are retained, and explicit `Unknown`, malformed or conflicting dual keys, nil identifiers, partial tuples, or copies outside the exact `{original missing representation, proven target}` retry subset fail closed. An unavailable backend, tier generation, metadata quorum, or required strong readback reports `backend-unavailable`; a monotonic partial write is retained for retry and never rolled back.

The POST does not issue remote DELETE or PUT, remove local data, create a free-version, clean a transaction/journal, or change tier configuration. The future conditional writer must hold the approved fleet/topology, bucket-lifecycle, exact tier-generation/destination, and stable all-pool object-version fences across authoritative reread and the bounded probe; it must recheck them before quorum writes and after strong readback. A fleet containing a node that cannot preserve the explicit state/destination binding is inspect-only, and a cross-pool first match is never enough.

There is intentionally no bucket, prefix, or fleet selector. Batch repair requires a separate durable, resumable job protocol and remains future work. Until the conditional writer is implemented, use GET to distinguish a provable candidate, ambiguity, corrupt metadata, and an unavailable backend. MinIO, RustFS, and direct-S3 probes compare bucket versioning before and after examining an exact stored version or listing a unique candidate. Unsupported providers retain the record as ambiguous. Keep affected metadata and never hand-edit `xl.meta` or enable remote cleanup by assuming that an empty version field means an unversioned tier.

The full approved fence, quorum, cross-set retry, destination-binding, and mixed-version contract is specified in [../architecture/ilm-tiering-persistence-contracts.md](../architecture/ilm-tiering-persistence-contracts.md#legacy-transitioned-version-state-reconciliation).

## Invariant: local-first expiry ordering

`expire_transitioned_object` deletes local metadata first (making the object unreachable) and leaves a persisted free-version for remote-tier cleanup. `tier_free_version_recovery.rs` scans and re-enqueues that record; the lifecycle worker's `cleanup_free_version_exact` in `bucket_lifecycle_ops.rs` performs the fenced remote delete, local-marker cleanup, and rescan. Never remove a remote tier version while live local metadata still points at it: doing so lets a concurrent GET read a stored version_id whose remote version is already gone and fail with `NoSuchVersion`.

Regression test: `serial_tests::test_expire_transitioned_object_never_races_concurrent_get` in `crates/scanner/tests/lifecycle_integration_test.rs` (CI ILM Integration serial lane) pins both the local-first ordering and the "concurrent GET never sees `NoSuchVersion`" contract.
