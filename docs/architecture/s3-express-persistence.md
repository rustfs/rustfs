# S3 Express One Zone Persistence

**Use this when** changing directory bucket storage, recovering an interrupted publication, upgrading a cluster with Express data, or evaluating whether a pool can leave the deployment.

The runtime entry point is `get_or_init_express_engine` in `rustfs/src/app/express_usecase.rs`. The persistent records belong to ECStore. Each process builds an `ExpressEngine` and refreshes its local copy from those records.

## Authority and failure domains

The system bucket `.rustfs.sys` contains the following objects. Paths in this table are relative to that bucket.

| Object key | Contents | Authority |
|---|---|---|
| `s3express/state.json` | Directory namespace, bucket configuration, uploads, pool identities and unfinished operations | One conditional ECStore PUT publishes a new checkpoint |
| `s3express/revocation.json` | Session revocation watermark | Separate conditional ECStore PUT |
| `__rustfs_dir_internal__/<bucket-instance>/<object-id>/seg-<segment-id>/<attempt-id>` | Immutable encrypted segment, index page or data page | The checkpoint determines whether the object is live, reserved or pending removal |

`internal_physical_key` in `crates/s3express/src/naming.rs` formats the numeric segment ID with at least five decimal digits. The attempt UUID distinguishes retries and replacement parts. Public object names never enter this path.

`s3express/zonal-log.lock` names a namespace lock. It contains no replayable log. The runtime uses `SingleNodeFunctional` and `LocalOnlyReplicator` in `crates/s3express/src/lib.rs`. In that mode `read_barrier` in `crates/s3express/src/consensus.rs` requires zero remote acknowledgments. Recovery reads ECStore objects. There is no production Raft group, zonal WAL replay or independent consensus read index.

The checkpoint and watermark use general ECStore placement and lookup. Multi-pool reads select a candidate across pools. For these two exact system keys, each pool must return a candidate or a definite miss. A failed or omitted pool blocks the read even when another pool returns a readable revision. This trades availability during an outage for protection against selecting an older checkpoint or revocation record. One lock serializes checkpoint changes across all buckets and Availability Zones (AZs). A failure of the authoritative metadata set can affect buckets in other AZs. The AZ restriction on physical segments does not provide independent metadata availability.

## Checkpoint encoding

`ZonalStateMachine` in `crates/s3express/src/state.rs` defines the JSON document. The checkpoint has no enclosing schema version. Compatibility depends on individual field encodings and defaults.

- `applied_index` orders checkpoint publications, including reservations and maintenance. `checkpoint_etag` is a process-local hint excluded from JSON. ECStore supplies the ETag of the stored bytes.
- `buckets` maps public names to bucket instances. Each instance owns its object map, active uploads, configuration and rename results. A recreated bucket receives a new instance ID.
- Each object entry records `object_id`, `content_gen`, `name_rev`, logical length, ETag, checksums and an ordered list of physical references. The public ETag and checkpoint ETag serve different purposes.
- `access_points` and each bucket's `rename_idempotency` use arrays of key-value pairs. Each key is a two-string array. Changing these to JSON maps breaks the tuple key decoder.
- `pool_identities` records durable layout membership and AZ assignments. The bucket stores its primary and allowed pool UUIDs.
- The reader requires exactly one ownership field. A v7 checkpoint carries `gc_queue`. A v8 checkpoint carries `directory_operations`, even when empty. An operation records its decision, affected names, bucket instance, object, generation and remaining physical references. New state-machine effects are converted to operation records before publication. The runtime refuses to publish a checkpoint with unresolved legacy entries.
- `sanitize_legacy_append_checksums` suppresses legacy digests that cannot be shown to cover the prefix. The next successful checkpoint records `append_checksums_sanitized`. Missing prefix checksums cannot be reconstructed from a suffix digest.

## Segments and pages

`PhysicalSegmentRef` records the segment and attempt IDs, pool UUID, set index, physical key, layout, logical offset, length, SHA-256 digest and optional encryption or inline data. New data writes leave `inline_bytes` empty. The read path still recognizes legacy inline data.

| JSON `layout_gen` | Meaning |
|---|---|
| `1` | Legacy data reference. Older writers used `set_idx` for a pool position. Resolve the pool by UUID. |
| `2` | Physical data reference. Verify the key hashes to the recorded set within the resolved pool. |
| `"append-page-v1"` | Immutable index page. Its segment ID is the zero-based first covered position. Its length describes the logical extent and its digest covers the encoded page bytes. |
| `"append-data-v1"` | Immutable page containing a compact index and 64 encrypted frames. It owns the payload bytes for those parts. |

The decoder rejects numeric `3` and `4` as page markers. In a v8 object's JSON segment list, data page references use the 11 fields of `PhysicalSegmentRef` in declaration order, including both trailing optional fields. The reader also accepts named fields. The physical page bytes have a separate encoding.

`draft` in `rustfs/src/app/express_usecase/manifest.rs` can fold a trailing group of 64 encrypted layout-2 references into a JSON index on the next append. The default index contains descriptors only and can occupy up to 4 MiB. Every referenced segment remains live.

Only `RUSTFS_S3EXPRESS_SEALED_PAGES=1` enables writing compact pages. The experiment requires locally wrapped AES256 segments without bucket keys. A process can pack the original ciphertext when it has all 64 matching frames and the index, header and frames together fit in 32 KiB. The transient cache holds at most 4,096 frames and 8 MiB of ciphertext. A cache miss or oversized group can leave a compact index with separate payloads. KMS wrapping and ineligible groups retain the ordinary index or individual references. V8 readers support both page formats regardless of the switch.

A page shares a pool and publication with the new segment. The original segments may reside in different pools in the same AZ. The writer checks the locked tail against the proposed index and requires a matching in-memory proof of the index and page digests for packed data. Only a committed data page transfers its original segments to a removal operation. Readers verify each selected page's digest, physical identities, number of children and contiguous extents. Each frame retains its original authenticated encryption identity.

### Encryption compatibility

`DirectoryObjectEncryptionMeta` in `crates/s3express/src/encryption.rs` carries the algorithm, optional KMS key ID, bucket key flag, encryption format and nonce. Encryption format and physical layout evolve independently.

`seal` in `rustfs/src/app/express_usecase/segment_keys.rs` writes format 2 with a provider-tagged `wrapped_key`. The payload uses AES-256-GCM with an appended authentication tag. Authenticated data binds the format, bucket instance, object ID, segment ID and attempt ID. A rename preserves those values.

- `Kms` uses the recorded envelope with the configured KMS service. An explicit KMS request requires a key ID. AES256 can also use the configured default KMS key.
- `Local` requires the local SSE-S3 provider and AES256. An unavailable provider or invalid envelope fails the operation. Readers never substitute another provider.
- Format 1 without a wrapped key uses the legacy cluster-derived seed. Preserve the original key material needed to read these segments. Removing a format-2 envelope cannot turn the segment into a legacy record.

## Publication and ambiguous outcomes

For each checkpoint change, `persist_candidate` in `rustfs/src/app/express_usecase/transaction.rs` takes a local mutex and the distributed checkpoint write lock. It loads a private candidate, checks for index regression, synchronizes revocations and validates the live topology. A payload write uses a reservation checkpoint and a separate publication checkpoint. The commit lock is released between them.

The writer reads the checkpoint body and the revocation record concurrently under the same distributed lock used by the revocation publisher. It checks the guard and the checkpoint index before accepting the watermark. The local commit mutex may retain one private copy of the last confirmed reservation-related publication, including up to 256 KiB of serialized bytes plus its decoded representation. A subsequent writer still reads the entire authoritative body and may consume this copy once if the store instance, nonempty ETag and every byte match. The saved copy precedes node-local metric merging. Other bodies use the normal decoder and compatibility checks. This optimization does not change the wire format or the conditional write.

1. Allocate fresh immutable addresses for the payload and any page. Register publication permits, take the operation lock at `s3express/operations/<attempt-id>` and publish a `Prepared` record with `content_gen` zero and the exact proposed references. V8 makes no speculative reservation for the next append.
2. Confirm the permits for the selected pool and sets. Write the optional page and the encrypted segment under the operation guard. ECStore checks suspension and rebalance under the data movement gate. Remote targets register before checking the durable reservation.
3. Reopen the current checkpoint under the commit lock. Require the reservation, apply the request conditions and remove the reservation in the same candidate that makes the new references visible. Record any superseded references in `Commit` operations.
4. Check the guard and writer capability. `write_meta` forwards lock fences and requests `TailDrained` completion. Use `If-Match` with the observed ETag or `If-None-Match` with `*` for creation.
5. Publish the private candidate in memory only after ECStore reports success. A data commit has no subsequent watermark write. A successful write without a returned ETag forces a fresh checkpoint read. Complete any removal decisions outside the checkpoint lock before returning success.

### Conditional checkpoint replacement

During an eligible multi-pool checkpoint update, the preflight takes shared object locks while checking every pool. A unique live unversioned copy on an active destination can supply the placement hint. Duplicate copies, movement or ambiguous placement use normal selection. This hint expires before the commit check. The writer still takes the publication locks, reads the physical parents and evaluates the current cross-pool condition after staging.

For conditional PUTs of `s3express/state.json`, the coordinator binds each target to its observed predecessor before evaluating the logical condition. A healthy `If-Match` can reuse one complete, uncached target-pool read under the commit locks when the disk identities, erasure layout and metadata agree. In a multi-pool cluster the coordinator reads every other pool concurrently and tests the logical condition against the global winner. Incomplete parent evidence requires a separate physical read and a fresh logical check. A failed quorum read blocks publication.

The disk checks the predecessor under its metadata mutation lease. A missing response cannot establish absence. A present predecessor must match the observed modification time, ETag and data directory. Eligible inline Linux commits can reuse the checked destination descriptor for rollback. Undo checks the current write and any backup against the original condition. These checks supplement the ECStore quorum and synchronization rules.

`RenameObject` checks source and destination conditions and changes both names in one candidate. It retains the source object identity, content generation and physical references. An overwritten destination enters a removal decision covering both names. Once finalization completes, the same principal, client token and request fingerprint can replay the recorded result within the one-hour retention window.

| Failure boundary | Recovery rule |
|---|---|
| Reservation committed, payload missing or incomplete | Reacquire the operation lock and reread the decision. Change a remaining `Prepared` record to `Abort` durably before removing its proposed writes. |
| Publication rejected or request cancelled | Discard the unpublished candidate. Resume the recorded operation IDs. Never delete a segment on the strength of a client error. |
| ECStore may have committed before the reply was lost | Refresh the checkpoint and inspect the object, upload or rename result. Reconcile the offset and generation before retrying an append. |
| Removal succeeded but checkpoint acknowledgment failed | Retry the exact remaining addresses. Confirm absence on every original member before acknowledging the operation. |

A timeout alone cannot identify which publication succeeded. This protocol provides no general exactly-once guarantee for retries.

## Reads and physical removal

`load_state` checks the prepared ECStore reader's lock and ETag before decoding. Matching revisions avoid body decoding. `sync_from_ecstore` confirms the separate watermark even on a checkpoint hit. Request-local reuse requires matching engine, store, index and ETag.

The in-memory publisher accepts a strictly higher index. Equal-index divergent documents have no automatic conflict resolution. Preserve both revisions and stop mutations if recovery encounters this condition. A local index alone cannot establish quorum freshness.

The reader in `rustfs/src/app/express_usecase/reader.rs` acquires shared locks scoped to the pool, bucket instance and object ID in pool UUID order and reloads the entry under those locks. It retries when identity or generation changes or a page reveals additional pools. A range or part GET checks the complete root layout and expands only the selected pages. Conditions, range selection and streamed bytes use the same snapshot. The reader checks its guards around segment reads.

`drive_operation` in `rustfs/src/app/express_usecase/transaction/ownership.rs` holds the operation lock and processes up to 64 recorded references per batch. A committed index page must first have its children recorded in a conditional checkpoint update. An aborted page reservation owns only its proposed writes. A packed data page already contains its frames. Multipart completion records unused uploaded parts for removal.

For each pool the operation waits for an exclusive lock on the same bucket instance and object ID used by readers. It verifies the physical set and member IDs. Each disk revokes outstanding permits for the exact address under the destination metadata lease, validates the bounded layout, unlinks the files directly and synchronizes the parent. The coordinator requires every member to confirm absence and checks for handle replacement before acknowledging the batch. A repair requires fresh evidence of a live reference or a committed index still needed to resolve its children. A stale repair cannot use a prepared writer's permit.

Pending removal can block affected keys, overlapping listings and bucket deletion. The operation table admits up to 256 entries per bucket and 4,096 in the checkpoint (scheduled lifecycle expirations reserve at least half of each quota for foreground requests). Cancellation triggers retries by operation ID. With a zone configured, recovery also checks the table on startup, topology changes, disk recovery, newly available writer proofs, and jittered exponential backoff (`2s..30s`) whenever unfinished entries remain in `directory_operations`. Background recovery bounds per-operation lock and reader-fence waits so one held reader does not block sibling operation IDs. There is no age-based orphan scan outside the recorded operation table.

## Revocation and recovery

`RevocationWatermark` in `crates/s3express/src/session.rs` records a global epoch, IAM and principal minimum epochs, revoked bucket instances, bucket policy epochs, access point scope versions and a minimum signing key ID. The process-local freshness deadline is excluded from JSON.

A multi-pool read can overlap the two lookups. Even a missing watermark keeps its namespace read lock through the checkpoint lookup. The reader rechecks the lock and topology after reading the body. If a previously observed watermark is missing, the reader drops the lock before a fresh serial lookup. A revocation writer may wait for this bounded read. A cancelled read does not confirm a lease. When locking is disabled, the caller reads the watermark after the checkpoint.

A bucket deletion or policy update publishes the checkpoint first (`deleted_instances`, `min_policy_epoch`, or access point `scope_version`) and then publishes `revocation.json`. Session verification enforces both `revocation.json` and the durable floors in `state.json`, so a lagged or interrupted watermark write cannot re-admit sessions predating a committed bucket policy, scope, or deletion change.

IAM revocation merges the latest stored watermark under the shared publication lock before advancing the epoch. On a store with no configured directory zone, the IAM path can skip creating the first watermark when the checkpoint lookup returns object not found, the local directory and session state show no prior use and the store topology remains stable. This avoids creating an Express prefix on an unused pool. An unconfirmed publication can return an availability error after the IAM change has already taken effect. Reconcile the IAM mutation and watermark independently.

A node can observe an absent watermark before its first confirmed publication. A missing or lower epoch after that confirmation fails the check. A successful confirmation uses the start of the observation to calculate a 30-second local lease. This lease governs session freshness only.

## Upgrade, restart and pool removal

1. Preserve the cluster identity, formatted member IDs, `RUSTFS_ZONE_ID` or `RUSTFS_ZONES` mapping and access to every required key provider. Keep the checkpoint, watermark, pages and payloads together when evaluating a restore.
2. On v7, pause writes, drain readers and let the original fleet clear its legacy queue. Follow the [offline upgrade checks](../operations/s3-express-one-zone.md#upgrading-an-experimental-deployment) before cutover. V8 writes require Unix and a current directory writer proof covering all remote peers at policy version 8 or higher with the same zone mapping. The ordinary cross-pool probe remains at v7. A single server requires no remote proof.
3. For legacy checkpoints without `pool_identities`, preserve the original pool ordering through the first successful binding update. The legacy UUID calculation uses the index. Subsequent lookups match the stored UUID by the digest of the formatted erasure layout and cluster ID.
4. On restart, compare the checkpoint and watermark with the last known durable revisions. A fresh process cannot infer a lost document from an empty local cache. Verify every referenced pool, representative encrypted, paged and multipart objects, and pending work before restoring client traffic.
5. Keep old writers offline after cutover. The first v8 checkpoint omits the v7-required `gc_queue` field even when packed pages are disabled. Reverting the page switch cannot downgrade an existing checkpoint.

`ensure_directory_decommission_safe` in `crates/ecstore/src/core/pools.rs` checks the source sets for both internal prefixes and checks other pools for active or unresolved bindings. Evidence of Express ownership or insufficient evidence of absence blocks removal. There is no automatic AZ-preserving migration of these records.

## Capacity limits and evidence for changes

A cache miss or commit can read and decode the entire checkpoint. Each reservation, publication and removal acknowledgment serializes the full document under the shared publication lock. Measure default indexing and optional packing separately. Even a packed page temporarily coexists with the original segments until removal succeeds.

The GET stream reads successive segments without applying the 5 GiB single-write limit to the assembled object. Small range reads detach sub-slices from large decrypted buffers so multi-MiB segments are not pinned across slow streams. PUT, UploadPart, CopyObject and segment reads share a per-node memory admission budget (`RUSTFS_S3EXPRESS_MEMORY_BUDGET_BYTES`, defaulting to 25% of host RAM clamped to `[512 MiB, 8 GiB]`), failing closed with `HTTP 503 SlowDown` when saturated instead of risking process OOM. Append retries borrow the buffered request payload rather than cloning it.

Evidence for stronger durability or scalability claims must cover the following cases.

- Inject lock loss, cancellation and lost replies on multiple nodes at each publication boundary. Record the checkpoint index and ETag, externally visible bytes, reservation status and eventual cleanup after restart.
- Exercise concurrent GET, rename, overwrite and physical removal across pools. Confirm that a held reader prevents removal and that the waiting operation resumes after release.
- Verify mixed-version refusal, legacy binding upgrades, missing providers, metadata quorum loss, interrupted pool removal and recovery from a consistent restore.
- Measure peak memory for large ranges and concurrent uploads, plus checkpoint size, lock wait and publication latency as object count grows. Independent AZ availability requires a sharded metadata design and evidence from failures confined to one zone.
