# S3 Express One Zone Persistence

**Use this when** changing directory bucket storage, recovering an interrupted publication, upgrading a cluster with Express data, or evaluating whether a pool can leave the deployment.

The runtime entry point is `get_or_init_express_engine` in `rustfs/src/app/express_usecase.rs`. The persistent records belong to ECStore. Each process builds an `ExpressEngine` and refreshes its local copy from those records.

## Authority and failure domains

The system bucket `.rustfs.sys` contains the following objects. Paths in this table are relative to that bucket.

| Object key | Contents | Authority |
|---|---|---|
| `s3express/state.json` | Directory namespace, bucket configuration, uploads, pool identities and reclamation work | One conditional ECStore PUT publishes a new checkpoint |
| `s3express/revocation.json` | Session revocation watermark | Separate conditional ECStore PUT |
| `__rustfs_dir_internal__/<bucket-instance>/<object-id>/seg-<segment-id>/<attempt-id>` | Immutable encrypted segment or append index page | The checkpoint determines whether the object is live, reserved or pending removal |

`internal_physical_key` in `crates/s3express/src/naming.rs` formats the numeric segment ID with at least five decimal digits. The attempt UUID distinguishes retries and replacement parts. Public object names never enter this path.

`s3express/zonal-log.lock` names a namespace lock. It contains no replayable log. The runtime uses `SingleNodeFunctional` and `LocalOnlyReplicator` in `crates/s3express/src/lib.rs`. In that mode `read_barrier` in `crates/s3express/src/consensus.rs` requires zero remote acknowledgments. Recovery reads ECStore objects. There is no production Raft group, zonal WAL replay or independent consensus read index.

The checkpoint and watermark use general ECStore placement and lookup. Multi-pool reads select a candidate across pools. A readable candidate alone cannot prove that an unreachable pool has no newer revision. One lock serializes checkpoint changes across all buckets and Availability Zones (AZs). A failure of the authoritative metadata set can affect buckets in other AZs. The AZ restriction on physical segments does not provide independent metadata availability.

## Checkpoint encoding

`ZonalStateMachine` in `crates/s3express/src/state.rs` defines the JSON document. The checkpoint has no enclosing schema version. Compatibility depends on individual field encodings and defaults.

- `applied_index` orders checkpoint publications, including reservations and maintenance. `checkpoint_etag` is a process-local hint excluded from JSON. ECStore supplies the ETag of the stored bytes.
- `buckets` maps public names to bucket instances. Each instance owns its object map, active uploads, configuration and rename results. A recreated bucket receives a new instance ID.
- Each object entry records `object_id`, `content_gen`, `name_rev`, logical length, ETag, checksums and an ordered list of physical references. The public ETag and checkpoint ETag serve different purposes.
- `access_points` and each bucket's `rename_idempotency` use arrays of key-value pairs. Each key is a two-string array. Changing these to JSON maps breaks the tuple key decoder.
- `pool_identities` records durable layout membership and AZ assignments. The bucket stores its primary and allowed pool UUIDs. `gc_queue` holds reservations and retired references.
- `sanitize_legacy_append_checksums` suppresses legacy digests that cannot be shown to cover the prefix. The next successful checkpoint records `append_checksums_sanitized`. Missing prefix checksums cannot be reconstructed from a suffix digest.

## Segments and pages

`PhysicalSegmentRef` records the segment and attempt IDs, pool UUID, set index, physical key, layout, logical offset, length, SHA-256 digest and optional encryption or inline data. New data writes leave `inline_bytes` empty. The read path still recognizes legacy inline data.

| JSON `layout_gen` | Meaning |
|---|---|
| `1` | Legacy data reference. Older writers used `set_idx` for a pool position. Resolve the pool by UUID. |
| `2` | Physical data reference. Verify the key hashes to the recorded set within the resolved pool. |
| `"append-page-v1"` | Immutable index page. Its segment ID is the zero-based first covered position. Its length describes the logical extent and its digest covers the encoded page bytes. |

The page marker is a string on disk. The decoder rejects numeric `3` as a page marker. Older readers that require a numeric layout cannot consume a checkpoint containing pages.

`draft` in `rustfs/src/app/express_usecase/manifest.rs` can fold a trailing group of 64 encrypted layout-2 references into a JSON array on the next append. The maximum encoded page size is 4 MiB. The page contains descriptors only. Legacy entries, multipart completions and ineligible groups can retain individual references.

A page shares a pool and publication with the new segment. Its children may reside in different pools in the same AZ. Readers verify the digest, physical identities, number of children and contiguous extents before using the descriptors. A failed check stops the read.

### Encryption compatibility

`DirectoryObjectEncryptionMeta` in `crates/s3express/src/encryption.rs` carries the algorithm, optional KMS key ID, bucket key flag, encryption format and nonce. Encryption format and physical layout evolve independently.

`seal` in `rustfs/src/app/express_usecase/segment_keys.rs` writes format 2 with a provider-tagged `wrapped_key`. The payload uses AES-256-GCM with an appended authentication tag. Authenticated data binds the format, bucket instance, object ID, segment ID and attempt ID. A rename preserves those values.

- `Kms` uses the recorded envelope with the configured KMS service. An explicit KMS request requires a key ID. AES256 can also use the configured default KMS key.
- `Local` requires the local SSE-S3 provider and AES256. An unavailable provider or invalid envelope fails the operation. Readers never substitute another provider.
- Format 1 without a wrapped key uses the legacy cluster-derived seed. Preserve the original key material needed to read these segments. Removing a format-2 envelope cannot turn the segment into a legacy record.

## Publication and ambiguous outcomes

For each checkpoint change, `update_with_append` in `rustfs/src/app/express_usecase/transaction.rs` takes a local mutex and the distributed checkpoint write lock. It loads a private candidate, checks for index regression, synchronizes revocations and validates the live topology. A payload write uses a reservation checkpoint and a separate publication checkpoint. The commit lock is released between them.

The writer reads the checkpoint body and the revocation record concurrently under the same distributed lock used by the revocation publisher. It checks the guard and the checkpoint index before accepting the watermark. The local commit mutex may retain one private copy of the last confirmed reservation-related publication, including up to 256 KiB of serialized bytes plus its decoded representation. A subsequent writer still reads the entire authoritative body and may consume this copy once if the store instance, nonempty ETag and every byte match. The saved copy precedes node-local metric merging. Other bodies use the normal decoder and compatibility checks. This optimization does not change the wire format or the conditional write.

1. For a payload write, acquire the pool's shared reader lock for the bucket instance and object ID. Require a durable `GcCandidate` with `content_gen` zero, the attempt ID and the proposed physical references before issuing physical PUTs.
2. Write the optional page and the encrypted segment to the selected pool under the reservation guard. ECStore checks the destination against suspension and rebalance under the data movement gate.
3. Reopen the current checkpoint under the commit lock. Require the reservation, apply the operation's conditions and remove the reservation in the same candidate that makes the new references visible.
4. Check the guard and writer capability. `write_meta_bytes` forwards the lock fences and requests `TailDrained` completion. Use `If-Match` with the observed ETag or `If-None-Match` with `*` for creation.
5. Publish the private candidate in memory only after ECStore reports success. A data commit has no subsequent watermark write. A successful write without a returned ETag forces a fresh checkpoint read.

### Reserving the next append address

In a single pool, an append publication with at least two parts and an empty reclamation queue can also reserve one fresh address for the next append. This saves one conditional checkpoint PUT when the same process receives the next request. At a page boundary or the part limit, the writer omits that reservation. The address is a layout-2 GC entry with an empty digest, zero length and no encryption metadata or inline bytes. It never becomes an object segment. The final publication requires an encrypted segment matching the reserved bucket instance, object ID, segment ID, attempt ID, pool, set, layout and key.

Only a confirmed conditional publication with an ETag can grant the issuing process a one-use claim on that address. The claim lives in the bounded private checkpoint copy. Each claim is consumed before waiting for locks. No lock persists between requests. A claimant takes the object reader lock and then the commit locks. While holding them, it rereads the full checkpoint and revocation record, compares the store, ETag, bytes, revision and live target, checks the five-second eligibility window and validates the pool. This covers the interval between physical reclamation and durable GC acknowledgement. The writer still selects the destination using the actual ciphertext size and fences the write. The ordinary publication rechecks the reservation and operation conditions.

After contention, a stale claim, a different node, a restart or an uncertain publication, an unclaimed address remains eligible for ordinary GC. No reader reconstructs a claim from a checkpoint. A miss takes the regular reservation path with a new UUID. Storage, lock and validation errors still fail the request. Multi-pool and multipart writes retain their separate reservation writes. This uses the existing v7 GC record and does not change the page encoding.

`RenameObject` checks source and destination conditions and changes both names in one candidate. It retains the source object identity, content generation and physical references. An overwritten destination enters the same checkpoint's reclamation queue. The same principal, client token and request fingerprint can replay the recorded result within the one-hour retention window.

| Failure boundary | Recovery rule |
|---|---|
| Reservation committed, payload missing or incomplete | Leave the reservation for reclamation. The attempted payload is unreachable through the new name. |
| Publication rejected or request cancelled | Discard the private candidate. Never delete the new segment on the strength of a client error. |
| ECStore may have committed before the reply was lost | Refresh the checkpoint and inspect the object, upload or rename result. Reconcile the offset and generation before retrying an append. |
| Cleanup succeeded but checkpoint acknowledgment failed | Retry from the durable queue. Confirmed absence can discharge a pending deletion. |

A timeout alone cannot identify which publication succeeded. This protocol provides no general exactly-once guarantee for retries.

## Reads and reclamation

`load_state` checks the prepared ECStore reader's lock and ETag before decoding. Matching revisions avoid body decoding. `sync_from_ecstore` confirms the separate watermark even on a checkpoint hit. Request-local reuse requires matching engine, store, index and ETag.

The in-memory publisher accepts a strictly higher index. Equal-index divergent documents have no automatic conflict resolution. Preserve both revisions and stop mutations if recovery encounters this condition. A local index alone cannot establish quorum freshness.

`read_snapshot` in `rustfs/src/app/express_usecase/reader.rs` acquires shared locks scoped to the pool, bucket instance and object ID in pool UUID order and reloads the entry under those locks. It retries when identity or generation changes or a page reveals additional pools. Conditions, range selection and streamed bytes use the same snapshot. The reader checks its guards around segment reads.

`reclaim_segments` requires an exclusive lock for the same pool, bucket instance and object ID. Reservations and replaced objects also carry a five-second eligibility delay. Correctness depends on mutual exclusion even after that delay. A busy reader, unresolved pool or failed delete leaves work pending. Multipart completion also queues uploaded parts omitted from the final selection.

A background pass selects up to 32 physical references. A foreground commit selects at most two in multi-pool deployments and 32 in one pool. It skips its own pending reservation while holding the object read fence. Each pass expands at most one retired page. A periodic sweep rechecks for eligible work under the commit lock and can skip publication if another node has completed the work. A busy or unavailable target remains queued and advances the selection cursor on the next committed sweep. The page and its children become durable cleanup work before removal. An abandoned page reservation owns only its proposed writes. Its children can still be live in the previous object.

Periodic maintenance retries queued work when an AZ is configured. Recovery relies on recorded references. There is no general scan for unregistered orphan segments from older writers.

## Revocation and recovery

`RevocationWatermark` in `crates/s3express/src/session.rs` records a global epoch, IAM and principal minimum epochs, revoked bucket instances, bucket policy epochs, access point scope versions and a minimum signing key ID. The process-local freshness deadline is excluded from JSON.

A bucket deletion or policy update can publish the checkpoint and then fail to publish a related revocation. The two objects have separate commit points.

IAM revocation merges the latest stored watermark under the shared publication lock before advancing the epoch. An unconfirmed publication can return an availability error after the IAM change has already taken effect. Reconcile the IAM mutation and watermark independently.

A node can observe an absent watermark before its first confirmed publication. A missing or lower epoch after that confirmation fails the check. A successful confirmation uses the start of the observation to calculate a 30-second local lease. This lease governs session freshness only.

## Upgrade, restart and pool removal

1. Preserve the cluster identity, formatted member IDs, `RUSTFS_ZONE_ID` or `RUSTFS_ZONES` mapping and access to every required key provider. Keep the checkpoint, watermark, pages and payloads together when evaluating a restore.
2. Upgrade all peers before enabling new writes. `ensure_directory_write_capability` in `crates/ecstore/src/store/rebalance.rs` requires a current proof covering all configured remote peers at directory writer policy version 7 or higher. A topology change or expired proof can block publication.
3. For legacy checkpoints without `pool_identities`, preserve the original pool ordering through the first successful binding update. The legacy UUID calculation uses the index. Subsequent lookups match the stored UUID by the digest of the formatted erasure layout and cluster ID.
4. On restart, compare the checkpoint and watermark with the last known durable revisions. A fresh process cannot infer a lost document from an empty local cache. Verify every referenced pool, representative encrypted, paged and multipart objects, and pending work before restoring client traffic.
5. Treat rollback to an older writer as unsupported once incompatible records exist. A capability check in a newer binary cannot stop an older binary from overwriting fields it does not understand.

`ensure_directory_decommission_safe` in `crates/ecstore/src/core/pools.rs` checks the source sets for both internal prefixes and checks other pools for active or unresolved bindings. Evidence of Express ownership or insufficient evidence of absence blocks removal. There is no automatic AZ-preserving migration of these records.

## Capacity limits and evidence for changes

A cache miss or commit can read and decode the entire checkpoint. A commit serializes the full document while holding the shared publication lock. Reclamation still scans live references. Append pages and ordered listing reduce particular costs while leaving the global metadata dependency intact.

The GET stream reads successive segments without applying the 5 GiB single-write limit to the assembled object. A small range still reads and decrypts the entire overlapping segment. PUT and UploadPart can buffer a full request up to 5 GiB, and append retries can retain a copy. There is no aggregate Express memory admission budget.

Evidence for stronger durability or scalability claims must cover the following cases.

- Inject lock loss, cancellation and lost replies on multiple nodes at each publication boundary. Record the checkpoint index and ETag, externally visible bytes, reservation status and eventual cleanup after restart.
- Exercise concurrent GET, rename, overwrite and reclamation across pools. Confirm that a held reader prevents removal and that delayed cleanup resumes after release.
- Verify mixed-version refusal, legacy binding upgrades, missing providers, metadata quorum loss, interrupted pool removal and recovery from a consistent restore.
- Measure peak memory for large ranges and concurrent uploads, plus checkpoint size, lock wait and publication latency as object count grows. Independent AZ availability requires a sharded metadata design and evidence from failures confined to one zone.
