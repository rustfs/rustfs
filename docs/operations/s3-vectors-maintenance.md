# S3 Vectors maintenance

`RUSTFS_S3VECTORS_ENABLE` controls the S3 Vectors HTTP endpoint. It defaults to `true` and is read at startup. Set it to `false` and restart the server to return HTTP 503 (`ServiceUnavailableException`) for Vectors requests. The `s3vectors_maintenance` configuration controls periodic work.

**Use this when:** inspecting or overriding background Vector maintenance, tuning or troubleshooting index optimization and garbage collection, deleting populated Vector buckets, or executing a rolling upgrade across a cluster serving S3 Vectors.

## Configuration and identity

When the S3 Vectors HTTP endpoint is enabled, the background worker automatically runs **necessary maintenance**—requested [full-text search builds](#full-text-search-builds), recovery of unfinished index creations, deletions, and staged commits, physical cleanup of deleted indexes and unbound deleted Vector buckets, and reclamation of expired pagination sessions, versions past retention, and unreferenced files—even when periodic performance optimization is disabled.

Periodic performance optimization (`AnnBuild` adaptive indexing and `Compaction`) is **enabled by default**. Configure the `s3vectors_maintenance` server subsystem at the default target `_` and restart the server to disable optimization or override the execution identity.

- By default (`enable=on` with an empty `execution_account`), the worker runs periodic performance optimization (`AnnBuild` and `Compaction`) alongside necessary maintenance under the built-in identity `sys:vector-maintenance`. Its authority is limited to maintenance on the target Vector resource and the corresponding SSE-S3 or SSE-KMS key operations. This internal identity cannot authenticate an external HTTP, S3, or Admin API request. Each node admits one compute job and one control job concurrently.
- Set `execution_account=<iam-user>` (with `enable=on` or `enable=off`) to use an existing ordinary IAM user. Grant `s3vectors:GetVectors` for reads, `s3vectors:PutVectors` for index and compaction commits, `s3vectors:DeleteVectors` for cleanup, and the required KMS permissions for encrypted resources. IAM and Vector bucket policies apply explicit denies. Root credentials, STS sessions, and service accounts cannot serve as the configured user. Recreating the user does not transfer jobs leased to the earlier user generation.
- Set `enable=off` to disable periodic performance optimization after restart while keeping necessary maintenance active. Resetting the subsystem restores `enable=on` with an empty account. Saving unrelated settings preserves an absent maintenance section.

The environment variables `RUSTFS_S3VECTORS_MAINTENANCE_ENABLE` and `RUSTFS_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT` override the corresponding server settings for that process at startup. The enable override accepts `on`, `true`, or `1` to enable maintenance and `off`, `false`, or `0` to disable it. Setting only an execution account leaves the enable setting unchanged.

Configuration parsing rejects unknown keys, duplicate keys, unsupported targets, and invalid values. Unencrypted resources require no KMS configuration. Exact physical deletion and deletion-journal recovery operate without decrypting object payloads.

## Full-text search builds

To index existing metadata, grant `s3vectors:UpdateMetadataConfiguration` on the index and send a signed `POST /UpdateMetadataConfiguration` request. This example adds an English analyzer for `body` and the standard analyzer for `title`.

```json
{
  "vectorBucketName": "reports",
  "indexName": "papers",
  "add": {
    "textSearchConfigurations": [
      {"metadataKey": "body", "language": "en"},
      {"metadataKey": "title"}
    ]
  }
}
```

Check `GetIndex.index.metadataConfiguration.textSearchConfigurations` for each field's status. Empty indexes activate fields immediately. On populated indexes, new fields report `BUILDING`. During that time another configuration change returns HTTP 409 `ConflictException`. A new text or hybrid query referencing any pending field fails as a whole. Existing `ACTIVE` fields, vector queries, reads and writes remain available. Once all fields are active, use `"delete": {"textSearchConfigurations": [{"metadataKey": "body"}]}` in place of `add` to remove search on a field. Removal preserves the original metadata. Changing the analyzer requires removing and adding the field again.

Each worker publication covers at most 4,096 rows, 8 MiB of source metadata and 16 MiB of encoded Arrow data, including vectors and text terms. The worker decodes at most 256 KiB of metadata at a time. It allows the first chunk to finish and stops admitting more chunks after one second so waiting writers can proceed between publications. Storage reads and publication can take longer.

The Catalog publishes the build ID, source version, source fragment range, pending keys and completed batch count with the index manifest. Startup, a successful update and periodic discovery can all find pending work. A worker with the current lease takes one bounded batch from live source rows, computes terms using the normal write path and commits the new data and checkpoint together. A resource-specific lock coordinates that batch with writes. New and replaced rows already contain all configured terms and occupy newer fragments. Deletes remove rows from the work remaining. Compaction waits for the build to finish. The worker publishes `ACTIVE` only against a current version with no remaining source rows. A replacement index has a different resource identity.

After a configuration change commits, the server queues the affected index and its checkpoint if a build is pending. Each successful batch queues any remaining work. If the queue already contains the same index and build ID, it keeps the latest checkpoint in the existing slot, even when full. After a temporary admission failure, the scheduler retries queued work after the configured initial backoff (five seconds by default). Startup and periodic scans recover pending checkpoints after a restart, a missed notification or a full queue, even when periodic maintenance is disabled.

If status remains `BUILDING`, check the worker's IAM and KMS access, storage quota and maintenance job records. The default worker uses `sys:vector-maintenance`. A configured worker needs `s3vectors:GetVectors`, `s3vectors:PutVectors` and access to the index encryption key. Preserve the Catalog, manifests and job records during recovery. Restarting a node with Vector HTTP enabled resumes discovery. Storage for earlier versions and abandoned candidates remains subject to the normal retention rules and periodic garbage collection.

### Full-text and hybrid query execution

After [enabling inverted index writes](rolling-restart.md), a committed fragment may contain a separate inverted file for each searchable field. Readers automatically use these files for the fields in `queryTexts`. A fragment missing coverage for any requested field with searchable terms is scanned once for statistics and once for scoring. Older snapshots without inverted files use the same scan across all fragments. A missing or corrupt file referenced by the selected snapshot fails the query.

Each query reads and verifies the complete selected files, retaining postings for the requested terms. It combines document frequencies and field lengths across the snapshot before applying metadata filters. Only matching rows need key lookups and optional filter metadata. The query ranks equal scores by key, uses the same reciprocal rank fusion for hybrid results, and saves the ranking and scores for continuation pages. A fully covered query avoids scanning `text_terms`. Actual I/O depends on file sizes, field count and selectivity.

Each node shares a 1 GiB budget for inverted query decoding and projections. A new full-text or hybrid request waits up to 250 ms for an initial 32 MiB reservation before taking bucket and GC read locks. Once the snapshot is open, the reader adjusts the reservation to the selected files, decoder and cache. It returns unused capacity immediately. If the wait expires or extra capacity is unavailable, the request returns HTTP 503 before starting vector search. Vector-only queries and continuation pages do not use this budget.

Use `rustfs_vector_query_text_total` with `mode=full_text` or `mode=hybrid` to distinguish `text_path=inverted`, `partial`, `scan` and `none` (no fragments visited). Check `rustfs_vector_query_text_rows_scanned_total` for the two scan passes and `rustfs_vector_query_text_fragments_total` with `source=indexed` or `source=scanned` for fragment counts. The vector part of a hybrid query reports ANN usage separately. Continuation pages reuse saved results and do not repeat the search.

## Adaptive indexing, publications, and sliding-window GC

All maintenance publications commit atomically through `ObjectBackedCatalog`; the current Catalog head—never object listing—selects the live dataset version:

- **Zero-knob adaptive indexing (`AnnBuild`)**: Maintenance builds and refreshes indexes automatically based on live row count in `crates/vector-lance/src/lance/dataset.rs` without operator-facing index tuning knobs:
  - `< 1,024` rows: no ANN index (exact columnar scan).
  - `1,024..25,000` rows: `IVF_FLAT` vector index (`partitions = (rows / 256).clamp(1, 64)`).
  - `>= 25,000` rows: `IVF_SQ` scalar-quantized vector index (`partitions = sqrt(rows).clamp(16, 4096)`) paired with `take_rows` exact `f64` reranking.
  - `>= 10,000` rows: `BTree` scalar index (`rustfs_vector_key_btree`) on `key` to accelerate `GetVectors`, `PutVectors` upserts, and `DeleteVectors`.
  - Numeric-eligibility proof (`numeric_eligible`, `ann_partitions`) is persisted directly in the `CatalogFormatDescriptor` (`crates/vector-lance/src/lance/manifest.rs`) so cold `QueryVectors` requests never walk historical manifests or rescan full tables.
- **Compaction** merges small fragments and materializes deletions while preserving the index schema, including `text_terms` when present. The two Catalog stages are `ReserveFragments` followed by `Rewrite` with index remapping. A completed reservation alone never establishes a completed rewrite.
- **Dual-gate sliding-window `HistoryGc` and `OrphanGc`**:
  - Active indexes retain the latest 16 distinct committed manifests. A manifest outside that window remains readable for at least one hour after the catalog finalizes a successor, including when the index had been idle before a client obtained a pagination token. A missing finalization timestamp keeps the manifest protected.
  - History GC retires eligible manifest roots in bounded batches. Orphan GC checks every remaining live root and unresolved candidate before reclaiming an unreferenced data, deletion, transaction, or index file. Each plan covers the current graph. Earlier retirements remain verifiable through their original authorizations and receipts.
  - Vector version tokens identify the corresponding commit receipt. Maintenance checks the chain back to the initial version and inspects outstanding work in pages of 64 entries. An enrolled v4 index must have an enrollment receipt linking it to its v3 history. A missing predecessor, inconsistent identity or unresolved publication blocks reclamation.
  - The 128 MiB history budget covers live versions, failed candidates and retirement identities held during the scan. Retirement evidence uses immutable pages of up to 256 references. The Catalog checks the combined encoded size against 64 MiB before writing any pages. Each record also has its own size limit.
  - Evidence roots remain under `evidence/`. New pages use `evidence-pages/`. Readers also accept older page references under `evidence/`. Retries reuse identical pages. During bucket deletion the Catalog verifies the pages of every completed retirement and can reclaim interrupted page writes bound to a verified historical head. Keep all nodes on a version that supports the new page path.
  - Cleanup requires an authoritative retirement record binding exact object metadata identity `(key, size, body_revision, etag)` (only `.manifest` files require full content SHA-256 verification; `.lance` and `.idx` data files are bound via metadata identity without full-file SHA-256 readback). Unreferenced candidate objects (`>= 15` minutes old) and expired query-result sessions (`>= 60` minutes old) are reclaimed only when absent from `retained_history ∪ unresolved_candidates`; once a deleted Vector bucket's directory unbind has committed, background `HistoryGc`, `OrphanGc`, and failed-commit cleanup for `Deleted` indexes in that retiring bucket bypass those age windows (`0` seconds, with a 60-second clock-skew allowance) so physical bucket reclamation completes immediately. Physical shard relocation across pool rebalance and decommission preserves `x-rustfs-internal-logical-body-revision-v1` and migrates `s3vectors/` system-bucket records alongside `s3tables/`.

Quota reconciliation follows durable native deletion or recovery evidence: candidate uploads consume storage quota until physically reclaimed, and an expired job lease alone never releases quota.

## Deleting a used Vector bucket

Ensure at least one node with the S3 Vectors HTTP endpoint enabled (`RUSTFS_S3VECTORS_ENABLE=true`) can access the bucket; automatic necessary maintenance runs even when `s3vectors_maintenance` periodic optimization is `off`. Delete all active Index resources in the bucket before calling `DeleteVectorBucket`. `DeleteVectorBucket` fails closed with `409 ConflictException` if any active index or unfinished `CreateIndex` reservation remains; once zero active indexes exist, `DeleteVectorBucket` atomically records a pending physical retirement reference for `(storage_bucket_id, incarnation)`, unbinds the public bucket name immediately so same-name `CreateVectorBucket` can proceed with a fresh identity, and hands physical object/catalog/volume reclamation to default background maintenance.

Catalog cleanup publishes an immutable retirement authority under `s3vectors/catalog-retirements/v1/` in `.rustfs.sys` only after persisting and verifying the target plan, resource proofs, and initial progress pages. Published authorities survive physical bucket removal and same-name bucket recreation, blocking stale admissions against the retired incarnation while allowing authorized deletion to resume idempotently. Preserve authority, plan, proof, and progress records when investigating a failure; uncertain `InFlight` or `Unknown` native outcomes fail closed until resolved.

## Failure and shutdown handling

A text build reuses its durable job while the input and Catalog head stay unchanged. Retries use exponential backoff up to the configured maximum. A worker that exhausts its attempts advances the retry generation under the job lease and uses new stage identities. Restarting a node preserves the retry deadline.

New admissions stop when the worker loses authorization, reaches its concurrency/memory/queue budget, or receives shutdown cancellation. In-flight operations retain their Catalog and storage guards until underlying I/O completes so recorded outcomes reflect actual storage state. Shutdown drains worker handles and propagates nested errors or timeouts; inspect `vector_maintenance_admission` events and `.rustfs.sys` job/retirement records before retrying failed work, and never manually delete uncertain candidate or journal files.

## Upgrading Vector indexes

Each new index uses five Arrow columns, including nullable `text_terms` from creation. Enabling search on an existing index in this format preserves its vectors, original metadata and live pagination sessions. Adding and removing search fields only changes the configuration and the materialized terms.

Existing four-column Lance `2.2` indexes without text search keep their original schema. Reads, upserts and deletes preserve compatibility with four-column readers. To enable text search on these indexes, export and reload them into new five-column indexes using the procedure below. A reader that only supports four columns cannot open new five-column indexes on rollback.

All Vector nodes must support the same pre-release version tokens and retirement evidence format. For indexes created by an incompatible build, export the index definitions, keys, vectors and metadata with the original build. Pause Vector traffic and maintenance during the transition, recreate those indexes and reload the vectors before resuming traffic. The same restriction applies to rollback. Recreated indexes have new identities and require fresh pagination sessions.

### Preview transition for text build retries

This preview introduces an incompatible Vector maintenance format. The new reader requires `text_retry_generation` on every job and result, including non-text records. Earlier readers reject that field. Text build receipt IDs also change at generation zero. In-place upgrades, mixed-version operation and in-place rollback across this change are unsupported.

Start with a fresh Vector catalog. To keep preview data, pause writes and export index definitions, keys, vectors and metadata with the original build. Drain the original deployment and preserve its catalog. Recreate the indexes on the new deployment, reload the export and verify the data before resuming traffic.

For rollback, the preserved deployment contains only the data from before the switch. If writes have resumed, repeat the export and reload procedure in reverse using a fresh deployment of the earlier build. Otherwise, drain the new deployment and return to the preserved one.

### Upgrading to the Vector bucket directory

Pause Vector writes and drain the old servers before starting the directory-aware release. Keep the existing region, account, storage volumes and `.rustfs.sys` data. On startup each node discovers legacy Vector buckets and registers their validated names, storage IDs, creation times and incarnations in the directory. This leaves existing indexes, tags and policies in place. Vector requests wait for the initial pass. Verify `ListVectorBuckets` and read a known index before resuming writes.

A new or recreated bucket receives a unique storage ID. An older server can still locate imported buckets by their original IDs when the index and Catalog formats are compatible. It cannot locate buckets created or recreated by the directory-aware release. Before rolling back, export those buckets and reload their data on the earlier release, or restore a complete pre-upgrade backup. Keep all writers on the same directory format.

With the endpoint enabled, each node retries interrupted operations on event notifications and every 30 seconds. An expired creation from another node can be published if its committed metadata matches the reservation. Committed bucket retirement marks physical bucket metadata as retiring before unbinding the public name—fencing legacy 48-hex directory re-imports across mixed-version rolling upgrades—while keeping per-incarnation pending retirement records until the matching catalog metadata, object files, and physical volume have been removed. If recovery reports errors, restore disk and quorum availability and preserve the directory and retirement records for the next pass.

### Rolling upgrades with compatible Vector formats

A rolling upgrade serving Vector traffic requires both releases to read and write the same Vector schema and Catalog records. Writers pin `LanceFileVersion::V2_2`, use ordinary fragment addressing, disable automatic Lance cleanup, and use external deletion files. Readers validate the dataset features, prefix and manifest bindings while accepting additive JSON fields. The persisted-format tests in `crates/vector-lance/src/lance/golden_corpus_tests.rs` cover these rules for the current layout. A later writer format or sticky Lance feature requires reader support on every node, including any intended rollback version.

1. Check the effective maintenance settings before restarting nodes. An upgrade preserves explicit server settings and environment overrides. If the existing configuration has no maintenance section or override, upgraded nodes enable periodic optimization by default; to hold optimization off during a staged rollout, set `enable=off` (or `RUSTFS_S3VECTORS_MAINTENANCE_ENABLE=off`) before restarting nodes.
2. Verify that every target node will deploy the exact intended binary SHA-256 or immutable container image digest, with matching region, KMS/SSE reachability, and compatible `s3vectors_maintenance` settings. (Workspace builds use the zero-fork `crates/paste-compat` bridge tracked under `paste-1-pastey-bridge` in [Compatibility Cleanup Register](../architecture/compat-cleanup-register.md).)
3. Upgrade one node (or failure domain) at a time: drain incoming HTTP requests on that node and allow its graceful shutdown to cancel new maintenance admissions and finish or cleanly release active job leases. Preserve all `.rustfs.sys` Catalog, candidate, and retirement records.
4. Start the upgraded node, verify health, KMS/SSE readiness, and absence of `vector_maintenance_admission` or Catalog validation errors before proceeding to the next node.
5. Confirm that all nodes can read and write the deployed Vector format before enabling background maintenance.
