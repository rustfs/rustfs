# S3 Vectors maintenance

`RUSTFS_S3VECTORS_ENABLE` controls the S3 Vectors HTTP endpoint. It defaults to `true` and is read at startup. Set it to `false` and restart the server to return HTTP 503 (`ServiceUnavailableException`) for Vectors requests. The background worker has its own `s3vectors_maintenance` configuration.

**Use this when:** inspecting or overriding background Vector maintenance, tuning or troubleshooting index optimization and garbage collection, deleting populated Vector buckets, or executing a rolling upgrade across a cluster serving S3 Vectors.

## Configuration and identity

Background Vector maintenance is **disabled by default**. A fresh installation or an upgrade with no maintenance setting starts the S3 Vectors endpoint with background maintenance off. The endpoint serves reads and writes for indexes using the supported schema. Adaptive index builds, compaction, physical cleanup of expired snapshots and sessions, and retirement of previously populated buckets require a running worker.

Configure the `s3vectors_maintenance` server subsystem at the default target `_` and restart the server.

- Set `enable=on` to start maintenance. With an empty `execution_account`, the worker uses the built-in identity `sys:vector-maintenance`. Its authority is limited to maintenance on the target Vector resource and the corresponding SSE-S3 or SSE-KMS key operations. This internal identity cannot authenticate an external HTTP, S3, or Admin API request. Each node admits one compute job and one control job concurrently.
- Set `enable=on execution_account=<iam-user>` to use an existing ordinary IAM user. Grant `s3vectors:GetVectors` for reads, `s3vectors:PutVectors` for index and compaction commits, `s3vectors:DeleteVectors` for cleanup, and the required KMS permissions for encrypted resources. IAM and Vector bucket policies apply explicit denies. Root credentials, STS sessions, and service accounts cannot serve as the configured user. Recreating the user does not transfer jobs leased to the earlier user generation.
- Set `enable=off` to stop new maintenance admissions after restart. Resetting the subsystem restores `enable=off` with an empty account. Saving unrelated settings preserves an absent maintenance section.

The environment variables `RUSTFS_S3VECTORS_MAINTENANCE_ENABLE` and `RUSTFS_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT` override the corresponding server settings for that process at startup. The enable override accepts `on`, `true`, or `1` to enable maintenance and `off`, `false`, or `0` to disable it. Setting only an execution account leaves the enable setting unchanged.

Configuration parsing rejects unknown keys, duplicate keys, unsupported targets, and invalid values. Unencrypted resources require no KMS configuration. Exact physical deletion and deletion-journal recovery operate without decrypting object payloads.

## Adaptive indexing, publications, and sliding-window GC

All maintenance publications commit atomically through `ObjectBackedCatalog`; the current Catalog head—never object listing—selects the live dataset version:

- **Zero-knob adaptive indexing (`AnnBuild`)**: Maintenance builds and refreshes indexes automatically based on live row count in `crates/vector-lance/src/lance/dataset.rs` without operator-facing index tuning knobs:
  - `< 1,024` rows: no ANN index (exact columnar scan).
  - `1,024..25,000` rows: `IVF_FLAT` vector index (`partitions = (rows / 256).clamp(1, 64)`).
  - `>= 25,000` rows: `IVF_SQ` scalar-quantized vector index (`partitions = sqrt(rows).clamp(16, 4096)`) paired with `take_rows` exact `f64` reranking.
  - `>= 10,000` rows: `BTree` scalar index (`rustfs_vector_key_btree`) on `key` to accelerate `GetVectors`, `PutVectors` upserts, and `DeleteVectors`.
  - Numeric-eligibility proof (`numeric_eligible`, `ann_partitions`) is persisted directly in the `CatalogFormatDescriptor` (`crates/vector-lance/src/lance/manifest.rs`) so cold `QueryVectors` requests never walk historical manifests or rescan full tables.
- **4-column cold/hot schema preservation (`Compaction`)**: Compaction merges small fragments and materializes soft-deletion tombstones across the 4-column UTF-8 JSON schema (`key`, `vector`, `filter_metadata`, `payload_metadata` in `crates/vector-lance/src/lance/schema.rs`) in two Catalog stages (`ReserveFragments` followed by `Rewrite` + index remap). A completed reservation alone never establishes a completed rewrite.
- **Dual-gate sliding-window `HistoryGc` and `OrphanGc`**:
  - Active indexes retain the latest 16 distinct committed manifests. A manifest outside that window remains readable for at least one hour after the catalog finalizes a successor, including when the index had been idle before a client obtained a pagination token. A missing finalization timestamp keeps the manifest protected.
  - History GC retires eligible manifest roots in bounded batches. Orphan GC checks every remaining live root and unresolved candidate before reclaiming an unreferenced data, deletion, transaction, or index file. Each new plan covers the current graph; earlier retirements remain verifiable through their original authorizations and receipts. Maintenance returns `CapacityExceeded` if a single index’s commit-log history exceeds 65,536 entries or the 128 MiB history-read budget.
  - Cleanup requires an authoritative retirement record binding exact object metadata identity `(key, size, body_revision, etag)` (only `.manifest` files require full content SHA-256 verification; `.lance` and `.idx` data files are bound via metadata identity without full-file SHA-256 readback). Unreferenced candidate objects (`>= 15` minutes old) and expired query-result sessions (`>= 60` minutes old) are reclaimed only when absent from `retained_history ∪ unresolved_candidates`. Physical shard relocation across pool rebalance and decommission preserves `x-rustfs-internal-logical-body-revision-v1` and migrates `s3vectors/` system-bucket records alongside `s3tables/`.

Quota reconciliation follows durable native deletion or recovery evidence: candidate uploads consume storage quota until physically reclaimed, and an expired job lease alone never releases quota.

## Deleting a used Vector bucket

Enable `s3vectors_maintenance` and restart a node that can access the bucket. Delete all Index resources in the bucket and allow the worker to complete retirement of their data files, manifests, index files, and pagination sessions. `DeleteVectorBucket` requires a matching bucket identity and incarnation, complete resource retirement proofs, and zero active indexes or unresolved maintenance work (`409 ConflictException` while retirement is still in progress; freshly created empty buckets delete immediately).

Catalog cleanup publishes an immutable retirement authority under `s3vectors/catalog-retirements/v1/` in `.rustfs.sys` only after persisting and verifying the target plan, resource proofs, and initial progress pages. Published authorities survive physical bucket removal and same-name bucket recreation, blocking stale admissions against the retired incarnation while allowing authorized deletion to resume idempotently. Preserve authority, plan, proof, and progress records when investigating a failure; uncertain `InFlight` or `Unknown` native outcomes fail closed until resolved.

## Failure and shutdown handling

New admissions stop when the worker loses authorization, reaches its concurrency/memory/queue budget, or receives shutdown cancellation. In-flight operations retain their Catalog and storage guards until underlying I/O completes so recorded outcomes reflect actual storage state. Shutdown drains worker handles and propagates nested errors or timeouts; inspect `vector_maintenance_admission` events and `.rustfs.sys` job/retirement records before retrying failed work, and never manually delete uncertain candidate or journal files.

## Upgrading Vector indexes

This release writes a four-column Arrow schema. Earlier pre-GA releases used three columns. Both layouts use `schema_version = 1`, and the Lance file format version alone cannot identify the Vector schema.

For a deployment with three-column indexes, pause Vector writes and export the index definitions, keys, vectors and metadata with the old release, or verify that you can restore them from your original data source. If you need to reuse bucket or index names, finish retiring those resources with the old release after verifying the export. Keep Vector traffic and maintenance stopped during the mixed-version interval. Once all nodes run the new release, recreate the indexes, reload the vectors, and verify counts and representative queries before resuming Vector traffic. Start fresh pagination sessions for recreated indexes. This procedure applies only to Vector resources.

### Rolling upgrades within the four-column format

A rolling upgrade serving Vector traffic requires both releases to read and write the same Vector schema and Catalog records. Writers pin `LanceFileVersion::V2_2`, use ordinary fragment addressing, disable automatic Lance cleanup, and use external deletion files. Readers validate the dataset features, prefix and manifest bindings while accepting additive JSON fields. The persisted-format tests in `crates/vector-lance/src/lance/golden_corpus_tests.rs` cover these rules for the current layout. A later writer format or sticky Lance feature requires reader support on every node, including any intended rollback version.

1. Check the effective maintenance settings before restarting nodes. An upgrade preserves explicit server settings and environment overrides. If the existing configuration has no maintenance section or override, upgraded nodes keep the worker disabled. To opt in after the rollout, set `enable=on` and restart the nodes that should run maintenance.
2. Verify that every target node will deploy the exact intended binary SHA-256 or immutable container image digest, with matching region, KMS/SSE reachability, and compatible `s3vectors_maintenance` settings. (Workspace builds use the zero-fork `crates/paste-compat` bridge tracked under `paste-1-pastey-bridge` in [Compatibility Cleanup Register](../architecture/compat-cleanup-register.md).)
3. Upgrade one node (or failure domain) at a time: drain incoming HTTP requests on that node and allow its graceful shutdown to cancel new maintenance admissions and finish or cleanly release active job leases. Preserve all `.rustfs.sys` Catalog, candidate, and retirement records.
4. Start the upgraded node, verify health, KMS/SSE readiness, and absence of `vector_maintenance_admission` or Catalog validation errors before proceeding to the next node.
5. Confirm that all nodes can read and write the deployed Vector format before enabling background maintenance.
