# S3 Vectors maintenance

`RUSTFS_S3VECTORS_ENABLE` controls the S3 Vectors HTTP endpoint. It defaults to `true` and is read at startup. Set it to `false` and restart the server to return HTTP 503 (`ServiceUnavailableException`) for Vectors requests. The background worker has its own `s3vectors_maintenance` configuration.

**Use this when:** inspecting or overriding background Vector maintenance, tuning or troubleshooting index optimization and garbage collection, deleting populated Vector buckets, or executing a rolling upgrade across a cluster serving S3 Vectors.

## Configuration and identity

Background Vector maintenance is **enabled by default** (`VectorMaintenanceRuntimeConfig::default()` sets `enabled = true` with `1` concurrent compute job and `1` concurrent control job per node in `rustfs/src/table_catalog/maintenance/config.rs`). When `execution_account` is empty (`""`, the default), the worker resolves the built-in restricted internal system identity `sys:vector-maintenance` (`rustfs/src/app/vector_usecase/maintenance.rs`). This internal principal is scoped strictly to server-owned Vector maintenance (`AnnBuild`, `Compaction`, `HistoryGc`, `OrphanGc`, and retirement) and the target resource's effective SSE-S3 / SSE-KMS key operations; it can never authenticate external HTTP, S3, or Admin API requests.

Operators can override the runtime defaults via the `s3vectors_maintenance` server configuration subsystem (default target `_`, keys `enable` and `execution_account`; see `crates/ecstore/src/config/vector_maintenance.rs`):

- **Default zero-config mode (`enable=on`, `execution_account=""`)**: Runs automatically under `sys:vector-maintenance`. When `s3vectors_maintenance` is left unconfigured (and was absent from the persisted configuration seed), server configuration serialization omits the section so unconfigured deployments remain downgrade-safe.
- **Explicit disable (`enable=off`)**: Stops new background maintenance admissions after server restart while keeping foreground S3 Vectors HTTP traffic active. External S3 Vectors HTTP ingress is controlled independently via `RUSTFS_S3VECTORS_ENABLE=false` (`0`, `off`, or `no`; see `rustfs/src/server/vector.rs` and [S3 Vectors support matrix](../architecture/s3-vectors-support-matrix.md)).
- **Custom IAM account override (`enable=on`, `execution_account="<iam-user>"`)**: Binds maintenance admission to an existing ordinary IAM user and its current user generation. Root credentials, STS sessions, and service accounts are rejected as custom `execution_account` values. Recreating an IAM user with the same name does not transfer ownership of jobs leased under an older user generation. When using a custom IAM account, grant `s3vectors:GetVectors` (manifest/data reads), `s3vectors:PutVectors` (index and compaction commits), `s3vectors:DeleteVectors` (history/orphan/retirement cleanup), and KMS permissions on any `aws:kms`-encrypted Vector resources; IAM and Vector bucket policies retain explicit-deny semantics.

Changes to `s3vectors_maintenance` require a server restart; configuration parsing rejects unknown keys, duplicate keys, unsupported targets, and invalid values. Unencrypted resources require no KMS configuration, and exact physical deletion / deletion-journal recovery never decrypts object payloads.

## Adaptive indexing, publications, and sliding-window GC

All maintenance publications commit atomically through `ObjectBackedCatalog`; the current Catalog head—never object listing—selects the live dataset version:

- **Zero-knob adaptive indexing (`AnnBuild`)**: Maintenance builds and refreshes indexes automatically based on live row count in `rustfs/src/vector/lance/dataset.rs` without operator-facing index tuning knobs:
  - `< 1,024` rows: no ANN index (exact columnar scan).
  - `1,024..25,000` rows: `IVF_FLAT` vector index (`partitions = (rows / 256).clamp(1, 64)`).
  - `>= 25,000` rows: `IVF_SQ` scalar-quantized vector index (`partitions = sqrt(rows).clamp(16, 4096)`) paired with `take_rows` exact `f64` reranking.
  - `>= 10,000` rows: `BTree` scalar index (`rustfs_vector_key_btree`) on `key` to accelerate `GetVectors`, `PutVectors` upserts, and `DeleteVectors`.
  - Numeric-eligibility proof (`numeric_eligible`, `ann_partitions`) is persisted directly in the `CatalogFormatDescriptor` (`rustfs/src/vector/lance/manifest.rs`) so cold `QueryVectors` requests never walk historical manifests or rescan full tables.
- **4-column cold/hot schema preservation (`Compaction`)**: Compaction merges small fragments and materializes soft-deletion tombstones across the 4-column UTF-8 JSON schema (`key`, `vector`, `filter_metadata`, `payload_metadata` in `rustfs/src/vector/lance/schema.rs`) in two Catalog stages (`ReserveFragments` followed by `Rewrite` + index remap). A completed reservation alone never establishes a completed rewrite.
- **Dual-gate sliding-window `HistoryGc` and `OrphanGc`**:
  - Active indexes retain the latest 16 distinct committed manifests. A manifest outside that window remains readable for at least one hour after the catalog finalizes a successor, including when the index had been idle before a client obtained a pagination token. A missing finalization timestamp keeps the manifest protected.
  - History GC retires eligible manifest roots in bounded batches. Orphan GC checks every remaining live root and unresolved candidate before reclaiming an unreferenced data, deletion, transaction, or index file. Each new plan covers the current graph; earlier retirements remain verifiable through their original authorizations and receipts. Maintenance returns `CapacityExceeded` if a single index’s commit-log history exceeds 65,536 entries or the 128 MiB history-read budget.
  - Cleanup requires an authoritative retirement record binding exact object metadata identity `(key, size, body_revision, etag)` (only `.manifest` files require full content SHA-256 verification; `.lance` and `.idx` data files are bound via metadata identity without full-file SHA-256 readback). Unreferenced candidate objects (`>= 15` minutes old) and expired query-result sessions (`>= 60` minutes old) are reclaimed only when absent from `retained_history ∪ unresolved_candidates`. Physical shard relocation across pool rebalance and decommission preserves `x-rustfs-internal-logical-body-revision-v1` and migrates `s3vectors/` system-bucket records alongside `s3tables/`.

Quota reconciliation follows durable native deletion or recovery evidence: candidate uploads consume storage quota until physically reclaimed, and an expired job lease alone never releases quota.

## Deleting a used Vector bucket

Delete all Index resources in the bucket and allow `s3vectors_maintenance` to complete retirement of their data files, manifests, index files, and pagination sessions. `DeleteVectorBucket` requires a matching bucket identity and incarnation, complete resource retirement proofs, and zero active indexes or unresolved maintenance work (`409 ConflictException` while retirement is still in progress; freshly created empty buckets delete immediately).

Catalog cleanup publishes an immutable retirement authority under `s3vectors/catalog-retirements/v1/` in `.rustfs.sys` only after persisting and verifying the target plan, resource proofs, and initial progress pages. Published authorities survive physical bucket removal and same-name bucket recreation, blocking stale admissions against the retired incarnation while allowing authorized deletion to resume idempotently. Preserve authority, plan, proof, and progress records when investigating a failure; uncertain `InFlight` or `Unknown` native outcomes fail closed until resolved.

## Failure and shutdown handling

New admissions stop when the worker loses authorization, reaches its concurrency/memory/queue budget, or receives shutdown cancellation. In-flight operations retain their Catalog and storage guards until underlying I/O completes so recorded outcomes reflect actual storage state. Shutdown drains worker handles and propagates nested errors or timeouts; inspect `vector_maintenance_admission` events and `.rustfs.sys` job/retirement records before retrying failed work, and never manually delete uncertain candidate or journal files.

## Rolling upgrades and compatibility contract

RustFS S3 Vectors supports rolling upgrades across cluster nodes under a **Two-Phase Rolling-Upgrade Contract** (verified by `rustfs/src/vector/lance/golden_corpus_tests.rs`):

1. **Phase 1 — Reader-first tolerance with pinned writer output**:
   - **Readers** enforce true security, isolation, and GC-closure invariants (`lance_table::feature_flags::{can_read_dataset, can_write_dataset}`, empty `base_paths`/`base_id`, dataset prefix confinement, and Catalog SHA-256 + `body_revision` + encryption bindings) while tolerating arbitrary non-empty `library_version` strings (for example across Lance `14.x`, `15.x`, or `16.x`) and ignoring unknown additive JSON fields on `CatalogFormatDescriptor`, `VectorManifestBindingV1`, initialization payloads, and `RFSVPG01` pagination sessions.
   - **Writers** explicitly pin `LanceFileVersion::V2_2` (`"2.2"`), ordinary fragment addressing (`enable_stable_row_ids = false`), `skip_auto_cleanup = true`, and external `_deletions/*` files so commits produced by upgraded nodes remain readable and writable by peers on the previous release during a rolling restart.
2. **Phase 2 — Writer format advancement**:
   - Advancing the pinned writer `LanceFileVersion` (for example to `2.3`) or enabling new sticky Lance feature flags may occur only in a subsequent release after every supported rolling-upgrade and rollback node already ships Phase 1 reader support for those capabilities. Once a newer sticky capability has been written to a manifest, rolling back below the reader release that introduced support for that flag is unsupported.

### Rolling upgrade procedure

1. Verify that every target node will deploy the exact intended binary SHA-256 or immutable container image digest, with matching region, KMS/SSE reachability, and compatible `s3vectors_maintenance` settings. (Workspace builds use the zero-fork `crates/paste-compat` bridge tracked under `paste-1-pastey-bridge` in [Compatibility Cleanup Register](../architecture/compat-cleanup-register.md).)
2. Upgrade one node (or failure domain) at a time: drain incoming HTTP requests on that node and allow its graceful shutdown to cancel new maintenance admissions and finish or cleanly release active job leases. Preserve all `.rustfs.sys` Catalog, candidate, and retirement records.
3. Start the upgraded node, verify health, KMS/SSE readiness, and absence of `vector_maintenance_admission` or Catalog validation errors before proceeding to the next node.
4. Wait until all cluster nodes have converged on the new release and passed post-upgrade health checks before activating any Phase 2 format migration in future releases.
