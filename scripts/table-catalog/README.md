# RustFS S3 Tables Client Conformance

This directory contains repeatable client-facing checks for the RustFS S3 Tables
Iceberg REST Catalog surface. The goal is to keep S3 Tables compatibility claims
grounded in runnable scripts or explicit unsupported entries.

For the release-facing support and limitation matrix, see
[`docs/architecture/s3-tables-support-matrix.md`](../../docs/architecture/s3-tables-support-matrix.md).

## PyIceberg Smoke Test

Install the client dependencies:

```bash
python3 -m pip install 'pyiceberg[pyarrow]' boto3
```

For new RustFS catalogs, sign both Iceberg REST prefixes with `s3tables`. The primary smoke profile keeps its older `s3` default for existing deployments. Pass `--rest-signing-name s3tables` or set `RUSTFS_TABLE_REST_SIGNING_NAME=s3tables` when testing the strict catalog check. Object data still uses `s3`.

Start RustFS locally, then run:

```bash
python3 scripts/table-catalog/pyiceberg_smoke.py \
  --endpoint http://127.0.0.1:9000 \
  --rest-signing-name s3tables \
  --access-key rustfsadmin \
  --secret-key rustfsadmin \
  --bucket rustfs-s3table-smoke \
  --replace \
  --cleanup
```

To persist the successful PyIceberg run as live conformance evidence, provide
an output path and the operator-recorded deployment metadata:

```bash
python3 scripts/table-catalog/pyiceberg_smoke.py \
  --endpoint http://127.0.0.1:9000 \
  --rest-signing-name s3tables \
  --access-key rustfsadmin \
  --secret-key rustfsadmin \
  --bucket rustfs-s3table-smoke \
  --replace \
  --cleanup \
  --rustfs-build rustfs-v1.0.0-beta.8 \
  --git-sha "$(git rev-parse HEAD)" \
  --catalog-backing object \
  --live-evidence-output /tmp/rustfs-pyiceberg-live-evidence.json
```

The evidence file uses the schema printed by:

```bash
python3 scripts/table-catalog/engine_compatibility.py --print-live-evidence-schema
```

The smoke helper validates the record before writing it. Missing deployment
metadata, mismatched expected and observed status, invalid row counts, or
claim promotion beyond the client boundary are treated as evidence failures
instead of support-matrix proof.

The smoke reads `rustfs.catalog-backing` from `/v1/config`, applying overrides
after defaults, before creating objects. `--catalog-backing` is an optional
expected value, not a way to relabel the deployment. A mismatch or an unknown
server backing aborts the run. The only supported wire value is `object`; the
legacy operator label `object-backed` is accepted as an expected-value alias.
A retired backing value fails closed instead of silently selecting another
implementation. `--client-version` likewise checks the installed PyIceberg
version rather than
overriding the version recorded in evidence. A mismatch aborts before setup.

New PyIceberg evidence includes `catalog_probes`, `rest_signing_name`, and
`credential_vending_required`. Probe results distinguish `pass` and `skipped`.
The object catalog exercises maintenance configuration, scheduler/worker
dry-run, job inspection, quarantine inspection, diagnostics, export, and the
catalog pointer/token/generation checks. A completed dry-run must retain its
queued job identity, report zero deletions, and leave the commit state unchanged;
the smoke restores its disabled, paused configuration after execution.
New full runs use `create-append-reload-scan-backing-contracts-v2`; historical
scenario names retain their original scope.
Explicitly skipping REST probes records only `create-append-reload-scan-core`;
it cannot establish extended REST compatibility.

The smoke test covers:

- create or reuse the S3 bucket
- enable the RustFS table bucket
- load the PyIceberg REST catalog
- create namespace and table
- append two rows through PyIceberg
- reload and compare the complete scanned rows, not only the row count
- probe direct REST catalog endpoints for metadata-location, table refs,
  Iceberg views, maintenance config, metadata maintenance, worker run, and
  catalog diagnostics
- update namespace properties, reject overlapping update/removal keys without
  changing persisted properties, and verify rename preserves table metadata
- round-trip an encoded multi-level namespace and reject double-encoded aliases
- check LoadTable does not vend credentials for missing or unknown delegation
  tokens; when vending is required, check exact-token negotiation and scope
- check the object catalog maintenance dry-run and export against the current pointer, token, and generation
- optionally drop the table and namespace

The default profile uses the canonical RustFS catalog URI:

```text
http://127.0.0.1:9000/iceberg
```

To exercise the MinIO AIStor-style alias exposed by RustFS:

```bash
python3 scripts/table-catalog/pyiceberg_smoke.py \
  --profile rustfs-compat \
  --endpoint http://127.0.0.1:9000 \
  --access-key rustfsadmin \
  --secret-key rustfsadmin \
  --bucket rustfs-s3table-smoke \
  --replace \
  --cleanup
```

`rustfs-compat` uses:

```text
catalog URI: http://127.0.0.1:9000/_iceberg
REST signing name: s3tables
```

If the local deployment still requires the standard S3 signing name for the
alias path, override it explicitly:

```bash
python3 scripts/table-catalog/pyiceberg_smoke.py \
  --profile rustfs-compat \
  --rest-signing-name s3
```

To verify catalog-vended table credentials, enable server-side credential
vending and use the vended credential profile:

```text
RUSTFS_TABLE_CATALOG_CREDENTIAL_VENDING=enabled
```

```bash
python3 scripts/table-catalog/pyiceberg_smoke.py \
  --profile rustfs-vended-credentials \
  --endpoint http://127.0.0.1:9000 \
  --access-key rustfsadmin \
  --secret-key rustfsadmin \
  --bucket rustfs-s3table-smoke \
  --replace \
  --cleanup
```

This profile uses the configured principal to create the bucket, enable the
table bucket, and create the table. After the table exists, it calls the REST
credentials endpoint and reloads the PyIceberg catalog with the returned
table-scoped S3 access key, secret key, and session token before append, reload,
and scan operations.

Before the PyIceberg append, the profile also checks that the returned
credential prefix exactly matches the created table warehouse location after
canonical S3 URI normalization, including percent-decoding equivalent path
encodings. It then runs a direct S3 data-plane scope probe with the returned
temporary credentials:

- `PutObject`, `HeadObject`, `GetObject`, and `DeleteObject` must work inside
  the returned table warehouse prefix.
- `PutObject` and `GetObject` to the same bucket outside that prefix must be
  rejected.

The direct REST catalog probes run by default after the PyIceberg append and
scan. The smoke runs maintenance control, diagnostics, and catalog export probes. Backup and restore require a separate recovery rehearsal.
For deployments that intentionally expose only the core Iceberg REST
Catalog table path, skip those probes explicitly:

```bash
python3 scripts/table-catalog/pyiceberg_smoke.py \
  --skip-catalog-api-probes
```

## Machine-Readable Inventories

The script can print the current conformance inventories without importing
PyIceberg, PyArrow, or boto3:

```bash
python3 scripts/table-catalog/pyiceberg_smoke.py --print-client-matrix
python3 scripts/table-catalog/pyiceberg_smoke.py --print-engine-compatibility
python3 scripts/table-catalog/pyiceberg_smoke.py --print-production-failure-coverage
python3 scripts/table-catalog/pyiceberg_smoke.py --print-vendor-profiles
python3 scripts/table-catalog/pyiceberg_smoke.py --print-unsupported-inventory
python3 scripts/table-catalog/pyiceberg_smoke.py --print-production-readiness
python3 scripts/table-catalog/engine_compatibility.py --print-live-evidence-schema
```

Use these outputs when updating release notes, PR descriptions, or follow-up
work items. They are intentionally conservative: PyIceberg and DuckDB have
separate automated smoke entrypoints. Trino has a read-only probe and an opt-in single-table write smoke. Spark has a repeatable manual/live harness
with pinned client package inputs, generated configuration, generated SQL,
expected results, and a CI opt-in gate. Databend and Snowflake have
generated manual probe inputs, but they remain opt-in and do not promote write
or full vendor interoperability claims.

Vendor profiles are machine-readable connection references. They include the
catalog URI shape, warehouse shape, signing name, credential model, namespace
model, pagination model, and explicit not-claimed behavior. They are useful for
building migration docs without turning provider references into compatibility
claims. The `vendor_profiles` object lists every supported reference template;
the `selected_vendor_profile` object renders the active profile with the
provided endpoint, account, bucket, and warehouse arguments.

Spark vendor config generation only emits S3-compatible data-plane endpoint,
path-style, and static S3 credential properties for profiles that require them.
RustFS and MinIO AIStor use the supplied endpoint as object storage. Alibaba
OSS Tables uses the documented `https://oss-{region}.aliyuncs.com` public
S3FileIO endpoint by default. AWS S3 Tables and Cloudflare R2 Data Catalog
reference profiles leave provider object I/O endpoint and credential selection
to the provider-specific Spark/Iceberg runtime configuration instead of
inheriting RustFS local defaults.

The standalone engine helper also prints a vendor compatibility audit. This
records the public reference source, catalog path, warehouse shape, signing
name, auth model, required validation categories, and explicit not-claimed
boundaries for AWS S3 Tables, MinIO AIStor Tables, Cloudflare R2 Data Catalog,
and Alibaba OSS Tables. Use it to plan compatibility work; do not treat it as
live interoperability evidence.

Generate an AWS S3 Tables-style reference profile:

```bash
python3 scripts/table-catalog/pyiceberg_smoke.py \
  --profile aws-s3tables \
  --region us-east-1 \
  --account-id 123456789012 \
  --table-bucket analytics \
  --print-vendor-profiles
```

Generate a Cloudflare R2 Data Catalog-style reference profile:

```bash
python3 scripts/table-catalog/pyiceberg_smoke.py \
  --profile cloudflare-r2-data-catalog \
  --catalog-uri https://example.account.r2.cloudflarestorage.com/catalog \
  --warehouse-name analytics \
  --print-vendor-profiles
```

Generate an Alibaba OSS Tables-style reference profile:

```bash
python3 scripts/table-catalog/pyiceberg_smoke.py \
  --profile oss-tables \
  --endpoint https://cn-hangzhou.oss-tables.aliyuncs.com \
  --region cn-hangzhou \
  --account-id 123456789012 \
  --table-bucket analytics \
  --print-vendor-profiles
```

The standalone engine helper prints the same compatibility matrix and can also
generate Spark REST catalog input without importing PyIceberg:

```bash
python3 scripts/table-catalog/engine_compatibility.py --print-engine-matrix
python3 scripts/table-catalog/engine_compatibility.py --print-vendor-audit
python3 scripts/table-catalog/engine_compatibility.py --print-spark-config
python3 scripts/table-catalog/engine_compatibility.py \
  --profile aws-s3tables \
  --region us-east-1 \
  --account-id 123456789012 \
  --table-bucket analytics \
  --print-spark-config
python3 scripts/table-catalog/engine_compatibility.py --print-spark-sql --cleanup
python3 scripts/table-catalog/engine_compatibility.py --print-duckdb-rest-sql
python3 scripts/table-catalog/engine_compatibility.py --print-live-conformance --cleanup
python3 scripts/table-catalog/engine_compatibility.py --print-operations-guide
```

The production failure helper records the negative coverage required before
calling a release production-ready and can generate REST probe steps for a live
RustFS endpoint:

```bash
python3 scripts/table-catalog/failure_coverage.py --print-failure-matrix
python3 scripts/table-catalog/failure_coverage.py \
  --warehouse rustfs-s3table-smoke \
  --namespace smoke \
  --table events \
  --rest-path /iceberg \
  --print-failure-probes
python3 scripts/table-catalog/failure_coverage.py \
  --warehouse rustfs-s3table-smoke \
  --namespace smoke \
  --table events \
  --table-warehouse-location s3://rustfs-s3table-smoke/tables/table-id \
  --print-disaster-recovery-rehearsal
python3 scripts/table-catalog/failure_coverage.py \
  --warehouse rustfs-s3table-smoke \
  --namespace smoke \
  --table events \
  --table-warehouse-location s3://rustfs-s3table-smoke/tables/table-id \
  --writer-count 8 \
  --maintenance-worker-count 2 \
  --iteration-count 50 \
  --print-scale-fault-rehearsal
```

The generated probe plan covers stale-token commit conflicts, missing metadata
object rejection, diagnostics/recovery for finalization gaps, maintenance stale
plan rejection, and external catalog sync conflicts. These steps are meant to be
run against a prepared live table and should be recorded with the exact RustFS
build and client versions used.

`--rest-path` defaults to `/iceberg` and generated probe paths include the
mounted catalog prefix, for example `/iceberg/v1/{warehouse}/...`. Use
`--rest-path /_iceberg` to generate paths for the compatibility alias.

The smoke test also probes catalog-backed advanced Iceberg surfaces:

- table refs can be listed, created or replaced, and deleted through catalog
  commits; refs with explicit retention policy require a forced delete, and
  `main` cannot be deleted
- Iceberg views support basic create, list, load, replace, existence check, and
  drop routes with persisted view metadata and view-scoped authorization
- metadata maintenance supports safe dry-run planning, controlled scheduler
  queueing, worker execution checks, and a scheduler status report with disabled,
  paused, queued, backpressure, retry, quarantine, and audit-timeline state; job reports expose
  structured audit events for planning, worker transitions, heartbeat updates,
  lease expiry, and mutating quarantine operations; quarantined jobs can be
  inspected, released, retried, or abandoned through an operator endpoint
- catalog diagnostics exposes the table recovery and consistency state used by
  operators
- catalog export and diagnostics expose the object catalog recovery state,
  commit-log and idempotency information, single-active-writer policy, and scale
  validation matrix. Metadata scans follow the persisted directory, including
  renamed tables and same-bucket S3 locations. Current metadata, metadata-log
  entries, and snapshot references remain protected while maintenance plans are
  evaluated. Orphan candidates are read-only observations until a controlled
  maintenance operation authorizes deletion.
- catalog backup creates object-catalog artifact v2 with catalog/current table metadata and a bounded inventory of current metadata, direct `metadata-log` history, current view metadata, manifest lists/manifests, live data/delete files, and table/partition statistics. Objects up to 16 MiB are verified by size/SHA-256, allowing a different target ETag for identical bytes; larger objects must retain the recorded size/ETag. External object payloads are not packaged, and the existing v1 contract is unchanged.

`POST /iceberg/v1/{warehouse}/catalog/backup/export` accepts strict `{"backup-id":"..."}` JSON and returns the saved artifact bytes. `POST /iceberg/v1/{warehouse}/catalog/backup/import` accepts those raw bytes, validates the strict versioned artifact, and saves a candidate without publishing catalog or metadata objects; its status is `CREATED` or `ALREADY_PRESENT`. Raw artifacts are limited to 64 MiB. Existing object-catalog v1 artifacts retain their original bytes and legacy catalog/current-table-metadata contract; transfer does not add a v2 external-object inventory.

`POST /iceberg/v1/{warehouse}/catalog/backup/prepare` accepts strict `{"backup-id":"...","object":"...","data-base64":"..."}` JSON. Unknown or duplicate fields and null required values are rejected. The payload uses standard padded Base64; encoded length is bounded before decoding, decoded bytes are limited to 16 MiB, and the JSON body is limited to 24 MiB. Import and prepare retain the 30-second request-body timeout. Preparation checks the saved v2 reference, size/SHA-256, kind, and active table/view scope before an `IfAbsent` write. It returns HTTP 200 with `PREPARED` or `ALREADY_PRESENT` and private/no-store headers; exact-byte retries preserve the target ETag, different existing bytes are never overwritten, and catalog publication remains a separate restore operation. An interrupted restore permits preparation only for its matching backup and validated persistent plan, without releasing its barrier.

Provide original external object bytes through an independent object-backup/restore process or the controlled small-object preparation endpoint; no generic external-object export API is implied here. Current table metadata is already embedded and can be installed by restore. For objects outside the current warehouse scope, prepare the corresponding direct history metadata first; scope lookup is bounded to 1,024 history objects and 64 MiB of declared metadata bytes per request. Recovery uses the same table-bucket name, keys, locations, and Iceberg bytes, without file-format or key migration. Arbitrary bucket/key/location remapping is not provided. Larger objects still require the recorded ETag; a multipart transfer is not guaranteed to preserve it.

These extensions require a table-enabled warehouse and `admin:MigrateTableCatalog`, and also accept `/_iceberg/v1`. Keep the target closed to clients during restore and after an interruption until restore and recovery verification finish; stop all writers and maintenance workers for offline disaster recovery or rollback. All serving/background nodes must understand persistent restore controls, or older nodes/workers must remain out of target service until verification completes. `RUSTFS_TABLE_CATALOG_PUBLICATION_FENCE_FLEET_CONFIRMED=true` is not proof of restore-control version compatibility, and mixed old/new restore isolation is not claimed. Per-object CAS alone is not a bucket-wide atomic publication or crash-isolation guarantee.

## Client Matrix

| Client | Current status | Claim |
|---|---|---|
| PyIceberg | Automated smoke target | create namespace, create table, append, reload, scan, metadata-location, refs, views, maintenance, diagnostics, optional catalog-vended table credentials with exact-prefix data-plane scope probe |
| Spark Iceberg REST catalog | Manual/live harness | pinned Spark and Iceberg package inputs, configuration, SQL, run command, expected row count, and cleanup can be generated for a running RustFS endpoint; CI execution is opt-in |
| Trino Iceberg REST catalog | Read-only probe and opt-in write smoke | Trino 477 single-table create, append, reload, add column, concurrent writes, stale and denied requests, and independent PyIceberg scan on the selected object catalog prefix |
| DuckDB Iceberg | Automated smoke target | metadata-location read plus generic REST Catalog single-table DDL, DML, schema evolution, snapshots, `/iceberg` and `/_iceberg` signing, fail-closed unsupported boundaries, endpoint-disabled non-atomic multi-table mode, concurrent writers, and PyIceberg cross-read |
| StarRocks Iceberg REST catalog | Documented, not automated | external catalog read-path reference only |
| Databend | Manual/live S3 stage probe | generated S3 stage read probe for table data files; Iceberg REST catalog integration is not claimed |
| Snowflake/Open Catalog integrations | Manual reference probe | generated external volume/catalog SQL template; live RustFS interoperability is not claimed |

## Production Failure Coverage

Production failure coverage is tracked separately from positive client
conformance. Positive smoke tests prove a client can create and use a table;
failure probes prove RustFS does not silently advance table state when something
goes wrong.

The current failure matrix covers:

- stale commit tokens and stale base metadata returning a conflict without
  advancing the table pointer
- post-CAS finalization gaps surfacing through diagnostics and safe recovery
  repair without pointer movement
- missing metadata, manifest, data, or delete objects failing closed before a
  commit or maintenance operation advances state
- concurrent writers producing a single winning CAS and retryable conflicts
- table catalog and ordinary S3 object permission denials preventing data-plane
  bypass
- stale maintenance plans failing closed before object deletion or catalog
  commit
- external catalog sync conflicts leaving pointer, token, and generation
  unchanged
- object backup/restore remaining blocked until recovery and referenced-object validation are clean

Do not promote a failure case from `probe-required` or `load-test-required` to
an automated claim until the live probe or stress harness is repeatable and its
RustFS build, client version, and expected response shape are recorded.

## Disaster Recovery Rehearsal

The disaster recovery rehearsal plan is a machine-readable operator runbook. It
does not mutate state by itself and does not claim automatic repair. It records
the REST and S3 probes an operator or CI opt-in job should run against a
prepared table when validating recovery behavior.

Generate the rehearsal plan:

```bash
python3 scripts/table-catalog/failure_coverage.py \
  --warehouse rustfs-s3table-smoke \
  --namespace smoke \
  --table events \
  --table-warehouse-location s3://rustfs-s3table-smoke/tables/table-id \
  --print-disaster-recovery-rehearsal
```

The plan is gated for CI by:

```text
RUSTFS_TABLE_CATALOG_DR_REHEARSAL=1
```

The generated phases cover:

- baseline capture through catalog export and `loadTable`
- recovery diagnostics and safe idempotency/commit repair
- operator-selected rollback or import of a known metadata location
- object catalog backup/restore blocker and retry checks
- post-recovery `loadTable` and table warehouse data-plane policy probes

Record the RustFS build, catalog backing mode, table identifier, metadata
location, and expected response status for each run. Treat recovery blockers,
manual-review diagnostics, stale rollback/import conflicts, and data-plane
policy failures as fail-closed results that require operator investigation
before recovery or release claims.

## Scale And Fault Rehearsal

The scale and fault rehearsal plan is a machine-readable opt-in runbook for
production-style stress and failure evidence. It does not run the stress test by
itself and does not promote compatibility or scale claims without recorded live
results.

Generate the rehearsal plan:

```bash
python3 scripts/table-catalog/failure_coverage.py \
  --warehouse rustfs-s3table-smoke \
  --namespace smoke \
  --table events \
  --table-warehouse-location s3://rustfs-s3table-smoke/tables/table-id \
  --writer-count 8 \
  --maintenance-worker-count 2 \
  --iteration-count 50 \
  --catalog-backing object \
  --print-scale-fault-rehearsal
```

The plan is gated for CI by:

```text
RUSTFS_TABLE_CATALOG_SCALE_FAULT_REHEARSAL=1
```

The generated phases cover:

- concurrent writer cohorts that must produce a single successful commit per
  conflict group and retryable conflicts for stale writers
- maintenance scheduler queueing, worker claim, lease expiry recovery, and stale
  plan fail-closed checks
- object catalog backup/restore, including graph validation and retry evidence
- safe recovery repair, rollback, and import conflict behavior after stress
- final `loadTable`, table data-plane policy, and operator artifact capture

Record the RustFS build, catalog backing mode, writer count, worker count,
iteration count, final metadata location, conflict counts, recovered leases, and
failed-closed operations before using the run as release evidence.

## Production Operations Guide

The engine helper can print a machine-readable operations guide that ties client
conformance, object catalog backup/restore, maintenance, recovery, permissions, and
unsupported-claim governance to the exact evidence operators must record:

```bash
python3 scripts/table-catalog/engine_compatibility.py \
  --endpoint http://127.0.0.1:9000 \
  --warehouse rustfs-s3table-smoke \
  --namespace smoke \
  --table events \
  --print-operations-guide
```

Use this output as the release checklist when expanding compatibility language.
Each section records commands, required evidence, pass criteria, and fail-closed
signals. A client or vendor claim should only be promoted when the corresponding
live evidence records the RustFS build, catalog backing mode, client version,
expected status, observed status, and metadata location.

## Vendor Profile References

| Profile | Catalog shape | Warehouse shape | Signing name | RustFS claim |
|---|---|---|---|---|
| `rustfs` | `{endpoint}/iceberg` | `{bucket}` | `s3` | automated smoke target |
| `rustfs-compat` | `{endpoint}/_iceberg` | `{bucket}` | `s3tables` by default | compatibility smoke target |
| `rustfs-vended-credentials` | `{endpoint}/iceberg` | `{bucket}` | `s3` | automated credential smoke target when server vending is enabled |
| `aws-s3tables` | `https://s3tables.{region}.amazonaws.com/iceberg` | `arn:aws:s3tables:{region}:{account_id}:bucket/{table_bucket}` | `s3tables` | profile generator only; full AWS S3 Tables API parity is not claimed |
| `minio-aistor` | `{endpoint}/_iceberg` | `{warehouse}` | `s3tables` | profile generator plus RustFS alias smoke; full AIStor extension parity is not claimed |
| `cloudflare-r2-data-catalog` | catalog URI returned by R2 | `{warehouse_name}` | `s3` | profile generator only; live RustFS interoperability is not claimed |
| `oss-tables` | provider REST endpoint | `acs:osstables:{region}:{account_id}:bucket/{table_bucket}` | `osstables` | profile generator only; live RustFS interoperability is not claimed |

## Unsupported Inventory

Unsupported behavior is documented instead of hidden behind internal errors. The
current unsupported inventory is:

- credential vending: automated after table bootstrap with exact-prefix validation and a data-plane scope probe; full no-long-term-data-credential bootstrap is not claimed
- background maintenance worker: controlled scheduler run, worker run-once, heartbeat, quarantine operation, and scheduler status endpoints are registered; disabled/paused/queued/backpressure/retry/quarantine/audit-timeline state and per-job audit events are machine-readable; continuous in-process scheduling is not claimed
- manifest/data reachability cleanup: metadata maintenance reads manifest-list and manifest Avro references, reports manifest/data/delete reachability, and deletes only unreferenced table objects that pass the safety window
- snapshot expiration dry-run planning and manual catalog commit: supported through metadata maintenance reports
- automatic maintenance scheduling: external scheduler hook supported through the scheduler run endpoint, worker run endpoint, and scheduler status report; built-in periodic scheduling is not claimed
- Explicit compaction groups small Parquet data files within a partition. For supported unsorted Iceberg v2 files it applies position and equality deletes, publishes a replacement snapshot, and retains shared delete files. See the [S3 Tables support matrix](../../docs/architecture/s3-tables-support-matrix.md) for supported types and limits.
- row-level delete/update/merge commits: standard catalog commit validates append, overwrite, delete, and replace snapshot manifests for table-warehouse scope, referenced object existence, current-live-file deletes, and stale add/delete conflicts; end-to-end SQL DML client coverage remains a compatibility validation item
- external catalog bridges: metadata import/register and operator-supplied metadata pointer sync are supported for Polaris/Glue/DLF/Hive identity boundaries; online vendor SDK polling and policy mirroring are not claimed
- multi-table transactions: not a short-term production claim

## Credential Boundary

RustFS advertises table credential scope metadata without returning reusable
storage secrets by default. The standard credentials endpoint is registered:

```text
GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials
```

The endpoint returns an empty `storage-credentials` list unless table catalog
credential vending is explicitly enabled. LoadTable uses the same issuer when
the request includes `X-Iceberg-Access-Delegation: vended-credentials`. The
response advertises the issued session for the table warehouse prefix and for
the exact current metadata object; the session policy keeps table data access
inside the warehouse and grants only `GetObject` to that metadata object.

LoadTable remains metadata-only when delegation is absent, vending is disabled,
or the caller lacks the separate table-credentials permission. Disabled and
not-authorized fallbacks include an explicit reason. Issuer errors, including
disallowed chained temporary credentials, are returned as request errors rather
than silently falling back.

The `rustfs-vended-credentials` profile verifies the client handoff through the
dedicated credentials endpoint. It still uses the configured principal for
setup and REST request signing; the vended credentials are checked against the
created table warehouse location, probed directly against S3 scope boundaries,
and then applied to PyIceberg data-plane access. Stable PyIceberg releases up to
0.11 do not consume LoadTable `storage-credentials`; native LoadTable coverage
requires a client release with that support.

Enablement is server-side and fail-closed:

```text
RUSTFS_TABLE_CATALOG_CREDENTIAL_VENDING=enabled
RUSTFS_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS=900
```

The TTL is clamped to the supported short-lived range by the server.

## DuckDB REST Catalog Profile

DuckDB can read an individual Iceberg table with `iceberg_scan` or attach RustFS
as a generic Iceberg REST Catalog. The metadata-location path remains read-only.
The attached catalog path is the prerequisite for DuckDB writes.

Generate the canonical RustFS REST Catalog profile:

```bash
python3 scripts/table-catalog/engine_compatibility.py \
  --endpoint http://127.0.0.1:9000 \
  --warehouse rustfs-s3table-smoke \
  --namespace smoke \
  --table events \
  --rest-path /iceberg \
  --rest-signing-name s3tables \
  --print-duckdb-rest-sql
```

For the compatibility alias, keep the same signing name and change the REST path:

```bash
python3 scripts/table-catalog/engine_compatibility.py \
  --rest-path /_iceberg \
  --rest-signing-name s3tables \
  --print-duckdb-rest-sql
```

The generated `ATTACH` disables staged create, post-create metadata updates,
multi-table commit, client-side file removal, and purge-on-drop. These options
keep DuckDB within RustFS's claimed single-table REST surface. Do not replace
the explicit endpoint with DuckDB `ENDPOINT_TYPE S3_TABLES`; that shortcut is
for AWS S3 Tables endpoint and warehouse shapes.

The DuckDB 1.5.5 smoke below checks legacy `s3` signing on `/iceberg` and `s3tables` on `/_iceberg`. Run it before enabling `catalog-service`. For a strict server, use the generated SQL above with both prefixes.

```bash
python3 scripts/table-catalog/duckdb_smoke.py \
  --duckdb /path/to/duckdb \
  --endpoint http://127.0.0.1:9000 \
  --bucket rustfs-duckdb-smoke \
  --namespace duckdb_smoke \
  --table events \
  --cleanup \
  --rustfs-build rustfs-v1.0.0-rc.4 \
  --git-sha "$(git rev-parse HEAD)" \
  --catalog-backing object \
  --live-evidence-output /tmp/rustfs-duckdb-live-evidence.json
```

The script requires the same PyIceberg, PyArrow, and boto3 dependencies as the
PyIceberg smoke because it verifies both cross-engine directions. It creates an
isolated namespace, keeps the final verified table at two rows for the shared
evidence contract, and cleans all smoke tables only when `--cleanup` is set.
It refuses to remove pre-existing suffixed smoke tables unless `--replace` is
set explicitly. Cleanup preserves a namespace that existed before the run.

The automated claim is limited to DuckDB 1.5.5, static S3 credentials, and the
single-table scenarios exercised by this script. It does not claim DuckDB's AWS
`S3_TABLES` shortcut, staged create, purge-on-drop, format v3, multi-table
atomicity, or catalog-vended credential integration. The smoke verifies that
DuckDB can run a two-table transaction with its multi-table commit endpoint
disabled, but each table remains an independent RustFS commit.

## Spark Manual/Live Harness

Spark validation should use the same RustFS endpoint and warehouse bucket as the
PyIceberg smoke test. The harness records default pinned client package inputs,
the exact command shape, and the expected row count. It is manual by default and
should only run in CI when explicitly gated with
`RUSTFS_TABLE_CATALOG_LIVE_CONFORMANCE=1`.

Generate the full live harness document:

```bash
python3 scripts/table-catalog/engine_compatibility.py \
  --endpoint http://127.0.0.1:9000 \
  --warehouse rustfs-s3table-smoke \
  --access-key rustfsadmin \
  --secret-key rustfsadmin \
  --pyiceberg-version 0.10.0 \
  --spark-version 3.5.4 \
  --iceberg-version 1.7.1 \
  --print-live-conformance \
  --cleanup
```

The output includes:

- PyIceberg install and smoke commands
- Spark package coordinates for `iceberg-spark-runtime` and `iceberg-aws-bundle`
- Spark REST catalog properties
- generated Spark SQL
- a `spark-sql` command using the generated properties
- expected `row_count=2` before optional cleanup
- an evidence template for recording RustFS build, catalog backing mode, client
  version, expected status, observed status, metadata location, and claim
  promotion boundary

Generate the configuration properties:

```bash
python3 scripts/table-catalog/engine_compatibility.py \
  --endpoint http://127.0.0.1:9000 \
  --warehouse rustfs-s3table-smoke \
  --access-key rustfsadmin \
  --secret-key rustfsadmin \
  --rest-signing-name s3tables \
  --print-spark-config
```

The generated configuration shape is:

```properties
spark.sql.catalog.rustfs=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.rustfs.type=rest
spark.sql.catalog.rustfs.uri=http://127.0.0.1:9000/iceberg
spark.sql.catalog.rustfs.warehouse=rustfs-s3table-smoke
spark.sql.catalog.rustfs.io-impl=org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.rustfs.s3.endpoint=http://127.0.0.1:9000
spark.sql.catalog.rustfs.s3.path-style-access=true
spark.sql.catalog.rustfs.rest.sigv4-enabled=true
spark.sql.catalog.rustfs.rest.signing-name=s3tables
spark.sql.catalog.rustfs.rest.signing-region=us-east-1
spark.sql.catalog.rustfs.s3.access-key-id=rustfsadmin
spark.sql.catalog.rustfs.s3.secret-access-key=rustfsadmin
```

Generate the SQL smoke input:

```bash
python3 scripts/table-catalog/engine_compatibility.py \
  --catalog-name rustfs \
  --namespace smoke \
  --table events \
  --print-spark-sql \
  --cleanup
```

The generated SQL covers namespace creation, atomic CTAS through the Iceberg
REST staged-create flow, refresh, count, and optional cleanup. Until Spark execution is enabled in CI through the
explicit live-conformance gate, do not claim Spark support beyond a manually
verified run with the exact RustFS build, Spark version, Iceberg version, and
expected output recorded.

## Trino Write Smoke

For new deployments, pass `--rest-signing-name s3tables` to `--print-trino-config` for both prefixes. This sets `iceberg.rest-catalog.signing-name` and leaves S3 file access unchanged. The compatibility smoke below still checks the legacy `/iceberg` profile. Run that profile before enabling `catalog-service`.

Trino 477 bundles Iceberg 1.10.0. Its [REST signer](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/aws/src/main/java/org/apache/iceberg/aws/RESTSigV4AuthSession.java#L87-L128) sends a Base64 payload digest on catalog writes. With `s3tables` signing, you can enable `catalog-service` on either prefix. Keep `payload-sha256` off until the client sends lowercase hex. Test a namespace or table write during migration. Reading catalog configuration alone can succeed with both checks enabled.

Use Trino 477 with a disposable warehouse enabled on the RustFS object catalog. The runner creates a fresh namespace and an Iceberg v2 Parquet table. The generated catalog is read-only by default. Select `--trino-profile write` explicitly for a writable Trino catalog. RustFS still authorizes each REST and S3 request with the configured identity.

Generate three catalog files for each REST prefix. The writer needs catalog discovery, namespace create/read/drop, table create/read/commit/unregister, table location and metadata update permissions, plus S3 read/write access scoped to the test warehouse. Give the reader only catalog and object read permissions for that warehouse. Set the credential environment variables on every Trino node. Trino resolves the credential placeholders when it loads the files. The generator uses `RUSTFS_ACCESS_KEY` and `RUSTFS_SECRET_KEY` by default.

```bash
export ENDPOINT=http://rustfs:9000 WAREHOUSE=trino-smoke REGION=us-east-1
mkdir -p trino-catalog
generate_catalog() {
  python3 scripts/table-catalog/engine_compatibility.py --print-trino-config \
    --endpoint "$ENDPOINT" --warehouse "$WAREHOUSE" --region "$REGION" "$@"
}
for name in ice compat; do
  path=/iceberg
  if [ "$name" = compat ]; then path=/_iceberg; fi
  generate_catalog --rest-path "$path" --trino-profile write > "trino-catalog/$name.properties"
  generate_catalog --rest-path "$path" > "trino-catalog/${name}_ro.properties"
  generate_catalog --rest-path "$path" --trino-profile write --access-key '${ENV:RUSTFS_READER_ACCESS_KEY}' --secret-key '${ENV:RUSTFS_READER_SECRET_KEY}' > "trino-catalog/${name}_denied.properties"
done
```

Install these files in Trino's `etc/catalog/` directory on each node and restart Trino. Set `TRINO_CATALOG_DIR` to the installed catalog directory, or a copy of the deployed files on the host running the smoke. The runner checks that the selected catalog names match the REST prefix and profiles before recording evidence. The `_ro` catalog checks Trino's read-only access control using the writer identity. The `_denied` catalog permits SQL writes at the connector and exercises RustFS's reader permissions.

Install the Python clients and export the writer's `RUSTFS_ACCESS_KEY` and `RUSTFS_SECRET_KEY` for the runner. Set `RUSTFS_BUILD` and `RUSTFS_GIT_SHA` to identify the deployed binary. Run each prefix with its matching catalogs and a separate evidence file.

```bash
python3 -m pip install 'trino==0.340.0' 'pyiceberg[pyarrow]==0.10.0' boto3
for name in ice compat; do
  path=/iceberg
  if [ "$name" = compat ]; then path=/_iceberg; fi
  python3 scripts/table-catalog/trino_smoke.py \
    --trino-server http://127.0.0.1:8080 --catalog-dir "$TRINO_CATALOG_DIR" --catalog-name "$name" \
    --read-only-catalog "${name}_ro" --denied-catalog "${name}_denied" \
    --endpoint "$ENDPOINT" --warehouse "$WAREHOUSE" --region "$REGION" --rest-path "$path" \
    --rustfs-build "$RUSTFS_BUILD" --git-sha "$RUSTFS_GIT_SHA" \
    --live-evidence-output "trino-${name}.json" || exit 1
done
```

The write smoke checks the complete rows, table UUID, schema and snapshot changes after INSERT and ADD COLUMN, independent PyIceberg reads, concurrent appends, a stale commit, and denied writes. It unregisters its table and checks that its catalog entries are gone. Unregistering leaves storage objects in the disposable warehouse. Trino 477 SQL `DROP TABLE` requests `purgeRequested=true` and RustFS returns HTTP 406.

## Additional Manual Engine Probes

`--print-live-conformance` also generates conservative manual probe input for
engines that are not run by default in RustFS CI:

- Trino: catalog properties and a read-only `SELECT COUNT(*)` command for an existing table. The [Trino write smoke](#trino-write-smoke) records write evidence separately.
- DuckDB: a legacy `httpfs` and `iceberg` read probe using an operator-supplied
  current Iceberg metadata location. The separate `duckdb_smoke.py` entrypoint
  owns the automated generic REST Catalog single-table read/write claim.
- Databend: an S3 stage read probe for Parquet data files under the table
  warehouse. Databend Iceberg REST Catalog integration is not claimed.
- Snowflake: an operator-adapted external volume/catalog integration SQL
  template. Live RustFS interoperability is not claimed.

Generate the full probe set:

```bash
python3 scripts/table-catalog/engine_compatibility.py \
  --endpoint http://127.0.0.1:9000 \
  --warehouse rustfs-s3table-smoke \
  --namespace smoke \
  --table events \
  --metadata-location s3://rustfs-s3table-smoke/tables/table-id/metadata/v1.metadata.json \
  --print-live-conformance \
  --cleanup
```

Record the exact engine version, RustFS build, current metadata location, and
expected row count when running any of these probes. Treat failures as
compatibility findings, not as proof that the server can safely claim broader
vendor or engine support.
