# RustFS Fuzz Harness

This directory contains the standalone `cargo-fuzz` harness for RustFS.

It is intentionally isolated from the main workspace so that:

- root `cargo fmt --all`
- root `cargo nextest`
- root `make pre-commit`

continue to behave exactly as they do today.

## Prerequisites

Install `cargo-fuzz` and a nightly toolchain locally:

```bash
cargo install cargo-fuzz
rustup toolchain install nightly
```

## Layout

```text
fuzz/
  Cargo.toml
  fuzz_targets/
  corpus/
  artifacts/
```

Crash reproducers are written under `fuzz/artifacts/<target>/`.

## Targets

- `admission_permit`
  - Exercises admission accounting when requests and native disk jobs release their permit references in different orders.
- `bucket_validation`
  - Exercises RustFS bucket-name and bucket/object argument validation.
- `archive_extract`
  - Exercises archive entry path normalization, prefix application, and bucket-namespace containment checks.
- `path_containment`
  - Exercises object-path acceptance and containment invariants using public path helpers.
- `fuzz_usage_observation`
  - Replays hot-bucket observations through the production usage decoder, verifier and Admin projection (#10810). Every valid first observation has a paired invalid control. Covers old incarnations, incomplete pool coverage, plan and epoch changes, and counter overflow. Display estimates must never become authoritative. Run the deterministic matrix with `cargo test --manifest-path fuzz/Cargo.toml --no-default-features --features rustfs-data-usage --lib usage_observation`. This target covers storage metadata. The two Admin HTTP routes and the browser are tested in [auto-testing #366](https://github.com/rustfs/auto-testing/pull/366).
- `fuzz_multipool_read_quorum`
  - Exercises multi-pool object resolution candidates across arbitrary combinations of `Ok(v)`, `ObjectNotFound`, `VersionNotFound`, `FileNotFound`, `ErasureReadQuorum`, `SlowDown`, and `FileCorrupt` plus `reduce_read_quorum_errs`, verifying anti-resurrection monotonic safety, same-timestamp conflict fail-closed behavior, active-pool tie-breaking, and arrival-order permutation invariance.
- `fuzz_admin_inputs`
  - Exercises admin quota JSON, rebalance metadata and stop-propagation decoders, storage-class parsing, bucket naming/tagging validation, data-usage snapshot projection, IAM/bucket policy parsers, and raw XML conditional `DeleteObjects` (`ETag`, `LastModifiedTime`, `Size`) differential decoding across `RustFs` and `Tree` readers.
- `heal_admission`
  - The `heal` feature (included in `core`) compares the production partial-write replay selector against healthy-first ordering across pools, occupied cooling sets, unknown ownership, and bounded batch sizes. Selection must preserve every durable entry (#11068).
  - Exercises the production best-effort repair queue with saturation, abandoned receipts, FIFO dequeue, and receiptless cleanup submissions. Checks that a durable absence receipt can retire only its exact unversioned responsibility, preserving the same key with a newer replay lease. The core harness also mutates durable replacement generation records and checks that only an exact legacy timeout with matching scope and exhausted rebuild budget is eligible for a guarded retry.
- `local_metadata`
  - Exercises `rustfs-filemeta` decoding, `rustfs-utils` block decompression, and bucket configuration clears across a metadata round trip. Clearing one field must preserve the other field and the bucket incarnation.
- `policy_ingress`
  - Exercises RustFS-owned bucket policy and policy-doc JSON ingress behavior, including strict-vs-tolerant unknown-field expectations.
- `sigv4_request`
  - Exercises public SigV4 request canonicalization and signing APIs (`try_sign_v4`, `try_pre_sign_v4`) using bounded `Arbitrary` requests and raw corpus fixtures with fixed test credentials and timestamp. No-panic client signing is paired with separate server-side presigned header rejection tests and rejection-branch mutation verification.
- `bucket_resync_status`
  - Exercises bucket resync snapshot decoding and checks that the fixed incomplete-scan error survives persistence alongside independently sanitized target errors.
- `replication_expired_retention`
  - Exercises the S3 error classification that stops retrying a rejected retention deadline. Transport failures, unrelated service errors, and future or missing deadlines must remain eligible for retry.
- `notify_xml`
  - Exercises `NotificationConfiguration::from_reader` and `NotificationConfiguration::validate` on raw XML bytes and bounded `Arbitrary` XML variants, asserting deterministic rejection of duplicate queues, invalid filters, and unsupported topic/lambda configurations.
- `fuzz_delete_log_record`
  - Exercises the per-drive delete log decoder and replay index with damaged frames and truncated extents. Checks that a HANDOVER affects only its object when a batch shares a transaction ID, and that a torn HANDOVER falls back to the previous extent.
- `fuzz_filemeta_decode`
  - Exercises `FileMeta` load/marshal round-trip, `InlineData`, and `sorts_before` total order.
- `fuzz_bitrot_framing`
  - Exercises HighwayHash bitrot framing and the streaming versus `ShardSource::try_take_block` differential oracle.
- `fuzz_iam_policy_eval`
  - Exercises IAM policy JSON and evaluation, explicit Deny and owner axioms, and `merge_policies`.
- `fuzz_kms_envelope`
  - Exercises KMS `DataKeyEnvelope` AAD and bindings, SSE metadata case conflicts, and `rio` `EncryptReader`/`DecryptReader` v1/v2/multipart `0x03` AEAD round-trip and tamper detection.
- `fuzz_s3_sigv4_and_xml`
  - Exercises SigV4 sign/presign and key-domain separation, S3 XML DOCTYPE/XXE/depth bounds, lifecycle negative retention, SHA256/CRC32 UploadPart reader acceptance and rejection, and Fleet Capability Protocol ledger schema/CAS invariants plus `x-rustfs-rpc-capability-bitset` HMAC-SHA256 proof verification (`fuzz_fleet_capability_protocol`).
- `fuzz_s3_select_sql`
  - Exercises `DefaultParser` versus `ExtParser`, the 256 KiB / 1024-column DoS guards, CSV normalization, and DataFusion execution.
- `fuzz_compression_stream`
  - Exercises concatenated compressed multipart streams, short reads, backpressure, and a persistent read error after the last frame is truncated.
- `fuzz_delete_legacy_ambiguous`
  - Exercises ambiguous delete-recovery residue (`DeleteRecoveryJournal` / `FileMeta`), backup preservation, `blocked_delete_legacy_ambiguous` MRF parking, restart re-inspection, and keyed `heal_storage_repair_op` deduplication (`rustfs/rustfs#9669`).
- `fuzz_delete_metadata_quorum`
  - Exercises the production EC 12+4 metadata quorum reducer with mixed live objects and delete markers, sub-quorum inline objects, and malformed replies. A second group of 16 bytes selects per-drive inline rollback backups for the recovery ownership check after an `xl.meta.bkp` round trip (#10308).
- `fuzz_erasure_range_decode`
  - Exercises erasure-coded range reads, fail-closed quorum loss, the verified prefix emitted before a late bitrot error, and whole-object reads through the GET codec-streaming reader.
- `fuzz_extract_quota`
  - Exercises `BucketQuota` wire round-trips, single-member and overflowing quota bounds for Snowball extraction, and path containment.
- `fuzz_filemeta_version_history`
  - Exercises `xl.meta` version identity, order, delete markers, and reclaim of a shared data directory after the last owner is deleted.
- `fuzz_lifecycle_version_selection`
  - Exercises count-based noncurrent expiration against retention, replication, legal hold, and a changed or removed rule.
- `fuzz_http1_etag`
  - Drives the vendored Hyper HTTP/1 server over an in-memory connection and checks exact ETag field spelling, values, and multiplicity without changing adjacent fields.
- `fuzz_multipart_checksum`
  - Exercises the multipart completion checksum record for FULL_OBJECT and COMPOSITE digests and per-part checksums.
- `fuzz_multipart_list_parts_quorum`
  - Exercises `ListParts` quorum absence evaluation across EC geometries (`4x1` through `4x4`), mixed missing/empty directories, trailing-slash prepared transaction directories, offline disks, non-ignored errors, and strict part-size inspection (`rustfs/rustfs#10678`).
- `fuzz_multipart_read_ranges`
  - Exercises closed, open-ended, suffix, and numbered-part ranges, including clamping past the object end.

## Usage

### Seeded S3 Tables and S3 Vectors tests

Run the four in-memory property tests on stable Rust from the repository root. The `s3-protocols` feature is included in `core` and can also build these two targets independently of the other storage engines.

```bash
cargo test --locked --manifest-path fuzz/Cargo.toml --no-default-features --features s3-protocols --lib randomized_
```

Each test repeats seeds 0 through 255. The last seed in a failed test's captured output identifies the case. The existing `fuzz_s3tables_and_iceberg_rest` and `fuzz_s3vectors_protocol` targets also exercise these checks with their input bytes.

- Tables checks snapshot selection against generated histories with branches and tags, then checks cursor continuity across changing page sizes.
- Vectors checks batch decoding, read response encoding, query parameters and the order, locators and scores of restored query results.

These checks exercise the protocol crates in memory. Storage commits and nearest-neighbor quality require separate engine tests.

### Running targets

Run a single target:

```bash
cd fuzz
cargo +nightly fuzz run path_containment
```

Use the unified runner script from the repository root:

```bash
# Build + run all smoke targets (60s each)
./scripts/fuzz/run.sh

# Build only (no fuzz run)
BUILD_ONLY=1 ./scripts/fuzz/run.sh

# Build + run a single target
FUZZ_TARGET=path_containment ./scripts/fuzz/run.sh

# Nightly-style: 300s per target
MAX_TOTAL_TIME=300 ./scripts/fuzz/run.sh

# Replay a recorded libFuzzer seed
FUZZ_TARGET=path_containment FUZZ_SEED=123456789 ./scripts/fuzz/run.sh

# Skip build (use pre-built harness)
SKIP_BUILD=1 FUZZ_TARGET=local_metadata ./scripts/fuzz/run.sh
```

The script builds the S3 Select harness separately from the other harnesses so each instrumented build uses its own dependency graph. CI builds the selected groups on separate runners and sends each harness to its matching smoke job. The default Cargo features still expose every target and the deterministic corpus tests.

Each run writes `fuzz/artifacts/<target>/run-manifest.txt` and `fuzz/artifacts/<target>/run-summary.json` with the target, toolchain, libFuzzer seed, corpus digest, time budget, elapsed runtime (excluding build time), exit code, crash reproducer digest (if any), Git revision and dirty state, and runner mode. CI uploads those artifacts with the corpus and any crash input so the exact run can be replayed.

## Critical Rejection-Branch Mutation Verification

Fixed critical rejection-branch mutations are registered in `.config/security-rejection-mutants.toml` and verified in isolated temporary workspaces via:

```bash
python3 scripts/security/check_rejection_mutants.py --self-test
python3 scripts/security/check_rejection_mutants.py --cases .config/security-rejection-mutants.toml
```

Each mutation runs baseline green first and requires an explicit JUnit assertion failure on the mutated code; compile errors, zero matching tests, timeouts, and harness errors are rejected as invalid verification.

## CI Workflow

The GitHub Actions workflow (`.github/workflows/fuzz.yml`) exposes `workflow_call` (invoked by `ci.yml` job `security-input-gate`) alongside `schedule` and `workflow_dispatch`, using a **build/run separation** pattern:

1. **`select-targets`** uses `scripts/fuzz/select_targets.py` to select checks from changed paths. Documentation-only and unrelated PRs record `N/A`. Unknown diffs and merge groups select every target. A PR that changes the selector or target manifest runs the full matrix and rejection checks without executing the changed selector.
2. **`fuzz-build`** — compiles the selected fuzz targets once under a cache key isolated by toolchain, target, lockfile, and harness digest, then uploads prebuilt binaries.
3. **`pr-fuzz-smoke`** — matrix job running each selected target in parallel (60s execution budget per target) plus **`rejection-mutants`** verifying the fixed rejection-branch mutations.
4. **`nightly-fuzz-corpus`** — matrix job running all registered targets in parallel (300s each) on the daily schedule with failure alerting.
5. **`security-input-gate-verdict`** — fail-closed summary gate over all selected `workflow_call` sub-jobs.

Note: PR smoke and fixed rejection-branch mutations do not substitute for full-application sanitizers, long-running stress tests, or RSS/fd exhaustion gates.

## Seed Corpus

Initial seed directories live under `fuzz/corpus/`.

- Keep small, representative, and target-specific inputs here.
- Prefer checked-in fixtures for stable formats like `xl.meta`.
- Use `cargo fuzz cmin` / `cargo fuzz tmin` to shrink corpora and crashes before committing them.

The helper scripts also invoke `cargo +nightly fuzz ...` explicitly so local execution does not depend on the default toolchain.

## Storage reliability targets

The `corpus_smoke` integration test replays each of these targets' checked-in seeds through the same function as libFuzzer.

| Target | Observable result |
| --- | --- |
| `fuzz_erasure_range_decode` | Reads return the requested bytes under the configured reconstruction policy. When no parity is available, including EC:0, a late bitrot failure can emit only the verified prefix. Both codec engines and in-flight modes check exact-quorum reconstruction and reject replayed frames after late parity loss before returning the declared length. |
| `fuzz_multipart_read_ranges` | Closed, open-ended and suffix ranges select the expected bytes and map their endpoints to the correct parts. |
| `fuzz_multipart_checksum` | The record written by multipart completion returns the expected FULL_OBJECT or COMPOSITE digest and the checksum of each numbered part. |
| `fuzz_multipart_list_parts_quorum` | Client `ListParts` returns an empty list on degraded sets iff `confirmed_absent >= read_quorum` and unaccounted offline/artifact slots `< read_quorum`, while strict size inspection fails closed on any offline or errored disk. |
| `fuzz_compression_stream` | Short reads and backpressure preserve all bytes across compressed multipart streams. Truncating the last frame yields a persistent read error. |
| `fuzz_extract_quota` | Bucket quota wire round-trips preserve protocol and limits; single archive members above the bucket limit and overflowing cumulative sizes are never admitted alongside path containment invariants. |
| `fuzz_filemeta_version_history` | Writes, markers and exact-version deletes preserve version identity and ordering after reload. A shared data directory can be reclaimed only after the last owner is deleted. |
| `fuzz_lifecycle_version_selection` | Noncurrent expiry respects retention, filters, replication, and legal hold. Changing or removing the rule invalidates its previously issued expiry decision. |

## Extended OSS-Fuzz domain targets

Optional libFuzzer dictionaries live under `fuzz/dictionaries/<target>.dict` and are passed automatically by `scripts/fuzz/run.sh`.

| Target | Observable result |
| --- | --- |
| `fuzz_multiprotocol_wire` | Exercises FTPS/SFTP/WebDAV configuration and SFTP packet framing plus OpenStack Swift SLO manifests, TempURL/FormPost signatures, ACLs, expiration overflow guards, exponential retry backoff bounds, and StaticWeb HTML escaping. |
| `fuzz_s3tables_and_iceberg_rest` | Exercises S3 Tables bucket/ARN validation, Apache Iceberg REST catalog DTOs, `%1F` namespace decoding, context-bound REST page tokens, and storage credential/internal error redaction. |
| `fuzz_s3vectors_protocol` | Exercises all 22 S3 Vectors REST routes, finite `f32` vector & metadata validation, and `RFSVPG01` pagination session differential SHA-256 digests and HMAC tamper rejection. |
| `fuzz_internode_protos` | Exercises FlatBuffers `PingBody` zero-copy verification, bounded Heal-Control MessagePack envelopes, Scoped Dirty Usage / Usage Watch validators, and `node_service` Protobuf canonical bodies and redacted `Debug` formatting. |
| `fuzz_rio_v2_compress_and_dare` | Exercises MinIO-compatible S2 index framing, streaming S2 compression/decompression, and DARE v2 64 KiB package AEAD round-trips, bit-flip rejection, and truncation detection. |
| `fuzz_kv_and_object_cache` | Exercises `rustfs-kvcache` `AlignedBuf`, bounded `scan_segment` footer parsing, differential `KvStore` operations, and `rustfs-object-data-cache` write-anchor isolation and generational eviction tokens. |
| `fuzz_trusted_proxies_forwarding` | Exercises `Forwarded` (RFC 7239), `X-Forwarded-For`, `X-Real-IP`, CIDR hop chains, IPv4-mapped IPv6 equivalence, and untrusted direct-peer anti-spoofing invariants. |
| `fuzz_crypto_jwt_encdec_license` | Exercises `rustfs-crypto` single-envelope and multi-chunk DARE stream encryption, HS512 JWT `alg: none` / secret rejection, and RSASSA-PSS signed license token verification. |
| `fuzz_sse_and_tls_material` | Exercises SSE-C / SSE-S3 / SSE-KMS header mutual exclusion, case-insensitive metadata stripping, sealed KMS config decoding, and `rustfs-tls-runtime` X.509 DER/PEM and fingerprint checks. |
| `fuzz_iam_federation_and_keystone` | Exercises `Credentials` dual-timestamp serde and Unicode-safe secret masking, IAM MFA TOTP/recovery anti-replay and lockout, `Delegation` policy-injection rejection, `FederatedProfile` HTTPS sanitization, and Keystone tenant prefixing. |
| `fuzz_aws_chunked_and_checksums` | Exercises all 9 `rustfs-checksums` algorithms across arbitrary chunk splits, differential parity against `rustfs-rio::Checksum`, and `X-Amz-Trailer` streaming EOF verification. |
| `fuzz_s3_headers_tagging_and_governance` | Exercises `HTTPRangeSpec` `i64` bounds, 64-bit SWAR ASCII case-folding parity, S3 Tagging query/XML round-trips, `BucketConfigXml` idempotence, Object Lock `COMPLIANCE` non-bypassability, and security governance matrices. |
| `fuzz_migration_and_site_replication` | Exercises differential two-stream `ListThroughMerger` pagination against a `(Local ∪ Source)` oracle, framed continuation tokens, Azure SharedKey canonicalization, and site-replication endpoint/deletion-mark/repair invariants. |
| `fuzz_distributed_lock_and_config` | Exercises 27-byte `CacheFenceStamp` codecs, `FastObjectLockManager` mutual exclusion and `all_or_nothing` batch rollback, `ServerConfig`/`KVS` round-trips, and `rustfs-madmin` trust-boundary and redaction invariants. |
| `fuzz_diagnostics_cgroup_and_vendored` | Exercises `rustfs-log-analyzer` archive bomb limits and IP/credential redaction, Unix cgroup/procfs parsers, `rustfs-zip` lossless lookahead sniffing, `vendor/nkeys` Ed25519/XKey codecs, and `zstd-compat` cross-tenant context isolation. |
