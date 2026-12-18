# S3 Vectors SDK & Dual-Target Compatibility Fixtures (PR 09 -> PR 10)

## 1. Pinned Versions & Scope

| Component | Pinned Version / Identifier | Notes |
| --- | --- | --- |
| Protocol Model | `boto/botocore` `d35cf0069c50e5234db964ba441221409cfa79f9` (`2025-07-15`) | 24 modeled operations: 22 active in `Operation::ALL` + 2 deferred logging ops (`PutVectorBucketLogging`, `GetVectorBucketLogging`) |
| AWS SDK for Rust | `aws-sdk-s3vectors = 1.56.0` | Paired with `SigV4WireClient` (`SigService::S3Vectors`) so all 22 active `d35cf006` ops and fields (`UpdateMetadataConfiguration`, `queryTexts`, `returnScores`, `textSearchConfigurations`) run against both targets |
| Boto3 / Botocore | `boto3==1.42.79`, `botocore==1.42.97` | The runner uses SigV4 for requests with unmodeled fields such as `metadataConfiguration.textSearchConfigurations`. Use `--no-allow-wire-fallback` to require native support. |
| AWS CLI | `aws-cli/2.34.0` (`aws s3vectors`) | Executed via `scripts/test/s3vectors_dual_compat.py --driver aws-cli` |
| Deterministic Generator | `rustfs-s3vectors-splitmix64-v1` (seed `0x3557000920250715`) | Bit-exact across Rust (`compat_harness/datasets.rs`) and Python (`scripts/test/s3vectors_dual_compat.py`); golden 4x8D+64B SHA-256 `fcf300a8e3c1ec008a1c5dfd1a05eb324cdfc6a93d1dac72b5ff9aa41b88180f` |

## 2. Target-Specific Scope Differences (`issue_3557_comment.md` lines 7-10)

1. **Index Mode (`ENHANCED` only)**:
   - RustFS supports `ENHANCED` only; `PutVectorBucketDefaultIndexMode`, `UpdateIndexMode`, and `QueryVectors` specifying `CLASSIC` return `400 ValidationException`.
2. **Deferred Logging Operations**:
   - `PutVectorBucketLogging` and `GetVectorBucketLogging` are explicitly marked deferred and are not routed as active S3 Vectors operations.
3. **ARN Format**:
   - RustFS: `arn:aws:s3vectors:<region>::bucket/<bucket>` and `.../index/<index>` (empty account segment; internal physical bucket/table IDs never appear in public ARNs).
   - AWS: `arn:aws:s3vectors:<region>:<12-digit-account>:bucket/<bucket>` and `.../index/<index>`.
4. **Default Encryption**:
   - RustFS: Omitting `encryptionConfiguration` on `CreateVectorBucket` keeps the bucket unencrypted (`encryptionConfiguration` omitted in `GetVectorBucket`), and `CreateIndex` omitting `encryptionConfiguration` inherits the bucket's effective encryption (`None`, `AES256`, or `aws:kms` + `kmsKeyArn`).
   - AWS: Omitting `encryptionConfiguration` on `CreateVectorBucket` defaults to `{"sseType": "AES256"}`, which child indexes inherit.

## 3. `ListVectors` Pagination Boundary Samples (`list_vectors_pagination_samples.json`)

Generated deterministically by `vector_compat_list_vectors_boundary_samples_verify_metering_and_match_pr10_fixture` (`compat_harness/list_vectors_samples.rs`) and `scripts/test/s3vectors_dual_compat.py`.

### Local Verified Findings (Current RustFS Baseline)

- **Projection flags affect current 1 MiB page metering**:
  - Current `rustfs/src/vector/service.rs` accumulates `serde_json::to_vec(&ListOutputVector).len()` against `1,048,576` B (`1 MiB`).
  - On `ds_16x96k_over_1mib` (`16` records x `96,000` B non-filterable `"blob"`, `dimension = 256`, `maxResults = 1000`, `~1.55 MB` raw logical dataset):
    - `(None, None)`, `(false, false)`, and `(true, false)` return **1 page of 16 records** (`nextToken = None`).
    - `(false, true)` and `(true, true)` split into **2 pages (`[10, 6]` records)**: `vec-0000`..`vec-0009` on Page 1 (`nextToken = Some`), `vec-0010`..`vec-0015` on Page 2 (`nextToken = None`).
- **Single-byte boundary attribution (`1,048,575` B, `1,048,576` B, `1,048,577` B)**:
  - `1,048,575` B (`1 MiB - 1`, 16 records): Record `vec-0015` stays on **Page 1**, `nextToken = None`.
  - `1,048,576` B (`1 MiB` exact, 16 records): Inclusive `<= 1,048,576` keeps `vec-0015` on **Page 1**, `nextToken = None` (zero empty trailing page). When a 17th record `vec-0016` exists, Page 1 has 16 records (`nextToken = Some`) and Page 2 begins at `vec-0016` (`nextToken = None`).
  - `1,048,577` B (`1 MiB + 1`, 16 records): Record `vec-0015` overflows Page 1 and becomes `first_key` of **Page 2** (`[15, 1]` records).
  - Note for PR 10: A single valid S3 Vectors record has `key <= 4,096 B`, `dimension <= 4,096` floats, and `metadata <= 102,400 B` (`< 160 KiB` total), so a single valid record can never exceed `1 MiB` or `60 MB`.
- **Dynamic `maxResults` and Segmented Metering (`1`, `2`, `4`, `16` segments)**:
  - Changing `maxResults` mid-session (`3 -> 9 -> 1000`) is accepted and yields `[3, 9, 4]` records; changing `segmentCount`, `segmentIndex`, `returnData`, or `returnMetadata` with `nextToken` returns `400 ValidationException`.
  - Parallel segments (`segmentCount = 1, 2, 4, 16` over `36 x 96 KiB` = `~3.46 MiB`) meter bytes per-segment (skipped sibling rows are not charged), are pairwise disjoint, cover all 36 keys without omission, and omit `nextToken` on terminal pages.

### AWS Documented Contract & Pending Live Confirmation Probes for PR 10

`list_vectors_pagination_samples.json` (`pr10_sixty_mb_boundary_specs`) defines 4 exact 60 MB discriminating boundary probes (`98,089–98,092` B per record, summed individually because `seq` and `tier` vary in length, `dimension = 512`, `non_filterable_blob_bytes = 96,000`, `maxResults = 1000`):

1. `60mb-key-only-below-decimal-60mb` (`611` records = `59,933,898` B `< 60,000,000` B): 1-page baseline.
2. `60mb-key-only-crosses-decimal-60mb` (`612` records = `60,031,990` B `> 60,000,000` B, `< 62,914,560` B): discriminates decimal `60,000,000` B vs binary `60 MiB` (`62,914,560` B) and whether `returnData=false, returnMetadata=false` meters unprojected columns.
3. `60mib-key-only-crosses-binary-60mib` (`642` records = `62,974,740` B `> 62,914,560` B): crosses binary `60 MiB` within a single `maxResults = 1000` window.
4. `60mib-full-projection-16-segments` (`642` records, `segmentCount = 16`, `returnData = true, returnMetadata = true`): verifies 16-segment partition completeness and per-segment vs whole-table 60 MB metering.

## 4. Reproducing Locally and Against Live AWS

The live suites create temporary buckets and indexes. They record each successful create and attempt cleanup in dependency order even if a check fails. Inspect cleanup errors for resources that may need manual deletion. The default Rust tests use two local targets. Only an explicitly enabled live run measures AWS behavior.

```bash
# 1. Local RustFS SDK + SigV4 22-operation, authz/revocation/token-tampering, and ListVectors sample tests:
cargo test -p rustfs --lib vector_compat_

# 2. Export / refresh ListVectors pagination boundary fixture JSON:
RUSTFS_S3VECTORS_EXPORT_LIST_VECTORS_SAMPLES="$PWD/rustfs/src/app/vector_usecase/tests/fixtures/list_vectors_pagination_samples.json" \
  cargo test -p rustfs --lib vector_compat_list_vectors_boundary_samples_verify_metering_and_match_pr10_fixture

# 3. Dual-target (RustFS + Live AWS) execution in cargo test:
RUSTFS_S3VECTORS_COMPAT_LIVE_AWS=1 \
RUSTFS_S3VECTORS_COMPAT_AWS_REGION=us-east-1 \
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \
  cargo test -p rustfs --lib vector_compat_

# 4. Python Boto3 / AWS CLI / SigV4 dual-target runner:
python3 scripts/test/test_s3vectors_dual_compat.py
python3 scripts/test/s3vectors_dual_compat.py --self-test
python3 scripts/test/s3vectors_dual_compat.py --target rustfs --driver aws-cli --rustfs-binary target/debug/rustfs
python3 scripts/test/s3vectors_dual_compat.py --target dual --driver boto3 --rustfs-endpoint http://127.0.0.1:9000 --aws-region us-east-1 --list-vectors-profile all --output-json /tmp/s3vectors-dual-report.json
```
