# S3 Express directory buckets

## Runtime controls

Use the same values on every storage node. For Kubernetes, set the container
environment through the deployment configuration. These settings do not
create storage pools or move existing data.

| Variable | Meaning | Example |
|---|---|---|
| `RUSTFS_ZONE_ID` | Assigns a single Availability Zone to all configured pools when `RUSTFS_ZONES` is empty. | `use1-az1` |
| `RUSTFS_ZONES` | A nonempty value takes precedence. Pool indices start at zero. Use either an AZ per list of pools or one AZ assignment per pool. | `use1-az1=0,1;use1-az2=2` or `pool0=use1-az1,pool1=use1-az1,pool2=use1-az2` |
| `RUSTFS_ACCOUNT_ID` | Identifies the account used for directory resource ARNs and control requests. Set the deployment's 12-digit account ID explicitly. An unset or blank value falls back to the development default `123456789012`. | `111122223333` |
| `RUSTFS_S3EXPRESS_MEMORY_BUDGET_BYTES` | Aggregate per-node byte budget for buffered S3 Express uploads, copies, and segment reads (`64 MiB` to `64 GiB`). Defaults to 25% of host RAM clamped to `[512 MiB, 8 GiB]`; excess concurrency returns `HTTP 503 SlowDown`. | `2147483648` |
| `RUSTFS_S3EXPRESS_SEALED_PAGES` | Experimental packing of small encrypted append segments. Only the exact value `1` enables writing packed pages. The default is off. | `1` |

A bare AZ in `RUSTFS_ZONES` also covers every pool. AZ identifiers contain
3 to 32 lowercase ASCII letters, digits or hyphens. Leading, trailing and
consecutive hyphens are invalid. Quote a semicolon-separated mapping when
passing it through a shell. A malformed nonempty mapping, conflicting
assignments and out-of-range indices fail validation. Without either zone
setting, pools have no assigned AZ. The Express writer probe, recovery worker,
lifecycle and inventory tasks stay inactive. A configured account ID alone does
not place data.

Before adding a pool, review the zone mapping against the proposed topology.
Keep the account and placement stable across restarts. See the
[persistence contract](../architecture/s3-express-persistence.md) for the
first upgrade of an older checkpoint and the limitations on pool retirement.

## Before enabling writes

- Directory writes require Unix storage nodes. Set `RUSTFS_ZONE_ID` for a
  single zone or `RUSTFS_ZONES` for a pool mapping. Use the same mapping on
  every peer. Distributed writes require a current directory writer v8
  capability proof from all remote peers, even with sealed pages disabled.
  The separate cross-pool v7 capability cannot authorize directory writes.
- For AES256, configure a default KMS key or supply the same
  `RUSTFS_SSE_S3_MASTER_KEY` on each node through the deployment's secret
  manager. The local provider expects 32 bytes encoded as base64. New writes
  need a working key provider. Explicit SSE-KMS requires KMS and the requested
  key. Preserve each wrapping key for as long as any segment needs it.
- Test a small write, append and read through different nodes, then restart
  one node and compare the returned bytes. Repeat with multipart data before
  routing client traffic to the cluster.

## Upgrading an experimental deployment

Before leaving v7, pause directory writes and let the original fleet finish
its outstanding work. Drain readers and keep the v7 maintenance process
running until `gc_queue` is empty. Even a successful v7 append can leave a
reservation for the next request. A nonempty legacy queue blocks **all**
v8 checkpoint writes. Never edit the queue or remove segments manually.

Check a consistent, unmodified offline export of the v7 checkpoint outside
`.rustfs.sys`. The read-only example accepts a regular `.json` file up to
64 MiB. From the repository root, run

```sh
cargo run --locked -p rustfs-s3express --example check_upgrade -- --offline-v7 /path/to/copy.json
```

Resolve any `BLOCKED_*` result before cutover. Even exit code 0 means
`REVIEW_REQUIRED`. Verify the authoritative revision, referenced files,
pool identities, key recovery and backups separately. Stop old writers
before enabling v8. The first v8 checkpoint omits a field required by v7.
Disabling sealed pages cannot restore v7 compatibility.

Keep the original pool order and zone assignments during the first upgrade.
An old snapshot can identify pools by position. A successful metadata commit
records their member identities. Verify existing reads and the bindings before
changing pool topology. A pool containing directory data or active bindings
cannot be decommissioned automatically.

Legacy segments still depend on the original credential-derived key. Keep
that material available until all such objects have been fully rewritten and
verified, including results of outstanding multipart uploads. Appending or
renaming preserves old segments. Changing the root credentials alone cannot
recover old ciphertext. New wrapped segments are independent of that legacy
key. Keep a recoverable backup before changing either keys or pool layout.

## Handling interrupted operations

A timeout or HTTP 503 can occur after publication. Check HEAD, the expected
length and the returned data before retrying an append. Check ListParts for
an interrupted upload. Use the original offset and request conditions on a
retry. Do not manually remove segment files, pending records or snapshots.

An operation that has published a replacement may still be waiting for
readers or for confirmation from **every disk** in the original erasure
set. During that interval, reads and mutations of affected keys and listings
covering them can return HTTP 503. An unfiltered bucket listing can be
affected by a single pending name.

Restore disk availability, free space, the original pool bindings and the
writer proof. Recovery checks recorded operations at startup, on observed
disk, topology or writer capability recovery, and on jittered exponential
backoff (`2s` up to `30s`) while `directory_operations` remains non-empty.
Cancellation also triggers bounded retries for the affected operation IDs.
Check logs for `Directory operation requires recovery` and
`Directory operation has no confirmed outcome`. Verify the result before
retrying the client operation. There is no unindexed orphan scanner.

## Operational limits

- Segment placement follows the bucket's zone. The metadata snapshot and the
  global commit lock still use shared system storage. This configuration
  does not provide independent metadata availability per zone.
- GET streams in order and can read up to three small, locally wrapped
  segments concurrently. A range can require reading an entire page and
  decrypting an entire segment. Budget memory for concurrent transfers,
  including buffered uploads and copies.
- Scheduled inventory supports gzip-compressed CSV. ORC, Parquet and explicit
  SSE-KMS inventory output are unsupported.

## Inventory delivery

For a general-purpose destination use its S3 bucket ARN. RustFS also accepts
the source directory's own full S3 Express ARN. A different directory, a
different account or region, or a directory name presented as an ordinary
bucket ARN is rejected. Use a dedicated output prefix. The entire output key
must fit within 1,024 UTF-8 bytes, including the generated file name.

Allow the service principal `s3express.amazonaws.com` to perform
`s3:PutObject` on the output prefix. For delivery to the source directory,
use its full directory ARN followed by `/prefix/*` as the resource.
Restrict the source account and source ARN. Saving the configuration alone
does not confirm delivery. Check for the compressed CSV, Hive symlink,
manifest checksum and manifest. Directory self-delivery commits the four
objects and the delivery record together. Existing keys prevent publication.
Failed deliveries remain pending for the next maintenance cycle.

## Long append streams

Use a client that refreshes the five-minute Express session during long runs.
A session expiring before the next request does not imply the object reached
the 10,000-part limit. Check the object length and part count before resuming.


## Append indexes and recovery

At a boundary of 64 eligible segments, the following append can publish a
page and its new payload together. By default the page indexes the original
segments. Those segments continue to occupy space in their original pools.

With `RUSTFS_S3EXPRESS_SEALED_PAGES=1`, locally wrapped AES256 segments
without bucket keys can share a data page. The process needs all 64 matching
ciphertext frames in its cache, and the entire encoded page must fit in
32 KiB. KMS wrapping, a cold cache, requests spread over multiple nodes or a
larger group can leave the original segments in place. Packing preserves
logical part numbers and the 10,000-part limit. Turning the switch off leaves
previously written pages readable by v8.

Preserve pages, payloads and the checkpoint together. A read that needs a
missing or inconsistent page fails. Monitor both free space and inode usage
during sustained appends. The new page and the original segments coexist
until the operation confirms removal. The root checkpoint grows with the
number of pages, active objects and unfinished operations.

## Boto3 with a custom endpoint

For a custom endpoint, use a bucket management client with
`Config(s3={"disable_s3_express_session_auth": True})` for bucket creation, listing,
HeadBucket and deletion. Use a separate S3 client with the default SDK signing
configuration for object operations. This lets the SDK request and refresh a
directory session after the bucket exists. Avoid forcing a generic signing version
on the data client. Applications issuing requests directly must refresh their
five-minute sessions during a long sequence of appends.
