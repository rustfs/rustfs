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

A bare AZ in `RUSTFS_ZONES` also covers every pool. AZ identifiers contain
3 to 32 lowercase ASCII letters, digits or hyphens. Leading, trailing and
consecutive hyphens are invalid. Quote a semicolon-separated mapping when
passing it through a shell. A malformed nonempty mapping, conflicting
assignments and out-of-range indices fail validation. Without either zone
setting, pools have no assigned AZ and periodic Express maintenance is
inactive. A configured account ID alone does not place data.

Before adding a pool, review the zone mapping against the proposed topology.
Keep the account and placement stable across restarts. See the
[persistence contract](../architecture/s3-express-persistence.md) for the
first upgrade of an older checkpoint and the limitations on pool retirement.

## Before enabling writes

- Use the same zone mapping on all nodes. Set `RUSTFS_ZONE_ID` for a single zone
  or `RUSTFS_ZONES` for a pool mapping. Ensure that every peer advertises
  directory writer protocol v7 before enabling traffic. Keep older binaries offline
  once new segment metadata has been written.
- For AES256, configure a default KMS key or supply the same
  `RUSTFS_SSE_S3_MASTER_KEY` on each node through the deployment's secret
  manager. The local provider expects 32 bytes encoded as base64. New writes
  need a working key provider. Explicit SSE-KMS requires KMS and the requested
  key. Preserve each wrapping key for as long as any segment needs it.
- Test a small write, append and read through different nodes, then restart
  one node and compare the returned bytes. Repeat with multipart data before
  routing client traffic to the cluster.

## Upgrading an experimental deployment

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
Reclamation retries after readers release their locks and storage recovers.

## Operational limits

- Segment placement follows the bucket's zone. The metadata snapshot and the
  global commit lock still use shared system storage. This configuration
  does not provide independent metadata availability per zone.
- GET streams one segment at a time. A range can require decrypting an entire
  segment. Budget memory for concurrent transfers, including buffered uploads
  and copies.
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

Every 64 eligible physical segments can be indexed by an immutable page on the next
append. The data remains in its original pools. The index and the following payload
share one durable reservation and publish together. Readers check the page digest,
object identity and extents before using it. A missing or inconsistent index prevents
serving an incomplete object. Preserve the index files along with their data during
backups and restores. The first paged checkpoint cannot be read by v6 nodes.
Do not roll a v6 binary back into a cluster containing paged checkpoints.

The root checkpoint still grows with the number of pages, active objects and queued
cleanup work. Monitor free space in the data volume during sustained append traffic,
including the interval before trash collection. Never remove page files manually.

## Boto3 with a custom endpoint

For a custom endpoint, use a bucket management client with
`Config(s3={"disable_s3_express_session_auth": True})` for bucket creation, listing,
HeadBucket and deletion. Use a separate S3 client with the default SDK signing
configuration for object operations. This lets the SDK request and refresh a
directory session after the bucket exists. Avoid forcing a generic signing version
on the data client. Applications issuing requests directly must refresh their
five-minute sessions during a long sequence of appends.
