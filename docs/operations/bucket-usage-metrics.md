# Bucket usage metrics

Use these metrics to collect logical bucket usage through the OpenTelemetry pipeline. Cluster totals and supplementary bucket gauges share one cached scanner usage read per cluster tick. The separate bucket collector reads on its own interval. Both collectors read cached quota limits in batches and bound concurrent metadata reads for buckets missing from the cache. Exporting metrics needs neither object enumeration nor an inline scan.

## Export and query

Configure the RustFS nodes with an OTLP/HTTP destination and a stable cluster ID:

```bash
RUSTFS_OBS_ENDPOINT=http://otel-collector:4318
RUSTFS_OBS_METRICS_EXPORT_ENABLED=true
OTEL_RESOURCE_ATTRIBUTES=rustfs.cluster.id=production-a
```

Append the cluster ID to any existing resource attributes. The shipped
[Collector configuration](../../.docker/observability/otel-collector-config.yaml)
receives OTLP and exposes Prometheus samples on port 8889; its
`resource_to_telemetry_conversion` promotes the cluster ID to
`rustfs_cluster_id`. Prometheus scrapes the Collector. See
[storage metrics](storage-metrics.md#configure-the-pipeline) for pipeline setup
and resource identity.

The following existing gauges carry a `bucket` label:

| Metric | Meaning |
|---|---|
| `rustfs_cluster_usage_buckets_total_bytes` | Logical scanner bytes across retained object versions, including noncurrent versions; excludes delete-marker bytes. |
| `rustfs_cluster_usage_buckets_objects_count` | Scanner object-entry/key count, separate from version and delete-marker counts. |
| `rustfs_cluster_usage_buckets_versions_count` | Scanner count of object versions, including delete markers. |
| `rustfs_cluster_usage_buckets_delete_markers_count` | Scanner count of delete markers. |

Logical usage differs from physical drive usage, which includes erasure-coding
overhead and can differ because of compression or remote tiering. Object-entry
count can include keys with only noncurrent versions or delete markers, so it
need not equal the number of currently visible objects from `ListObjectsV2`.

For monitoring, query all buckets in one cluster:

```promql
max by (rustfs_cluster_id, job, bucket) (
  rustfs_cluster_usage_buckets_total_bytes{rustfs_cluster_id="production-a"}
)
```

```promql
max by (rustfs_cluster_id, job, bucket) (
  rustfs_cluster_usage_buckets_objects_count{rustfs_cluster_id="production-a"}
)
```

Each reporting node exports the whole cluster's logical usage. Summing those
copies would multiply the result by the node count. Keep cluster identity when
grouping: independent clusters can share both a job and a bucket name. The
bundled Bucket Size and Bucket Objects panels use the selected **Storage
cluster** and deduplicate that cluster's reporting nodes.

Nodes can briefly observe different snapshots. `max` is useful for dashboards
but can retain an older, larger value after deletes. For a consistent accounting
observation, select one reporting node for both bytes and object count:

```promql
rustfs_cluster_usage_buckets_total_bytes{
  rustfs_cluster_id="production-a", service_instance_id="node1:9000"
}
```

Use the same selector with `rustfs_cluster_usage_buckets_objects_count`, and
check the promoted `service_instance_id` in your Collector output. These
floating-point, periodic gauges are usage observations, not an exact billing
ledger or a transactional view of writes and deletes.

## Freshness and missing values

Usage collection runs on `RUSTFS_METRICS_CLUSTER_INTERVAL_SEC` (60 seconds by
default), independently of the OTLP export interval
`RUSTFS_OBS_METER_INTERVAL` (30 seconds by default). The separate bucket
collector defaults to 300 seconds. Neither interval forces a scanner cycle.

Check these gauges on the same reporting node as the bucket values:

- `rustfs_cluster_usage_objects_since_last_update_seconds`: age of the
  persisted usage snapshot when it was collected. A bucket cleanup can advance
  the timestamp; it is not necessarily the age of a full object rescan.
- `rustfs_cluster_usage_objects_snapshot_converged`: `1` for a converged
  snapshot, `0` when convergence is not confirmed, including observational or
  unknown state. Complete observations can still supply usage during sustained writes.

The separate bucket collector publishes `rustfs_bucket_usage_objects_total` and `rustfs_bucket_usage_usage_bytes` for buckets with measurements, including validated observational values from the cached admin view. It collects `rustfs_bucket_usage_quota_bytes` independently. A missing measurement is omitted. A measured empty bucket exports zero bytes and zero objects.

Cluster totals and the supplementary bucket usage gauges can use an observational snapshot when a complete live topology listing matches its scanner source set and bucket names, with a usable scanner generation for every source. The convergence gauge is 0 for that view. The publication age applies to the snapshot as a whole, and individual bucket measurements can be older. See [scanner usage provenance](scanner-usage-statistics.md#bucket-value-provenance).

A temporary collection failure preserves the last valid export snapshot.
RustFS stops exporting that snapshot once collection stalls beyond three times
the larger collection/export interval. Deleted bucket series receive bounded
zero tombstones and then stop being exported after a valid updated snapshot.
The Collector can retain the last sample after export stops; the shipped
configuration uses a five-minute `metric_expiration`. Prometheus history also
retains past samples.

If metrics are absent, first check OTLP connectivity and metrics export enablement, then the scanner leader's `GET /rustfs/admin/v3/scanner/status` and the admin usage snapshot. Check that the scanner has published measurements for the buckets you are querying. The scanner publication and cache path is shared with the Console's usage display.

## Remote tier inventory and transition metrics

When at least one remote tier is configured, RustFS exports six OpenTelemetry gauges aligned with `GET /rustfs/admin/v3/tier-stats` (see [tier stats contract](../architecture/tier-stats-contract.md)) from the same cached scanner usage snapshot and local 24-hour transition ring:

| Metric | Labels | Scope | Admin API mapping (`GET /rustfs/admin/v3/tier-stats`) |
|---|---|---|---|
| `rustfs_tier_inventory_bytes` | `tier`, `tier_type` | Cluster-wide snapshot | `tiers[].inventory.totalSize` |
| `rustfs_tier_inventory_objects_count` | `tier`, `tier_type` | Cluster-wide snapshot | `tiers[].inventory.numObjects` |
| `rustfs_tier_inventory_versions_count` | `tier`, `tier_type` | Cluster-wide snapshot | `tiers[].inventory.numVersions` |
| `rustfs_tier_inventory_accounted` | *(none)* | Cluster-wide snapshot | `1` when `inventory.status == "accounted"`, else `0` |
| `rustfs_tier_transitions_last24h_bytes` | `tier`, `tier_type` | Node-local rolling 24h | Node contribution to `tiers[].transitionsLast24h.totalSize` |
| `rustfs_tier_transitions_last24h_objects_count` | `tier`, `tier_type` | Node-local rolling 24h | Node contribution to `tiers[].transitionsLast24h.numObjects` |

### How bucket usage, local disk capacity, and cold-tier inventory relate

- **Bucket logical usage** (`rustfs_cluster_usage_buckets_total_bytes`) counts logical bytes across retained versions in the bucket, including versions transitioned to remote tiers (excluding delete markers and erasure-coding overhead).
- **Remote tier inventory** (`rustfs_tier_inventory_bytes`) is the subset of logical bytes currently accounted on a configured remote tier. It excludes local storage classes (`STANDARD`, `REDUCED_REDUNDANCY`) and does not reconcile the entire remote bucket's physical billing total outside RustFS accounting.
- **Local physical or usable disk capacity** reflects data stored on local cluster drives (including erasure-coding parity and compression) and excludes object payloads already transitioned to remote tiers.

### Querying remote tier gauges

Because every node exports the same cluster-wide inventory snapshot, deduplicate reporting nodes instead of summing them, and guard queries with `rustfs_tier_inventory_accounted == 1`:

```promql
max by (rustfs_cluster_id, tier, tier_type) (
  rustfs_tier_inventory_bytes{rustfs_cluster_id="production-a"}
) and on (rustfs_cluster_id) (
  max by (rustfs_cluster_id) (rustfs_tier_inventory_accounted{rustfs_cluster_id="production-a"}) == 1
)
```

Because each node exports only its own committed transitions from the rolling 24-hour ring (aged forward to the current UTC hour), sum across reporting nodes for the cluster total:

```promql
sum by (rustfs_cluster_id, tier, tier_type) (
  rustfs_tier_transitions_last24h_bytes{rustfs_cluster_id="production-a"}
)
```

When `inventory.status` is `not-accounted` or `unavailable`, or when a newly configured tier has not yet appeared in the scanner snapshot, RustFS omits `rustfs_tier_inventory_{bytes,objects_count,versions_count}` rather than publishing `0`. When no remote tiers are configured, none of these six gauges are exported.

## Regression checks

The SDK test uses the production bucket collector and an actual OpenTelemetry
reader to verify two populated buckets, a confirmed-empty bucket, decreasing
usage, and removal from subsequent exports:

```bash
RUSTUP_TOOLCHAIN=stable cargo test -p rustfs-obs actual_sdk_exports_bucket_size_and_object_count_as_current_gauges --lib
```

The tier SDK regression test verifies accounted remote-tier inventory, decreasing values, tier removal, and withdrawal of inventory gauges when the snapshot becomes unaccounted:

```bash
RUSTUP_TOOLCHAIN=stable cargo test -p rustfs-obs actual_sdk_exports_tier_inventory_and_transitions_without_fabricating_zeros --lib
```

The PromQL fixture checks same-name buckets in separate clusters and multiple
reporting nodes. Run it from `.docker/observability/tests`:

```bash
promtool test rules bucket-usage.test.yml
```
