# Object data cache

The object data cache keeps whole object bodies in memory on each node, so a repeated GET of the same object version skips the erasure read, bitrot verification and decode. It is off by default. This page covers how to enable and size it, which requests it serves, how to read its metrics, and when not to use it. For filling the cache from PUT bodies, see [fill on PUT](object-data-cache-fill-on-put.md).

## Enabling

All settings are environment variables read once at startup; change them and restart the node to apply.

| Variable | Default | Meaning |
|---|---|---|
| `RUSTFS_OBJECT_DATA_CACHE_ENABLE` | unset | `true` without a mode selects `fill_buffered_only`. `false` disables the cache even when a mode is set. |
| `RUSTFS_OBJECT_DATA_CACHE_MODE` | `disabled` | One of `disabled`, `hit_only`, `fill_buffered_only`, `fill_materialize_enabled`. Case-insensitive; `-` is accepted for `_`, and `off` or `none` mean `disabled`. An unknown value leaves the cache disabled. |
| `RUSTFS_OBJECT_DATA_CACHE_MAX_BYTES` | `0` | Cache capacity in bytes. `0` derives it from `MAX_MEMORY_PERCENT`. An explicit value is used as given: the 10% and 64 GiB caps on the derived capacity do not apply. |
| `RUSTFS_OBJECT_DATA_CACHE_MAX_MEMORY_PERCENT` | `5` | Percent of effective memory used when `MAX_BYTES` is `0`; must then be 1 to 100. The derived capacity is capped at 10% of memory and 64 GiB. Effective memory honors a container (cgroup) limit. |
| `RUSTFS_OBJECT_DATA_CACHE_MAX_ENTRY_BYTES` | `1048576` (1 MiB) | Largest body that can be cached. 1 to 4294963199 bytes (`u32::MAX` minus a 4096-byte entry overhead), and the capacity must hold one such entry plus the 4096-byte overhead. |
| `RUSTFS_OBJECT_DATA_CACHE_TTL_SECS` | `60` | Entry lifetime. 1 second to 30 days. |
| `RUSTFS_OBJECT_DATA_CACHE_TIME_TO_IDLE_SECS` | `30` | An entry not read for this long expires. 1 second to 30 days. An entry expires at whichever of TTL and idle time comes first, so a value above the TTL has no effect (a warning is logged). |
| `RUSTFS_OBJECT_DATA_CACHE_MIN_FREE_MEMORY_PERCENT` | `20` | Fills pause while free memory is below this percent. 0 to 100; `0` turns the check off. |
| `RUSTFS_OBJECT_DATA_CACHE_FILL_CONCURRENCY_PER_CPU` | `1` | Concurrent fills per CPU. At least `1`. |
| `RUSTFS_OBJECT_DATA_CACHE_FILL_CONCURRENCY_MAX` | `32` | Upper bound on concurrent fills. At least `1` and at least `FILL_CONCURRENCY_PER_CPU`. |
| `RUSTFS_OBJECT_DATA_CACHE_IDENTITY_KEYS_MAX` | `16` | Cached entries kept per object name, across versions. At least `2`. |
| `RUSTFS_OBJECT_DATA_CACHE_FILL_ON_PUT` | `false` | See [fill on PUT](object-data-cache-fill-on-put.md). |

A malformed number, or a combination that fails validation, disables the whole cache and logs a warning naming the problem; the node does not start with defaults you did not choose. `RUSTFS_OBJECT_CACHE_ENABLE` and `RUSTFS_OBJECT_CACHE_TTL_SECS` are not recognized and only produce a warning.

A minimal setup that caches objects up to 8 MiB in a 4 GiB cache:

```bash
RUSTFS_OBJECT_DATA_CACHE_MODE=fill_materialize_enabled
RUSTFS_OBJECT_DATA_CACHE_MAX_BYTES=4294967296
RUSTFS_OBJECT_DATA_CACHE_MAX_ENTRY_BYTES=8388608
```

## Modes

- `disabled`: no lookups, no fills.
- `hit_only`: lookups only. Nothing ever fills the cache, so on its own it keeps a 0% hit rate; it exists as a downgrade target. A warning is logged when it is selected.
- `fill_buffered_only`: fills only from GET bodies the read path already buffers in memory. Those are whole-object GETs up to `RUSTFS_OBJECT_SEEK_SUPPORT_THRESHOLD` (default 10 MiB, never above 64 MiB), and the threshold shrinks under high request concurrency. No extra copy is made.
- `fill_materialize_enabled`: on an eligible miss, the GET may read the whole body into memory, serve it and insert it. Concurrent GETs of the same cold object on the same node can share that single read; nodes do not coordinate. Bodies up to `MAX_ENTRY_BYTES` are eligible. When the memory reservation for the body cannot be taken, the GET falls back to a normal read without filling. When more than 2048 GETs wait on one cold object, or more than 8192 on the node, further GETs fail with `SlowDown` (503) instead of queueing.

In every mode other than `fill_materialize_enabled`, the fill limit is also capped by the in-memory GET buffer limit above. When `MAX_ENTRY_BYTES` is larger than that limit, a warning is logged and bodies above the limit are planned as too large. In every fill mode, a fill can still be skipped by the free-memory check or the fill-concurrency limit; the GET is then served without caching. A GET that waits on another request's cold read past its deadline fails with a timeout error rather than falling back.

## What is cached

Only full-object GETs are served from the cache. The following requests and objects bypass it and take their normal read path:

- requests with a `Range` header or a `partNumber`;
- objects stored with server-side encryption (SSE-S3, SSE-KMS, SSE-C);
- transitioned (remote tier) objects, delete markers and empty objects;
- version-only or metadata-only object info, and objects without an ETag;
- bodies larger than `MAX_ENTRY_BYTES` or the mode's fill limit.

Every GET, hit or miss, first resolves the object's current metadata, and the cache key includes the resolved version and its write identity. A GET for a newer version therefore cannot be served an entry cached for an older body, on any node. Writes, deletes and lifecycle expiry on the local node also drop the object's entries. Stale entries on other nodes stay until they expire or are evicted; in a versioned bucket, a GET that names an older version ID can still hit that version's entry, which holds that version's bytes.

## Observing the cache

RustFS does not serve a Prometheus scrape endpoint. These metrics are exported over OTLP (`/v1/metrics`) with the rest of the server telemetry; the names below are as they appear in Prometheus behind an OpenTelemetry Collector, as described in [storage metrics](storage-metrics.md). Every series in the first table carries a `backend` label; the other labels are listed per metric.

| Metric | Labels | Use |
|---|---|---|
| `rustfs_object_data_cache_plan_total` | `mode`, `decision` (`cacheable`, `skip`), `reason`, `size_class` | Eligibility of GETs that reach the cache planner. `reason="too_large"` means the body exceeds `MAX_ENTRY_BYTES` or the mode's fill limit, or the entry (body plus key) would not fit in the whole cache capacity. Requests excluded by the rules in [What is cached](#what-is-cached) are not counted. A `disabled` decision exists in the code, but a disabled cache returns before the planner, so it is not emitted on the GET path. |
| `rustfs_object_data_cache_lookup_total` | `mode`, `result` (`hit`, `miss`, `skip_disabled`, `skip_not_cacheable`), `size_class` | Hit rate: `hit / (hit + miss)`. |
| `rustfs_object_data_cache_fill_total` | `mode`, `result`, `size_class` | Fill outcomes. Includes results where this request did no fill of its own, such as `joined_inflight`. `skipped_memory_pressure` or `skipped_fill_concurrency` mean fills are being refused. Outcomes that never submitted a body (for example `skipped_by_mode`, `skipped_size_mismatch`, `joined_inflight`) appear only here, not in the bytes or duration metrics. |
| `rustfs_object_data_cache_fill_bytes_total` | `mode`, `result`, `size_class` | Bytes submitted to fills. Only outcomes with a non-zero size are added. |
| `rustfs_object_data_cache_fill_duration_seconds` | `mode`, `result`, `size_class` | Fill latency histogram, recorded only for outcomes that were timed. |
| `rustfs_object_data_cache_hit_bytes_total` | `mode`, `size_class` | Bytes served from memory. |
| `rustfs_object_data_cache_entries`, `rustfs_object_data_cache_weighted_bytes` | | Current entry count and approximate memory held. |
| `rustfs_object_data_cache_inflight_fills` | | Fills in progress. |
| `rustfs_object_data_cache_invalidations_total` | `reason`, `outcome` (`removed`, `noop`) | Invalidation attempts after writes, deletes, expiry or a manual flush, including no-op attempts for objects that were not cached. It counts operations, not removed entries. |
| `rustfs_object_data_cache_memory_pressure_total` | | Fills skipped because free memory was below `MIN_FREE_MEMORY_PERCENT`. |

The GET path also publishes two gauges without labels, the drive-read permits currently held by cold-fill reads: `rustfs_object_data_cache_cold_fill_producer_disk_permits` (the request that reads the body) and `rustfs_object_data_cache_cold_fill_follower_disk_permits` (requests in the waiting role of a cold fill).

Two admin endpoints act on the node that receives the request:

- `GET /rustfs/admin/v3/object-data-cache/stats` (requires `admin:ServerInfo`) returns `mode`, `disabled`, `entries`, `peak_entries`, `max_entries`, `lookups`, `hits`, `fills`, `invalidations`, `inflight_fills`, `singleflight_joins` and `memory_pressure_events`.
- `POST /rustfs/admin/v3/object-data-cache/flush` (requires `admin:ConfigUpdate`) drops entries. With no query it clears the cache; `?bucket=<b>` limits it to one bucket, and `?bucket=<b>&object=<o>` to one object.

## Security: access-timing side channel

A hit skips the drive read and decode, so it is usually faster than a miss. A principal allowed to read an object may therefore infer, from GET latency, whether the object's body is currently cached on the node that served the request, and from that, that it was recently read there. Network and storage load make a single measurement unreliable, but repeated probes can still separate the two. A cached body does not prove an earlier GET: with fill on PUT enabled, a write alone caches it. The authorization check for the exact object runs before the cache is consulted, so the channel only concerns objects the observer can already read. Keep the cache disabled where access patterns must stay confidential, such as a bucket that competing tenants can read.
