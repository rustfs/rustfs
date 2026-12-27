# Rolling out S3 compatibility checks

Upgrade the servers with the existing settings first. Leave [`RUSTFS_S3_STRICT_CHECKS`](../../crates/config/README.md#s3-compatibility-during-upgrades) unset for the compatibility baseline. Record the previous value on every node. Each option takes effect at startup and changes request handling without rewriting stored keys or replication targets.

## Find clients that still use old signatures

Enable metrics export to the [OTLP collector](../../.docker/observability/README.md). Give every node in a cluster the [same cluster ID](storage-metrics.md#configure-the-pipeline) and use a different ID for each cluster. Preserve any other resource attributes when applying these example settings.

```bash
export RUSTFS_OBS_METRICS_EXPORT_ENABLED=true
export OTEL_RESOURCE_ATTRIBUTES=rustfs.cluster.id=production-a
```

The bundled Collector uses `resource_constant_labels` to export resource attributes. Validate the config with your Collector before restarting it. Check that each node exports fresh samples. The [Prometheus recording rule](../../.docker/observability/prometheus-rules/rustfs-dashboard.yml) requires a nonempty `rustfs_cluster_id` and computes the rate per series before combining nodes.

First query `rustfs_s3_legacy_signing_total` without a label filter. On an isolated deployment with the checks off, sign one request per node using that node's endpoint and an empty region. Send the requests and query again after the next scrape. Verify that a counter appears or increases for each node and that `rustfs_cluster_id` matches the cluster. The recording rule excludes samples missing that label.

Query the five-minute rate of legacy signing exceptions per second, replacing `production-a` with your cluster ID.

```promql
rustfs:s3_legacy_signing:rate5m{rustfs_cluster_id="production-a"}
```

Inspect the raw counter over the rollout window as well. A single observation can create a series whose first sample is already positive. The rate needs at least two samples and can stay at zero after that first request.

```promql
rustfs_s3_legacy_signing_total{rustfs_cluster_id="production-a"}
```

Only verified requests reaching authorization can increment these counters. One request can match multiple exceptions. Inspect each kind separately. Run infrequent clients and scheduled jobs before drawing conclusions. A missing series, a quiet counter or a restart cannot tell you whether unused links, forms or historical keys are safe.

| Check | Signal before switching | What to verify on an isolated deployment |
| --- | --- | --- |
| `region` | `empty_region_header`, `empty_region_query`, `empty_region_form` | Configure each client with a nonempty region. Exercise custom regions, replication in both directions and retry after a destination restart. Replace outstanding empty-region URLs and forms or wait for their actual expiry. |
| `catalog-service` | `catalog_s3` grouped by `prefix` | Use `s3tables` for both `/iceberg/v1` and `/_iceberg/v1`. Create a table, commit and reopen it through each prefix. Verify data-file access still uses `s3` and test expired temporary credentials. |
| `payload-sha256` | `base64_payload` | Check writes independently of catalog signing. Keep this option off for Trino 477 Iceberg writers. A successful catalog read can miss a Base64 payload digest on a write. Test the separate Base64 checksum header as well. |

## Check historical keys separately

Keep `paths` optional. Signing counters cannot detect path changes. Inventory the actual bucket domains, proxy rewrites and versioned keys. [S3 preserves repeated slashes](https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sig-v4-header-based-auth.html). RustFS already returns `400 InvalidArgument` for GET and PUT on `a//b` with the default settings. Turning `paths` off does not restore access to that key. Never rewrite it as `a/b`. Check leading slashes separately. For example, a client that can write `/a/b` with the defaults will receive `InvalidArgument` with `paths` enabled.

Preserve the signed `Host` header and the original request URI. For example, in an Nginx `location /` with no rewrites, use `proxy_set_header Host $http_host;` and [`proxy_pass http://rustfs;`](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_pass). Adding a trailing slash to the upstream URL makes Nginx replace the matching part of the normalized URI. A signed request for `a//b` can then fail with `SignatureDoesNotMatch`.

Test through the client-facing proxy and directly against a disposable deployment. Record the status of each request. For accessible keys such as `a/b` and the literal `a%2Fb` (sent as `a%252Fb`), compare bytes, permissions and version IDs. Exercise paginated listings, copy and multi-delete. A rejected operation must leave neighboring keys untouched. Keep the previous setting if an existing key becomes unreachable or resolves to a different object.

## Roll out and roll back

1. Test one option at a time, then the intended combination. Keep all nodes serving the same test traffic on identical settings. Use fresh test buckets and retain the baseline objects through the restart.
2. Match the server settings in [auto-testing](https://github.com/rustfs/auto-testing). Run S3C-1409, S3C-1411 and S3C-1412 through the RustFS launcher or pass `--verify-rustfs-defaults` to `scripts/s3_compat_regressions.py`. Run TBL-103 and TBL-106 against both catalog prefixes to check Base64 writes, the signing service and temporary credential expiry. Check application writes and replication backlog in addition to response codes.
3. Roll out only the options that passed. If clients lose access, writes fail or replication stalls, restore the previous list and restart the affected nodes. Recheck old and newly written versions and confirm replication catches up before resuming the rollout.
