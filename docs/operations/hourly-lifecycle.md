# Hourly lifecycle expiration

Use hourly lifecycle rules to expire short-lived objects such as GitLab Runner caches. RustFS calculates the deadline as the object's last modification time plus the rule's duration. An overwrite starts a new lifetime. The scanner schedules eligible objects for asynchronous deletion, so actual reclamation can lag behind the deadline.

```sh
rc bucket lifecycle rule add local/runner-cache --prefix cache/ --expiry-hours 6
rc bucket lifecycle rule list local/runner-cache --include-hourly
```

In Console, select **Hours** under current-version expiration. Rules can filter by key prefix, tags, and object size. Versioned buckets use their existing current-version expiration behavior, which typically leaves a delete marker and retains the historical version. Apply a noncurrent-version rule when those versions also need to be reclaimed.

Buckets opted in to `RUSTFS_LOCKLESS_CACHE_BUCKETS` retain the concurrent write and delete semantics of that mode. Use the normal bucket mode for a cache that rewrites keys and relies on serialization with lifecycle deletion.

## Managing hourly rules

Use a current `rc` alias for the S3 endpoint and its private management address. Select the hourly scope explicitly. Reading requires `s3:GetLifecycleConfiguration` and writing requires `s3:PutLifecycleConfiguration` on the target bucket.

List the current rules before adding a rule that expires objects under `cache/` after six hours. Use an isolated bucket for this example. Review the prefix and retention requirements before applying it.

```bash
rc ilm rule list local/photos --scope hourly --admin-endpoint "$MANAGEMENT_URL"
rc ilm rule add local/photos --scope hourly --admin-endpoint "$MANAGEMENT_URL" --prefix cache/ --expiry-hours 6
rc ilm rule list local/photos --scope hourly --admin-endpoint "$MANAGEMENT_URL"
```

V5 stores the complete hourly rule set with an `etag`. If another writer changes the revision, re-read the rules and review the proposed change again. An empty replacement clears the hourly rules.

The standard S3 `?lifecycle` API manages the standard rules for the same bucket. RustFS evaluates both configurations and applies the existing priority of eligible expirations and transitions. `x-amz-expiration` reports the predicted expiration deadline for current objects.

Hourly rule size boundaries use nonnegative JSON integers through `9007199254740991`, which the HTTP API, CLI, and Console can round-trip exactly.

## Upgrade and site replication

Upgrade all nodes in a site before writing hourly rules. An unreachable or incompatible peer causes hourly configuration writes to return `409 HourlyLifecycleUnavailable`. Each site's hourly rules are configured locally. When downgrading to a RustFS version without support, its scanners stop evaluating these rules. The independent hourly configuration is retained and becomes active again on a supported version.
