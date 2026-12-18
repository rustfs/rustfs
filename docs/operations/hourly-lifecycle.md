# Hourly lifecycle expiration

Use hourly lifecycle rules to expire short-lived objects such as GitLab Runner caches. RustFS calculates the deadline as the object's last modification time plus the rule's duration. An overwrite starts a new lifetime. The scanner schedules eligible objects for asynchronous deletion, so actual reclamation can lag behind the deadline.

```sh
rc bucket lifecycle rule add local/runner-cache --prefix cache/ --expiry-hours 6
rc bucket lifecycle rule list local/runner-cache --include-hourly
```

In Console, select **Hours** under current-version expiration. Rules can filter by key prefix, tags, and object size. Versioned buckets use their existing current-version expiration behavior, which typically leaves a delete marker and retains the historical version. Apply a noncurrent-version rule when those versions also need to be reclaimed.

Buckets opted in to `RUSTFS_LOCKLESS_CACHE_BUCKETS` retain the concurrent write and delete semantics of that mode. Use the normal bucket mode for a cache that rewrites keys and relies on serialization with lifecycle deletion.

## API

Use `GET` and `PUT` requests with a SigV4 `Authorization` header on `/rustfs/admin/v4/buckets/{bucket}/lifecycle/hourly`. The target bucket requires `s3:GetLifecycleConfiguration` for GET and `s3:PutLifecycleConfiguration` for PUT. A GET returns `version`, `revision`, and `rules`, with the revision also supplied as `ETag`.

To replace the hourly configuration, send that ETag as `If-Match` and sign it along with the JSON body's SHA-256. Submit the full set of hourly rules. Use an empty `rules` array to clear the hourly configuration. A concurrent update returns `412 Precondition Failed`. Read the latest configuration before retrying.

```json
{
  "version": 1,
  "rules": [
    {
      "id": "runner-cache",
      "status": "Enabled",
      "hours": 6,
      "filter": { "prefix": "cache/" }
    }
  ]
}
```

The standard S3 `?lifecycle` API manages the standard rules for the same bucket. RustFS evaluates both configurations and applies the existing priority of eligible expirations and transitions. `x-amz-expiration` reports the predicted expiration deadline for current objects.

Hourly rule size boundaries use nonnegative JSON integers through `9007199254740991`, which the HTTP API, CLI, and Console can round-trip exactly.

## Upgrade and site replication

Upgrade all nodes in a site before writing hourly rules. An unreachable or incompatible peer causes hourly configuration writes to return `409 HourlyLifecycleUnavailable`. Each site's hourly rules are configured locally. When downgrading to a RustFS version without support, its scanners stop evaluating these rules. The independent hourly configuration is retained and becomes active again on a supported version.
