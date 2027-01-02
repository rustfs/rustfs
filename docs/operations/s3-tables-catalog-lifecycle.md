# S3 Tables Catalog Lifecycle

**Use this when:** rolling out Iceberg metadata retention, enabling or disabling an object-backed table catalog, cleaning up metadata left by deleted empty tables, diagnosing catalog registration reads, or recovering an interrupted table rename.
**Source of truth:** `crates/table-iceberg/src/maintenance/post_commit_cleanup.rs`, `rustfs/src/admin/handlers/table_catalog/config.rs`, `crates/table-catalog/src/store/cleanup.rs`, and `crates/table-catalog/src/store/registration_cache.rs`.

## Roll Out Iceberg Metadata Retention

Leave `RUSTFS_TABLE_CATALOG_METADATA_LOG_RETENTION_FLEET_CONFIRMED` at its default of `false` during a rolling upgrade. Table properties alone do not enable automatic trimming. Set the flag to `true` on all nodes only after all serving nodes, maintenance workers and rollback targets support [metadata retention records](../architecture/compat-cleanup-register.md). Older releases can reject commit fingerprints or fail to replay a trimmed commit.

With the flag enabled, catalog-generated metadata retains the newest `write.metadata.previous-versions-max` history entries (default 100, minimum 1). Check the new head's `metadata-log` after the next commit. Trimming leaves old files in place by default. To request best-effort deletion of files dropped by future commits, set the table property `write.metadata.delete-after-commit.enabled` to `true`. The committing principal needs `s3:GetObject` and `s3:DeleteObject` on those files. Post-commit deletion is bounded inline best-effort per commit. Remaining files, including those skipped due to transient errors, fall back to periodic table metadata maintenance GC according to its configuration and retention protections. Protected or still referenced metadata can remain.

Commit receipts written before the fleet switch can require their original base and target metadata to distinguish a retry from a conflicting update. Both inline cleanup and periodic maintenance protect these files even after they leave the metadata log. Inline cleanup defers to periodic maintenance when the commit inventory exceeds 128 entries.

Turning the fleet flag off stops new retention writes and inline post-commit deletes. The flag cannot restore deleted files or remove persisted commit fingerprints.

## Disable A Table Catalog

Use `GET /iceberg/v1/buckets/{warehouse}` to inspect the table-bucket configuration. A signed `DELETE /iceberg/v1/buckets/{warehouse}` disables an empty catalog with `admin:SetTableBucket`; the `/_iceberg/v1` alias accepts the same request. Ordinary disablement and re-enablement preserve table metadata and object data.

Delete tables and namespaces through the catalog APIs before disabling. Active namespaces, retained catalog resources, active renames, and unfinished recovery operations block disablement. Do not manually delete internal metadata to bypass these checks. Review the bucket lifecycle configuration: disabling table protection allows existing object expiration rules to apply again.

The server persists an inactive catalog entry before clearing the bucket marker. If marker publication fails, retry the same DELETE; object protection remains until publication succeeds. A subsequent PUT explicitly enables the bucket again, while stale requests cannot reactivate an inactive entry. Re-enable disabled catalogs before rolling back to a version that does not recognize inactive entries.

## Enable A Table Catalog

A signed `PUT /iceberg/v1/buckets/{warehouse}`, or creating a table bucket, turns a bucket into a table bucket. The server records the catalog entry as enabling and then publishes the table marker, so from then on every write into the bucket is a table-bucket write. The catalog entry becomes active only after every server has confirmed, through a bucket metadata reload, that the ordinary writes it admitted before it saw the marker have finished.

If a server does not confirm within the 5 s reload deadline, or, once `RUSTFS_TABLE_BUCKET_WRITE_GATE_FLEET_CONFIRMED` is set, an ordinary write runs past the object lock acquire timeout, `PUT /iceberg/v1/buckets/{warehouse}` returns `202 Accepted` with `enablement-pending: true`, and creating a table bucket succeeds with the bucket pending. The reserved catalog prefix is already protected, while reads and writes of other objects keep working. Namespace, table, view and import requests return `503 ServiceUnavailable`, and listing or loading them finds nothing, until enablement finishes. The server finishes enablement in the background as soon as the earlier writes have completed or failed and every server responds, retrying with backoff while a server is unreachable, and a restarted server resumes it. To cancel a pending enablement, disable the bucket without `cleanup=true`; cleanup, deleting the table bucket and an S3 `DeleteBucket` all refuse a pending enablement. The catalog entry becomes active only once every server has confirmed its reload and the table-bucket publication fence, taken exclusively, shows that no fenced ordinary write is left.

While enablement is pending, backup import, object preparation and restore return `409 Conflict`. Warehouse index backfill waits for an active catalog. After a restart, a retired catalog whose bucket still has the table marker goes through the same write drain before reactivation. A completed disablement without a marker stays disabled. Retry an interrupted delete or disablement if the bucket should remain offline.

By default, ordinary-bucket writes still take the table-bucket publication fence, as releases before the pending enablement did, so a server of either release can enable a table bucket safely; enablement then waits for those writes before it publishes the marker and fails with `503 ServiceUnavailable` when one runs past the object lock acquire timeout. Enablement still waits for every server to confirm its reload in either mode, so while a server is unreachable a newly enabled bucket stays pending until it returns. Set `RUSTFS_TABLE_BUCKET_WRITE_GATE_FLEET_CONFIRMED=true` on every server only after every serving server runs a release with pending enablement: ordinary-bucket writes then take only a node-local gate instead of a cluster-wide lock round. With the setting on, an older server enabling a table bucket would not wait for writes admitted by upgraded servers. Older servers reject an enabling catalog entry, so their requests for that bucket fail until enablement finishes. Before rolling back to such a release, turn the setting off on every server and finish or cancel every pending enablement: an older server cannot read, use or disable a bucket whose catalog entry is still enabling.

## Purge a managed Iceberg table

An ordinary drop keeps table files. To remove the committed files as part of a drop, enable `PURGE_REQUESTED=true` when attaching the DuckDB Iceberg REST catalog, or set `purgeRequested=true` on the Iceberg REST drop request. Use this only for managed tables whose data can be permanently removed. Upgrade every writer and confirm `RUSTFS_TABLE_CATALOG_PUBLICATION_FENCE_FLEET_CONFIRMED=true` across the fleet first. The caller needs permission to drop the table, read its metadata and manifests, and delete each owned object. When using an `Idempotency-Key`, reuse it after an interruption. RustFS persists the table identity before it deletes data. A pending request cannot be applied to another table created under the same name during the receipt lifetime.

The catalog verifies ownership and unversioned object identities before recording a pending purge. The table name remains reserved during cleanup. If cleanup stops, retry the explicit purge with the same request identity. Replacements, conflicting ownership, versioned objects, or incomplete graph evidence require investigation. Do not remove the catalog entry manually. A successful purge leaves unrelated objects and uncommitted uploads in place. After all tables and namespaces are removed, check the bucket for those files before disabling table storage.

## Clean Up Deleted Empty Tables

`DELETE /iceberg/v1/buckets/{warehouse}?cleanup=true` removes recognized metadata and internal records left by deleted empty tables, then disables the catalog. After removing an active table entry, ordinary table deletion reclaims its maintenance configuration, commit logs and idempotency receipts. It preserves Iceberg data and metadata files. Bucket cleanup can reclaim the same internal records left by older releases or interrupted drops, along with maintenance job reports for deleted tables. A retained table entry or a queued or running maintenance job blocks cleanup.

Complete the upgrade across all serving nodes and set `RUSTFS_TABLE_CATALOG_PUBLICATION_FENCE_FLEET_CONFIRMED=true` before cleanup. Delete the empty tables and namespaces through catalog APIs. The cleanup principal needs `admin:SetTableBucket` and `s3:GetObject`/`s3:DeleteObject` permissions for the target metadata objects. Omitting `cleanup` or setting it to `false` keeps ordinary disablement; repeated or invalid values are rejected.

Cleanup accepts only recognized empty-table metadata in the default managed warehouse. Active resources, snapshots and other data references, user objects, object versions, incomplete multipart uploads, corrupt or unknown metadata, and unfinished catalog operations block cleanup. The server validates the complete plan and all object permissions before deletion. Persisted restore barriers and legacy catalog control state also block cleanup until recovery resolves them.

If a storage operation fails, retry the same request. The server checks remaining objects again and retains table-bucket protection until cleanup and catalog disablement complete. It does not create a separate cleanup task file. After a successful response with `enabled: false`, delete the empty bucket through the normal S3 `DeleteBucket` operation.

## Registration Reads

Registration checks table-ID uniqueness and warehouse-directory overlap using existing catalog and warehouse-index records. Each registration obtains a complete authoritative inventory under the publication and catalog control guards. Inventory records must satisfy the same metadata commit checks as ordinary catalog reads; an incomplete or failed inventory rejects registration.

Each server keeps a bounded memory cache of validated ownership records. Reuse requires the same object identity and ETag in the current inventory. New or changed records are read and validated again; eviction and restarts cause additional reads. The cache is automatic, requires no configuration or new stored objects, and is isolated by application context.

Registration still enumerates namespace and warehouse-index prefixes, so enumeration grows with catalog size. Cache hits reduce object-body reads and JSON parsing. A hit reuses previously validated content without reading the current body again to prove physical readability. Conditional writes, rollback, and lock-loss fencing continue to control publication; the cache does not synchronize writers that bypass those guards.

Existing catalog, Iceberg metadata, and Console/client request formats remain unchanged. See the [S3 Tables support matrix](../architecture/s3-tables-support-matrix.md) for supported API boundaries.

## Interrupted Table Renames

Every server starts rename recovery once its own application context is ready, including embedded servers. This runs independently of `RUSTFS_TABLE_MAINTENANCE_SCHEDULER_ENABLED`. Recovery scans up to 32 bucket directories per pass, skips their child objects, and admits at most four recoveries concurrently. Passes are separated by five seconds plus jitter; failed buckets retry with exponential delays from 10 seconds up to five minutes. Larger catalogs may need multiple passes. These intervals do not guarantee a recovery deadline while storage or locks remain unavailable.

Recovery resumes the rename referenced by the bucket's `active_rename_id` through the same restore fence, publication locks, conditional writes, and state validation used by `RenameTable`. Reads remain fenced until finalization completes. Missing or invalid intent records retain the fence and produce `table_catalog_rename_recovery` warnings; preserve those records and collect the warnings for investigation. Shutdown stops new admissions and drains started recoveries.

A completed rename preserves the table UUID, warehouse location, and metadata location. Dropping the empty source namespace removes its namespace record and retains valid `DELETED` table/view records. Active objects, pending states, child namespaces, unreadable records, and active rename fences still prevent namespace deletion. Namespace deletion does not remove metadata or data files referenced by the destination table.
