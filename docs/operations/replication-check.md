# Replication target check

**Use this when:** you are about to call, automate, or debug `GET /BUCKET?replication-check`, or need to explain why a `GET` wrote and deleted objects on a replication target.

**Source of truth:** `rustfs/src/admin/router.rs` (`REPLICATION_CHECK_PROBE_PREFIX`, `REPLICATION_CHECK_ERROR_MAX_BYTES`, the `replication-check` route handler).

`GET /BUCKET?replication-check` is a signed S3 extension that validates every replication target referenced by a bucket replication configuration.

## Active mutation warning

Despite using `GET`, this operation is **not read-only**. On each target it:

1. writes an 8-byte object under `.rustfs.sys/replication-check/<uuid>/<uuid>` (`REPLICATION_CHECK_PROBE_PREFIX`);
2. creates a replicated delete marker;
3. permanently deletes the probe object version; and
4. enumerates that exact probe key and attempts to delete every remaining object version and delete marker.

Obtain operator confirmation before sending the request. Probe keys use a reserved namespace and two independent random UUIDs. Before writing, the server verifies that no version or delete marker exists at the exact key, then uses an atomic `If-None-Match: *` write so it cannot overwrite a key created concurrently by an application.

## Response contract

The route returns HTTP 200 with JSON after all configured targets have been checked. `Status` is `FAILED` when any target or cleanup phase failed; successful target results remain present when another target fails.

```json
{
  "Status": "FAILED",
  "ActiveMutation": true,
  "MutationDescription": "Writes a probe object, creates a delete marker, deletes the probe version, and cleans up all probe artifacts on each target.",
  "ProbeNamespace": ".rustfs.sys/replication-check/",
  "Targets": [
    {
      "Arn": "arn:minio:replication::target",
      "Bucket": "replica",
      "Status": "FAILED",
      "Error": "probe cleanup failed: target delete object version check failed: AccessDenied",
      "Phases": {
        "Bucket": { "Status": "OK" },
        "Versioning": { "Status": "OK" },
        "ObjectLock": { "Status": "OK" },
        "Put": { "Status": "OK" },
        "VersionFidelity": { "Status": "OK" },
        "DeleteMarker": { "Status": "OK" },
        "VersionDelete": { "Status": "OK" },
        "Cleanup": {
          "Status": "FAILED",
          "Error": "target delete object version check failed: AccessDenied"
        }
      }
    }
  ]
}
```

| Field | Contract |
| --- | --- |
| `Phases.*.Status` | `OK`, `FAILED`, or `SKIPPED`. |
| `Error` | Single line, bounded to `REPLICATION_CHECK_ERROR_MAX_BYTES` (512 bytes); omits remote messages, endpoints, credentials, signatures, and authorization material. |
| `Cleanup` | A cleanup failure is always explicit; it is never reported as a successful check. |
| `Code` | Appears only on failures callers are expected to branch on (currently `BucketRemoteTargetVersionMismatch`). Go decoders ignore the unknown key. |

## VersionFidelity phase

`VersionFidelity` pins the version-identity contract on both write paths. The probe PUT carries a source version id (header plus `?versionId=` query, the exact shape live replication uses) and the target must answer with the same id; a second probe repeats the check through CreateMultipartUpload -> UploadPart -> CompleteMultipartUpload, where the target fixes the version at initiate and only reports it on completion. A target can adopt PutObject ids and still mint its own for multipart; the failure message names the path that drifted.

A target that mints its own version ids never answers to the source version id. The phase therefore fails with `"Code": "BucketRemoteTargetVersionMismatch"` and the target result is `FAILED`. Replication to such a target still converges: the replication worker records the id the target assigned to each object version on the source (the target-version ledger, internal metadata key `replication-target-version-<arn>`) and addresses version deletes, tag and Object Lock updates through it. The `DeleteMarker` and `VersionDelete` phases probe exactly that path — they address the id the target assigned to the probe object, not the source id — so on a drifting target they report whether ledger-addressed purges work against this endpoint, and cleanup removes the probe via the same id. They are `SKIPPED` only when the probe `Put` itself failed or reported no version id.

## Existing replica metadata

On the source management listener, call `GET /rustfs/admin/media/v5/replicaRepair` with the URL-encoded `bucket`, `key`, `sourceDeploymentId`, `sourceVersionId` and configured target `arn` to preview one named source version. Use the source deployment UUID from trusted inventory and sign the request with SigV4. The caller needs `admin:ReplicationDiff` for the source resource. RustFS reads the exact replica by the source id or a recorded target id, checks the version and content evidence, then compares the complete tag set and the checksum headers. The report includes CRC32, CRC32C, SHA1, SHA256, CRC64NVME, XXHASH3, XXHASH64, XXHASH128, SHA512, and additional-checksum MD5. A checksum value that resembles a legacy user metadata artifact remains a candidate for investigation. The report preserves same-name user metadata and distinguishes protocol differences from unavailable source or target evidence. A null `target_object_lock_active` means the available response did not establish the lock state.

For ordinary missing tags, preview the selection with `GET /rustfs/admin/v5/legacyReplicaMetadata` using `bucket` and an optional `prefix`. Review the count before sending its `planId` and `etag` to `POST /rustfs/admin/v5/legacyReplicaMetadata:repair`. Set `validateOnly` to `true` for validation. Applying the plan with `validateOnly` set to `false` can affect every selected version under that prefix. Retain the original `requestId` to recover the operation. This requires `admin:RepairReplicationMetadata` on the source. The configured target credential needs `s3:ReplicateTags` for the exact target object, and the target must support the RustFS replica-tag repair operation. The operation fills a missing tag set on a confirmed RustFS replica whose version id matches the source and whose source-authored tag clock is known. The receiver rechecks the target replica, ETag, missing tags, and a recorded target tag clock under the object write lock. An accepted result retains the source timestamp and the original version, body, checksum, retention, legal hold, and user metadata. The source reads back the exact target tag set before reporting `repaired`. The separate target route ensures an older node cannot process a repair attempt as a normal PUT. The per-version media read above only inspects the selected version. The original V3 preview and repair routes remain available for older callers.

Replicas on targets that assign version ids can be inspected through the ledger. Tag changes on those targets, conflicting or absent clocks, and existing differing tag sets require further evidence. An older source version may lack an authored tag timestamp.

## Repair from historical records

A beta.11 single PUT can send the same `x-amz-meta-crc32` header for a computed checksum and for a legitimate user field with the same value. The target stores the merged header as ordinary metadata. Its value, a copy of the wire request, and current source metadata cannot establish the field's origin. Beta.11 replicas can also lack a stored tag timestamp. In these cases an administrator can submit records for one version and one repair through `POST /rustfs/admin/media/v5/replicaRepair`. Use the exact query from the per-version preview and supply the original JSON evidence (up to 64 KiB) with the lowercase SHA-256 of the complete request body in `x-rustfs-replication-evidence-sha256`. Include this header in the SigV4 signed header list. The source requires `admin:RepairReplicationMetadata`. The configured target credential needs the same admin permission on the destination version's resource plus `s3:ReplicateTags` for `tags` or `s3:ReplicateObject` for `crc32`.

The `tags` repair uses `{"kind":"tags","source_tag_request_id":"…","source_tagging_timestamp":"…"}` and takes its timestamp from the actual authored source tag request. The `crc32` repair carries the Base64-encoded checksum of the unencrypted, uncompressed single PUT in `value`. In both checksum cases, trusted transfer records must establish that the replica stored the unexpected `crc32` user field. Use `target_receipt: "single_put_without_protocol_checksum"` for a PUT that carried no protocol checksum, or `target_receipt: "single_put_with_matching_protocol_crc32"` when the original destination receipt confirms the same full-object protocol CRC32.

| Evidence | Required fields and origin |
| --- | --- |
| Exact copy | `key`, `source_release` (`1.0.0-beta.11`), `body_size`, and `body_sha256` from the recorded full body. |
| Source and target | Both `source` and `target` objects carry `bucket`, `bucket_incarnation_id`, `version_id`, `data_dir`, `etag`, RFC3339 `object_mtime`, `user_metadata`, and `tags`. Record the complete stored user metadata and tag set immediately before the sender combines the fields for transport, and the corresponding stored fields on receipt at the target. `user_metadata` uses stored field names such as `crc32` and includes persisted metadata such as content headers. The separate fields carry ETag and tags. Exclude server-internal fields and replica status. A capture of `HeadObject` alone omits the data directory and may omit stored fields. For legacy buckets, tie the recorded old bucket to the current incarnation through a trusted migration or backup record. |
| Receipt continuity | `source_target_receipt_id` records the response to this source transfer. It must equal `target_receipt_id` and `target_last_category_write_id`. The latter is the last recorded write of the affected category on this exact target version. Verify continuity through the repair window. Pause competing target writes while checking the latest audit record and applying evidence. A write of the same value by an older server can leave identical metadata and the same data directory, so the stored object cannot detect a gap in those records. |

The receiver checks the full body SHA-256 and recomputes CRC32 for the checksum operation. It revalidates the exact data directory, the affected metadata category, replica status, and bucket incarnation under the destination write lock with authoritative Object Lock state. `tags` fills a missing set through the existing timestamp merge, including replicas without a persisted beta.11 tag clock. An existing tag set or newer target tag timestamp wins. `crc32` removes the proven user metadata artifact, preserving an existing matching protocol CRC32 or restoring it when the historical PUT omitted it. A recorded legitimate same-name source field, a different existing protocol checksum, active retention, or legal hold leaves the target untouched. A replica with both defects can use the same historical transfer record for separate repairs in either order when the receipt continuity independently holds for each category.

Each participating disk compares the exact version again under its metadata lease and changes only the authorized fields. The receiver validates a write quorum before starting the edit and confirms the resulting metadata on a write quorum before reporting success. Older receivers cannot apply the audit edit. The repair uses the existing metadata format.

For compatibility verification, seed two plaintext single-PUT fixtures on beta.11 with the same body and checksum. Give one fixture a legitimate same-name user field with the checksum value. Confirm both produce the same field at the target and only the proven artifact is removed. Verify both original receipt types, including preservation of the existing matching protocol checksum. Run a missing-tag fixture with no persisted clocks and exercise both repair orders on versions with both defects. Repeat with missing evidence, a later write in the affected metadata category, bucket recreation, active retention, and legal hold. Verify the local full body SHA-256 at each endpoint for the exact version, the protocol checksum and its full-object or composite type, the complete user metadata and tag set, the lock state, and the version and delete-marker counts. Replay each successful request and verify that it converges to the same state.

### Batch inventory and repair checkpoints

Use the Linux or macOS operator tool [legacy_replica_batch.py](../../scripts/legacy_replica_batch.py) with Python 3.10+ and botocore. Run it from a private controller directory and keep its SQLite checkpoint off cluster disks. Configure credentials through an AWS SDK profile or environment provider. The source credentials need `s3:ListBucketVersions`, `admin:ReplicationDiff`, and, for apply, `admin:RepairReplicationMetadata`. The configured target retains the per-version permissions described above.

```bash
python3 -m pip install botocore
python3 scripts/legacy_replica_batch.py --state ./replica-audit.sqlite preview \
    --endpoint https://source.example --admin-endpoint https://source-admin.example \
    --source-deployment-id "$SOURCE_DEPLOYMENT_ID" --bucket records --prefix archive/ \
    --arn "$REPLICATION_ARN" --receipts ./trusted-receipts.jsonl --max-pages 10
python3 scripts/legacy_replica_batch.py --state ./replica-audit.sqlite report > replica-audit.jsonl
python3 scripts/legacy_replica_batch.py --state ./replica-audit.sqlite apply --limit 50
```

Preview lists source versions and delete markers page by page using both version markers. It uses the existing single-version preview for precise source and destination identities and property evidence. A completed page and its cursor commit together. Repeat the preview command to continue after the page limit or an interruption. Preview works without receipts for inventory only. Each line of the optional receipt file is one complete evidence object from the previous section, with one receipt per key, source version, and repair category. Keep the original receipt snapshots private. The checkpoint pins the endpoint, region, source bucket, prefix, target ARN, and imported receipt bytes. Start a new state file when changing that scope or adding receipts.

New jobs require both `--admin-endpoint` and `--source-deployment-id`. The S3 origin serves version listings only. All checks and repairs use the explicit V5 management origin. The batch verifies the UUID at the S3 listing and the management listener before recording the binding. Subsequent listings and management requests carry the expected deployment UUID. The management check uses `GET /rustfs/admin/media/v5/replicaRepair` with `bucket`, `key`, `sourceDeploymentId` and `verifySource=true`, and expects HTTP 204. An unavailable V5 endpoint stops the job without probing an older protocol.

For an unbound checkpoint, including a job that previously used a shared listener, confirm the original source deployment UUID against operational records and explicitly bind its management origin before resuming. A checkpoint with an existing verified binding keeps it. Upgrade the source listeners to a version that supports deployment checks first. The verification uses the stored S3 address, bucket and prefix. It authorizes the management check against an object under that prefix, or the prefix itself when the listing is empty. The binding preserves the original job scope, cursor, inventory, receipt bytes and repair statuses. To change a verified management address, use the same command with the original deployment UUID.

```bash
python3 scripts/legacy_replica_batch.py --state ./replica-audit.sqlite bind-admin \
    --admin-endpoint https://source-admin.example --source-deployment-id "$SOURCE_DEPLOYMENT_ID"
```

For an independent bucket replication target, register the receiving management origin with `options.adminEndpoint` in the Admin v5 save-rule request. Supply the target credentials again when adding or changing that origin. The receiver must support the deployment check on its S3 and management listeners. Its replication credentials need `s3:GetBucketVersioning` for that check. Management HTTPS uses system trust and the configured `RUSTFS_TLS_PATH` CA bundles, independently of the target's S3 TLS settings. The original target S3 origin continues to serve object replication, reads and repair inspection. An empty value clears the management binding. Register it again after a target import or a connection change from the legacy target API.

Review the JSON Lines report before applying. It includes version IDs, proposed actions, checksum and tag differences, object lock observations, and versions that require evidence or manual review. Rows with a recorded target UUID may be eligible when the configured source ledger and the audited receipt identify the same target version. Older RustFS targets may reject mapped repairs. Opaque version IDs and targets without the RustFS in-place operation remain reportable without creating a replacement version.

Apply works only after preview has reached the end of the source inventory. Each explicit invocation processes up to its limit. The tool persists an in-progress record before each request and sends the original signed evidence. The receiver rechecks the bucket incarnation, version identity, affected category, locks, and payload against that evidence. After an interruption or lost reply, the next apply first inspects the original version and checks its target mapping. It skips a completed repair and submits the original evidence again only if the same action is still eligible. A verified action is skipped on subsequent executions. Source HTTP 401 or 403 stops the invocation and preserves the incomplete page or action for a later run with valid credentials. A disconnected or incomplete response leaves the action retryable. Exit status 2 means at least one attempted action remains retryable. Check the report for pending actions, conflicts, missing evidence, protection, and unsupported targets. Keep competing writes paused across inventory, review and apply, as required to establish receipt continuity.

The default limit is five requests per second, configurable with `--rate`. Each checksum or tag repair can read one full copy at the source and one at the target. The report totals payload bytes per copy for each action status, including separate operations on the same version. Preview uses listing and metadata reads, and the tool does not transfer an object's body through the controller. Reports contain object names and versions. The checkpoint also contains original receipts and requires owner-only file permissions.
