# Replication target account permissions

[中文](replication-target-permissions.zh-CN.md)

**Use this when:** you create the account whose credentials a replication source uses to write into a RustFS bucket (bucket replication target, `mc replicate add`, `set-remote-target`), or you migrate a replication setup from MinIO to RustFS.

**Source of truth:** `rustfs/src/storage/authorization_actions.rs` (`delete_object_authorize_action`), `rustfs/src/app/object/delete.rs` (replica delete authorization).

> [!IMPORTANT]
> **A RustFS replication target needs `s3:DeleteObjectVersion` in addition to the minimal replication policy that MinIO documents.** With MinIO's policy unchanged, objects and tags replicate, but replicated version deletes are refused on the target. When the source is MinIO, its delete markers are refused too. Grant the extra action when you create or migrate the target account.

## Why RustFS needs the extra action

A `DeleteObject` request that carries a `versionId` is authorized against `s3:DeleteObjectVersion`, following the AWS S3 rule. A replica delete is also checked against `s3:ReplicateDelete`. Both must be allowed.

MinIO checks the same request only against `s3:DeleteObject` and fails it only when `s3:DeleteObjectVersion` is explicitly denied, so MinIO's documented policy leaves the action out. RustFS keeps the AWS rule and does not widen versioned deletes for replication accounts.

Which replicated deletes carry a `versionId`:

| Source | Replicated operation | Request on the RustFS target | Required on the target |
| --- | --- | --- | --- |
| RustFS | Delete marker creation | `DELETE` without `versionId` | `s3:DeleteObject`, `s3:ReplicateDelete` |
| RustFS | Version delete, including removing a delete marker by its version | `DELETE ?versionId=…` | `s3:DeleteObjectVersion`, `s3:ReplicateDelete` |
| MinIO | Delete marker creation | `DELETE ?versionId=<marker version>` | `s3:DeleteObjectVersion`, `s3:ReplicateDelete` |
| MinIO | Version delete | `DELETE ?versionId=…` | `s3:DeleteObjectVersion`, `s3:ReplicateDelete` |

## Minimal target policy

Attach this policy to the account that the replication source uses for the RustFS target. It is MinIO's documented minimal replication policy plus `s3:DeleteObjectVersion` and `s3:ListBucketVersions`. RustFS lists the versions on the target when it catches up on a forced prefix delete that the target has missed. Narrow `Resource` to the target buckets when the account serves only replication.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetReplicationConfiguration",
        "s3:ListBucket",
        "s3:ListBucketMultipartUploads",
        "s3:ListBucketVersions",
        "s3:GetBucketLocation",
        "s3:GetBucketVersioning",
        "s3:GetBucketObjectLockConfiguration",
        "s3:GetEncryptionConfiguration"
      ],
      "Resource": ["arn:aws:s3:::*"]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetReplicationConfiguration",
        "s3:ReplicateTags",
        "s3:AbortMultipartUpload",
        "s3:GetObject",
        "s3:GetObjectVersion",
        "s3:GetObjectVersionTagging",
        "s3:PutObject",
        "s3:PutObjectRetention",
        "s3:PutBucketObjectLockConfiguration",
        "s3:PutObjectLegalHold",
        "s3:DeleteObject",
        "s3:DeleteObjectVersion",
        "s3:ReplicateObject",
        "s3:ReplicateDelete"
      ],
      "Resource": ["arn:aws:s3:::*"]
    }
  ]
}
```

`s3:GetEncryptionConfiguration` and `s3:PutEncryptionConfiguration` are accepted as aliases of `s3:GetBucketEncryption` and `s3:PutBucketEncryption`, so a policy copied from MinIO parses unchanged. A stored policy is read back with the RustFS spellings.

This policy has been verified end to end for plain objects, tagged objects, delete markers, and version deletes in both directions (MinIO source and RustFS source). Multipart objects, object lock operations (retention, legal hold, governance bypass), and encrypted objects under this exact policy have not been verified separately.

## Symptoms of a missing `s3:DeleteObjectVersion`

- Objects and tag changes reach the target, but deletes do not: the target keeps versions that the source deleted, and, with a MinIO source, deleted keys stay readable on the target.
- The delete replication status reported by the source is `FAILED`.
- RustFS source logs show `remove_object failed: AccessDenied`. A MinIO source logs `unable to replicate delete marker … Access Denied`.
- The target's server log has an `s3_authorization_denied` event with `reason=no_policy_allows_action` for `DeleteObjectVersionAction`.

Fix: add `s3:DeleteObjectVersion` to the target account's policy. Then compare the version listings of the source and target buckets: a delete that was refused before the change can remain missing on the target, and the leftover versions or delete markers may need to be removed there by hand.

## Related

- [Replication target check](replication-check.md): `GET /BUCKET?replication-check` exercises the version delete on each target and reports `AccessDenied` in its `VersionDelete` or `Cleanup` phase when this action is missing.
- [Site replication operations](site-replication-operations.md): site replication creates and manages its own service account, so this page does not apply to it.
