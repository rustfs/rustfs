# 复制目标账号的权限

[English](replication-target-permissions.md)

**适用场景：** 为复制源站创建写入 RustFS 桶所用的账号时（桶复制目标、`mc replicate add`、`set-remote-target`），或者把复制配置从 MinIO 迁移到 RustFS 时。

**事实来源：** `rustfs/src/storage/authorization_actions.rs`（`delete_object_authorize_action`）、`rustfs/src/app/object/delete.rs`（副本删除的鉴权）。

> [!IMPORTANT]
> **RustFS 作复制目标时，目标账号除了 MinIO 文档给出的最小复制策略，还需要 `s3:DeleteObjectVersion`。** 原样使用 MinIO 的策略时，对象和标签能复制，但复制过来的按版本删除会被目标端拒绝；源站是 MinIO 时，删除标记也会被拒绝。创建或迁移目标账号时请一并授予这个动作。

## 为什么需要多一个动作

带 `versionId` 的 `DeleteObject` 按 AWS S3 的规则要求 `s3:DeleteObjectVersion`。副本删除还会另外检查 `s3:ReplicateDelete`，两者都要被允许。

MinIO 对同一请求只检查 `s3:DeleteObject`，只在 `s3:DeleteObjectVersion` 被显式拒绝时才拒绝，所以 MinIO 文档的策略里没有这个动作。RustFS 保持 AWS 的规则，不为复制账号放宽按版本删除。

哪些复制删除带 `versionId`：

| 源站 | 复制的操作 | 到达 RustFS 目标端的请求 | 目标端需要的动作 |
| --- | --- | --- | --- |
| RustFS | 创建删除标记 | 不带 `versionId` 的 `DELETE` | `s3:DeleteObject`、`s3:ReplicateDelete` |
| RustFS | 按版本删除（包括按版本号移除删除标记） | `DELETE ?versionId=…` | `s3:DeleteObjectVersion`、`s3:ReplicateDelete` |
| MinIO | 创建删除标记 | `DELETE ?versionId=<标记版本号>` | `s3:DeleteObjectVersion`、`s3:ReplicateDelete` |
| MinIO | 按版本删除 | `DELETE ?versionId=…` | `s3:DeleteObjectVersion`、`s3:ReplicateDelete` |

## 最小目标策略

把下面的策略挂到复制源站访问 RustFS 目标所用的账号上。它是 MinIO 文档的最小复制策略加上 `s3:DeleteObjectVersion` 和 `s3:ListBucketVersions`。目标错过一次前缀强制删除后，RustFS 补删时要列出目标上的版本。如果这个账号只用于复制，把 `Resource` 收窄到目标桶。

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

`s3:GetEncryptionConfiguration`、`s3:PutEncryptionConfiguration` 作为 `s3:GetBucketEncryption`、`s3:PutBucketEncryption` 的别名被接受，所以从 MinIO 复制过来的策略可以原样解析。已保存的策略读回时显示 RustFS 的拼写。

这份策略已经端到端验证过普通对象、带标签对象、删除标记和按版本删除，两个方向（MinIO 作源、RustFS 作源）都验证过。多段对象、对象锁操作（保留期、legal hold、绕过 governance 的删除）以及加密对象，没有在这份策略下单独验证。

## 缺少 `s3:DeleteObjectVersion` 时的症状

- 对象和标签变更能到达目标端，删除到不了：源站已删除的版本在目标端还在；源站是 MinIO 时，已删除的键在目标端仍然可读。
- 源站报告的删除复制状态是 `FAILED`。
- RustFS 源站日志出现 `remove_object failed: AccessDenied`；MinIO 源站日志出现 `unable to replicate delete marker … Access Denied`。
- 目标端服务日志里有 `s3_authorization_denied` 事件，`reason=no_policy_allows_action`，动作为 `DeleteObjectVersionAction`。

处理：给目标账号的策略加上 `s3:DeleteObjectVersion`。然后对比源桶和目标桶的版本列表：改策略之前被拒绝的删除，可能一直没有到达目标端，目标端多出来的版本或删除标记可能需要手工删除。

## 相关文档

- [复制目标检查](replication-check.md)：`GET /BUCKET?replication-check` 会在每个目标上执行按版本删除；缺少这个动作时，它的 `VersionDelete` 或 `Cleanup` 阶段会报告 `AccessDenied`。
- [站点复制运维](site-replication-operations.md)：站点复制自己创建并管理服务账号，本文不适用于站点复制。
