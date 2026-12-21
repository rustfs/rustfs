# Audit Entries for Authorization Denials

**Use this when:** you consume the audit stream and need to know which authorization denials appear in it, how many, and how to tune the limit.
**Source of truth:** `rustfs/src/storage/denial_audit.rs` (`DenialAuditor`, `DenialRateLimiter`), `rustfs/src/storage/authorization/decision.rs` (`DenialContext`), `crates/config/src/constants/env.rs` (`ENV_AUDIT_DENIAL_RATE`, `ENV_AUDIT_DENIAL_ANONYMOUS_RATE`).

With audit enabled (`RUSTFS_AUDIT_ENABLE=true`), a request refused by the authorization layer produces an audit entry in addition to the `s3_authorization_denied` log event. The S3 response is unchanged: a bare `Access Denied`.

## Entry shape

| Field | Value |
| --- | --- |
| `event` | `audit:S3:Operation` |
| `api.name` | the refused action, for example `s3:PutObject` |
| `api.bucket`, `api.object` | the request's bucket and object (the object is omitted for a bulk entry) |
| `api.status`, `api.statusCode` | `failure`, `403` |
| `accessKey` | the caller's access key, absent for an anonymous caller |
| `error` | `Access Denied` |
| `tags.denialReason` | the internal reason, for example `iam_explicit_deny`, `bucket_policy_explicit_deny`, `no_policy_allows_action` |
| `tags.deniedKeys` | bulk entries only: how many keys of a DeleteObjects request were refused for the action in `api.name` |
| `tags.suppressedDenials` | present when denials were dropped by the rate limit since the previous entry |

## What is not audited

- Probe denials that callers treat as an expected filter outcome (the per-bucket ListBuckets fallback and per-object metadata permission collection).
- A DeleteObjects request audits its refused keys as one entry per denied action (for example `s3:DeleteObject`, `s3:GetObject`, `s3:BypassGovernanceRetention`) with `tags.deniedKeys`, not one entry per key.
- Denials that are later overridden, such as an implicit IAM deny followed by a bucket policy allow.

## Rate limit

A caller can cause denials at will, so the number of entries is bounded by process-wide token buckets. Authenticated callers are keyed by durable principal: the credential's `parent_user` when present (STS sessions and service accounts share that user's bucket), otherwise the access key. Up to 1024 principal buckets are retained with least-recently-used eviction, and every denial refreshes the principal's recency; an authenticated caller with no usable principal key falls back to one shared authenticated class bucket. Each bucket's burst equals its per-second rate.

Every authenticated admission also spends a token from a process-wide authenticated cap of `8 × RUSTFS_AUDIT_DENIAL_RATE` entries per second (default `400`), with the same burst, so rotating principals or evicting their buckets cannot multiply the total rate. A new principal only emits while the shared cap has a token and retains its suppressed count only in a free bucket slot, so a burst of fresh keys cannot churn the retained buckets. Anonymous callers share one class bucket, independent of the authenticated path.

| Variable | Default | Meaning |
| --- | --- | --- |
| `RUSTFS_AUDIT_DENIAL_RATE` | `50` | Entries per second for each authenticated principal; the aggregate authenticated cap is 8 times this value. `0` turns denial entries off for authenticated callers. |
| `RUSTFS_AUDIT_DENIAL_ANONYMOUS_RATE` | `5` | Entries per second for anonymous callers. `0` turns denial entries off for them. |

Denials dropped by the limit are counted per bucket, and the count is reported in `tags.suppressedDenials` on the next entry from that bucket that is let through. A denial dropped by the aggregate authenticated cap is counted on the denied principal's bucket when it is retained. The limit is per process, not per node group. A noisy authenticated principal spends at most its own rate from the shared cap, so it cannot exhaust another principal's per-principal budget. Evicting an inactive principal after 1024 more recently active principals resets that principal's suppressed count.
