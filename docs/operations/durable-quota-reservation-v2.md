# Durable quota reservation protocol v2

**Use this when:** operating durable hard quotas, upgrading quota-enabled clusters, or diagnosing quota writes during a node outage.

Protocol v2 is an opt-in hard-quota protocol for distributed deployments. It
keeps the quota limit authoritative in one allocator ledger while moving
request reservations into sixteen independently locked shard ledgers.

## State and invariants

The allocator ledger contains the bucket incarnation, quota revision, limit,
monotonic generation, and durable credit grants. A grant belongs to exactly
one shard and is never larger than the remaining quota at the allocator write
that issued it. A shard ledger contains the same incarnation/revision, the
allocator generation it adopted, its grants, accounted usage, and pending
reservations.

The safety invariant is:

```text
sum(shard grant amounts) <= quota_limit
shard.accounted_usage <= sum(shard grant amounts)
```

`accounted_usage` includes committed bytes and pending positive reservation growth. An abort removes pending growth. A commit removes the pending record because its growth is already accounted. Before releasing a commit-started orphan's precharged bytes, recovery revokes and drains the orphan's object publication and then reconciles the shard against its objects.

## Locking and fencing

The v2 lock order is:

```text
caller object/upload -> metadata transaction -> operation lock -> allocator
read lock -> shard write lock
```

Credit refill keeps the operation lock, releases the shared allocator and shard locks, then acquires the exclusive allocator lock before reloading the requester shard. The refill may lock donor shards while it holds the exclusive allocator lock. Allocator and shard mutations are fenced before persistence. Allocator and shard paths include the bucket incarnation and quota revision, so a quota change starts a new epoch after an exact bucket bootstrap instead of reusing old grants.

## Crash and replay behavior

Allocator grants are durable before a shard can adopt them. If a process exits
after the allocator write but before the shard write, the next shard writer
adopts the grant by ID. If a process exits after a shard reservation, the
operation lock probe can reclaim reservations and marks `commit_started`
entries for exact shard reconciliation, preventing a crash window from
releasing credit for an object that may already be durable.
Repeated commit/abort operations are keyed by the operation ID and expected
reservation fields; mismatches fail closed.

When reclaiming a whole grant, the allocator first clears any bootstrap usage metadata for the affected durable donor shards. The donor records are then saved with less credit and enough remaining credit to cover their full accounted usage. The allocator publishes the returned and newly assigned credit together. Before that publication, restarting readers can re-adopt the donor's old grants. After publication, they adopt only the retained grants. Bootstrap splits recorded usage into grants that can be returned whole after a shrink, even if later writes spend all unissued credit. The initial allocator record can describe a populated shard before that shard is materialized. An empty requester receives regular credit only after its shard record is durable. The refill itself does not create a requester ledger on denial. A subsequent recount can materialize a shard with nonzero bootstrap usage.

## Mixed-version rollout

`reservation_protocol: 2` is serialized with `reservation_quota`. A node that
does not understand v2 must reject the configuration rather than treating it
as the legacy snapshot protocol. Initial activation requires every configured
node to advertise sharded quota support in the fleet capability probe. The
generic cross-pool fence capability alone does not authorize activation.
After activation, keep the on-disk protocol and use a binary that supports
it when replacing a node. The allocator and shard ledgers are tied to the
bucket incarnation and the quota configuration revision.

The default `BucketQuota::new` remains protocol v1. When an administrator edits a limit without specifying a protocol, the update preserves the protocol recorded in the bucket's metadata, including v2 after automatic migration.

## Availability and fence protocol upgrades

Both reservation protocols use the same write-availability rules. Setting a
durable quota still requires the existing whole-fleet capability proof. Once
configured, a quota write does not require that proof to remain live. It needs
the namespace locks, authoritative bucket configuration, quota ledger, and
object mutation fences to satisfy their respective quorums. A failed node
therefore does not stop quota writes when those quorums remain available.

Object fences use the target erasure set's write quorum. Ledger, allocator,
and shard fencing retains the existing per-pool set checks. An unavailable
set that owns required quota state can still block a write even if its object
data set is healthy; a majority of nodes across the whole cluster is not a
substitute for these quorums.

Participating disks must also agree with the coordinator's configured
pool/set/disk topology. The dedicated quota RPCs authenticate that topology
identity and reject a different layout, including a different pool order.
An offline node does not change the configured topology, so this check does
not require every node to respond.

Quota mutations use the dedicated `AcquireQuotaMutationFence`,
`ReleaseQuotaMutationFence`, and `RenameDataWithQuotaFence` RPCs. A fenced
rename requires a valid token for that disk process and object. A restart
discards the token registry, and revocation waits for existing claims to
drain before returning success. Unsupported peers fail closed; clients never
fall back to ordinary rename or lease RPCs for a quota mutation.

Upgrade every node before relying on degraded quota writes. During a rolling
upgrade, new coordinators cannot count old peers toward quota fence quorums,
so their quota writes can temporarily fail until enough upgraded disks are
available in every required set. Older coordinators retain their whole-fleet
proof requirement. The same limitation applies when rolling back: avoid
routing quota writes to a newer coordinator that lacks enough compatible
peers. The quota and ledger formats are unchanged, including the zero-quota
encoding that makes pre-reservation coordinators reject positive growth.

## Performance boundary

Normal v2 admission acquires the shared allocator lock and reads the allocator once, then acquires the shard write lock. The same allocator snapshot remains protected until the reservation is saved. When orphan recovery frees enough local credit, the recovered and new reservations are saved together under the shared allocator lock. When a write exhausts its shard credit, the exclusive allocator lock protects the recheck, refill and reservation. If the remaining unissued credit is insufficient, the allocator can reuse whole grants from other shards, scanning at most the quota's 16 shard ledgers. Donor selection uses up to four concurrent read-only shard checks and performs no object listing. A prospective donor is fenced and reread only once a set of candidates can cover the shortfall. An insufficient candidate set leaves donor records untouched. A donor-backed refill issues the exact shortfall and returns excess credit to the common pool. An empty requester at the bootstrap generation also receives only its requested growth. Ordinary refills from unissued credit aim for roughly one sixteenth of the quota, or the shortfall when larger, within the available budget.

A shard can still hold idle credit inside a partly used grant. The allocator selects whole grants greedily, so it may also miss a combination of smaller grants. When the allocator cannot refill the write, the quota error reports total accounted usage across the shard ledgers, including pending growth. Deletes can leave accounted usage above the live object bytes.

In a single pool, a refill denied because total usage plus growth exceeds the limit can trigger a background recount if the growth alone fits. The request releases the shard and allocator locks, waits up to the configured lock acquisition timeout and retries once if the recount returned credit. A longer scan continues independently. The cluster waits 30 seconds after a scan before starting another for that bucket, so a write after a delete may still need a later retry. Fragmented grants alone do not trigger a scan.

The recount reads all live versions without holding the shard or allocator locks. It only lowers usage on shards with no pending reservations and an unchanged admission revision. Each new reservation records its operation ID as that revision, so even a write that settles during the walk invalidates the result for its shard. Shard records from earlier v2 builds get a revision before the scan. If an older v2 writer drops the field, the scan skips that shard.

## Quotas saved before the reservation protocols

A quota configuration without `reservation_protocol` (saved by a release
before protocol v1) is still admitted from scanner usage snapshots: its writes
need an authoritative or degraded usage value and fail closed with a
retryable `503` when neither exists. Decision D3
([scanner-usage-authority-decision.md](../architecture/scanner-usage-authority-decision.md))
moves such buckets onto the sharded durable protocol by re-saving the same
limit and type with `reservation_protocol: 2`; `created_at` is preserved.

Each migration trigger uses the same guarded save:

- Lazily, when a quota query through the instance's registered bucket metadata system finds a legacy quota. The query returns the configuration it found and schedules the re-save in the background. If a peer changed the quota, a successful metadata reload lets the next request use it immediately. An attempt that fails to migrate or refresh the cache can be retried after five minutes.
- At object write ingress after the fleet capability is confirmed. The request retains its established legacy quota decision if activation or the subsequent metadata lookup fails with a storage error. A denied write keeps its refusal and can queue a background migration for the next request. If migration discovers a concurrent quota change, the ingress reloads the persisted metadata before using the current quota. The storage commit checks the persisted configuration under its metadata guard.
- In bulk, use the V5 bucket quota migration with `admin:SetBucketQuota`. Specify the exact buckets and target protocol. Validate the selection first, then track the approved operation by name. Re-read the quota of every selected bucket before declaring convergence.

For historical sweep reports, `outcome` is one of `migrated`, `already_durable`, `no_quota`, `skipped`
(`reason`: `unsupported_reservation_protocol`, `quota_revision_changed`,
`bucket_incarnation_changed`) or `failed` (`reason` carries the error). A
failed bucket does not stop the sweep; run the command again after fixing the
cause.

The save keeps the admin save's preconditions: the whole-fleet capability
proof must confirm sharded quota support on all configured nodes, the bucket
incarnation must still match, and the quota revision must be the one that was
read. A quota edited in between is reported as `quota_revision_changed` and
left for the next attempt. A protocol this node does not understand is never
rewritten. Durable quotas (protocol v1 or v2) are not touched; the admin
default for a new quota remains protocol v1.

Each attempt logs one `quota_reservation_protocol_migration` event and increments `rustfs_quota_reservation_protocol_migrations_total` with the same labels. The `trigger` is `lazy`, `write_ingress`, or `admin`. The `result` is `migrated`, `noop`, `skipped`, or `failed`.

## Quota changes and peer reload reports

Use `rc quota info local/photos` to inspect the current limit. `rc quota set` updates the limit and `rc quota clear` removes it. A V5 write uses the current revision. Treat the saved configuration and peer reload as separate results. Read `reloadState` before retrying.

| V5 reload result | Interpretation |
| --- | --- |
| `COMPLETE` | The reload was confirmed. |
| `INCOMPLETE` | At least one peer could not confirm the reload. Check peer health and read the configuration again. |
| `UNKNOWN` | Convergence could not be verified. Do not repeat a write solely to obtain a different report. |

Older evidence may include a `metadata_reload` object and a list of unconfirmed peers. The V5 status is a summary. Preserve the original reports when comparing a rolling upgrade.

## Usage reporting for durable quotas

For durable protocols v1 and v2 the ledger decides write admission. Scanner usage is a reporting input. The V5 quota and quota statistics resources distinguish `usageState` from optional `usedBytes`. A missing sample is unknown, even if the configured limit is available. An explicit zero is a measurement. A quota check evaluates a proposed operation size and reports its decision separately.

A bucket without a reservation protocol retains the original admission behavior until migration. Historical quota clients keep their compatibility response. Do not map missing usage or an error to zero when comparing current and historical results.

These reads do not force an early scanner reload or consult a degraded floor;
the shared usage lookup retains its normal cache/backend refresh behavior.
They do not publish intermediate bucket-scan results, so finishing a bucket
walk does not guarantee immediately updated usage. Legacy write admission
and quota-check previews retain their existing usage requirements.

Distributed single-bucket usage reads project the requested size directly from
the cached snapshot. They share the full-snapshot loader's TTL, negative cache,
serialized refresh and invalidation generation, but do not clone other buckets
or their histograms. Refresh-only consumers also avoid copying the snapshot.
The full-snapshot API still returns an owned copy. Cache hits therefore perform
one bucket lookup; a cold or invalidated cache still requires the existing
backend load. This does not change scanner publication latency or the local
mutation cache's refresh policy.
