# Site Replication Operations

**Use this when:** operating a site-replication deployment, diagnosing a peer
outage or incomplete topology change, changing a site's address, pairing sites
that already contain data, or planning an upgrade.

**Source of truth:** `rustfs/src/admin/handlers/site_replication.rs`, `crates/site-replication/` (`rustfs/src/site_replication.rs` for server host wiring), and the bucket-replication worker under `crates/ecstore/src/bucket/replication/`.

Site replication combines two different convergence paths:

- the control plane replicates buckets, bucket metadata, IAM, and topology;
- ordinary bucket replication moves object versions and delete operations.

An `enabled: true` response only says that a site has more than one configured
peer. It does not prove that every peer is reachable or caught up. Always read
`pendingOperation`, `retryStats`, `PeerErrors`, and `Metrics` as well.

## Delete marker permissions during upgrades

Before upgrading a replication destination, check the effective IAM policy of the replication principal on each destination prefix. Creating a delete marker with a source version header requires both `s3:DeleteObject` and `s3:ReplicateDelete`. A policy that grants only `s3:DeleteObjectVersion` and `s3:ReplicateDelete` will receive `AccessDenied` for marker creation. Grant `s3:DeleteObject` on the intended prefix if the replica should follow source deletions.

A marker hides the current object while preserving earlier versions. Denying `s3:DeleteObjectVersion` still prevents permanent deletion of a specified version. To block replicated deletes altogether, deny `s3:ReplicateDelete` for that principal. During a rolling upgrade, older destinations can still require `s3:DeleteObjectVersion` for marker delivery. Check failed replication after the upgrade and resync affected versions. Downgrading restores the older permission check and keeps markers already written.

## Register separate management listeners

Keep a separate S3 origin and management origin for every site. In the V5 CLI, set the management origin with `rc alias migrate site-a --admin-endpoint https://admin-a.example.com` for each stored alias. With separate origins, `rc admin replicate add` registers the sites before joining them. For an existing topology, keep aliases for all participating sites and run `rc admin replicate edit site-a --site <deployment-id> --peer-alias site-b --yes` for each selected site, including the local one. The peer alias must match the selected site's S3 origin. Without a topology change this updates only the management registration.

For direct API access, send a SigV4-signed `PUT /rustfs/admin/v5/siteReplication/adminEndpoint` to each site's management listener with `admin:SiteReplicationAdd`. Register every participant on every site, including each receiving site itself.

The JSON request takes `dataEndpoint`, `adminEndpoint`, `accessKey`, `secretKey`, `expectedDeploymentId`, and `expectedRevision`. Both endpoints are HTTP(S) origins. Optional `dataCaCertPem` and `adminCaCertPem` supply independent trust bundles for the two probes. The peer credentials must be able to read site metainfo and list buckets. Use a trusted management connection to transmit the request. RustFS uses the peer credentials for verification and does not persist them in the registry.

Registration succeeds when signed requests to both origins confirm the same deployment UUID. Use revision `0` for the first registration and the last returned revision for replacement. The response returns `deploymentId` and `revision`. Confirm the ID against your deployment inventory before moving on to the next site.

To read the current revision, send a signed `GET /rustfs/admin/v5/siteReplication/adminEndpoint?deploymentId=<uuid>` with the same permission. The response includes `deploymentId`, `dataEndpoint`, `adminEndpoint`, and `revision`. A missing registration returns HTTP 404. If a write loses its response, read back the deployment, both origins and revision before deciding whether to send another request.

For a management address change, register the replacement on each participating site with the same data origin and current revision. Verify both directions and confirm the original S3 origins in the topology. Only administration and guarded replica repair use the registered management transport.

## Routine checks

Initial site-replication peer joins require the owner/root identity on each target site. After a site is joined, steady-state peer joins (such as service-account rotation) accept only the configured `site-replicator-0` service account; delegated accounts holding only `admin:SiteReplicationAdd` cannot provision or reset site-replicator credentials.

Run these commands from an admin workstation with one alias per site:

```console
mc admin replicate info site-a
mc admin replicate status site-a
```

Check more than one site. A partition can leave each side with a different but
locally valid view.

`replicate info` is the compact control-plane view:

| Field | Interpretation |
|---|---|
| `enabled` | More than one site is configured; this is not a health verdict. |
| `sites` | The locally persisted topology. Compare deployment IDs and endpoints on every site. |
| `retryStats.pending` | Collapsed peer deliveries waiting to be retried. |
| `retryStats.failed` | Deliveries that crossed the escalation threshold and require attention. |
| `retryStats.lastError` | A redacted summary of the most recent delivery failure. |
| `pendingOperation` | A durable multi-step topology operation described below. Absence is the healthy steady state. |

`replicate status` adds detailed convergence state:

| Field | Interpretation |
|---|---|
| `Sites` / `PeerStates` | Configured peers and derived reachability/configuration state. |
| `PeerErrors` | A peer could not be queried. Its detailed counters may be absent; do not read zeros as success. |
| `BucketStats` | Per-bucket presence and versioning, replication, lifecycle, Object Lock, and metadata mismatches. |
| `PolicyStats`, `UserStats`, `GroupStats` | IAM inventory mismatches. |
| `RetryStats` | Durable control-plane retry backlog and escalation count. |
| `Metrics.replMetrics` | Per-destination online state, downtime, replicated counts/bytes, and `failed` totals/windows. |
| `Metrics.queued` / `Metrics.inProgress` | Object work waiting or active on the responding node. |
| `Metrics.errors` | Node-level object-replication failures. When only queue statistics are available, RustFS synthesizes a node entry and preserves this counter rather than reporting zero. |
| `Metrics.retries` | Redeliveries. Always zero today: a failed object is not retried by an event, it waits for the scanner pass described below. Read `errors` instead. |

Healthy means: the same topology is visible on all sites, no pending operation,
no peer error, no failed retry escalation, required bucket/IAM state is in sync,
and queue/error counters are stable or falling. Counters are cumulative; alert on
their rate and on a backlog that does not drain, not merely on a non-zero total.

### What a peer receives after an outage

Bucket creations are replayed by the lightweight drain, everything else except bucket deletions by the next heavyweight pass. That pass sends the current IAM and bucket metadata of the site. A bucket policy, tag set, encryption, quota or CORS configuration that was removed meanwhile is sent as a removal with its time. An item that the peer rejects does not hold back the others; its error stays in `retryStats.lastError`.

A bucket whose metadata this site cannot read is left out of that pass. The entry stays, `retryStats.lastError` names the bucket, and the next attempts follow the backoff, at most one day apart. Once the metadata can be read again, run a repair or wait for the next attempt.

If a peer missed more buckets than the queue can list, one entry names all of them. A node of an older version drops these names when it writes the state. No node replays such an entry, because sending all buckets would bring back those that the peer has deleted meanwhile. It counts as failed, and its error says that it is no longer known which buckets the peer has missed. Compare the buckets of both sites, then run a repair that is not limited to some buckets. It sends the peer every bucket of this site and settles the entry.

## Pending operations and recovery

`pendingOperation` contains `operation`, an opaque `id`, `pendingPeers`, and
`ackedPeers`. Do not edit the site-replication state object by hand. The marker
is the crash-recovery journal and removing it can make a partially applied
operation look complete.

The heavyweight reconciler runs once at startup and every 600 seconds. The
lightweight retry drain runs every 30 seconds. A restart is therefore a valid
way to cause an immediate heavyweight pass after the underlying fault has been
fixed, but it is not a substitute for fixing connectivity, credentials, TLS,
or the remote endpoint.

### `remove`

The original topology and each peer acknowledgement are persisted before the operation finalizes. Ordinary removal requires every original remote peer to acknowledge, including the removed peer. Repeating ordinary removal, including with `--all`, resumes the recorded operation and does not bypass that acknowledgement requirement.

A removal first waits up to 30 seconds for the bucket creations and deletions that the nodes of the site are still sending to the peers. Meanwhile new ones wait and can be refused. If a delivery takes longer, because a peer does not answer, the removal changes nothing and fails with `SlowDown`; run it again. The remaining sites wait in the same way when they are told about the removal. They go on with it even if the site that started it has stopped waiting for their answer. That site then reports the removal as partial, and its next attempt completes it. If the group has changed during the wait, a remaining site applies nothing and asks for another attempt, so a removal that waited does not undo a later `replicate add` of the same site.

A site refuses a bucket deletion from a site that is no longer a member. Sites of an older version do not check this, so upgrade them before relying on it for a removal that another site starts. A site also does not check it while it lists another member under an ID that an early version made from its endpoint, because it cannot tell that member from a site that has left. A later `replicate add` replaces such an ID.

Do not delete buckets on a new site before the `replicate add` for it has returned. The site that runs the add commits the new member last, so it still refuses the deletion, and the initial sync can bring the bucket back.

For a permanently retired peer, use durable decommissioning after upgrading every node in the surviving sites to support the v2 removal protocol:

```bash
rc admin replicate remove primary --site "Site 2" --force --yes
```

The CLI first requests a preview and binds execution to its operation ID, exact deployment identities, deletion scope, and current topology. Only the selected retired site is exempt from acknowledgement. Other participating sites must durably clean their local bucket replication rules and targets before acknowledging. There is no fallback to legacy removal when the server does not support the v2 route.

To dissolve the group, explicitly name every permanently retired remote site whose acknowledgement may be skipped:

```bash
rc admin replicate remove primary --all --force --decommissioned-site "Site 2" --yes
```

An existing `pending_remove` can be converted only when the request preserves its original deletion scope; the server resolves removed identities from the recorded original topology. A `Partial` response remains pending across restarts and the heavyweight reconciler retries it. Resume it with the same selectors and `--operation-id <id>`. Never erase the pending state object manually.

Decommissioning cleans site-derived rules, unreferenced site-derived targets, control-plane retries, and the removed targets' durable resync intents. Independent operator bucket replication rules and ILM targets remain. A successful response means configuration cleanup completed; it does not delete ordinary data, historical versions, or Object Lock protections. The scanner and deletion worker subsequently release versions already pending deletion when their removed target is no longer configured. Other active targets must still confirm their part of a pending purge. Use ordinary S3 version cleanup and bucket deletion afterwards.

Completed v2 removal identities and the topology timestamp remain durable to fence delayed requests. Do not downgrade surviving nodes while a v2 removal is pending; older code does not understand its journal. A previously retired deployment may rejoin only through an explicit add after the removal completes. Decommissioning does not revoke shared site-replication credentials from a reachable former peer; isolate that peer before decommissioning and use the existing credential rotation procedure if credential revocation is required.

Do not re-add a site merely to hide this marker. First compare the topology on
all reachable peers. If the same operation ID makes no progress for more than
one heavyweight interval, collect `PeerErrors`, `RetryStats`, and the
site-replication logs before retrying the remove.

### `rotate-svc-acct`

Service-account rotation keeps the candidate secrets and peer acknowledgements
until every current remote peer accepts the rotation. Restore the failing peer
and allow the reconciler to resume it. Do not manually delete either candidate
credential during this window: doing so can remove the only credential that a
not-yet-acknowledged peer accepts.

After the marker clears, verify `replicate status` from every site, then retire
any separately retained old credential material according to local policy.

### `endpoint-refresh`

An endpoint, CA, or TLS-verification edit first refreshes the replication
target on every active peer and records acknowledgements. On startup and every
heavyweight pass, RustFS probes peer capability, uses the endpoint-refresh API
when supported (or the legacy peer-edit fallback), refreshes local bucket
targets, and commits the edit only after every still-active peer acknowledges.

If this marker is stuck:

1. Confirm that the proposed endpoint and CA are correct and reachable from
   every site, not only from the admin workstation.
2. Restore the site-replication service account and TLS trust path.
3. Wait for one 600-second pass or restart one healthy node to trigger the
   startup pass.
4. Re-run the identical edit only if the operation remains visible; a different
   endpoint edit is rejected while the existing refresh is pending. The journal
   pins the edit's payload, so a re-run without `--replicate-ilm-expiry` keeps
   the value the first attempt recorded, and a re-run asking for a different
   value is rejected. Finish or remove the pending refresh before changing it.

A peer removed from the topology no longer blocks completion. A remove request
is accepted when it removes every active unacknowledged peer.

While this marker is present, control-plane retry replay to the other peers
keeps running, but bucket wiring reconciliation waits: it rewrites the same
targets the refresh is changing. Expect bucket-level drift on this site to
persist until the refresh settles.

## Outage recovery and convergence time

Control-plane retry begins on the 30-second drain, while heavyweight snapshots,
pending topology operations, and bucket wiring are revisited on the 600-second
pass. Object MRF entries are persisted every 10 seconds by default and target
health is probed every 5 seconds. The persisted MRF journal is replayed at
startup and then once every 5 minutes across the cluster, so a delete-marker purge or an overflowed
replication whose target was down converges within one replay interval after
the target returns. These are scheduling bounds, not delivery
SLAs: network timeouts and the amount of queued work add to them.

Objects that must be rediscovered by the scanner have this conservative upper
bound before discovery:

```text
RUSTFS_DATA_USAGE_UPDATE_DIR_CYCLES
    × max(RUSTFS_SCANNER_CYCLE, actual duration of one scanner cycle)
```

The defaults re-descend a compacted directory every 16 cycles. A practical
production starting point for a tighter recovery objective is
`RUSTFS_DATA_USAGE_UPDATE_DIR_CYCLES=4`; `1` forces re-descent every cycle.
Measure the additional disk and metadata load before lowering it further or
tuning the scanner cadence. For an immediate operator-driven recovery, start a
site resync with `rc admin replicate resync start` and monitor it with
`rc admin replicate resync status` (see [Changing a site's address](#changing-a-sites-address)
for the arguments; `mc admin replicate resync` does not work against RustFS).
Transfer time after discovery remains proportional to backlog size, bandwidth,
worker capacity, and target latency. Use queue depth and the rate of
`Metrics.errors` rather than the formula alone to decide whether convergence is
progressing.

For bucket replication resync status, `Failed` with `Error: Bucket resync scan incomplete` means the source scan or its workers did not finish. A fatal dispatch error stops and joins local workers, including tasks waiting for a target response. The target may have accepted a request before its worker stopped. RustFS drains results it has received before saving the failure. The reported counts cover the progress available at that point. Resolve the underlying problem and start a new resync to revisit versions that may have been missed. A completed scan with failed versions retains its first available per-version error. Older records and failures before scanning may have no error detail.

## Changing a site's address

Every site stores each peer's endpoint, its own included. The local entry is
recorded once, when the site joins, from the address the setup request used to
reach it. Nothing re-derives it: after a server's IP or port changes, every site
keeps the old endpoint, and the bucket targets the other sites derive from it
keep pointing there. Replication toward the moved site stops; replication from
it keeps working.

Reads can hide the break. A `HEAD` or `GET` on the moved site may still succeed
because it proxies to a peer that holds the object. Confirm with
`replicate status` (`Metrics.replMetrics` online state and `failed` counters) or
by listing a recently written key on the moved site.

An endpoint edit must reach every other peer at its stored endpoint before it
changes anything. The edited site itself is tried at its stored endpoint and
then at the new one, so only that one site may be unreachable at its old
address. When another peer cannot be reached, the edit fails with
`probe endpoint target refresh on peer ... failed` and leaves every site's
state unchanged.

### Planned change: one site at a time

Use the V5 RustFS CLI with an alias per site. Here `site-a` is the moved site and `site-b` stands for each other site. An alias for the moved site must use its new address. The `rc alias set` command connects to the server before saving the alias. Use the exact deployment ID or a unique site name from `rc admin replicate info` for `--site` and confirm changes with `--yes`.

Repeat for each site:

1. Change the server address and start the site on the new address.
2. Update its endpoint from any site, including the moved site itself:

   ```console
   rc alias set site-a https://<new-address>:9000 <ACCESS_KEY> <SECRET_KEY> --admin-endpoint https://<new-management-address>:9001
   rc admin replicate info site-a
   rc admin replicate edit site-a --site <ID-or-name> --endpoint https://<new-address>:9000 --peer-alias site-a --yes
   ```

   In the Console, use **Edit Site** on that site's row in **Site Replication**.
   Consoles that predate local-site editing only offer it on remote rows; use a
   peer site's Console or `rc`.

   `mc admin replicate update <alias> --deployment-id <ID> --endpoint <URL>`
   also changes the endpoint, but it sends no site name, and RustFS then renames
   the site after the new endpoint's host. Restore the name afterwards with
   `rc admin replicate edit <alias> --site <ID> --name <name> --yes`.
3. Check `rc --json admin replicate info` on every site: all of them list the
   new endpoint and none reports `pendingOperation`.
4. From every other site, resync toward the moved site to recover the writes
   that missed it while its stored endpoint was stale:

   ```console
   rc admin replicate resync start site-b --site <ID-or-name-of-site-a> --yes
   rc admin replicate resync status site-b --site <ID-or-name-of-site-a>
   ```

   The alias is the site that sends the objects; `rc` refuses a resync toward
   the alias's own site. Consoles with local-site editing also offer
   **Start Resync** in the dialog shown after **Edit Site** saves a new peer
   endpoint.
   `mc admin replicate resync` cannot be used: it reads the target's
   deployment ID from `admin info`, which RustFS nests under `info`, so mc
   reports that the alias is not part of the replication cluster.

Only then move the next site.

### Every site already moved

When all sites changed address together, each edit needs the other peers'
old addresses, so every edit fails. Make the old addresses reachable again for
the duration of the repair, for example by keeping the old IP as a secondary
address on each host or by forwarding the old address and port to the new one.
Then, from any one site, update every site's endpoint (its own included) with
`rc admin replicate edit`, confirm that all sites agree, remove the temporary
addresses, and resync from each site toward every other site.

Do not change a site-replication bucket target directly with bucket-level
remote-target edits (`mc admin bucket remote edit` or the Console's bucket
replication form). Those targets are derived from the site topology; RustFS
rejects a connection change on them, and the endpoint must be updated through
the site edit above.

## Pairing sites that already contain data

When more than one requested site is non-empty, preflight considers each bucket
name held by more than one site:

- versioning must be `Enabled` on every site holding the shared bucket;
- Object Lock enablement must be identical on every holder.

A bucket present on only one site is safe: post-add backfill creates it on the
other peers. A shared unversioned bucket is rejected because merging can
overwrite the only copy of an object. An Object Lock mismatch is rejected
because lock enablement cannot be changed after bucket creation and convergence
could otherwise strip a WORM guarantee.

If preflight rejects the pair, keep the authoritative copy, delete the
conflicting bucket (or its contents) from all other sites, run `replicate add`
again, and then start `replicate resync` from the surviving site. Back up and
validate the authoritative data before deleting anything.

If both sites already had a bucket of the same name, a bucket setting that is older than the bucket on the other site is not taken over there. Compare the settings of such buckets after the join and set the missing ones again.

If a node stops while it sends the other sites the buckets that existed before the join, the sync stays on record. A reconcile pass of the same site takes it up and logs `initial_sync_resumed`. Only one node of a site does such a sync at a time. An add or a join that finds another one running says so in its initial sync error, and a later reconcile pass does its sync. The add still configures all sites; the buckets of the site that waits arrive later.

The last step of an add sends every site the final records of all sites. A site that has missed it reports the sync state `UNKNOWN`. The site that ran the add keeps the step on record until each site has acknowledged its records, and every reconcile pass sends them to those that have not. This has no limit, so the record stays while a site is away. A site that has acknowledged them gets them only once, because it can have taken a newer edit from another site since. Records that a reconcile pass sends do not undo what has happened at the receiving site since the join: a member that has been removed there stays away, and after any other change they only close a sync state that is still `UNKNOWN`. A receiving site of an older version applies them in full. While the site that ran the add is away before this step has ended, do not remove or edit members on such a site.

Run an add again, on the same site and with all sites, if its answer says that a peer `did not apply the join`, or if its request broke off before the answer. A site refuses a join when its own state is newer than the one it is sent, for example after a recent edit there or because its clock is ahead. Such a site can be left without the new member, and then does not replicate to it. The final records that a reconcile pass sends do not repair this: the site acknowledges them without adding the member, so nothing is shown as owed. Check with `replicate info` on every site that it lists all members.

## IAM convergence and repair boundary

Ordinary IAM changes are delivered to each peer. A successful bulk IAM import
also schedules one collapsed full-IAM snapshot per remote peer. A failed IAM
deletion is replayed before that snapshot so the snapshot cannot re-create a
principal or grant that was already revoked.

The safety state has two bounds:

- deletion high-water marks are retained for 30 days;
- deletion replay bodies are capped at 256 distinct entities per peer.

Repeated deletion of the same entity replaces its saved body. When the per-peer
cap is exceeded or the body cannot be serialized, the retry entry remains
escalated rather than pretending the deletion is replayable. An item from an
older sender without a source timestamp cannot install the 30-day high-water
mark, so verify it explicitly after a prolonged split. A successful drain
clears replay bodies; removing the peer prunes its bodies. For an escalated IAM
retry, use the site-replication repair workflow for the affected peer and IAM
family, then verify users, service accounts, groups, policies, and mappings on
both sides. A repair sends the current state only. Deletions that are still
saved for the peer stay queued and are replayed by the next heavyweight pass,
so `retryStats` empties a little later than the repair reports success.

A group's status converges in one direction. An explicit disable is applied
everywhere, including through a snapshot, but a membership change never
carries an enable - it would otherwise re-enable a group frozen on the
receiving site. If a group ended up disabled on one site only, re-enable it
there explicitly with `mc admin group enable`; a snapshot or repair will not
do it.

The managed `site-replicator-0` service account carries an embedded policy
that the server owns. It names `s3:ForceDeleteObject` explicitly because a
replicated force-delete (Console folder delete, `x-rustfs-force-delete: true`)
is authorized on the peer like any other force-delete and `s3:*` does not
grant that action. The reconcile tick refreshes an account whose stored policy
predates the grant; do not edit the policy by hand, the next repair rewrites
it. A bucket-replication target configured with its own credentials needs the
same `s3:ForceDeleteObject` grant on the target side, or its force-deletes are
rejected and counted as replication failures.

The same policy grants `kms:GenerateDataKey` on every key, because a site running with `RUSTFS_KMS_ENFORCE_SSE_KEY_POLICY=true` authorizes each SSE-KMS replica write against the key it resolves to. An account whose stored policy predates this grant is refreshed the same way; until that happens SSE-KMS objects stay `FAILED` with `AccessDenied` from the peer and catch up afterwards. The account holds no `kms:Decrypt`, so a read proxied to a peer for an SSE-KMS object that has not arrived yet is refused under enforcement. See [Per-key KMS authorization](kms-per-key-authorization.md#sse-kms-data-path).

The same policy grants `s3:BypassGovernanceRetention` on every object. A site lets a replicated version purge through GOVERNANCE retention only when the replication credentials hold that action, and the same check applies to a replica write that shortens or clears GOVERNANCE retention on a single-part object; for a multipart object the receiving site still refuses that change, with or without the grant. Replication forwards no bypass header, so the receiving site does not re-check the original caller: it relies on the site that took the client request to have decided the change, which includes checking the caller's own `s3:BypassGovernanceRetention` when the version was retained there. GOVERNANCE retention on a site-replicated bucket therefore guards against direct requests to a site, not against changes its peers accepted. The grant is an ordinary policy grant, not one limited to replicated requests: a request signed with the account's own credentials can also delete a GOVERNANCE-retained version, singly or through a multi-object delete, or shorten its retention, by sending `x-amz-bypass-governance-retention: true`. The account's secret is exchanged between sites only; treat its disclosure as the loss of GOVERNANCE protection on every site. A version that is retained on one site only, for example because a retention change has not replicated yet, is purged on that site by a plain version delete accepted on the other. Without the grant, a version deleted on one site with `x-amz-bypass-governance-retention: true` stays on the peer, the deleting site logs `replication_purge_object_lock_denied`, and the sites stay diverged until the lock on the replica lapses. An account whose stored policy predates this grant is refreshed the same way, and the deleting site retries a refused purge when the scanner next reaches the version after its one-hour backoff expires. The refresh does not run while an endpoint refresh, a secret rotation, or a site removal is pending, on a site whose stored state records no parent for the account (logged as `service_account_parent_unknown`), or when the recorded parent differs from the account's and is no longer usable (logged as `service_account_parent_missing`); such a site keeps refusing these purges until the account is reconciled. COMPLIANCE retention and legal hold are never bypassed, with or without the grant. To keep replicated changes from bypassing GOVERNANCE retention on a bucket, deny `s3:BypassGovernanceRetention` in that bucket's policy; an explicit Deny still wins. A bucket-replication target configured with its own credentials needs the same `s3:BypassGovernanceRetention` grant on the target side, or such purges are refused there in the same way.

Treat IAM divergence as a security incident: a user deleted on one site can
remain usable on an unreachable peer until replay or repair completes. A peer
whose IAM entry is escalated does not receive scheduled snapshots either -
including the one a bulk import schedules - until the repair settles it.

## Encrypted objects

| Source form | Replication behavior | Fail-closed condition |
|---|---|---|
| SSE-S3 | The source decrypts the object; the request sends only `AES256` intent; the destination encrypts with its own KMS. Source envelope material never leaves the site. | The destination cannot satisfy the encryption request, or the source metadata is incomplete/unsupported. The replica is `FAILED`; plaintext is not silently stored. |
| SSE-KMS | The source decrypts the object and the destination re-encrypts it; envelope material and the encryption context never leave the site. To a site-replication peer the request sends `aws:kms` and the name of the key the source object was sealed under, and the peer seals the replica under its own key of that name (see [KMS keys must carry the same name on every site](#kms-keys-must-carry-the-same-name-on-every-site)). To a bucket-replication remote target the request sends `aws:kms` intent only, and the destination selects its bucket default or site default key. | Either side cannot decrypt/encrypt, the peer holds no key of that name, or the metadata mixes incompatible encryption evidence. |
| SSE-C | Stored ciphertext and the required SSE-C replication transport metadata pass through. RustFS verifies target evidence before accepting the replica. | The target does not echo the customer-algorithm evidence, required material/layout is absent, or the metadata is ambiguous. |

Unknown MinIO/RustFS encryption markers are never forwarded as ordinary user
metadata. They fail replication so an operator must migrate or repair the
object with a supported format.

### KMS keys must carry the same name on every site

**Delivery requirement.** Site replication copies bucket default-encryption configuration verbatim, including `KMSMasterKeyID`, copies IAM policies verbatim, including key-scoped `kms:*` resources, and sends the key name of every SSE-KMS object with its replica write. It never copies KMS keys or KMS configuration. Each site therefore resolves a synchronized key name in its own KMS, so every key name that appears in a bucket default, in a policy, or in a write request must exist on every site before it is used. This is a deployment precondition; RustFS does not translate key names between sites.

- Create each key in every site's KMS under the same name. The key material is independent per site: a replica is always re-encrypted under the receiving site's key of that name, as the table above describes. This holds whichever way the key was chosen on the source: a request header, the bucket default, or the site default. A caller scoped to one key name can therefore read the object on every site.
- Give every site the same default key name (`RUSTFS_KMS_DEFAULT_KEY_ID`). An `aws:kms` object written without naming a key is sealed under the site default and replicated under that name, and a bucket default of `aws:kms` set without a `KMSMasterKeyID` is stored with the originating site's default key name and synchronized in that form, so differing default key names break the peer the same way a missing named key does.
- A key-scoped policy statement needs one resource per key name, `arn:aws:kms:::key/<name>`; the synchronized policy then names the same key on every site.
- When one site uses AWS KMS, AWS decides the names. AWS assigns key IDs and RustFS does not manage aliases, so the AWS site cannot adopt another site's key name. Create the key in AWS first, then create a key on every Vault site whose name is the AWS key ID (the bare UUID, not the ARN). Configure the AWS site's default key as the bare key ID too.

What a missing key looks like on the site that lacks it, observed on a Vault and AWS KMS pair:

| Request | Result |
|---|---|
| `PUT` with no SSE headers, or with `aws:kms` and no key ID, into a bucket whose synchronized default names the missing key | `400 KMS.NotFoundException`; no object is created. |
| `PUT` with an explicit `AES256` header into the same bucket | `200`; the object is sealed under the local default key. |
| SSE-KMS object written on the site that has the key, whether the key came from a request header, the bucket default, or the site default | The `PUT` returns `200`, but the source replication status stays `FAILED` and is retried every scanner cycle; the peer stores nothing. Creating the key on the peer lets the retry succeed. |
| `GET` of that object on the peer | `200` with the correct bytes, proxied from the source site. This is not evidence of a replica: check `HEAD` for `x-amz-replication-status: REPLICA` (`GET` does not return that header). |

The object-level failure is silent to the writer, so verify key names before enabling a bucket default rather than relying on client errors. Bucket replication through remote targets is not affected by this requirement: it synchronizes no bucket configuration and sends no key name, so the destination bucket's own default, or the destination's site default, decides the key.

Replicas written before a site sent key names stay sealed under the key the peer selected at the time. They remain readable and are not rewritten.

## Coordinated V5 upgrade and rollback

For the switch to Admin V5, schedule one outage across all participating sites. Pause reconcilers and scheduled jobs, drain or record pending operations and replication retries, and save the current configuration, aliases, certificates and deployment IDs. Resolve unfinished work that cannot resume on the new version before stopping the old processes.

Start every site with the matching server and Console builds. Use the V5 CLI, Operator and MCP server together with those builds. Verify the [management registrations](#register-separate-management-listeners) before resuming writes. Check a newly replicated object in each direction on the destination itself, including its metadata, and confirm that queued retries converge. An unavailable management endpoint must be repaired before retrying a write. Do not redirect it to the S3 listener.

If rollback is necessary, stop the new services together and restore the matching application versions, endpoint configuration and client aliases. Reconcile the status of submitted operations before resuming automation. Restoring binaries does not undo committed mutations.

Current state additions are optional and defaulted, so older readers ignore
them. The target-version ledger is stored as dual-prefixed internal object
metadata and is also ignored by older readers; rollback does not corrupt the
object format, but older code loses the assigned-version routing improvement.

Before rolling back across the fix that retains the data directory of a version
awaiting purge replication (rustfs/rustfs#7307), ensure no version purge is
pending. Older code can free that retained version's data directory before the
remote purge is acknowledged, leaving unreadable metadata and blocking bucket
deletion. Drain or repair replication and take a metadata/data backup first.

## Runtime knobs

These values are read when the owning background task starts. Restart the
server after changing them. The millisecond intervals have a 10 ms floor;
invalid values fall back to the default with a warning.

| Variable | Default | Effect |
|---|---:|---|
| `RUSTFS_REPL_HEALTH_CHECK_INTERVAL_MS` | `5000` | Remote-target health probe interval. Lowering it increases outbound probes. |
| `RUSTFS_REPL_MRF_FLUSH_INTERVAL_MS` | `10000` | Maximum periodic interval between MRF persistence flushes; 1,000 new entries also trigger a flush. |
| `RUSTFS_REPL_RESYNC_POLL_MAX_MS` | `60000` | Upper bound for randomized resync retry-poll sleep. |
| `RUSTFS_REPL_RESYNC_MAX_JOBS` | `2` | Concurrent resync jobs; values are bounded to `1..=32`. |

Transport-specific controls and target behavior are documented in
[Replication outbound transport](replication-outbound-transport.md). Validate a
new destination with [Replication target check](replication-check.md), and read
[Replication object size limits](replication-object-size-limits.md) before
moving large objects.
