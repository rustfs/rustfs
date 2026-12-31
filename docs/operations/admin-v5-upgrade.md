# Moving a deployment to Admin V5

Upgrade the management plane during a coordinated outage. Keep the old endpoints available to deployments still completing compatibility acceptance. Removing registrations, disabling access on the S3 listener and migrating a particular client are separate changes.

## Before the outage

Build a release manifest for the entire deployment. Pin server images by digest, the Gateway revision in the server build, the embedded Console assets, each independent Console, rc, SDKs, Operator, MCP and Connect. Record each installed version separately from its upstream tag. Check the actual server's [Admin V5 contract](../../rustfs/src/admin/openapi.v5.json) and `GET /rustfs/admin/v5/apiCapabilities` against the methods and views those builds use. Discovery indicates server support. Check authorization with the identities that perform the work.

| Caller | Change to verify |
| --- | --- |
| Embedded and standalone Console | Test login and permissions separately, including a disabled method and an expired session. Configure the management origin, OIDC redirect URI and provider back-channel logout URL together. See [OIDC integration](oidc-console-integration.md). |
| rc and SDKs | Keep the S3 and management addresses distinct. Test each alias with a read and a conditional change. Replace hand-built URLs and custom response parsers. |
| Operator | Pause reconciliation. Save stable pool and disk identities, revisions and active operation names. Never select a pool by its position in a list. |
| MCP | Use the explicit management origin. Verify tool inputs, result limits and confirmation prompts for destructive changes. |
| Connect and replication | Preserve site and deployment IDs, trusted certificates, IAM bindings, endpoint registrations, retry records and job IDs on both sites. See [site replication operations](site-replication-operations.md). |
| Scheduled jobs and external tools | Include maintenance hosts, containers, infrequent tasks, disconnected sites and manually issued requests. Assign a person to confirm each upgrade or retirement. |

For a standalone Console on a separate origin, add its exact origin to `RUSTFS_CONSOLE_CORS_ALLOWED_ORIGINS` on the management listener. Check provider discovery and a signed request from the browser. An HTTP 200 without a matching `Access-Control-Allow-Origin` header still leaves the browser unable to read the response. Configure `RUSTFS_CORS_ALLOWED_ORIGINS` separately for any direct cross-origin S3 or STS requests. See the [management listener checks](../architecture/readiness-matrix.md#management-listener-migration).

Use a complete scheduling and reconnect window to count requests to both historical prefixes. Group by client, HTTP method and the matched route template, keeping the last UTC observation and the count. Store neither raw request paths nor query parameters, credentials, payloads or request headers. Investigate unmatched routes and unclassified clients. Missing telemetry and offline nodes require explicit follow-up.

Save a consistent recovery point for all sites, including IAM, configuration, KMS key material through the existing protected backup procedure, tickets, job state, original receipts and client checkpoints. Prove that the old bundle can read its recovery point. Do not start an irreversible operation to test rollback.

### Check exact-version replica repairs

For each [legacy repair checkpoint](replication-check.md#batch-inventory-and-repair-checkpoints), stop its worker and run this local report in a private shell. The input includes object names and version IDs. Keep it off shared logs. Only the aggregate counts below are suitable for the upgrade record.

```bash
set -o pipefail
python3 scripts/legacy_replica_batch.py --state "$STATE" report |
  jq -n '
    input as $summary |
    if $summary.type != "summary" then error("missing batch summary") else
      reduce (inputs | select(.type == "version")) as $v
        ({scan_complete: $summary.scan_complete, versions_seen: 0,
          actions: ($summary.actions | map_values(.count)), review_versions: 0};
         .versions_seen += 1 |
         if ($v.requires_review | length) > 0 or
            ($v.preview.reason != "delete_marker" and
             $v.preview.version_identity != "source_version" and
             $v.preview.version_identity != "recorded_target_version")
         then .review_versions += 1 else . end) |
      if .versions_seen != $summary.versions then error("incomplete report") else . end
    end'
```

An incomplete scan, a failed command or any unresolved version needs an owner decision. Confirm each action is `verified` or `already_consistent`, or document its disposition and keep the original evidence. Never translate a version-specific receipt into a prefix-wide tag repair. The report reads saved observations and cannot establish the current state of a remote target.

## Rehearse with only V5 available

Use a staging proxy to allow only the required management routes on each site. Keep S3 and STS on their own listener. Disabling legacy administration on S3 alone does not retire historical routes on the management listener. See [reverse proxy routing](reverse-proxy.md).

| Surface | Protocol |
| --- | --- |
| Management | Use the operation, query, request body, conditional revision and response view from the V5 contract. Follow page tokens within the original request scope. |
| Identity provider | Use the browser and provider flows under `/rustfs/admin/auth/v5/oidc/`. Check that a provider logout invalidates the intended Console session. |
| Binary and streaming responses | Use `/rustfs/admin/media/v5/` for artifacts, ZIP tickets, realtime streams, inspection, replica repair evidence and speed-test bytes. Obtain the resource or ticket first where required. Measure bytes at both ends. |
| Internal site traffic | Use authenticated `/rustfs/admin/peer/v5/` messages to registered management addresses. Keep ordinary object replication on S3. |

Verify discovery, authorized and denied reads, pagination and independent feature disablement before writes. Test stale etags, cancellation, interrupted jobs, restart and missing replies. Include full configuration restore, tier credential rotation, KMS recovery and two-way replication on disposable resources.

Persist each request ID before submission. Preserve the deployment, caller, body and original preconditions with the work item. When a reply is lost, read the known job or operation. For operations with documented replay semantics, recover only with the original request identity. If the outcome is still unknown, reconcile the live state before any new mutation. A transport failure, denial, conflict or server error must never trigger a legacy write.

## Stop, upgrade and resume

1. Block new changes and suspend automation, reconciliation and scheduled jobs. Inventory all outstanding operations, including pool removal, heal, transition and repair work. Finish or safely cancel any task that cannot be resumed, then confirm terminal status. Preserve unresolved receipts for reconciliation.
2. Stop client and server writers across both sites. Verify that the recovery point includes the final changes. Keep the entire system offline until every peer and bundled client has the intended version and configuration.
3. Start the upgraded servers with existing storage layouts and identities. Verify readiness, registered management addresses and read-only discovery at every site. Reconnect the clients in controlled groups. Observe previously admitted jobs by original ID before permitting new work.
4. Check that identity changes and replication converge in both directions, including after a restart. Restore write access and automation gradually. Stop if any client uses a retired transport, if a request result is ambiguous or if a site has a different view of the deployment.

## Roll back and retire

If acceptance fails, fence writes on every site, stop the candidate bundle and preserve evidence of changes made since the recovery point. Reconcile those changes before restoring state. Restore compatible server binaries, clients, endpoints, IdP registrations, configuration and state together. Verify access, an existing object version, a pre-upgrade job and its receipt, and bidirectional replication before resuming traffic. Do not run mixed-version writers against newer persistent state.

Require per-route owner sign-off and an accounted-for observation window before removing an old handler or alias. Keep compatibility fixtures separate from live consumers. The historical server update operation was unsupported. Remove its callers and use the normal release process. For legacy replica repair, distinguish a prefix-scoped missing-tag preview from a [version-specific evidence repair](replication-check.md). Complete or reconcile outstanding exact-version repairs before closing their original endpoint. Never widen an approved repair to a whole prefix.
