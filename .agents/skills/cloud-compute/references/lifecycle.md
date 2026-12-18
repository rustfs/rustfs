# Run lifecycle

## Before spending

- Resolve revisions and pass criteria. For first use start with the requested task’s smallest useful step, such as building one pinned public SHA. Do not provision a test cluster for a build-only request.
- Enumerate authorized regions, available zones, architecture, image, CPU/RAM, disk count, network, quota and current prices. Rank viable batches by total cost at the required completion time. Include billing floors, OS and data disks, traffic, public IPs, temporary storage, retry and cleanup. Report timestamp, currency, time assumptions and fallback. Never assume a historical low price or zero network cost.
- Example: two workers at 1.20 per worker-hour for 30 billable minutes plus 0.30 storage and traffic cost 1.50. Reserve teardown time and funds separately. Before ordering or retrying, require `spent + outstanding commitments + next stage ceiling + cleanup reserve <= budget`. Bound variable costs such as traffic. If a feasible ceiling or authority is missing, quote only.
- Use a private, persistent directory on the controller. For native runs generate `run_id=cc-$(python3 -c 'import secrets; print(secrets.token_hex(6))')`. For an existing runner retain its actual run ID and journal. Keep the ledger outside Git with owner-only permissions.

| Write before the request | Append after each response |
| --- | --- |
| Account, provider, region, zone, run ID, purpose, deadline, cost cap, idempotency token per logical batch | Request ID, actual resource IDs and tags, ownership (created or borrowed), expiry, state and cost |
| Revision, patch digest, case IDs, seed, expected artifact | Exit status, digest verified off-host, results path and unfinished work |

Use the [offline planner](../scripts/plan.py) when comparing a local run with a paid batch or checking a tight budget. It needs no profile. Supply positive whole seconds to completion, including staging, queueing, execution, collection and cleanup. Omit `--local-seconds` unless a local run meets the contract. For parallel work use the expected critical path for time and repeat `--stage-ceiling` for each new batch in the same currency.

```bash
python3 "$S/scripts/plan.py" --remaining-seconds 3600 --local-seconds 900
python3 "$S/scripts/plan.py" --remaining-seconds 3600 --cloud-seconds 2100 \
  --budget 20 --spent 3.50 --committed 4 --cleanup-reserve 1 \
  --stage-ceiling 5 --stage-ceiling 6
```

The first example selects local execution. The second leaves 0.50 for headroom and selects cloud preflight only. Exit 1 means quote only. A missing estimate, insufficient time or negative headroom cannot authorize launch. Serialize reservations against the shared ledger before parallel dispatch. Recheck the remaining time and commitments before each retry.

## Provision and connect

1. Use an isolated test account or project. Prefer an approved private subnet. Otherwise create a tagged VPC, subnet and security group only within scope. Allow required traffic only between the controller, workers and test peers. No public inbound rules. Check outbound access to packages, Rust and dependencies or stage an approved mirror/cache **before** starting a large fleet.
2. Preflight the exact request. Set cloud-side expiry or an independent authorized cleanup mechanism before launch. Tag instances and disks with `run_id` and record even untaggable resources by returned ID. Check actual count, billing mode, expiry, network and mount identities. Stop dependent work on a partial allocation. Record and reconcile every actual instance and disk even when the expected topology never formed.
3. Use the provider management channel for first contact. For SSH, generate a run-local ephemeral key with `ssh-keygen -q -t ed25519 -N '' -f "$run_dir/id"` in a new private directory. Install only its public key for the temporary user. Get host keys through the authenticated management channel. Use a private SSH config with pinned known hosts, `IdentitiesOnly yes`, `ForwardAgent no` and `StrictHostKeyChecking yes`. Prove a small transfer and hash round trip before bulk copy.
4. Keep controller credentials, controller private keys and production data off workers. For an in-VPC load host, generate a separate ephemeral SSH identity there for storage access. No attached management roles or shared writable caches for untrusted builds. Use trusted setup scripts before staging untrusted source. Use an unprivileged user for builds. Do not execute candidate code on the controller.

## Recover and close

On success, failure, interruption or deadline, stop new work. Reconcile unknown requests by token and live inventory before resubmitting. Keep the same token for a retry of the same request. Preserve successes and failed product assertions. Replace only unfinished independent jobs within the remaining limits.

```bash
python3 "$S/scripts/cloud.py" "$provider" --profile "$profile" --region "$region" \
  --live --account "$account" --run-id "$run_id"
```

Run per used region. Exit 2 with an inventory means tagged instances or disks remain. An error is inconclusive. Exit 0 covers only those two tag queries. Independently check every ledger ID, including lost tags, temporary IPs, network objects, access grants and object prefixes. Never delete from a tag match alone.

Respect the scope of the recovery request. For read-only audits stop after inventory. For authorized teardown use the owning runner’s recovery command or the provider release steps. Match account, region, created IDs and tags immediately before release. Leave borrowed and ambiguous resources untouched. Verify asynchronously deleted resources with bounded polling. Preserve evidence and report any unresolved IDs, region, expiry and next safe action. Remove temporary access and private staging once recovery no longer needs them. Reconcile bill items by resource ID and stage. Separate compute, system disks, data disks and unmatched costs. Distinguish current estimates, billed amounts and settled payments. Report elapsed time excluding parallel overlap separately from billed instance-hours.
