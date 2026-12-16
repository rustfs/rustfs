---
name: cloud-compute
description: Use for RustFS cloud builds, Spot or on-demand workers, multi-node test clusters, cost estimates, benchmark comparisons and interrupted run cleanup (云端编译、抢占式实例、云上压测、回收). Skip ordinary local checks.
---

# RustFS cloud compute

Start with **one authorized cloud profile and a task**. Infer the provider from the request or a single unambiguous profile. Reuse authorized regions, spending limit, currency and deadline. Derive the rest. Never request keys in chat. Keep estimates read-only. Credentials alone do not authorize spending, private uploads, account changes or publication.

## Example requests

- `$cloud-compute Compare the cost of one large builder vs four smaller ones for four commits. Quote only.`
- `$cloud-compute Use my Alibaba Cloud profile rustfs-dev to compare main and HEAD on 4x4 with 4 KiB PUTs. Limit CNY 50 and 90 minutes including cleanup.`
- `$cloud-compute Reconcile run cc-123456abcdef against its ledger. Report leftovers without deleting anything.`

## Start on the controller

From the trusted RustFS checkout set `S=.agents/skills/cloud-compute`, `provider` to `aliyun` or `tencent` and `profile` to the authorized name. Use Python 3.9+ and Bash. Pick only the matching [Alibaba Cloud](references/aliyun.md) or [Tencent Cloud](references/tencent.md) setup. For other providers use verified native equivalents.

```bash
python3 "$S/scripts/cloud.py" "$provider" --profile "$profile"
python3 "$S/scripts/cloud.py" "$provider" --profile "$profile" --region "$region" --live
```

The first check is offline. The second checks identity and zone visibility only. Match the account before continuing. If blocked, give the shortest local fix and continue any independent planning. Never ask the user to handcraft JSON, choose a SKU or install tools the agent can set up within scope.

| Goal | Read only what applies |
| --- | --- |
| Quote or run builds | [Prepare workers, build in parallel and verify handoff](references/build.md) |
| Choose or expand a cluster | [Topology matrix and per-drive sizing](references/deploy.md) |
| Bug, PR, test shards or qualification | [Tests and required evidence](references/test.md) |
| Compare performance | Build concurrently, then use [isolated ABBA runs](references/benchmark.md) |
| Interrupted run | Start with the ledger and [recovery](references/lifecycle.md#recover-and-close). Do not order replacements first. |

## Run contract

1. Pin inputs and success criteria. Compare warm local time against cloud provisioning, transfer, execution and collection. Prefer Spot for restartable jobs and on-demand for uninterrupted stages. Minimize total cost within the required scope and deadline.
2. Follow the [run lifecycle](references/lifecycle.md) before any mutation, including network-creating dry runs. Start resources just in time. Release each stage after verified handoff. Persist progress outside workers.
3. Report **result · evidence · elapsed time · estimated vs billed cost · cleanup**. Include actual test counts, missing cells and residual IDs. A plan, a dry run, a passing workload and verified cleanup are separate outcomes. Never weaken [repository gates](../../../AGENTS.md#verification) or claim a full pass with gaps.
