---
name: cloud-compute
description: Plan incremental RustFS builds and validation across local hosts, existing CI and cloud workers. Use for Spot, cost estimates, multi-node tests, benchmarks and interrupted run cleanup (本地与云端分流、抢占式实例、云上压测、回收). Skip routine local-only work.
---

# RustFS cloud compute

Start with the task and its required evidence. For an interrupted run, go straight to [recovery](references/lifecycle.md#recover-and-close). Keep quotes read-only. Never request keys in chat. Credentials alone do not authorize spending, private uploads, account changes or publication.

## Choose where to run each check

1. Pin the inputs, required environment and pass criteria. For intermediate changes [select affected checks](references/test.md#intermediate-changes) before duplicating CI or starting workers. Reserve full runs for required gates, explicit requests or impact that cannot be bounded. Honor explicit placement, independent controls and release gates.
2. Prefer a trusted local environment when it can produce the required evidence within the deadline. Finish local-only work without requesting a cloud profile, installing provider tools or uploading anything. A matching isolated local Linux host can run verified Linux artifacts. Keep untrusted builds and worker binaries off the controller.
3. For the remaining work, compare end-to-end time and [batch cost including cleanup](references/lifecycle.md#before-spending). State why each paid batch needs cloud capacity. Prefer Spot for restartable work. Use on-demand only within the authorized scope. A missing profile must not block independent local work.

## Example requests

- `$cloud-compute Compare the cost of one large builder vs four smaller ones for four commits. Quote only.`
- `$cloud-compute Use my Alibaba Cloud profile rustfs-dev to compare main and HEAD on 4x4 with 4 KiB PUTs. Limit CNY 50 and 90 minutes including cleanup.`
- `$cloud-compute Reconcile run cc-123456abcdef against its ledger. Report leftovers without deleting anything.`

## Check the cloud environment

For cloud work only, infer one provider from the request or an unambiguous authorized profile. Reuse the authorized regions, budget, currency and deadline. From the trusted RustFS checkout set `S=.agents/skills/cloud-compute`, `provider` to `aliyun` or `tencent` and `profile` to the authorized name. Use Python 3.9+ and Bash. Pick only the matching [Alibaba Cloud](references/aliyun.md) or [Tencent Cloud](references/tencent.md) setup. For other providers use verified native equivalents.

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

1. Run cheap prerequisites before fan-out. Combine pending changes before freezing the candidate. Keep only the latest pending revision for the same purpose, preserving requested comparisons and active frozen releases.
2. Follow the [run lifecycle](references/lifecycle.md) before any mutation, including network-creating dry runs. Start resources just in time. Release each stage after verified handoff. Persist progress outside workers.
3. Report **result · evidence · elapsed time · estimated vs billed cost · cleanup**. Separate local, CI and cloud results. Include actual test counts, missing cells and residual IDs. A plan, a dry run, a passing workload and verified cleanup are separate outcomes. Never weaken [repository gates](../../../AGENTS.md#verification) or claim a full pass with gaps.
