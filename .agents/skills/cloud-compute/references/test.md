# Test selection

Pin the case IDs, harness revisions, versions, dataset, seeds, concurrency, timeout and expected assertion. Keep the [repository checks](../../../../AGENTS.md#verification) for the change. Run only relevant extra suites unless full qualification was requested.

| Goal | Entry and required evidence |
| --- | --- |
| Bug or PR | Use the same fixture on the reported revision and candidate. Capture the original failure and the fixed assertion. For crate tests use `cargo nextest run -p "$crate" -E "$filter" --no-tests fail`. |
| S3 behavior | Use [E2E profiles and binary matching](../../../../docs/testing/README.md) or [auto-testing](https://github.com/rustfs/auto-testing). Check receipts, object digests, versions and visibility from multiple nodes. |
| Heal, expansion, rebalance or upgrade | Use [topology gates](../../../../docs/testing/scanner-heal-topology-gates.md). Check signed reads and writes, bounded convergence, nonzero movement when expected, historical data and restart persistence. For rolling changes probe mixed and final versions. |
| Consistency or rare races | [Jepsen](https://github.com/rustfs/jepsen) for live histories and checker results, [DST](https://github.com/rustfs/dst) for seed replay, [fuzz](../../../../fuzz/) for corpus replay. Report model and real-server evidence separately. |
| Performance | Criterion (`cargo bench -p "$crate"`) for microbenchmarks. Use [Warp ABBA](benchmark.md) for changed binaries or [parameter sweeps](../../../../docs/operations/object-io-tuning-ab-matrix.md) for one binary. |
| Release qualification | Freeze the requested matrix before provisioning. Run the required suites and historical upgrade, rollback, fault and compatibility cases. Report every missing or unsupported cell. A smoke run cannot qualify a release. |

## Intermediate changes

Default to incremental validation. For each suite start from its last verified inputs, even if several commits landed since. Check the complete diff, renames, deletions, callers and shared inputs. Include local edits and new files separately. A failed, cancelled, skipped or unverified run cannot advance the baseline. Keep new, previously failing, interrupted and missing checks in scope.

For committed changes run the [offline impact helper](../scripts/impact.py) from the repository root with Python 3.11+ and two full SHAs. Use the script from a trusted checkout. It reads Git objects and the [repository CI selector](../../../../scripts/ci_gate.py) without executing candidate code. It neither dispatches nor satisfies CI.

```bash
python3 -I "$S/scripts/impact.py" "$verified_sha" "$head_sha"
git diff --no-ext-diff --no-textconv "$verified_sha" "$head_sha" --
```

The package list includes reverse dependencies and fixed core checks. Use it to inspect consumers. When `e2e_changed` is true, also check the affected E2E profiles even on mixed changes. A false value only means their source or selection files did not change. Runtime changes may still need E2E coverage. Select cases by the changed behavior and actual test inventory, never by filenames alone.

| Change | Start with | Widen when |
| --- | --- | --- |
| Docs, scripts or release recipe | Run the relevant guards, tool contracts and failure paths locally. | A build input or release recipe changes. Rebind the candidate and affected acceptance. |
| Test or fixture only | Confirm the diff affects only test code. Run changed tests and every consumer of a changed fixture. Reproduce timing failures under the original pressure. | Shared setup, selection or features change. Reconcile the entire affected suite. |
| Runtime code | Run the regression and affected package, consumer and API checks. For `e2e` use the affected profile with its matching binary. | A change crosses storage, protocol, persistence or concurrency boundaries. Include the corresponding integration, restart, upgrade or fault cases. |
| `review`, missing history or an unresolved dependency | Inspect shared inputs and determine which evidence is still valid. | If impact cannot be bounded, run the full affected suite. Use full qualification when uncertainty spans the release. |

Record the base and head, selected case IDs and counts, the reason for each omission, retained evidence and gaps. A zero-match selection is incomplete. Never relabel a prior result as a pass on new bytes. Coalesce pending fixes before running full exact-head CI and the required matrix for the actual release candidate.

## Avoid redundant runs

- **Local first.** Check versions and digests against the manifest, tools, fixtures, selected IDs and target compatibility before renting capacity. Run trusted script checks, targeted unit tests, protocol assertions and saved-response comparisons locally. For server tests verify free ports, process ownership and readiness. A replay can verify an assertion, but cannot prove a live operation succeeded.
- **Existing CI.** Match exact source and patches, build inputs, features, target, suite revision, selection, environment and required repetitions. Compare actual results and counts. Reuse a passing receipt only where the gate permits. Equal names alone cannot replace an independent pressure run. On a test-only intermediate change, keep the affected tests and required CI. Avoid a second full E2E or io_uring run when it adds no distinct coverage.
- **Independent hosts.** Keep required kernel features, resource pressure, physical disks, failure domains, network isolation and fault injection. Use matching existing capacity or provision the missing topology. A desktop microbenchmark cannot certify a distributed run. Keep the requested comparison order, controls and hardware classes.
- **Releases.** Fix the source, recipe, platform matrix and tool versions before expensive runs. On a small matching host exercise the highest-risk changed behavior first, such as legal overwrites at the quota boundary across a restart alongside rejected over-quota writes. Stop dependent fan-out on failure. Repeat required checks on the actual sealed bytes. Keep the complete [release gates](../../rustfs-release-publish/SKILL.md) and record gaps when an environment is unavailable.

## Parallel runs

Partition by independent case IDs or seed ranges. Isolate buckets, ports and data roots. Keep ordered or exclusive tests together. Save expected IDs first, then reconcile per-shard counts, failures and missing results. Preserve the first failure. Check setup, the assertion and the service response separately. Reproduce on the same bytes with a focused case before repeating a suite. Retry only interrupted work within limits. Stop identical infrastructure retries when the symptom repeats and diagnose it. Keep required whole-sequence reruns intact.
