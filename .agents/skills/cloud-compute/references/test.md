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

## Parallel runs

Partition by independent case IDs or seed ranges. Isolate buckets, ports and data roots. Keep ordered or exclusive tests together. Save expected IDs first, then reconcile per-shard counts, failures and missing results. Preserve product failures. Retry only interrupted work within limits.
