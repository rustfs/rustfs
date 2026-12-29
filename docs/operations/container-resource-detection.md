# Container resource detection

**Use this when:** RustFS runs under a cgroup CPU or memory limit (Kubernetes, Docker) and you need to know which limit it detected, how to override it, or which log line and metrics expose it.
Detection lives in `crates/cgroup-resources/src/lib.rs`. The server samples memory in `rustfs/src/memory_observability.rs` and manages optional cache pressure in `rustfs/src/memory_target.rs`.

RustFS resolves the CPU core count and the memory limit once at startup (cached in a `OnceLock`) and uses them for Tokio worker/blocking-thread sizing, the memory budget, and memory metrics. Precedence is override env var, then cgroup limit, then host value from `sysinfo`.

## Detection rules

| Resource | Order | Source | Rule |
| --- | --- | --- | --- |
| CPU | 1 | cgroup v2 `/sys/fs/cgroup/cpu.max` | `"<quota> <period>"` (or bare `"<quota>"` with period 100000) gives `ceil(quota / period)`; `"max"` or a zero quota means no limit. |
| CPU | 2 | cgroup v1 `/sys/fs/cgroup/cpu/cpu.cfs_quota_us` with `cpu.cfs_period_us` | `ceil(quota / period)`; a zero, unparsable, or `u64::MAX` quota means no limit. |
| CPU | 3 | host | `sysinfo` CPU count, minimum 1. |
| Memory | 1 | cgroup v2 `/sys/fs/cgroup/memory.max` | bytes; `"max"` means no limit. |
| Memory | 2 | cgroup v1 `/sys/fs/cgroup/memory/memory.limit_in_bytes` | bytes; values `>= 1 << 62` mean no limit. |
| Memory | 3 | host | `sysinfo` total memory. |

cgroup reads are compiled only for Linux; other platforms always take the host branch. `cgroup_detected` is true when at least one of the two cgroup reads returned a limit.

## Environment variables

Startup detection uses the constants in `crates/cgroup-resources/src/lib.rs`.

| Variable | Accepted values | Effect |
| --- | --- | --- |
| `RUSTFS_DISABLE_CGROUP_DETECTION` | `1` or `true` (case-insensitive) | Skip cgroup reads; host values apply unless overridden. |
| `RUSTFS_OVERRIDE_CPU_CORES` | integer `> 0` | Replaces the CPU core count regardless of cgroup or host. |
| `RUSTFS_OVERRIDE_MEMORY_BYTES` | integer `> 0`, bytes | Replaces the memory limit regardless of cgroup or host. |

Non-positive or unparsable override values are ignored. Changes take effect on process restart.

## Optional memory usage target on Linux cgroup v2

Set `RUSTFS_MEMORY_USAGE_LIMIT_PERCENT=90` to start reclaiming file cache before the container reaches its hard limit. A 16 GiB container then has a 14.4 GiB soft target. Alternatively, set `RUSTFS_MEMORY_USAGE_LIMIT_BYTES` to a positive decimal byte count. Percentages accept integers from 1 through 100. When both are present the lower target wins. Invalid settings disable the pair with a warning. Remove both settings and restart to restore the default policy. The existing read and write reclaim switches remain independent.

The controller samples the process cgroup once per second, even with metrics export disabled. It computes percentages from the smallest finite visible `memory.max` and clamps an absolute target to that limit. A percentage alone is inactive without a finite limit. An absolute target still works in an unlimited leaf with readable accounting. Ancestors outside the container namespace are invisible. The controller never writes cgroup controls or uses `RUSTFS_OVERRIDE_MEMORY_BYTES` as a usage limit.

At 98% of the target RustFS pauses new object-cache fills, advises eviction of synced writes including inline metadata, and starts reclaiming background stream reads. At the target it also advises eviction of foreground file reads. The early actions stop at 95% of the target. This preserves existing durability checks and allows reads to succeed if the kernel declines a hint. Repeated reads can incur additional disk I/O. Monitor GET and PUT tail latency and disk reads when tuning the target.

The signal is `memory.current`, including inactive file pages and other tasks in the same cgroup. A common Kubernetes working-set estimate subtracts `inactive_file` with a floor of zero. Evicting inactive pages alone can lower total usage without changing that estimate. Compare both series with the platform alert and the rate of increase of `memory.events.max`. RustFS cannot evict arbitrary closed files, force writeback of dirty pages, release live allocations, or guarantee a ceiling during bursts or idle periods. No extra synchronization or request rejection is added to enforce the target.

With metrics export enabled, compare `rustfs_memory_usage_current_bytes` with `rustfs_memory_usage_limit_bytes` and `rustfs_memory_working_set_bytes`. All three come from the same process cgroup sample. A zero target means the configured limit could not be resolved. Check `rustfs_memory_reclaim_active` and `rustfs_memory_usage_over_limit_samples_total` for activity. The existing `rustfs_page_cache_reclaim_requests_total` reports advice outcomes and `rustfs_page_cache_reclaim_bytes_total` counts requested bytes. Inspect subsequent samples to measure the actual effect. Missing samples suspend the policy. Warnings for unavailable samples or sustained excess (five seconds) are rate limited to one per minute.

## Startup log

`log_container_resources` emits exactly one of these lines with `cpu_cores` and `memory_bytes` fields (the INFO variants also carry `memory_mib`):

| Message | Level | Condition |
| --- | --- | --- |
| `container resources (overridden by environment variables)` | INFO | an override env var was applied; also carries `cgroup_detected` |
| `container resources (detected from cgroup)` | INFO | no override, at least one cgroup limit read |
| `container resources (using host values)` | DEBUG | neither override nor cgroup limit |

## Metrics

Gauges emitted from `rustfs/src/memory_observability.rs`.

| Metric | Meaning |
| --- | --- |
| `rustfs_memory_effective_total_bytes{basis}` | Effective memory total. `basis` is `cgroup` when a cgroup limit was detected, else `host`; an override does not change the basis label. |
| `rustfs_container_cpu_cores` | Effective CPU cores. |
| `rustfs_container_memory_bytes` | Effective memory limit in bytes. |
| `rustfs_container_cgroup_detected` | `1` when a cgroup limit was read, else `0`. |
| `rustfs_container_overridden` | `1` when an override env var was applied, else `0`. |
| `rustfs_memory_total_bytes`, `rustfs_memory_usage_percent` | Computed against the effective total (`record_memory_usage` in `crates/io-metrics/src/lib.rs`). |

## Troubleshooting

When effective values look like the host rather than the container:

1. Confirm detection is not disabled: `env | grep RUSTFS_DISABLE_CGROUP_DETECTION`.
2. Find the startup line: `grep "container resources" <rustfs log>`. The `(using host values)` variant is DEBUG, so raise the log level if no variant appears.
3. Inspect the cgroup filesystem inside the container:

```bash
stat -fc %T /sys/fs/cgroup/                                                        # cgroup2fs = v2, tmpfs = v1
cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/memory.max                                # v2
cat /sys/fs/cgroup/cpu/cpu.cfs_quota_us /sys/fs/cgroup/memory/memory.limit_in_bytes # v1
```

4. If the runtime does not expose limits to the container, pin them with `RUSTFS_OVERRIDE_CPU_CORES` / `RUSTFS_OVERRIDE_MEMORY_BYTES` and confirm `rustfs_container_overridden` reads `1`.
