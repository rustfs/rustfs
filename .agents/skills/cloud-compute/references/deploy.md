# Deployment and disk selection

Use the smallest row that exercises the requested behavior. If a layout is specified, keep its nodes, disks and stages. `NxD` means N storage hosts with D independent data drives each. `+` appends a pool on new hosts. Counts exclude controllers, builders, load generators and OS disks. W is the expected default drives per set. Check the target revision. For other sizes, sum N and N × D over pools and multiply by the number of independent clusters. Each EC pool needs at least two endpoints and symmetric sets of 2–16 drives. Check fault domains separately from layout admission.

| Scenario | Layout | Peak hosts / drives | W |
| --- | --- | ---: | ---: |
| Standalone smoke, no redundancy | `1x1` | 1 / 1 | 1 |
| Minimum single-host EC | `1x2` | 1 / 2 | 2 |
| Single-host EC | `1x4` | 1 / 4 | 4 |
| Larger single-host EC | `1x8` | 1 / 8 | 8 |
| Two-host read vs write quorum | `2x1` | 2 / 2 | 2 |
| One drive per host, rolling upgrade | `4x1` | 4 / 4 | 4 |
| Two-host multi-drive | `2x2` | 2 / 4 | 4 |
| Two-host wider set | `2x4` | 2 / 8 | 8 |
| Small distributed quorum | `3x2` | 3 / 6 | 6 |
| Drive replacement | `3x4` | 3 / 12 | 12 |
| Four-host small footprint | `4x2` | 4 / 8 | 8 |
| Distributed S3 and performance | `4x4` | 4 / 16 | 16 |
| Two sets per pool | `4x8` | 4 / 32 | 16 |
| Multiple sets per pool | `8x8` | 8 / 64 | 16 |
| High-density single pool | `8x16` | 8 / 128 | 16 |
| Large single pool | `16x16` | 16 / 256 | 16 |
| Single-host pools | `1x4+1x4` | 2 / 8 | 4 |
| Expansion, rebalance and decommission | `1x4+1x4+1x4+1x4` | 4 / 16 | 4 |
| One drive per host across pools | `4x1+4x1` | 8 / 8 | 4 |
| Mixed host counts | `4x1+1x4` | 5 / 8 | 4 |
| Small distributed expansion | `3x2+3x2` | 6 / 12 | 6 |
| Symmetric expansion | `4x4+4x4` | 8 / 32 | 16 |
| Heterogeneous expansion | `4x4+8x8` | 12 / 80 | 16 |
| Three different pools | `4x4+4x8+8x8` | 16 / 112 | 16 |
| High drive count | `8x16+8x16` | 16 / 256 | 16 |
| Three large pools | `16x16+16x16+16x16` | 48 / 768 | 16 |
| Two independent replication sites | `2*4x1` | 8 / 8 | 4 per site |

## Size each stage

- **Smoke and topology checks** — Price the smallest supported disks first. Try 1 or 5 GiB only if offered and sufficient. Preserve independent disks even for tiny fixtures. Size the OS disk separately for the image, logs and tools. On 768 drives, 5 instead of 20 GiB saves 11,520 GiB of provisioned capacity if both sizes meet the test.
- **Versions, multipart, heal and expansion** — Size the busiest set before and after each addition. Include retained versions, uncommitted parts, simultaneous writes, temporary copies, repair space and data moved off a retiring pool. Future pools cannot absorb the initial write. Check free inodes and sample small-object overhead.
- **Throughput and soak** — Use peak retained bytes (write rate × retention time for a steady stream). Match sustained IOPS, throughput and latency across candidates. Check instance and network ceilings, cache effects and burst credits. A smaller disk that throttles changes the experiment.
- **Estimate** — For logical bytes L on the busiest set, parity P and width W, start with `(L / (W - P) + per-drive overhead) / (1 - reserve fraction)`. Sum contributions by storage class before adding overhead. Round up to the provider minimum, allocation step and performance floor. Verify using measured filesystem use and free space. With 48 GiB on one 16-wide EC:4 set, 1 GiB overhead per drive and 20% reserve, each drive needs 6.25 GiB before rounding.
- **Compare total cost** — Sum each stage’s active host and disk rates × billable time plus network, storage and cleanup. Check attachment limits, available IPs and account quotas at peak. If one runner requires a uniform size, use the largest required size or split independent runs.

For a uniform disk tier, estimate the smallest offered size from measured inputs. The example below yields 7 GiB per drive, 112 GiB raw. Substitute the actual performance floor and provider increment. This covers data disks only and does not prove layout admission. For mixed classes use the summed estimate above.

```bash
python3 "$S/scripts/disks.py" 4x4 --width 16 --parity 4 \
  --peak-set-gib 48 --extra-gib 1 --reserve-pct 20 --min-gib 5 --step-gib 1
```

## Deploy and verify

Use the [layout rules](../../../../docs/testing/pool-layout-compatibility.md) and [lifecycle commands](../../../../docs/operations/cluster-lifecycle-operations.md). Check actual mounts, device identities and filesystem type. Use a single local path for `1x1`, which cannot gain a pool. For expansion use URL endpoints from the start, one ellipsis argument per pool in identical order on every node. Example for the final `4x4+4x4` layout on an isolated network:

```bash
rustfs server 'http://node{1...4}:9000/data{1...4}' 'http://node{5...8}:9000/data{1...4}'
```

Never resize or reorder an existing pool. Preserve [set width and STANDARD/RRS parity](../../../../AGENTS.md#core-storage-constitution) across every pool and restart. Check actual layout and quorum before faults. Reject mismatches without overrides. Test a fresh multi-pool start, staged expansion and mixed-version upgrades separately. For staged expansion write first, append one pool, verify old versions and hashes through old and new nodes, then prove new writes reached the added pool. A fresh final layout cannot prove expansion.
