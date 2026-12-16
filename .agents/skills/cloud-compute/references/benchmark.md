# Compare two versions

Use [Warp ABBA](../../../../docs/operations/hotpath-warp-ab-runbook.md) for code changes. Use [parameter sweeps](../../../../docs/operations/object-io-tuning-ab-matrix.md) for a fixed binary. Build in parallel. Measure sequentially on the same hardware. Keep network, CPU, disk tier, durability, workset and warm-up fixed. Use a separate load host. If the two binary hashes and settings match, report that before spending on an unnecessary code comparison.

## Disposable cluster

The [deploy hook](../scripts/abba-deploy.sh) supports one new multi-host, multi-drive pool. Never point it at an existing deployment. For other layouts use the repository hook contract. For local exploratory runs omit endpoint and hook and follow the local runbook.

1. On the isolated Linux load host prepare the trusted checkout, both verified native binaries, Bash, SSH, coreutils, Python 3, curl, AWS CLI v2 and Warp. Verify `warp --version` and `aws --version` before starting storage nodes. Use only the runner's disposable test identity on a private lab network with no public or unrelated peer access. Do not use real cloud credentials as S3 keys.
2. Set `LAB_RUN_ID` to the native `cc-` ID from the [ledger](lifecycle.md), `LAB_SSH_CONFIG` to a private absolute SSH config for the load host, and `LAB_NODES`, `LAB_DRIVES` to the [layout](deploy.md). Private names `node1` through `nodeN` must resolve identically on every host. Restrict port 9000 to the lab.
3. Each storage host needs a dedicated non-root user with a running systemd user manager that persists across SSH disconnects. Check `systemctl --user is-system-running` and lingering. Mount independent empty drives at `/data1` through `/dataD`. Give that user write access to the empty mounts. Reserve space for every leg’s fresh roots.
4. Set `base` and `candidate` to absolute executable paths, pin their revision IDs and choose a new results directory. Run the example from the repository root. The schedule dry run hashes the binaries without contacting the lab.

```bash
export LAB_RUN_ID="$run_id" LAB_SSH_CONFIG="$ssh_config" LAB_NODES=4 LAB_DRIVES=4
export LAB_HOOK="$PWD/.agents/skills/cloud-compute/scripts/abba-deploy.sh"
scripts/run_hotpath_warp_abba.sh --dry-run \
  --baseline-bin "$base" --candidate-bin "$candidate" \
  --baseline-revision "$base_sha" --candidate-revision "$candidate_sha" \
  --endpoint node1:9000 --deploy-hook 'bash "$LAB_HOOK"' \
  --workload 'put-4kib|put|4KiB' --drive-sync 'sync-on|true' \
  --rounds 3 --out-dir "$results"
```

5. For an authorized live run, first stage both binaries with `bash "$LAB_HOOK" --stage "$base" "$candidate"`. The hook creates private per-run directories and derives the disposable S3 fixture from the trusted runner. No AWS account or supplied S3 credentials are needed. Use a fresh results path and repeat the schedule without `--dry-run`. Never pass credential overrides to this hook.

## Interpret and release

The hook starts each leg on unused roots, checks readiness and the running binary digest on each node, and verifies an empty bucket before attesting. If it fails, reconcile the partial deployment before retrying. The runner leaves external servers running. Collect evidence, stop this run’s user units (`rustfs-$LAB_RUN_ID.service`) and follow [cleanup](lifecycle.md#recover-and-close) even after failure.

Compare A2 against A1 for drift before interpreting B1 and B2. Retain interrupted or unstable comparisons as inconclusive. Repeat the full sequence only within budget. Report throughput, p99, failures and resource saturation, marking uncollected metrics explicitly. Profile separately to avoid measurement bias.
