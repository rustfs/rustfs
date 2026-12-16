# Alibaba Cloud

## First use

1. Use the supplied named profile. Prefer a dedicated RAM user or role with only the permissions needed for the task. An Alibaba Cloud account profile also works. If `aliyun` is missing, use [Alibaba CLI installation](https://help.aliyun.com/zh/cli/install-update-alibaba-cloud-cli) for the controller OS and architecture (`brew install aliyun-cli` on macOS). Verify `aliyun version`.
2. If no profile exists, the operator runs `umask 077` then [`aliyun configure --profile rustfs-dev`](https://help.aliyun.com/zh/cli/configure-credentials) locally with existing credentials, or `aliyun configure --mode OAuth --profile rustfs-dev` when the administrator has set up OAuth. Protect `~/.aliyun/config.json` (600). Never ask for key values.
3. Select an allowed region from `aliyun ecs DescribeRegions --profile "$profile"` and run the [live check](../SKILL.md). A successful identity check cannot prove create, transfer or release permissions.

## Native workers

Use STS identity and ECS read access for zones, types, images, stock, prices and quotas. Before execution check scoped ECS `RunInstances`, `DescribeInstances`, `DescribeDisks`, tagging and `DeleteInstances` access plus only the network and disk operations needed by this plan. Add session or command access only for the chosen transport. An agent should resolve IDs from live results.

```bash
ecs() { aliyun ecs "$@" --profile "$profile" --region "$region" --RegionId "$region"; }
ecs DescribeAvailableResource --DestinationResource InstanceType --InstanceChargeType PostPaid --IoOptimized optimized
ecs DescribeImages --ImageOwnerAlias system --OSType linux --Architecture x86_64 --ImageName 'ubuntu_24_04_x64*'
```

Page through results. For each viable zone and shape, check its RAM, vCPU, network, boot image minimum, disk tiers and attachment limit. Compare [on-demand](https://help.aliyun.com/zh/ecs/developer-reference/api-ecs-2014-05-26-describeprice) with Spot. Set `drives=0` for a builder that fits on its OS disk. Adjust the network and performance tier arguments to match the launch.

```bash
disks=()
for ((i=1; i<=drives; i++)); do
  disks+=("--DataDisk.$i.Category" "$disk_type" "--DataDisk.$i.Size" "$disk_gib")
done
ecs DescribePrice --ResourceType instance --PriceUnit Hour --Period 1 --Amount 1 \
  --InstanceType "$shape" --ImageId "$image" --InstanceNetworkType vpc \
  --SystemDisk.Category "$os_type" --SystemDisk.Size "$os_gib" "${disks[@]}"
ecs DescribeSpotPriceHistory --ZoneId "$zone" --InstanceType "$shape" --NetworkType vpc
```

- Price disks separately when the quote omits them. For Spot replace the compute component with the bid ceiling. History cannot guarantee capacity.
- Follow the [lifecycle](lifecycle.md). For [RunInstances](https://help.aliyun.com/zh/ecs/developer-reference/api-ecs-2014-05-26-runinstances) use `PostPaid`, `SpotWithPriceLimit` with `SpotPriceLimit` or `NoSpot`, `ClientToken`, private vSwitch and security group, run tags, `AutoReleaseTime` and `DeleteWithInstance` on temporary disks. Expect `DryRunOperation` for native `DryRun=true`. Only then submit the authorized request.
- Use Cloud Assistant to check startup and configure the temporary user. Use a private route or [Session Manager](https://help.aliyun.com/zh/ecs/user-guide/connect-to-an-instance-by-using-ali-instance-cli/) with the same profile, e.g. `ali-instance-cli portforward --profile "$profile" --region "$region" -i "$instance" -r 22 -l "$local_port"`. Never enable an account-wide service without authorization.
- Release matched instances with `DeleteInstances`. Poll `DescribeInstances` and `DescribeDisks`. Reconcile detached disks, public IPs, security groups, vSwitches, VPC and private OSS staging.

## Optional auto-testing runner

For expansion use a pinned [rustfs-spot](https://github.com/rustfs/auto-testing/tree/main/tools/rustfs-spot) checkout. In its repository root run `python -m pip install -e tools/rustfs-spot` in a virtual environment. Add `--runner` to the local check. Use a Session Manager-compatible named profile with the service enabled. Scanner additionally needs AWS CLI v2 and rc.

Generate a private config from `tools/rustfs-spot/run.example.yaml`. Replace account, region, zone, types, bids, disks, peak limits, hourly and run caps, lifetime (at least 31 minutes for this runner) and cleanup reserve. Use `run.manage_cloud_assistant: false` and `run.artifact_transport: ssh-upload`.

```bash
rustfs-spot parse -t "$topology"
rustfs-spot price --config "$run_config" -t "$topology"
```

Check `stripe_contract.uniform` and all quote issues. Stop here for estimates. **Even the runner’s dry run creates temporary networks.** For approved staged expansion supply a multi-pool layout, Linux x86_64 validation package and candidate JSON containing `source_sha`, stable credential-free `package_url` and `package_sha256`.

```bash
rustfs-spot run --config "$run_config" -t "$topology" \
  --suite pool-expansion --staged-expansion --dry-run \
  --artifact "$package" --candidate-manifest "$candidate" --results-dir "$results"
```

Check preflight and cleanup before removing `--dry-run` for an approved live run. Each run owns one cluster and releases it. Use native orchestration for two simultaneous sites. After interruption verify identity and use the actual journal subdirectory with `rustfs-spot destroy --run-dir "$run_dir"`. Never run an account-wide sweep for a single run.
