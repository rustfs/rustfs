# Tencent Cloud

## First use

1. Use the supplied CAM profile. If `tccli` is missing, install the [full CLI](https://cloud.tencent.com/document/product/440/34011) in a private controller environment. Reuse it for later runs.

```bash
python3 -m venv "$HOME/.local/share/rustfs-tccli"
export PATH="$HOME/.local/share/rustfs-tccli/bin:$PATH"
python -m pip install tccli
tccli --version
```

2. If no profile exists, the operator runs `umask 077` then [`tccli configure --profile rustfs-dev`](https://cloud.tencent.com/document/product/440/34012) locally for an existing scoped key or [`tccli sso login --profile rustfs-dev`](https://cloud.tencent.com/document/product/440/132374) if SSO is available. Protect `~/.tccli/` (directory 700, files 600). Never request key values.
3. Select an allowed region from `tccli cvm DescribeRegions --profile "$profile"`. Run the [live check](../SKILL.md). For quotes check STS identity, CVM image, type, quota and pricing access. For execution also check CVM create, describe, tag and terminate, CBS and VPC access and the chosen management channel.

## Read-only quote

```bash
cvm() { tccli cvm "$@" --profile "$profile" --region "$region" --output json; }
cvm DescribeZoneInstanceConfigInfos --Filters '[{"Name":"instance-charge-type","Values":["SPOTPAID"]}]'
cvm DescribeImages --Filters '[{"Name":"image-type","Values":["PUBLIC_IMAGE"]},{"Name":"platform","Values":["Ubuntu"]}]'
```

Page through results. Repeat for `POSTPAID_BY_HOUR`. Pick an available zone, compatible image, shape, system disk and data disks. Generate the [quote](https://cloud.tencent.com/document/product/213/15726) from the resolved values. For a builder without data disks set `drives=0`.

```bash
data=$(python3 - "$drives" "${disk_type:-}" "${disk_gib:-}" <<'PY'
import json, sys
count, kind, size = sys.argv[1:]
print(json.dumps([{"DiskType": kind, "DiskSize": int(size)} for _ in range(int(count))]))
PY
)
cvm InquiryPriceRunInstances --Placement "{\"Zone\":\"$zone\"}" --ImageId "$image" \
  --InstanceType "$shape" --InstanceChargeType "$billing" --InstanceCount 1 \
  --SystemDisk "{\"DiskType\":\"$os_type\",\"DiskSize\":$os_gib}" --DataDisks "$data"
```

## Authorized execution

1. Follow the [lifecycle](lifecycle.md). Prepare a [RunInstances](https://cloud.tencent.com/document/api/213/15730) request with the priced inputs, `ClientToken`, private subnet, restricted security group, `TagSpecification` for instances and disks, and expiry (`ActionTimer` where supported). Check CBS retention and any separate charges.
2. Set `DryRun=true` explicitly. A successful preflight returns a request ID. Only then launch within scope. Reconcile partial results with `DescribeInstances` before retrying.
3. For first contact use [TAT](https://cloud.tencent.com/document/api/1340/52695) with `DescribeAutomationAgentStatus`, `RunCommand` and `DescribeInvocationTasks`. Check completion per host. Use private SSH from an authorized controller or internal load host, or scoped private COS staging for large files. The Alibaba runner does not manage CVMs.
4. [Terminate](https://cloud.tencent.com/document/product/213/4930) matched CVMs via `TerminateInstances`. Check `DescribeInstances`, the recycle bin, CBS `DescribeDisks`, IPs, networking and COS. A stopped host or accepted delete request does not prove release.
