#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Read-only controller checks. Never print CLI output, profile contents or tokens."""

import argparse
import json
import re
import shutil
import subprocess
import sys


def query(args, service, action, *params):
    cmd = [args.cli, service, action, "--profile", args.profile, "--region", args.region]
    if args.provider == "tencent":
        cmd.extend(["--output", "json"])
    elif service == "ecs":
        cmd.extend(["--RegionId", args.region])
    try:
        result = subprocess.run(cmd + list(params), stdin=subprocess.DEVNULL, capture_output=True,
                                check=True, timeout=30)
        data = json.loads(result.stdout)
        if args.provider == "tencent" and isinstance(data, dict):
            data = data.get("Response", data)
        if not isinstance(data, dict) or "Error" in data or "Code" in data:
            raise ValueError
        return data
    except (ValueError, OSError, subprocess.SubprocessError):
        sys.exit(f"{service}.{action} failed. Check profile expiry, region, permissions and connectivity locally.")


def identity(args):
    data = query(args, "sts", "GetCallerIdentity")
    account = data.get("AccountId")
    if not isinstance(account, str) or not account.isascii() or not account.isdecimal():
        sys.exit("No valid account ID in STS response.")
    if args.account and account != args.account:
        sys.exit("Account mismatch. Stop before querying resources.")
    if args.provider == "aliyun":
        identity_type = data.get("IdentityType")
        if identity_type == "Account":
            print("For least privilege, consider a dedicated RAM user or role.", file=sys.stderr)
        elif identity_type not in ("RAMUser", "AssumedRoleUser"):
            sys.exit("Invalid identity type in STS response.")
    elif data.get("Type") not in ("CAMUser", "CAMRole") or not data.get("UserId") or data["UserId"] == account:
        sys.exit("Use a dedicated CAM sub-account or role.")
    return account


def inventory(args, kind):
    """Collect one resource type. Any incomplete page invalidates the result."""
    ids = set()
    token = ""
    seen = set()
    total = None
    for _ in range(100):
        action = f"Describe{kind}s"
        if args.provider == "aliyun":
            params = ["--Tag.1.Key", "run_id", "--Tag.1.Value", args.run_id, "--MaxResults", "100"]
            if token:
                params.extend(["--NextToken", token])
            data = query(args, "ecs", action, *params)
            rows = data[kind + "s"][kind]
            token = data.get("NextToken", "")
            if not isinstance(token, str) or token in seen:
                raise ValueError
            seen.add(token)
        else:
            tags = [{"Name": "tag:run_id", "Values": [args.run_id]}]
            service = "cvm" if kind == "Instance" else "cbs"
            data = query(args, service, action, "--Filters", json.dumps(tags),
                         "--Limit", "100", "--Offset", str(len(ids)))
            rows = data[kind + "Set"]
        if args.provider == "tencent" or "TotalCount" in data:
            count = data["TotalCount"]
            if type(count) is not int or count < 0 or (total is not None and total != count):
                raise ValueError
            total = count
        if not isinstance(rows, list):
            raise ValueError
        for row in rows:
            key = row[kind + "Id"]
            pattern = r"(i|ins)-[a-z0-9]+" if kind == "Instance" else r"(d|disk)-[a-z0-9]+"
            if not isinstance(key, str) or not re.fullmatch(pattern, key) or key in ids:
                raise ValueError
            ids.add(key)
        if total is not None and len(ids) > total:
            raise ValueError
        if not token and (total is None or len(ids) == total):
            return sorted(ids)
        if not rows or (args.provider == "aliyun" and not token):
            raise ValueError
    raise ValueError


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("provider", choices=("aliyun", "tencent"))
    parser.add_argument("--profile", default="rustfs-dev")
    parser.add_argument("--region", help="One authorized region for live reads")
    parser.add_argument("--account", help="Expected account ID, required for inventory")
    parser.add_argument("--runner", action="store_true", help="Also check Alibaba rustfs-spot expansion tools")
    parser.add_argument("--live", action="store_true", help="Check identity and region access")
    parser.add_argument("--run-id", help="List tagged VMs and disks only. Exit 2 if any remain.")
    args = parser.parse_args()
    if args.live and not args.region:
        parser.error("--live needs --region")
    if args.run_id is not None and not (args.live and args.account and re.fullmatch("[a-z0-9][a-z0-9-]{0,62}", args.run_id)):
        parser.error("inventory needs --live, --account and a lowercase run ID")
    if args.runner and args.provider != "aliyun":
        parser.error("--runner is Alibaba Cloud only")
    args.cli = "aliyun" if args.provider == "aliyun" else "tccli"
    tools = [args.cli]
    if args.runner:
        tools += ["rustfs-spot", "ali-instance-cli", "ssh", "scp", "ssh-keygen", "bsdtar"]
    missing = [name for name in tools if not shutil.which(name)]
    if missing:
        sys.exit("Missing tools: " + ", ".join(missing))
    if not args.live:
        print("Local tools found. No cloud calls made.")
        return 0

    account = identity(args)
    try:
        if args.run_id:
            result = {"instances": inventory(args, "Instance"), "disks": inventory(args, "Disk")}
            print(json.dumps({"scope": "run_id tagged compute and disks only", **result}))
            return 2 if any(result.values()) else 0
        if args.provider == "aliyun":
            zones = query(args, "ecs", "DescribeZones")["Zones"]["Zone"]
        else:
            zones = query(args, "cvm", "DescribeZones")["ZoneSet"]
        field = "ZoneId" if args.provider == "aliyun" else "Zone"
        if not isinstance(zones, list) or not zones or not all(isinstance(z, dict) and z.get(field) for z in zones):
            raise ValueError
        print(json.dumps({"account": account, "region": args.region, "zones_seen": len(zones),
                          "scope": "identity and zone visibility only"}))
        return 0
    except (KeyError, TypeError, ValueError):
        sys.exit("Incomplete or inconsistent inventory. Verify the account and retry before proceeding.")


if __name__ == "__main__":
    sys.exit(main())
