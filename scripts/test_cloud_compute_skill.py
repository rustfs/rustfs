#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Offline contracts for the cloud-compute skill. No accounts, SSH hosts or cloud calls."""

import hashlib
import json
import os
import re
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
TOOLS = ROOT / ".agents/skills/cloud-compute/scripts"


class CloudCompute(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.env = {"HOME": str(self.root), "PATH": f"{self.root}:{os.environ['PATH']}"}
        self.trace = self.root / "trace"
        self.env["TRACE"] = str(self.trace)

    def stub(self, name, body):
        path = self.root / name
        path.write_text('#!/bin/bash\nset -eu\necho "$0 $*" >> "$TRACE"\n' + body)
        path.chmod(0o755)

    def call(self, *args, status=0):
        result = subprocess.run(args, cwd=ROOT, env=self.env, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, status, result.stderr)
        return result.stdout + result.stderr

    def cloud(self, *args, provider="aliyun", status=0):
        return self.call(sys.executable, TOOLS / "cloud.py", provider, *args, status=status)

    def plan(self, *args, status=0):
        self.env["PATH"] = str(self.root)
        result = self.call(sys.executable, TOOLS / "plan.py", *args, status=status)
        self.assertFalse(self.trace.exists())
        return json.loads(result)

    def test_plan_prefers_equivalent_local_work_without_credentials(self):
        self.stub("aliyun", "exit 1")
        self.assertEqual(self.plan("--local-seconds", "45", "--remaining-seconds", "45")["route"], "local")
        self.assertEqual(self.plan("--local-seconds", "46", "--remaining-seconds", "45", status=1)["route"], "quote-only")

    def test_plan_counts_parallel_commitments_and_cleanup_before_cloud_preflight(self):
        batch = ("--cloud-seconds", "45", "--remaining-seconds", "45", "--budget", "1.00",
                 "--spent", "0.1", "--committed", "0.2", "--stage-ceiling", "0.30", "--stage-ceiling", "0.35")
        self.assertEqual(self.plan(*batch, status=1)["route"], "quote-only")
        exact = (*batch, "--cleanup-reserve", "0.05")
        self.assertEqual(self.plan(*exact), {"route": "cloud-preflight", "headroom": "0.00"})
        self.assertEqual(self.plan(*exact, "--local-seconds", "40")["route"], "local")
        self.assertEqual(self.plan(*exact, "--local-seconds", "46")["route"], "cloud-preflight")
        self.assertEqual(self.plan(*batch, "--cleanup-reserve", "0.051", status=1)["route"], "quote-only")
        self.assertEqual(self.plan("--cloud-seconds", "46", *exact[2:], status=1)["route"], "quote-only")
        self.call(sys.executable, TOOLS / "plan.py", "--remaining-seconds", "10", "--local-seconds", "0", status=2)
        for invalid in ("-1", "NaN", "inf"):
            self.call(sys.executable, TOOLS / "plan.py", *batch, "--cleanup-reserve", invalid, status=2)

    def test_intermediate_impact_uses_the_entire_verified_range(self):
        from test_ci_plan import Repository

        repo = Repository(self.root)
        repo.policy["rollout"] = "enforced"
        repo.write(".config/ci-plan.json", json.dumps(repo.policy))
        base = repo.commit()

        def impact(head):
            result = subprocess.run([sys.executable, "-IB", TOOLS / "impact.py", base, head],
                                    cwd=self.root, env=self.env, capture_output=True, text=True, timeout=20)
            self.assertEqual(result.returncode, 0, result.stderr)
            return json.loads(result.stdout)

        repo.write("docs/test.md", "example")
        docs = repo.commit()
        self.assertEqual(impact(docs)["scope"], "docs")
        repo.write("crates/e2e_test/src/lib.rs", "// change a scenario")
        self.assertEqual(impact(repo.commit())["scope"], "e2e")
        repo.write("leaf/src/lib.rs", "// implementation")
        repo.commit()
        repo.write("docs/test.md", "later edit")
        changed = impact(repo.commit())
        self.assertEqual(changed["scope"], "packages")
        self.assertEqual(changed["packages"], ["consumer", "core", "leaf", "rustfs"])
        self.assertEqual(changed["paths"], ["crates/e2e_test/src/lib.rs", "docs/test.md", "leaf/src/lib.rs"])
        self.assertTrue(changed["e2e_changed"])
        repo.write("Cargo.lock", "# shared input")
        self.assertEqual(impact(repo.commit())["scope"], "review")

    def test_local_check_is_offline_and_reports_every_missing_tool(self):
        self.env["PATH"] = str(self.root)
        result = self.cloud("--runner", status=1)
        for name in ("aliyun", "rustfs-spot", "ali-instance-cli", "bsdtar"):
            self.assertIn(name, result)
        self.stub("aliyun", "exit 1")
        self.assertIn("No cloud calls", self.cloud())
        self.assertFalse(self.trace.exists())

    def test_bootstrap_check_never_installs(self):
        self.stub("apt-get", "exit 9")
        self.stub("sudo", "exit 9")
        self.stub("rustup", '[[ $1 == run ]]')
        for tool in ("cc", "c++", "make", "pkg-config", "cmake", "clang", "git", "curl", "python3", "sha256sum", "df"):
            self.stub(tool, "exit 0")
        bash = shutil.which("bash")
        self.env["PATH"] = str(self.root)
        self.call(bash, TOOLS / "bootstrap.sh", "--check", status=2 if os.geteuid() == 0 else 0)
        if self.trace.exists():
            self.assertNotRegex(self.trace.read_text(), "install|sudo|apt-get")

    def test_live_read_and_redacted_error(self):
        self.stub("aliyun", """case "$2" in
  GetCallerIdentity) echo '{"IdentityType":"RAMUser","AccountId":"123"}' ;;
  DescribeZones) echo '{"Zones":{"Zone":[{"ZoneId":"cn-test-a"}]}}' ;;
  *) exit 1 ;;
esac""")
        args = ("--region", "cn-test", "--profile", "test", "--live")
        self.assertEqual(json.loads(self.cloud(*args))["zones_seen"], 1)
        self.assertIn("--profile test", self.trace.read_text())
        self.assertIn("mismatch", self.cloud(*args, "--account", "321", status=1))
        self.assertEqual(self.trace.read_text().count("DescribeZones"), 1)
        self.stub("aliyun", "echo PRIVATE_DETAIL >&2; echo PRIVATE_DETAIL; exit 1")
        self.assertNotIn("PRIVATE_DETAIL", self.cloud(*args, status=1))

    def test_aliyun_account_profile_keeps_advice_off_stdout(self):
        self.stub("aliyun", """case "$2" in
  GetCallerIdentity) echo '{"IdentityType":"Account","AccountId":"123"}' ;;
  DescribeZones) echo '{"Zones":{"Zone":[{"ZoneId":"cn-test-a"}]}}' ;;
  *) exit 1 ;;
esac""")
        args = [sys.executable, TOOLS / "cloud.py", "aliyun", "--live", "--region", "cn-test", "--account", "123"]
        result = subprocess.run(args, cwd=ROOT, env=self.env, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["zones_seen"], 1)
        self.assertIn("dedicated RAM user or role", result.stderr)

    def test_aliyun_rejects_invalid_or_mismatched_identity_before_resource_reads(self):
        self.stub("aliyun", 'echo "$CALLER"')
        for caller, error in (
            ({"IdentityType": "Account", "AccountId": "321"}, "mismatch"),
            ({"IdentityType": "Account", "AccountId": "invalid"}, "No valid account ID"),
            ({"IdentityType": "Unknown", "AccountId": "123"}, "Invalid identity type"),
            ({"AccountId": "123"}, "Invalid identity type"),
        ):
            with self.subTest(caller=caller):
                self.env["CALLER"] = json.dumps(caller)
                self.assertIn(error, self.cloud("--live", "--region", "cn-test", "--account", "123", status=1))
        self.assertNotIn("DescribeZones", self.trace.read_text())

    def test_aliyun_inventory_reads_every_page_and_detects_partial_results(self):
        args = ("--live", "--region", "cn-test", "--run-id", "cc-test", "--account", "123")
        self.stub("aliyun", """case "$2" in
  GetCallerIdentity) echo '{"IdentityType":"AssumedRoleUser","AccountId":"123"}' ;;
  DescribeInstances) echo '{"Instances":{"Instance":[]}}' ;;
  DescribeDisks)
    if [[ $* == *--NextToken* && -z ${LOOP:-} ]]; then
      echo '{"Disks":{"Disk":[{"DiskId":"d-second"}]}}'
    else
      echo '{"Disks":{"Disk":[{"DiskId":"d-first"}]},"NextToken":"more"}'
    fi ;;
  *) exit 1 ;;
esac""")
        self.assertEqual(json.loads(self.cloud(*args, status=2))["disks"], ["d-first", "d-second"])
        self.assertIn("--Tag.1.Key run_id --Tag.1.Value cc-test", self.trace.read_text())
        self.env["LOOP"] = "yes"
        self.assertIn("Incomplete", self.cloud(*args, status=1))

    def test_tencent_inventory_distinguishes_empty_missing_and_paginated(self):
        args = ("--live", "--region", "ap-test", "--run-id", "cc-test", "--account", "123")
        self.stub("tccli", """case "$2" in
  GetCallerIdentity) echo '{"Response":{"Type":"CAMUser","AccountId":"123","UserId":"456"}}' ;;
  DescribeInstances)
    if [[ ${PAGE:-} == two ]]; then
      if [[ $* == *'--Offset 1'* ]]; then id=ins-b; else id=ins-a; fi
      printf '{"InstanceSet":[{"InstanceId":"%s"}],"TotalCount":2}' "$id"
    else echo '{"InstanceSet":[],"TotalCount":0}'; fi ;;
  DescribeDisks)
    if [[ ${PAGE:-} == missing ]]; then echo '{}'; else echo '{"DiskSet":[],"TotalCount":0}'; fi ;;
  *) exit 1 ;;
esac""")
        self.assertEqual(json.loads(self.cloud(*args, provider="tencent"))["instances"], [])
        self.assertIn("tag:run_id", self.trace.read_text())
        self.env["PAGE"] = "missing"
        self.assertIn("Incomplete", self.cloud(*args, provider="tencent", status=1))
        self.env["PAGE"] = "two"
        result = self.cloud(*args, provider="tencent", status=2)
        self.assertEqual(json.loads(result)["instances"], ["ins-a", "ins-b"])

    def test_disk_estimates_cover_the_documented_matrix(self):
        table = (TOOLS.parent / "references/deploy.md").read_text()
        rows = re.findall(r"^\| [^|]+ \| `([0-9x*+]+)` \| (\d+) / (\d+) \| (\d+)", table, re.M)
        self.assertTrue(rows)
        for layout, nodes, disks, width in rows:
            with self.subTest(layout=layout):
                result = self.call(sys.executable, TOOLS / "disks.py", layout, "--width", width,
                                   "--parity", "0", "--peak-set-gib", "0", "--extra-gib", "0.1",
                                   "--reserve-pct", "20", "--min-gib", "5", "--step-gib", "1")
                self.assertEqual(json.loads(result), {"storage_nodes": int(nodes), "data_drives": int(disks),
                                                     "per_drive_gib": 5, "raw_gib": 5 * int(disks)})

    def test_disk_rounding_and_rejections(self):
        args = (sys.executable, TOOLS / "disks.py", "--width", "16", "--parity", "4", "--peak-set-gib", "48",
                "--extra-gib", "1", "--min-gib", "5", "--step-gib", "2")
        self.assertEqual(json.loads(self.call(*args, "4x4", "--reserve-pct", "20"))["raw_gib"], 112)
        self.assertIn("width", self.call(*args, "4x4+3x2", "--reserve-pct", "20", status=2))
        self.assertIn("reserve", self.call(*args, "4x4", "--reserve-pct", "100", status=2))

    def test_parallel_build_propagates_failure_and_keeps_success(self):
        self.stub("rustc", "echo test-compiler")
        self.stub("cargo", """[[ $* == 'build --locked --release -p rustfs --bin rustfs -j 2' ]]
[[ $PWD != */bad ]] || exit 7
mkdir -p "$CARGO_TARGET_DIR/release"
echo built > "$CARGO_TARGET_DIR/release/rustfs" """)
        for label in ("good", "bad"):
            path = self.root / label
            path.mkdir()
            (path / "Cargo.toml").touch()
            (path / "Cargo.lock").touch()
        out = self.root / "fresh batch"
        script = shutil.copy(TOOLS / "build.sh", self.root)
        # The worker deliberately refuses root, including in container-based CI.
        run_as = {}
        if os.geteuid() == 0:
            shutil.chown(self.root, user="nobody")
            run_as["user"] = "nobody"
        for labels in (["bad", "good"], ["good"]):
            result = subprocess.run(["bash", script, out, "2", *labels], cwd=self.root, env=self.env,
                                    capture_output=True, timeout=20, **run_as)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertFalse((out / "bad/rustfs.sha256").exists())
            self.assertIn(hashlib.sha256(b"built\n").hexdigest(), (out / "good/rustfs.sha256").read_text())

    def test_hook_requires_all_nodes_and_empty_bucket(self):
        if not shutil.which("timeout"):
            # Bound the fake SSH/SCP commands on hosts without GNU coreutils.
            self.stub("timeout", """exec python3 -c 'import subprocess, sys
sys.exit(subprocess.call(sys.argv[2:], timeout=int(sys.argv[1])))' "$@" """)
        self.stub("ssh", """if [[ $* == *'bash -s'* ]]; then bash -n; else cat >/dev/null; fi
if [[ ${FAIL_NODE:-} && $* == *node2*verify* ]]; then exit 6; fi""")
        self.stub("scp", "exit 0")
        self.stub("aws", """[[ $AWS_ACCESS_KEY_ID != inherited ]]
if [[ $* == *list-objects-v2* ]]; then echo "${OBJECTS:-0}"; fi""")
        binary = self.root / "candidate"
        binary.write_bytes(b"fixture")
        binary.chmod(0o700)
        evidence = self.root / "leg.env"
        self.env.update(LAB_RUN_ID="cc-123456abcdef", LAB_NODES="2", LAB_DRIVES="2",
                        LAB_SSH_CONFIG="fixture", AWS_ACCESS_KEY_ID="inherited",
                        HOTPATH_ABBA_BUCKET="rustfs-abba-test-a1", HOTPATH_ABBA_DRIVE_SYNC="true",
                        HOTPATH_ABBA_BINARY=str(binary), HOTPATH_ABBA_LEG="A1", HOTPATH_ABBA_PHASE="baseline",
                        HOTPATH_ABBA_BINARY_SHA256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                        HOTPATH_ABBA_DEPLOY_EVIDENCE_FILE=str(evidence))
        hook = ("bash", TOOLS / "abba-deploy.sh")
        self.env["HOTPATH_ABBA_BINARY_SHA256"] = "0" * 64
        self.call(*hook, status=1)
        self.assertFalse(self.trace.exists(), "invalid local inputs contacted a node")
        self.env["HOTPATH_ABBA_BINARY_SHA256"] = hashlib.sha256(binary.read_bytes()).hexdigest()
        self.call(*hook, "--stage", binary, self.root / "missing", status=1)
        self.assertFalse(self.trace.exists())
        self.call(*hook, "--stage", binary, binary)
        copies = [line for line in self.trace.read_text().splitlines() if line.startswith(f"{self.root}/scp ")]
        self.assertEqual(len(copies), 2, "one copy per host for an identical-binary control")
        baseline = self.root / "baseline"
        baseline.write_bytes(b"baseline")
        baseline.chmod(0o700)
        self.call(*hook, "--stage", baseline, binary)
        copies = [line for line in self.trace.read_text().splitlines() if line.startswith(f"{self.root}/scp ")]
        self.assertEqual(len(copies), 6)
        for node in ("node1", "node2"):
            for source in (baseline, binary):
                digest = hashlib.sha256(source.read_bytes()).hexdigest()
                self.assertTrue(any(line.endswith(f"{source} {node}:cc-123456abcdef/{digest}") for line in copies[2:]))
        self.env["FAIL_NODE"] = "yes"
        self.call(*hook, status=6)
        self.assertFalse(evidence.exists())
        self.assertNotIn("create-bucket", self.trace.read_text())
        del self.env["FAIL_NODE"]
        self.env["OBJECTS"] = "1"
        self.call(*hook, status=1)
        self.assertFalse(evidence.exists())
        self.env["OBJECTS"] = "0"
        self.call(*hook)
        self.assertIn("dataset_reset=true", evidence.read_text())
        before = self.trace.read_text()
        self.call(*hook, status=1)
        self.assertEqual(self.trace.read_text(), before)


if __name__ == "__main__":
    unittest.main()
