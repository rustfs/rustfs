#!/usr/bin/env python3
"""VMSS lifecycle and jumpbox inventory checks for the performance workflow."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))

import performance_vmss as vmss


ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github/workflows/rustfs-performance-test.yml"
IPS = ["10.0.0.5", "10.0.0.8", "10.0.0.6", "10.0.0.7"]
STALE_IP = "10.9.9.9"


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class FakeRunner:
    def __init__(self, fleet: "Fleet"):
        self.fleet = fleet

    def run(self, args, *, check=True, cwd=None, timeout=None, env=None):
        self.fleet.calls.append((list(args), cwd, env))
        result = self.fleet.handle(list(args))
        if check and result.returncode != 0:
            raise vmss.CommandFailed(list(args), result.returncode, result.stdout, result.stderr)
        return result


class Fleet:
    def __init__(self, paths: vmss.Paths):
        self.paths = paths
        self.calls: list[tuple[list[str], object, object]] = []
        self.capacity = 0
        self.lists_since_scale = 0
        self.not_ready_polls = 1
        self.boot_failures = 1
        self.boot_attempts: dict[str, int] = {}
        self.scale_errors: list[str] = []
        self.scale_error_forever = ""
        self.read_errors_after_scale: list[str] = []
        self.accept_read_errors = False
        self.account_error = ""
        self.addresses = list(IPS)
        self.append_hosts = False
        self.append_ansible = False
        self.host_key_failure = False
        self.bad_primary = False
        self.nic_text: str | None = None

    def handle(self, args: list[str]) -> vmss.CommandResult:
        if args[:2] == ["az", "account"]:
            if self.account_error:
                return vmss.CommandResult(1, "", self.account_error)
            return vmss.CommandResult(0, "lab-subscription\n", "")
        if args[:3] == ["az", "vmss", "scale"]:
            if self.scale_error_forever:
                return vmss.CommandResult(2, "", self.scale_error_forever)
            if self.scale_errors:
                return vmss.CommandResult(2, "", self.scale_errors.pop(0))
            self.capacity = int(args[args.index("--new-capacity") + 1])
            self.lists_since_scale = 0
            self.accept_read_errors = self.capacity == 0
            return vmss.CommandResult(0, "", "")
        if self.accept_read_errors and self.read_errors_after_scale and args[:2] == ["az", "vmss"]:
            return vmss.CommandResult(1, "", self.read_errors_after_scale.pop(0))
        if args[:3] == ["az", "vmss", "show"]:
            return vmss.CommandResult(0, f"{self.capacity}\n", "")
        if args[:3] == ["az", "vmss", "list-instances"]:
            return vmss.CommandResult(0, self.instance_json(), "")
        if args[:4] == ["az", "vmss", "nic", "list"]:
            if self.nic_text is not None:
                return vmss.CommandResult(0, self.nic_text, "")
            text = "\n".join(self.addresses) + "\n" if self.capacity == 4 else ""
            return vmss.CommandResult(0, text, "")
        if args[0] in {"ssh-keygen", "sudo", "ansible-doc"}:
            return vmss.CommandResult(0, "", "")
        if args[0] == "ssh":
            return self.ssh(args[-2], args[-1])
        if args[0].endswith("ip_list.sh"):
            self.write_inventory()
            return vmss.CommandResult(0, "inventory refreshed\n", "")
        if args[0] == "ansible-playbook":
            return vmss.CommandResult(0, "mounted\n", "")
        raise AssertionError(args)

    def instance_json(self) -> str:
        if self.capacity == 0:
            return "[]\n"
        self.lists_since_scale += 1
        ready = self.lists_since_scale > self.not_ready_polls
        state = "Succeeded" if ready else "Creating"
        # A missing power state must not block once provisioning succeeded.
        # Azure omits it unless the instance view is expanded.
        power = None if ready else "VM starting"
        return json.dumps([{"provisioningState": state, "powerState": power}] * self.capacity) + "\n"

    def ssh(self, destination: str, remote: str) -> vmss.CommandResult:
        if "boot-finished" in remote:
            if self.host_key_failure:
                return vmss.CommandResult(255, "", "WARNING: REMOTE HOST IDENTIFICATION HAS CHANGED!")
            self.boot_attempts[destination] = self.boot_attempts.get(destination, 0) + 1
            if self.boot_attempts[destination] <= self.boot_failures:
                return vmss.CommandResult(255, "", "Connection refused")
            return vmss.CommandResult(0, "", "")
        if "hostname -I" in remote:
            address = self.addresses[int(destination.rsplit("vm", 1)[1])]
            if self.bad_primary:
                return vmss.CommandResult(0, f"172.17.0.1 {address}\n", "")
            return vmss.CommandResult(0, f"{address}\n", "")
        if "findmnt" in remote:
            return vmss.CommandResult(0, "", "")
        raise AssertionError(remote)

    def write_inventory(self) -> None:
        key = str(self.paths.ssh_key)
        blocks = [""]
        for index, address in enumerate(self.addresses):
            blocks.extend([
                f"Host vm{index:03d}",
                f"    HostName {address}",
                "    Port 22",
                "    User azureuser",
                f"    IdentityFile {key}",
                "",
            ])
        self.paths.ssh_config.write_text("\n".join(blocks) + "\n", encoding="utf-8")
        existing = self.paths.hosts_file.read_text(encoding="utf-8") if self.paths.hosts_file.exists() else ""
        kept = existing.splitlines() if self.append_hosts else [
            line for line in existing.splitlines() if "rustfs-node" not in line
        ]
        kept.extend(f"{address} rustfs-node{index}" for index, address in enumerate(self.addresses, start=1))
        self.paths.hosts_file.write_text("\n".join(kept) + "\n", encoding="utf-8")
        previous = ""
        if self.append_ansible and self.paths.ansible_hosts.exists():
            previous = self.paths.ansible_hosts.read_text(encoding="utf-8")
            if previous and not previous.endswith("\n"):
                previous += "\n"
        lines = [
            f"{address} ansible_python_interpreter=/usr/bin/python3 "
            f"ansible_user=azureuser ansible_ssh_private_key_file={key}"
            for address in self.addresses
        ]
        self.paths.ansible_hosts.write_text(previous + "[testing]\n" + "\n".join(lines) + "\n", encoding="utf-8")


def make_config(root: Path, **overrides) -> vmss.Config:
    iac = root / "iac"
    ansible = iac / "ansible"
    ansible.mkdir(parents=True, exist_ok=True)
    script = iac / "ip_list.sh"
    script.write_text("#!/bin/sh\n", encoding="utf-8")
    script.chmod(0o755)
    (ansible / "disks-xfs.yml").write_text("- hosts: testing\n", encoding="utf-8")
    key = root / "id_rsa_terraform"
    key.write_text("key\n", encoding="utf-8")
    hosts = root / "hosts"
    hosts.write_text(f"127.0.0.1 localhost\n{STALE_IP} rustfs-node1\n{STALE_IP} rustfs-node2\n", encoding="utf-8")
    inventory = root / "ansible-hosts"
    inventory.write_text("[testing]\n10.1.1.1 ansible_user=azureuser\n", encoding="utf-8")
    paths = vmss.Paths(
        iac_dir=iac,
        hosts_file=hosts,
        ansible_hosts=inventory,
        ssh_config=root / "ssh-config",
        known_hosts=root / ".ssh" / "known_hosts",
        ssh_key=key,
    )
    values = dict(
        resource_group="RUSTFS-PF-RG",
        vmss_name="RustFS-PF",
        capacity=4,
        nodes=vmss.TOPOLOGY,
        ssh_user="azureuser",
        paths=paths,
        scale_retry_timeout=600,
        scale_timeout=30,
        provision_timeout=30,
        ssh_timeout=30,
        teardown_timeout=30,
        poll_seconds=1,
    )
    values.update(overrides)
    return vmss.Config(**values)


def commands(fleet: Fleet) -> list[list[str]]:
    return [args for args, _cwd, _env in fleet.calls]


class InventoryTests(unittest.TestCase):
    def write_good(self, root: Path, addresses: list[str] = IPS) -> vmss.Paths:
        config = make_config(root)
        paths = config.paths
        key = str(paths.ssh_key)
        blocks = [""]
        for index, address in enumerate(addresses):
            blocks.extend([
                f"Host vm{index:03d}", f"    HostName {address}", "    Port 22",
                "    User azureuser", f"    IdentityFile {key}", "",
            ])
        paths.ssh_config.write_text("\n".join(blocks), encoding="utf-8")
        node_lines = [f"{address} rustfs-node{index}" for index, address in enumerate(addresses, start=1)]
        paths.hosts_file.write_text("127.0.0.1 localhost\n" + "\n".join(node_lines) + "\n", encoding="utf-8")
        ansible = ["[testing]"]
        ansible.extend(
            f"{address} ansible_python_interpreter=/usr/bin/python3 "
            f"ansible_user=azureuser ansible_ssh_private_key_file={key}"
            for address in addresses
        )
        paths.ansible_hosts.write_text("\n".join(ansible) + "\n", encoding="utf-8")
        return paths

    def test_matching_files_accept_one_address_per_node(self):
        with tempfile.TemporaryDirectory() as directory:
            paths = self.write_good(Path(directory))
            self.assertEqual(
                vmss.validate_lab_files(paths, vmss.TOPOLOGY, "azureuser", paths.ssh_key),
                IPS,
            )

    def test_repeated_refresh_rejects_accumulated_entries(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paths = self.write_good(root)
            with paths.hosts_file.open("a", encoding="utf-8") as handle:
                handle.write(f"{STALE_IP} rustfs-node1\n")
            with self.assertRaisesRegex(vmss.LabInventoryError, "stale"):
                vmss.validate_lab_files(paths, vmss.TOPOLOGY, "azureuser", paths.ssh_key)
            paths.ansible_hosts.write_text(
                paths.ansible_hosts.read_text(encoding="utf-8") + "[web]\n10.2.2.2\n",
                encoding="utf-8",
            )
            self.write_good(root)
            with paths.ansible_hosts.open("a", encoding="utf-8") as handle:
                handle.write("[web]\n10.2.2.2\n")
            with self.assertRaisesRegex(vmss.LabInventoryError, r"\[testing\]"):
                vmss.validate_lab_files(paths, vmss.TOPOLOGY, "azureuser", paths.ssh_key)
            self.write_good(root)
            with paths.ssh_config.open("a", encoding="utf-8") as handle:
                handle.write("Host jumpbox\n    HostName 10.3.3.3\n")
            with self.assertRaisesRegex(vmss.LabInventoryError, "vm000"):
                vmss.validate_lab_files(paths, vmss.TOPOLOGY, "azureuser", paths.ssh_key)

    def test_swapped_node_order_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            paths = self.write_good(Path(directory))
            text = paths.hosts_file.read_text(encoding="utf-8").replace(
                f"{IPS[0]} rustfs-node1", f"{IPS[1]} rustfs-node1", 1,
            ).replace(f"{IPS[1]} rustfs-node2", f"{IPS[0]} rustfs-node2", 1)
            paths.hosts_file.write_text(text, encoding="utf-8")
            with self.assertRaisesRegex(vmss.LabInventoryError, "rustfs-node"):
                vmss.validate_lab_files(paths, vmss.TOPOLOGY, "azureuser", paths.ssh_key)


class LifecycleTests(unittest.TestCase):
    def prepare(self, root: Path, **overrides):
        config = make_config(root, **overrides)
        fleet = Fleet(config.paths)
        return config, fleet, FakeRunner(fleet), FakeClock()

    def test_up_refreshes_inventory_once_and_drops_stale_names(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config, fleet, runner, clock = self.prepare(root)
            previous = os.environ.get("RUSTFS_SECRET_KEY")
            os.environ["RUSTFS_SECRET_KEY"] = "s3cret-value"
            try:
                vmss.bring_up(config, runner, clock)
            finally:
                if previous is None:
                    os.environ.pop("RUSTFS_SECRET_KEY", None)
                else:
                    os.environ["RUSTFS_SECRET_KEY"] = previous
            played = [call for call in fleet.calls if call[0][0] == "ansible-playbook"]
            self.assertEqual(len(played), 1)
            args, cwd, env = played[0]
            self.assertEqual(args[1:3], ["-i", str(config.paths.ansible_hosts)])
            self.assertEqual(cwd, config.paths.iac_dir / "ansible")
            self.assertEqual(env["ANSIBLE_HOST_KEY_CHECKING"], "False")
            self.assertNotIn("s3cret-value", " ".join(env.values()))
            ordered = [args for args, _cwd, _env in fleet.calls]
            touch_at = next(index for index, args in enumerate(ordered) if args[:2] == ["sudo", "touch"])
            script_at = next(index for index, args in enumerate(ordered) if args[0].endswith("ip_list.sh"))
            play_at = next(index for index, args in enumerate(ordered) if args[0] == "ansible-playbook")
            self.assertLess(touch_at, script_at)
            self.assertLess(script_at, play_at)
            self.assertNotIn(STALE_IP, config.paths.hosts_file.read_text(encoding="utf-8"))
            self.assertEqual(config.paths.hosts_file.read_text(encoding="utf-8").count("rustfs-node"), 4)
            self.assertNotIn("[web]", config.paths.ansible_hosts.read_text(encoding="utf-8"))
            scales = [args for args in commands(fleet) if args[:3] == ["az", "vmss", "scale"]]
            self.assertEqual(scales, [[
                "az", "vmss", "scale", "--resource-group", "RUSTFS-PF-RG",
                "--name", "RustFS-PF", "--new-capacity", "4",
            ]])

    def test_up_drains_leftover_instances_before_allocating(self):
        with tempfile.TemporaryDirectory() as directory:
            config, fleet, runner, clock = self.prepare(Path(directory))
            fleet.capacity = 2
            vmss.bring_up(config, runner, clock)
            scales = [
                args[args.index("--new-capacity") + 1]
                for args in commands(fleet) if args[:3] == ["az", "vmss", "scale"]
            ]
            self.assertEqual(scales, ["0", "4"])

    def test_appended_inventory_stops_before_disk_format(self):
        with tempfile.TemporaryDirectory() as directory:
            config, fleet, runner, clock = self.prepare(Path(directory))
            fleet.append_hosts = True
            with self.assertRaisesRegex(vmss.LabInventoryError, "stale"):
                vmss.bring_up(config, runner, clock)
            self.assertNotIn("ansible-playbook", [args[0] for args in commands(fleet)])

    def test_expired_login_does_not_scale(self):
        with tempfile.TemporaryDirectory() as directory:
            config, fleet, runner, clock = self.prepare(Path(directory))
            fleet.account_error = "ERROR: Please run 'az login' to setup account."
            with self.assertRaisesRegex(vmss.LabInventoryError, "managed identity or service principal"):
                vmss.bring_up(config, runner, clock)
            self.assertFalse(any(args[:3] == ["az", "vmss", "scale"] for args in commands(fleet)))

    def test_quota_failure_is_not_retried(self):
        with tempfile.TemporaryDirectory() as directory:
            config, fleet, runner, clock = self.prepare(Path(directory))
            fleet.scale_errors = ["ERROR: QuotaExceeded: exceeding approved standardFS quota"]
            with self.assertRaisesRegex(vmss.LabInventoryError, "not retried"):
                vmss.bring_up(config, runner, clock)
            self.assertEqual(sum(args[:3] == ["az", "vmss", "scale"] for args in commands(fleet)), 1)

    def test_allocation_failure_is_retried(self):
        with tempfile.TemporaryDirectory() as directory:
            config, fleet, runner, clock = self.prepare(Path(directory))
            fleet.scale_errors = ["ERROR: AllocationFailed: please try again"]
            vmss.bring_up(config, runner, clock)
            self.assertEqual(sum(args[:3] == ["az", "vmss", "scale"] for args in commands(fleet)), 2)
            self.assertEqual(fleet.capacity, 4)

    def test_missing_resource_group_fails_once(self):
        with tempfile.TemporaryDirectory() as directory:
            config, fleet, runner, clock = self.prepare(Path(directory))
            fleet.scale_errors = ["ERROR: ResourceGroupNotFound"]
            with self.assertRaisesRegex(vmss.LabInventoryError, "after 1 attempt"):
                vmss.bring_up(config, runner, clock)
            self.assertEqual(sum(args[:3] == ["az", "vmss", "scale"] for args in commands(fleet)), 1)

    def test_provisioning_timeout_is_explicit(self):
        with tempfile.TemporaryDirectory() as directory:
            config, fleet, runner, clock = self.prepare(Path(directory), provision_timeout=3)
            fleet.not_ready_polls = 100
            with self.assertRaisesRegex(vmss.LabInventoryError, "timed out waiting for VMSS instances"):
                vmss.bring_up(config, runner, clock)
            self.assertNotIn("ip_list.sh", [Path(args[0]).name for args in commands(fleet)])

    def test_stale_host_key_fails_before_ansible(self):
        with tempfile.TemporaryDirectory() as directory:
            config, fleet, runner, clock = self.prepare(Path(directory))
            fleet.host_key_failure = True
            with self.assertRaisesRegex(vmss.LabInventoryError, "host key"):
                vmss.bring_up(config, runner, clock)
            self.assertNotIn("ansible-playbook", [args[0] for args in commands(fleet)])

    def test_primary_address_must_be_the_nic_address(self):
        with tempfile.TemporaryDirectory() as directory:
            config, fleet, runner, clock = self.prepare(Path(directory))
            fleet.bad_primary = True
            with self.assertRaisesRegex(vmss.LabInventoryError, "primary address"):
                vmss.bring_up(config, runner, clock)
            self.assertNotIn("ansible-playbook", [args[0] for args in commands(fleet)])

    def test_non_ipv4_nic_fails_clearly(self):
        with tempfile.TemporaryDirectory() as directory:
            config, fleet, runner, clock = self.prepare(Path(directory))
            fleet.nic_text = "vm000\nvm001\nvm002\nvm003\n"
            with self.assertRaisesRegex(vmss.LabInventoryError, "not IPv4"):
                vmss.bring_up(config, runner, clock)

    def test_down_is_a_no_op_at_zero_and_deletes_leftovers(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config, fleet, runner, clock = self.prepare(root)
            vmss.bring_down(config, runner, clock)
            self.assertFalse(any(args[:3] == ["az", "vmss", "scale"] for args in commands(fleet)))
            fleet.capacity = 2
            fleet.calls.clear()
            vmss.bring_down(config, runner, clock)
            scales = [args for args in commands(fleet) if args[:3] == ["az", "vmss", "scale"]]
            self.assertEqual(scales[0][scales[0].index("--new-capacity") + 1], "0")
            self.assertEqual(fleet.capacity, 0)

    def test_transient_reads_do_not_abort_teardown(self):
        with tempfile.TemporaryDirectory() as directory:
            config, fleet, runner, clock = self.prepare(Path(directory))
            fleet.capacity = 2
            fleet.read_errors_after_scale = [
                "ERROR: (429) Too Many Requests",
                "ERROR: (429) Too Many Requests",
            ]
            vmss.bring_down(config, runner, clock)
            self.assertEqual(fleet.capacity, 0)
            self.assertEqual(fleet.read_errors_after_scale, [])

    def test_auth_error_during_teardown_poll_names_the_login(self):
        with tempfile.TemporaryDirectory() as directory:
            config, fleet, runner, clock = self.prepare(Path(directory))
            fleet.capacity = 2
            fleet.read_errors_after_scale = [
                "ERROR: (429) Too Many Requests",
                "ERROR: Please run 'az login' to setup account.",
            ]
            with self.assertRaisesRegex(vmss.LabInventoryError, "managed identity or service principal"):
                vmss.bring_down(config, runner, clock)

    def test_in_progress_scale_is_retried_past_a_short_attempt_cap(self):
        with tempfile.TemporaryDirectory() as directory:
            config, fleet, runner, clock = self.prepare(Path(directory))
            fleet.capacity = 2
            fleet.scale_errors = ["ERROR: Conflict: AnotherOperationInProgress, being deleted"] * 5
            vmss.bring_down(config, runner, clock)
            scales = [args for args in commands(fleet) if args[:3] == ["az", "vmss", "scale"]]
            self.assertEqual(len(scales), 6)
            self.assertEqual(fleet.capacity, 0)
            fleet.capacity = 2
            fleet.calls.clear()
            fleet.scale_error_forever = "ERROR: Conflict: AnotherOperationInProgress"
            short = vmss.Config(**{**config.__dict__, "scale_retry_timeout": 45})
            with self.assertRaisesRegex(vmss.LabInventoryError, "timed out retrying scale"):
                vmss.bring_down(short, FakeRunner(fleet), clock)
            self.assertGreater(
                sum(args[:3] == ["az", "vmss", "scale"] for args in commands(fleet)), 3,
            )

    def test_topology_and_missing_key_fail_before_azure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config, fleet, runner, clock = self.prepare(root, capacity=3, nodes=("vm000", "vm001", "vm002"))
            with self.assertRaisesRegex(vmss.LabInventoryError, "fixed 4-node"):
                vmss.bring_up(config, runner, clock)
            self.assertEqual(fleet.calls, [])
            config = make_config(root, ssh_user="root")
            fleet = Fleet(config.paths)
            with self.assertRaisesRegex(vmss.LabInventoryError, "azureuser"):
                vmss.bring_up(config, FakeRunner(fleet), clock)
            self.assertEqual(fleet.calls, [])
            # Scale-down still runs when the requested topology is unusable,
            # so a bad input cannot leave a previous cluster allocated.
            down_config = make_config(root, capacity=3, nodes=("vm000",))
            down_fleet = Fleet(down_config.paths)
            down_fleet.capacity = 2
            vmss.bring_down(down_config, FakeRunner(down_fleet), FakeClock())
            self.assertEqual(down_fleet.capacity, 0)
            missing = make_config(root)
            missing.paths.ssh_key.unlink()
            fleet = Fleet(missing.paths)
            with self.assertRaisesRegex(vmss.LabInventoryError, "SSH key"):
                vmss.bring_up(missing, FakeRunner(fleet), FakeClock())
            self.assertEqual(fleet.calls, [])

    def test_cli_rejects_a_non_topology_capacity(self):
        env = os.environ.copy()
        env["PERF_VMSS_CAPACITY"] = "3"
        env["RUSTFS_NODES"] = "vm000 vm001 vm002 vm003"
        result = subprocess.run(
            [sys.executable, str(ROOT / "scripts/performance_vmss.py"), "up"],
            env=env, capture_output=True, text=True, check=False,
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("fixed 4-node", result.stderr)
        self.assertNotIn("Traceback", result.stderr)


class WorkflowContractTests(unittest.TestCase):
    def test_cluster_comes_up_before_admission_and_down_on_every_finish(self):
        text = WORKFLOW.read_text(encoding="utf-8")
        up = text.index("name: Scale performance VMSS up and prepare disks")
        show = text.index("name: Show environment")
        admit = text.index("name: Admit clean shared environment")
        reset = text.index("name: Reset test environment (before)")
        release = text.index("name: Release environment only after successful cleanup")
        down = text.index("name: Scale performance VMSS to zero")
        enforce = text.index("name: Enforce suite and report result")
        self.assertLess(up, show)
        self.assertLess(show, admit)
        self.assertLess(admit, reset)
        self.assertLess(release, down)
        self.assertLess(down, enforce)
        self.assertLess(enforce, text.index("performance-cluster-teardown:"))
        in_job = text[down:enforce]
        self.assertIn("if: ${{ always() && steps.checkout_tooling.outcome == 'success' }}", in_job)
        self.assertIn("continue-on-error: true", in_job)
        self.assertIn("python3 scripts/performance_vmss.py down", in_job)
        teardown = text[text.index("performance-cluster-teardown:"):]
        self.assertIn("needs: performance-test", teardown)
        self.assertIn("if: ${{ always() && needs.performance-test.result != 'skipped' }}", teardown)
        self.assertIn("runs-on: pf-testing", teardown)
        self.assertIn("timeout-minutes: 30", teardown)
        self.assertIn("python3 scripts/performance_vmss.py down", teardown)
        self.assertIn("cancel-in-progress: false", text)
        self.assertIn("PERF_VMSS_RESOURCE_GROUP:", text)
        self.assertIn("RUSTFS-PF-RG", text)
        self.assertIn("RustFS-PF", text)
        self.assertIn("python3 scripts/check_functional_runners.py pf-testing", text)
        self.assertLess(text.index("check_functional_runners.py pf-testing"), up)


if __name__ == "__main__":
    unittest.main()
