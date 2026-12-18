#!/usr/bin/env python3
"""Scale the performance VMSS up for one benchmark run and back to zero.

The pf-testing jumpbox keeps the Azure CLI login, ``ip_list.sh``, and the
disk playbook. This helper only orchestrates them. ``ip_list.sh`` is the
writer for ``/etc/hosts``, ``/etc/ansible/hosts``, and the root SSH config:

- ``/etc/hosts``: lines containing ``rustfs-node`` are deleted, then one
  ``rustfs-node1..N`` line is appended. Other lines (localhost) stay.
- ``/etc/ansible/hosts``: the whole file is replaced with a ``[testing]``
  group. The file must already exist or ``ip_list.sh`` skips it.
- SSH config: the current file is moved to ``config.bak`` and replaced with
  ``Host vm000..vm00N`` only. Entries that are not part of this VMSS do not
  survive. That is intentional on this dedicated jumpbox.

A run fails if those files disagree with each other or still contain a
previous run's addresses. ``az vmss nic list`` order is stable only for the
single ``ip_list.sh`` invocation; vm000 and rustfs-node1 are the first
address of that invocation, vm001 and rustfs-node2 the second, and so on.
Cross-run order does not matter because every run starts from new instances.

The benchmark topology is fixed at four nodes. ``ip_list.sh`` itself still
hardcodes resource group ``rustfs-PF-rg`` and VMSS ``RustFS-PF``; Azure
resource group names are case-insensitive, and the addresses it writes are
checked against the VMSS this script scaled.

``az`` on the jumpbox is an interactive user login. When that token is
expired the command fails immediately with that reason. A managed identity
or service principal is the durable replacement; this script does not mint
one.
"""

from __future__ import annotations

import argparse
import json
import os
from dataclasses import dataclass
from pathlib import Path
import re
import shlex
import subprocess
import sys
import time


TOPOLOGY = ("vm000", "vm001", "vm002", "vm003")
AUTH_HINT = (
    "az on the pf-testing jumpbox is an interactive user login and its token "
    "can expire. Sign in again on the runner, or switch that login to a "
    "managed identity or service principal."
)
NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._()-]{0,79}$")
_IPV4_PART = r"(?:25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])"
IPV4_RE = re.compile(rf"^{_IPV4_PART}(?:\.{_IPV4_PART}){{3}}$")
AUTH_MARKERS = (
    "please run 'az login'",
    "authorizationfailed",
    "aadsts",
    "invalid_grant",
    "interaction_required",
    "refresh token has expired",
    "no subscriptions found",
)
RETRYABLE_MARKERS = (
    "allocationfailed",
    "skunotavailable",
    "overconstrained",
    "zonalallocation",
    "try again",
    "timed out",
    "timeout",
    "too many requests",
    "internalservererror",
    "another operation",
    "anotheroperationinprogress",
    "conflict",
    "(429)",
    "in progress",
    "being deleted",
)


class LabInventoryError(Exception):
    """The scale set or the jumpbox inventory cannot be used for this run."""


class RetryableAzureError(Exception):
    """Transient Azure response. Callers that have a deadline keep trying."""


@dataclass
class CommandResult:
    returncode: int
    stdout: str
    stderr: str

    def text(self) -> str:
        return f"{self.stdout}\n{self.stderr}"


class CommandFailed(Exception):
    def __init__(self, args: list[str], returncode: int, stdout: str, stderr: str):
        self.command = args
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr
        detail = ""
        for line in (stderr or stdout or "").splitlines():
            if line.strip():
                detail = line.strip()
        if not detail:
            detail = f"exit {returncode}"
        super().__init__(f"{args[0]} failed: {detail}")

    def text(self) -> str:
        return f"{self.stdout}\n{self.stderr}"


class SystemClock:
    def monotonic(self) -> float:
        return time.monotonic()

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)


class SubprocessRunner:
    def run(self, args: list[str], *, check: bool = True, cwd: Path | None = None,
            timeout: float | None = None, env: dict[str, str] | None = None) -> CommandResult:
        log("+ " + " ".join(shlex.quote(part) for part in args))
        try:
            completed = subprocess.run(
                args, cwd=cwd, timeout=timeout, text=True, capture_output=True, env=env, check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise CommandFailed(args, 124, _as_text(exc.stdout), _as_text(exc.stderr) or "timed out") from exc
        result = CommandResult(completed.returncode, completed.stdout, completed.stderr)
        if check and result.returncode != 0:
            raise CommandFailed(args, result.returncode, result.stdout, result.stderr)
        return result


@dataclass(frozen=True)
class Paths:
    iac_dir: Path
    hosts_file: Path
    ansible_hosts: Path
    ssh_config: Path
    known_hosts: Path
    ssh_key: Path


@dataclass(frozen=True)
class Config:
    resource_group: str
    vmss_name: str
    capacity: int
    nodes: tuple[str, ...]
    ssh_user: str
    paths: Paths
    # How long to keep retrying Conflict / AnotherOperationInProgress / 429.
    # A fixed attempt count finishes in about half a minute, which is shorter
    # than an in-flight scale that teardown has to wait out.
    scale_retry_timeout: int = 600
    scale_timeout: int = 300
    provision_timeout: int = 600
    ssh_timeout: int = 600
    teardown_timeout: int = 600
    poll_seconds: int = 15


@dataclass
class Context:
    config: Config
    runner: SubprocessRunner
    clock: SystemClock


def log(message: str) -> None:
    print(message, flush=True)


def _as_text(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return str(value)


def classify_az_failure(exc: CommandFailed) -> str:
    text = exc.text().lower()
    if any(marker in text for marker in AUTH_MARKERS):
        return "auth"
    if "quota" in text:
        return "quota"
    if any(marker in text for marker in RETRYABLE_MARKERS):
        return "retryable"
    return "fatal"


def default_paths() -> Paths:
    home = Path.home()
    return Paths(
        iac_dir=Path(os.environ.get("PERF_IAC_DIR") or "/data/rustfs/rustfs-iac"),
        hosts_file=Path("/etc/hosts"),
        ansible_hosts=Path("/etc/ansible/hosts"),
        ssh_config=home / ".ssh" / "config",
        known_hosts=home / ".ssh" / "known_hosts",
        ssh_key=home / ".ssh" / "id_rsa_terraform",
    )


def config_from_environ() -> Config:
    capacity_text = os.environ.get("PERF_VMSS_CAPACITY") or "4"
    if not capacity_text.isdigit():
        raise LabInventoryError(f"PERF_VMSS_CAPACITY must be an integer, got {capacity_text!r}")
    nodes = tuple((os.environ.get("RUSTFS_NODES") or "vm000 vm001 vm002 vm003").split())
    config = Config(
        resource_group=os.environ.get("PERF_VMSS_RESOURCE_GROUP") or "RUSTFS-PF-RG",
        vmss_name=os.environ.get("PERF_VMSS_NAME") or "RustFS-PF",
        capacity=int(capacity_text),
        nodes=nodes,
        ssh_user=os.environ.get("RUSTFS_SSH_USER") or "azureuser",
        paths=default_paths(),
    )
    validate_target(config)
    return config


def validate_target(config: Config) -> None:
    if not NAME_RE.fullmatch(config.resource_group) or not NAME_RE.fullmatch(config.vmss_name):
        raise LabInventoryError("VMSS resource group or name contains unsupported characters")
    if min(
        config.scale_retry_timeout, config.scale_timeout, config.provision_timeout,
        config.ssh_timeout, config.teardown_timeout,
    ) < 1:
        raise LabInventoryError("VMSS wait settings must be positive")


def validate_topology(config: Config) -> None:
    if config.capacity != len(TOPOLOGY) or config.nodes != TOPOLOGY:
        names = " ".join(config.nodes) or "(empty)"
        raise LabInventoryError(
            "the performance cluster is a fixed 4-node topology "
            "(vm000 vm001 vm002 vm003, rustfs-node1..4); "
            f"got capacity {config.capacity} and nodes {names}"
        )
    if config.ssh_user != "azureuser":
        raise LabInventoryError(
            "ip_list.sh writes the SSH and ansible user as azureuser; "
            f"RUSTFS_SSH_USER is {config.ssh_user}"
        )


def parse_ssh_config(text: str) -> list[tuple[str, dict[str, str]]]:
    hosts: list[tuple[str, dict[str, str]]] = []
    current: dict[str, str] | None = None
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.lower().startswith("host "):
            name = line.split(None, 1)[1].strip()
            if len(name.split()) != 1:
                raise LabInventoryError("SSH config Host lines must name one alias")
            current = {}
            hosts.append((name, current))
            continue
        if current is None or len(line.split(None, 1)) != 2:
            raise LabInventoryError("SSH config entry is outside a Host block")
        key, value = line.split(None, 1)
        current[key.lower()] = value.strip()
    return hosts


def rustfs_node_entries(text: str) -> list[tuple[str, str]]:
    entries: list[tuple[str, str]] = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        names = [part for part in parts[1:] if "rustfs-node" in part]
        if not names:
            continue
        if len(parts) != 2 or len(names) != 1 or not IPV4_RE.fullmatch(parts[0]):
            raise LabInventoryError("rustfs-node entries must be one IPv4 address and one name")
        entries.append((parts[0], names[0]))
    return entries


def validate_lab_files(paths: Paths, nodes: tuple[str, ...], ssh_user: str, ssh_key: Path) -> list[str]:
    """Return addresses in vm000.. order when hosts, SSH config, and ansible agree.

    Duplicate ``rustfs-node`` lines, a second ansible group, or an SSH alias
    left from an earlier run are rejected. ``ip_list.sh`` is what rewrites the
    files; this check is what stops a rewrite that appended instead.
    """
    try:
        ssh_text = paths.ssh_config.read_text(encoding="utf-8")
        hosts_text = paths.hosts_file.read_text(encoding="utf-8")
        ansible_text = paths.ansible_hosts.read_text(encoding="utf-8")
    except OSError as exc:
        raise LabInventoryError(f"cannot read jumpbox inventory: {exc.filename}") from exc
    parsed = parse_ssh_config(ssh_text)
    names = [name for name, _fields in parsed]
    if names != list(nodes) or len(names) != len(set(names)):
        raise LabInventoryError("SSH config must contain only vm000..vm003 in order")
    addresses: list[str] = []
    key_text = str(ssh_key)
    for name, fields in parsed:
        address = fields.get("hostname", "")
        if not IPV4_RE.fullmatch(address):
            raise LabInventoryError(f"SSH alias {name} has no IPv4 HostName")
        if fields.get("user") != ssh_user or fields.get("port") != "22":
            raise LabInventoryError(f"SSH alias {name} is not {ssh_user} on port 22")
        if fields.get("identityfile") != key_text:
            raise LabInventoryError(f"SSH alias {name} does not use {key_text}")
        addresses.append(address)
    if len(set(addresses)) != len(addresses):
        raise LabInventoryError("SSH aliases point at duplicate addresses")
    expected_nodes = [(address, f"rustfs-node{index}") for index, address in enumerate(addresses, start=1)]
    if rustfs_node_entries(hosts_text) != expected_nodes:
        raise LabInventoryError(
            "/etc/hosts rustfs-node entries are not exactly rustfs-node1..4 "
            "for vm000..vm003, in that order, with no stale lines"
        )
    ansible_lines = [line.strip() for line in ansible_text.splitlines() if line.strip() and not line.strip().startswith("#")]
    if not ansible_lines or ansible_lines[0] != "[testing]":
        raise LabInventoryError("/etc/ansible/hosts must start with the [testing] group")
    host_lines = ansible_lines[1:]
    if any(line.startswith("[") for line in host_lines):
        raise LabInventoryError("/etc/ansible/hosts must contain only the [testing] group")
    expected_hosts = [
        f"{address} ansible_python_interpreter=/usr/bin/python3 "
        f"ansible_user={ssh_user} ansible_ssh_private_key_file={key_text}"
        for address in addresses
    ]
    if host_lines != expected_hosts:
        raise LabInventoryError("/etc/ansible/hosts does not match the SSH aliases")
    return addresses


def bring_up(config: Config, runner: SubprocessRunner | None = None, clock: SystemClock | None = None) -> None:
    validate_target(config)
    validate_topology(config)
    ctx = Context(config, runner or SubprocessRunner(), clock or SystemClock())
    require_iac(ctx)
    require_login(ctx)
    drain(ctx)
    scale_to(ctx, config.capacity)
    wait_for_instances(ctx)
    addresses = wait_for_addresses(ctx)
    scrub_known_hosts(ctx, addresses, include_saved_config=True)
    wait_for_cloud_init(ctx, addresses)
    ensure_ansible_inventory_file(ctx)
    log("refreshing SSH aliases, /etc/hosts, and ansible inventory with ip_list.sh")
    log("ip_list.sh replaces the SSH config; the previous file is left beside it as config.bak")
    run_visible(ctx, [str(config.paths.iac_dir / "ip_list.sh")], timeout=600, cwd=config.paths.iac_dir)
    refreshed = read_addresses(ctx)
    if refreshed is None:
        raise LabInventoryError("VMSS NIC list was incomplete after ip_list.sh")
    written = validate_lab_files(config.paths, config.nodes, config.ssh_user, config.paths.ssh_key)
    if set(written) != set(refreshed) or set(written) != set(addresses):
        raise LabInventoryError("addresses written by ip_list.sh are not the VMSS NIC addresses")
    scrub_known_hosts(ctx, [], include_saved_config=False)
    for alias, address in zip(config.nodes, written, strict=True):
        result = ctx.runner.run(
            ssh_argv(ctx, alias, "hostname -I"), timeout=30,
        )
        primary = result.stdout.split()
        if not primary or primary[0] != address:
            raise LabInventoryError(
                f"{alias} primary address is not its VMSS NIC address; "
                "the benchmark maps rustfs-node names from the first hostname -I address"
            )
    require_collections(ctx)
    log("formatting and mounting the new data disks")
    run_visible(
        ctx,
        ["ansible-playbook", "-i", str(config.paths.ansible_hosts), "disks-xfs.yml"],
        timeout=1200,
        cwd=config.paths.iac_dir / "ansible",
        env=ansible_env(),
    )
    remote = mount_and_user_script(config.capacity)
    for alias in config.nodes:
        ctx.runner.run(ssh_argv(ctx, alias, remote), timeout=60)
    log("performance VMSS is up and the new disks are mounted")


def bring_down(config: Config, runner: SubprocessRunner | None = None, clock: SystemClock | None = None) -> None:
    # Teardown must not depend on the benchmark topology. A bad capacity or
    # SSH user fails scale-up, and scale-down still has to reach zero.
    validate_target(config)
    ctx = Context(config, runner or SubprocessRunner(), clock or SystemClock())
    require_login(ctx)
    drain(ctx)
    log("performance VMSS capacity is 0")


def require_iac(ctx: Context) -> None:
    script = ctx.config.paths.iac_dir / "ip_list.sh"
    playbook = ctx.config.paths.iac_dir / "ansible" / "disks-xfs.yml"
    if not script.is_file() or not os.access(script, os.X_OK):
        raise LabInventoryError(f"ip_list.sh is not executable: {script}")
    if not playbook.is_file():
        raise LabInventoryError(f"disk playbook not found: {playbook}")
    if not ctx.config.paths.ssh_key.is_file():
        raise LabInventoryError(f"SSH key not found: {ctx.config.paths.ssh_key}")


def require_login(ctx: Context) -> None:
    try:
        result = ctx.runner.run(["az", "account", "show", "--query", "name", "-o", "tsv"], timeout=60)
    except CommandFailed as exc:
        raise LabInventoryError(f"{exc}. {AUTH_HINT}") from exc
    name = result.stdout.strip()
    if not name:
        raise LabInventoryError(f"az account show returned no subscription. {AUTH_HINT}")
    log(f"using Azure subscription {name.splitlines()[0]}")


def drain(ctx: Context) -> None:
    try:
        already_empty = sku_capacity(ctx) == 0 and instance_count(ctx) == 0
    except RetryableAzureError as exc:
        log(f"transient Azure error while reading VMSS state: {exc}")
        already_empty = False
    if already_empty:
        log(f"{ctx.config.vmss_name} capacity is already 0")
        return
    log(f"scaling {ctx.config.vmss_name} to 0")
    scale_to(ctx, 0)
    wait_until(
        ctx, ctx.config.teardown_timeout, "VMSS instances to be deleted",
        lambda: sku_capacity(ctx) == 0 and instance_count(ctx) == 0,
    )


def scale_to(ctx: Context, capacity: int) -> None:
    deadline = ctx.clock.monotonic() + ctx.config.scale_retry_timeout
    attempt = 0
    while True:
        attempt += 1
        try:
            ctx.runner.run(
                ["az", "vmss", "scale", "--resource-group", ctx.config.resource_group,
                 "--name", ctx.config.vmss_name, "--new-capacity", str(capacity)],
                timeout=ctx.config.scale_timeout,
            )
            log(f"scale request for capacity {capacity} completed")
            return
        except CommandFailed as exc:
            kind = classify_az_failure(exc)
            if kind == "retryable" and ctx.clock.monotonic() < deadline:
                log(f"scale to {capacity} was not accepted ({exc}); retrying")
                ctx.clock.sleep(min(60, 10 * attempt))
                continue
            if kind == "retryable":
                raise LabInventoryError(
                    f"timed out retrying scale of {ctx.config.vmss_name} to {capacity} "
                    f"after {attempt} attempts: {exc}"
                ) from exc
            if kind == "auth":
                raise LabInventoryError(f"{exc}. {AUTH_HINT}") from exc
            if kind == "quota":
                raise LabInventoryError(
                    f"{exc}. Azure refused capacity for VMSS {ctx.config.vmss_name}. "
                    "Quota and regional SKU limits are not retried."
                ) from exc
            raise LabInventoryError(
                f"failed to scale {ctx.config.vmss_name} to {capacity} after {attempt} attempt(s): {exc}"
            ) from exc


def wait_for_instances(ctx: Context) -> None:
    def ready() -> bool:
        instances = list_instances(ctx)
        if len(instances) != ctx.config.capacity:
            log(f"VMSS instances reported: {len(instances)}/{ctx.config.capacity}")
            return False
        pending = 0
        for item in instances:
            power = item.get("powerState")
            power_text = "" if power is None else str(power)
            power_ok = (not power_text) or ("running" in power_text.lower())
            if item.get("provisioningState") != "Succeeded" or not power_ok:
                pending += 1
        log(f"VMSS instances ready: {ctx.config.capacity - pending}/{ctx.config.capacity}")
        return pending == 0

    wait_until(ctx, ctx.config.provision_timeout, "VMSS instances to be running", ready)


def wait_for_addresses(ctx: Context) -> list[str]:
    found: list[str] = []

    def ready() -> bool:
        addresses = read_addresses(ctx)
        if addresses is None:
            return False
        found[:] = addresses
        return True

    wait_until(ctx, ctx.config.provision_timeout, "VMSS NIC addresses", ready)
    return found


def wait_for_cloud_init(ctx: Context, addresses: list[str]) -> None:
    pending = list(addresses)
    remote = "test -f /var/lib/cloud/instance/boot-finished && command -v python3 >/dev/null"

    def ready() -> bool:
        still: list[str] = []
        for address in pending:
            try:
                ctx.runner.run(ssh_argv(ctx, address, remote), timeout=30)
            except CommandFailed as exc:
                if "REMOTE HOST IDENTIFICATION HAS CHANGED" in exc.text() or "Host key verification failed" in exc.text():
                    raise LabInventoryError(
                        "SSH host key mismatch after known_hosts cleanup; refusing to continue"
                    ) from exc
                still.append(address)
        pending[:] = still
        log(f"cloud-init complete on {len(addresses) - len(pending)}/{len(addresses)} instances")
        return not pending

    wait_until(ctx, ctx.config.ssh_timeout, "SSH and cloud-init on the new instances", ready)


def list_instances(ctx: Context) -> list[dict[str, object]]:
    result = az_read(
        ctx,
        ["vmss", "list-instances", "--resource-group", ctx.config.resource_group, "--name", ctx.config.vmss_name,
         "--query", "[].{provisioningState:provisioningState,powerState:powerState}", "-o", "json"],
    )
    try:
        data = json.loads(result.stdout or "[]")
    except json.JSONDecodeError as exc:
        raise LabInventoryError("Azure instance list was not JSON") from exc
    if not isinstance(data, list) or any(not isinstance(item, dict) for item in data):
        raise LabInventoryError("Azure instance list had an unexpected shape")
    return data


def instance_count(ctx: Context) -> int:
    return len(list_instances(ctx))


def sku_capacity(ctx: Context) -> int:
    result = az_read(
        ctx,
        ["vmss", "show", "--resource-group", ctx.config.resource_group, "--name", ctx.config.vmss_name,
         "--query", "sku.capacity", "-o", "tsv"],
    )
    text = result.stdout.strip()
    if not text.isdigit():
        raise LabInventoryError("VMSS capacity is not a number")
    return int(text)


def read_addresses(ctx: Context) -> list[str] | None:
    result = az_read(
        ctx,
        ["vmss", "nic", "list", "--resource-group", ctx.config.resource_group, "--vmss-name", ctx.config.vmss_name,
         "--query", "[].ipConfigurations[0].privateIPAddress", "-o", "tsv"],
    )
    addresses = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if any(not IPV4_RE.fullmatch(address) for address in addresses):
        raise LabInventoryError("Azure returned a NIC address that is not IPv4")
    if len(set(addresses)) != len(addresses):
        raise LabInventoryError("Azure returned duplicate NIC addresses")
    if len(addresses) != ctx.config.capacity:
        log(f"NIC list is not ready ({len(addresses)} addresses)")
        return None
    return addresses


def az_read(ctx: Context, args: list[str]) -> CommandResult:
    """Run one Azure read. Every failure is classified, including a later retry.

    Transient errors propagate as ``RetryableAzureError`` so ``wait_until`` can
    spend its whole deadline on them. A second 429 or an auth failure on the
    next poll is not left as a raw command error.
    """
    try:
        return ctx.runner.run(["az", *args], timeout=120)
    except CommandFailed as exc:
        kind = classify_az_failure(exc)
        if kind == "auth":
            raise LabInventoryError(f"{exc}. {AUTH_HINT}") from exc
        if kind == "retryable":
            raise RetryableAzureError(str(exc)) from exc
        raise LabInventoryError(f"{exc}") from exc


def wait_until(ctx: Context, timeout: int, description: str, poll) -> None:
    deadline = ctx.clock.monotonic() + timeout
    last_transient = ""
    while True:
        try:
            if poll():
                return
        except RetryableAzureError as exc:
            last_transient = str(exc)
            log(f"transient Azure error while waiting for {description}: {exc}")
        if ctx.clock.monotonic() >= deadline:
            detail = f": {last_transient}" if last_transient else ""
            raise LabInventoryError(f"timed out waiting for {description}{detail}")
        ctx.clock.sleep(ctx.config.poll_seconds)


def scrub_known_hosts(ctx: Context, addresses: list[str], *, include_saved_config: bool) -> None:
    known = ctx.config.paths.known_hosts
    known.parent.mkdir(parents=True, exist_ok=True)
    if not known.exists():
        known.touch()
    targets = [*addresses, *ctx.config.nodes, *(f"rustfs-node{index}" for index in range(1, ctx.config.capacity + 1))]
    if include_saved_config and ctx.config.paths.ssh_config.is_file():
        try:
            saved = parse_ssh_config(ctx.config.paths.ssh_config.read_text(encoding="utf-8"))
        except (OSError, LabInventoryError):
            saved = []
        for name, fields in saved:
            targets.extend([name, fields.get("hostname", "")])
    seen: set[str] = set()
    for target in targets:
        if not target or target in seen:
            continue
        seen.add(target)
        ctx.runner.run(["ssh-keygen", "-f", str(known), "-R", target], check=False)


def ensure_ansible_inventory_file(ctx: Context) -> None:
    inventory = ctx.config.paths.ansible_hosts
    ctx.runner.run(["sudo", "mkdir", "-p", str(inventory.parent)], timeout=60)
    ctx.runner.run(["sudo", "touch", str(inventory)], timeout=60)


def require_collections(ctx: Context) -> None:
    for module in ("community.general.filesystem", "ansible.posix.mount"):
        try:
            ctx.runner.run(["ansible-doc", "-t", "module", module], timeout=60)
        except CommandFailed as exc:
            raise LabInventoryError(f"missing Ansible module {module} on the jumpbox ({exc})") from exc


def ansible_env() -> dict[str, str]:
    keep = ("PATH", "HOME", "USER", "LOGNAME", "LANG", "LC_ALL", "TERM")
    env = {key: os.environ[key] for key in keep if key in os.environ}
    env.setdefault("PATH", "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin")
    env["ANSIBLE_HOST_KEY_CHECKING"] = "False"
    env["ANSIBLE_RETRY_FILES_ENABLED"] = "False"
    return env


def ssh_argv(ctx: Context, target: str, remote: str) -> list[str]:
    destination = target if "@" in target else f"{ctx.config.ssh_user}@{target}"
    return [
        "ssh", "-i", str(ctx.config.paths.ssh_key),
        "-o", "BatchMode=yes",
        "-o", "ConnectTimeout=10",
        "-o", "StrictHostKeyChecking=accept-new",
        "-o", f"UserKnownHostsFile={ctx.config.paths.known_hosts}",
        destination, remote,
    ]


def mount_and_user_script(capacity: int) -> str:
    checks = " ".join(f"/data/rustfs{index}" for index in range(1, capacity + 1))
    return (
        "set -eu; "
        f"for mount in {checks}; do findmnt -n \"$mount\" >/dev/null; done; "
        "getent passwd rustfs >/dev/null 2>&1 || "
        "sudo -n useradd -r -s /bin/false -d /opt/rustfs rustfs"
    )


def run_visible(ctx: Context, args: list[str], *, cwd: Path | None = None,
                timeout: float | None = None, env: dict[str, str] | None = None) -> CommandResult:
    result = ctx.runner.run(args, cwd=cwd, timeout=timeout, env=env)
    if result.stdout:
        print(result.stdout, end="" if result.stdout.endswith("\n") else "\n")
    if result.stderr:
        print(result.stderr, end="" if result.stderr.endswith("\n") else "\n", file=sys.stderr)
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("up", "down"))
    args = parser.parse_args(argv)
    try:
        config = config_from_environ()
        if args.action == "up":
            bring_up(config)
        else:
            bring_down(config)
    except (LabInventoryError, CommandFailed) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
