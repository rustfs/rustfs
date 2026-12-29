#!/usr/bin/env bash

set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
unit_file="${repo_root}/deploy/build/rustfs.service"

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

assert_setting() {
  local key=$1
  local expected=$2
  local count
  count=$(grep -Ec "^${key}=" "$unit_file" || true)
  if [[ $count -ne 1 ]]; then
    fail "expected exactly one ${key}= setting in deploy/build/rustfs.service, found ${count}"
  fi
  grep -Fxq -- "${key}=${expected}" "$unit_file" ||
    fail "expected ${key}=${expected} in deploy/build/rustfs.service"
}

assert_setting NoNewPrivileges true
assert_setting CapabilityBoundingSet ""
assert_setting AmbientCapabilities ""
assert_setting ProtectSystem strict
assert_setting ProtectHome true
assert_setting PrivateTmp true
assert_setting PrivateDevices true
assert_setting PrivateMounts true
assert_setting PrivateUsers true
assert_setting ProtectClock true
assert_setting ProtectHostname true
assert_setting ProtectKernelLogs true
assert_setting ProtectKernelTunables true
assert_setting ProtectKernelModules true
assert_setting ProtectControlGroups true
assert_setting ProtectProc invisible
assert_setting LockPersonality true
assert_setting MemoryDenyWriteExecute true
assert_setting RestrictAddressFamilies "AF_INET AF_INET6 AF_UNIX AF_NETLINK"
assert_setting RestrictNamespaces true
assert_setting RestrictRealtime true
assert_setting RestrictSUIDSGID true
assert_setting SystemCallArchitectures native
assert_setting SystemCallFilter "@system-service"
assert_setting SystemCallErrorNumber EPERM
assert_setting UMask 0077
assert_setting KeyringMode private
data_root=/data/rustfs
state_root=/var/lib/rustfs
assert_setting ReadWritePaths "$data_root $state_root /var/log/rustfs /etc/default/rustfs /opt/rustfs"

# A relative volume would resolve under the read-only WorkingDirectory.
example="$repo_root/deploy/config/rustfs.env"
volumes=$(grep '^RUSTFS_VOLUMES=' "$example" || true)
[[ "$volumes" == "RUSTFS_VOLUMES=\"$data_root/vol{1...4}\"" ]] ||
  fail "expected the four example volumes under the writable $data_root"
queue_root=$(grep '^RUSTFS_TARGET_STORE_DIR=' "$example" || true)
[[ "$queue_root" == "RUSTFS_TARGET_STORE_DIR=$state_root" ]] ||
  fail "expected example queues under the writable $state_root"

if command -v systemd-analyze >/dev/null 2>&1; then
  if ! output=$(systemd-analyze security --offline=yes --threshold=50 --no-pager "$unit_file" 2>&1); then
    printf '%s\n' "$output" >&2
    fail "systemd-analyze security reported excessive exposure for deploy/build/rustfs.service"
  fi
  if ! grep -Fq "Overall exposure level" <<<"$output"; then
    printf '%s\n' "$output" >&2
    fail "systemd-analyze security did not produce an exposure summary"
  fi
else
  echo "SKIP: systemd-analyze is not available"
fi

echo "PASS systemd unit hardening contract"
