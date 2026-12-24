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
assert_setting RestrictAddressFamilies "AF_INET AF_INET6 AF_UNIX"
assert_setting RestrictNamespaces true
assert_setting RestrictRealtime true
assert_setting RestrictSUIDSGID true
assert_setting SystemCallArchitectures native
assert_setting SystemCallFilter "@system-service"
assert_setting SystemCallErrorNumber EPERM
assert_setting UMask 0077
assert_setting KeyringMode private
assert_setting ReadWritePaths "/data/rustfs /var/lib/rustfs /var/log/rustfs /etc/default/rustfs"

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
