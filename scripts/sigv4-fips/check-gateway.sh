#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 RustFS Team
#
# Verify that the gateway-backed inbound S3 SigV4 path and its host adapter
# resolve the same cryptographic backend as the rest of the FIPS build.
set -euo pipefail
cd "$(dirname "$0")/../.."

mode=${1:?usage: check-gateway.sh <default|fips>}
case "$mode" in
    default|fips) ;;
    *) echo "usage: check-gateway.sh <default|fips>" >&2; exit 2 ;;
esac

args=()
if [[ "$mode" == fips ]]; then
    args+=(--features fips)
fi

assert_resolved_fips() {
    local root_pkg=$1
    local target_pkg=$2
    local resolved features
    if ! resolved=$(cargo tree --locked -p "$root_pkg" "${args[@]}" -e normal -i "$target_pkg" --depth 0 --format '{p} [{f}]'); then
        echo "error: cargo tree failed for $target_pkg under $root_pkg in the $mode build" >&2
        exit 1
    fi
    if [[ "$resolved" != "$target_pkg v"* || "$resolved" == *$'\n'* ]]; then
        echo "error: expected a single resolved $target_pkg instance under $root_pkg, got: $resolved" >&2
        exit 1
    fi
    features=${resolved##*\[}
    features=${features%\]}
    if [[ "$mode" == fips && ",$features," != *,fips,* ]]; then
        echo "error: $target_pkg/fips is not enabled under $root_pkg in the RustFS FIPS build ($resolved)" >&2
        exit 1
    fi
    if [[ "$mode" == default && ",$features," == *,fips,* ]]; then
        echo "error: $target_pkg/fips is enabled under $root_pkg in the default build ($resolved)" >&2
        exit 1
    fi
}

for package in rustfs-gateway-adapter rustfs-gateway rustfs-gateway-http rustfs-gateway-sig; do
    assert_resolved_fips rustfs "$package"
done
assert_resolved_fips rustfs-gateway-adapter rustfs-gateway

echo "gateway SigV4 verifier backend: $mode"
