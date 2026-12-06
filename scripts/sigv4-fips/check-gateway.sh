#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 RustFS Team
#
# Verify that the gateway-backed inbound S3 SigV4 path resolves the same
# cryptographic backend as the rest of the FIPS build.
set -euo pipefail
cd "$(dirname "$0")/../.."

mode=${1:?usage: check-gateway.sh <default|fips>}
case "$mode" in
    default|fips) ;;
    *) echo "usage: check-gateway.sh <default|fips>" >&2; exit 2 ;;
esac

gateway_tree() {
    if [[ "$mode" == fips ]]; then
        cargo tree --locked -p rustfs --features fips -e features -i "$1"
    else
        cargo tree --locked -p rustfs -e features -i "$1"
    fi
}

for package in rustfs-gateway rustfs-gateway-http rustfs-gateway-sig; do
    if ! tree=$(gateway_tree "$package"); then
        echo "error: cargo tree failed for $package in the $mode build" >&2
        exit 1
    fi
    if grep -qF -- "$package feature \"fips\"" <<<"$tree"; then
        enabled=yes
    else
        enabled=no
    fi
    if [[ "$mode" == fips && "$enabled" != yes ]]; then
        echo "error: $package/fips is not enabled in the RustFS FIPS build" >&2
        exit 1
    fi
    if [[ "$mode" == default && "$enabled" == yes ]]; then
        echo "error: $package/fips is enabled in the default build" >&2
        exit 1
    fi
done

echo "gateway SigV4 verifier backend: $mode"
