#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 RustFS Team
set -euo pipefail
cd "$(dirname "$0")/../.."
temp=$(mktemp -d)
trap 'rm -r "$temp"' EXIT

# Use the headers and the native library selected by Cargo, including its symbol prefix.
# Building `rustfs-gateway-adapter` with `fips` compiles `rustfs-gateway`, `rustfs-gateway-sig`,
# and `rustfs-gateway-http` against the exact locked `aws-lc-fips-sys` instance used by `rustfs`.
cargo build --locked -p rustfs-utils -p rustfs-gateway-adapter --lib --features fips --message-format=json > "$temp/build.json"
out=$(jq -r 'select(.reason == "build-script-executed" and (.package_id | contains("#aws-lc-fips-sys@"))) | .out_dir' "$temp/build.json")
native=$(jq -r 'select(.reason == "build-script-executed" and (.package_id | contains("#aws-lc-fips-sys@"))) | .linked_paths[] | select(startswith("native=")) | ltrimstr("native=")' "$temp/build.json")
test -f "$out/include/openssl/service_indicator.h" && test -d "$native" || {
    echo "Could not locate the AWS-LC FIPS headers and native library artifacts" >&2
    exit 1
}

rlib_for() {
    jq -r --arg name "$1" 'select(.reason == "compiler-artifact" and .target.name == $name) | .filenames[] | select(endswith(".rlib"))' "$temp/build.json" | head -n 1
}

extern_flags=()
for crate in rustfs_utils rustfs_gateway rustfs_gateway_sig rustfs_gateway_http http http_body_util bytes; do
    rlib=$(rlib_for "$crate")
    [[ -n "$rlib" && -f "$rlib" ]] || {
        echo "Could not locate built rlib for $crate" >&2
        exit 1
    }
    extern_flags+=(--extern "$crate=$rlib")
done

case $(uname -s) in
    Darwin) entry=-Wl,-e,_fips_probe_main ;;
    Linux)  entry=-Wl,--wrap=main ;;
    *) echo "Run the native service indicator check on Linux or macOS" >&2; exit 1 ;;
esac

dep_flags=()
while IFS= read -r dir; do
    dep_flags+=(-L "dependency=$dir")
done < <(jq -r 'select(.reason == "compiler-artifact") | .filenames[] | select(endswith(".rlib") or endswith(".dylib") or endswith(".so")) | sub("/[^/]+$"; "")' "$temp/build.json" | sort -u)

cc -std=c11 -Wall -Werror -I"$out/include" -c scripts/sigv4-fips/observer.c -o "$temp/observer.o"
rustc --edition=2024 -F unsafe-code scripts/sigv4-fips/probe.rs \
    "${extern_flags[@]}" \
    "${dep_flags[@]}" -L "native=$native" \
    -C "link-arg=$temp/observer.o" -C "link-arg=$entry" -C "link-arg=-Wl,-rpath,$native" -o "$temp/probe"

for operation in \
    control \
    sha256 \
    fragments \
    hmac \
    gateway-sha256 \
    gateway-sha256-stream \
    gateway-hmac \
    gateway-sigv4-header \
    gateway-sigv4-presigned \
    gateway-payload-sha256 \
    gateway-post-policy \
    gateway-chunked \
    gateway-sigv4a; do
    "$temp/probe" "$operation"
done
