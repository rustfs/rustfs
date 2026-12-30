#!/usr/bin/env bash
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
# Opt-in native server build. Cargo invokes this script again as RUSTC_WRAPPER.
set -euo pipefail

if [[ -n ${RUSTFS_THINLTO_CACHE:-} ]]; then
    compiler=$1
    shift
    name=
    previous=
    for arg in "$@"; do
        case "$previous" in
            --crate-name) name=$arg ;;
            -C)
                case "$arg" in
                    linker-plugin-lto)
                        # Compile the analytics and AWS client libraries to native objects
                        # once. Keep the server, storage and HTTP stack in the LTO graph.
                        case "$name" in
                            arrow|arrow_*|datafusion|datafusion_*|lance|lance_*|parquet|iceberg|iceberg_*|sqlparser|aws_sdk_*)
                                exec "$compiler" "$@" -Clinker-plugin-lto=no -Clto=off -Cembed-bitcode=no
                                ;;
                        esac
                        ;;
                    lto=thin)
                        # rustc's ThinLTO expects bitcode in every upstream rlib. The
                        # toolchain's LLD can link a mixture of bitcode and native objects.
                        jobs=()
                        if [[ ${CARGO_BUILD_JOBS:-} =~ ^[1-9][0-9]*$ ]]; then
                            jobs=("-Clink-arg=-Wl,--thinlto-jobs=$CARGO_BUILD_JOBS")
                        fi
                        exec "$compiler" "$@" -Clto=off -Clinker-plugin-lto -Cembed-bitcode=no \
                            "-Clink-arg=-B$RUSTFS_LLD_DIR" -Clink-arg=-fuse-ld=lld "${jobs[@]}" \
                            -Clink-arg=-Xlinker "-Clink-arg=--thinlto-cache-dir=$RUSTFS_THINLTO_CACHE" \
                            -Clink-arg=-Wl,--thinlto-cache-policy=cache_size_bytes=8g
                        ;;
                esac
                ;;
        esac
        previous=$arg
    done
    exec "$compiler" "$@"
fi

cd "$(dirname "$0")/.."
if (( $# )) || [[ -n ${CARGO_BUILD_TARGET:-}${RUSTC_WRAPPER:-}${RUSTC_WORKSPACE_WRAPPER:-} ]]; then
    echo "Run without arguments, a target override or another compiler wrapper." >&2
    exit 1
fi
host=x86_64-unknown-linux-gnu
rustc=${RUSTC:-rustc}
sysroot=$("$rustc" --print sysroot)
export RUSTFS_LLD_DIR="$sysroot/lib/rustlib/$host/bin/gcc-ld"
if [[ $("$rustc" -vV) != *"host: $host"* || ! -x "$RUSTFS_LLD_DIR/ld.lld" ]]; then
    echo "Selective ThinLTO requires native $host with Rust's bundled LLD." >&2
    exit 1
fi

# Cargo does not fingerprint the wrapper contents. Isolate its intermediates
# across recipe changes and keep the executable at a stable path.
export RUSTC_WRAPPER="$PWD/scripts/build-selective-thinlto.sh"
recipe=$(sha256sum < "$RUSTC_WRAPPER")
export CARGO_PROFILE_RELEASE_LTO=thin
target="${CARGO_TARGET_DIR:-target}/selective-thinlto"
[[ $target == /* ]] || target="$PWD/$target"
export CARGO_TARGET_DIR="$target"
export CARGO_BUILD_BUILD_DIR="$CARGO_TARGET_DIR/build-${recipe%% *}"
export RUSTFS_THINLTO_CACHE="$CARGO_TARGET_DIR/lto-cache"
mkdir -p "$RUSTFS_THINLTO_CACHE"
cargo build --locked --release --target "$host" -p rustfs --bin rustfs --timings
echo "$CARGO_TARGET_DIR/$host/release/rustfs"
