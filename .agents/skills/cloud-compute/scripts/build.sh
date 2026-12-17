#!/usr/bin/env bash
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
# One bounded batch. Empty or reused output locations must never pass.
set -euo pipefail
umask 077
if (( $# < 3 || EUID == 0 )) || [[ $1 != /* || ! $2 =~ ^[1-9][0-9]*$ ]]; then
  echo "As the build user: build.sh /new/output jobs-per-build source-dir [...]" >&2
  exit 2
fi
out=$1
jobs=$2
shift 2
export RUSTUP_TOOLCHAIN=${RUSTUP_TOOLCHAIN:-stable}
unset CARGO_BUILD_TARGET CARGO_BUILD_BUILD_DIR
for src in "$@"; do
  [[ -f $src/Cargo.toml && -f $src/Cargo.lock ]] || { echo "Missing manifest or lockfile: $src" >&2; exit 2; }
done
mkdir -- "$out"
# Reserve every label before starting any jobs. Duplicate basenames fail here.
for src in "$@"; do
  id=$(basename -- "$src")
  [[ $id =~ ^[a-zA-Z0-9][a-zA-Z0-9._-]*$ ]] || exit 2
  mkdir -- "$out/$id"
done
pids=()
for src in "$@"; do
  dir="$out/$(basename -- "$src")"
  (
    cd -- "$src"
    export CARGO_TARGET_DIR="$dir/target"
    rustc -Vv > "$dir/toolchain.txt"
    sha256sum Cargo.lock > "$dir/lock.sha256"
    cargo build --locked --release -p rustfs --bin rustfs -j "$jobs"
    cd "$dir"
    cp target/release/rustfs ./rustfs
    sha256sum rustfs > rustfs.sha256.tmp
    mv rustfs.sha256.tmp rustfs.sha256
  ) > "$dir/build.log" 2>&1 &
  pids+=("$!")
done
status=0
for pid in "${pids[@]}"; do
  wait "$pid" || status=1
done
exit "$status"
