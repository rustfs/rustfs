#!/usr/bin/env bash
# The workspace rustc wrapper must parallelize dev/test frontends and must
# leave release (opt-level=3) and non-rustc tools untouched.

set -euo pipefail

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
WRAPPER="$SCRIPT_DIR/rustc-workspace-frontend.sh"
TMP_ROOT=$(mktemp -d)
trap 'rm -rf "$TMP_ROOT"' EXIT HUP INT TERM

fail() {
    echo "FAIL: $1" >&2
    exit 1
}

mkdir -p "$TMP_ROOT/bin"
cat >"$TMP_ROOT/bin/nproc" <<'STUB'
#!/bin/sh
printf '%s\n' "${FAKE_NPROC:-4}"
STUB
cat >"$TMP_ROOT/rustc" <<'STUB'
#!/bin/sh
printf 'BOOT=%s\n' "${RUSTC_BOOTSTRAP-}" >"$OUT"
printf '%s\n' "$@" >>"$OUT"
STUB
cat >"$TMP_ROOT/clippy-driver" <<'STUB'
#!/bin/sh
printf 'CLIPPY\n' >"$OUT"
printf '%s\n' "$@" >>"$OUT"
STUB
chmod +x "$TMP_ROOT/bin/nproc" "$TMP_ROOT/rustc" "$TMP_ROOT/clippy-driver"
export PATH="$TMP_ROOT/bin:$PATH"

run() {
    local label=$1
    shift
    OUT="$TMP_ROOT/$label.out"
    export OUT
    # Isolate the test from the caller's cargo job cap and override.
    env -u RUSTC_BOOTSTRAP -u CARGO_BUILD_JOBS -u RUSTFS_RUSTC_FRONTEND_JOBS "$@"
}

run dev "$WRAPPER" "$TMP_ROOT/rustc" -C incremental=/tmp/incr --crate-name sample
grep -qx 'BOOT=1' "$TMP_ROOT/dev.out" || fail "dev compile did not export RUSTC_BOOTSTRAP"
grep -qx -- '-Z' "$TMP_ROOT/dev.out" || fail "dev compile missing -Z"
grep -qx -- 'unstable-options' "$TMP_ROOT/dev.out" || fail "dev compile missing unstable-options"
grep -qx -- '--jobs-frontend=4' "$TMP_ROOT/dev.out" || fail "dev compile did not request 4 frontend jobs when nproc is 4"
grep -qx -- '-C' "$TMP_ROOT/dev.out" || fail "dev compile dropped the original -C argument"
grep -qx 'incremental=/tmp/incr' "$TMP_ROOT/dev.out" || fail "dev compile dropped incremental"

run dev_lines "$WRAPPER" "$TMP_ROOT/rustc" -C debuginfo=line-tables-only
grep -q -- '--jobs-frontend=' "$TMP_ROOT/dev_lines.out" || fail "line-tables dev compile without incremental was not parallelized"

run release "$WRAPPER" "$TMP_ROOT/rustc" -C opt-level=3 -C codegen-units=1
grep -qx 'BOOT=' "$TMP_ROOT/release.out" || fail "release compile leaked RUSTC_BOOTSTRAP"
if grep -q -- '--jobs-frontend' "$TMP_ROOT/release.out"; then
    fail "release compile must not set --jobs-frontend"
fi
grep -qx 'opt-level=3' "$TMP_ROOT/release.out" || fail "release arguments were not passed through"

run release_incremental "$WRAPPER" "$TMP_ROOT/rustc" -C opt-level=3 -C incremental=/tmp/incr
if grep -q -- '--jobs-frontend' "$TMP_ROOT/release_incremental.out"; then
    fail "opt-level=3 must win over incremental"
fi

run clippy "$WRAPPER" "$TMP_ROOT/clippy-driver" -C incremental=/tmp/incr
grep -qx 'CLIPPY' "$TMP_ROOT/clippy.out" || fail "clippy-driver was not passed through"
if grep -q -- 'jobs-frontend' "$TMP_ROOT/clippy.out"; then
    fail "clippy-driver must not receive rustc frontend flags"
fi

run wide env FAKE_NPROC=32 "$WRAPPER" "$TMP_ROOT/rustc" -C incremental=/tmp/incr
grep -qx -- '--jobs-frontend=8' "$TMP_ROOT/wide.out" || fail "frontend jobs were not capped at 8 on a 32-cpu host"

run capped env CARGO_BUILD_JOBS=2 "$WRAPPER" "$TMP_ROOT/rustc" -C debuginfo=line-tables-only
grep -qx -- '--jobs-frontend=2' "$TMP_ROOT/capped.out" || fail "CARGO_BUILD_JOBS=2 did not cap the frontend"

run override env RUSTFS_RUSTC_FRONTEND_JOBS=1 "$WRAPPER" "$TMP_ROOT/rustc" -C incremental=/tmp/incr
if grep -q -- 'jobs-frontend' "$TMP_ROOT/override.out"; then
    fail "a one-thread cap must keep the stable single-threaded frontend"
fi
grep -qx 'BOOT=' "$TMP_ROOT/override.out" || fail "one-thread path leaked RUSTC_BOOTSTRAP"

run all_cpus env RUSTFS_RUSTC_FRONTEND_JOBS=0 "$WRAPPER" "$TMP_ROOT/rustc" -C incremental=/tmp/incr
grep -qx 'BOOT=1' "$TMP_ROOT/all_cpus.out" || fail "jobs=0 did not export RUSTC_BOOTSTRAP"
grep -qx -- '--jobs-frontend=0' "$TMP_ROOT/all_cpus.out" || fail "jobs=0 must pass rustc's all-CPU frontend value"

if "$WRAPPER" >/dev/null 2>"$TMP_ROOT/usage.err"; then
    fail "missing compiler path must fail"
fi
grep -q 'missing compiler path' "$TMP_ROOT/usage.err" || fail "missing compiler path was not diagnosed"

echo "ok: rustc workspace frontend wrapper"
