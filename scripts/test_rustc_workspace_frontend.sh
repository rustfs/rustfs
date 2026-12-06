#!/bin/sh
# The workspace rustc wrapper parallelizes unoptimized dev/test frontends and
# leaves optimized builds, build scripts, and non-rustc tools untouched.

set -eu

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
WRAPPER="$SCRIPT_DIR/rustc-workspace-frontend.sh"
TMP_ROOT=$(mktemp -d)
trap 'rm -rf "$TMP_ROOT"' EXIT HUP INT TERM
export TMPDIR="$TMP_ROOT"

fail() {
    echo "FAIL: $1" >&2
    exit 1
}

mkdir -p "$TMP_ROOT/bin"
cat >"$TMP_ROOT/bin/getconf" <<'STUB'
#!/bin/sh
if [ "$1" = _NPROCESSORS_ONLN ]; then
    printf '%s\n' "${FAKE_NPROC:-4}"
fi
STUB
cat >"$TMP_ROOT/rustc" <<'STUB'
#!/bin/sh
printf 'BOOT=%s\n' "${RUSTC_BOOTSTRAP-}" >"$OUT"
printf '%s\n' "$@" >>"$OUT"
STUB
cat >"$TMP_ROOT/old-rustc" <<'STUB'
#!/bin/sh
if [ "${1-}" = -vV ]; then
    printf 'release: 1.99.0\n'
    exit 0
fi
for arg in "$@"; do
    if [ "$arg" = --jobs-frontend ] || [ "$arg" = --jobs-frontend=1 ] || [ "$arg" = -Z ]; then
        exit 1
    fi
done
printf 'BOOT=%s\n' "${RUSTC_BOOTSTRAP-}" >"$OUT"
printf '%s\n' "$@" >>"$OUT"
STUB
cat >"$TMP_ROOT/clippy-driver" <<'STUB'
#!/bin/sh
printf 'CLIPPY\n' >"$OUT"
printf '%s\n' "$@" >>"$OUT"
STUB
chmod +x "$TMP_ROOT/bin/getconf" "$TMP_ROOT/rustc" "$TMP_ROOT/old-rustc" "$TMP_ROOT/clippy-driver"
PATH="$TMP_ROOT/bin:$PATH"
export PATH

run() {
    label=$1
    shift
    OUT="$TMP_ROOT/$label.out"
    export OUT
    # shellcheck disable=SC2086
    env -u RUSTC_BOOTSTRAP -u CARGO_BUILD_JOBS -u RUSTFS_RUSTC_FRONTEND_JOBS "$@"
}

run dev "$WRAPPER" "$TMP_ROOT/rustc" -C embed-bitcode=no --crate-name sample
grep -qx 'BOOT=1' "$TMP_ROOT/dev.out" || fail "unoptimized compile did not export RUSTC_BOOTSTRAP"
grep -qx -- '--jobs-frontend=4' "$TMP_ROOT/dev.out" || fail "unoptimized compile did not request 4 frontend jobs"
grep -qx 'embed-bitcode=no' "$TMP_ROOT/dev.out" || fail "unoptimized compile dropped its arguments"

run dev_lines "$WRAPPER" "$TMP_ROOT/rustc" -C debuginfo=line-tables-only
grep -q -- '--jobs-frontend=' "$TMP_ROOT/dev_lines.out" || fail "line-tables dev compile was not parallelized"

run dev_full "$WRAPPER" "$TMP_ROOT/rustc" -C debuginfo=2
grep -q -- '--jobs-frontend=' "$TMP_ROOT/dev_full.out" || fail "full-debug dev compile was not parallelized"

run dev_opt0 "$WRAPPER" "$TMP_ROOT/rustc" -C opt-level=0
grep -q -- '--jobs-frontend=' "$TMP_ROOT/dev_opt0.out" || fail "explicit opt-level=0 was not parallelized"

run version "$WRAPPER" "$TMP_ROOT/rustc" -vV
grep -qx 'BOOT=' "$TMP_ROOT/version.out" || fail "rustc -vV leaked RUSTC_BOOTSTRAP"
if grep -q -- 'jobs-frontend' "$TMP_ROOT/version.out"; then
    fail "rustc -vV must be passed through unchanged"
fi
grep -qx -- '-vV' "$TMP_ROOT/version.out" || fail "rustc -vV dropped its argument"

run print_cfg "$WRAPPER" "$TMP_ROOT/rustc" - --crate-name ___ --print=cfg
grep -qx 'BOOT=' "$TMP_ROOT/print_cfg.out" || fail "cfg probe leaked RUSTC_BOOTSTRAP"
if grep -q -- 'jobs-frontend' "$TMP_ROOT/print_cfg.out"; then
    fail "cfg probe must be passed through unchanged"
fi

run dash_o "$WRAPPER" "$TMP_ROOT/rustc" -O -C debuginfo=line-tables-only
if grep -q -- 'jobs-frontend' "$TMP_ROOT/dash_o.out"; then
    fail "-O must not enable the unstable frontend"
fi

run codegen_opt "$WRAPPER" "$TMP_ROOT/rustc" --codegen opt-level=3
if grep -q -- 'jobs-frontend' "$TMP_ROOT/codegen_opt.out"; then
    fail "--codegen opt-level=3 must not enable the unstable frontend"
fi

run codegen_eq "$WRAPPER" "$TMP_ROOT/rustc" --codegen=opt-level=s
if grep -q -- 'jobs-frontend' "$TMP_ROOT/codegen_eq.out"; then
    fail "--codegen=opt-level=s must not enable the unstable frontend"
fi

run build_script_custom "$WRAPPER" "$TMP_ROOT/rustc" --crate-name build_script_custom -C incremental=/tmp/incr
if grep -q -- 'jobs-frontend' "$TMP_ROOT/build_script_custom.out"; then
    fail "build_script_* crates must not enable the unstable frontend"
fi

run jobs_00 env CARGO_BUILD_JOBS=00 "$WRAPPER" "$TMP_ROOT/rustc" -C debuginfo=line-tables-only
if grep -q -- 'jobs-frontend' "$TMP_ROOT/jobs_00.out"; then
    fail "CARGO_BUILD_JOBS=00 must not become rustc's all-CPU frontend value"
fi
grep -qx 'BOOT=' "$TMP_ROOT/jobs_00.out" || fail "CARGO_BUILD_JOBS=00 leaked RUSTC_BOOTSTRAP"

run jobs_08 env CARGO_BUILD_JOBS=08 "$WRAPPER" "$TMP_ROOT/rustc" -C debuginfo=line-tables-only
grep -qx -- '--jobs-frontend=8' "$TMP_ROOT/jobs_08.out" || fail "CARGO_BUILD_JOBS=08 should be decimal 8, not octal"

run release "$WRAPPER" "$TMP_ROOT/rustc" -C opt-level=3 -C codegen-units=1
grep -qx 'BOOT=' "$TMP_ROOT/release.out" || fail "release compile leaked RUSTC_BOOTSTRAP"
if grep -q -- '--jobs-frontend' "$TMP_ROOT/release.out"; then
    fail "release compile must not set --jobs-frontend"
fi

run opt2 "$WRAPPER" "$TMP_ROOT/rustc" -C opt-level=2
if grep -q -- '--jobs-frontend' "$TMP_ROOT/opt2.out"; then
    fail "opt-level=2 must not enable the unstable frontend"
fi

run opts "$WRAPPER" "$TMP_ROOT/rustc" -Copt-level=s
if grep -q -- '--jobs-frontend' "$TMP_ROOT/opts.out"; then
    fail "opt-level=s must not enable the unstable frontend"
fi

run build_script "$WRAPPER" "$TMP_ROOT/rustc" --crate-name build_script_build -C incremental=/tmp/incr
if grep -q -- '--jobs-frontend' "$TMP_ROOT/build_script.out"; then
    fail "build scripts must not enable the unstable frontend"
fi
grep -qx 'BOOT=' "$TMP_ROOT/build_script.out" || fail "build script leaked RUSTC_BOOTSTRAP"

cp "$TMP_ROOT/rustc" "$TMP_ROOT/rustc.exe"
chmod +x "$TMP_ROOT/rustc.exe"
run exe "$WRAPPER" "$TMP_ROOT/rustc.exe" -C debuginfo=line-tables-only
grep -q -- '--jobs-frontend=' "$TMP_ROOT/exe.out" || fail "rustc.exe was treated as a non-rustc tool"

run clippy "$WRAPPER" "$TMP_ROOT/clippy-driver" -C incremental=/tmp/incr
grep -qx 'CLIPPY' "$TMP_ROOT/clippy.out" || fail "clippy-driver was not passed through"
if grep -q -- 'jobs-frontend' "$TMP_ROOT/clippy.out"; then
    fail "clippy-driver must not receive rustc frontend flags"
fi

run capped env CARGO_BUILD_JOBS=2 "$WRAPPER" "$TMP_ROOT/rustc" -C debuginfo=line-tables-only
grep -qx -- '--jobs-frontend=2' "$TMP_ROOT/capped.out" || fail "CARGO_BUILD_JOBS=2 did not cap the frontend"

run negative env CARGO_BUILD_JOBS=-2 "$WRAPPER" "$TMP_ROOT/rustc" -C debuginfo=line-tables-only
grep -qx -- '--jobs-frontend=2' "$TMP_ROOT/negative.out" || fail "CARGO_BUILD_JOBS=-2 should mean ncpu-2 (4-2=2)"

run zero env CARGO_BUILD_JOBS=0 "$WRAPPER" "$TMP_ROOT/rustc" -C debuginfo=line-tables-only
if grep -q -- 'jobs-frontend' "$TMP_ROOT/zero.out"; then
    fail "CARGO_BUILD_JOBS=0 must not become rustc's all-CPU frontend value"
fi
grep -qx 'BOOT=' "$TMP_ROOT/zero.out" || fail "CARGO_BUILD_JOBS=0 leaked RUSTC_BOOTSTRAP"

run wide env FAKE_NPROC=32 "$WRAPPER" "$TMP_ROOT/rustc" -C incremental=/tmp/incr
grep -qx -- '--jobs-frontend=8' "$TMP_ROOT/wide.out" || fail "frontend jobs were not capped at 8"

run override env RUSTFS_RUSTC_FRONTEND_JOBS=1 "$WRAPPER" "$TMP_ROOT/rustc" -C incremental=/tmp/incr
if grep -q -- 'jobs-frontend' "$TMP_ROOT/override.out"; then
    fail "a one-thread cap must keep the stable single-threaded frontend"
fi

run all_cpus env RUSTFS_RUSTC_FRONTEND_JOBS=0 "$WRAPPER" "$TMP_ROOT/rustc" -C incremental=/tmp/incr
grep -qx -- '--jobs-frontend=0' "$TMP_ROOT/all_cpus.out" || fail "jobs=0 must pass rustc's all-CPU frontend value"

run unsupported "$WRAPPER" "$TMP_ROOT/old-rustc" -C debuginfo=line-tables-only
if grep -q -- 'jobs-frontend' "$TMP_ROOT/unsupported.out"; then
    fail "a compiler that rejects --jobs-frontend must be invoked unchanged"
fi
grep -qx 'BOOT=' "$TMP_ROOT/unsupported.out" || fail "unsupported compiler leaked RUSTC_BOOTSTRAP"

if "$WRAPPER" >/dev/null 2>"$TMP_ROOT/usage.err"; then
    fail "missing compiler path must fail"
fi
grep -q 'missing compiler path' "$TMP_ROOT/usage.err" || fail "missing compiler path was not diagnosed"

echo "ok: rustc workspace frontend wrapper"
