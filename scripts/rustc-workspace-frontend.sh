#!/usr/bin/env bash
# Cargo rustc-workspace-wrapper: parallelize the rustc frontend for dev/test
# builds of workspace crates.
#
# Round-1 profiles of `cargo build -p rustfs --bins` showed the dev critical
# path is single-threaded trait solving inside rustc (rustfs library frontend
# ~3283s of a 4348s wall clock; rustfs-ecstore frontend ~699s). Codegen and
# linking were small, and rustc 1.100 already links with lld. `--jobs-frontend`
# is still unstable, so this wrapper enables it only for non-release
# workspace crates. Release/production/profiling compiles pass opt-level=3
# and are executed unchanged: thin LTO, codegen-units, debug, and strip stay
# as declared in Cargo.toml.
#
# RUSTC_BOOTSTRAP is exported only for the rustc process that receives the
# unstable flag. It is not a Cargo [env] entry, so `cargo run` and tests do
# not see it.
#
# Thread cap: min(nproc, CARGO_BUILD_JOBS if set, 8). One frontend thread on
# rustfs already reached ~8 GB RSS; an uncapped machine must not multiply that
# without a bound. Set RUSTFS_RUSTC_FRONTEND_JOBS=0 to pass rustc's own
# "all logical CPUs" value, or any positive integer to override the cap.

set -euo pipefail

if [ "$#" -lt 1 ]; then
    echo "rustc-workspace-frontend: missing compiler path" >&2
    exit 2
fi

compiler=$1
shift

if [ "$(basename "$compiler")" != "rustc" ]; then
    exec "$compiler" "$@"
fi

has_opt3=0
has_dev_debug=0
already_set=0
for arg in "$@"; do
    case "$arg" in
        opt-level=3 | -Copt-level=3) has_opt3=1 ;;
        incremental=* | -Cincremental=* | debuginfo=line-tables-only | -Cdebuginfo=line-tables-only)
            has_dev_debug=1
            ;;
        --jobs-frontend | --jobs-frontend=*) already_set=1 ;;
    esac
done

# opt-level=3 covers release, production, profiling, and bench. An explicit
# --jobs-frontend from the caller wins, so this wrapper does not stack flags.
if [ "$has_opt3" -eq 1 ] || [ "$already_set" -eq 1 ] || [ "$has_dev_debug" -eq 0 ]; then
    exec "$compiler" "$@"
fi

if [ -n "${RUSTFS_RUSTC_FRONTEND_JOBS:-}" ]; then
    jobs=$RUSTFS_RUSTC_FRONTEND_JOBS
else
    jobs=$(nproc 2>/dev/null || echo 1)
    if [ -n "${CARGO_BUILD_JOBS:-}" ] && [ "$CARGO_BUILD_JOBS" -lt "$jobs" ]; then
        jobs=$CARGO_BUILD_JOBS
    fi
    if [ "$jobs" -gt 8 ]; then
        jobs=8
    fi
fi

case "$jobs" in
    '' | *[!0-9]*)
        echo "rustc-workspace-frontend: RUSTFS_RUSTC_FRONTEND_JOBS must be a non-negative integer" >&2
        exit 2
        ;;
esac

# One thread is the compiler default. Skip the unstable flag entirely.
# Zero is rustc's own "all logical CPUs" value and must be passed through.
if [ "$jobs" -eq 1 ]; then
    exec "$compiler" "$@"
fi

export RUSTC_BOOTSTRAP=1
exec "$compiler" -Z unstable-options --jobs-frontend="$jobs" "$@"
