#!/bin/sh
# Parallelize the rustc frontend for dev/test builds of workspace crates.
#
# Profiles of `cargo build -p rustfs --bins` showed the dev critical path is
# single-threaded trait solving. `--jobs-frontend` is still unstable, so this
# wrapper enables it only for unoptimized (opt-level absent or 0) rustc
# invocations that are not build scripts. Optimized profiles, including
# opt-level 1/2/3/s/z, are executed unchanged.
#
# Not referenced from .cargo/config.toml: cargo.exe CreateProcess cannot run a
# shell script, and a /usr/bin/env shebang fails in Nix sandboxes that have
# /bin/sh but not /usr/bin/env. Unix Make, build-rustfs.sh, and the Linux CI
# setup action export CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER instead.
#
# RUSTC_BOOTSTRAP is exported only for the rustc process that receives the
# flag, and only after this compiler accepts the flag. It is not a Cargo [env]
# entry.

set -eu

if [ "$#" -lt 1 ]; then
    echo "rustc-workspace-frontend: missing compiler path" >&2
    exit 2
fi

compiler=$1
shift

base=$(basename "$compiler")
case "$base" in
    rustc | rustc.exe) ;;
    *) exec "$compiler" "$@" ;;
esac

# Cargo discovers the compiler with `rustc -vV` and
# `rustc - --crate-name ___ --print=cfg`. Those must not see RUSTC_BOOTSTRAP
# or --jobs-frontend: the extra cfgs would be recorded in .rustc_info.json and
# then applied to release builds, and integration tests would miss
# CARGO_BIN_EXE_* .
pending_c=0
pending_name=0
pending_opt=0
pending_codegen=0
optimized=0
build_script=0
already=0
info_probe=0
for arg in "$@"; do
    if [ "$pending_name" -eq 1 ]; then
        pending_name=0
        case "$arg" in
            ___) info_probe=1 ;;
            build_script*) build_script=1 ;;
        esac
        continue
    fi
    if [ "$pending_c" -eq 1 ]; then
        pending_c=0
        case "$arg" in
            opt-level=0) ;;
            opt-level=*) optimized=1 ;;
        esac
        continue
    fi
    if [ "$pending_opt" -eq 1 ]; then
        pending_opt=0
        case "$arg" in
            0) ;;
            *) optimized=1 ;;
        esac
        continue
    fi
    if [ "$pending_codegen" -eq 1 ]; then
        pending_codegen=0
        case "$arg" in
            opt-level=0) ;;
            opt-level=*) optimized=1 ;;
        esac
        continue
    fi
    case "$arg" in
        -vV | -Vv | --version | --help | -h) info_probe=1 ;;
        --print | --print=*) info_probe=1 ;;
        --crate-name) pending_name=1 ;;
        --crate-name=___) info_probe=1 ;;
        --crate-name=build_script*) build_script=1 ;;
        -C) pending_c=1 ;;
        -Copt-level=0) ;;
        -Copt-level=*) optimized=1 ;;
        -O) optimized=1 ;;
        --opt-level) pending_opt=1 ;;
        --opt-level=0) ;;
        --opt-level=*) optimized=1 ;;
        --codegen) pending_codegen=1 ;;
        --codegen=opt-level=0) ;;
        --codegen=opt-level=*) optimized=1 ;;
        --jobs-frontend | --jobs-frontend=*) already=1 ;;
    esac
done

if [ "$info_probe" -eq 1 ] || [ "$optimized" -eq 1 ] || [ "$build_script" -eq 1 ] || [ "$already" -eq 1 ]; then
    exec "$compiler" "$@"
fi

cpu_count() {
    n=
    if command -v getconf >/dev/null 2>&1; then
        n=$(getconf _NPROCESSORS_ONLN 2>/dev/null || true)
    fi
    case "$n" in
        '' | *[!0-9]*) n= ;;
    esac
    if [ -z "$n" ] || [ "$n" -le 0 ]; then
        if command -v nproc >/dev/null 2>&1; then
            n=$(nproc 2>/dev/null || true)
        fi
    fi
    case "$n" in
        '' | *[!0-9]*) n= ;;
    esac
    if [ -z "$n" ] || [ "$n" -le 0 ]; then
        if command -v sysctl >/dev/null 2>&1; then
            n=$(sysctl -n hw.ncpu 2>/dev/null || true)
        fi
    fi
    case "$n" in
        '' | *[!0-9]*) n=1 ;;
    esac
    if [ "$n" -le 0 ]; then
        n=1
    fi
    echo "$n"
}

# dash has no 10# base prefix, and 08 is an invalid octal literal. Strip
# leading zeros before arithmetic so 00 and 08 stay decimal.
strip_leading_zeros() {
    v=$1
    while :; do
        case "$v" in
            0*) v=${v#0} ;;
            *) break ;;
        esac
        if [ -z "$v" ]; then
            break
        fi
    done
    if [ -z "$v" ]; then
        echo 0
    else
        echo "$v"
    fi
}

# Cargo: negative means ncpu+value; 0 is not a real job count and must not
# become rustc's --jobs-frontend=0 ("all CPUs"), which skips the RSS cap.
cargo_job_limit() {
    cpus=$1
    raw=${CARGO_BUILD_JOBS-}
    case "$raw" in
        '' | default) echo "$cpus" ;;
        -*)
            mag=${raw#-}
            case "$mag" in
                '' | *[!0-9]*) echo "$cpus" ;;
                *)
                    result=$((cpus - $(strip_leading_zeros "$mag")))
                    if [ "$result" -lt 1 ]; then
                        result=1
                    fi
                    echo "$result"
                    ;;
            esac
            ;;
        *[!0-9]*) echo "$cpus" ;;
        *)
            # 00 and 0 are zero. rustc treats --jobs-frontend=0 as all CPUs,
            # which would skip the cap. A zero Cargo job count is one thread.
            value=$(strip_leading_zeros "$raw")
            if [ "$value" -lt 1 ]; then
                echo 1
            else
                echo "$value"
            fi
            ;;
    esac
}

if [ -n "${RUSTFS_RUSTC_FRONTEND_JOBS-}" ]; then
    jobs=$RUSTFS_RUSTC_FRONTEND_JOBS
    case "$jobs" in
        *[!0-9]* | '')
            echo "rustc-workspace-frontend: ignoring invalid RUSTFS_RUSTC_FRONTEND_JOBS=$jobs" >&2
            jobs=$(cargo_job_limit "$(cpu_count)")
            if [ "$jobs" -gt 8 ]; then
                jobs=8
            fi
            ;;
        *) jobs=$(strip_leading_zeros "$jobs") ;;
    esac
else
    jobs=$(cargo_job_limit "$(cpu_count)")
    if [ "$jobs" -gt 8 ]; then
        jobs=8
    fi
fi

# 1 is rustc's default frontend. 0 is the explicit all-CPU override.
if [ "$jobs" -eq 1 ]; then
    exec "$compiler" "$@"
fi

# No on-disk cache: parallel cargo invocations would race a shared file, and
# a missing or read-only TMPDIR must not fail the build under set -eu.
frontend_jobs_supported() {
    RUSTC_BOOTSTRAP=1 "$1" -Z unstable-options --jobs-frontend=1 --version >/dev/null 2>&1
}

if ! frontend_jobs_supported "$compiler"; then
    exec "$compiler" "$@"
fi

export RUSTC_BOOTSTRAP=1
exec "$compiler" -Z unstable-options --jobs-frontend="$jobs" "$@"
