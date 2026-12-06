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

pending_c=0
pending_name=0
optimized=0
build_script=0
already=0
for arg in "$@"; do
    if [ "$pending_name" -eq 1 ]; then
        pending_name=0
        if [ "$arg" = build_script_build ]; then
            build_script=1
        fi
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
    case "$arg" in
        --crate-name) pending_name=1 ;;
        --crate-name=build_script_build) build_script=1 ;;
        -C) pending_c=1 ;;
        -Copt-level=0) ;;
        -Copt-level=*) optimized=1 ;;
        --jobs-frontend | --jobs-frontend=*) already=1 ;;
    esac
done

if [ "$optimized" -eq 1 ] || [ "$build_script" -eq 1 ] || [ "$already" -eq 1 ]; then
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
                    result=$((cpus - mag))
                    if [ "$result" -lt 1 ]; then
                        result=1
                    fi
                    echo "$result"
                    ;;
            esac
            ;;
        0) echo 1 ;;
        *[!0-9]*) echo "$cpus" ;;
        *) echo "$raw" ;;
    esac
}

if [ -n "${RUSTFS_RUSTC_FRONTEND_JOBS-}" ]; then
    jobs=$RUSTFS_RUSTC_FRONTEND_JOBS
    case "$jobs" in
        0) ;;
        *[!0-9]* | '')
            echo "rustc-workspace-frontend: ignoring invalid RUSTFS_RUSTC_FRONTEND_JOBS=$jobs" >&2
            jobs=$(cargo_job_limit "$(cpu_count)")
            if [ "$jobs" -gt 8 ]; then
                jobs=8
            fi
            ;;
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

frontend_jobs_supported() {
    release=$("$1" -vV 2>/dev/null | awk '/^release:/ { print $2; exit }') || release=
    cache=
    if [ -n "$release" ]; then
        cache="${TMPDIR:-/tmp}/rustfs-frontend-jobs.$release"
        if [ -f "$cache" ]; then
            read -r cached <"$cache" || cached=no
            if [ "$cached" = yes ]; then
                return 0
            fi
            return 1
        fi
    fi
    if RUSTC_BOOTSTRAP=1 "$1" -Z unstable-options --jobs-frontend=1 --version >/dev/null 2>&1; then
        if [ -n "$cache" ]; then
            echo yes >"$cache"
        fi
        return 0
    fi
    if [ -n "$cache" ]; then
        echo no >"$cache"
    fi
    return 1
}

if ! frontend_jobs_supported "$compiler"; then
    exec "$compiler" "$@"
fi

export RUSTC_BOOTSTRAP=1
exec "$compiler" -Z unstable-options --jobs-frontend="$jobs" "$@"
