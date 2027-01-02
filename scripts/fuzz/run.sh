#!/bin/sh

# Copyright 2024 RustFS Team
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Unified fuzz runner script.
#
# Modes:
#   ./scripts/fuzz/run.sh                        # build + run all smoke targets (60s each)
#   BUILD_ONLY=1 ./scripts/fuzz/run.sh           # build only, no fuzz run
#   FUZZ_TARGET=path_containment ./scripts/fuzz/run.sh   # build + run single target
#   MAX_TOTAL_TIME=300 ./scripts/fuzz/run.sh     # nightly-style 300s per target
#
# Environment variables:
#   FUZZ_TARGET     — run only this target (default: all smoke targets; comma- or space-separated list allowed)
#   MAX_TOTAL_TIME  — seconds to fuzz per target (default: 60)
#   FUZZ_SEED       — replay one libFuzzer seed (default: generate and record one per target)
#   ARTIFACT_ROOT   — artifact output directory (default: artifacts)
#   BUILD_ONLY      — set to 1 to skip fuzz runs (default: 0)
#   SKIP_BUILD      — set to 1 to skip build phase (default: 0)
#   USE_PREBUILT_BINARY — set to 1 to run a prebuilt fuzz binary directly
#   PREBUILT_BINARY_DIR — directory containing prebuilt fuzz binaries
#   FUZZ_CODEGEN_UNITS — optional positive integer passed as --codegen-units to cargo-fuzz

set -eu

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
REPO_ROOT=$(CDPATH='' cd -- "$SCRIPT_DIR/../.." && pwd)
FUZZ_DIR="$REPO_ROOT/fuzz"
MAX_TOTAL_TIME=${MAX_TOTAL_TIME:-60}
FUZZ_SEED=${FUZZ_SEED:-}
ARTIFACT_ROOT=${ARTIFACT_ROOT:-artifacts}
FUZZ_TARGET=${FUZZ_TARGET:-}
BUILD_ONLY=${BUILD_ONLY:-0}
SKIP_BUILD=${SKIP_BUILD:-0}
USE_PREBUILT_BINARY=${USE_PREBUILT_BINARY:-0}
PREBUILT_BINARY_DIR=${PREBUILT_BINARY_DIR:-}
FUZZ_TOOLCHAIN=${FUZZ_TOOLCHAIN:-nightly}
FUZZ_CODEGEN_UNITS=${FUZZ_CODEGEN_UNITS:-}

case "$MAX_TOTAL_TIME" in
    ''|0*|*[!0-9]*)
        echo "MAX_TOTAL_TIME must be a positive decimal integer without leading zeroes: $MAX_TOTAL_TIME" >&2
        exit 1
        ;;
esac

if [ -n "$FUZZ_SEED" ]; then
    case "$FUZZ_SEED" in
        0*|*[!0-9]*)
            echo "FUZZ_SEED must be a positive decimal integer without leading zeroes: $FUZZ_SEED" >&2
            exit 1
            ;;
    esac
fi

if [ -n "$FUZZ_CODEGEN_UNITS" ]; then
    case "$FUZZ_CODEGEN_UNITS" in
        0*|*[!0-9]*)
            echo "FUZZ_CODEGEN_UNITS must be a positive decimal integer without leading zeroes: $FUZZ_CODEGEN_UNITS" >&2
            exit 1
            ;;
    esac
fi

cd "$FUZZ_DIR"
mkdir -p "$ARTIFACT_ROOT"

# All buildable fuzz bins registered in fuzz/Cargo.toml. Keep in sync with the
# smoke/nightly matrices in .github/workflows/fuzz.yml. The *_storage_api.rs
# files are `mod` submodules of their parent targets, not standalone bins.
targets="admission_permit archive_extract bucket_resync_status bucket_validation express_append_meta express_binding express_listing express_rename_journal express_session fuzz_admin_inputs fuzz_aws_chunked_and_checksums fuzz_bitrot_framing fuzz_compression_stream fuzz_crypto_jwt_encdec_license fuzz_delete_legacy_ambiguous fuzz_delete_log_record fuzz_delete_metadata_quorum fuzz_diagnostics_cgroup_and_vendored fuzz_distributed_lock_and_config fuzz_erasure_range_decode fuzz_extract_quota fuzz_filemeta_decode fuzz_filemeta_version_history fuzz_http1_etag fuzz_iam_federation_and_keystone fuzz_iam_policy_eval fuzz_internode_protos fuzz_kms_envelope fuzz_kv_and_object_cache fuzz_lifecycle_version_selection fuzz_list_objects_v1_marker fuzz_migration_and_site_replication fuzz_multipart_checksum fuzz_multipart_list_parts_quorum fuzz_multipart_read_ranges fuzz_multipool_read_quorum fuzz_multiprotocol_wire fuzz_pool_endpoint_scheme_identity fuzz_rio_v2_compress_and_dare fuzz_s3_headers_tagging_and_governance fuzz_s3_select_sql fuzz_s3_sigv4_and_xml fuzz_s3tables_and_iceberg_rest fuzz_s3vectors_protocol fuzz_sse_and_tls_material fuzz_trusted_proxies_forwarding fuzz_usage_cache_pages fuzz_usage_observation grpc_connection_generation heal_admission local_metadata notify_xml path_containment peer_ip_snapshot policy_ingress replication_expired_retention s3_http_operation_attribution sigv4_request"
registered_targets="$targets"
if [ -n "$FUZZ_TARGET" ]; then
    requested=$(printf '%s' "$FUZZ_TARGET" | tr ',' ' ')
    validated=""
    # Split the list on whitespace without expanding user input as filenames.
    set -f
    for candidate in $requested; do
        case " $registered_targets " in
            *" $candidate "*) ;;
            *) echo "Unregistered FUZZ_TARGET: $candidate" >&2; exit 1 ;;
        esac
        case " $validated " in
            *" $candidate "*) continue ;;
        esac
        validated="${validated:+$validated }$candidate"
    done
    set +f
    targets=$validated
    if [ -z "$targets" ]; then
        echo "FUZZ_TARGET resolved to an empty target list" >&2
        exit 1
    fi
fi

sha256_of_file() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1" | awk '{print $1}'
    else
        python3 -c 'import hashlib, pathlib, sys; print(hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest())' "$1"
    fi
}

corpus_digest_info() {
    python3 - "$1" <<'PY'
import hashlib
import pathlib
import sys

corpus = pathlib.Path(sys.argv[1])
files = sorted(p for p in corpus.rglob("*") if p.is_file())
h = hashlib.sha256()
for path in files:
    rel = path.relative_to(corpus).as_posix().encode("utf-8")
    data = path.read_bytes()
    h.update(rel + b"\0" + str(len(data)).encode("ascii") + b"\0")
    h.update(hashlib.sha256(data).digest())
print(f"{len(files)} {h.hexdigest()}")
PY
}

cargo_fuzz_target() {
    fuzz_command=$1
    fuzz_name=$2
    shift 2
    case "$fuzz_name" in
        fuzz_s3_select_sql) fuzz_feature=s3-select ;;
        *) fuzz_feature=core ;;
    esac
    set -- --no-default-features --features "$fuzz_feature" ${fuzz_name:+"$fuzz_name"} "$@"
    if [ -n "${CARGO_TARGET_DIR:-}" ]; then
        set -- --target-dir "$CARGO_TARGET_DIR" "$@"
    fi
    if [ -n "$FUZZ_CODEGEN_UNITS" ]; then
        set -- --codegen-units "$FUZZ_CODEGEN_UNITS" "$@"
    fi
    cargo "+${FUZZ_TOOLCHAIN}" fuzz "$fuzz_command" "$@"
}

# cargo-fuzz accepts one target or all enabled bins. For two or more core
# targets, build every core bin once to reuse the instrumented dependencies.
# Only the requested harnesses are staged or run.
if [ "$SKIP_BUILD" != "1" ]; then
    core_count=0
    core_target=""
    build_select=0
    for target in $targets; do
        case "$target" in
            fuzz_s3_select_sql) build_select=1 ;;
            *) core_count=$((core_count + 1)); core_target=$target ;;
        esac
    done
    if [ "$core_count" -gt 0 ]; then
        if [ "$core_count" -gt 1 ]; then
            core_target=""
        fi
        echo "==> cargo +${FUZZ_TOOLCHAIN} fuzz build ${core_target:-(core targets)}"
        cargo_fuzz_target build "$core_target"
    fi
    if [ "$build_select" = "1" ]; then
        echo "==> cargo +${FUZZ_TOOLCHAIN} fuzz build fuzz_s3_select_sql"
        cargo_fuzz_target build fuzz_s3_select_sql
    fi
fi

if [ "$BUILD_ONLY" = "1" ]; then
    echo "==> Build-only mode; skipping fuzz runs."
    exit 0
fi

if [ "$USE_PREBUILT_BINARY" = "1" ]; then
    toolchain=${FUZZ_BUILD_TOOLCHAIN:-$(RUSTUP_AUTO_INSTALL=0 rustc "+${FUZZ_TOOLCHAIN}" --version 2>/dev/null || printf 'prebuilt')}
else
    toolchain=$(RUSTUP_AUTO_INSTALL=0 rustc "+${FUZZ_TOOLCHAIN}" --version 2>/dev/null || RUSTUP_AUTO_INSTALL=0 rustc --version 2>/dev/null || printf 'unknown')
fi

# Phase 2: run each target (incremental — no recompilation if already built)
for target in $targets; do
    artifact_dir="$ARTIFACT_ROOT/$target"
    corpus_dir="$FUZZ_DIR/corpus/$target"
    mkdir -p "$artifact_dir"
    mkdir -p "$corpus_dir"

    seed="$FUZZ_SEED"
    if [ -z "$seed" ]; then
        seed=$(printf '%s\n' "${GITHUB_RUN_ID:-local}:${GITHUB_RUN_ATTEMPT:-0}:$target:$(date +%s):$$" | cksum | awk '{print $1}')
        if [ "$seed" = "0" ]; then
            seed=1
        fi
    fi
    revision=$(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null || printf 'unknown')
    if [ "$revision" = "unknown" ]; then
        git_dirty="unknown"
    elif [ -n "$(git -C "$REPO_ROOT" status --porcelain --untracked-files=normal 2>/dev/null)" ]; then
        git_dirty="true"
    else
        git_dirty="false"
    fi
    if [ "$USE_PREBUILT_BINARY" = "1" ]; then
        runner_mode="prebuilt"
    else
        runner_mode="cargo-fuzz"
    fi

    corpus_info=$(corpus_digest_info "$corpus_dir")
    corpus_files=$(printf '%s\n' "$corpus_info" | awk '{print $1}')
    corpus_sha256=$(printf '%s\n' "$corpus_info" | awk '{print $2}')

    started_epoch=$(date +%s)
    exit_code=0
    dict_file="$FUZZ_DIR/dictionaries/$target.dict"
    set --
    if [ -f "$dict_file" ]; then
        set -- "-dict=$dict_file"
    fi

    if [ "$USE_PREBUILT_BINARY" = "1" ]; then
        binary_dir="$PREBUILT_BINARY_DIR"
        if [ -z "$binary_dir" ]; then
            if [ -n "${CARGO_BUILD_TARGET:-}" ]; then
                binary_dir="$FUZZ_DIR/target/${CARGO_BUILD_TARGET}/release"
            else
                binary_dir="$FUZZ_DIR/target/release"
            fi
        fi
        binary_path="$binary_dir/$target"
        if [ ! -x "$binary_path" ]; then
            echo "Missing executable prebuilt fuzz binary: $binary_path" >&2
            exit 1
        fi
        echo "==> $binary_path (-max_total_time=$MAX_TOTAL_TIME, -seed=$seed, -artifact_prefix=$artifact_dir/, corpus=$corpus_dir)"
        set +e
        "$binary_path" -max_total_time="$MAX_TOTAL_TIME" -seed="$seed" -artifact_prefix="$artifact_dir/" "$@" "$corpus_dir"
        exit_code=$?
        set -e
    else
        echo "==> cargo +${FUZZ_TOOLCHAIN} fuzz run $target (-max_total_time=$MAX_TOTAL_TIME, -seed=$seed, -artifact_prefix=$artifact_dir/)"
        set +e
        cargo_fuzz_target run "$target" -- -max_total_time="$MAX_TOTAL_TIME" -seed="$seed" -artifact_prefix="$artifact_dir/" "$@"
        exit_code=$?
        set -e
    fi

    finished_epoch=$(date +%s)
    elapsed_seconds=$((finished_epoch - started_epoch))

    reproducer_file=""
    reproducer_sha256=""
    for candidate in "$artifact_dir"/crash-* "$artifact_dir"/timeout-* "$artifact_dir"/oom-*; do
        if [ -f "$candidate" ]; then
            reproducer_file=$(basename "$candidate")
            reproducer_sha256=$(sha256_of_file "$candidate")
            break
        fi
    done

    {
        printf 'target=%s\n' "$target"
        printf 'toolchain=%s\n' "$toolchain"
        printf 'seed=%s\n' "$seed"
        printf 'max_total_time=%s\n' "$MAX_TOTAL_TIME"
        printf 'elapsed_seconds=%s\n' "$elapsed_seconds"
        printf 'exit_code=%s\n' "$exit_code"
        printf 'corpus_files=%s\n' "$corpus_files"
        printf 'corpus_sha256=%s\n' "$corpus_sha256"
        printf 'reproducer_file=%s\n' "$reproducer_file"
        printf 'reproducer_sha256=%s\n' "$reproducer_sha256"
        printf 'git_revision=%s\n' "$revision"
        printf 'git_dirty=%s\n' "$git_dirty"
        printf 'runner_mode=%s\n' "$runner_mode"
    } > "$artifact_dir/run-manifest.txt"

    python3 - "$artifact_dir/run-summary.json" \
        "$target" "$toolchain" "$seed" "$MAX_TOTAL_TIME" "$elapsed_seconds" "$exit_code" \
        "$corpus_files" "$corpus_sha256" "$reproducer_file" "$reproducer_sha256" \
        "$revision" "$git_dirty" "$runner_mode" <<'PY'
import json
import pathlib
import sys

(
    out_path,
    target,
    toolchain,
    seed,
    max_total_time,
    elapsed_seconds,
    exit_code,
    corpus_files,
    corpus_sha256,
    reproducer_file,
    reproducer_sha256,
    git_revision,
    git_dirty,
    runner_mode,
) = sys.argv[1:]

payload = {
    "schema_version": 1,
    "target": target,
    "toolchain": toolchain,
    "seed": int(seed),
    "max_total_time": int(max_total_time),
    "elapsed_seconds": int(elapsed_seconds),
    "exit_code": int(exit_code),
    "corpus_files": int(corpus_files),
    "corpus_sha256": corpus_sha256,
    "reproducer_file": reproducer_file or None,
    "reproducer_sha256": reproducer_sha256 or None,
    "git_revision": git_revision,
    "git_dirty": git_dirty,
    "runner_mode": runner_mode,
}
pathlib.Path(out_path).write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
PY

    if [ "$exit_code" -ne 0 ]; then
        exit "$exit_code"
    fi
done
