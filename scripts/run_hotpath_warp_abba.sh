#!/usr/bin/env bash
# Formal Linux / production-cluster ABBA runner for the hotpath warp matrix.
#
# This script is intentionally a thin orchestrator around the existing
# run_object_batch_bench_enhanced.sh load driver and hotpath_warp_ab_gate.sh
# relative-budget gate. It runs each durability/workload cell as:
#
#   A1 baseline -> B1 candidate -> B2 candidate -> A2 baseline
#
# Candidate legs are compared against A1. The final A2 leg is also compared
# against A1 to quantify baseline drift separately from candidate deltas.

set -euo pipefail

PROJECT_ROOT="$(git rev-parse --show-toplevel)"
ENHANCED_BENCH="${PROJECT_ROOT}/scripts/run_object_batch_bench_enhanced.sh"
GATE="${PROJECT_ROOT}/scripts/hotpath_warp_ab_gate.sh"

BASELINE_BIN=""
CANDIDATE_BIN=""
BASELINE_REVISION="unknown"
CANDIDATE_REVISION="unknown"
ENDPOINT=""
DEPLOY_HOOK=""
CLUSTER_LOCK_FILE=""
RESTORE_HOOK=""
HOOK_TIMEOUT_SECS=180
NODE_QUEUE_DEVICES=()
NODE_QUEUE_TIMEOUT_SECS=60
REQUIRE_RENAME_RANK_METRICS=false
HEALTH_PATH="/health"
ADDRESS="127.0.0.1:9000"
DATA_ROOT="/tmp/rustfs-hotpath-abba"
DISKS=4
ACCESS_KEY="rustfsadmin"
SECRET_KEY="rustfsadmin"
REGION="us-east-1"
WARP_BIN="warp"
CONCURRENCY=8
DURATION="60s"
ROUNDS=3
COOLDOWN_SECS=20
HEALTH_TIMEOUT_SECS=180
DATASET_OBJECTS_PER_WORKER=8
FAIL_PCT=10
WARN_PCT=5
ALLOW_REGRESSION=false
EXEMPTION_REASON="deliberate correctness tradeoff"
OUT_DIR="${PROJECT_ROOT}/target/hotpath-abba/$(date -u +%Y%m%dT%H%M%SZ 2>/dev/null || echo run)"
DRY_RUN=false
ALLOW_UNMANAGED_EXTERNAL=false
AFTER_PROBE=false
NODE_DOCKER_CONTAINERS=()
NODE_SSH_TARGETS=()
NODE_SSH_IDENTITY_FILE=""
NODE_SSH_TIMEOUT_SECS=30
REQUIRE_NODE_TELEMETRY=false
SERVICE_PROMETHEUS_QUERY_URL=""
SERVICE_PROMETHEUS_QUERY=""
SERVICE_METRICS_SERVICE_NAME=""

WORKLOADS=(
  "put-4kib|put|4KiB"
  "put-4mib|put|4MiB"
  "get-4kib|get|4KiB"
  "get-4mib|get|4MiB"
  "get-10mib|get|10MiB"
  "mixed-256k|mixed|256KiB"
)
WORKLOAD_OVERRIDES=()
DRIVE_SYNC_MATRIX=("sync-on|true" "sync-off|false")
DRIVE_SYNC_OVERRIDES=()

usage() {
  cat <<'USAGE'
Usage: scripts/run_hotpath_warp_abba.sh --baseline-bin <path> --candidate-bin <path> [options]

Formal ABBA mode for Linux runners or production-like clusters. The schedule is
A1 baseline -> B1 candidate -> B2 candidate -> A2 baseline for every workload
and drive-sync cell.

Required:
  --baseline-bin <path>     Baseline RustFS binary.
  --candidate-bin <path>    Candidate RustFS binary.
  --baseline-revision <id>  Source revision for the baseline binary.
  --candidate-revision <id> Source revision for the candidate binary.

Local Linux runner mode:
  --address <host:port>     Local RustFS address (default 127.0.0.1:9000).
  --disks <n>               Throwaway local disks per node (default 4).
  --data-root <path>        Local disk root (default /tmp/rustfs-hotpath-abba).
                            A reused run namespace is rejected; this runner
                            never deletes existing benchmark disks.

Production / cluster mode:
  --endpoint <host:port>    Existing cluster endpoint. Enables external mode.
  --deploy-hook <cmd>       Command run before each ABBA leg. It receives:
                              HOTPATH_ABBA_LEG=A1|B1|B2|A2
                              HOTPATH_ABBA_PHASE=baseline|candidate
                              HOTPATH_ABBA_BINARY=<baseline/candidate binary>
                              HOTPATH_ABBA_DRIVE_SYNC=true|false
                              HOTPATH_ABBA_WORKLOAD=<workload name>
                              HOTPATH_ABBA_MODE=put|get|mixed
                              HOTPATH_ABBA_SIZE=<object size>
                              HOTPATH_ABBA_CELL_ID=<sync/workload/leg>
                              HOTPATH_ABBA_DATASET_NAMESPACE=<run namespace>
                              HOTPATH_ABBA_BUCKET=<per-leg benchmark bucket>
                              HOTPATH_ABBA_DEPLOY_EVIDENCE_FILE=<path>
                              The hook must deploy the selected binary, reset or
                              provision HOTPATH_ABBA_BUCKET for the requested
                              mode, then write a non-empty evidence file.
  --cluster-lock-file <path> Reserve this cluster on the controller using flock.
  --restore-hook <path>      Executable run once after deployment starts, even on
                            failure or interruption. Requires --cluster-lock-file.
  --hook-timeout-secs <n>    Bound managed deploy and restore hooks (default 180).
  --node-queue-devices <node=dev+dev>
                            Wait for two quiet 5s windows before each PUT attempt.
  --node-queue-timeout-secs <n>
                            Bound the cluster queue wait (default 60).
  --require-rename-rank-metrics
                            Require both rename completion ranks to advance in
                            each PUT attempt's service metrics.
  --allow-unmanaged-external Preserve legacy external mode without a deploy
                              hook. Its output is not formal ABBA evidence.
  --after-probe              Enable per-round PUT HEAD/GET/hash verification.
  --node-docker-container <node=container>
                              Capture Docker CPU/memory/network/block I/O snapshots.
  --node-ssh-target <node=host>
                              Capture node CPU/RSS/IOPS/await/PSI/scheduler telemetry.
  --node-ssh-identity-file <path>
                              SSH identity file for node telemetry.
  --node-ssh-timeout-secs <n>
                              Bound each remote telemetry command (default 30).
  --require-node-telemetry    Fail a round if SSH node telemetry is incomplete.
  --service-prometheus-query-url <url>
                              Prometheus query endpoint for PUT stage snapshots.
  --service-prometheus-query <query>
                              PromQL selector; include internode RPC metrics when needed.
  --service-metrics-service-name <name>
                              Optional service.name filter for stage snapshots.
  --workload <name|mode|size> Restrict the matrix; repeat for multiple workloads.
  --drive-sync <label|true|false> Restrict durability cells; repeat if needed.
  --health-path <path>      Readiness path (default /health).

Benchmark:
  --duration <dur>          warp duration per cell (default 60s).
  --rounds <n>              rounds per cell; must be >= 3 (default 3).
  --cooldown <n>            cooldown seconds between rounds/sizes (default 20).
  --concurrency <n>         warp concurrency (default 8).
  --warp-bin <path>         warp binary (default warp).

Credentials:
  --access-key <value>      S3 access key (default rustfsadmin).
  --secret-key <value>      S3 secret key (default rustfsadmin).
  --region <value>          S3 region (default us-east-1).

Gate:
  --fail-pct <n>            Regression budget that fails gate (default 10).
  --warn-pct <n>            Regression budget that warns (default 5).
  --allow-regression        Downgrade candidate gate FAIL to WARN.
  --exemption-reason <s>    Reason recorded when allow-regression is used.

Output:
  --out-dir <path>          Output dir (default target/hotpath-abba/<ts>).
  --dry-run                 Print commands without starting servers or warp.
  -h, --help

Outputs:
  <out-dir>/abba_schedule.csv
  <out-dir>/candidate_gate.md
  <out-dir>/baseline_drift_gate.md
  <out-dir>/summary.md
  <out-dir>/<workload>/<sync>/<leg>/{median_summary.csv,baseline_compare.csv}
USAGE
}

die() {
  echo "error: $*" >&2
  exit 2
}

log() {
  printf '[hotpath-abba] %s\n' "$*" >&2
}

run() {
  if [[ "$DRY_RUN" == "true" ]]; then
    { printf 'DRY-RUN:'; printf ' %q' "$@"; printf '\n'; } >&2
    return 0
  fi
  "$@"
}

validate_positive_int() {
  local value="$1" name="$2"
  [[ "$value" =~ ^[0-9]+$ && "$value" -gt 0 ]] || die "$name must be a positive integer"
}

validate_workload_spec() {
  local spec="$1" name mode size extra
  IFS='|' read -r name mode size extra <<<"$spec"
  [[ -n "$name" && -n "$mode" && -n "$size" && -z "${extra:-}" ]] || die "--workload must be name|mode|size"
  case "$mode" in
    put|get|mixed) ;;
    *) die "--workload mode must be put, get, or mixed" ;;
  esac
}

validate_drive_sync_spec() {
  local spec="$1" label value extra
  IFS='|' read -r label value extra <<<"$spec"
  [[ -n "$label" && -n "$value" && -z "${extra:-}" ]] || die "--drive-sync must be label|true|false"
  [[ "$value" == "true" || "$value" == "false" ]] || die "--drive-sync value must be true or false"
}

validate_docker_targets() {
  local entry node seen_nodes=""
  for entry in "${NODE_DOCKER_CONTAINERS[@]}"; do
    [[ "$entry" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]*=.+$ && "$entry" != *$'\n'* && "$entry" != *,* ]] || die "--node-docker-container must be node=container without commas or newlines"
    node="${entry%%=*}"
    [[ " $seen_nodes " != *" $node "* ]] || die "--node-docker-container repeats node: $node"
    seen_nodes="${seen_nodes} ${node}"
  done
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --baseline-bin) BASELINE_BIN="$2"; shift 2 ;;
    --candidate-bin) CANDIDATE_BIN="$2"; shift 2 ;;
    --baseline-revision) BASELINE_REVISION="$2"; shift 2 ;;
    --candidate-revision) CANDIDATE_REVISION="$2"; shift 2 ;;
    --endpoint) ENDPOINT="$2"; shift 2 ;;
    --deploy-hook) DEPLOY_HOOK="$2"; shift 2 ;;
    --cluster-lock-file) CLUSTER_LOCK_FILE="$2"; shift 2 ;;
    --restore-hook) RESTORE_HOOK="$2"; shift 2 ;;
    --hook-timeout-secs) HOOK_TIMEOUT_SECS="$2"; shift 2 ;;
    --node-queue-devices) NODE_QUEUE_DEVICES+=("$2"); shift 2 ;;
    --node-queue-timeout-secs) NODE_QUEUE_TIMEOUT_SECS="$2"; shift 2 ;;
    --require-rename-rank-metrics) REQUIRE_RENAME_RANK_METRICS=true; shift ;;
    --health-path) HEALTH_PATH="$2"; shift 2 ;;
    --address) ADDRESS="$2"; shift 2 ;;
    --data-root) DATA_ROOT="$2"; shift 2 ;;
    --disks) DISKS="$2"; shift 2 ;;
    --access-key) ACCESS_KEY="$2"; shift 2 ;;
    --secret-key) SECRET_KEY="$2"; shift 2 ;;
    --region) REGION="$2"; shift 2 ;;
    --warp-bin) WARP_BIN="$2"; shift 2 ;;
    --concurrency) CONCURRENCY="$2"; shift 2 ;;
    --duration) DURATION="$2"; shift 2 ;;
    --rounds) ROUNDS="$2"; shift 2 ;;
    --cooldown) COOLDOWN_SECS="$2"; shift 2 ;;
    --health-timeout) HEALTH_TIMEOUT_SECS="$2"; shift 2 ;;
    --fail-pct) FAIL_PCT="$2"; shift 2 ;;
    --warn-pct) WARN_PCT="$2"; shift 2 ;;
    --allow-regression) ALLOW_REGRESSION=true; shift ;;
    --exemption-reason) EXEMPTION_REASON="$2"; shift 2 ;;
    --out-dir) OUT_DIR="$2"; shift 2 ;;
    --dry-run) DRY_RUN=true; shift ;;
    --allow-unmanaged-external) ALLOW_UNMANAGED_EXTERNAL=true; shift ;;
    --after-probe) AFTER_PROBE=true; shift ;;
    --node-docker-container) NODE_DOCKER_CONTAINERS+=("$2"); shift 2 ;;
    --node-ssh-target) NODE_SSH_TARGETS+=("$2"); shift 2 ;;
    --node-ssh-identity-file) NODE_SSH_IDENTITY_FILE="$2"; shift 2 ;;
    --node-ssh-timeout-secs) NODE_SSH_TIMEOUT_SECS="$2"; shift 2 ;;
    --require-node-telemetry) REQUIRE_NODE_TELEMETRY=true; shift ;;
    --service-prometheus-query-url) SERVICE_PROMETHEUS_QUERY_URL="$2"; shift 2 ;;
    --service-prometheus-query) SERVICE_PROMETHEUS_QUERY="$2"; shift 2 ;;
    --service-metrics-service-name) SERVICE_METRICS_SERVICE_NAME="$2"; shift 2 ;;
    --workload) WORKLOAD_OVERRIDES+=("$2"); shift 2 ;;
    --drive-sync) DRIVE_SYNC_OVERRIDES+=("$2"); shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done

if ((${#NODE_DOCKER_CONTAINERS[@]} > 0)); then
  validate_docker_targets
fi

if ((${#WORKLOAD_OVERRIDES[@]} > 0)); then
  for workload in "${WORKLOAD_OVERRIDES[@]}"; do
    validate_workload_spec "$workload"
  done
  WORKLOADS=("${WORKLOAD_OVERRIDES[@]}")
fi
if ((${#DRIVE_SYNC_OVERRIDES[@]} > 0)); then
  for drive_sync in "${DRIVE_SYNC_OVERRIDES[@]}"; do
    validate_drive_sync_spec "$drive_sync"
  done
  DRIVE_SYNC_MATRIX=("${DRIVE_SYNC_OVERRIDES[@]}")
fi

validate_positive_int "$DISKS" "--disks"
validate_positive_int "$CONCURRENCY" "--concurrency"
validate_positive_int "$ROUNDS" "--rounds"
validate_positive_int "$COOLDOWN_SECS" "--cooldown"
validate_positive_int "$HEALTH_TIMEOUT_SECS" "--health-timeout"
validate_positive_int "$FAIL_PCT" "--fail-pct"
validate_positive_int "$WARN_PCT" "--warn-pct"
[[ "$ROUNDS" -ge 3 ]] || die "--rounds must be >= 3 for formal ABBA evidence"
[[ -n "$BASELINE_BIN" ]] || die "--baseline-bin is required"
[[ -n "$CANDIDATE_BIN" ]] || die "--candidate-bin is required"
if [[ "$DRY_RUN" != "true" ]] && { [[ -z "$BASELINE_REVISION" || "$BASELINE_REVISION" == "unknown" || -z "$CANDIDATE_REVISION" || "$CANDIDATE_REVISION" == "unknown" ]]; }; then
  die "formal runs require non-unknown --baseline-revision and --candidate-revision"
fi
[[ "$DRY_RUN" == "true" || -x "$BASELINE_BIN" ]] || die "baseline binary is not executable: $BASELINE_BIN"
[[ "$DRY_RUN" == "true" || -x "$CANDIDATE_BIN" ]] || die "candidate binary is not executable: $CANDIDATE_BIN"
[[ -x "$ENHANCED_BENCH" ]] || die "missing load driver: $ENHANCED_BENCH"
[[ -x "$GATE" ]] || die "missing gate: $GATE"
if [[ "$DRY_RUN" != "true" ]] && ! command -v "$WARP_BIN" >/dev/null 2>&1; then
  die "warp not found on PATH; install warp or pass --warp-bin"
fi

EXTERNAL=false
if [[ -n "$ENDPOINT" ]]; then
  EXTERNAL=true
  ADDRESS="$ENDPOINT"
  if [[ -z "$DEPLOY_HOOK" && "$ALLOW_UNMANAGED_EXTERNAL" != "true" ]]; then
    die "external mode requires --deploy-hook to establish each leg's binary and fresh dataset namespace; use --allow-unmanaged-external only for non-formal legacy runs"
  fi
  [[ -n "$DEPLOY_HOOK" ]] || log "warning: unmanaged external mode does not establish binary or data isolation and is not formal ABBA evidence"
fi

if (("${#NODE_QUEUE_DEVICES[@]}")); then
  [[ "$EXTERNAL" == true && -n "$DEPLOY_HOOK" ]] || die "node queue checks require a managed endpoint with --deploy-hook"
  queue_args=(--validate-only --timeout-secs "$NODE_QUEUE_TIMEOUT_SECS")
  for entry in "${NODE_QUEUE_DEVICES[@]}"; do queue_args+=(--devices "$entry"); done
  for entry in "${NODE_SSH_TARGETS[@]}"; do queue_args+=(--target "$entry"); done
  "$PROJECT_ROOT/scripts/wait_cluster_disk_queue.sh" "${queue_args[@]}"
fi
if [[ "$REQUIRE_RENAME_RANK_METRICS" == true ]]; then
  [[ -n "$SERVICE_PROMETHEUS_QUERY_URL" ]] || die "rename rank checks require --service-prometheus-query-url"
fi
if (("${#NODE_QUEUE_DEVICES[@]}")) || [[ "$REQUIRE_RENAME_RANK_METRICS" == true ]]; then
  for spec in "${WORKLOADS[@]}"; do
    IFS='|' read -r _ mode _ <<<"$spec"
    [[ "$mode" == put ]] || die "node queue and rename rank checks require a PUT-only workload matrix"
  done
fi

if [[ -n "$CLUSTER_LOCK_FILE" || -n "$RESTORE_HOOK" ]]; then
  [[ "$EXTERNAL" == true && -n "$DEPLOY_HOOK" && -n "$CLUSTER_LOCK_FILE" && -n "$RESTORE_HOOK" ]] ||
    die "managed cluster runs require --endpoint, --deploy-hook, --cluster-lock-file and --restore-hook"
  [[ "$RESTORE_HOOK" == */* && -f "$RESTORE_HOOK" && -x "$RESTORE_HOOK" ]] ||
    die "--restore-hook must be an executable file path"
  validate_positive_int "$HOOK_TIMEOUT_SECS" "--hook-timeout-secs"
  if [[ "$DRY_RUN" != true ]]; then
    command -v flock >/dev/null && command -v timeout >/dev/null || die "managed cluster runs require flock and timeout"
    exec 9>>"$CLUSTER_LOCK_FILE"
    flock -n 9 || die "cluster lock is busy: $CLUSTER_LOCK_FILE"
    mkdir -p -- "$(dirname -- "$OUT_DIR")"
    mkdir -- "$OUT_DIR" || die "managed cluster runs require a fresh --out-dir"
  fi
fi

mkdir -p "$OUT_DIR"
SERVER_LOG_DIR="$OUT_DIR/server-logs"
DEPLOY_EVIDENCE_DIR="$OUT_DIR/deploy-evidence"
DATASET_NAMESPACE="$(basename "$OUT_DIR" | tr '[:upper:]' '[:lower:]' | tr -c 'a-z0-9-' '-' | sed -E 's/^-+//; s/-+$//' | cut -c1-24)"
[[ -n "$DATASET_NAMESPACE" ]] || DATASET_NAMESPACE="run"
RUN_DATA_ROOT="$DATA_ROOT/$DATASET_NAMESPACE"
if [[ "$EXTERNAL" != "true" && "$DRY_RUN" != "true" ]]; then
  mkdir -p "$DATA_ROOT"
  mkdir "$RUN_DATA_ROOT" || die "local run namespace already exists: $RUN_DATA_ROOT; choose a new --out-dir or --data-root instead of reusing benchmark disks"
fi
run mkdir -p "$SERVER_LOG_DIR"
run mkdir -p "$DEPLOY_EVIDENCE_DIR"

SERVER_PID=""
SERVER_LOG=""
tear_down() {
  [[ "$EXTERNAL" == "true" ]] && return 0
  [[ -n "$SERVER_PID" ]] || return 0
  run kill "$SERVER_PID" 2>/dev/null || true
  SERVER_PID=""
}
ACTIVE_PID=""
RESTORE_NEEDED=false

stop_active() {
  [[ -n "$ACTIVE_PID" ]] || return 0
  local i
  kill -TERM -- "-$ACTIVE_PID" 2>/dev/null || kill -TERM "$ACTIVE_PID" 2>/dev/null || true
  for ((i=0; i<5; i++)); do
    kill -0 -- "-$ACTIVE_PID" 2>/dev/null || break
    sleep 1
  done
  kill -KILL -- "-$ACTIVE_PID" 2>/dev/null || true
  wait "$ACTIVE_PID" 2>/dev/null || true
  ACTIVE_PID=""
}

run_managed() {
  if [[ -z "$CLUSTER_LOCK_FILE" || "$DRY_RUN" == true ]]; then
    run "$@"
    return $?
  fi
  local status=0
  # Give benchmark and hook descendants a process group we can stop before
  # restoring the cluster. Only the controller holds the lock descriptor.
  set -m
  "$@" 9>&- &
  ACTIVE_PID=$!
  set +m
  wait "$ACTIVE_PID" || status=$?
  if kill -0 -- "-$ACTIVE_PID" 2>/dev/null; then
    log "stopping remaining controller processes before restore"
    stop_active
    if ((status == 0)); then status=1; fi
  fi
  ACTIVE_PID=""
  return "$status"
}

finish() {
  local status=$?
  trap - EXIT
  trap '' INT TERM
  stop_active
  tear_down
  if [[ "$RESTORE_NEEDED" == true ]]; then
    log "restore hook: $DATASET_NAMESPACE"
    local restore_status=0
    HOTPATH_ABBA_DATASET_NAMESPACE="$DATASET_NAMESPACE" HOTPATH_ABBA_OUT_DIR="$OUT_DIR" \
        timeout --kill-after=5s "${HOOK_TIMEOUT_SECS}s" "$RESTORE_HOOK" 9>&- >"$OUT_DIR/restore.log" 2>&1 || restore_status=$?
    printf "exit_code=%s\n" "$restore_status" >"$OUT_DIR/restore.status"
    if ((restore_status != 0)); then
      log "restore hook failed; see $OUT_DIR/restore.log"
      if ((status == 0)); then status=1; fi
    fi
  fi
  exit "$status"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

dump_server_log() {
  [[ -n "$SERVER_LOG" && -f "$SERVER_LOG" ]] || return 0
  echo "----- last 80 lines of $SERVER_LOG -----" >&2
  tail -n 80 "$SERVER_LOG" >&2 || true
  echo "----------------------------------------" >&2
}

wait_health() {
  [[ "$DRY_RUN" == "true" ]] && return 0
  local i remaining curl_timeout health_url="$ADDRESS" deadline=$((SECONDS+HEALTH_TIMEOUT_SECS))
  case "$health_url" in http://*|https://*) ;; *) health_url="http://$health_url";; esac
  while ((SECONDS < deadline)); do
    i=$((HEALTH_TIMEOUT_SECS - (deadline - SECONDS)))
    if [[ "$EXTERNAL" != "true" && -n "$SERVER_PID" ]] && ! kill -0 "$SERVER_PID" 2>/dev/null; then
      echo "error: rustfs server (pid $SERVER_PID) exited before becoming healthy after ${i}s" >&2
      dump_server_log
      return 1
    fi
    remaining=$((deadline - SECONDS))
    ((remaining > 0)) || break
    curl_timeout=$((remaining < 5 ? remaining : 5))
    if curl -fsS --max-time "$curl_timeout" "${health_url%/}${HEALTH_PATH}" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "error: endpoint ${health_url%/}${HEALTH_PATH} did not become healthy within ${HEALTH_TIMEOUT_SECS}s" >&2
  dump_server_log
  return 1
}

binary_for_leg() {
  case "$1" in
    A1|A2) echo "$BASELINE_BIN" ;;
    B1|B2) echo "$CANDIDATE_BIN" ;;
    *) die "unknown ABBA leg: $1" ;;
  esac
}

phase_for_leg() {
  case "$1" in
    A1|A2) echo "baseline" ;;
    B1|B2) echo "candidate" ;;
    *) die "unknown ABBA leg: $1" ;;
  esac
}

bucket_for_leg() {
  local sync_label="$1" workload="$2" leg="$3" bucket_leg
  bucket_leg="$(printf '%s' "$leg" | tr '[:upper:]' '[:lower:]')"
  printf 'rustfs-abba-%s-%s-%s-%s' "$DATASET_NAMESPACE" "$sync_label" "$workload" "$bucket_leg"
}

bring_up() {
  local leg="$1" drive_sync="$2" workload="$3" mode="$4" size="$5" sync_label="$6" bucket="$7"
  local phase bin
  phase="$(phase_for_leg "$leg")"
  bin="$(binary_for_leg "$leg")"

  if [[ "$EXTERNAL" == "true" ]]; then
    if [[ -n "$DEPLOY_HOOK" ]]; then
      log "deploy hook: leg=$leg phase=$phase drive_sync=$drive_sync workload=$workload"
      local evidence_file="$DEPLOY_EVIDENCE_DIR/$sync_label-$workload-$leg.env"
      local binary_sha
      binary_sha="$(sha256_file "$bin")"
      [[ "$binary_sha" != "unknown" ]] || die "cannot attest external binary without a SHA-256 tool"
      local hook_cmd=(bash -c "$DEPLOY_HOOK")
      if [[ -n "$RESTORE_HOOK" && "$DRY_RUN" != true ]]; then
        RESTORE_NEEDED=true
        hook_cmd=(timeout --foreground --kill-after=5s "${HOOK_TIMEOUT_SECS}s" "${hook_cmd[@]}")
      fi
      HOTPATH_ABBA_LEG="$leg" HOTPATH_ABBA_PHASE="$phase" HOTPATH_ABBA_BINARY="$bin" HOTPATH_ABBA_BINARY_SHA256="$binary_sha" HOTPATH_ABBA_DRIVE_SYNC="$drive_sync" HOTPATH_ABBA_WORKLOAD="$workload" HOTPATH_ABBA_MODE="$mode" HOTPATH_ABBA_SIZE="$size" HOTPATH_ABBA_CELL_ID="$sync_label/$workload/$leg" HOTPATH_ABBA_DATASET_NAMESPACE="$DATASET_NAMESPACE" HOTPATH_ABBA_BUCKET="$bucket" HOTPATH_ABBA_DEPLOY_EVIDENCE_FILE="$evidence_file" \
        run_managed "${hook_cmd[@]}"
      if [[ "$DRY_RUN" != "true" ]]; then
        [[ -s "$evidence_file" ]] || die "deploy hook did not write evidence for $sync_label/$workload/$leg: $evidence_file"
        [[ "$(awk -F= '$1=="leg" {print substr($0, length($1) + 2)}' "$evidence_file")" == "$leg" ]] || die "deploy evidence leg does not match $sync_label/$workload/$leg"
        [[ "$(awk -F= '$1=="phase" {print substr($0, length($1) + 2)}' "$evidence_file")" == "$phase" ]] || die "deploy evidence phase does not match $sync_label/$workload/$leg"
        [[ "$(awk -F= '$1=="bucket" {print substr($0, length($1) + 2)}' "$evidence_file")" == "$bucket" ]] || die "deploy evidence bucket does not match $sync_label/$workload/$leg"
        [[ "$(awk -F= '$1=="binary_sha256" {print substr($0, length($1) + 2)}' "$evidence_file")" == "$binary_sha" ]] || die "deploy evidence binary SHA-256 does not match $sync_label/$workload/$leg"
        [[ "$(awk -F= '$1=="dataset_reset" {print substr($0, length($1) + 2)}' "$evidence_file")" == "true" ]] || die "deploy evidence must attest dataset_reset=true for $sync_label/$workload/$leg"
      fi
    fi
    wait_health
    return 0
  fi

  local node_dir="$RUN_DATA_ROOT/$workload-$leg-sync-$drive_sync"
  local disks=() d
  for ((d = 1; d <= DISKS; d++)); do
    disks+=("$node_dir/d$d")
  done
  run mkdir -p "${disks[@]}"
  SERVER_LOG="$SERVER_LOG_DIR/$workload-$leg-sync-$drive_sync.log"

  if [[ "$DRY_RUN" == "true" ]]; then
    { printf 'DRY-RUN: RUSTFS_DRIVE_SYNC_ENABLE=%s %q server' "$drive_sync" "$bin"
      printf ' %q' "${disks[@]}"; printf '\n'; } >&2
    SERVER_PID="dry-run"
    return 0
  fi

  cat >"$SERVER_LOG_DIR/$workload-$leg-sync-$drive_sync.env" <<EOF
leg=$leg
phase=$phase
drive_sync=$drive_sync
binary=$bin
address=$ADDRESS
disks=${disks[*]}
health_url=http://${ADDRESS}${HEALTH_PATH}
health_timeout_secs=$HEALTH_TIMEOUT_SECS
uname=$(uname -a 2>/dev/null || echo unknown)
warp_version=$("$WARP_BIN" --version 2>/dev/null | head -n1 || echo unknown)
EOF
  RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true \
  RUSTFS_ADDRESS="$ADDRESS" \
  RUSTFS_ACCESS_KEY="$ACCESS_KEY" \
  RUSTFS_SECRET_KEY="$SECRET_KEY" \
  RUSTFS_REGION="$REGION" \
  RUSTFS_CONSOLE_ENABLE=false \
  RUSTFS_DRIVE_SYNC_ENABLE="$drive_sync" \
    "$bin" server "${disks[@]}" >"$SERVER_LOG" 2>&1 &
  SERVER_PID=$!
  wait_health
}

measure() {
  local leg="$1" workload="$2" mode="$3" size="$4" sync_label="$5" bucket="$6" baseline_csv="${7:-}"
  local node_target
  local cell="$OUT_DIR/$workload/$sync_label/$leg"
  local args=(
    --tool warp --warp-bin "$WARP_BIN" --warp-mode "$mode"
    --endpoint "$ADDRESS" --access-key "$ACCESS_KEY" --secret-key "$SECRET_KEY"
    --region "$REGION" --bucket "$bucket" --sizes "$size" --concurrency "$CONCURRENCY"
    --duration "$DURATION" --rounds "$ROUNDS" --cooldown-secs "$COOLDOWN_SECS"
    --out-dir "$cell"
  )
  if [[ "$AFTER_PROBE" == "true" && "$mode" == "put" ]]; then
    args+=(--after-probe)
  fi
  if ((${#NODE_DOCKER_CONTAINERS[@]} > 0)); then
    for node_target in "${NODE_DOCKER_CONTAINERS[@]}"; do
      args+=(--node-docker-container "$node_target")
    done
  fi
  if ((${#NODE_SSH_TARGETS[@]} > 0)); then
    for node_target in "${NODE_SSH_TARGETS[@]}"; do
      args+=(--node-ssh-target "$node_target")
    done
  fi
  [[ -n "$NODE_SSH_IDENTITY_FILE" ]] && args+=(--node-ssh-identity-file "$NODE_SSH_IDENTITY_FILE")
  if [[ "$REQUIRE_NODE_TELEMETRY" == "true" ]]; then
    args+=(--require-node-telemetry)
  fi
  args+=(--node-ssh-timeout-secs "$NODE_SSH_TIMEOUT_SECS")
  if (("${#NODE_QUEUE_DEVICES[@]}")); then
    args+=(--node-queue-timeout-secs "$NODE_QUEUE_TIMEOUT_SECS")
    for node_target in "${NODE_QUEUE_DEVICES[@]}"; do args+=(--node-queue-devices "$node_target"); done
  fi
  [[ "$REQUIRE_RENAME_RANK_METRICS" != true ]] || args+=(--require-rename-rank-metrics)
  if [[ -n "$SERVICE_PROMETHEUS_QUERY_URL" ]]; then
    args+=(--service-prometheus-query-url "$SERVICE_PROMETHEUS_QUERY_URL" --service-metrics-dir "$cell/service_metrics")
    [[ -n "$SERVICE_PROMETHEUS_QUERY" ]] && args+=(--service-prometheus-query "$SERVICE_PROMETHEUS_QUERY")
    [[ -n "$SERVICE_METRICS_SERVICE_NAME" ]] && args+=(--service-metrics-service-name "$SERVICE_METRICS_SERVICE_NAME")
  fi
  if [[ "$mode" != "put" ]]; then
    # Warp defaults to 2,500 setup objects per round. At 10 MiB that writes
    # 25 GiB before every 12-second measurement, so the matrix cannot finish
    # inside the workflow budget. Eight objects per worker keeps preparation
    # bounded while retaining a multi-object working set for relative A/B.
    args+=(--extra-args "--objects $((CONCURRENCY * DATASET_OBJECTS_PER_WORKER)) --noclear")
  fi
  [[ -n "$baseline_csv" ]] && args+=(--baseline-csv "$baseline_csv")
  run_managed "$ENHANCED_BENCH" "${args[@]}" >&2 || return $?
  MEASURE_CELL="$cell"
}

write_schedule_header() {
  echo "sync_label,drive_sync,workload,mode,size,leg,phase,binary,out_dir,bucket,dataset_setup" >"$OUT_DIR/abba_schedule.csv"
}

append_schedule() {
  local sync_label="$1" drive_sync="$2" workload="$3" mode="$4" size="$5" leg="$6" bucket="$7"
  local phase bin
  phase="$(phase_for_leg "$leg")"
  bin="$(binary_for_leg "$leg")"
  local dataset_setup="none"
  [[ "$mode" == "put" ]] || dataset_setup="warp-native-bounded"
  echo "$sync_label,$drive_sync,$workload,$mode,$size,$leg,$phase,$bin,$OUT_DIR/$workload/$sync_label/$leg,$bucket,$dataset_setup" >>"$OUT_DIR/abba_schedule.csv"
}

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print $1}'
  else
    echo unknown
  fi
}

isolation_mode() {
  if [[ "$EXTERNAL" != "true" ]]; then
    echo local-per-cell-disks
  elif [[ -n "$DEPLOY_HOOK" ]]; then
    echo deploy-hook-attested
  else
    echo unmanaged
  fi
}

evidence_mode() {
  if [[ "$DRY_RUN" == "true" ]]; then
    echo dry-run
  elif [[ "$EXTERNAL" != "true" ]]; then
    echo local-formal
  elif [[ -n "$DEPLOY_HOOK" ]]; then
    echo external-deploy-hook-attested
  else
    echo external-unmanaged-nonformal
  fi
}

formal_evidence() {
  case "$(evidence_mode)" in
    local-formal|external-deploy-hook-attested) echo true ;;
    *) echo false ;;
  esac
}

performance_conclusion() {
  case "$(evidence_mode)" in
    dry-run) echo not_measured_dry_run ;;
    external-unmanaged-nonformal) echo not_formal_unmanaged_external ;;
    *) echo not_claimed_gate_and_artifacts_required ;;
  esac
}

write_manifest() {
  local baseline_sha candidate_sha workloads matrix
  baseline_sha="$(sha256_file "$BASELINE_BIN" 2>/dev/null || echo unknown)"
  candidate_sha="$(sha256_file "$CANDIDATE_BIN" 2>/dev/null || echo unknown)"
  workloads="$(IFS=';'; echo "${WORKLOADS[*]}")"
  matrix="$(IFS=';'; echo "${DRIVE_SYNC_MATRIX[*]}")"
  cat >"$OUT_DIR/manifest.env" <<EOF
generated_at_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || echo unknown)
runner=$(uname -srm 2>/dev/null || echo unknown)
schedule=ABBA
rounds=$ROUNDS
duration=$DURATION
cooldown_secs=$COOLDOWN_SECS
concurrency=$CONCURRENCY
baseline_bin=$BASELINE_BIN
candidate_bin=$CANDIDATE_BIN
baseline_revision=$BASELINE_REVISION
candidate_revision=$CANDIDATE_REVISION
baseline_binary_sha256=$baseline_sha
candidate_binary_sha256=$candidate_sha
workloads=$workloads
drive_sync_matrix=$matrix
external=$EXTERNAL
external_isolation=$(isolation_mode)
evidence_mode=$(evidence_mode)
formal_evidence=$(formal_evidence)
performance_conclusion=$(performance_conclusion)
cluster_lock_enabled=$([[ -n "$CLUSTER_LOCK_FILE" ]] && echo true || echo false)
restore_hook_enabled=$([[ -n "$RESTORE_HOOK" ]] && echo true || echo false)
hook_timeout_secs=$HOOK_TIMEOUT_SECS
node_queue_device_mappings=${#NODE_QUEUE_DEVICES[@]}
node_queue_timeout_secs=$NODE_QUEUE_TIMEOUT_SECS
require_rename_rank_metrics=$REQUIRE_RENAME_RANK_METRICS
after_probe=$AFTER_PROBE
node_docker_container_count=${#NODE_DOCKER_CONTAINERS[@]}
node_ssh_target_count=${#NODE_SSH_TARGETS[@]}
node_ssh_identity_file=${NODE_SSH_IDENTITY_FILE:-N/A}
node_ssh_timeout_secs=$NODE_SSH_TIMEOUT_SECS
require_node_telemetry=$REQUIRE_NODE_TELEMETRY
service_prometheus_query_url=${SERVICE_PROMETHEUS_QUERY_URL:-N/A}
service_prometheus_query=${SERVICE_PROMETHEUS_QUERY:-default}
service_metrics_service_name=${SERVICE_METRICS_SERVICE_NAME:-N/A}
dataset_namespace=$DATASET_NAMESPACE
local_run_data_root=$RUN_DATA_ROOT
bucket_isolation=per-leg
bucket_prefix=rustfs-abba-$DATASET_NAMESPACE
dataset_setup=get-and-mixed-via-bounded-warp-native
dataset_objects=$((CONCURRENCY * DATASET_OBJECTS_PER_WORKER))
endpoint=$ADDRESS
warp_version=$("$WARP_BIN" --version 2>/dev/null | head -n1 || echo unknown)
EOF
}

declare -a CANDIDATE_COMPARE_CSVS=()
declare -a DRIFT_COMPARE_CSVS=()
declare -a CANDIDATE_COMPARE_LABELS=()
declare -a DRIFT_COMPARE_LABELS=()

write_manifest
write_schedule_header

for ds_spec in "${DRIVE_SYNC_MATRIX[@]}"; do
  IFS='|' read -r sync_label drive_sync <<<"$ds_spec"

  for wl_spec in "${WORKLOADS[@]}"; do
    IFS='|' read -r workload mode size <<<"$wl_spec"
    for leg in A1 B1 B2 A2; do
      log "=== $sync_label $workload leg $leg ($(phase_for_leg "$leg")) ==="
      bucket="$(bucket_for_leg "$sync_label" "$workload" "$leg")"
      bring_up "$leg" "$drive_sync" "$workload" "$mode" "$size" "$sync_label" "$bucket"
      append_schedule "$sync_label" "$drive_sync" "$workload" "$mode" "$size" "$leg" "$bucket"

      baseline_csv=""
      if [[ "$leg" != "A1" ]]; then
        baseline_csv="$OUT_DIR/$workload/$sync_label/A1/median_summary.csv"
      fi

      measure "$leg" "$workload" "$mode" "$size" "$sync_label" "$bucket" "$baseline_csv" || exit $?
      cell="$MEASURE_CELL"
      case "$leg" in
        B1|B2)
          CANDIDATE_COMPARE_CSVS+=("$cell/baseline_compare.csv")
          CANDIDATE_COMPARE_LABELS+=("$sync_label/$workload/$leg-vs-A1")
          ;;
        A2)
          DRIFT_COMPARE_CSVS+=("$cell/baseline_compare.csv")
          DRIFT_COMPARE_LABELS+=("$sync_label/$workload/A2-vs-A1")
          ;;
      esac
      tear_down
    done
  done
done

gate_args=(--fail-pct "$FAIL_PCT" --warn-pct "$WARN_PCT" --require-tail-error --markdown "$OUT_DIR/candidate_gate.md")
for i in "${!CANDIDATE_COMPARE_CSVS[@]}"; do
  gate_args+=(--labeled-compare-csv "${CANDIDATE_COMPARE_LABELS[$i]}" "${CANDIDATE_COMPARE_CSVS[$i]}")
done
[[ "$ALLOW_REGRESSION" == "true" ]] && gate_args+=(--allow-regression --exemption-reason "$EXEMPTION_REASON")

drift_gate_args=(--baseline-drift --fail-pct "$FAIL_PCT" --warn-pct "$WARN_PCT" --require-tail-error --markdown "$OUT_DIR/baseline_drift_gate.md")
for i in "${!DRIFT_COMPARE_CSVS[@]}"; do
  drift_gate_args+=(--labeled-compare-csv "${DRIFT_COMPARE_LABELS[$i]}" "${DRIFT_COMPARE_CSVS[$i]}")
done

if [[ "$DRY_RUN" == "true" ]]; then
  log "dry-run complete; candidate compare CSVs=${#CANDIDATE_COMPARE_CSVS[@]} baseline drift CSVs=${#DRIFT_COMPARE_CSVS[@]}"
  { printf 'DRY-RUN:'; printf ' %q' "$GATE" "${gate_args[@]}"; printf '\n'; } >&2
  { printf 'DRY-RUN:'; printf ' %q' "$GATE" "${drift_gate_args[@]}"; printf '\n'; } >&2
  exit 0
fi

log "applying candidate relative-budget gate"
set +e
"$GATE" "${gate_args[@]}"
candidate_status=$?
set -e

log "applying A2-vs-A1 baseline drift gate"
set +e
"$GATE" "${drift_gate_args[@]}"
drift_status=$?
set -e

cat >"$OUT_DIR/summary.md" <<EOF
# Hotpath Warp ABBA Summary

- schedule: A1 baseline -> B1 candidate -> B2 candidate -> A2 baseline
- runner: $(uname -srm 2>/dev/null || echo unknown)
- warp: $("$WARP_BIN" --version 2>/dev/null | head -n1 || echo unknown)
- matrix: duration=$DURATION rounds=$ROUNDS cooldown=$COOLDOWN_SECS disks=$DISKS concurrency=$CONCURRENCY
- endpoint: $ADDRESS
- baseline binary: $BASELINE_BIN
- candidate binary: $CANDIDATE_BIN
- candidate gate: $OUT_DIR/candidate_gate.md (exit $candidate_status)
- baseline drift gate: $OUT_DIR/baseline_drift_gate.md (exit $drift_status)

Interpretation:

- Attribute candidate changes only after the affected workload's A2-vs-A1 baseline drift gate passes.
- Baseline drift is measured in both directions. Rerun an unstable workload with longer duration, more rounds, or a quieter runner before assigning causality.
EOF

log "summary written to $OUT_DIR/summary.md"
if [[ "$candidate_status" -ne 0 || "$drift_status" -ne 0 ]]; then
  exit 1
fi
