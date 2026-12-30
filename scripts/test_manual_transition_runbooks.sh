#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
MIXED_MATRIX="${PROJECT_ROOT}/scripts/manual_transition_mixed_rollout_matrix.sh"
SOAK_MATRIX="${PROJECT_ROOT}/scripts/manual_transition_soak_matrix.sh"
MIXED_RUNBOOK="${PROJECT_ROOT}/scripts/manual_transition_mixed_rollout_runbook.sh"
STRESS_RUNBOOK="${PROJECT_ROOT}/scripts/manual_transition_nightly_stress_runbook.sh"
FAILURE_SAMPLES="${PROJECT_ROOT}/scripts/manual_transition_failure_samples.sh"
MIXED_DOCKER_HARNESS="${PROJECT_ROOT}/scripts/manual_transition_mixed_version_docker_harness.sh"
TMP_DIR="$(mktemp -d)"

cleanup() {
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

for script in "$MIXED_MATRIX" "$SOAK_MATRIX" "$MIXED_RUNBOOK" "$STRESS_RUNBOOK" "$FAILURE_SAMPLES" "$MIXED_DOCKER_HARNESS" "$SCRIPT_DIR/manual_transition_admin.sh"; do
  bash -n "$script"
done

if "$MIXED_MATRIX" \
  --endpoint http://127.0.0.1:9001 \
  --phase-matrix bad:60:60:1 \
  --out-dir "$TMP_DIR/bad-mixed" \
  --dry-run >"$TMP_DIR/bad-mixed.out" 2>"$TMP_DIR/bad-mixed.err"; then
  echo "expected mixed rollout ratios that do not sum to 100 to fail" >&2
  exit 1
fi
rg -q "phase ratios must sum to 100" "$TMP_DIR/bad-mixed.err"

if "$SOAK_MATRIX" \
  --endpoint http://127.0.0.1:9001 \
  --window-spec quick:1:1:1:bad \
  --soak-ratios bad:90:90 \
  --out-dir "$TMP_DIR/bad-soak" \
  --dry-run >"$TMP_DIR/bad-soak.out" 2>"$TMP_DIR/bad-soak.err"; then
  echo "expected soak read/write percentages that do not sum to 100 to fail" >&2
  exit 1
fi
rg -q "read/write percentages must sum to 100" "$TMP_DIR/bad-soak.err"

"$MIXED_MATRIX" \
  --endpoint http://127.0.0.1:9001 \
  --phase-matrix request-only:100:0:1,canary:90:10:1 \
  --concurrencies 2 \
  --object-counts 3k \
  --out-dir "$TMP_DIR/mixed" \
  --dry-run >"$TMP_DIR/mixed.out"

rg -qx "phase,old_pct,new_pct,duration_min,concurrency,object_count,read_ratio,gate,admin_check" "$TMP_DIR/mixed/mixed_rollout_matrix.csv"
rg -q "# check-request-only" "$TMP_DIR/mixed/run_phase_commands.sh"
rg -q "/rustfs/admin/v5/transitionJobs/<JOB_ID_request-only_c2_q3k>\\?view=DETAIL" "$TMP_DIR/mixed/run_phase_commands.sh"
rg -q "/rustfs/admin/media/v5/realtime\\?types=1&n=1" "$TMP_DIR/mixed/run_phase_commands.sh"
rg -q "manual_transition_journal_audit.sh --endpoint http://127.0.0.1:9001 --job-id \"<JOB_ID_request-only_c2_q3k>\" --sys-bucket .rustfs.sys" "$TMP_DIR/mixed/run_phase_commands.sh"

"$SOAK_MATRIX" \
  --endpoint http://127.0.0.1:9001 \
  --window-spec quick:1:1:1:balanced \
  --soak-ratios balanced:70:30 \
  --workload-sizes 4KiB \
  --out-dir "$TMP_DIR/soak" \
  --dry-run >"$TMP_DIR/soak.out"

rg -qx "window,window_duration_min,concurrency,ops_per_min,mix_name,read_pct,write_pct,size,expected_ops,expected_run_id,run_check" "$TMP_DIR/soak/nightly_soak_matrix.csv"
rg -qx "quick,1,1,1,balanced,70,30,4KiB,1,1,within-budget" "$TMP_DIR/soak/nightly_soak_matrix.csv"

"$MIXED_RUNBOOK" \
  --endpoint http://127.0.0.1:9001 \
  --access-key hotadmin \
  --secret-key hotsecret \
  --phase-matrix request-only:100:0:1 \
  --concurrencies 2 \
  --object-counts 3k \
  --tier COLDTIER \
  --out-dir "$TMP_DIR/mixed-runbook" \
  --dry-run >"$TMP_DIR/mixed-runbook.out"

test -x "$TMP_DIR/mixed-runbook/run_mixed_rollout_plan.sh"
rg -q "Manual transition mixed-version rollout runbook" "$TMP_DIR/mixed-runbook/manual_transition_mixed_rollout_runbook.md"
rg -q "manual_transition_failure_samples.sh" "$TMP_DIR/mixed-runbook/manual_transition_mixed_rollout_runbook.md"
rg -q "non-empty lifecycle-matching objects" "$TMP_DIR/mixed-runbook/manual_transition_mixed_rollout_runbook.md"
rg -q "in-flight rollback validation" "$TMP_DIR/mixed-runbook/manual_transition_mixed_rollout_runbook.md"
rg -q "MIXED_MATRIX_CSV='$TMP_DIR/mixed-runbook/mixed_rollout_matrix.csv'" "$TMP_DIR/mixed-runbook/run_mixed_rollout_plan.sh"
rg -q "ACCESS_KEY='hotadmin'" "$TMP_DIR/mixed-runbook/run_mixed_rollout_plan.sh"
rg -q "SECRET_KEY='hotsecret'" "$TMP_DIR/mixed-runbook/run_mixed_rollout_plan.sh"
rg -q "curl_admin" "$TMP_DIR/mixed-runbook/run_mixed_rollout_plan.sh"
rg -q "POLL_SECONDS" "$TMP_DIR/mixed-runbook/run_mixed_rollout_plan.sh"
rg -q "S3_ENDPOINT=" "$TMP_DIR/mixed-runbook/run_mixed_rollout_plan.sh"
rg -q "IN_FLIGHT_ROLLBACK_HOOK" "$TMP_DIR/mixed-runbook/run_mixed_rollout_plan.sh"
rg -q "seed_phase_workload" "$TMP_DIR/mixed-runbook/run_mixed_rollout_plan.sh"
rg -q "head_phase_probe" "$TMP_DIR/mixed-runbook/run_mixed_rollout_plan.sh"
rg -q "put-lifecycle" "$TMP_DIR/mixed-runbook/run_mixed_rollout_plan.sh"
rg -q "put-object" "$TMP_DIR/mixed-runbook/run_mixed_rollout_plan.sh"
rg -q "head-object" "$TMP_DIR/mixed-runbook/run_mixed_rollout_plan.sh"

if bash "$MIXED_RUNBOOK" --endpoint http://127.0.0.1:9001 --access-key hotadmin --dry-run >"$TMP_DIR/manual_transition_mixed_runbook.err" 2>&1; then
  echo "mixed rollout runbook should fail when SigV4 credentials are incomplete" >&2
  exit 1
fi
if ! rg -q "ERROR: --access-key and --secret-key must be provided together" "$TMP_DIR/manual_transition_mixed_runbook.err"; then
  echo "mixed rollout runbook missing incomplete SigV4 credential guard output" >&2
  exit 1
fi

if bash "$MIXED_RUNBOOK" --endpoint http://127.0.0.1:9001 --admin-token token --access-key hotadmin --secret-key hotsecret --dry-run >"$TMP_DIR/manual_transition_mixed_runbook.err" 2>&1; then
  echo "mixed rollout runbook should reject mixed bearer and SigV4 credentials" >&2
  exit 1
fi
if ! rg -q "ERROR: --admin-token cannot be combined with --access-key/--secret-key" "$TMP_DIR/manual_transition_mixed_runbook.err"; then
  echo "mixed rollout runbook missing mixed credential guard output" >&2
  exit 1
fi

"$STRESS_RUNBOOK" \
  --endpoint http://127.0.0.1:9001 \
  --access-key hotadmin \
  --secret-key hotsecret \
  --window-spec quick:1:1:1:balanced \
  --soak-ratios balanced:70:30 \
  --workload-sizes 4KiB \
  --out-dir "$TMP_DIR/stress-runbook" \
  --dry-run >"$TMP_DIR/stress-runbook.out"

"$STRESS_RUNBOOK" \
  --endpoint http://127.0.0.1:9001 \
  --access-key hotadmin \
  --secret-key hotsecret \
  --window-spec quick:1:1:1:balanced,quick:1:2:2:balanced \
  --soak-ratios balanced:70:30 \
  --workload-sizes 4KiB \
  --out-dir "$TMP_DIR/stress-runbook-multi" \
  --dry-run >"$TMP_DIR/stress-runbook-multi.out"

test -x "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "failure-snapshots" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "run-results" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "UNKNOWN_FAILURE_RATIO_THRESHOLD" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "QUEUE_MISMATCH_RATIO_THRESHOLD" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "UNKNOWN_FAILURE_COUNT_THRESHOLD" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "ACCESS_KEY='hotadmin'" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "SECRET_KEY='hotsecret'" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "AWS_SIGV4_SCOPE='aws:amz:us-east-1:s3'" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "curl_admin" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "failures=\\$\\(\\(failures \\+ 1\\)\\)" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
if rg -q "headers\\[@\\]" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"; then
  echo "nightly stress runner must not expand an unset headers array" >&2
  exit 1
fi
if rg -q "run_entry .*\\|\\| true" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"; then
  echo "nightly stress runner must not hide failed rows" >&2
  exit 1
fi
rg -q "snapshot_failure" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "manual_transition_failure_samples.sh" "$TMP_DIR/stress-runbook/manual_transition_nightly_stress_runbook.md"
rg -q "already-in-flight transitions" "$TMP_DIR/stress-runbook/manual_transition_nightly_stress_runbook.md"
rg -q "is_terminal_status" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "status_json" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "@tsv" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "report_already_in_flight" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "already_in_flight=" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q 'failure_reason // "__none__"' "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q 'failure_reason" != "__none__"' "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
if rg -F -q 'failure_reason // ""' "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"; then
  echo "nightly stress runner must not emit an empty TSV failure_reason field" >&2
  exit 1
fi
rg -q "job_id, status, bucket, prefix, tier" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
if rg -F -q 'join(\"' "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"; then
  echo "nightly stress runner must not emit escaped jq quotes" >&2
  exit 1
fi
rg -q "unknown_failure_ratio" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "queue_mismatch_ratio" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "report_unknown_failure" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"
rg -q "Manual transition nightly/stress stress-runbook" "$TMP_DIR/stress-runbook/manual_transition_nightly_stress_runbook.md"
rg -q "SOAK_MATRIX_CSV='$TMP_DIR/stress-runbook/nightly_soak_matrix.csv'" "$TMP_DIR/stress-runbook/run_nightly_stress_plan.sh"

if bash "$STRESS_RUNBOOK" --endpoint http://127.0.0.1:9001 --access-key hotadmin --dry-run >"$TMP_DIR/manual_transition_stress_runbook.err" 2>&1; then
  echo "nightly stress runbook should fail when SigV4 credentials are incomplete" >&2
  exit 1
fi
if ! rg -q "ERROR: --access-key and --secret-key must be provided together" "$TMP_DIR/manual_transition_stress_runbook.err"; then
  echo "nightly stress runbook missing incomplete SigV4 credential guard output" >&2
  exit 1
fi

if bash "$STRESS_RUNBOOK" --endpoint http://127.0.0.1:9001 --admin-token token --access-key hotadmin --secret-key hotsecret --dry-run >"$TMP_DIR/manual_transition_stress_runbook.err" 2>&1; then
  echo "nightly stress runbook should reject mixed bearer and SigV4 credentials" >&2
  exit 1
fi
if ! rg -q "ERROR: --admin-token cannot be combined with --access-key/--secret-key" "$TMP_DIR/manual_transition_stress_runbook.err"; then
  echo "nightly stress runbook missing mixed credential guard output" >&2
  exit 1
fi

bash scripts/monitor_manual_transition_ci.sh --help >"$TMP_DIR/monitor.help"
rg -q "Usage:" "$TMP_DIR/monitor.help"
mkdir -p "$TMP_DIR/no-monitor-tools"
if PATH="$TMP_DIR/no-monitor-tools" "$BASH" scripts/monitor_manual_transition_ci.sh --issues >"$TMP_DIR/monitor.err" 2>&1; then
  echo "monitor script should fail when --issues has no value" >&2
  exit 1
fi
if ! rg -qx "ERROR: missing value for --issues" "$TMP_DIR/monitor.err"; then
  echo "monitor script missing missing-value guard for --issues" >&2
  cat "$TMP_DIR/monitor.err" >&2
  exit 1
fi

for runs in 0 00 -1 abc; do
  if PATH="$TMP_DIR/no-monitor-tools" "$BASH" scripts/monitor_manual_transition_ci.sh --runs "$runs" >"$TMP_DIR/monitor.err" 2>&1; then
    echo "monitor script should fail on invalid --runs: $runs" >&2
    exit 1
  fi
  if [[ "$(cat "$TMP_DIR/monitor.err")" != "ERROR: --runs must be a positive integer" ]]; then
    echo "monitor script missing invalid --runs guard output for: $runs" >&2
    cat "$TMP_DIR/monitor.err" >&2
    exit 1
  fi
done

for runs in 1 8 100; do
  if PATH="$TMP_DIR/no-monitor-tools" "$BASH" scripts/monitor_manual_transition_ci.sh --runs "$runs" >"$TMP_DIR/monitor.err" 2>&1; then
    echo "monitor script should still require its tools for valid --runs: $runs" >&2
    exit 1
  fi
  if [[ "$(cat "$TMP_DIR/monitor.err")" != "ERROR: required command not found: gh" ]]; then
    echo "monitor script missing dependency guard for valid --runs: $runs" >&2
    cat "$TMP_DIR/monitor.err" >&2
    exit 1
  fi
done

bash "$FAILURE_SAMPLES" --help >"$TMP_DIR/manual_transition_failure_samples.help"
rg -q "Usage:" "$TMP_DIR/manual_transition_failure_samples.help"
bash "$MIXED_DOCKER_HARNESS" --help >"$TMP_DIR/manual_transition_mixed_version_docker_harness.help"
rg -q "mixed_version_docker_harness" "$TMP_DIR/manual_transition_mixed_version_docker_harness.help"
rg -q -- "--old-image" "$TMP_DIR/manual_transition_mixed_version_docker_harness.help"
rg -q -- "--new-image" "$TMP_DIR/manual_transition_mixed_version_docker_harness.help"
rg -q -- "--rollback-phase" "$TMP_DIR/manual_transition_mixed_version_docker_harness.help"
rg -q -- "--old-node-phase" "$TMP_DIR/manual_transition_mixed_version_docker_harness.help"
rg -q -- "--no-rollback" "$TMP_DIR/manual_transition_mixed_version_docker_harness.help"
rg -q "strict_mixed_rollout_pass" "$TMP_DIR/manual_transition_mixed_version_docker_harness.help"
rg -q "baseline_tiered_storage_pass" "$TMP_DIR/manual_transition_mixed_version_docker_harness.help"
rg -q "blocked_manual_api_not_implemented" "$TMP_DIR/manual_transition_mixed_version_docker_harness.help"
rg -q "blocked_cluster_readiness_failed" "$TMP_DIR/manual_transition_mixed_version_docker_harness.help"
rg -q "blocked_manual_job_preempted_by_lifecycle_queue" "$TMP_DIR/manual_transition_mixed_version_docker_harness.help"
rg -q "OLD_NODE_PHASE" "$TMP_DIR/manual_transition_mixed_version_docker_harness.help"
rg -q "FORCE_IMMEDIATE_TRANSITION_ENQUEUE_TIMEOUT" "$TMP_DIR/manual_transition_mixed_version_docker_harness.help"

# Check the actual HTTP clients against loopback listeners without Docker or a real mc profile.
"${RUSTFS_PYTHON_BIN:-python3}" - "$MIXED_DOCKER_HARNESS" "$PROJECT_ROOT/scripts/test/decommission_validation.sh" "$TMP_DIR" <<'PY'
import base64
import hashlib
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import subprocess
import sys
import threading
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4

harness, validation, tmp = sys.argv[1:]
work = Path(tmp)
calls = []
bodies = []


class Endpoint(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        signed = "/us-east-1/s3/aws4_request" in self.headers.get("Authorization", "")
        calls.append((self.server.server_port, self.command, self.path, signed))
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.command == "PUT":
            if self.path.endswith("?lifecycle"):
                assert self.headers.get("x-amz-checksum-sha256") == base64.b64encode(hashlib.sha256(body).digest()).decode()
            bodies.append(body)
        else:
            bodies.append(json.loads(body) if body else None)
        response = self.server.responses.pop(0)
        code, payload = response if isinstance(response, tuple) else (response, {})
        self.send_response(code)
        if code == 307:
            self.send_header("Location", f"http://127.0.0.1:{data.server_port}/unexpected")
        payload = json.dumps(payload).encode()
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(payload)

    do_HEAD = do_PUT = do_POST = do_GET


with ThreadingHTTPServer(("127.0.0.1", 0), Endpoint) as data, ThreadingHTTPServer(("127.0.0.1", 0), Endpoint) as admin:
    for server in (data, admin):
        threading.Thread(target=server.serve_forever, daemon=True).start()
    data.responses, admin.responses = [200], [503, 200]
    env = dict(os.environ, OUT_DIR=tmp, OLD_ADMIN_MODE="dedicated", WAIT_TIMEOUT_SECS="8", NO_PROXY="*", no_proxy="*",
               BASE_PORT=str(data.server_port - 2), ADMIN_BASE_PORT=str(admin.server_port - 2))
    subprocess.run(["bash", "-ec", 'source "$1"; wait_old_node_ready 2 rollback', "_", harness],
                   env=env, check=True, timeout=12)
    assert calls == [(port, "GET", "/health/ready", False) for port in (data.server_port, admin.server_port, admin.server_port)]

    alias = work / "mc"
    alias.write_text('#!/bin/sh\nprintf "%s\\n" "$FIXTURE_ALIAS"\n')
    alias.chmod(0o700)
    env.update(PATH=tmp + os.pathsep + env["PATH"], DECOM_ADMIN_API="rustfs",
               DECOM_ADMIN_ENDPOINT=f"http://127.0.0.1:{admin.server_port}",
               FIXTURE_ALIAS=json.dumps(dict(alias="test", accessKey="fixture", secretKey=tmp), separators=(",", ":")))
    pool = "http://node{1...4}:9000/data/pool+name %20/雪"
    pool_name = "pools/" + "a" * 64
    decom_name = "decommissions/" + "b" * 64
    snapshot, etag = '"' + "c" * 64 + '"', '"' + "d" * 64 + '"'
    record = dict(name=decom_name, pools=[pool_name], etag=etag, progress=dict(state="RUNNING"))
    row = dict(name=pool_name, endpointSetHash="sha256:" + hashlib.sha256(pool.encode()).hexdigest())
    page = dict(snapshotEtag=snapshot, decommissionStatus=dict(state="AVAILABLE"), pools=[row])
    active = dict(page, pools=[dict(row, decommission=record)])
    inventory = "/rustfs/admin/v5/pools?view=OPERATIONS&pageSize=500"
    first_call = (admin.server_port, "GET", inventory, True)

    def invoke(action, responses, expected=0, **override):
        calls.clear()
        bodies.clear()
        admin.responses = list(responses)
        result = subprocess.run(["bash", validation, action, "test", pool], env=dict(env, **override),
                                capture_output=True, timeout=8)
        assert result.returncode == expected, (action, result.returncode, result.stderr, calls)
        assert all(port == admin.server_port and signed for port, _, _, signed in calls), calls
        return result

    invoke("status", [], 1, DECOM_ADMIN_ENDPOINT="", DECOM_ADMIN_API="")
    assert not calls
    result = invoke("status", [(200, page)])
    assert calls == [first_call] and json.loads(result.stdout)["name"] == pool_name
    first = dict(page, pools=[], nextPageToken="+test/a=")
    invoke("start", [(200, first), (200, page), (200, record)])
    assert calls[:2] == [first_call, (admin.server_port, "GET", inventory + "&pageToken=%2Btest%2Fa%3D", True)]
    assert len(calls) == 3 and calls[-1][1] == "POST"
    admission = urlsplit(calls[-1][2])
    assert admission.path == "/rustfs/admin/v5/decommissions"
    assert UUID(parse_qs(admission.query)["requestId"][0]).version == 4
    assert bodies[-1] == dict(pools=[pool_name], etag=snapshot)
    invoke("cancel", [(200, active), (200, dict(record, progress=dict(state="CANCELLED")))])
    assert calls == [first_call, (admin.server_port, "POST", f"/rustfs/admin/v5/{decom_name}:cancel", True)]
    assert bodies[-1] == dict(requestId=bodies[-1]["requestId"], etag=etag)
    assert UUID(bodies[-1]["requestId"]).version == 4
    for state in ("COMPLETE", "CANCELLED", "FAILED"):
        result = dict(page, pools=[dict(row, decommission=dict(record, progress=dict(state=state)))])
        invoke("wait", [(200, result)], 0 if state == "COMPLETE" else 1)
        assert calls == [first_call]
    for code in (307, 403, 409, 503):
        invoke("start", [(200, page), code, 200], 22)
        assert len(calls) == 2 and calls[0] == first_call and calls[-1][1] == "POST"
    invoke("wait", [503, 200], 22)
    assert calls == [first_call]
    for invalid in (dict(page, pools=[]), dict(page, pools=[row, row]), dict(page, decommissionStatus=dict(state="UNAVAILABLE"))):
        invoke("start", [(200, invalid)], 1)
        assert calls == [first_call]
    invoke("start", [(200, first), (200, dict(page, snapshotEtag=etag))], 1)
    assert len(calls) == 2 and all(verb == "GET" for _, verb, _, _ in calls)
    invoke("cancel", [(200, page)], 1)
    assert calls == [first_call]

    # Execute the generated runner, including request identity, read-after-write
    # and rejection of a second submission from the same evidence directory.
    runner = work / "stress-runbook/run_nightly_stress_plan.sh"
    runner.write_text(runner.read_text().replace("http://127.0.0.1:9001", env["DECOM_ADMIN_ENDPOINT"]))
    job = str(uuid4())
    admin.responses = [(200, dict(name="transitionJobs/" + job)), (200, dict(job_id=job, status="completed"))]
    calls.clear()
    bodies.clear()
    result = subprocess.run(["bash", str(runner)], env=env, capture_output=True, timeout=10)
    assert result.returncode == 0, (result.stderr, calls)
    assert len(calls) == 2 and calls[0][:2] == (admin.server_port, "POST") and calls[0][3]
    create = urlsplit(calls[0][2])
    assert create.path == "/rustfs/admin/v5/transitionJobs" and UUID(parse_qs(create.query)["requestId"][0]).version == 4
    assert bodies[0] == dict(bucket="manual-transition", prefix="journal-nightly-stress/quick/4KiB/70r30w",
                             maxObjects=100000, maxDurationSeconds=60, mode="ASYNC", dryRun=False)
    assert calls[1] == (admin.server_port, "GET", f"/rustfs/admin/v5/transitionJobs/{job}?view=DETAIL", True)
    replay = subprocess.run(["bash", str(runner)], env=env, capture_output=True, timeout=10)
    assert replay.returncode != 0 and len(calls) == 2

    # Distinct matrix rows sharing a window, size and mix must keep separate
    # request-ID and receipt files instead of colliding under noclobber.
    multi_runner = work / "stress-runbook-multi/run_nightly_stress_plan.sh"
    multi_runner.write_text(multi_runner.read_text().replace("http://127.0.0.1:9001", env["DECOM_ADMIN_ENDPOINT"]))
    job_a, job_b = str(uuid4()), str(uuid4())
    admin.responses = [
        (200, dict(name="transitionJobs/" + job_a)),
        (200, dict(job_id=job_a, status="completed")),
        (200, dict(name="transitionJobs/" + job_b)),
        (200, dict(job_id=job_b, status="completed")),
    ]
    calls.clear()
    bodies.clear()
    multi = subprocess.run(["bash", str(multi_runner)], env=env, capture_output=True, timeout=10)
    assert multi.returncode == 0, (multi.stderr, calls)
    assert len(calls) == 4
    req_ids = [parse_qs(urlsplit(calls[i][2]).query)["requestId"][0] for i in (0, 2)]
    assert len(set(req_ids)) == 2 and all(UUID(rid).version == 4 for rid in req_ids)
    multi_results = work / "stress-runbook-multi/run-results"
    assert (multi_results / "request-id-quick-4KiB-70r30w-1c-1rpm-1.txt").is_file()
    assert (multi_results / "request-id-quick-4KiB-70r30w-2c-2rpm-2.txt").is_file()
    assert (multi_results / "quick-4KiB-70r30w-1c-1rpm-1-run.json").is_file()
    assert (multi_results / "quick-4KiB-70r30w-2c-2rpm-2-run.json").is_file()
    multi_replay = subprocess.run(["bash", str(multi_runner)], env=env, capture_output=True, timeout=10)
    assert multi_replay.returncode != 0 and len(calls) == 4

    # Lifecycle and probe I/O use S3. Only admission and job polling use management.
    mixed = work / "mixed-runbook/run_mixed_rollout_plan.sh"
    mixed.write_text(mixed.read_text().replace("http://127.0.0.1:9001", env["DECOM_ADMIN_ENDPOINT"]))
    data.responses = [200] * 4
    admin.responses = [(202, dict(name="transitionJobs/" + job)), (200, dict(job_id=job, status="completed"))]
    calls.clear()
    bodies.clear()
    result = subprocess.run(["bash", str(mixed)],
                            env=dict(env, S3_ENDPOINT=f"http://127.0.0.1:{data.server_port}", MC_ALIAS=""),
                            capture_output=True, timeout=10)
    assert result.returncode == 0, (result.stderr, calls)
    assert [(port, method) for port, method, _, _ in calls] == [
        (data.server_port, "PUT"), (data.server_port, "PUT"), (data.server_port, "PUT"),
        (admin.server_port, "POST"), (admin.server_port, "GET"), (data.server_port, "HEAD")]
    assert all(call[3] for call in calls)
    assert calls[1][2] == "/manual-transition?lifecycle" and b"<StorageClass>COLDTIER</StorageClass>" in bodies[1]
    assert calls[2][2] == calls[-1][2] and bodies[2]
    assert urlsplit(calls[3][2]).path == create.path and bodies[3]["tier"] == "COLDTIER"
    assert bodies[3]["maxObjects"] == 3000 and calls[4][2] == f"{create.path}/{job}?view=DETAIL"

    # The old diagnostic input can be a compact UUID, but the V5 path must be canonical.
    calls.clear()
    admin.responses = [(200, dict(job_id=job, status="failed", report={"tier_failure_by_reason": {"RemoteAuth": 1}})),
                       (200, dict(aggregated={"scanner": {"lifecycle_transition": {}}}))]
    failure = Path(harness).with_name("manual_transition_failure_samples.sh")
    result = subprocess.run(["bash", str(failure), "--endpoint", env["DECOM_ADMIN_ENDPOINT"],
                             "--access-key", "fixture", "--secret-key", "fixturesample", "--min-distinct-reasons", "1",
                             "--sample", f"auth:{UUID(job).hex}:RemoteAuth", "--out-dir", str(work / "failure-live")],
                            env=env, capture_output=True, timeout=8)
    assert result.returncode == 0, (result.stderr, calls)
    assert calls == [(admin.server_port, "GET", f"/rustfs/admin/v5/transitionJobs/{job}?view=DETAIL", True),
                     (admin.server_port, "GET", "/rustfs/admin/media/v5/realtime?types=1&n=1", True)]

    # Missing log globs must keep rg debug notices on stderr, never stdout.
    calls.clear()
    admin.responses = [
        (200, dict(job_id=job, status="completed", mode="ASYNC", report={}, queue_snapshot={})),
        (200, dict(aggregated={"scanner": {"lifecycle_transition": {}}})),
    ]
    debug_script = Path(harness).with_name("manual_transition_debug.sh")
    debug_res = subprocess.run(
        ["bash", str(debug_script), "--endpoint", env["DECOM_ADMIN_ENDPOINT"], "--job-id", job,
         "--log-glob", str(work / "missing-*.log")],
        env=dict(env, RUSTFS_ACCESS_KEY="fixture", RUSTFS_SECRET_KEY="fixturesample"),
        capture_output=True, text=True, timeout=8,
    )
    assert debug_res.returncode == 0, (debug_res.stderr, calls)
    assert "DEBUG:" not in debug_res.stdout and "DEBUG:" in debug_res.stderr

    # Missing direct credentials must fail before any anonymous request is sent.
    calls.clear()
    missing = dict(env)
    missing.pop("RUSTFS_ACCESS_KEY", None)
    missing.pop("RUSTFS_SECRET_KEY", None)
    unsigned = subprocess.run(["bash", str(failure), "--endpoint", env["DECOM_ADMIN_ENDPOINT"],
                               "--sample", f"auth:{job}:RemoteAuth", "--out-dir", str(work / "unsigned")],
                              env=missing, capture_output=True, timeout=8)
    assert unsigned.returncode != 0 and not calls, (unsigned.stderr, calls)

    # A V5 error or malformed operation name cannot cause a legacy retry or a poll.
    for code, payload in [(403, {}), (200, dict(name="transitionJobs/../other"))]:
        admin.responses = [(code, payload)]
        folder = work / str(code)
        folder.mkdir()
        calls.clear()
        result = subprocess.run(["bash", "-ec", 'source "$1"; start_transition_job', "_", harness],
                                env=dict(env, OUT_DIR=str(folder)), capture_output=True, timeout=8)
        assert result.returncode != 0 and len(calls) == 1 and calls[0][1] == "POST", (result.stderr, calls)
        assert calls[0][0] == admin.server_port and calls[0][3] and urlsplit(calls[0][2]).path == create.path
    data.shutdown()
    admin.shutdown()
PY

if bash "$FAILURE_SAMPLES" --endpoint http://127.0.0.1:9001 --sample >"$TMP_DIR/manual_transition_failure_samples.err" 2>&1; then
  echo "failure samples script should fail when --sample has no value" >&2
  exit 1
fi
if ! rg -q "ERROR: missing value for --sample" "$TMP_DIR/manual_transition_failure_samples.err"; then
  echo "failure samples script missing missing-value guard for --sample" >&2
  exit 1
fi

if bash "$FAILURE_SAMPLES" --endpoint http://127.0.0.1:9001 --min-distinct-reasons 0 --dry-run >"$TMP_DIR/manual_transition_failure_samples.err" 2>&1; then
  echo "failure samples script should fail on invalid --min-distinct-reasons" >&2
  exit 1
fi
if ! rg -q "ERROR: --min-distinct-reasons must be a positive integer" "$TMP_DIR/manual_transition_failure_samples.err"; then
  echo "failure samples script missing invalid --min-distinct-reasons guard output" >&2
  exit 1
fi

if bash "$FAILURE_SAMPLES" --endpoint http://127.0.0.1:9001 --access-key hotadmin --dry-run >"$TMP_DIR/manual_transition_failure_samples.err" 2>&1; then
  echo "failure samples script should fail when SigV4 credentials are incomplete" >&2
  exit 1
fi
if ! rg -q "ERROR: --access-key and --secret-key must be provided together" "$TMP_DIR/manual_transition_failure_samples.err"; then
  echo "failure samples script missing incomplete SigV4 credential guard output" >&2
  exit 1
fi

if bash "$FAILURE_SAMPLES" --endpoint http://127.0.0.1:9001 --admin-token token --access-key hotadmin --secret-key hotsecret --dry-run >"$TMP_DIR/manual_transition_failure_samples.err" 2>&1; then
  echo "failure samples script should reject mixed bearer and SigV4 credentials" >&2
  exit 1
fi
if ! rg -q "ERROR: --admin-token cannot be combined with --access-key/--secret-key" "$TMP_DIR/manual_transition_failure_samples.err"; then
  echo "failure samples script missing mixed credential guard output" >&2
  exit 1
fi

"$FAILURE_SAMPLES" \
  --endpoint http://127.0.0.1:9001 \
  --access-key hotadmin \
  --secret-key hotsecret \
  --sample auth:11111111-1111-4111-8111-111111111111:RemoteAuth \
  --sample network:22222222-2222-4222-8222-222222222222:RemoteNetwork \
  --out-dir "$TMP_DIR/failure-samples" \
  --dry-run >"$TMP_DIR/failure-samples.out"

rg -q "Manual transition failure attribution sample plan" "$TMP_DIR/failure-samples/sample_plan.md"
rg -q "auth:<JOB_ID_AUTH>:<expected_reason_key>" "$TMP_DIR/failure-samples/sample_plan.md"
rg -q -- "--access-key <ACCESS_KEY> --secret-key <SECRET_KEY>" "$TMP_DIR/failure-samples/commands.txt"
rg -q -- "--min-distinct-reasons 2" "$TMP_DIR/failure-samples/commands.txt"
