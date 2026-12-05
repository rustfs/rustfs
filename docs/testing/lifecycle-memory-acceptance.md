# Lifecycle memory acceptance

**Use this when:** validating memory behavior of a versioned bucket under repeated overwrite, delete-marker, listing, and batch-delete churn while lifecycle expiry is active.
**Source of truth:** [`scripts/lifecycle_memory_acceptance.py`](../../scripts/lifecycle_memory_acceptance.py); lifecycle semantics live in [`crates/lifecycle`](../../crates/lifecycle).

This is an operator-run observation tool, not a CI gate and not a certification. It creates an owned, uniquely named bucket and records cgroup anonymous memory plus, when the build exports them, mimalloc allocator gauges across repeated workload cycles and a final idle window.

## Evidence and limits

- A finite run cannot prove a universal memory bound. Compare the live allocator trend with cgroup anonymous memory and inspect the shape across cycles rather than a single high-water mark.
- `rustfs_memory_allocator_allocated_bytes` is mimalloc's current allocated bytes. Releases before the metric was added (including 1.0.6) export only `reserved` and `committed`; `malloc_requested_bytes` is unavailable in release images because mimalloc is built with `MI_STATS=1`.
- `reserved` is allocator address-space reservation and `committed` is allocator commitment; neither is a substitute for live heap. Use `allocated_bytes` when available, and treat cgroup `anon` as the operational OOM signal.
- The lifecycle day is accelerated. Only relative `Days` deadlines are rescaled; this compresses scan cadence effects and is not a production soak.
- The workload is synthetic. It does not exercise the replication-resync error path or a real client mirror; keep those as separate checks.
- The service lifecycle stays external. This script never starts, stops, or restarts the server.

## Prerequisites

- Python 3.11+ with `boto3`, and disposable `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`.
- A disposable RustFS instance bound to a loopback address with an explicit port.
- Server environment for accelerated lifecycle testing:

```sh
RUSTFS_ILM_DEBUG_DAY_SECS=2
RUSTFS_SCANNER_CYCLE=1
RUSTFS_ILM_PROCESS_TIME=1
```

- Optional allocator telemetry: export OTLP metrics to a collector that exposes a Prometheus endpoint (for example an OpenTelemetry Collector `prometheus` exporter on port 8889), and set `RUSTFS_OBS_METRIC_ENDPOINT` plus a short `RUSTFS_OBS_METER_INTERVAL` and `RUSTFS_MEMORY_OBSERVABILITY_INTERVAL_SECS`.

## Run

```sh
python3 scripts/lifecycle_memory_acceptance.py \
  --endpoint http://127.0.0.1:19000 \
  --container my-rustfs-container \
  --allocator-metrics-url http://127.0.0.1:8889/metrics \
  --objects 4725 --object-bytes 92160 \
  --cycles 12 --list --churn-objects 4725 \
  --ilm-wait 20 --settle 5 --idle-seconds 600 \
  --out /tmp/lifecycle-memory.json
```

The runner creates a unique `lifecycle-memory-*` bucket, enables versioning, installs current/noncurrent expiration plus expired-delete-marker rules, and removes the bucket and each churn bucket unless `--keep` is set. It rejects non-loopback endpoints and unsafe endpoint shapes.

## Interpretation

- **Allocated flat, anon high:** retained allocator reservations or non-heap anonymous memory; not evidence of a live object leak.
- **Allocated rising across cycles and staying high after idle:** live retention; capture the JSON and inspect the workload and build before treating it as a regression.
- **Anon near the container limit:** the process is at practical OOM risk regardless of allocator attribution; use the OOM signal as the operational criterion.

Raw JSON contains local paths and configuration. Keep it private and publish only redacted conclusions and the measurements needed to understand them.

## Validation

```sh
python3 -m py_compile scripts/lifecycle_memory_acceptance.py scripts/test_lifecycle_memory_acceptance.py
python3 scripts/test_lifecycle_memory_acceptance.py
```
