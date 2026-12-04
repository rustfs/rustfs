#!/usr/bin/env python3
"""Run a bounded versioned-bucket lifecycle memory acceptance workload.

The service lifecycle stays external, like the scanner memory acceptance
runner: start a disposable RustFS with an accelerated lifecycle day and a fast
scanner, then run this script against its loopback endpoint.

This is an operator-run observation tool, not a CI gate and not a certification.
A finite run cannot prove a universal memory bound. Compare live allocator
bytes with cgroup anonymous memory and inspect the trend across cycles.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
import re
import subprocess
import threading
import time
from urllib.parse import urlsplit
import urllib.request
import uuid

SCHEMA = 1
OWNER_KEY = ".lifecycle-memory-owner.json"
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1"})
MIB = 1024 * 1024

ALLOCATOR_GAUGES = {
    "rustfs_memory_allocator_allocated_bytes": "allocated",
    "rustfs_memory_allocator_allocated_bytes_available": "allocated_available",
    "rustfs_memory_allocator_reserved_bytes": "reserved",
    "rustfs_memory_allocator_committed_bytes": "committed",
    "rustfs_memory_allocator_malloc_requested_bytes": "requested",
    "rustfs_memory_allocator_malloc_requested_bytes_available": "requested_available",
}


class AcceptanceError(ValueError):
    """A public-safe diagnostic created by this runner, never by an SDK."""


def require(condition, message):
    if not condition:
        raise AcceptanceError(message)


def parse_endpoint(value):
    parts = urlsplit(value)
    require(parts.scheme == "http", "endpoint must use http")
    require(parts.hostname in LOOPBACK_HOSTS, "endpoint must be a literal loopback address")
    require(parts.port is not None, "endpoint must include an explicit port")
    require(parts.path in ("", "/"), "endpoint must not include a path")
    require(not parts.query and not parts.fragment, "endpoint must not include a query or fragment")
    host = f"[{parts.hostname}]" if ":" in parts.hostname else parts.hostname
    return f"http://{host}:{parts.port}"


def parse_memory_stat(text):
    values = {}
    for line in text.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[1].isdigit():
            values[parts[0]] = int(parts[1])
    return values


def parse_allocator_metrics(text, instance=""):
    values = {}
    instance_label = f'instance="{instance}"' if instance else ""
    for line in text.splitlines():
        if not line or line.startswith("#") or (instance_label and instance_label not in line):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        key = ALLOCATOR_GAUGES.get(parts[0].split("{", 1)[0])
        if key is None:
            continue
        try:
            values[key] = float(parts[1])
        except ValueError:
            continue
    return values


def owner_body(run_id):
    return json.dumps({"schema": SCHEMA, "run_id": run_id, "purpose": "lifecycle-memory-acceptance"}).encode()


def object_keys(prefix, count):
    return [f"{prefix}obj-{index:05d}.bin" for index in range(count)]


def put_keys(client, bucket, keys, body):
    def put(key):
        client.put_object(Bucket=bucket, Key=key, Body=body)

    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(put, keys))


def delete_markers(client, bucket, keys):
    for offset in range(0, len(keys), 1000):
        chunk = keys[offset : offset + 1000]
        client.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": key} for key in chunk], "Quiet": True})


def list_bucket(client, bucket, prefix):
    count = 0
    for page in client.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=prefix, PaginationConfig={"PageSize": 1000}
    ):
        count += len(page.get("Contents", []))
    return count


def delete_all_keys(client, bucket):
    for _ in range(8):
        try:
            entries = [
                {"Key": item["Key"]}
                for page in client.get_paginator("list_objects_v2").paginate(
                    Bucket=bucket, PaginationConfig={"PageSize": 1000}
                )
                for item in page.get("Contents", [])
            ]
        except Exception:
            return False
        if not entries:
            return True
        for offset in range(0, len(entries), 1000):
            client.delete_objects(Bucket=bucket, Delete={"Objects": entries[offset : offset + 1000], "Quiet": True})
        time.sleep(0.5)
    return False


def delete_all_versions(client, bucket):
    for _ in range(8):
        try:
            versions = client.get_paginator("list_object_versions").paginate(Bucket=bucket, PaginationConfig={"PageSize": 1000})
            entries = []
            for page in versions:
                entries.extend({"Key": item["Key"], "VersionId": item["VersionId"]} for item in page.get("Versions", []))
                entries.extend({"Key": item["Key"], "VersionId": item["VersionId"]} for item in page.get("DeleteMarkers", []))
        except Exception:
            return False
        if not entries:
            return True
        for offset in range(0, len(entries), 1000):
            client.delete_objects(Bucket=bucket, Delete={"Objects": entries[offset : offset + 1000], "Quiet": True})
        time.sleep(0.5)
    return False


def churn_bucket(client, bucket, keys, body, versioned):
    client.create_bucket(Bucket=bucket)
    if versioned:
        client.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    put_keys(client, bucket, keys, body)
    cleaned = delete_all_versions(client, bucket) if versioned else delete_all_keys(client, bucket)
    if not cleaned:
        return {"filled": len(keys), "cleaned": False}
    try:
        client.delete_bucket(Bucket=bucket)
        return {"filled": len(keys), "cleaned": True}
    except Exception:
        return {"filled": len(keys), "cleaned": False}


class Sampler(threading.Thread):
    def __init__(self, container, metrics_url, instance, interval):
        super().__init__(daemon=True)
        self.container = container
        self.metrics_url = metrics_url
        self.instance = instance
        self.interval = interval
        self.stop_event = threading.Event()
        self.phase = "startup"
        self.cycle = 0
        self.samples = []
        self.error = None

    def _cgroup(self):
        if not self.container:
            return {}
        try:
            result = subprocess.run(
                ["docker", "exec", self.container, "sh", "-c",
                 "cat /sys/fs/cgroup/memory.stat; echo __CURRENT__; cat /sys/fs/cgroup/memory.current"],
                capture_output=True, text=True, timeout=10, check=True,
            )
        except Exception as exc:
            self.error = str(exc)
            return {}
        stat_text, current_text = result.stdout.split("__CURRENT__", 1)
        values = parse_memory_stat(stat_text)
        if current_text.strip().isdigit():
            values["memory_current"] = int(current_text.strip())
        return values

    def _allocator(self):
        if not self.metrics_url:
            return {}
        try:
            with urllib.request.urlopen(self.metrics_url, timeout=5) as response:
                return parse_allocator_metrics(response.read().decode("utf-8", "replace"), self.instance)
        except Exception as exc:
            self.error = str(exc)
            return {}

    def run(self):
        while not self.stop_event.is_set():
            sample = {"ts": time.time(), "phase": self.phase, "cycle": self.cycle}
            sample.update(self._cgroup())
            sample.update(self._allocator())
            self.samples.append(sample)
            self.stop_event.wait(self.interval)


def summarize(samples, cycles, idle_seconds):
    def last(key, phase, cycle=None):
        values = [
            sample.get(key) for sample in samples
            if sample.get("phase") == phase and (cycle is None or sample.get("cycle") == cycle)
            and sample.get(key) is not None
        ]
        return values[-1] if values else None

    return {
        "baseline_anon": last("anon", "baseline"),
        "cycle_end_anon": {str(cycle): last("anon", "settle", cycle) for cycle in range(1, cycles + 1)},
        "final_idle_anon": last("anon", "idle"),
        "peak_anon": max((sample["anon"] for sample in samples if sample.get("anon") is not None), default=None),
        "baseline_allocated": last("allocated", "baseline"),
        "cycle_end_allocated": {str(cycle): last("allocated", "settle", cycle) for cycle in range(1, cycles + 1)},
        "final_idle_allocated": last("allocated", "idle"),
        "peak_allocated": max((sample["allocated"] for sample in samples if sample.get("allocated") is not None), default=None),
        "idle_seconds": idle_seconds,
    }


def print_summary(summary):
    def mib(value):
        return None if value is None else round(value / MIB, 1)

    print("cycle  anon_mib  allocated_mib")
    for cycle, anon in summary["cycle_end_anon"].items():
        print(f"{cycle:>5}  {mib(anon)!s:>8}  {mib(summary['cycle_end_allocated'].get(cycle))!s:>13}")
    print(f"baseline anon={mib(summary['baseline_anon'])} allocated={mib(summary['baseline_allocated'])}")
    print(f"idle     anon={mib(summary['final_idle_anon'])} allocated={mib(summary['final_idle_allocated'])}")


def run(args):
    endpoint = parse_endpoint(args.endpoint)
    require(os.environ.get("AWS_ACCESS_KEY_ID") and os.environ.get("AWS_SECRET_ACCESS_KEY"),
            "set disposable AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")

    import boto3
    from botocore.config import Config

    run_id = uuid.uuid4().hex[:12]
    bucket = f"lifecycle-memory-{run_id}"
    prefix = "lifecycle/"
    body = os.urandom(args.object_bytes)
    keys = object_keys(prefix, args.objects)
    delete_every = args.delete_every or max(1, args.objects // 100)
    delete_keys = keys[::delete_every]
    churn_keys = object_keys("churn/", args.churn_objects)
    client = boto3.Session().client(
        "s3", endpoint_url=endpoint, region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                      retries={"total_max_attempts": 3}, max_pool_connections=16),
    )
    instance = args.allocator_instance
    if not instance and args.allocator_metrics_url and args.container:
        instance = subprocess.run(
            ["docker", "inspect", args.container, "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}"],
            capture_output=True, text=True, timeout=10, check=False,
        ).stdout.strip()

    result = {"schema": SCHEMA, "run_id": run_id, "args": vars(args), "summary": None}
    sampler = None
    churn_buckets = []
    try:
        client.create_bucket(Bucket=bucket)
        client.put_object(Bucket=bucket, Key=OWNER_KEY, Body=owner_body(run_id), ContentType="application/json")
        client.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
        client.put_bucket_lifecycle_configuration(
            Bucket=bucket,
            LifecycleConfiguration={"Rules": [
                {"ID": "current-and-noncurrent", "Status": "Enabled", "Filter": {"Prefix": prefix},
                 "Expiration": {"Days": 14}, "NoncurrentVersionExpiration": {"NoncurrentDays": 1}},
                {"ID": "expired-delete-markers", "Status": "Enabled", "Filter": {"Prefix": prefix},
                 "Expiration": {"ExpiredObjectDeleteMarker": True}},
            ]},
        )

        sampler = Sampler(args.container, args.allocator_metrics_url, instance, args.sample_interval)
        sampler.start()

        sampler.phase = "load"
        put_keys(client, bucket, keys, body)
        time.sleep(10)
        sampler.phase = "baseline"
        time.sleep(5)

        for cycle in range(1, args.cycles + 1):
            sampler.cycle = cycle
            cycle_result = {}
            sampler.phase = "write"
            put_keys(client, bucket, keys, body)
            sampler.phase = "delete"
            delete_markers(client, bucket, delete_keys)
            if args.list:
                sampler.phase = "list"
                cycle_result["listed"] = list_bucket(client, bucket, prefix)
            if args.churn_objects:
                sampler.phase = "churn"
                churn_name = f"{bucket}-churn-{cycle}"
                churn_buckets.append(churn_name)
                cycle_result["churn"] = churn_bucket(client, churn_name, churn_keys, body, args.churn_versioned)
            sampler.phase = "ilm_wait"
            time.sleep(args.ilm_wait)
            sampler.phase = "settle"
            time.sleep(args.settle)
            result.setdefault("cycle_results", {})[str(cycle)] = cycle_result

        sampler.phase = "idle"
        time.sleep(args.idle_seconds)
    except Exception as exc:
        result["error"] = str(exc)
    finally:
        if sampler is not None:
            sampler.stop_event.set()
            sampler.join(timeout=10)
            result["samples"] = sampler.samples
            result["sampler_error"] = sampler.error
            result["summary"] = summarize(sampler.samples, args.cycles, args.idle_seconds)
        result["cleanup"] = {"versions_removed": None, "bucket_deleted": False, "churn_buckets_deleted": 0}
        for churn_name in churn_buckets:
            try:
                cleaned = delete_all_versions(client, churn_name) if args.churn_versioned else delete_all_keys(client, churn_name)
                if cleaned:
                    client.delete_bucket(Bucket=churn_name)
                    result["cleanup"]["churn_buckets_deleted"] += 1
            except Exception:
                pass
        if not args.keep:
            try:
                for _ in range(3):
                    result["cleanup"]["versions_removed"] = delete_all_versions(client, bucket)
                    try:
                        client.delete_bucket(Bucket=bucket)
                        result["cleanup"]["bucket_deleted"] = True
                        break
                    except Exception:
                        time.sleep(0.5)
            except Exception as exc:
                result["cleanup"]["error"] = str(exc)
        with open(args.out, "w", encoding="utf-8") as handle:
            json.dump(result, handle, indent=2)
        if result["summary"]:
            print_summary(result["summary"])
        print(f"wrote {args.out}")
        if result.get("error"):
            raise AcceptanceError(result["error"])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", required=True, help="loopback RustFS S3 endpoint, for example http://127.0.0.1:9000")
    parser.add_argument("--container", default="", help="RustFS Docker container for cgroup anonymous-memory samples")
    parser.add_argument("--allocator-metrics-url", default="", help="Prometheus metrics URL of the OTel collector")
    parser.add_argument("--allocator-instance", default="", help="Prometheus instance label of the RustFS container")
    parser.add_argument("--objects", type=int, default=1100)
    parser.add_argument("--object-bytes", type=int, default=90 * 1024)
    parser.add_argument("--cycles", type=int, default=12)
    parser.add_argument("--delete-every", type=int, default=0, help="create a delete marker every Nth key; 0 = objects/100")
    parser.add_argument("--list", action="store_true", help="run a full paginated ListObjectsV2 each cycle")
    parser.add_argument("--churn-objects", type=int, default=0, help="objects in a per-cycle rb --force churn bucket")
    parser.add_argument("--churn-versioned", action="store_true")
    parser.add_argument("--ilm-wait", type=float, default=15)
    parser.add_argument("--settle", type=float, default=5)
    parser.add_argument("--idle-seconds", type=float, default=600)
    parser.add_argument("--sample-interval", type=float, default=2)
    parser.add_argument("--keep", action="store_true", help="keep the owned bucket after the run")
    parser.add_argument("--out", required=True, help="JSON evidence output path")
    args = parser.parse_args(argv)
    require(args.objects > 0 and args.object_bytes > 0 and args.cycles > 0, "objects, object-bytes, and cycles must be positive")
    run(args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
