#!/usr/bin/env python3
"""Run structured list, delete, multipart, and versioned-churn workloads against an S3 endpoint.

This is the repository-owned half of rustfs/rustfs#9849: the measured workload
runner and its schema-versioned JSON result live in rustfs/rustfs, while the
dashboard that consumes the JSON lives in rustfs/performance. It is
independent of the warp GET/PUT/MIXED runner so the two can be wired into the
performance workflow separately.

The runner seeds its own run-scoped prefix, measures the workload, verifies the
post-workload state unless --no-verify is given, and writes one JSON document
per invocation. Credentials are read from the environment and never serialized;
the endpoint is omitted unless --include-endpoint is passed.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import datetime as dt
import json
import math
import os
import re
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

SCHEMA_VERSION = 1
KIND = "rustfs-performance-workload"
MIN_MULTIPART_PART_SIZE = 5 * 1024 * 1024
MAX_DELETE_BATCH = 1000
MAX_LIST_PAGE = 1000
WORKLOADS = ("list", "delete", "multipart", "churn")


class WorkloadError(RuntimeError):
    """The measured workload could not complete."""


class VerificationError(WorkloadError):
    """The endpoint did not return the expected post-workload state."""


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def percentile(samples: Sequence[float], fraction: float) -> float | None:
    if not samples:
        return None
    ordered = sorted(samples)
    rank = (len(ordered) - 1) * fraction
    lower = math.floor(rank)
    upper = math.ceil(rank)
    if lower == upper:
        return ordered[lower]
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (rank - lower)


def latency_summary(samples: Sequence[float]) -> dict[str, float | None]:
    return {
        "p50_ms": round(percentile(samples, 0.50), 3) if samples else None,
        "p95_ms": round(percentile(samples, 0.95), 3) if samples else None,
        "p99_ms": round(percentile(samples, 0.99), 3) if samples else None,
        "max_ms": round(max(samples), 3) if samples else None,
    }


@dataclasses.dataclass(frozen=True)
class Context:
    client: Any
    bucket: str
    prefix: str
    run_id: str


def key_for(context: Context, index: int) -> str:
    return f"{context.prefix}/{index:08d}"


def run_concurrently(items: Iterable[Any], workers: int, function: Callable[[Any], Any]) -> list[Any]:
    results: list[Any] = []
    errors: list[BaseException] = []
    lock = threading.Lock()

    def wrapped(item: Any) -> None:
        try:
            value = function(item)
        except Exception as error:  # noqa: BLE001 - re-raised after the pool drains
            with lock:
                errors.append(error)
            return
        with lock:
            results.append(value)

    worker_count = max(1, workers)
    with concurrent.futures.ThreadPoolExecutor(max_workers=worker_count) as pool:
        list(pool.map(wrapped, items))
    if errors:
        raise errors[0]
    return results


def error_code(error: BaseException) -> str:
    response = getattr(error, "response", None)
    if isinstance(response, dict):
        code = response.get("Error", {}).get("Code")
        if isinstance(code, str) and code:
            return code
    return type(error).__name__


def seed(context: Context, count: int, size: int, workers: int) -> dict[str, Any]:
    if count < 0 or size < 1:
        raise WorkloadError("seed objects must be non-negative and object size must be positive")
    body = b"x" * size
    started = time.perf_counter()
    run_concurrently(
        range(count),
        workers,
        lambda index: context.client.put_object(Bucket=context.bucket, Key=key_for(context, index), Body=body),
    )
    return {"objects": count, "bytes": count * size, "duration_s": round(time.perf_counter() - started, 3)}


def count_keys(context: Context) -> int:
    total = 0
    token: str | None = None
    while True:
        arguments: dict[str, Any] = {"Bucket": context.bucket, "Prefix": context.prefix, "MaxKeys": MAX_LIST_PAGE}
        if token:
            arguments["ContinuationToken"] = token
        response = context.client.list_objects_v2(**arguments)
        total += len(response.get("Contents") or [])
        if not response.get("IsTruncated"):
            return total
        token = response.get("NextContinuationToken")
        if not token:
            raise WorkloadError("truncated listing did not return a continuation token")


def list_all_versions(
    context: Context, page_samples: list[float] | None = None
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    versions: list[dict[str, Any]] = []
    markers: list[dict[str, Any]] = []
    pages = 0
    key_marker: str | None = None
    version_marker: str | None = None
    while True:
        arguments: dict[str, Any] = {"Bucket": context.bucket, "Prefix": context.prefix, "MaxKeys": MAX_LIST_PAGE}
        if key_marker:
            arguments["KeyMarker"] = key_marker
        if version_marker:
            arguments["VersionIdMarker"] = version_marker
        request_started = time.perf_counter()
        response = context.client.list_object_versions(**arguments)
        if page_samples is not None:
            page_samples.append((time.perf_counter() - request_started) * 1000)
        pages += 1
        versions.extend(response.get("Versions") or [])
        markers.extend(response.get("DeleteMarkers") or [])
        if not response.get("IsTruncated"):
            return versions, markers, pages
        key_marker = response.get("NextKeyMarker")
        version_marker = response.get("NextVersionIdMarker")
        if not key_marker:
            raise WorkloadError("truncated version listing did not return a key marker")


def run_list(context: Context, args: argparse.Namespace) -> dict[str, Any]:
    seeded = seed(context, args.seed_objects, args.object_size, args.seed_concurrency)
    started_at = utc_now()
    started = time.perf_counter()
    samples: list[float] = []
    pages = 0
    seen = 0
    token: str | None = None
    complete = False
    while True:
        arguments: dict[str, Any] = {"Bucket": context.bucket, "Prefix": context.prefix, "MaxKeys": args.page_size}
        if token:
            arguments["ContinuationToken"] = token
        request_started = time.perf_counter()
        response = context.client.list_objects_v2(**arguments)
        samples.append((time.perf_counter() - request_started) * 1000)
        pages += 1
        seen += len(response.get("Contents") or [])
        if not response.get("IsTruncated"):
            complete = True
            break
        token = response.get("NextContinuationToken")
        if not token:
            raise WorkloadError("truncated listing did not return a continuation token")
        if args.max_pages and pages >= args.max_pages:
            break
    duration = time.perf_counter() - started
    verification: dict[str, Any] = {"passed": None, "expected_objects": None, "observed_objects": seen}
    if not args.no_verify:
        if not complete:
            raise VerificationError(
                f"listing stopped after {pages} pages before the prefix was exhausted; "
                "pass --no-verify to accept a partial listing"
            )
        verification["expected_objects"] = args.seed_objects
        if seen != args.seed_objects:
            raise VerificationError(f"listed {seen} objects under the run prefix, expected {args.seed_objects}")
        verification["passed"] = True
    return {
        "name": "list",
        "started_at": started_at,
        "duration_s": round(duration, 3),
        "parameters": {
            "page_size": args.page_size,
            "max_pages": args.max_pages,
            "seed_objects": args.seed_objects,
            "object_size": args.object_size,
        },
        "seed": seeded,
        "summary": {
            "operations": pages,
            "objects": seen,
            "objects_per_page": round(seen / pages, 3) if pages else 0.0,
            "ops_per_s": round(pages / duration, 3) if duration else None,
        },
        "latency_ms": latency_summary(samples),
        "verification": verification,
    }


def run_delete(context: Context, args: argparse.Namespace) -> dict[str, Any]:
    seeded = seed(context, args.seed_objects, args.object_size, args.seed_concurrency)
    keys = [key_for(context, index) for index in range(args.seed_objects)]
    batches = [keys[offset : offset + args.batch_size] for offset in range(0, len(keys), args.batch_size)]
    started_at = utc_now()
    started = time.perf_counter()
    samples: list[float] = []
    response_errors: list[dict[str, Any]] = []
    lock = threading.Lock()

    def delete_batch(batch: list[str]) -> None:
        request_started = time.perf_counter()
        response = context.client.delete_objects(
            Bucket=context.bucket,
            Delete={"Objects": [{"Key": key} for key in batch], "Quiet": True},
        )
        elapsed = (time.perf_counter() - request_started) * 1000
        with lock:
            samples.append(elapsed)
            response_errors.extend(response.get("Errors") or [])

    run_concurrently(batches, args.concurrency, delete_batch)
    duration = time.perf_counter() - started
    if response_errors:
        first = response_errors[0]
        raise WorkloadError(
            f"DeleteObjects returned {len(response_errors)} key errors, first {first.get('Code', 'unknown')}: "
            f"{first.get('Key', 'unknown')}"
        )
    verification: dict[str, Any] = {"passed": None, "expected_objects": 0, "observed_objects": None}
    if not args.no_verify:
        remaining = count_keys(context)
        verification["observed_objects"] = remaining
        if remaining != 0:
            raise VerificationError(f"{remaining} objects remain under the run prefix after DeleteObjects")
        verification["passed"] = True
    return {
        "name": "delete",
        "started_at": started_at,
        "duration_s": round(duration, 3),
        "parameters": {
            "batch_size": args.batch_size,
            "concurrency": args.concurrency,
            "seed_objects": args.seed_objects,
            "object_size": args.object_size,
        },
        "seed": seeded,
        "summary": {
            "operations": len(batches),
            "objects": len(keys),
            "errors": len(response_errors),
            "ops_per_s": round(len(batches) / duration, 3) if duration else None,
            "objects_per_s": round(len(keys) / duration, 3) if duration else None,
        },
        "latency_ms": latency_summary(samples),
        "verification": verification,
    }


def run_multipart(context: Context, args: argparse.Namespace) -> dict[str, Any]:
    if args.parts > 1 and args.part_size < MIN_MULTIPART_PART_SIZE:
        raise WorkloadError(
            f"non-final multipart parts must be at least {MIN_MULTIPART_PART_SIZE} bytes, got {args.part_size}"
        )
    payload = b"m" * args.part_size
    started_at = utc_now()
    started = time.perf_counter()
    part_samples: list[float] = []
    complete_samples: list[float] = []
    lock = threading.Lock()

    def upload(index: int) -> None:
        key = key_for(context, index)
        created = context.client.create_multipart_upload(Bucket=context.bucket, Key=key)
        upload_id = created["UploadId"]
        parts: list[dict[str, Any]] = []
        try:
            for number in range(1, args.parts + 1):
                request_started = time.perf_counter()
                response = context.client.upload_part(
                    Bucket=context.bucket,
                    Key=key,
                    UploadId=upload_id,
                    PartNumber=number,
                    Body=payload,
                )
                elapsed = (time.perf_counter() - request_started) * 1000
                with lock:
                    part_samples.append(elapsed)
                parts.append({"ETag": response["ETag"], "PartNumber": number})
            request_started = time.perf_counter()
            context.client.complete_multipart_upload(
                Bucket=context.bucket,
                Key=key,
                UploadId=upload_id,
                MultipartUpload={"Parts": parts},
            )
            elapsed = (time.perf_counter() - request_started) * 1000
            with lock:
                complete_samples.append(elapsed)
        except BaseException:
            try:
                context.client.abort_multipart_upload(Bucket=context.bucket, Key=key, UploadId=upload_id)
            except Exception:  # noqa: BLE001 - preserve the original failure
                pass
            raise

    run_concurrently(range(args.uploads), args.concurrency, upload)
    duration = time.perf_counter() - started
    verification: dict[str, Any] = {"passed": None, "checked_uploads": None}
    if not args.no_verify:
        expected = args.parts * args.part_size

        def verify(index: int) -> None:
            key = key_for(context, index)
            head = context.client.head_object(Bucket=context.bucket, Key=key)
            if head["ContentLength"] != expected:
                raise VerificationError(f"completed {key} with {head['ContentLength']} bytes, expected {expected}")

        run_concurrently(range(args.uploads), args.concurrency, verify)
        verification["passed"] = True
        verification["checked_uploads"] = args.uploads
    return {
        "name": "multipart",
        "started_at": started_at,
        "duration_s": round(duration, 3),
        "parameters": {
            "uploads": args.uploads,
            "parts": args.parts,
            "part_size": args.part_size,
            "concurrency": args.concurrency,
        },
        "summary": {
            "operations": args.uploads * args.parts,
            "objects": args.uploads,
            "bytes": args.uploads * args.parts * args.part_size,
            "ops_per_s": round((args.uploads * args.parts) / duration, 3) if duration else None,
            "bytes_per_s": round((args.uploads * args.parts * args.part_size) / duration, 3) if duration else None,
            "errors": 0,
        },
        "latency_ms": latency_summary(part_samples),
        "complete_latency_ms": latency_summary(complete_samples),
        "verification": verification,
    }


def run_churn(context: Context, args: argparse.Namespace) -> dict[str, Any]:
    if args.churn_keys < 1 or args.churn_cycles < 1 or args.versions_per_cycle < 1:
        raise WorkloadError("churn keys, cycles, and versions per cycle must be positive")
    if not 1 <= args.batch_size <= MAX_DELETE_BATCH:
        raise WorkloadError(f"--batch-size must be between 1 and {MAX_DELETE_BATCH}")
    started_at = utc_now()
    started = time.perf_counter()
    put_samples: list[float] = []
    delete_current_samples: list[float] = []
    list_samples: list[float] = []
    delete_versions_samples: list[float] = []
    lock = threading.Lock()
    status = context.client.get_bucket_versioning(Bucket=context.bucket)
    versioning_was_enabled = status.get("Status") == "Enabled"
    if not versioning_was_enabled:
        if not args.enable_versioning:
            raise WorkloadError("--no-enable-versioning requires the bucket to have versioning enabled")
        context.client.put_bucket_versioning(Bucket=context.bucket, VersioningConfiguration={"Status": "Enabled"})
    payload = b"c" * args.object_size
    versions_written = 0
    delete_markers_written = 0
    versions_deleted = 0
    list_pages = 0
    response_errors: list[dict[str, Any]] = []

    for _ in range(args.churn_cycles):
        def put_versions(key_index: int) -> None:
            for _ in range(args.versions_per_cycle):
                request_started = time.perf_counter()
                context.client.put_object(Bucket=context.bucket, Key=key_for(context, key_index), Body=payload)
                elapsed = (time.perf_counter() - request_started) * 1000
                with lock:
                    put_samples.append(elapsed)

        run_concurrently(range(args.churn_keys), args.concurrency, put_versions)
        versions_written += args.churn_keys * args.versions_per_cycle

        def delete_current(key_index: int) -> None:
            request_started = time.perf_counter()
            context.client.delete_object(Bucket=context.bucket, Key=key_for(context, key_index))
            elapsed = (time.perf_counter() - request_started) * 1000
            with lock:
                delete_current_samples.append(elapsed)

        run_concurrently(range(args.churn_keys), args.concurrency, delete_current)
        delete_markers_written += args.churn_keys

        versions, _, pages = list_all_versions(context, list_samples)
        list_pages += pages
        objects = [{"Key": version["Key"], "VersionId": version["VersionId"]} for version in versions]
        batches = [objects[offset : offset + args.batch_size] for offset in range(0, len(objects), args.batch_size)]

        def delete_versions(batch: list[dict[str, Any]]) -> None:
            request_started = time.perf_counter()
            response = context.client.delete_objects(Bucket=context.bucket, Delete={"Objects": batch, "Quiet": True})
            elapsed = (time.perf_counter() - request_started) * 1000
            with lock:
                delete_versions_samples.append(elapsed)
                response_errors.extend(response.get("Errors") or [])

        run_concurrently(batches, args.concurrency, delete_versions)
        versions_deleted += len(objects)

    duration = time.perf_counter() - started
    if response_errors:
        first = response_errors[0]
        raise WorkloadError(
            f"DeleteObjects returned {len(response_errors)} version errors, first {first.get('Code', 'unknown')}: "
            f"{first.get('Key', 'unknown')}"
        )
    verification: dict[str, Any] = {
        "passed": None,
        "expected_delete_markers": args.churn_keys * args.churn_cycles,
        "observed_delete_markers": None,
        "remaining_versions": None,
        "versioning_was_enabled": versioning_was_enabled,
    }
    if not args.no_verify:
        remaining_versions, markers, _ = list_all_versions(context)
        expected_markers = args.churn_keys * args.churn_cycles
        verification["observed_delete_markers"] = len(markers)
        verification["remaining_versions"] = len(remaining_versions)
        if remaining_versions:
            raise VerificationError(f"{len(remaining_versions)} versions remain after the churn cleanup")
        if len(markers) != expected_markers:
            raise VerificationError(f"observed {len(markers)} delete markers, expected {expected_markers}")
        verification["passed"] = True
    operations = versions_written + delete_markers_written + list_pages + len(delete_versions_samples)
    return {
        "name": "churn",
        "started_at": started_at,
        "duration_s": round(duration, 3),
        "parameters": {
            "keys": args.churn_keys,
            "cycles": args.churn_cycles,
            "versions_per_cycle": args.versions_per_cycle,
            "object_size": args.object_size,
            "batch_size": args.batch_size,
            "concurrency": args.concurrency,
            "enable_versioning": args.enable_versioning,
        },
        "summary": {
            "operations": operations,
            "objects": args.churn_keys,
            "versions_written": versions_written,
            "delete_markers_written": delete_markers_written,
            "versions_deleted": versions_deleted,
            "list_pages": list_pages,
            "ops_per_s": round(operations / duration, 3) if duration else None,
            "errors": 0,
        },
        "latency_ms": {
            "put": latency_summary(put_samples),
            "delete_current": latency_summary(delete_current_samples),
            "list_versions": latency_summary(list_samples),
            "delete_versions": latency_summary(delete_versions_samples),
        },
        "verification": verification,
    }


def build_document(
    args: argparse.Namespace,
    workloads: list[dict[str, Any]],
    run_id: str,
    started_at: str,
    duration_s: float,
) -> dict[str, Any]:
    document: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "kind": KIND,
        "generated_at": utc_now(),
        "label": args.label,
        "run": {
            "id": run_id,
            "started_at": started_at,
            "duration_s": round(duration_s, 3),
        },
        "workloads": workloads,
    }
    if args.include_endpoint:
        document["target"] = {"endpoint": args.endpoint}
    return document


def execute(args: argparse.Namespace, client: Any) -> dict[str, Any]:
    run_id = args.run_id or uuid.uuid4().hex
    started_at = utc_now()
    started = time.perf_counter()
    selected = WORKLOADS if args.workload == "all" else (args.workload,)
    runners = {"list": run_list, "delete": run_delete, "multipart": run_multipart, "churn": run_churn}
    workloads: list[dict[str, Any]] = []
    for name in selected:
        context = Context(
            client=client,
            bucket=args.bucket,
            prefix=f"{args.prefix}/runs/{run_id}/{name}",
            run_id=run_id,
        )
        workloads.append(runners[name](context, args))
    return build_document(args, workloads, run_id, started_at, time.perf_counter() - started)


def validate(args: argparse.Namespace) -> None:
    if args.workload not in (*WORKLOADS, "all"):
        raise WorkloadError(f"unsupported workload {args.workload}")
    if not args.endpoint:
        raise WorkloadError("--endpoint is required")
    if not args.bucket:
        raise WorkloadError("--bucket is required")
    if args.run_id and not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", args.run_id):
        raise WorkloadError("--run-id must be 1-64 characters of letters, digits, '_' or '-'")
    if args.workload in ("list", "delete", "all"):
        if args.seed_objects < 0:
            raise WorkloadError("--seed-objects must be non-negative")
        if args.object_size < 1:
            raise WorkloadError("--object-size must be positive")
        if args.seed_concurrency < 1:
            raise WorkloadError("--seed-concurrency must be positive")
    if args.workload in ("list", "all"):
        if not 1 <= args.page_size <= MAX_LIST_PAGE:
            raise WorkloadError(f"--page-size must be between 1 and {MAX_LIST_PAGE}")
        if args.max_pages < 0:
            raise WorkloadError("--max-pages must be non-negative")
    if args.workload in ("delete", "all"):
        if not 1 <= args.batch_size <= MAX_DELETE_BATCH:
            raise WorkloadError(f"--batch-size must be between 1 and {MAX_DELETE_BATCH}")
        if args.concurrency < 1:
            raise WorkloadError("--concurrency must be positive")
    if args.workload in ("multipart", "all"):
        if args.uploads < 0:
            raise WorkloadError("--uploads must be non-negative")
        if args.parts < 1:
            raise WorkloadError("--parts must be positive")
        if args.part_size < 1:
            raise WorkloadError("--part-size must be positive")
        if args.parts > 1 and args.part_size < MIN_MULTIPART_PART_SIZE:
            raise WorkloadError(
                f"non-final multipart parts must be at least {MIN_MULTIPART_PART_SIZE} bytes"
            )
        if args.concurrency < 1:
            raise WorkloadError("--concurrency must be positive")
    if args.workload in ("churn", "all"):
        if args.churn_keys < 1 or args.churn_cycles < 1 or args.versions_per_cycle < 1:
            raise WorkloadError("--churn-keys, --churn-cycles, and --versions-per-cycle must be positive")
        if args.object_size < 1:
            raise WorkloadError("--object-size must be positive")
        if not 1 <= args.batch_size <= MAX_DELETE_BATCH:
            raise WorkloadError(f"--batch-size must be between 1 and {MAX_DELETE_BATCH}")
        if args.concurrency < 1:
            raise WorkloadError("--concurrency must be positive")


def make_client(args: argparse.Namespace) -> Any:
    import boto3
    from botocore.config import Config

    access_key = os.environ.get(args.access_key_env)
    secret_key = os.environ.get(args.secret_key_env)
    if not access_key or not secret_key:
        raise WorkloadError(
            f"credentials are missing: set {args.access_key_env} and {args.secret_key_env}"
        )
    session_token = os.environ.get(args.session_token_env) or None
    return boto3.client(
        "s3",
        endpoint_url=args.endpoint,
        region_name=args.region,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        aws_session_token=session_token,
        config=Config(s3={"addressing_style": "path"}, retries={"total_max_attempts": 1}),
    )


def write_document(destination: str, document: dict[str, Any]) -> None:
    text = json.dumps(document, indent=2) + "\n"
    if destination == "-":
        sys.stdout.write(text)
        return
    path = Path(destination)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(text, encoding="utf-8")
    temporary.replace(path)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("workload", choices=(*WORKLOADS, "all"))
    parser.add_argument("--endpoint", required=True, help="S3 endpoint URL")
    parser.add_argument("--bucket", required=True, help="existing bucket for the run-scoped prefixes")
    parser.add_argument("--prefix", default="perf", help="prefix for the run-scoped workloads")
    parser.add_argument("--label", default="", help="human-readable target label stored in the JSON")
    parser.add_argument("--run-id", default="", help="stable run id; generated when empty")
    parser.add_argument("--output", default="-", help="JSON destination; '-' writes to stdout")
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--access-key-env", default="AWS_ACCESS_KEY_ID")
    parser.add_argument("--secret-key-env", default="AWS_SECRET_ACCESS_KEY")
    parser.add_argument("--session-token-env", default="AWS_SESSION_TOKEN")
    parser.add_argument("--include-endpoint", action="store_true", help="store the endpoint in the JSON")
    parser.add_argument("--no-verify", action="store_true", help="skip the post-workload state check")
    parser.add_argument("--seed-objects", type=int, default=1000)
    parser.add_argument("--object-size", type=int, default=4096)
    parser.add_argument("--seed-concurrency", type=int, default=16)
    parser.add_argument("--page-size", type=int, default=1000)
    parser.add_argument("--max-pages", type=int, default=0)
    parser.add_argument("--batch-size", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--uploads", type=int, default=4)
    parser.add_argument("--parts", type=int, default=2)
    parser.add_argument("--part-size", type=int, default=MIN_MULTIPART_PART_SIZE)
    parser.add_argument("--churn-keys", type=int, default=50)
    parser.add_argument("--churn-cycles", type=int, default=2)
    parser.add_argument("--versions-per-cycle", type=int, default=2)
    parser.add_argument(
        "--no-enable-versioning",
        action="store_false",
        dest="enable_versioning",
        help="require the bucket to have versioning enabled instead of enabling it",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        validate(args)
        client = make_client(args)
        document = execute(args, client)
    except Exception as error:  # noqa: BLE001 - report the failure in the result document
        failed = {
            "schema_version": SCHEMA_VERSION,
            "kind": KIND,
            "generated_at": utc_now(),
            "label": args.label,
            "status": "failed",
            "error": {"type": type(error).__name__, "code": error_code(error), "message": str(error)},
            "workloads": [],
        }
        write_document(args.output, failed)
        print(f"performance workload failed: {error}", file=sys.stderr)
        return 1
    document["status"] = "passed"
    write_document(args.output, document)
    print(
        f"performance workloads passed: {', '.join(workload['name'] for workload in document['workloads'])}",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
