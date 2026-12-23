#!/usr/bin/env python3
"""Verify Lance 14.0.2 -> 15.0.0 -> 14.0.2 compatibility and S3 Vectors restart recovery."""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import re
import secrets
import signal
import socket
import subprocess
import tempfile
import threading
import time
import tomllib

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, ConnectionClosedError, EndpointConnectionError

ROOT = Path(__file__).resolve().parents[2]
BUCKET = "alpha-vector-restart"
RECREATE_BUCKET = "beta-vector-recreate"
TAIL_BUCKET = "zzz-vector-tail"
INDEX = {"vectorBucketName": BUCKET, "indexName": "vectors"}


def require_lance_version(binary, source, expected):
    report = subprocess.check_output([binary, "--version"], text=True)
    revision = re.search(r"^git commit\s*:\s*([a-f0-9]{40})\s*$", report, re.MULTILINE)
    if not revision:
        raise ValueError(f"Missing build revision in {binary} --version")
    commit = revision[1]
    lock = subprocess.check_output(["git", "-C", source, "show", f"{commit}:Cargo.lock"], text=True)
    versions = [pkg["version"] for pkg in tomllib.loads(lock)["package"] if pkg["name"] == "lance"]
    if versions != [expected]:
        raise ValueError(f"{binary} at {commit} uses Lance {versions}, expected {expected}")
    print(f"RustFS {commit} uses Lance {expected}", flush=True)


def make_client(env):
    return boto3.client(
        "s3vectors",
        region_name="us-east-1",
        endpoint_url=f"http://{env['RUSTFS_ADDRESS']}",
        aws_access_key_id=env["RUSTFS_ACCESS_KEY"],
        aws_secret_access_key=env["RUSTFS_SECRET_KEY"],
        config=Config(proxies={}, connect_timeout=2, read_timeout=30, retries={"total_max_attempts": 1}),
    )


@contextmanager
def server(binary, directory, env, *, crash_on_exit=False):
    sdk = make_client(env)
    with closing(sdk) as client, tempfile.TemporaryFile(mode="w+b") as log:
        proc = subprocess.Popen([binary], cwd=directory, env=env, stdout=log, stderr=subprocess.STDOUT)
        crashed = False
        try:
            deadline = time.monotonic() + 90
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    client.list_vector_buckets(maxResults=1)
                    break
                except (EndpointConnectionError, ConnectionClosedError):
                    pass
                except ClientError as exc:
                    if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 503:
                        raise
                time.sleep(0.25)
            else:
                raise RuntimeError(f"{binary} did not become ready (exit {proc.poll()})")
            yield client, proc
        except Exception:
            end = log.seek(0, os.SEEK_END)
            log.seek(max(0, end - 4000))
            print(log.read().decode(errors="replace"), flush=True)
            raise
        finally:
            if crash_on_exit:
                crashed = True
                proc.kill()
                proc.wait(timeout=30)
            else:
                proc.terminate()
                try:
                    proc.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    raise RuntimeError(f"{binary} did not shut down cleanly")
        if not crashed and proc.returncode != 0:
            raise RuntimeError(f"{binary} exited with status {proc.returncode} during shutdown")


def vector(key, values, stage):
    return {"key": key, "data": {"float32": values}, "metadata": {"stage": stage}}


def check_vectors(client, *expected):
    page = client.list_vectors(**INDEX, returnData=True, returnMetadata=True, maxResults=100)
    actual = sorted(page["vectors"], key=lambda item: item["key"])
    if page.get("nextToken") or actual != sorted(expected, key=lambda item: item["key"]):
        raise AssertionError(f"Expected {expected}, got {page['vectors']}")


def list_all_buckets(client, *, prefix=None, page_size=2):
    names = []
    token = None
    while True:
        kwargs = {"maxResults": page_size}
        if prefix is not None:
            kwargs["prefix"] = prefix
        if token is not None:
            kwargs["nextToken"] = token
        page = client.list_vector_buckets(**kwargs)
        for item in page.get("vectorBuckets", []):
            name = item["vectorBucketName"]
            expected_arn = f"arn:aws:s3vectors:us-east-1::bucket/{name}"
            if item["vectorBucketArn"] != expected_arn:
                raise AssertionError(f"Unexpected public ARN {item['vectorBucketArn']}, expected {expected_arn}")
            if "rustfs-v-" in item["vectorBucketArn"]:
                raise AssertionError(f"Physical bucket ID leaked into public ARN: {item['vectorBucketArn']}")
            names.append(name)
        token = page.get("nextToken")
        if not token:
            break
    if names != sorted(names) or len(names) != len(set(names)):
        raise AssertionError(f"ListVectorBuckets violated strict sorted unique order: {names}")
    return names


def server_environment(directory):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{sock.getsockname()[1]}"
    data = directory / "data"
    data.mkdir()
    env = {key: value for key, value in os.environ.items() if not key.startswith("RUSTFS_")}
    env.update(
        RUSTFS_ADDRESS=address,
        RUSTFS_VOLUMES=str(data),
        RUSTFS_ACCESS_KEY="vector-restart-test",
        RUSTFS_SECRET_KEY=secrets.token_urlsafe(32),
        RUSTFS_CONSOLE_ENABLE="false",
        RUSTFS_S3VECTORS_ENABLE="true",
        RUSTFS_SSE_S3_MASTER_KEY=base64.b64encode(secrets.token_bytes(32)).decode(),
    )
    return env


def upgrade_and_rollback(previous, current, directory):
    env = server_environment(directory)
    keep = vector("keep", [1, 0], "seed")
    original = vector("update", [0, 1], "seed")
    removed = vector("remove", [1, 1], "seed")
    updated = vector("update", [3, 4], "upgrade")
    added = vector("added", [5, 6], "upgrade")
    rolled_back = vector("added", [7, 8], "rollback")
    print("Creating and mutating the index with Lance 14.0.2", flush=True)
    with server(previous, directory, env) as (client, _proc):
        client.create_vector_bucket(vectorBucketName=BUCKET)
        client.create_index(**INDEX, dataType="float32", dimension=2, distanceMetric="euclidean")
        client.put_vectors(**INDEX, vectors=[keep, original, removed, vector("seed-delete", [2, 2], "seed")])
        client.delete_vectors(**INDEX, keys=["seed-delete"])
        check_vectors(client, keep, original, removed)
    print("Reading and updating the index with Lance 15.0.0", flush=True)
    with server(current, directory, env) as (client, _proc):
        if list_all_buckets(client, prefix=BUCKET) != [BUCKET]:
            raise AssertionError("Legacy bucket missing after upgrade")
        client.get_vector_bucket(vectorBucketName=BUCKET)
        try:
            client.create_vector_bucket(vectorBucketName=BUCKET)
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 409:
                raise
        else:
            raise AssertionError("Duplicate create shadowed the legacy bucket")
        check_vectors(client, keep, original, removed)
        client.put_vectors(**INDEX, vectors=[updated, added])
        client.delete_vectors(**INDEX, keys=["remove"])
        check_vectors(client, keep, updated, added)
    print("Reading and updating the upgraded index with Lance 14.0.2", flush=True)
    with server(previous, directory, env) as (client, _proc):
        check_vectors(client, keep, updated, added)
        client.put_vectors(**INDEX, vectors=[rolled_back])
        client.delete_vectors(**INDEX, keys=["update"])
        check_vectors(client, keep, rolled_back)
    print("Reopening the rollback writes with Lance 14.0.2", flush=True)
    with server(previous, directory, env) as (client, _proc):
        check_vectors(client, keep, rolled_back)


def bucket_policy(env, bucket_arn):
    return json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Sid": "AllowGetBucket",
                    "Effect": "Allow",
                    "Principal": {"AWS": env["RUSTFS_ACCESS_KEY"]},
                    "Action": "s3vectors:GetVectorBucket",
                    "Resource": bucket_arn,
                }
            ],
        }
    )


def verify_restart_and_interruption_recovery(binary, directory):
    env = server_environment(directory)
    keep = vector("keep", [1, 0], "seed")
    original = vector("update", [0, 1], "seed")
    removed = vector("remove", [1, 1], "seed")
    updated = vector("update", [3, 4], "restart-1")
    added = vector("added", [5, 6], "restart-1")
    post_crash = vector("post-crash", [7, 8], "crash-window")
    recovered_write = vector("recovered", [9, 10], "post-recovery")
    bucket_arn = f"arn:aws:s3vectors:us-east-1::bucket/{BUCKET}"
    policy_doc = bucket_policy(env, bucket_arn)

    print("Stage 1: Creating vector buckets, policies, tags, and writing initial vectors", flush=True)
    with server(binary, directory, env) as (client, _proc):
        created = client.create_vector_bucket(vectorBucketName=BUCKET, tags={"env": "ci", "generation": "v1"})
        if created["vectorBucketArn"] != bucket_arn:
            raise AssertionError(f"Expected {bucket_arn}, got {created['vectorBucketArn']}")
        client.put_vector_bucket_policy(vectorBucketName=BUCKET, policy=policy_doc)
        client.create_vector_bucket(vectorBucketName=RECREATE_BUCKET, tags={"generation": "first"})
        client.create_vector_bucket(vectorBucketName=TAIL_BUCKET)

        if list_all_buckets(client, page_size=2) != [BUCKET, RECREATE_BUCKET, TAIL_BUCKET]:
            raise AssertionError("Initial ListVectorBuckets pagination mismatch")
        if list_all_buckets(client, prefix="zzz-", page_size=1) != [TAIL_BUCKET]:
            raise AssertionError("Prefix ListVectorBuckets mismatch")

        client.create_index(**INDEX, dataType="float32", dimension=2, distanceMetric="euclidean")
        client.put_vectors(**INDEX, vectors=[keep, original, removed, vector("seed-delete", [2, 2], "seed")])
        client.delete_vectors(**INDEX, keys=["seed-delete"])
        check_vectors(client, keep, original, removed)

    print("Stage 2: Restarting same version cleanly, verifying persistence, mutating & recreating bucket", flush=True)
    with server(binary, directory, env) as (client, _proc):
        if list_all_buckets(client, page_size=1) != [BUCKET, RECREATE_BUCKET, TAIL_BUCKET]:
            raise AssertionError("Persisted ListVectorBuckets mismatch after clean restart")
        got_bucket = client.get_vector_bucket(vectorBucketName=BUCKET)["vectorBucket"]
        if got_bucket["vectorBucketName"] != BUCKET or got_bucket["vectorBucketArn"] != bucket_arn:
            raise AssertionError(f"Unexpected bucket metadata after restart: {got_bucket}")
        tags = client.list_tags_for_resource(resourceArn=bucket_arn)["tags"]
        if tags != {"env": "ci", "generation": "v1"}:
            raise AssertionError(f"Unexpected tags after restart: {tags}")
        got_policy = json.loads(client.get_vector_bucket_policy(vectorBucketName=BUCKET)["policy"])
        if got_policy["Statement"][0]["Sid"] != "AllowGetBucket":
            raise AssertionError(f"Unexpected policy after restart: {got_policy}")

        check_vectors(client, keep, original, removed)
        client.put_vectors(**INDEX, vectors=[updated, added])
        client.delete_vectors(**INDEX, keys=["remove"])
        check_vectors(client, keep, updated, added)

        # Delete and recreate same-name bucket with new tags; verify zero old tag leakage.
        recreate_arn = f"arn:aws:s3vectors:us-east-1::bucket/{RECREATE_BUCKET}"
        client.delete_vector_bucket(vectorBucketName=RECREATE_BUCKET)
        client.create_vector_bucket(vectorBucketName=RECREATE_BUCKET, tags={"generation": "second"})
        recreated_tags = client.list_tags_for_resource(resourceArn=recreate_arn)["tags"]
        if recreated_tags != {"generation": "second"}:
            raise AssertionError(f"Recreated bucket leaked stale tags: {recreated_tags}")

    print("Stage 3: Injecting ungraceful SIGKILL during concurrent bucket creations", flush=True)
    crash_candidates = [f"crash-candidate-{idx:02d}" for idx in range(8)]
    started = threading.Event()
    acknowledged = set()

    def create_in_flight():
        with closing(make_client(env)) as worker:
            worker.meta.events.register("before-send.s3vectors.CreateVectorBucket", lambda **kwargs: started.set())
            for candidate in crash_candidates:
                try:
                    worker.create_vector_bucket(vectorBucketName=candidate)
                except (ConnectionClosedError, EndpointConnectionError):
                    break
                acknowledged.add(candidate)

    with ThreadPoolExecutor(max_workers=1) as executor:
        with server(binary, directory, env, crash_on_exit=True) as (client, _proc):
            client.put_vectors(**INDEX, vectors=[post_crash])
            check_vectors(client, keep, updated, added, post_crash)
            pending = executor.submit(create_in_flight)
            if not started.wait(timeout=10):
                raise RuntimeError("Timed out waiting for CreateVectorBucket to start")
        pending.result(timeout=35)

    print("Stage 4: Restarting after SIGKILL, verifying recovery and continued read/write", flush=True)
    with server(binary, directory, env) as (client, _proc):
        check_vectors(client, keep, updated, added, post_crash)
        listed_after_crash = set(list_all_buckets(client, page_size=2))
        for committed_name in (BUCKET, RECREATE_BUCKET, TAIL_BUCKET, *acknowledged):
            if committed_name not in listed_after_crash:
                raise AssertionError(f"Committed bucket {committed_name} missing after crash recovery")

        # Every crash-window candidate must be atomically either visible+readable or absent+creatable.
        for candidate in crash_candidates:
            if candidate in listed_after_crash:
                info = client.get_vector_bucket(vectorBucketName=candidate)["vectorBucket"]
                if info["vectorBucketName"] != candidate:
                    raise AssertionError(f"Recovered bucket mismatch: {info}")
            else:
                try:
                    client.get_vector_bucket(vectorBucketName=candidate)
                    raise AssertionError(f"Unlisted crash candidate {candidate} must not be readable")
                except ClientError as exc:
                    if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                        raise
                client.create_vector_bucket(vectorBucketName=candidate)

        client.put_vectors(**INDEX, vectors=[recovered_write])
        client.delete_vectors(**INDEX, keys=["update"])
        check_vectors(client, keep, added, post_crash, recovered_write)


def expect_missing(operation):
    try:
        operation(vectorBucketName=BUCKET)
    except ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
    else:
        raise AssertionError(f"{operation.__name__} unexpectedly succeeded for {BUCKET}")


def verify_bucket_interruption(binary, directory, stage):
    print(f"Interrupting {stage} with SIGKILL", flush=True)
    env = server_environment(directory)
    armed = dict(env, RUSTFS_E2E_VECTOR_BUCKET_PAUSE=f"{stage}:{BUCKET}")
    arn = f"arn:aws:s3vectors:us-east-1::bucket/{BUCKET}"
    old_tags = {"generation": "original", "original-only": "yes"}
    deleting = stage in ("before-directory-unbind", "after-delete-preparation", "after-physical-delete")
    with ThreadPoolExecutor(max_workers=1) as executor:
        with server(binary, directory, armed, crash_on_exit=True) as (client, proc):
            pending = None
            if deleting:
                client.create_vector_bucket(vectorBucketName=BUCKET, tags=old_tags)
                policy = bucket_policy(env, arn)
                client.put_vector_bucket_policy(vectorBucketName=BUCKET, policy=policy)
                if json.loads(client.get_vector_bucket_policy(vectorBucketName=BUCKET)["policy"]) != json.loads(policy):
                    raise AssertionError("Original bucket policy was not persisted")
                if stage == "after-physical-delete":
                    # `DeleteVectorBucket` returns HTTP 200 synchronously once directory
                    # unbind commits, while background maintenance asynchronously performs
                    # physical cleanup and reaches `after-physical-delete`. Await the
                    # HTTP 200 response before waiting to SIGKILL the server.
                    client.delete_vector_bucket(vectorBucketName=BUCKET)
                else:
                    pending = executor.submit(client.delete_vector_bucket, vectorBucketName=BUCKET)
            else:
                pending = executor.submit(client.create_vector_bucket, vectorBucketName=BUCKET, tags=old_tags)
            deadline = time.monotonic() + 25
            while not (directory / stage).is_dir():
                if pending is not None and pending.done():
                    pending.result()
                    raise AssertionError(f"Request completed before reaching {stage}")
                if proc.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError(f"Server did not reach {stage} (exit {proc.poll()})")
                time.sleep(0.05)
        if proc.returncode != -signal.SIGKILL:
            raise AssertionError(f"Expected SIGKILL at {stage}, got {proc.returncode}")
        if pending is not None:
            try:
                pending.result(timeout=35)
            except (ConnectionClosedError, EndpointConnectionError):
                pass
            else:
                raise AssertionError(f"Interrupted request at {stage} unexpectedly succeeded")

    with server(binary, directory, env) as (client, _proc):
        published = stage in ("before-directory-publish", "before-directory-unbind")
        if list_all_buckets(client) != ([BUCKET] if published else []):
            raise AssertionError(f"Unexpected visible buckets after {stage}")
        if published:
            client.get_vector_bucket(vectorBucketName=BUCKET)
            expected_tags = old_tags
        else:
            expect_missing(client.get_vector_bucket)
            expected_tags = {"generation": "replacement"}
            client.create_vector_bucket(vectorBucketName=BUCKET, tags=expected_tags)
        if client.list_tags_for_resource(resourceArn=arn)["tags"] != expected_tags:
            raise AssertionError(f"Incorrect generation tags after {stage}")
        if stage == "before-directory-unbind":
            if json.loads(client.get_vector_bucket_policy(vectorBucketName=BUCKET)["policy"]) != json.loads(policy):
                raise AssertionError("Original bucket policy changed after pre-unbind interruption")
        else:
            expect_missing(client.get_vector_bucket_policy)
        indexes = client.list_indexes(vectorBucketName=BUCKET)
        if indexes["indexes"] or indexes.get("nextToken"):
            raise AssertionError(f"Unexpected indexes after {stage}")
        client.create_index(**INDEX, dataType="float32", dimension=2, distanceMetric="euclidean")
        saved = vector("recovered", [9, 10], stage)
        client.put_vectors(**INDEX, vectors=[saved])
        check_vectors(client, saved)

    with server(binary, directory, env) as (client, _proc):
        check_vectors(client, saved)
    print(f"Recovery and cold reopen passed at {stage}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("previous", type=Path, nargs="?", help="RustFS binary built with Lance 14.0.2")
    parser.add_argument("current", type=Path, help="RustFS binary built with Lance 15.0.0")
    parser.add_argument("--interruptions-only", action="store_true", help="Exercise a current binary built with e2e-test-hooks")
    parser.add_argument("--previous-source", type=Path, default=ROOT, help="repository containing the previous build revision")
    args = parser.parse_args()
    if args.interruptions_only != (args.previous is None):
        parser.error("provide the previous binary for rollback or use --interruptions-only with the current binary alone")
    current = args.current.resolve()
    require_lance_version(current, ROOT, "15.0.0")
    if args.interruptions_only:
        for stage in (
            "after-directory-reserve",
            "before-directory-publish",
            "before-directory-unbind",
            "after-delete-preparation",
            "after-physical-delete",
        ):
            with tempfile.TemporaryDirectory(prefix="rustfs-vector-interruption-") as temp:
                verify_bucket_interruption(current, Path(temp), stage)
        raise SystemExit(0)
    previous = args.previous.resolve()
    require_lance_version(previous, args.previous_source, "14.0.2")
    with tempfile.TemporaryDirectory(prefix="rustfs-lance-upgrade-") as temp:
        upgrade_and_rollback(previous, current, Path(temp))
    print("Lance 14.0.2 -> 15.0.0 -> 14.0.2 read/write and cold reopen passed", flush=True)
    with tempfile.TemporaryDirectory(prefix="rustfs-vector-restart-") as temp:
        verify_restart_and_interruption_recovery(current, Path(temp))
    print("S3 Vectors same-version write, stop, restart, and crash recovery passed", flush=True)
