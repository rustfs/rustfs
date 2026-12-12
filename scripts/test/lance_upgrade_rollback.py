#!/usr/bin/env python3
"""Test S3 Vectors across RustFS restarts using Lance 14.0.2, 15.0.0, then 14.0.2.

Run with Python 3.11+, boto3 and two binaries whose build revisions are available in Git.
"""

import argparse
import base64
from contextlib import closing, contextmanager
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import tempfile
import time
import tomllib

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, ConnectionClosedError, EndpointConnectionError

ROOT = Path(__file__).resolve().parents[2]
BUCKET = "lance-upgrade-bucket"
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


@contextmanager
def server(binary, directory, env):
    sdk = boto3.client(
        "s3vectors",
        region_name="us-east-1",
        endpoint_url=f"http://{env['RUSTFS_ADDRESS']}",
        aws_access_key_id=env["RUSTFS_ACCESS_KEY"],
        aws_secret_access_key=env["RUSTFS_SECRET_KEY"],
        config=Config(proxies={}, connect_timeout=2, read_timeout=30, retries={"total_max_attempts": 1}),
    )
    with closing(sdk) as client, tempfile.TemporaryFile(mode="w+b") as log:
        proc = subprocess.Popen([binary], cwd=directory, env=env, stdout=log, stderr=subprocess.STDOUT)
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
            yield client
        except Exception:
            end = log.seek(0, os.SEEK_END)
            log.seek(max(0, end - 4000))
            print(log.read().decode(errors="replace"), flush=True)
            raise
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise RuntimeError(f"{binary} did not shut down cleanly")
        if proc.returncode != 0:
            raise RuntimeError(f"{binary} exited with status {proc.returncode} during shutdown")


def vector(key, values, stage):
    return {"key": key, "data": {"float32": values}, "metadata": {"stage": stage}}


def check_vectors(client, *expected):
    page = client.list_vectors(**INDEX, returnData=True, returnMetadata=True, maxResults=100)
    actual = sorted(page["vectors"], key=lambda item: item["key"])
    if page.get("nextToken") or actual != sorted(expected, key=lambda item: item["key"]):
        raise AssertionError(f"Expected {expected}, got {page['vectors']}")


def upgrade_and_rollback(previous, current, directory):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{sock.getsockname()[1]}"
    data = directory / "data"
    data.mkdir()
    env = {key: value for key, value in os.environ.items() if not key.startswith("RUSTFS_")}
    env.update(
        RUSTFS_ADDRESS=address,
        RUSTFS_VOLUMES=str(data),
        RUSTFS_ACCESS_KEY="lance-upgrade-test",
        RUSTFS_SECRET_KEY=secrets.token_urlsafe(32),
        RUSTFS_CONSOLE_ENABLE="false",
        RUSTFS_SSE_S3_MASTER_KEY=base64.b64encode(secrets.token_bytes(32)).decode(),
    )
    keep = vector("keep", [1, 0], "seed")
    original = vector("update", [0, 1], "seed")
    removed = vector("remove", [1, 1], "seed")
    updated = vector("update", [3, 4], "upgrade")
    added = vector("added", [5, 6], "upgrade")
    rolled_back = vector("added", [7, 8], "rollback")
    print("Creating and mutating the index with Lance 14.0.2", flush=True)
    with server(previous, directory, env) as client:
        client.create_vector_bucket(vectorBucketName=BUCKET)
        client.create_index(**INDEX, dataType="float32", dimension=2, distanceMetric="euclidean")
        client.put_vectors(**INDEX, vectors=[keep, original, removed, vector("seed-delete", [2, 2], "seed")])
        client.delete_vectors(**INDEX, keys=["seed-delete"])
        check_vectors(client, keep, original, removed)
    print("Reading and updating the index with Lance 15.0.0", flush=True)
    with server(current, directory, env) as client:
        check_vectors(client, keep, original, removed)
        client.put_vectors(**INDEX, vectors=[updated, added])
        client.delete_vectors(**INDEX, keys=["remove"])
        check_vectors(client, keep, updated, added)
    print("Reading and updating the upgraded index with Lance 14.0.2", flush=True)
    with server(previous, directory, env) as client:
        check_vectors(client, keep, updated, added)
        client.put_vectors(**INDEX, vectors=[rolled_back])
        client.delete_vectors(**INDEX, keys=["update"])
        check_vectors(client, keep, rolled_back)
    print("Reopening the rollback writes with Lance 14.0.2", flush=True)
    with server(previous, directory, env) as client:
        check_vectors(client, keep, rolled_back)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("previous", type=Path, help="RustFS binary built with Lance 14.0.2")
    parser.add_argument("current", type=Path, help="RustFS binary built with Lance 15.0.0")
    parser.add_argument("--previous-source", type=Path, default=ROOT, help="repository containing the previous build revision")
    args = parser.parse_args()
    previous, current = args.previous.resolve(), args.current.resolve()
    require_lance_version(previous, args.previous_source, "14.0.2")
    require_lance_version(current, ROOT, "15.0.0")
    with tempfile.TemporaryDirectory(prefix="rustfs-lance-upgrade-") as temp:
        upgrade_and_rollback(previous, current, Path(temp))
    print("Lance 14.0.2 -> 15.0.0 -> 14.0.2 read/write and cold reopen passed", flush=True)
