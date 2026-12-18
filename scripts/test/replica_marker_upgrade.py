#!/usr/bin/env python3
"""Exercise signed replica marker writes across an upgrade and a rollback.

Run with Python 3.10+, boto3 and two RustFS binaries. Each stage reopens
the same four temporary drives with the same credentials and encryption key.
"""

import argparse
import base64
from contextlib import closing, contextmanager
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
import uuid

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, ConnectionClosedError, EndpointConnectionError


@contextmanager
def server(binary, directory, env):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{sock.getsockname()[1]}"
    sdk = boto3.client(
        "s3",
        region_name="us-east-1",
        endpoint_url=f"http://{address}",
        aws_access_key_id=env["RUSTFS_ACCESS_KEY"],
        aws_secret_access_key=env["RUSTFS_SECRET_KEY"],
        config=Config(proxies={}, connect_timeout=2, read_timeout=30, retries={"total_max_attempts": 1}),
    )
    with closing(sdk) as client, tempfile.TemporaryFile() as log:
        proc = subprocess.Popen(
            [binary], cwd=directory, env=dict(env, RUSTFS_ADDRESS=address), stdout=log, stderr=subprocess.STDOUT
        )
        try:
            deadline = time.monotonic() + 90
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    client.list_buckets()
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
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise


def deliver(client, obj, marker):
    def replica_headers(request, **kwargs):
        request.headers["x-amz-replication-status"] = "REPLICA"
        request.headers["x-rustfs-source-replication-request"] = "true"
        request.headers["x-rustfs-source-deletemarker"] = "true"
        request.headers["x-rustfs-source-version-id"] = marker

    event = "before-sign.s3.DeleteObject"
    client.meta.events.register(event, replica_headers)
    try:
        result = client.delete_object(**obj)
    finally:
        client.meta.events.unregister(event, replica_headers)
    assert result["DeleteMarker"] and result["VersionId"] == marker, result


def verify(client, obj, versions, markers, current):
    listing = client.list_object_versions(Bucket=obj["Bucket"], Prefix=obj["Key"])
    data = listing.get("Versions", [])
    deleted = listing.get("DeleteMarkers", [])
    assert sorted(v["VersionId"] for v in data) == sorted(versions), listing
    assert sorted(v["VersionId"] for v in deleted) == sorted(markers), listing
    assert [v["VersionId"] for v in data + deleted if v["IsLatest"]] == [current], listing
    for version, payload in versions.items():
        with closing(client.get_object(**obj, VersionId=version)["Body"]) as body:
            assert body.read() == payload, version
    if current in markers:
        try:
            client.get_object(**obj)
        except ClientError as exc:
            assert exc.response["ResponseMetadata"]["HTTPStatusCode"] == 404, exc
        else:
            raise AssertionError("the current marker must hide the object")


def exercise(previous, candidate, directory):
    env = {k: v for k, v in os.environ.items() if not k.startswith("RUSTFS_")}
    env.update(
        RUSTFS_VOLUMES=str(directory / "drive{1...4}"),
        RUSTFS_ACCESS_KEY="marker-upgrade-test",
        RUSTFS_SECRET_KEY=secrets.token_hex(20),
        RUSTFS_SSE_S3_MASTER_KEY=base64.b64encode(secrets.token_bytes(32)).decode(),
        RUSTFS_CONSOLE_ENABLE="false",
        RUSTFS_UNSAFE_BYPASS_DISK_CHECK="true",
    )
    for i in range(1, 5):
        (directory / f"drive{i}").mkdir()
    obj = {"Bucket": "marker-upgrade-test", "Key": "protected"}
    versions = {}
    markers = []
    with server(previous, directory, env) as client:
        client.create_bucket(Bucket=obj["Bucket"])
        client.put_bucket_versioning(Bucket=obj["Bucket"], VersioningConfiguration={"Status": "Enabled"})
        payload = secrets.token_bytes(256 * 1024)
        versions[client.put_object(**obj, Body=payload)["VersionId"]] = payload
        markers.append(client.delete_object(**obj)["VersionId"])
        verify(client, obj, versions, markers, markers[-1])
    with server(candidate, directory, env) as client:
        verify(client, obj, versions, markers, markers[-1])
        payload = secrets.token_bytes(128)
        versions[client.put_object(**obj, Body=payload)["VersionId"]] = payload
        markers.append(str(uuid.uuid4()))
        deliver(client, obj, markers[-1])
        deliver(client, obj, markers[-1])
        verify(client, obj, versions, markers, markers[-1])
    with server(previous, directory, env) as client:
        verify(client, obj, versions, markers, markers[-1])
        payload = secrets.token_bytes(1024)
        latest = client.put_object(**obj, Body=payload)["VersionId"]
        versions[latest] = payload
        verify(client, obj, versions, markers, latest)
    with server(candidate, directory, env) as client:
        verify(client, obj, versions, markers, latest)
    print("Verified three data versions and two markers across upgrade, rollback and re-upgrade.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("previous", type=Path)
    parser.add_argument("candidate", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        exercise(args.previous.resolve(strict=True), args.candidate.resolve(strict=True), Path(tmp))
